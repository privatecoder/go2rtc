package core

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
)

// A binding relays one source to one stream's readers. The readers stay on
// the binding when a reconnect moves it, even when other streams share the
// physical source. Each source attachment uses its own relay node. Its identity
// lets a fan-out holding an old child list discard its packet after the move.
type binding struct {
	mu     sync.Mutex
	cur    *attachment // writes hold both mu and the binding node's mu (for diagnostics)
	cancel func()      // watch on the current source
	held   bool
	keep   bool
	ended  bool
}

// An attachment admits packets until a source switch retires it. A switch
// waits for already admitted deliveries, so none can reach a newly attached
// reader or overlap delivery from the successor. Stale child snapshots may
// still call Input, but cannot acquire another delivery after retirement.
type attachment struct {
	Node
	inFlight atomic.Int32 // nonnegative while open; retirement sets the sign bit
	drained  chan struct{}
}

func (a *attachment) acquire() bool {
	for {
		n := a.inFlight.Load()
		if n < 0 {
			return false
		}
		if a.inFlight.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (a *attachment) release() {
	if a.inFlight.Add(-1) == math.MinInt32 {
		close(a.drained)
	}
}

func (a *attachment) retire() {
	if a.inFlight.Add(math.MinInt32) != math.MinInt32 {
		<-a.drained
	}
	a.detach()
}

// NewBinding returns a receiver for one group of readers. Its codec describes
// the format those readers negotiated. A reconnectable group (keep) survives
// the closure of a source it successfully attached to.
func NewBinding(src *Receiver, keep bool) *Receiver {
	r := NewReceiver(src.Media, src.Codec)
	r.ID = src.ID
	r.Node.pinned = true
	r.bind = &binding{keep: keep}
	if !r.Rebind(src) {
		r.End()
	}
	return r
}

// IsBinding reports whether r is a binding receiver.
func (r *Receiver) IsBinding() bool { return r.bind != nil }

// switchSource replaces the relay node, invalidating loaded snapshots of the
// previous source. The caller holds bind.mu and cancels the old watch after
// unlocking. The new relay is nil if parked or the physical bind failed.
func (r *Receiver) switchSource(src *Receiver) (*attachment, func()) {
	b := r.bind
	cancel := b.cancel
	b.cancel = nil
	if b.cur != nil {
		b.cur.retire()
	}
	var att *attachment
	if src != nil {
		relay := &attachment{
			Node:    Node{id: NewID(), Codec: src.Codec, relayTo: &r.Node},
			drained: make(chan struct{}),
		}
		relay.Input = func(p *Packet) {
			if relay.acquire() {
				defer relay.release()
				r.Input(p)
			}
		}
		src.AppendChild(&relay.Node)
		if relay.getParent() != nil {
			att = relay
		}
	}
	r.mu.Lock()
	b.cur = att
	r.mu.Unlock()
	return att, cancel
}

// watch installs the end observer outside bind.mu. Observe may synchronously
// report a move or close that raced the attachment.
func (r *Receiver) watch(src *Receiver, att *attachment) {
	b := r.bind
	cancel := src.Observe(nil, func(next *Receiver) { r.sourceEnded(att, next) })
	b.mu.Lock()
	if b.cur == att {
		b.cancel = cancel
		b.mu.Unlock()
	} else {
		b.mu.Unlock()
		cancel()
	}
}

// sourceEnded runs inside the physical receiver's Replace, Retire or Close.
func (r *Receiver) sourceEnded(att *attachment, next *Receiver) {
	b := r.bind
	b.mu.Lock()
	if b.cur != att {
		b.mu.Unlock()
		return
	}
	b.cancel = nil // the source claimed this watch
	// Replace and Retire moved the old relay to next with the other children.
	// Renew it so a snapshot from before the move cannot reach new readers.
	replacement, _ := r.switchSource(next)
	end := replacement == nil && !b.held && !b.keep
	if end {
		b.ended = true
	}
	b.mu.Unlock()
	if replacement != nil {
		r.watch(next, replacement)
	} else if end {
		r.finishEnd()
	}
}

// HoldEnd keeps the binding alive through its source's Close until the next
// Rebind, Park or End.
func (r *Receiver) HoldEnd() {
	if b := r.bind; b != nil {
		b.mu.Lock()
		b.held = true
		b.mu.Unlock()
	}
}

// Rebind moves the group's readers to src and tells its observers to reattach.
// It reports whether the binding attached to a live receiver.
func (r *Receiver) Rebind(src *Receiver) bool {
	b := r.bind
	if b == nil || src == nil || src == r {
		return false
	}
	b.mu.Lock()
	if b.ended {
		b.mu.Unlock()
		return false
	}
	b.held = false
	att, cancel := r.switchSource(src)
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if att == nil {
		return false
	}
	r.watch(src, att)
	b.mu.Lock()
	attached := b.cur != nil
	if attached {
		r.reviveObservers()
	}
	b.mu.Unlock()
	if attached {
		r.notifyMoved()
	}
	return attached
}

// EndObservation tells this stream's taps that their source has no successor.
// Existing senders keep their binding, and Rebind reopens it to new observers
// once the stream has negotiated a live source.
func (r *Receiver) EndObservation() {
	r.endObservers(nil)
}

// RetireAdmission makes this binding terminal for taps and new senders. Its
// existing senders can finish consuming a still-live source in their original
// format while the stream's current connection serves a different codec.
func (r *Receiver) RetireAdmission() {
	r.mu.Lock()
	r.dead = true
	r.mu.Unlock()
	r.EndObservation()
}

// Park detaches the binding from its source. The readers stay, silent, until a
// Rebind or End.
func (r *Receiver) Park() {
	if b := r.bind; b != nil {
		b.mu.Lock()
		b.held = false
		_, cancel := r.switchSource(nil)
		b.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	}
}

// End ends the binding and its readers. Terminal rejects later binds.
func (r *Receiver) End() {
	b := r.bind
	if b == nil {
		r.Close()
		return
	}
	b.mu.Lock()
	if b.ended {
		b.mu.Unlock()
		return
	}
	b.ended = true
	_, cancel := r.switchSource(nil)
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.finishEnd()
}

func (r *Receiver) finishEnd() {
	r.mu.Lock()
	r.dead = true
	r.pinned = false
	childs := slices.Clone(r.childs)
	r.mu.Unlock()
	for _, child := range childs {
		child.Close()
	}
	r.endObservers(nil)
}

// notifyMoved tells the observers that the binding changed its source: each one
// is ended with the binding itself as successor (and is removed, so the observer
// that observes again is a new one).
func (r *Receiver) notifyMoved() {
	r.obs.mu.Lock()
	list := r.obs.list.Load()
	r.obs.list.Store(nil)
	r.obs.mu.Unlock()
	if list == nil {
		return
	}
	for _, o := range *list {
		o.claim(r)
	}
}
