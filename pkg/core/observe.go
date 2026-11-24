package core

import (
	"sync"
	"sync/atomic"
)

// A Receiver tap: an additive, read-only observation point on a Receiver. It
// changes nothing for children, Senders, Nodes, MoveNode or lock order.

// observer states: it leaves obsActive exactly once.
const (
	obsActive    int32 = iota
	obsCancelled       // cancel won: the end callback will never run
	obsClaimed         // the end of the receiver won: onEnd runs, then `ended` is closed
)

type observer struct {
	onPacket func(*Packet)
	onEnd    func(next *Receiver)
	state    atomic.Int32
	done     atomic.Bool   // packets stop: set when the state leaves obsActive
	ended    chan struct{} // closed after onEnd returned (or never ran, see claim)
}

// claim moves the observer to obsClaimed and runs onEnd once, closing `ended`
// also if onEnd panics. It reports whether this call won.
func (o *observer) claim(next *Receiver) bool {
	if !o.state.CompareAndSwap(obsActive, obsClaimed) {
		return false
	}
	o.done.Store(true)
	defer close(o.ended)
	if o.onEnd != nil {
		o.onEnd(next)
	}
	return true
}

type observerSet struct {
	mu    sync.Mutex
	list  atomic.Pointer[[]*observer] // immutable snapshot, nil when empty
	ended bool
	next  *Receiver // successor, nil after Close; valid when ended
}

// Observe taps the receiver. onPacket runs synchronously in the receiver's
// fan-out before the children (one atomic load when nothing observes). onEnd is
// called synchronously exactly once: inside Replace(next) after the children
// moved and before this path can deliver a packet to next, or inside Close with
// next == nil. After onEnd the observer is removed.
//
// If the receiver already ended, onEnd is called immediately (synchronously)
// with the known successor or nil, and the returned cancel does nothing.
//
// cancel is idempotent and safe concurrently with the fan-out and with the end.
// It gives the end callback an exact guarantee: when cancel returns, onEnd has
// either never started (and never will) or has finished; if the end of the
// receiver had already claimed this observer, cancel waits for the callback.
// The wait happens outside every receiver lock. Consequently an onEnd callback
// must not call its own observer's cancel (it would wait for itself): it simply
// stops using the handle, the end removes the observer anyway.
//
// Packets are different: cancel does not synchronize with the fan-out, so a
// packet whose delivery had already begun may still reach onPacket after cancel
// returned; the observer must tolerate that (check its own closed state and
// epoch in the callback).
//
// onPacket and onEnd must not block and must not call back into the receiver's
// Replace or Close.
func (r *Receiver) Observe(onPacket func(*Packet), onEnd func(next *Receiver)) (cancel func()) {
	o := &observer{onPacket: onPacket, onEnd: onEnd, ended: make(chan struct{})}

	r.obs.mu.Lock()
	if r.obs.ended {
		next := r.obs.next
		r.obs.mu.Unlock()
		o.claim(next)
		return func() {}
	}
	var list []*observer
	if cur := r.obs.list.Load(); cur != nil {
		list = make([]*observer, 0, len(*cur)+1)
		list = append(list, *cur...)
	}
	list = append(list, o)
	r.obs.list.Store(&list)
	r.obs.mu.Unlock()

	return func() {
		if o.state.CompareAndSwap(obsActive, obsCancelled) {
			o.done.Store(true)
			r.obs.remove(o)
			return
		}
		if o.state.Load() == obsClaimed {
			<-o.ended // the end owns the callback: wait until it finished
		}
	}
}

func (s *observerSet) remove(o *observer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.list.Load()
	if cur == nil {
		return
	}
	list := make([]*observer, 0, len(*cur))
	for _, item := range *cur {
		if item != o {
			list = append(list, item)
		}
	}
	if len(list) == 0 {
		s.list.Store(nil)
	} else {
		s.list.Store(&list)
	}
}

// fanOut delivers a packet to the observers; the empty path is one atomic load.
func (r *Receiver) fanOut(packet *Packet) {
	if list := r.obs.list.Load(); list != nil {
		for _, o := range *list {
			if !o.done.Load() && o.onPacket != nil {
				o.onPacket(packet)
			}
		}
	}
}

// reviveObservers makes a receiver observable again after it was retired (it
// became the current receiver once more, see Receiver.Retire).
func (r *Receiver) reviveObservers() {
	r.obs.mu.Lock()
	r.obs.ended = false
	r.obs.next = nil
	r.obs.mu.Unlock()
}

// endObservers ends all observers (once per observer and receiver).
func (r *Receiver) endObservers(next *Receiver) {
	r.obs.mu.Lock()
	if r.obs.ended {
		r.obs.mu.Unlock()
		return
	}
	r.obs.ended = true
	r.obs.next = next
	list := r.obs.list.Load()
	r.obs.list.Store(nil)
	r.obs.mu.Unlock()

	if list == nil {
		return
	}
	for _, o := range *list {
		o.claim(next)
	}
}
