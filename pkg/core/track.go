package core

import (
	"encoding/json"
	"errors"
	"sync/atomic"
	"unsafe"

	"github.com/pion/rtp"
)

var ErrCantGetTrack = errors.New("can't get track")

type Receiver struct {
	Node
	admission *senderAdmission

	// Deprecated: should be removed
	Media *Media `json:"-"`
	// Deprecated: should be removed
	ID byte `json:"-"` // Channel for RTSP, PayloadType for MPEG-TS

	Bytes   int `json:"bytes,omitempty"`
	Packets int `json:"packets,omitempty"`

	obs observerSet // additive tap, see Observe

	replaced atomic.Pointer[Receiver] // the receiver that took over this one's readers via Replace
	moving   atomic.Int32             // a Replace of this receiver is in progress

}

// counterWord preserves the public int counters and their native width on 32-bit
// systems. int and uintptr have the same size and alignment on all Go targets.
func counterWord(p *int) *uintptr { return (*uintptr)(unsafe.Pointer(p)) }

func NewReceiver(media *Media, codec *Codec) *Receiver {
	r := &Receiver{
		Node:  Node{id: NewID(), Codec: codec},
		Media: media,
	}
	r.Input = func(packet *Packet) {
		atomic.AddUintptr(counterWord(&r.Bytes), uintptr(len(packet.Payload)))
		atomic.AddUintptr(counterWord(&r.Packets), 1)
		r.fanOut(packet)
		// a stable snapshot: a migration or a bind changes the list by
		// publishing a new one, never in place
		for _, child := range r.children() {
			child.Input(packet)
		}
	}
	return r
}

// Deprecated: should be removed
func (r *Receiver) WriteRTP(packet *rtp.Packet) {
	r.Input(packet)
}

// Deprecated: should be removed
func (r *Receiver) Senders() []*Sender {
	// the count is read under the node mutex that guards every change of the
	// children; the lock is released before anything is done with the answer
	r.mu.Lock()
	n := len(r.childs)
	r.mu.Unlock()
	if n > 0 {
		return []*Sender{{}}
	} else {
		return nil
	}
}

// Deprecated: should be removed
func (r *Receiver) Replace(target *Receiver) {
	if target == nil || target == r {
		return
	}
	// The move is announced before it starts and withdrawn after it ended: a
	// reader count (Active) never sees the readers as absent while they are
	// between the two receivers. The move itself is the generic one (the
	// destination's own children are replaced, as always). Afterwards the successor
	// is recorded and r forwards: a bind that raced the move or comes later (a reader
	// that obtained r just before) ends on the successor instead of on a receiver
	// nobody feeds, and is counted there (Active follows Replaced).
	r.moving.Add(1)
	defer r.moving.Add(-1)
	MoveNode(&target.Node, &r.Node)
	forwardAfterMove(&target.Node, &r.Node)
	r.replaced.Store(target)
	r.endObservers(target)
}

// Replaced returns the receiver this one was replaced by (nil if it was not).
func (r *Receiver) Replaced() *Receiver { return r.replaced.Load() }

// Active reports whether any reader is bound to this receiver or to the one
// that replaced it (followed along the chain), also while the readers are being
// moved. It is the reader count of a connection whose receiver the connection
// itself replaced (the FFmpeg `#audio=auto` placeholder moving to its backend).
func (r *Receiver) Active() bool {
	for hops := 0; r != nil; hops++ {
		if hops >= maxHops {
			return true // unresolved: counted as in use, never as idle
		}
		if r.moving.Load() > 0 {
			return true
		}
		r.mu.Lock()
		n := len(r.childs)
		r.mu.Unlock()
		if n > 0 {
			return true
		}
		r = r.replaced.Load()
	}
	return false
}

// Retire ends this receiver in favour of next after its connection was
// replaced by a stream reconnect. Like Replace the readers move to next, but
// next keeps the readers it already has and the retired receiver forwards: a
// reader that obtained this receiver just before the reconnect and binds just
// after it ends on next (also along a chain of reconnects). Retire keeps the readers
// next already has and the ones that bind to it while the move runs; Replace (the FFmpeg
// placeholder handoff) moves the generic way and replaces the destination's own children
// as always. Only the stream's reconnect calls Retire.
func (r *Receiver) Retire(next *Receiver) {
	if next == nil || next == r {
		return // nothing to hand over (a connection that returns the same receiver)
	}
	moveNodeForward(&next.Node, &r.Node)
	next.reviveObservers() // a receiver that comes back is a live tap target again
	next.replaced.Store(nil)
	r.endObservers(next)
}

func (r *Receiver) Close() {
	if r.bind != nil {
		r.End()
		return
	}
	r.mu.Lock()
	// terminal closure: later binds are rejected (Terminal), unlike a receiver
	// that merely lost its last child (Node.Close of the parent) and stays usable
	r.dead = true
	r.mu.Unlock()
	r.Node.Close()
	r.endObservers(nil)
}

// Terminal reports whether a bind to this receiver now would end on a receiver
// that was closed for good (a retired receiver is followed to its successor). A
// consumer that just bound a sender checks it: the binding is dead.
func (r *Receiver) Terminal() bool { return r.Node.terminal() }

type Sender struct {
	Node

	// Deprecated:
	Media *Media `json:"-"`
	// Deprecated:
	Handler HandlerFunc `json:"-"`

	Bytes   int `json:"bytes,omitempty"`
	Packets int `json:"packets,omitempty"`
	Drops   int `json:"drops,omitempty"`

	buf  chan *Packet
	done chan struct{}
}

func NewSender(media *Media, codec *Codec) *Sender {
	var bufSize uint16

	if GetKind(codec.Name) == KindVideo {
		if codec.IsRTP() {
			// in my tests 40Mbit/s 4K-video can generate up to 1500 items
			// for the h264.RTPDepay => RTPPay queue
			bufSize = 4096
		} else {
			bufSize = 64
		}
	} else {
		bufSize = 128
	}

	buf := make(chan *Packet, bufSize)
	s := &Sender{
		Node:  Node{id: NewID(), Codec: codec},
		Media: media,
		buf:   buf,
	}
	s.Input = func(packet *Packet) {
		s.mu.Lock()
		// unblock write to nil chan - OK, write to closed chan - panic
		select {
		case s.buf <- packet:
			s.Bytes += len(packet.Payload)
			s.Packets++
		default:
			s.Drops++
		}
		s.mu.Unlock()
	}
	s.Output = func(packet *Packet) {
		s.Handler(packet)
	}
	return s
}

// Deprecated: should be removed
func (s *Sender) HandleRTP(parent *Receiver) {
	if a := parent.admission; a != nil {
		s.WithParent(a.source)
		a.commit = append(a.commit, s.Start)
		return
	}
	s.WithParent(parent)
	s.Start()
}

// Deprecated: should be removed
func (s *Sender) Bind(parent *Receiver) {
	if a := parent.admission; a != nil {
		s.WithParent(a.source)
		return
	}
	s.WithParent(parent)
}

func (s *Sender) WithParent(parent *Receiver) *Sender {
	s.Node.WithParent(&parent.Node)
	return s
}

func (s *Sender) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.buf == nil || s.done != nil {
		return
	}
	s.done = make(chan struct{})

	// pass buf directly so that it's impossible for buf to be nil
	go func(buf chan *Packet) {
		for packet := range buf {
			s.Output(packet)
		}
		close(s.done)
	}(s.buf)
}

func (s *Sender) Wait() {
	if done := s.done; done != nil {
		<-done
	}
}

func (s *Sender) State() string {
	if s.buf == nil {
		return "closed"
	}
	if s.done == nil {
		return "new"
	}
	return "connected"
}

func (s *Sender) Close() {
	// close buffer if exists
	s.mu.Lock()
	if s.buf != nil {
		close(s.buf) // exit from for range loop
		s.buf = nil  // prevent writing to closed chan
	}
	s.mu.Unlock()

	s.Node.Close()
}

func (r *Receiver) MarshalJSON() ([]byte, error) {
	v := struct {
		ID      uint32   `json:"id"`
		Codec   *Codec   `json:"codec"`
		Childs  []uint32 `json:"childs,omitempty"`
		Bytes   int      `json:"bytes,omitempty"`
		Packets int      `json:"packets,omitempty"`
	}{
		ID:      r.Node.id,
		Codec:   r.Node.Codec,
		Bytes:   int(atomic.LoadUintptr(counterWord(&r.Bytes))),
		Packets: int(atomic.LoadUintptr(counterWord(&r.Packets))),
	}
	if src := r.Node.physicalSource(); src != nil {
		v.ID = src.id
	}
	v.Childs = r.Node.appendChildIDs(nil, make(map[*Node]bool))
	return json.Marshal(v)
}

func (s *Sender) MarshalJSON() ([]byte, error) {
	s.mu.Lock()
	v := struct {
		ID      uint32 `json:"id"`
		Codec   *Codec `json:"codec"`
		Parent  uint32 `json:"parent,omitempty"`
		Bytes   int    `json:"bytes,omitempty"`
		Packets int    `json:"packets,omitempty"`
		Drops   int    `json:"drops,omitempty"`
	}{
		ID:      s.Node.id,
		Codec:   s.Node.Codec,
		Bytes:   s.Bytes,
		Packets: s.Packets,
		Drops:   s.Drops,
	}
	parent := s.parent
	s.mu.Unlock()
	if src := parent.physicalSource(); src != nil {
		v.Parent = src.id
	}
	return json.Marshal(v)
}
