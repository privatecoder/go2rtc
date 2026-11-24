package core

import (
	"sync"
	"sync/atomic"
)

// A Receiver tap: an additive, read-only observation point on a Receiver. It
// changes nothing for children, Senders, Nodes, MoveNode or lock order.

type observer struct {
	onPacket func(*Packet)
	onEnd    func(next *Receiver)
	done     atomic.Bool // set by cancel or by the end of the receiver, once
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
// It does NOT synchronize with callbacks: after it returned, a packet the
// fan-out had already begun to deliver may still reach onPacket, and an end
// that had already claimed this observer may still enter onEnd. The observer
// must tolerate both (check its own closed state and epoch in the callback).
//
// onPacket and onEnd must not block and must not call back into the receiver's
// Replace or Close.
func (r *Receiver) Observe(onPacket func(*Packet), onEnd func(next *Receiver)) (cancel func()) {
	o := &observer{onPacket: onPacket, onEnd: onEnd}

	r.obs.mu.Lock()
	if r.obs.ended {
		next := r.obs.next
		r.obs.mu.Unlock()
		if o.done.CompareAndSwap(false, true) && onEnd != nil {
			onEnd(next)
		}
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
		o.done.Store(true)

		r.obs.mu.Lock()
		defer r.obs.mu.Unlock()
		cur := r.obs.list.Load()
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
			r.obs.list.Store(nil)
		} else {
			r.obs.list.Store(&list)
		}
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
		if o.done.CompareAndSwap(false, true) && o.onEnd != nil {
			o.onEnd(next)
		}
	}
}
