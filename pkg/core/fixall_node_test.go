package core

import (
	"sync"
	"testing"
)

// Fix-all item 13: the child count is read under the node mutex that guards
// every change of the children (this fails under -race on master).
func TestSendersRacesWithBindRemoveAndMove(t *testing.T) {
	for i := 0; i < 50; i++ {
		r, next := newTestReceiver(), newTestReceiver()
		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = r.Senders()
					_ = next.Senders()
				}
			}
		}()

		var senders []*Sender
		for k := 0; k < 4; k++ {
			s := NewSender(nil, r.Codec)
			s.Handler = func(*Packet) {}
			s.WithParent(r)
			senders = append(senders, s)
		}
		r.Replace(next) // moves the children
		for _, s := range senders {
			s.Close()
		}
		close(stop)
		wg.Wait()
	}
}
