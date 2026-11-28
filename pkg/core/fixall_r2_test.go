package core

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fix-all round 2, item 9.

// A receiver that was retired comes back as the current receiver (A, B, A):
// no forwarding cycle, existing and late readers end on A.
func TestRetiredReceiverBecomingCurrentAgainCreatesNoCycle(t *testing.T) {
	a, b := newTestReceiver(), newTestReceiver()
	var h1, h2 atomic.Int32
	s1 := countingSender(a, &h1)

	a.Retire(b) // A -> B
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.Retire(a) // B -> A: A is current again
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("retiring B in favour of the older A hangs (forwarding cycle)")
	}

	// the reader that moved A -> B -> A receives from A
	a.Input(pkt(1))
	waitHits(t, &h1, 1)

	// a late bind to either receiver ends on A, which is live
	s2 := countingSender(b, &h2)
	require.Same(t, &a.Node, s2.getParent())
	a.Input(pkt(2))
	waitHits(t, &h1, 2)
	waitHits(t, &h2, 1)

	// detach completes and empties A
	s1.Close()
	s2.Close()
	require.Empty(t, a.Senders())

	// a third retirement still works: A -> C
	c := newTestReceiver()
	var h3 atomic.Int32
	s3 := countingSender(a, &h3)
	a.Retire(c)
	c.Input(pkt(3))
	waitHits(t, &h3, 1)
	s3.Close()
}

// Terminal closure (Receiver.Close) rejects later binds; losing the last child
// does not.
func TestTerminalClosureIsNotTheLossOfTheLastChild(t *testing.T) {
	r := newTestReceiver()
	var hits atomic.Int32
	s := countingSender(r, &hits)
	s.Close() // the last child leaves: the receiver stays usable
	require.False(t, r.Terminal())
	s2 := countingSender(r, &hits)
	require.False(t, r.Terminal())
	r.Input(pkt(1))
	waitHits(t, &hits, 1)
	s2.Close()

	r.Close() // closed for good
	require.True(t, r.Terminal())
	late := NewSender(nil, r.Codec)
	late.Handler = func(*Packet) {}
	late.WithParent(r)
	require.Empty(t, r.children(), "no binding is added to a closed receiver")
	require.Nil(t, late.getParent())
}

// A late bind through a retired chain to a closed endpoint is dead too.
func TestRetiredChainToAClosedEndpointIsTerminal(t *testing.T) {
	a, b := newTestReceiver(), newTestReceiver()
	a.Retire(b)
	require.False(t, a.Terminal())
	b.Close()
	require.True(t, a.Terminal(), "the chain ends on a closed receiver")
	require.True(t, b.Terminal())

	// B comes back as a live receiver of a later connection
	c := newTestReceiver()
	c.Retire(b)
	require.False(t, b.Terminal(), "a receiver that is current again is live")
}

// The reader count follows a Replace: while the readers move from the replaced
// receiver to its successor (and after), Active never reports "no readers".
func TestActiveNeverMissesReadersDuringAReplace(t *testing.T) {
	for i := 0; i < 300; i++ {
		r, next := newTestReceiver(), newTestReceiver()
		var hits atomic.Int32
		s := countingSender(r, &hits)

		stop := make(chan struct{})
		var missed atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				default:
					if !r.Active() {
						missed.Store(true)
					}
				}
			}
		}()
		r.Replace(next)
		for k := 0; k < 100; k++ {
			if !r.Active() {
				missed.Store(true)
			}
		}
		close(stop)
		<-done
		require.False(t, missed.Load(), "round %d", i)
		require.Same(t, next, r.Replaced())
		s.Close()
		require.False(t, r.Active(), "no reader is left")
	}
}

// ---- round 3 ----

// Generic Replace keeps its master behaviour for a reader that is already on the
// destination (the FFmpeg `#audio=auto` handoff): the destination's own children are
// replaced by the moved ones. Retire, in contrast, keeps them.
func TestGenericReplaceDisplacesTheDestinationsOwnReaders(t *testing.T) {
	r, dst := newTestReceiver(), newTestReceiver()
	var moved, own atomic.Int32
	m := countingSender(r, &moved)
	o := countingSender(dst, &own)

	r.Replace(dst)
	dst.Input(pkt(7))
	waitHits(t, &moved, 1)
	time.Sleep(20 * time.Millisecond)
	require.Zero(t, own.Load(), "as on master, the destination's own reader is displaced by the handoff")
	require.Equal(t, 1, len(dst.children()))
	m.Close()
	o.Close()

	// Retire keeps the successor's readers
	a, b := newTestReceiver(), newTestReceiver()
	var ha, hb atomic.Int32
	sa := countingSender(a, &ha)
	sb := countingSender(b, &hb)
	a.Retire(b)
	b.Input(pkt(1))
	waitHits(t, &ha, 1)
	waitHits(t, &hb, 1)
	sa.Close()
	sb.Close()
}

// Two retirements that borrow the same receivers in opposite order never publish
// A->B and B->A: edge selection and publication are one step. Both complete, a late
// bind and a removal still work.
func TestOppositeRetirementsNeverFormACycle(t *testing.T) {
	for i := 0; i < 3000; i++ {
		a, b := newTestReceiver(), newTestReceiver()
		var ha, hb atomic.Int32
		sa, sb := countingSender(a, &ha), countingSender(b, &hb)

		start := make(chan struct{})
		done := make(chan struct{}, 2)
		go func() { <-start; a.Retire(b); done <- struct{}{} }()
		go func() { <-start; b.Retire(a); done <- struct{}{} }()
		close(start)
		for k := 0; k < 2; k++ {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("round %d: a retirement spins (forwarding cycle)", i)
			}
		}

		a.mu.Lock()
		af := a.fwd
		a.mu.Unlock()
		b.mu.Lock()
		bf := b.fwd
		b.mu.Unlock()
		require.False(t, af == &b.Node && bf == &a.Node, "round %d: both edges published", i)

		// a late bind to either ends on a live receiver and removal completes
		late := NewSender(nil, a.Codec)
		late.Handler = func(*Packet) {}
		finished := make(chan struct{})
		go func() {
			late.WithParent(a)
			late.Close()
			sa.Close()
			sb.Close()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: bind or removal hangs", i)
		}
	}
}
