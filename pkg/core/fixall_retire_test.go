package core

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// Fix-all item 9: Receiver.Retire (reconnect only), forwarding of late binds,
// and the graph synchronization it needs.

func countingSender(r *Receiver, hits *atomic.Int32) *Sender {
	s := NewSender(nil, r.Codec)
	s.Handler = func(*Packet) { hits.Add(1) }
	s.HandleRTP(r) // bind + start
	return s
}

func waitHits(t *testing.T, hits *atomic.Int32, want int32) {
	t.Helper()
	require.Eventually(t, func() bool { return hits.Load() >= want }, 2e9, 1e6)
}

func TestRetireMergesChildrenAndForwardsLateBinds(t *testing.T) {
	r, next := newTestReceiver(), newTestReceiver()
	var h0, h1, h2 atomic.Int32
	s0 := countingSender(next, &h0) // a reader the successor already has
	s1 := countingSender(r, &h1)

	r.Retire(next)
	require.Len(t, next.Senders(), 1, "Senders reports presence")
	require.Equal(t, 2, len(next.children()), "the successor keeps its reader and gets the moved one")
	require.Empty(t, r.children())

	// a reader that obtained the retired receiver before the reconnect and binds after it
	s2 := countingSender(r, &h2)
	require.Equal(t, 3, len(next.children()))
	require.Same(t, &next.Node, s2.getParent())
	require.Same(t, &next.Node, s1.getParent())

	next.Input(pkt(1))
	waitHits(t, &h0, 1)
	waitHits(t, &h1, 1)
	waitHits(t, &h2, 1)
	for _, s := range []*Sender{s0, s1, s2} {
		s.Close()
	}
}

func TestRetireChainResolvesLateBinds(t *testing.T) {
	a, b, c := newTestReceiver(), newTestReceiver(), newTestReceiver()
	a.Retire(b)
	b.Retire(c)
	var hits atomic.Int32
	s := countingSender(a, &hits) // bound to the oldest receiver
	require.Equal(t, 1, len(c.children()))
	require.Empty(t, a.children())
	require.Empty(t, b.children())
	c.Input(pkt(1))
	waitHits(t, &hits, 1)
	s.Close()
	require.Empty(t, c.Senders(), "the last reader leaving empties the successor")
}

func TestRetireToItselfOrNilChangesNothing(t *testing.T) {
	r := newTestReceiver()
	var hits atomic.Int32
	s := countingSender(r, &hits)
	r.Retire(r)
	r.Retire(nil)
	require.Equal(t, 1, len(r.children()))
	r.Input(pkt(1))
	waitHits(t, &hits, 1)
	s.Close()
}

// Late binds racing the retirement: every reader ends on the successor exactly once.
func TestRetireRacingBindsLeavesNoReaderOnTheRetiredReceiver(t *testing.T) {
	for i := 0; i < 300; i++ {
		r, next := newTestReceiver(), newTestReceiver()
		const n = 6
		var wg sync.WaitGroup
		senders := make([]*Sender, n)
		start := make(chan struct{})
		for k := 0; k < n; k++ {
			wg.Add(1)
			go func(k int) {
				defer wg.Done()
				<-start
				s := NewSender(nil, r.Codec)
				s.Handler = func(*Packet) {}
				s.WithParent(r)
				senders[k] = s
			}(k)
		}
		wg.Add(1)
		go func() { defer wg.Done(); <-start; r.Retire(next) }()
		close(start)
		wg.Wait()

		require.Empty(t, r.children(), "round %d", i)
		require.Equal(t, n, len(next.children()), "round %d", i)
		for _, s := range senders {
			require.Same(t, &next.Node, s.getParent(), "round %d", i)
		}
	}
}

// Close racing the migration: the closed child ends in no list, the live child
// of the successor is never touched by closing a retired receiver or its readers.
func TestCloseRacingRetireNeverLeavesADeadChildOrTouchesLiveOnes(t *testing.T) {
	for i := 0; i < 500; i++ {
		r, next := newTestReceiver(), newTestReceiver()
		live := NewSender(nil, next.Codec)
		live.Handler = func(*Packet) {}
		live.WithParent(next)
		dying := NewSender(nil, r.Codec)
		dying.Handler = func(*Packet) {}
		dying.WithParent(r)

		var wg sync.WaitGroup
		wg.Add(2)
		start := make(chan struct{})
		go func() { defer wg.Done(); <-start; r.Retire(next) }()
		go func() { defer wg.Done(); <-start; dying.Close() }()
		close(start)
		wg.Wait()

		list := next.children()
		require.Equal(t, []*Node{&live.Node}, list, "round %d: only the live reader is left", i)
		require.Empty(t, r.children())

		// closing the retired receiver does not touch the live successor's readers
		r.Close()
		require.Equal(t, []*Node{&live.Node}, next.children())
		live.Close()
		require.Empty(t, next.children())
	}
}

// The fan-out iterates a stable snapshot while binds, removals and a
// retirement publish new lists (race detector).
func TestFanOutDuringMigrationIsRaceFree(t *testing.T) {
	for i := 0; i < 50; i++ {
		r, next := newTestReceiver(), newTestReceiver()
		var wg sync.WaitGroup
		stop := make(chan struct{})
		for _, rcv := range []*Receiver{r, next} {
			wg.Add(1)
			go func(rcv *Receiver) {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
						rcv.Input(pkt(1))
					}
				}
			}(rcv)
		}
		var senders []*Sender
		for k := 0; k < 5; k++ {
			s := NewSender(nil, r.Codec)
			s.Handler = func(*Packet) {}
			s.HandleRTP(r)
			senders = append(senders, s)
		}
		r.Retire(next)
		for k := 0; k < 3; k++ {
			s := NewSender(nil, r.Codec)
			s.Handler = func(*Packet) {}
			s.HandleRTP(r) // late
			senders = append(senders, s)
		}
		for _, s := range senders {
			s.Close()
		}
		close(stop)
		wg.Wait()
		require.Empty(t, next.children())
	}
}

// Round 3: a bind to a receiver that was replaced follows the replacement (on master
// it stays on a receiver nobody feeds); the move itself is the generic one.
func TestReplaceForwardsLateBindsToTheSuccessor(t *testing.T) {
	r, next := newTestReceiver(), newTestReceiver()
	r.Replace(next)
	s := NewSender(nil, r.Codec)
	s.Handler = func(*Packet) {}
	s.WithParent(r)
	require.Empty(t, r.children())
	require.Equal(t, 1, len(next.children()))
	s.Close()
}
