package core

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

func newTestReceiver() *Receiver {
	return NewReceiver(nil, &Codec{Name: CodecH264, ClockRate: 90000})
}

func attachSender(r *Receiver, got *[]byte, mu *sync.Mutex) *Sender {
	s := NewSender(nil, r.Codec)
	s.Handler = func(p *Packet) {
		mu.Lock()
		*got = append(*got, p.Payload[0])
		mu.Unlock()
	}
	s.HandleRTP(r)
	return s
}

func pkt(b byte) *Packet { return &rtp.Packet{Payload: []byte{b}} }

func TestObserveLegacyDeliveryIsIdentical(t *testing.T) {
	for _, n := range []int{0, 1, 2} {
		r := newTestReceiver()
		var seen [2][]byte
		for i := 0; i < n; i++ {
			i := i
			r.Observe(func(p *Packet) { seen[i] = append(seen[i], p.Payload[0]) }, nil)
		}
		var got []byte
		var mu sync.Mutex
		s := attachSender(r, &got, &mu)
		for b := byte(1); b <= 5; b++ {
			r.Input(pkt(b))
		}
		s.Close() // drains the queue
		s.Wait()
		require.Equal(t, []byte{1, 2, 3, 4, 5}, got, "observers=%d", n)
		for i := 0; i < n; i++ {
			require.Equal(t, []byte{1, 2, 3, 4, 5}, seen[i])
		}
		require.Equal(t, 5, r.Packets)
	}
}

func TestObservePacketRunsBeforeChildren(t *testing.T) {
	r := newTestReceiver()
	var order []string
	r.Observe(func(*Packet) { order = append(order, "obs") }, nil)
	child := &Node{Codec: r.Codec, Input: func(*Packet) { order = append(order, "child") }}
	r.AppendChild(child)
	r.Input(pkt(1))
	require.Equal(t, []string{"obs", "child"}, order)
}

func TestObserveEndOnReplaceAfterChildrenMoved(t *testing.T) {
	r, next := newTestReceiver(), newTestReceiver()
	var got []byte
	var mu sync.Mutex
	s := attachSender(r, &got, &mu)

	var ends int
	var gotNext *Receiver
	var childrenMoved bool
	r.Observe(nil, func(n *Receiver) {
		ends++
		gotNext = n
		childrenMoved = len(r.childs) == 0 && len(next.childs) == 1
	})

	r.Replace(next)
	require.Equal(t, 1, ends)
	require.Same(t, next, gotNext)
	require.True(t, childrenMoved, "onEnd runs after the children moved")

	// the old path is over: a later Close does not end it again
	r.Close()
	require.Equal(t, 1, ends)

	next.Input(pkt(7))
	s.Close()
	s.Wait()
	require.Equal(t, []byte{7}, got)
}

func TestObserveEndOnCloseHasNilNext(t *testing.T) {
	r := newTestReceiver()
	var ends int
	var next *Receiver = &Receiver{}
	r.Observe(nil, func(n *Receiver) { ends++; next = n })
	r.Close()
	r.Close()
	require.Equal(t, 1, ends)
	require.Nil(t, next)
}

func TestObserveOnEndedReceiverReportsImmediately(t *testing.T) {
	t.Run("replaced", func(t *testing.T) {
		r, next := newTestReceiver(), newTestReceiver()
		r.Replace(next)
		var got *Receiver
		calls := 0
		cancel := r.Observe(func(*Packet) { t.Fatal("no packets on an ended receiver") }, func(n *Receiver) { calls++; got = n })
		require.Equal(t, 1, calls)
		require.Same(t, next, got)
		cancel()
		r.Input(pkt(1))
	})
	t.Run("closed", func(t *testing.T) {
		r := newTestReceiver()
		r.Close()
		calls := 0
		var got = &Receiver{}
		r.Observe(nil, func(n *Receiver) { calls++; got = n })
		require.Equal(t, 1, calls)
		require.Nil(t, got)
	})
}

func TestObserveCancelStopsEverythingAndIsIdempotent(t *testing.T) {
	r := newTestReceiver()
	var packets, ends int
	cancel := r.Observe(func(*Packet) { packets++ }, func(*Receiver) { ends++ })
	other := 0
	r.Observe(func(*Packet) { other++ }, nil)

	r.Input(pkt(1))
	cancel()
	cancel()
	r.Input(pkt(2))
	r.Close()
	require.Equal(t, 1, packets)
	require.Equal(t, 0, ends, "a cancelled observer never gets onEnd")
	require.Equal(t, 2, other)
}

func TestObserveCancelRacesWithFanOutAndEnd(t *testing.T) {
	for i := 0; i < 200; i++ {
		r := newTestReceiver()
		var ends atomic.Int32
		var wg sync.WaitGroup
		cancels := make([]func(), 4)
		for j := range cancels {
			cancels[j] = r.Observe(func(*Packet) {}, func(*Receiver) { ends.Add(1) })
		}
		wg.Add(3)
		go func() {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				r.Input(pkt(1))
			}
		}()
		go func() {
			defer wg.Done()
			for _, c := range cancels {
				c()
				c()
			}
		}()
		go func() {
			defer wg.Done()
			// Close, not Replace: master's MoveNode writes childs without the
			// lock the legacy fan-out reads them under, which is not ours to change
			r.Close()
		}()
		wg.Wait()
		require.LessOrEqual(t, int(ends.Load()), 4)
	}
}

func TestObserveEmptyPathDoesNotAllocate(t *testing.T) {
	r := newTestReceiver()
	p := pkt(1)
	require.Zero(t, testing.AllocsPerRun(100, func() { r.Input(p) }))

	cancel := r.Observe(func(*Packet) {}, nil)
	defer cancel()
	require.Zero(t, testing.AllocsPerRun(100, func() { r.Input(p) }), "observing is allocation free too")
}
