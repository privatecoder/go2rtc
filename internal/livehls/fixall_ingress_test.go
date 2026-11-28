package livehls

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all item 2: queue capacity, loss and the arrival clock belong to the
// current (source epoch, input epoch) pair.

func au(n int, b byte) *core.Packet { return &core.Packet{Payload: bytes.Repeat([]byte{b}, n)} }

// A one-slot queue across a source replacement: the retired source's queued AU
// does not hold the slot, the first AU of the new source is admitted without loss.
func TestRetiredQueuedItemDoesNotHoldTheNewSourcesCapacity(t *testing.T) {
	in, _ := newTestIngress(queueLimits{rawAUs: 1, bytes: 100, maxAU: 40})
	var cur atomic.Uint64
	cur.Store(1)
	in.live = func(e uint64) bool { return e == cur.Load() }

	in.offer(1, au(10, 1))
	n, b := in.queued()
	require.Equal(t, 1, n)
	require.Equal(t, 10, b)

	cur.Store(2) // replaced: the old AU is still queued
	in.offer(2, au(5, 2))
	require.Zero(t, in.loss.Load(), "no overflow charged to the new source")
	n, b = in.queued()
	require.Equal(t, 1, n, "only the new source's AU")
	require.Equal(t, 5, b, "the retired bytes were released")
	it, ok := in.pop()
	require.True(t, ok)
	require.Equal(t, uint64(2), it.srcEpoch)
}

// An old offer stalled before admission (here: in the entry stamp) cannot take
// capacity, charge loss or move the arrival clock of the new source.
func TestStalledRetiredOfferLeavesTheNewSourceAlone(t *testing.T) {
	var calls atomic.Int32
	gate, entered := make(chan struct{}), make(chan struct{})
	t0 := time.Unix(1000, 0)
	var clockMu sync.Mutex
	clock := t0
	now := func() time.Time {
		if calls.Add(1) == 1 {
			close(entered)
			<-gate // the old offer stalls right after its entry
			clockMu.Lock()
			defer clockMu.Unlock()
			return clock.Add(time.Hour) // and carries a later stamp when it resumes
		}
		clockMu.Lock()
		defer clockMu.Unlock()
		return clock
	}
	in := newIngress(queueLimits{rawAUs: 1, bytes: 100, maxAU: 40}, now, func() uint64 { return 0 })
	var cur atomic.Uint64
	cur.Store(1)
	in.live = func(e uint64) bool { return e == cur.Load() }

	done := make(chan struct{})
	go func() { defer close(done); in.offer(1, au(90, 1)) }() // oversized, retired
	<-entered

	cur.Store(2)
	in.offer(2, au(5, 2))
	n, _ := in.queued()
	require.Equal(t, 1, n)
	require.Equal(t, t0, in.lastArrival())

	close(gate)
	<-done
	n, b := in.queued()
	require.Equal(t, 1, n)
	require.Equal(t, 5, b)
	require.Zero(t, in.loss.Load(), "the retired oversized offer charges nothing")
	require.Equal(t, t0, in.lastArrival(), "the retired offer must not move the arrival clock")
}

// A fence (alias input epoch bump + flush) removes only items of the old input;
// an item admitted after the bump stays.
func TestFlushKeepsItemsOfTheNewInput(t *testing.T) {
	var epoch atomic.Uint64
	in := newIngress(defaultLimits(), time.Now, epoch.Load)
	in.offer(1, au(3, 1))
	epoch.Add(1)
	in.offer(1, au(4, 2)) // after the bump, before the flush
	in.flush()
	n, b := in.queued()
	require.Equal(t, 1, n)
	require.Equal(t, 4, b)
	it, _ := in.pop()
	require.Equal(t, uint64(1), it.inputEpoch)
}

// A loss charged to an input that was fenced afterwards is absorbed by the
// worker; a loss of the current input still degrades the alias.
func TestLossOfAFencedInputIsAbsorbedCurrentLossIsNot(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(4)
	e.waitState(stateLive)

	// charge an oversize loss, then fence the input before the worker consumes it
	before := e.snap().QueueLosses
	e.a.mu.Lock()
	e.a.inputEpoch.Add(1)
	e.a.mu.Unlock()
	f.src.in.lossEpoch.Store(f.epoch)
	f.src.in.lossInput.Store(e.a.inputEpoch.Load() - 1)
	f.src.in.loss.Add(1)
	f.src.in.wake()
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, before, e.snap().QueueLosses, "the loss predates the fence")

	// a genuine overflow of the current input is counted
	f.src.in.offer(f.epoch, &core.Packet{Payload: make([]byte, 5<<20)})
	e.waitFor("current loss", func() bool { return e.snap().QueueLosses == before+1 })
}

// Many source replacements while offers run concurrently: the retained bytes
// and items never exceed the queue bound and nothing deadlocks.
func TestRepeatedReplacementsKeepTheQueueBounded(t *testing.T) {
	limits := queueLimits{rawAUs: 4, bytes: 64, maxAU: 32}
	in, _ := newTestIngress(limits)
	var cur atomic.Uint64
	cur.Store(1)
	in.live = func(e uint64) bool { return e == cur.Load() }

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				in.offer(cur.Load(), au(16, 1))
				in.offer(cur.Load()-1, au(16, 2)) // a retired callback in flight
			}
		}()
	}
	for i := 0; i < 300; i++ {
		cur.Add(1)
		n, b := in.queued()
		require.LessOrEqual(t, n, limits.rawAUs)
		require.LessOrEqual(t, b, limits.bytes)
		in.pop()
	}
	close(stop)
	wg.Wait()
	n, b := in.queued()
	require.LessOrEqual(t, n, limits.rawAUs)
	require.LessOrEqual(t, b, limits.bytes)
}

// Ordinary delivery cost: a maximum-size AU is copied inside the section.
// This is a measurement, not an assertion on a number: it logs the cost and
// only requires that the pop side is not starved while copies are running.
func TestMaxSizeOfferDoesNotStarveThePopSide(t *testing.T) {
	in, _ := newTestIngress(defaultLimits())
	payload := &core.Packet{Payload: make([]byte, defaultLimits().maxAU)}

	// the cost of one maximum-size section on this machine (copy + enqueue)
	single, _ := newTestIngress(defaultLimits())
	var longest time.Duration
	for i := 0; i < 20; i++ {
		start := time.Now()
		single.offer(0, payload)
		if d := time.Since(start); d > longest {
			longest = d
		}
		single.pop()
	}
	t.Logf("one maximum-size (%d bytes) offer: worst of 20 = %v", len(payload.Payload), longest)

	var offered atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			in.offer(0, payload)
			offered.Add(1)
		}
	}()

	var worst time.Duration
	deadline := time.Now().Add(300 * time.Millisecond)
	pops := 0
	for time.Now().Before(deadline) {
		start := time.Now()
		if _, ok := in.pop(); ok {
			pops++
		}
		if d := time.Since(start); d > worst {
			worst = d
		}
		time.Sleep(time.Millisecond)
	}
	close(stop)
	wg.Wait()
	t.Logf("max-size AUs offered: %d, worst pop wait: %v", offered.Load(), worst)
	require.Greater(t, pops, 5, "the worker side keeps popping while maximum-size AUs arrive")
	require.Less(t, worst, 250*time.Millisecond)
}
