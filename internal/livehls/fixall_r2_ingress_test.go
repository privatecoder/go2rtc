package livehls

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all round 2, item 2: the entry identity (time, alias input epoch) is
// captured on entry and validated under the queue lock.

func pauseNextOffer(t *testing.T) (entered, release chan struct{}) {
	entered, release = make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookOfferEntered = func() {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	t.Cleanup(func() { testHookOfferEntered = nil })
	return
}

// A key that captured its identity before the fence and takes the queue lock
// after it is dropped: no bytes, no loss, no arrival.
func TestOfferThatEnteredBeforeAFenceIsDropped(t *testing.T) {
	var epoch atomic.Uint64
	t0 := time.Unix(1000, 0)
	var clockMu sync.Mutex
	clock := t0
	now := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return clock }
	in := newIngress(queueLimits{rawAUs: 4, bytes: 100, maxAU: 40}, now, epoch.Load)

	entered, release := pauseNextOffer(t)
	done := make(chan struct{})
	go func() { defer close(done); in.offer(1, au(10, 1)) }()
	<-entered

	epoch.Add(1) // the fence (grace expired)
	in.flush()
	clockMu.Lock()
	clock = t0.Add(time.Hour)
	clockMu.Unlock()
	close(release)
	<-done

	n, b := in.queued()
	require.Zero(t, n)
	require.Zero(t, b)
	require.Zero(t, in.loss.Load())
	require.Zero(t, in.dropped.Load())
	require.True(t, in.lastArrival().IsZero(), "the old input's arrival does not reach the new input's clock")
}

// The saved oversized schedule: an oversized offer of the fenced input charges neither loss nor a drop.
func TestOversizedOfferOfAFencedInputChargesNothing(t *testing.T) {
	var epoch atomic.Uint64
	in := newIngress(queueLimits{rawAUs: 4, bytes: 100, maxAU: 40}, time.Now, epoch.Load)
	entered, release := pauseNextOffer(t)
	done := make(chan struct{})
	go func() { defer close(done); in.offer(1, au(90, 1)) }() // larger than maxAU
	<-entered
	epoch.Add(1)
	in.flush()
	close(release)
	<-done
	require.Zero(t, in.loss.Load())
	require.Zero(t, in.dropped.Load())
	// the same oversized offer on the CURRENT input still counts
	in.offer(1, au(90, 1))
	require.Equal(t, uint64(1), in.loss.Load())
	require.Equal(t, epoch.Load(), in.lossInput.Load())
}

// One-slot queue: it is full of the old input when the epoch changes; the first
// new-input offer arrives BEFORE the flush. It must retire the old queue and be
// admitted (no new-input loss).
func TestFirstOfferAfterAnEpochChangeRetiresTheOldQueue(t *testing.T) {
	var epoch atomic.Uint64
	in := newIngress(queueLimits{rawAUs: 1, bytes: 100, maxAU: 40}, time.Now, epoch.Load)
	in.offer(1, au(5, 1))
	n, _ := in.queued()
	require.Equal(t, 1, n)

	epoch.Add(1) // the fence; the flush has not run yet
	in.offer(1, au(7, 2))
	n, b := in.queued()
	require.Equal(t, 1, n, "the old input's entry was retired, the new key took the slot")
	require.Equal(t, 7, b)
	require.Zero(t, in.loss.Load(), "no loss charged to the new input")
	it, _ := in.pop()
	require.Equal(t, epoch.Load(), it.inputEpoch)
	in.flush() // a late flush keeps the new input's entries
	in.offer(1, au(3, 3))
	n, _ = in.queued()
	require.Equal(t, 1, n)
}

// The reviewer's schedule on the alias: the opening key is paused after it
// captured its identity, grace expires (the alias fences and flushes), the key
// resumes and 20 later pictures follow. The public playlist stays 503 and no
// generation or segment is added.
func TestPausedKeyBeforeGraceCannotReopenThePlaylist(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	segs, gen := e.snap().Segments, e.snap().Generation

	f.i += 10 - f.i%10 // the next AU is a key
	entered, release := pauseNextOffer(t)
	pushed := make(chan struct{})
	go func() { defer close(pushed); f.push(1) }()
	<-entered

	e.clock.Advance(16 * time.Second) // grace expires while the key is paused
	e.waitState(stateOutage)
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)

	close(release)
	<-pushed
	f.push(20)
	f.drained()
	time.Sleep(100 * time.Millisecond)

	require.Equal(t, 503, e.get("/frontdoor.m3u8").code, "the pre-outage key must not publish")
	require.Equal(t, segs, e.snap().Segments)
	require.Equal(t, gen, e.snap().Generation)
	_ = core.KindVideo
}
