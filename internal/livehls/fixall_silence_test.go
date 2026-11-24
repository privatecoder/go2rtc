package livehls

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newestSegmentSamples returns the sample count of the newest segment in the playlist.
func newestSegmentSamples(e *testEnv) uint32 {
	pl := string(e.get("/frontdoor.m3u8").body)
	var count uint32
	for _, u := range playlistURIs(pl) {
		if len(u) > 4 && u[len(u)-4:] == ".m4s" {
			count = trunSamples(e.get("/" + u).body) // the newest segment is the last in the sorted list
		}
	}
	return count
}

// Fix-all item 1, the reported interleaving: the overdue silence timer runs
// after the worker's epoch checks and before its arrival-side silence check.
// The worker must apply the recorded spell before it pushes the post-gap key,
// so the first complete post-gap GOP (key + 19 + next key) is published.
func TestOverdueTimerBetweenEpochCheckAndSilenceCheckKeepsTheFirstPostGapGOP(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	gen := e.snap().Generation
	seq := e.a.silenceSeq.Load()

	e.clock.Skip(5 * time.Second) // a gap longer than 2 x target; every timer callback is late
	f.i += 10 - f.i%10

	hold, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookAfterEpoch = func() { once.Do(func() { close(entered); <-hold }) }
	t.Cleanup(func() { testHookAfterEpoch = nil })

	f.push(21)                       // the post-gap key and the 20 AUs behind it
	<-entered                        // the worker passed its epoch checks with the old silence sequence
	e.clock.Advance(time.Nanosecond) // the overdue timer runs now and records the spell
	e.waitFor("spell recorded by the timer", func() bool { return e.a.silenceSeq.Load() == seq+1 })
	close(hold)

	f.drained()
	e.waitFor("new generation", func() bool { return e.snap().Generation > gen })
	require.Equal(t, uint32(20), newestSegmentSamples(e), "no sample of the first post-gap GOP was lost")
	require.Equal(t, seq+1, e.a.silenceSeq.Load(), "one fence for the spell")
}

// The timer runs while the worker is inside Push: the obsolete output (a
// pre-gap segment) is not published, and the stream recovers with the first
// complete post-gap GOP in a new generation.
func TestTimerDuringPushDropsTheObsoleteOutputAndRecovers(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	segs, gen := e.snap().Segments, e.snap().Generation
	seq := e.a.silenceSeq.Load()

	release := holdClosingKey(t, e, f) // the worker is between Push and the commit of a key
	e.clock.Advance(3 * time.Second)   // the timers run: the silent spell is recorded during Push
	e.waitFor("spell recorded during push", func() bool { return e.a.silenceSeq.Load() == seq+1 })
	release()
	f.drained()
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, segs, e.snap().Segments, "the obsolete output was not published")
	require.Equal(t, gen, e.snap().Generation)

	f.i += 10 - f.i%10
	f.push(21)
	f.drained()
	e.waitFor("new generation", func() bool { return e.snap().Generation > gen })
	require.Equal(t, uint32(20), newestSegmentSamples(e), "the first complete post-gap GOP was kept")
	require.Equal(t, seq+1, e.a.silenceSeq.Load(), "one fence for the spell")
}

// A grace fence still invalidates a key that was already popped: the worker
// rechecks the input epoch before it acts on the item.
func TestGraceFenceInvalidatesAnAlreadyPoppedKey(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	segs := e.snap().Segments

	f.i += 10 - f.i%10
	hold, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookAfterEpoch = func() { once.Do(func() { close(entered); <-hold }) }
	t.Cleanup(func() { testHookAfterEpoch = nil })

	f.push(21)
	<-entered
	e.clock.Advance(16 * time.Second) // grace expires while the key is in the worker's hands
	e.waitState(stateOutage)
	close(hold)
	f.drained()
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, segs, e.snap().Segments, "nothing of the fenced input is published")
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)
}
