package livehls

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all round 3, item 1: the original clock-boundary schedule. The offer's
// clock call captured a time 1 ms before the grace deadline and is held; the
// alias then expires (fence + flush, 503). When the offer resumes it must still
// belong to the OLD input: the epoch is read before the clock.
func clockBoundaryEnv(t *testing.T) (e *testEnv, f *feeder, deadline time.Time) {
	e = newFakeEnv(t, testConfig(), nil)
	e.a.cfg.Warm = true
	e.readyOnAttach()
	e.a.mu.Lock()
	e.a.maybeStartLocked()
	e.a.mu.Unlock()
	t.Cleanup(e.svc.Close)
	f = e.feeder(loadFixture(t, "hevc_main.h265", true))
	e.waitFor("attached", func() bool { return e.snap().Attached })
	f.pump(6)
	e.waitState(stateLive)
	e.a.mu.Lock()
	deadline = e.a.lastPublish.Add(e.svc.cfg.OutageGrace)
	e.a.mu.Unlock()
	e.advanceTo(deadline.Add(-time.Millisecond))
	return
}

func TestClockBoundaryOpenerCannotCrossTheGraceFence(t *testing.T) {
	e, f, deadline := clockBoundaryEnv(t)
	before := e.snap()

	gate, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	now := e.clock.Now
	f.src.in.now = func() time.Time {
		ts := now() // the time before the deadline...
		close(gate)
		<-release // ...and the offer is held right after the clock call
		return ts
	}
	go func() { f.push(1); close(done) }()
	<-gate

	e.advanceTo(deadline.Add(time.Millisecond))
	e.waitState(stateOutage)
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)

	close(release)
	<-done
	f.src.in.now = now
	f.drained()
	f.push(20)
	f.drained()
	time.Sleep(50 * time.Millisecond)

	after := e.snap()
	require.Equal(t, before.Segments, after.Segments, "the pre-outage opener published nothing")
	require.Equal(t, before.Generation, after.Generation)
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)
}

// The same boundary with a stale oversized offer: it charges neither a loss nor a drop.
func TestClockBoundaryOversizedOfferChargesNothing(t *testing.T) {
	e, f, deadline := clockBoundaryEnv(t)
	lossBefore, droppedBefore := f.src.in.loss.Load(), f.src.in.dropped.Load()

	gate, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	now := e.clock.Now
	f.src.in.now = func() time.Time {
		ts := now()
		close(gate)
		<-release
		return ts
	}
	go func() {
		f.src.in.offer(f.epoch, &core.Packet{Payload: make([]byte, 5<<20)}) // larger than max AU
		close(done)
	}()
	<-gate
	e.advanceTo(deadline.Add(time.Millisecond))
	e.waitState(stateOutage)
	close(release)
	<-done
	f.src.in.now = now

	require.Equal(t, lossBefore, f.src.in.loss.Load(), "a stale offer must not charge the new input")
	require.Equal(t, droppedBefore, f.src.in.dropped.Load())
	require.Zero(t, e.snap().QueueLosses)
}
