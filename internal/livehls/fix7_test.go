package livehls

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Fix 7 row 4: pre-silence work (a held closing key and the backlog queued
// behind it) must not manufacture a recovery after the silence boundary.
func TestPreSilenceBacklogDoesNotPublishFalseRecovery(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	segs, gen := e.snap().Segments, e.snap().Generation

	hold, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookBeforePublish = func() { once.Do(func() { close(entered); <-hold }) }
	t.Cleanup(func() { testHookBeforePublish = nil })

	f.push(1) // the key that closes the open segment: its publication is held
	<-entered
	f.push(31) // pre-silence pictures queued behind it, including two keys

	e.clock.Advance(5 * time.Second) // the silence timer fires; no new frame follows
	close(hold)
	f.drained()
	time.Sleep(50 * time.Millisecond)

	require.Equal(t, segs, e.snap().Segments, "no segment from before the boundary is published")
	require.Equal(t, gen, e.snap().Generation, "no recovery generation")

	e.clock.Advance(11 * time.Second) // beyond the original grace
	e.waitState(stateOutage)
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)
}

// Fix 7 row 3 (unit): a bind that finds its receiver already replaced fails
// without leaving a provisional binding on the successor.
func TestFailedBindLeavesNothingOnTheSuccessor(t *testing.T) {
	in, _ := newTestIngress(defaultLimits())
	tap := newTapSource(&Deps{Scheme: "bc"}, in).(*tapSource)
	c := &tapConsumer{s: tap}
	r1, r2 := core.NewReceiver(nil, rawH265()), core.NewReceiver(nil, rawH265())
	r1.Replace(r2) // the connection moved on before the consumer could bind
	require.Error(t, c.AddTrack(nil, r1.Codec, r1))
	require.Empty(t, r1.Senders())
	require.Empty(t, r2.Senders(), "no provisional sender stays on the successor")
	st, _ := tap.State()
	require.NotEqual(t, srcReady, st.Kind)
}

// gatedConsumer pauses the add between obtaining the receiver and binding it.
type gatedConsumer struct {
	core.Consumer
	entered, gate chan struct{}
	fail          bool
}

func (g *gatedConsumer) AddTrack(m *core.Media, c *core.Codec, r *core.Receiver) error {
	close(g.entered)
	<-g.gate
	if g.fail {
		// The reader's binding survives a reconnect (the readers are bound to the
		// producer's own binding receiver), so the failure of the add is the
		// consumer's own here: the admission is rolled back across the reconnect.
		return errors.New("test: the add fails after the reconnect")
	}
	return g.Consumer.AddTrack(m, c, r)
}

// Fix 7 row 3 (public sequence): the HLS add is paused holding R1, the camera
// reconnects (an ordinary reader moves to R2), the ordinary reader leaves while
// the add is pending, the add fails. The last-reader check must run after the
// rollback: no session stays, and a reader after a same-URL PUT shares one.
func TestFailedLateAttachLeavesNoCameraSession(t *testing.T) {
	cam := &sharedCamera{}
	url := sharedScheme + "://late"
	sharedCams.Store(url, cam)
	t.Cleanup(func() { sharedCams.Delete(url) })
	stream, err := streams.New("late/main", url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = streams.Delete("late/main") })

	frigate := &legacyReader{}
	require.NoError(t, stream.AddConsumer(frigate))

	entered, gate := make(chan struct{}), make(chan struct{})
	clock := newFakeClock() // no retry timer fires during the test
	cfg := defaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Streams = map[string]AliasConfig{"late": {Stream: "late/main", Warm: true}}
	svc, err := New(cfg, Deps{Logger: zerolog.Nop(), Scheme: sharedScheme, Clock: clock,
		Attach: func(s *streams.Stream, c core.Consumer) error {
			return s.AddConsumer(&gatedConsumer{Consumer: c, entered: entered, gate: gate, fail: true})
		}})
	require.NoError(t, err)
	require.NoError(t, svc.Start())
	t.Cleanup(svc.Close)
	<-entered

	old := cam.last()
	old.end() // the camera drops: the producer redials and moves the readers to R2
	eventually(t, "redial", func() bool { d, _, _ := cam.stats(); return d == 2 })
	eventually(t, "R2", func() bool { return cam.last() != old && cam.last().receiver() != nil })
	stream.RemoveConsumer(frigate) // the last ordinary reader leaves while the HLS add is pending
	close(gate)

	eventually(t, "the failed add released its reader", func() bool { _, active, _ := cam.stats(); return active == 0 })
	require.Empty(t, cam.last().receiver().Senders(), "no receiver child is left behind")

	svc.Close()
	_, active, _ := cam.stats()
	require.Zero(t, active)

	// a same-URL PUT, then an ordinary reader: one session, not two
	repl, err := streams.New("late/main", url)
	require.NoError(t, err)
	reader := &legacyReader{}
	require.NoError(t, repl.AddConsumer(reader))
	_, active, peak := cam.stats()
	require.Equal(t, 1, active)
	require.Equal(t, 1, peak)
	repl.RemoveConsumer(reader)
}

// Fix 7 row 6: an automatic teardown after a permanent listener failure
// releases the protection once the workers have joined, without Close.
func TestListenerFailureReleasesTheProtection(t *testing.T) {
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	gate := make(chan struct{})
	var captured *streams.Stream
	e := newFakeEnv(t, cfg, func(d *Deps) {
		orig := d.Protect
		d.Protect = func(n string) (*streams.Stream, error) {
			s, err := orig(n)
			captured = s
			return s, err
		}
		d.Listen = func(addr string) (net.Listener, error) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			return failingListener{ln, gate}, err
		}
	})
	e.readyOnAttach()
	require.True(t, captured.Protected(), "protected by construction, before anything starts")
	require.NoError(t, e.svc.Start())
	e.waitFor("attached", func() bool { return e.snap().Attached })
	require.True(t, captured.Protected())

	close(gate)
	e.waitFor("self-shutdown", e.svc.isClosed)
	eventually(t, "hold released after the workers joined", func() bool { return !captured.Protected() })
	require.Equal(t, e.attaches.Load(), e.detaches.Load())
}

// Fix 8 row 4: silence is judged at commit from arrival stamps, whatever the
// timers did (reviewer's two schedules).

// holdClosingKey pumps until live, then holds the publication of the next
// segment-closing key and returns the release function.
func holdClosingKey(t *testing.T, e *testEnv, f *feeder) (release func()) {
	hold, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookBeforePublish = func() { once.Do(func() { close(entered); <-hold }) }
	t.Cleanup(func() { testHookBeforePublish = nil })
	f.push(1)
	<-entered
	return func() { close(hold) }
}

func TestSilenceVariantWorkerResumesBeforeTheDelayedTimer(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	segs, gen := e.snap().Segments, e.snap().Generation

	release := holdClosingKey(t, e, f)
	f.push(31)
	e.clock.Skip(4 * time.Second) // wall time passes, the overdue timer callbacks have not run
	release()
	f.drained()
	time.Sleep(50 * time.Millisecond)

	require.Equal(t, segs, e.snap().Segments, "stale backlog publishes nothing")
	require.Equal(t, gen, e.snap().Generation)

	e.clock.Advance(16 * time.Second)
	e.waitState(stateOutage)
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)
}

func TestSilenceVariantTimersRunWhileTheWorkerIsStalled(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	segs, gen := e.snap().Segments, e.snap().Generation

	release := holdClosingKey(t, e, f)
	for i := 0; i < 80; i++ { // four seconds of pictures every 50 ms while the worker is stalled
		f.push(1)
		e.clock.Advance(50 * time.Millisecond)
	}
	e.clock.Advance(4 * time.Second) // then four seconds without any input, timers on time
	release()
	f.drained()
	time.Sleep(50 * time.Millisecond)

	require.Equal(t, segs, e.snap().Segments)
	require.Equal(t, gen, e.snap().Generation)

	e.clock.Advance(16 * time.Second)
	e.waitState(stateOutage)
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)
}

// Fix 8 row 1 (public sequence): door -> A and garden -> B; at the boundary a
// link request door -> garden is refused once the module has protected door, so
// the first HLS segments come from A and B is never dialed.
func TestBoundaryLinkRequestCannotRedirectTheAlias(t *testing.T) {
	camA, camB := &sharedCamera{}, &sharedCamera{}
	urlA, urlB := sharedScheme+"://door-a", sharedScheme+"://garden-b"
	sharedCams.Store(urlA, camA)
	sharedCams.Store(urlB, camB)
	t.Cleanup(func() { sharedCams.Delete(urlA); sharedCams.Delete(urlB) })
	door, err := streams.New("door", urlA)
	require.NoError(t, err)
	_, err = streams.New("garden", urlB)
	require.NoError(t, err)
	t.Cleanup(func() { _ = streams.Delete("door"); _ = streams.Delete("garden") })

	// an ordinary reader holds the session of A before the module protects (same-name PUT probe)
	reader := &legacyReader{}
	require.NoError(t, door.AddConsumer(reader))

	cfg := defaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Streams = map[string]AliasConfig{"door": {Stream: "door", Warm: true}}
	svc, err := New(cfg, Deps{Logger: zerolog.Nop(), Scheme: sharedScheme}) // the early step
	require.NoError(t, err)
	t.Cleanup(svc.Close)

	_, err = streams.Patch("door", "garden") // the request that used to win the race
	require.ErrorIs(t, err, streams.ErrProtected)
	_, err = streams.New("door", urlA) // the same-name, same-URL PUT
	require.ErrorIs(t, err, streams.ErrProtected)

	require.NoError(t, svc.Start())
	a := svc.aliases["door"]
	eventually(t, "attached", func() bool { return a.snapshot().Attached })
	eventually(t, "A's receiver", func() bool { return camA.last().receiver() != nil })
	pushRaw(camA.last(), loadFixture(t, "hevc_main.h265", true).aus[0], 90000)

	dialsA, activeA, peakA := camA.stats()
	dialsB, _, _ := camB.stats()
	require.Equal(t, 1, dialsA)
	require.Equal(t, 1, activeA)
	require.Equal(t, 1, peakA, "one session to A however the startup raced")
	require.Zero(t, dialsB, "B is never dialed for door")
	door.RemoveConsumer(reader)
}
