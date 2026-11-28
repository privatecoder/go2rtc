package livehls

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// ---- the tap source against a scripted stream ----

type tapEnv struct {
	mu        sync.Mutex
	events    []string
	receivers []*core.Receiver
	attempts  atomic.Int32
	failFirst int32         // the first n attaches after the first fail
	gate      chan struct{} // attach #2 blocks until closed
	attaches  atomic.Int32
	detaches  atomic.Int32
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		require.True(t, time.Now().Before(deadline), "timeout: %s", what)
		time.Sleep(time.Millisecond)
	}
}

func rawH265() *core.Codec {
	return &core.Codec{Name: core.CodecH265, ClockRate: 90000, PayloadType: core.PayloadTypeRAW}
}

func (e *tapEnv) log(s string) { e.mu.Lock(); e.events = append(e.events, s); e.mu.Unlock() }
func (e *tapEnv) evs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.events...)
}
func (e *tapEnv) recv(i int) *core.Receiver {
	e.mu.Lock()
	defer e.mu.Unlock()
	if i >= len(e.receivers) {
		return nil
	}
	return e.receivers[i]
}

func (e *tapEnv) deps() *Deps {
	return &Deps{
		Scheme: "bc",
		Attach: func(_ *streams.Stream, c core.Consumer) error {
			n := e.attempts.Add(1)
			if n == 2 && e.gate != nil {
				<-e.gate
			}
			if n > 1 && n <= 1+e.failFirst {
				e.log("attach-failed")
				return errors.New("camera busy")
			}
			r := core.NewReceiver(nil, rawH265())
			m := c.GetMedias()[0]
			if err := c.AddTrack(m, m.Codecs[0], r); err != nil {
				return err
			}
			e.mu.Lock()
			e.receivers = append(e.receivers, r)
			e.mu.Unlock()
			e.attaches.Add(1)
			e.log("attach")
			return nil
		},
		Detach: func(_ *streams.Stream, c core.Consumer) {
			_ = c.Stop() // like Stream.RemoveConsumer
			e.detaches.Add(1)
			e.log("detach")
		},
	}
}

func newTap(t *testing.T, e *tapEnv) (*tapSource, *ingress) {
	t.Helper()
	in, _ := newTestIngress(defaultLimits())
	tap := newTapSource(e.deps(), in).(*tapSource)
	require.NoError(t, tap.Attach(nil))
	t.Cleanup(func() { tap.Detach(nil); tap.Close() })
	return tap, in
}

func TestTapAttachesAsAnOrdinaryReader(t *testing.T) {
	e := &tapEnv{}
	tap, in := newTap(t, e)
	r := e.recv(0)
	st, _ := tap.State()
	require.Equal(t, srcReady, st.Kind)
	require.NotZero(t, st.Epoch)
	require.Len(t, r.Senders(), 1, "the stream counts the alias as a reader of the receiver")

	r.Input(&core.Packet{Payload: []byte{1, 2, 3}})
	n, _ := in.queued()
	require.Equal(t, 1, n)

	tap.Detach(nil)
	require.Empty(t, r.Senders(), "no reader is left behind")
	r.Input(&core.Packet{Payload: []byte{1}})
	n, _ = in.queued()
	require.Equal(t, 1, n, "the observer is gone")
	require.Equal(t, int32(1), e.detaches.Load())
}

func TestTapEndOfReceiverInvalidatesSynchronouslyThenReattachesAddBeforeRemove(t *testing.T) {
	e := &tapEnv{}
	tap, in := newTap(t, e)
	r1 := e.recv(0)
	st1, _ := tap.State()

	r1.Close() // the connection ended for good
	st, _ := tap.State()
	require.Equal(t, srcLost, st.Kind, "the state changed inside Close, not later")
	require.Greater(t, st.Epoch, st1.Epoch)
	require.False(t, in.live(st1.Epoch), "old queued work is dead at once")

	eventually(t, "re-attach", func() bool { return e.attaches.Load() == 2 && e.detaches.Load() == 1 })
	require.Equal(t, []string{"attach", "attach", "detach"}, e.evs(), "the new consumer is added first, the old one removed after")
	st2, _ := tap.State()
	require.Equal(t, srcReady, st2.Kind)
	require.Greater(t, st2.Epoch, st.Epoch)

	e.recv(1).Input(&core.Packet{Payload: []byte{9}})
	n, _ := in.queued()
	require.Equal(t, 1, n)

	tap.Detach(nil)
	require.Equal(t, e.attaches.Load(), e.detaches.Load(), "one removal per successful add")
}

func TestTapRetriesAFailedReattachWithBackoff(t *testing.T) {
	e := &tapEnv{failFirst: 1}
	tap, _ := newTap(t, e)
	e.recv(0).Close()
	eventually(t, "second add after one failure", func() bool { return e.attaches.Load() == 2 && e.detaches.Load() == 1 })
	require.Equal(t, []string{"attach", "attach-failed", "attach", "detach"}, e.evs())
	st, _ := tap.State()
	require.Equal(t, srcReady, st.Kind)
}

func TestTapDetachWaitsForAnInFlightReattachAndRemovesIt(t *testing.T) {
	e := &tapEnv{gate: make(chan struct{})}
	tap, _ := newTap(t, e)
	e.recv(0).Close()
	eventually(t, "re-attach in flight", func() bool { return e.attempts.Load() == 2 })

	done := make(chan struct{})
	go func() { tap.Detach(nil); close(done) }()
	select {
	case <-done:
		t.Fatal("Detach returned while an add was still in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(e.gate)
	within(t, "Detach", func() { <-done })
	require.Equal(t, int32(2), e.attaches.Load())
	require.Equal(t, int32(2), e.detaches.Load(), "the add that raced the detach was removed too, exactly once")
}

func TestTapReplaceMovesTheObserverBeforeTheNewPathCanDeliver(t *testing.T) {
	e := &tapEnv{}
	tap, in := newTap(t, e)
	r1 := e.recv(0)
	st1, _ := tap.State()

	r2 := core.NewReceiver(nil, rawH265())
	r1.Replace(r2)
	st2, _ := tap.State()
	require.Equal(t, srcReady, st2.Kind)
	require.Greater(t, st2.Epoch, st1.Epoch)
	require.Len(t, r2.Senders(), 1, "the reader moved with the children, exactly one")

	r2.Input(&core.Packet{Payload: []byte{1}})
	n, _ := in.queued()
	require.Equal(t, 1, n)
	it, _ := in.pop()
	require.Equal(t, st2.Epoch, it.srcEpoch)
	require.Zero(t, e.detaches.Load(), "a same-lease replacement needs no new add")
}

func TestTapReplaceByAnUnsupportedTrackMakesTheSourceUnsupported(t *testing.T) {
	e := &tapEnv{}
	tap, in := newTap(t, e)
	r1 := e.recv(0)
	st1, _ := tap.State()
	r2 := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000, PayloadType: 96}) // packetized
	r1.Replace(r2)
	st, _ := tap.State()
	require.Equal(t, srcUnsupported, st.Kind)
	require.Greater(t, st.Epoch, st1.Epoch)
	r2.Input(&core.Packet{Payload: []byte{1}})
	n, _ := in.queued()
	require.Zero(t, n)
}

func TestTapAttachFailsIfTheReceiverAlreadyEnded(t *testing.T) {
	in, _ := newTestIngress(defaultLimits())
	tap := newTapSource(&Deps{Scheme: "bc"}, in).(*tapSource)
	c := &tapConsumer{s: tap}
	r := core.NewReceiver(nil, rawH265())
	r.Close() // ended before the consumer could bind
	require.Error(t, c.AddTrack(nil, r.Codec, r))
	require.Empty(t, r.Senders())
	st, _ := tap.State()
	require.NotEqual(t, srcReady, st.Kind)

	// a receiver replaced before the bind: the add fails and is retried by the alias
	c2 := &tapConsumer{s: tap}
	r1, r2 := core.NewReceiver(nil, rawH265()), core.NewReceiver(nil, rawH265())
	r1.Replace(r2)
	require.Error(t, c2.AddTrack(nil, r1.Codec, r1))
	require.Empty(t, r1.Senders())
}

func TestTapCloseIsIdempotentAndFencesTheQueue(t *testing.T) {
	e := &tapEnv{}
	tap, in := newTap(t, e)
	r := e.recv(0)
	tap.Close()
	tap.Close()
	st, _ := tap.State()
	require.Equal(t, srcClosed, st.Kind)
	r.Input(&core.Packet{Payload: []byte{1}})
	n, _ := in.queued()
	require.Zero(t, n)
	tap.Detach(nil)
	tap.Detach(nil)
	require.Equal(t, int32(1), e.detaches.Load())
}

// ---- protection with the real registry ----

func TestRealStreamIsProtectedWhileTheModuleRunsAndReleasedOnClose(t *testing.T) {
	cam := &sharedCamera{}
	url := sharedScheme + "://protected"
	sharedCams.Store(url, cam)
	t.Cleanup(func() { sharedCams.Delete(url) })
	stream, err := streams.New("prot/main", url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = streams.Delete("prot/main") })

	cfg := defaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Streams = map[string]AliasConfig{"prot": {Stream: "prot/main", Warm: true}}
	svc, err := New(cfg, Deps{Logger: zerolog.Nop(), Scheme: sharedScheme})
	require.NoError(t, err)
	require.True(t, stream.Protected())
	require.NoError(t, svc.Start())
	t.Cleanup(svc.Close)
	a := svc.aliases["prot"]
	eventually(t, "attached", func() bool { return a.snapshot().Attached })

	// every source change is refused: the alias is never bound to a substitute
	_, err = streams.Patch("prot/main", sharedScheme+"://other")
	require.ErrorIs(t, err, streams.ErrProtected)
	_, err = streams.New("prot/main", sharedScheme+"://other")
	require.ErrorIs(t, err, streams.ErrProtected)
	require.ErrorIs(t, streams.Delete("prot/main"), streams.ErrProtected)
	_, err = streams.Patch("side", "prot/main")
	require.ErrorIs(t, err, streams.ErrProtected)
	require.ErrorIs(t, stream.AddProducer(&nullProducer{}), streams.ErrProtected)
	require.ErrorIs(t, stream.Play("lhshared://x"), streams.ErrProtected)

	// ordinary readers join the one session as always
	reader := &legacyReader{}
	require.NoError(t, stream.AddConsumer(reader))
	dials, _, peak := cam.stats()
	require.Equal(t, 1, dials)
	require.Equal(t, 1, peak)
	stream.RemoveConsumer(reader)

	svc.Close()
	require.False(t, stream.Protected(), "the module releases its hold")
	require.NoError(t, streams.Delete("prot/main"))
}

func TestFailedConfigurationReleasesTheHolds(t *testing.T) {
	ok := streams.NewStream("lhtest://192.168.1.50")
	bad := streams.NewStream("rtsp://192.168.1.50/cam")
	cfg := testConfig()
	cfg.Streams = map[string]AliasConfig{"a": {Stream: "ok"}, "b": {Stream: "bad"}}
	byName := map[string]*streams.Stream{"ok": ok, "bad": bad}
	_, err := New(cfg, Deps{Scheme: "lhtest", Protect: func(n string) (*streams.Stream, error) {
		byName[n].Protect()
		return byName[n], nil
	}})
	require.Error(t, err)
	require.False(t, ok.Protected())
	require.False(t, bad.Protected())
}
