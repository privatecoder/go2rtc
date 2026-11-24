package livehls

import (
	"bufio"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	mediahls "github.com/AlexxIT/go2rtc/pkg/livehls"
	"github.com/AlexxIT/go2rtc/pkg/yaml"
	"github.com/stretchr/testify/require"
)

// warmEnv starts a warm alias whose attach succeeds with a ready raw H.265 source.
func warmEnv(t *testing.T, tune func(*Deps)) (*testEnv, *feeder) {
	t.Helper()
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, tune)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	return e, e.feeder(loadFixture(t, "hevc_main.h265", true))
}

// ---- scope: exactly one configured bc:// source ----

func TestScopeIsEnforcedAtConfigurationTime(t *testing.T) {
	cfg := testConfig()
	cfg.Streams = map[string]AliasConfig{"frontdoor": {Stream: "x"}}
	build := func(s *streams.Stream) error {
		_, err := New(cfg, Deps{Protect: func(string) (*streams.Stream, error) { s.Protect(); return s, nil }})
		if err == nil {
			require.True(t, s.Protected(), "an eligible alias protects its stream")
		} else {
			require.False(t, s.Protected(), "a rejected configuration releases its holds")
		}
		return err
	}

	// eligible: one configured bc:// source; New has no side effect
	require.NoError(t, build(streams.NewStream("bc://user:pw@192.168.1.50?stream=main")))

	// not bc://: the whole module is rejected, the reason names the alias and never the URL
	err := build(streams.NewStream("rtsp://user:secret@192.168.1.50/cam"))
	require.Error(t, err)
	require.Contains(t, err.Error(), `"frontdoor"`)
	require.NotContains(t, err.Error(), "secret")
	require.NotContains(t, err.Error(), "192.168.1.50")

	// more than one configured source
	require.Error(t, build(streams.NewStream([]string{"bc://a", "bc://b"})))
	// a dynamic publisher in the list
	dyn := streams.NewStream("bc://a")
	require.NoError(t, dyn.AddProducer(newCameraConn()))
	require.Error(t, build(dyn))
	// an empty host and an opaque URL
	require.Error(t, build(streams.NewStream("bc://")))
	require.Error(t, build(streams.NewStream("bc:opaque")))
	// a source template that is not a concrete bc:// URL
	require.Error(t, build(streams.NewStream("{input}")))
}

// newCameraConn is a minimal producer used as a dynamic publisher.
func newCameraConn() core.Producer { return &nullProducer{} }

type nullProducer struct{}

func (nullProducer) GetMedias() []*core.Media { return nil }
func (nullProducer) GetTrack(*core.Media, *core.Codec) (*core.Receiver, error) {
	return nil, errors.New("no")
}
func (nullProducer) Start() error { return nil }
func (nullProducer) Stop() error  { return nil }

func TestPacketizedVideoIsNotSupported(t *testing.T) {
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.hook = func(f *fakeSource) error {
		f.set(srcReady, core.Codec{Name: core.CodecH265, ClockRate: 90000, PayloadType: 96})
		return nil
	}
	require.NoError(t, e.svc.Start())
	e.waitFor("attached", func() bool { return e.snap().Attached })
	e.waitState(stateDegraded)
	require.Contains(t, e.snap().Reason, "unsupported")
	require.Zero(t, e.snap().Segments)
}

// ---- stage 3: raw silence by ingress time ----

func TestSilenceFenceByIngressTimeWithDelayedTimer(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	epoch := e.a.silenceSeq.Load()
	gen := e.snap().Generation

	// a gap longer than 2 x target while every timer callback is late
	e.clock.Skip(5 * time.Second)
	f.push(1) // the key AU that exposes the gap: a post-gap, complete, independent AU
	f.drained()
	e.waitFor("fence", func() bool { return e.a.silenceSeq.Load() == epoch+1 })
	require.Equal(t, epoch+1, e.a.silenceSeq.Load(), "fenced once per spell, the input epoch advanced")

	// and it starts the next generation
	f.pump(6)
	e.waitState(stateLive)
	require.Greater(t, e.snap().Generation, gen)
	require.Equal(t, epoch+1, e.a.silenceSeq.Load(), "no second fence for the same spell")
}

func TestSilenceFenceFromActivationAndRejectedAUsDoNotResetSilence(t *testing.T) {
	e, f := warmEnv(t, nil)
	e.waitFor("attached", func() bool { return e.snap().Attached })
	epoch := e.a.silenceSeq.Load()

	e.clock.Skip(3 * time.Second) // nothing ever arrived since the activation; timers late
	f.i = 1                       // non-key AUs only: they are ignored while waiting for a key
	f.push(3)
	f.drained()
	e.waitFor("fence", func() bool { return e.a.silenceSeq.Load() == epoch+1 })

	e.a.mu.Lock()
	haveUsable := e.a.run.haveUsable
	handled := e.a.run.silenceHandled
	e.a.mu.Unlock()
	require.False(t, haveUsable, "an AU ignored while waiting is not usable video, even though Push returned no error")
	require.True(t, handled)
	f.push(3)
	f.drained()
	require.Equal(t, epoch+1, e.a.silenceSeq.Load(), "still one fence for the spell")
}

// ---- stage 3: grace and idle enforced at publication ----

func TestPublicationAppliesGraceBetweenPushAndCommit(t *testing.T) {
	for _, fire := range []bool{false, true} {
		name := "delayedCallback"
		if fire {
			name = "callbackFiredInTheGap"
		}
		t.Run(name, func(t *testing.T) {
			e, f := warmEnv(t, nil)
			f.pump(4)
			e.waitSegments(1)
			f.drained()
			require.Equal(t, uint64(1), e.snap().Segments)
			seq := e.snap().Sequence

			var fired atomic.Bool
			testHookBeforePublish = func() {
				if fired.CompareAndSwap(false, true) {
					if fire {
						e.clock.Advance(20 * time.Second) // callbacks run: grace expires in the gap
					} else {
						e.clock.Skip(20 * time.Second) // the time passes, the callback has not run
					}
				}
			}
			t.Cleanup(func() { testHookBeforePublish = nil })

			f.push(1) // the key AU that completes the next segment
			f.drained()
			e.waitFor("hook", fired.Load)
			e.waitState(stateOutage)
			require.Equal(t, uint64(1), e.snap().Segments, "the completed segment must not refresh the expired generation")
			require.Equal(t, seq, e.snap().Sequence)
		})
	}
}

func TestPublicationAppliesIdleBetweenPushAndCommit(t *testing.T) {
	cfg := testConfig()
	cfg.Idle = 5 * time.Second
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	done := make(chan resp, 1)
	go func() { done <- e.get("/frontdoor.m3u8") }()
	f := e.feeder(loadFixture(t, "hevc_main.h265", true))
	f.pump(4)
	<-done
	e.waitSegments(1)

	var fired atomic.Bool
	testHookBeforePublish = func() {
		if fired.CompareAndSwap(false, true) {
			e.clock.Skip(10 * time.Second) // idle expires in the gap, its callback is late
		}
	}
	t.Cleanup(func() { testHookBeforePublish = nil })
	f.push(1)
	e.waitFor("hook", fired.Load)
	e.waitState(stateIdle)
	require.Equal(t, uint64(1), e.snap().Segments)
}

// ---- stage 3: stale callbacks, capacity, loss on the wake ----

func TestStaleSourceCallbackNeverTouchesTheQueue(t *testing.T) {
	in, _ := newTestIngress(queueLimits{rawAUs: 4, bytes: 100, maxAU: 40})
	tap := newTapSource(&Deps{Scheme: "bc"}, in).(*tapSource)
	c := &tapConsumer{s: tap}

	r1 := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000, PayloadType: core.PayloadTypeRAW})
	require.NoError(t, c.AddTrack(nil, r1.Codec, r1))
	st1, _ := tap.State()
	require.Equal(t, srcReady, st1.Kind)

	// the connection is replaced: the observer moves to the new receiver
	r2 := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000, PayloadType: core.PayloadTypeRAW})
	r1.Replace(r2)
	st2, _ := tap.State()
	require.Equal(t, srcReady, st2.Kind)
	require.Greater(t, st2.Epoch, st1.Epoch, "the epoch moved synchronously inside Replace")

	// a retired tap's callback in flight delivers an oversized AU and capacity-filling ones:
	// nothing is consumed, no loss
	for i := 0; i < 10; i++ {
		in.offer(st1.Epoch, &core.Packet{Payload: make([]byte, 90)})
	}
	n, b := in.queued()
	require.Zero(t, n)
	require.Zero(t, b)
	require.Zero(t, in.loss.Load(), "a stale callback must not advance the current source's loss epoch")

	// the old receiver no longer reaches the queue, the new one does
	r1.Input(&core.Packet{Payload: make([]byte, 10)})
	n, _ = in.queued()
	require.Zero(t, n)
	r2.Input(&core.Packet{Payload: make([]byte, 10)})
	n, _ = in.queued()
	require.Equal(t, 1, n)

	// packetized video is never bound
	r3 := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000, PayloadType: 96})
	c2 := &tapConsumer{s: newTapSource(&Deps{Scheme: "bc"}, in).(*tapSource)}
	require.Error(t, c2.AddTrack(nil, r3.Codec, r3))
}

func TestLossIsConsumedOnTheWakeEvenIfNoLaterAUArrives(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(4)
	e.waitState(stateLive)

	// the very last packet is dropped for size: no later AU follows
	f.src.in.offer(f.epoch, &core.Packet{Payload: make([]byte, 5<<20)})
	e.waitFor("loss consumed", func() bool { return e.snap().QueueLosses == 1 })
	e.waitState(stateDegraded)
	require.Contains(t, e.snap().Reason, "overflow")
}

// ---- stage 3: retired URLs share the alias byte budget ----

func TestRetiredObjectsAreChargedToTheAliasBudget(t *testing.T) {
	e := newFakeEnv(t, testConfig(), func(d *Deps) { d.RetainBytes = 300 })
	a := e.a
	now := e.clock.Now()
	gen := func(g uint64) (mediahls.NewGeneration, mediahls.Segment) {
		return mediahls.NewGeneration{Gen: g, Init: make([]byte, 28)},
			mediahls.Segment{Gen: g, Data: make([]byte, 100), DurationTicks: 90000}
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	ng, seg := gen(1)
	require.True(t, a.win.ApplyFirst(ng, seg, now)) // 128 bytes
	a.retireLocked(now)                             // promised until its deadline, window now empty
	require.Equal(t, 128, a.retiredBytes(now))

	ng, seg = gen(2)
	require.True(t, a.win.ApplyFirst(ng, seg, now), "128 + 128 fits 300") // window 128 + retired 128
	a.retireLocked(now)                                                   // the second generation retired too: 256 promised

	ng, seg = gen(3)
	require.False(t, a.win.ApplyFirst(ng, seg, now), "256 promised + 128 exceeds 300: refused, nothing deleted")
	require.Equal(t, 256, a.retiredBytes(now))
	_, ok := a.win.Playlist(now)
	require.False(t, ok)

	// admitted again once the promises expired
	later := now.Add(time.Hour)
	require.Zero(t, a.retiredBytes(later))
	require.True(t, a.win.ApplyFirst(ng, seg, later))
	// subsequent segments are charged too
	require.False(t, a.win.Apply(mediahls.Segment{Gen: 3, Data: make([]byte, 300), DurationTicks: 90000}, later))
}

// ---- stage 3: one attach/teardown owner ----

func TestTerminalCleanupKeepsTheAliasBusyUntilDetachFinishes(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	e.readyOnAttach()
	gate := make(chan struct{})

	first := make(chan resp, 1)
	go func() { first <- e.get("/frontdoor.m3u8") }()
	f := e.feeder(loadFixture(t, "hevc_main.h265", true))
	e.detachGate = gate

	f.src.set(srcRemoved, h265Codec()) // terminal removal: detach #1 starts and blocks
	e.waitFor("cleanup", func() bool { e.a.mu.Lock(); defer e.a.mu.Unlock(); return e.a.cleaning == 1 })

	e.clock.Advance(9 * time.Second) // the first GET times out
	require.Equal(t, 503, (<-first).code)
	e.clock.Advance(40 * time.Second) // idle expiry releases the (already empty) run
	e.waitState(stateIdle)

	second := make(chan resp, 1)
	go func() { second <- e.get("/frontdoor.m3u8") }()
	e.waitFor("demand recorded", func() bool { e.a.mu.Lock(); defer e.a.mu.Unlock(); return e.a.waiters == 1 })
	time.Sleep(30 * time.Millisecond)
	require.Equal(t, int64(1), e.attaches.Load(), "no add while detach #1 is still running")
	require.Zero(t, e.detaches.Load())

	close(gate)
	e.waitFor("detach #1", func() bool { return e.detaches.Load() >= 1 })
	e.waitFor("add #2 after cleanup", func() bool { return e.attaches.Load() == 2 })
	e.clock.Advance(9 * time.Second)
	<-second
}

func TestWarmStartDoesNotOverwriteARunCreatedByAnEarlierGET(t *testing.T) {
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()

	first := make(chan resp, 1)
	go func() { first <- e.get("/frontdoor.m3u8") }() // the handler accepts requests before Start
	e.waitFor("run from the GET", func() bool { return e.attaches.Load() == 1 })

	require.NoError(t, e.svc.Start())
	time.Sleep(30 * time.Millisecond)
	require.Equal(t, int64(1), e.attaches.Load(), "exactly one owner: the warm start must not start a second run")
	e.clock.Advance(9 * time.Second)
	<-first
	e.svc.Close()
	require.Equal(t, e.attaches.Load(), e.detaches.Load())
}

func TestOneColdGETIsOneAddEvenWithShortIdle(t *testing.T) {
	cfg := testConfig()
	cfg.Idle = 100 * time.Millisecond
	cfg.StartupWait = time.Second
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()

	done := make(chan resp, 1)
	go func() { done <- e.get("/frontdoor.m3u8") }()
	e.waitFor("attach", func() bool { return e.snap().Attached })

	// the request is still waiting: its demand is not renewed by internal wakes, and
	// it keeps the alias wanted: no detach, no second add
	e.clock.Advance(500 * time.Millisecond)
	require.Equal(t, int64(1), e.attaches.Load())
	require.Zero(t, e.detaches.Load())

	e.clock.Advance(600 * time.Millisecond) // startup_wait ends: 503
	require.Equal(t, 503, (<-done).code)
	e.clock.Advance(time.Millisecond) // the idle deadline of the single request has long passed
	e.waitFor("release", func() bool { return e.detaches.Load() == 1 })
	require.Equal(t, int64(1), e.attaches.Load(), "one request, one add, one removal")
}

// ---- stage 3: shutdown after a permanent listener failure ----

type failingListener struct {
	net.Listener
	gate chan struct{} // the accept failure happens only after the gate opens
}

func (l failingListener) Accept() (net.Conn, error) {
	<-l.gate
	return nil, errors.New("permanent accept failure")
}

func TestListenerFailureFinishesShutdown(t *testing.T) {
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	gate := make(chan struct{})
	e := newFakeEnv(t, cfg, func(d *Deps) {
		d.Listen = func(addr string) (net.Listener, error) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			return failingListener{ln, gate}, err
		}
	})
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	// the warm alias is attached (a real lease) before the listener fails
	e.waitFor("attached", func() bool { return e.snap().Attached })
	require.Equal(t, int64(1), e.attaches.Load())
	close(gate)
	e.waitFor("self-shutdown", e.svc.isClosed) // the accept failure shuts the service down by itself

	within(t, "Close after a listener failure", e.svc.Close)
	within(t, "second Close", e.svc.Close)
	require.Equal(t, int64(1), e.detaches.Load(), "the live lease was removed exactly once")
	require.Equal(t, e.attaches.Load(), e.detaches.Load())
}

// within is like in the streams tests: fail instead of hanging.
func within(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("blocked: %s", what)
	}
}

// ---- stage 3: publication timing, config, bounded identity, OPTIONS * ----

func TestMissedPublicationIsDetectedAfterOneAndAHalfTargets(t *testing.T) {
	e, f := warmEnv(t, nil)
	e.waitFor("attached", func() bool { return e.snap().Attached })

	// starting, no first publication: 1.5 targets after the activation
	e.a.mu.Lock()
	activated := e.a.run.att.activatedAt
	e.a.mu.Unlock()
	e.advanceTo(activated.Add(1500 * time.Millisecond)) // at the threshold: not yet
	require.Equal(t, stateStarting, e.snap().State)
	e.advanceTo(activated.Add(1500*time.Millisecond + time.Nanosecond))
	e.waitState(stateDegraded)
	require.Contains(t, e.snap().Reason, "first publication")

	// live: 1.5 targets after the last publication
	f.pump(6)
	e.waitState(stateLive)
	last := e.lastPub()
	e.advanceTo(last.Add(1500 * time.Millisecond))
	require.Equal(t, stateLive, e.snap().State)
	e.advanceTo(last.Add(1500*time.Millisecond + time.Nanosecond))
	e.waitState(stateDegraded)
	require.Contains(t, e.snap().Reason, "no publication")
}

func TestTargetMustBeAnIntegerInRange(t *testing.T) {
	decode := func(doc string) (Config, error) {
		root := struct {
			LiveHLS Config `yaml:"livehls"`
		}{LiveHLS: defaultConfig()}
		err := yaml.Unmarshal([]byte(doc), &root)
		return root.LiveHLS, err
	}
	_, err := decode("livehls:\n  target: 1.75\n")
	require.Error(t, err, "a fractional target is rejected, not truncated")
	_, err = decode("livehls:\n  target: \"2\"\n")
	require.Error(t, err)
	_, err = decode("livehls:\n  target: 1.0\n")
	require.Error(t, err)
	c, err := decode("livehls:\n  target: 10\n")
	require.NoError(t, err)
	require.Equal(t, Seconds(10), c.Target)

	good := testConfig()
	good.Target = 11
	_, err = good.validate()
	require.Error(t, err, "documented cap: 1..10 seconds")
	good.Target = 10
	_, err = good.validate()
	require.NoError(t, err)
}

func TestValidationErrorsDoNotQuoteConfiguredValues(t *testing.T) {
	secret := "rtsp://user:topsecret@192.168.1.50/cam"
	for name, mod := range map[string]func(*Config){
		"listen": func(c *Config) { c.Listen = secret },
		"allow":  func(c *Config) { c.Allow = []string{secret} },
		"mapped": func(c *Config) { c.Allow = []string{"::ffff:10.0.0.0/104"} },
		"alias":  func(c *Config) { c.Streams = map[string]AliasConfig{secret: {Stream: "a"}} },
	} {
		c := testConfig()
		mod(&c)
		_, err := c.validate()
		require.Error(t, err, name)
		require.NotContains(t, err.Error(), "topsecret", name)
		require.NotContains(t, err.Error(), "192.168.1.50", name)
	}
}

func TestPublicIdentityStateStaysBoundedAcrossManyGenerations(t *testing.T) {
	// many LOCAL generations on ONE attachment and one source epoch: the
	// in-band SPS alternates, every change starts a new segmenter generation
	fx := loadFixture(t, "h264_high.h264", false)
	var spsA []byte
	for _, n := range fx.nals[0] {
		if n[0]&0x1f == 7 {
			spsA = n
		}
	}
	require.NotNil(t, spsA)
	spsB := append([]byte(nil), spsA...)
	spsB[3]++
	withSPS := func(au [][]byte, sps []byte) []byte {
		var out [][]byte
		for _, n := range au {
			if n[0]&0x1f == 7 {
				n = sps
			}
			out = append(out, n)
		}
		return avccOf(out...)
	}

	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.hook = func(f *fakeSource) error { f.set(srcReady, h264Codec()); return nil }
	require.NoError(t, e.svc.Start())
	f := e.feeder(fx)
	epoch := f.epoch

	ts := uint32(90000)
	frame := 0
	for g := 0; g < 8; g++ {
		sps := spsA
		if g%2 == 1 {
			sps = spsB
		}
		for k := 0; k < 30; k++ { // three GOPs of one SPS: a segment is cut before the next change
			f.src.push(epoch, withSPS(fx.nals[k%20], sps), ts)
			ts += 4500
			frame++
		}
		f.drained()
	}
	f.src.push(epoch, withSPS(fx.nals[0], spsA), ts) // the key that completes the last generation
	f.drained()
	e.waitFor("many generations", func() bool { return e.snap().Generation >= 7 })
	require.Equal(t, epoch, f.src.epoch(), "one source epoch throughout")

	e.a.mu.Lock()
	defer e.a.mu.Unlock()
	require.GreaterOrEqual(t, e.a.pubGen, uint64(7), "one public generation per local generation")
	require.LessOrEqual(t, len(e.a.retired), 8, "the retired ledger stays bounded")
}

func TestServerWideOptionsGoesThroughPeerAndCORSRules(t *testing.T) {
	for _, tc := range []struct {
		allow []string
		want  string
	}{
		{[]string{"10.0.0.0/8"}, "403"}, // 127.0.0.1 is not allowed: denied before anything else
		{nil, "404"},                    // allowed peer, no route for `*`: the module's own 404
	} {
		cfg := testConfig()
		cfg.Allow = tc.allow
		e := newFakeEnv(t, cfg, nil)
		require.NoError(t, e.svc.Start())

		conn, err := net.Dial("tcp", e.svc.Addr().String())
		require.NoError(t, err)
		_, err = conn.Write([]byte("OPTIONS * HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"))
		require.NoError(t, err)
		br := bufio.NewReader(conn)
		status, err := br.ReadString('\n')
		require.NoError(t, err)
		require.Contains(t, status, tc.want, "allow=%v", tc.allow)
		var cors bool
		for {
			line, err := br.ReadString('\n')
			if err != nil || line == "\r\n" {
				break
			}
			if strings.HasPrefix(strings.ToLower(line), "access-control-allow-origin: *") {
				cors = true
			}
		}
		require.True(t, cors, "CORS header on the server-wide OPTIONS response")
		_ = conn.Close()
		e.svc.Close()
	}
}
