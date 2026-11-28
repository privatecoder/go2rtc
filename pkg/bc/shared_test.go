package bc

import (
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func sharedSrc(f *fakeCamera, stream, extra string) string {
	return "bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + "?stream=" + stream + "&sharedtcp=1" + extra
}

// Main and sub with sharedtcp=1 use one connection; each stream ends on its
// own, the last one closes the connection.
func TestSharedTCP(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)

	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	p1, p2 := c1.(*Producer), c2.(*Producer)
	require.Same(t, p1.client, p2.client)
	require.Equal(t, 1, f.count(&f.accepts))
	require.Equal(t, 1, f.count(&f.logins))
	require.NotNil(t, p1.video)
	require.NotNil(t, p2.video)
	f.mu.Lock()
	require.Len(t, f.previews, 2)
	require.Equal(t, "mainStream", f.previews[0].StreamType)
	require.Equal(t, "subStream", f.previews[1].StreamType)
	f.mu.Unlock()

	errc := make(chan error, 2)
	go func() { errc <- p1.Start() }()
	go func() { errc <- p2.Start() }()

	// the main stream stops: its stream ends, the connection stays
	require.NoError(t, p1.Stop())
	<-errc
	require.Eventually(t, func() bool { f.mu.Lock(); defer f.mu.Unlock(); return len(f.stops) == 1 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Zero(t, f.count(&f.closed))
	select {
	case <-p2.client.Done():
		t.Fatal("the shared connection closed with a stream still on it")
	default:
	}

	// a new main stream joins the same connection
	c3, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	p3 := c3.(*Producer)
	require.Same(t, p2.client, p3.client)
	require.Equal(t, 1, f.count(&f.accepts))

	// the last one closes it
	require.NoError(t, p3.Stop())
	require.NoError(t, p2.Stop())
	<-errc
	require.Eventually(t, func() bool { return f.count(&f.closed) == 1 }, 2*time.Second, 5*time.Millisecond)
	sharedMu.Lock()
	require.Nil(t, sharedKeyOf(t, sharedSrc(f, "main", "")))
	sharedMu.Unlock()
}

func sharedKeyOf(t *testing.T, src string) *sharedConn {
	u, cfg, _, err := parseSource(src)
	require.NoError(t, err)
	return sharedConns[sharedKey(u, cfg)]
}

// A connection that breaks ends every stream on it; the first to come back
// dials a new one and the others join it.
func TestSharedTCPBreak(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)

	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	p1, p2 := c1.(*Producer), c2.(*Producer)
	errc := make(chan error, 2)
	go func() { errc <- p1.Start() }()
	go func() { errc <- p2.Start() }()

	f.mu.Lock()
	_ = f.conn.Close()
	f.mu.Unlock()
	require.Error(t, <-errc)
	require.Error(t, <-errc)
	_ = p1.Stop()
	_ = p2.Stop()

	c3, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	c4, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c3.Stop(); _ = c4.Stop() })
	require.Same(t, c3.(*Producer).client, c4.(*Producer).client)
	require.Equal(t, 2, f.count(&f.accepts))
}

// Without the option, or with other credentials, streams keep their own
// connection; UID sources are never shared.
func TestSharedTCPOnlyWhenAll(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newFakeCamera(t)
	f.stream = swan(t)
	g := newFakeCamera(t)
	g.stream = swan(t)

	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c1.Stop() })
	// the same camera without the option: its own connection (g stands in
	// for the second listener a real camera would accept on)
	c2, err := Dial("bc://" + fakeUser + ":" + fakePass + "@" + g.addr() + "?stream=sub")
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Stop() })
	require.NotSame(t, c1.(*Producer).client, c2.(*Producer).client)

	// a different channel is a different key
	u, cfg, _, err := parseSource(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	u2, cfg2, _, err := parseSource(sharedSrc(f, "main", "&channel=1"))
	require.NoError(t, err)
	require.NotEqual(t, sharedKey(u, cfg), sharedKey(u2, cfg2))

	for raw, tcp := range map[string]bool{
		"bc://a:b@95270000ABCDEFGH":      false,
		"bc://a:b@95270000ABCDEFGH:9000": true,
		"bc://a:b@192.168.1.50":          true,
		"bc://a:b@camera.local":          true,
	} {
		u, _ := url.Parse(raw)
		require.Equal(t, tcp, isTCPSource(u), raw)
	}
}

// Refetch on a shared connection asks the camera's buffer for its own stream
// only; the connection itself carries no per stream setting.
func TestSharedTCPRefetchPerStream(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)
	src := sharedSrc(f, "main", "&refetch=1&x="+uniq("s"))
	sourceOf(src).handoff.publish(&handoff{at: time.Now(), us: uint64(time.Since(processStart) / time.Microsecond)}, 0)

	c1, err := Dial(src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c1.Stop() })
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Stop() })
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotZero(t, f.previews[0].PreRec)
	require.Zero(t, f.previews[1].PreRec)
	require.Zero(t, c1.(*Producer).client.cfg.PreRecord)
}

// Late media of a stopped stream on a shared connection is dropped; it must
// not break the framing of the connection the other stream is still using.
func TestSharedTCPLateMediaAfterStop(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)
	f.lateAfterStop = swan(t)

	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	p1, p2 := c1.(*Producer), c2.(*Producer)
	t.Cleanup(func() { _ = p2.Stop() })
	var log rtpLog
	attach(t, p2.video, log.add)
	errc := make(chan error, 2)
	go func() { errc <- p1.Start() }()
	go func() { errc <- p2.Start() }()

	require.NoError(t, p1.Stop())
	<-errc
	time.Sleep(200 * time.Millisecond) // the late media arrives
	select {
	case <-p2.client.Done():
		t.Fatalf("the shared connection broke: %v", p2.client.Err())
	default:
	}

	// sub still gets media; main starts again on the same connection
	n := log.n()
	f.mu.Lock()
	req := f.reqs[p2.stream.num]
	f.mu.Unlock()
	f.pushTo(req, frameBytes(t, swanFrames(t)[0]))
	require.Eventually(t, func() bool { return log.n() > n }, 2*time.Second, 5*time.Millisecond)
	c3, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c3.Stop() })
	require.Same(t, p2.client, c3.(*Producer).client)
	require.NotEqual(t, p1.stream.num, c3.(*Producer).stream.num, "a retired number was reused")
}

// A stream start that times out is stopped: the camera must not stream on
// the shared connection for nobody.
func TestStartTimeoutIsStopped(t *testing.T) {
	f := newFakeCamera(t)
	f.silentPreview = true
	cfg := fastConfig()
	cfg.ReplyTimeout = 200 * time.Millisecond
	c := dialFake(t, f, cfg)
	_, err := c.Login()
	require.NoError(t, err)
	_, err = c.StartStream(StreamSub)
	require.ErrorIs(t, err, ErrTimeout)
	require.Eventually(t, func() bool { f.mu.Lock(); defer f.mu.Unlock(); return len(f.stopNums) == 1 }, time.Second, 5*time.Millisecond)
	c.mu.Lock()
	retired := c.retired[f.stopNums[0]]
	c.mu.Unlock()
	require.True(t, retired)
}

// The last stream of a shared connection removes it only once the transport
// is closed, and a dial meanwhile waits for that.
func TestSharedTCPLastCloseFirst(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)
	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	p1 := c1.(*Producer)
	require.NoError(t, p1.Stop())
	select {
	case <-p1.client.transportClosed():
	default:
		t.Fatal("Stop returned before the connection was closed")
	}
	sharedMu.Lock()
	require.Nil(t, sharedKeyOf(t, sharedSrc(f, "main", "")))
	sharedMu.Unlock()

	// a closing entry holds new dials back
	u, cfg, _, err := parseSource(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	sc := &sharedConn{key: sharedKey(u, cfg), ready: make(chan struct{}), gone: make(chan struct{}), closing: true}
	close(sc.ready)
	sharedMu.Lock()
	sharedConns[sc.key] = sc
	sharedMu.Unlock()
	done := make(chan error, 1)
	go func() {
		c, err := Dial(sharedSrc(f, "sub", ""))
		if err == nil {
			_ = c.Stop()
		}
		done <- err
	}()
	select {
	case <-done:
		t.Fatal("dialed while the old connection was still closing")
	case <-time.After(150 * time.Millisecond):
	}
	sharedMu.Lock()
	delete(sharedConns, sc.key)
	sharedMu.Unlock()
	close(sc.gone)
	require.NoError(t, <-done)
}

// PTZ knows a shared connection once, however often its streams restart.
func TestSharedTCPRegistersOnce(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Stop() })
	for i := 0; i < 5; i++ {
		c, err := Dial(sharedSrc(f, "main", ""))
		require.NoError(t, err)
		require.NoError(t, c.Stop())
	}
	key, err := CameraKey(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	registryMu.Lock()
	defer registryMu.Unlock()
	require.Len(t, registry[key], 1)
}

// A talk session ended without waiting keeps the client's talk slot until
// the camera answered the reset: the next session starts after it.
func TestTalkStopAsyncHoldsSlotUntilReset(t *testing.T) {
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 256)
	f.talkExclusive = true
	f.resetDelay = 300 * time.Millisecond
	c := dialFake(t, f, fastConfig())
	_, err := c.Login()
	require.NoError(t, err)
	tcfg, err := NewTalkConfig(f.talkAbility, 0)
	require.NoError(t, err)

	t1, err := c.StartTalk(*tcfg)
	require.NoError(t, err)
	start := time.Now()
	t1.StopAsync()
	require.Less(t, time.Since(start), 50*time.Millisecond, "StopAsync waited")

	t2, err := c.StartTalk(*tcfg)
	require.NoError(t, err)
	t.Cleanup(func() { t2.StopAsync() })
	require.GreaterOrEqual(t, time.Since(start), 250*time.Millisecond, "the next session did not wait for the reset")
	require.Empty(t, f.violationList())
	ev := f.events()
	require.Equal(t, []string{"config:200", "reset", "config:200"}, ev[len(ev)-3:])
}

// Late media that arrives after the stopped stream's number was released is
// still skipped by its length.
func TestSharedTCPVeryLateMedia(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	setVar(t, &retireGrace, 50*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)
	f.lateAfterStop = swan(t)
	f.lateDelay = 300 * time.Millisecond

	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	p1, p2 := c1.(*Producer), c2.(*Producer)
	t.Cleanup(func() { _ = p2.Stop() })
	go func() { _ = p2.Start() }()
	require.NoError(t, p1.Stop())
	time.Sleep(600 * time.Millisecond)
	select {
	case <-p2.client.Done():
		t.Fatalf("the shared connection broke: %v", p2.client.Err())
	default:
	}
}

// A stop whose waiter gives up (cancel) still keeps the talk slot until the
// camera answered the reset; a second stop changes nothing.
func TestTalkCanceledStopHoldsSlot(t *testing.T) {
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 256)
	f.talkExclusive = true
	f.resetDelay = 400 * time.Millisecond
	c := dialFake(t, f, fastConfig())
	_, err := c.Login()
	require.NoError(t, err)
	tcfg, err := NewTalkConfig(f.talkAbility, 0)
	require.NoError(t, err)

	t1, err := c.StartTalk(*tcfg)
	require.NoError(t, err)
	start := time.Now()
	cancel := make(chan struct{})
	go func() { time.Sleep(20 * time.Millisecond); close(cancel) }()
	require.NoError(t, t1.StopCancel(5*time.Second, cancel))
	t1.StopAsync()
	require.NoError(t, t1.StopCancel(10*time.Millisecond, nil))

	t2, err := c.StartTalk(*tcfg)
	require.NoError(t, err)
	t.Cleanup(func() { t2.StopAsync() })
	require.GreaterOrEqual(t, time.Since(start), 350*time.Millisecond)
	require.Empty(t, f.violationList())
	ev := f.events()
	require.Equal(t, []string{"config:200", "reset", "config:200"}, ev[len(ev)-3:])
}

func TestSharedTCPTalkStopDuringConfig(t *testing.T) {
	for _, name := range []string{"awaiting config", "awaiting reset after 422"} {
		t.Run(name, func(t *testing.T) {
			f := newMultiFake(t)
			f.stream = swan(t)
			f.talkAbility = adpcmAbility(8000, 400)
			f.talkReplies = make(chan *Message, 8)
			retry := name == "awaiting reset after 422"
			if retry {
				f.talkFail = 1
			}
			nextReply := func(id uint32) *Message {
				t.Helper()
				select {
				case m := <-f.talkReplies:
					require.Equal(t, id, m.MsgID)
					return m
				case <-time.After(2 * time.Second):
					t.Fatalf("camera never received message %d", id)
					return nil
				}
			}
			main, err := Dial(sharedSrc(f, "main", ""))
			require.NoError(t, err)
			t.Cleanup(func() { _ = main.Stop() })
			sub, err := Dial(sharedSrc(f, "sub", ""))
			require.NoError(t, err)
			t.Cleanup(func() { _ = sub.Stop() })
			require.Same(t, main.(*Producer).client, sub.(*Producer).client)

			x, y := mic(), mic()
			defer x.Close()
			defer y.Close()
			require.NoError(t, main.(*Producer).AddTrack(talkMedia(), pcmaCodec, x))
			require.NoError(t, sub.(*Producer).AddTrack(talkMedia(), pcmaCodec, y))
			feed(x, tone(401, true))
			config := nextReply(MsgTalkConfig)
			var reset *Message
			if retry {
				require.EqualValues(t, 422, config.ResponseCode)
				f.write(config)
				reset = nextReply(MsgTalkReset)
			}
			start := time.Now()
			require.NoError(t, main.Stop())
			require.Less(t, time.Since(start), 500*time.Millisecond)
			if !retry {
				reset = nextReply(MsgTalkReset)
				f.write(config) // late answer to the departed owner's config
			}
			feed(y, tone(401, true))
			select {
			case m := <-f.talkReplies:
				t.Fatalf("message %d arrived while reset reply was withheld", m.MsgID)
			case <-time.After(150 * time.Millisecond):
			}
			f.write(reset)
			f.write(nextReply(MsgTalkConfig))
			require.Eventually(t, func() bool { return len(f.blocks()) == 1 }, time.Second, time.Millisecond)
		})
	}
}
