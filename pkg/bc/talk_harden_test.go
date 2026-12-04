package bc

import (
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// logSink records the Info and Warn lines of a producer.
type logSink struct {
	mu          sync.Mutex
	infos, warn []string
	debugs      []string
}

func (l *logSink) logger() Logger {
	return Logger{
		Debugf: func(f string, a ...any) { l.add(&l.debugs, f, a) },
		Infof:  func(f string, a ...any) { l.add(&l.infos, f, a) },
		Warnf:  func(f string, a ...any) { l.add(&l.warn, f, a) },
	}
}

func (l *logSink) add(dst *[]string, f string, a []any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	*dst = append(*dst, strings.TrimSpace(fmt.Sprintf(f, a...)))
}

func (l *logSink) count(infoOrWarn *[]string, sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range *infoOrWarn {
		if strings.Contains(s, sub) {
			n++
		}
	}
	return n
}

func (l *logSink) infoCount(sub string) int { return l.count(&l.infos, sub) }
func (l *logSink) warnCount(sub string) int { return l.count(&l.warn, sub) }

func newLoggedTalkProducer(t *testing.T, f *fakeCamera, log *logSink) *Producer {
	f.stream = swan(t)
	conn, err := DialTCP(f.addr())
	require.NoError(t, err)
	cfg := fastConfig()
	cfg.Log = log.logger()
	p, err := NewProducer(conn, cfg, StreamMain, "bc://test")
	require.NoError(t, err)
	t.Cleanup(func() { p.Stop() })
	return p
}

// silence is n samples of digital silence as G.711 A-law.
func silence(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = pcm.PCMtoPCMA(0)
	}
	return b
}

// hiss is n samples of low level noise (+-10), still below talkQuietLevel.
func hiss(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		v := int16(10)
		if i%2 == 1 {
			v = -10
		}
		b[i] = pcm.PCMtoPCMA(v)
	}
	return b
}

// pump writes 20 ms packets of g711 to the track in real time until stop.
func pump(track *core.Receiver, g711 []byte, stop <-chan struct{}) {
	var seq uint16
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			seq++
			track.WriteRTP(&rtp.Packet{
				Header:  rtp.Header{Version: 2, SequenceNumber: seq, Timestamp: uint32(seq) * 160},
				Payload: g711[:160],
			})
		}
	}
}

func startPump(t *testing.T, track *core.Receiver, g711 []byte) (stop func()) {
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() { defer close(finished); pump(track, g711, done) }()
	var once sync.Once
	stop = func() { once.Do(func() { close(done); <-finished }) }
	t.Cleanup(stop)
	return stop
}

func talkerOf(p *Producer, i int) *talker {
	p.hub.mu.Lock()
	defer p.hub.mu.Unlock()
	return p.hub.talkers[i]
}

// --- Item 1: a slow camera

// A camera that does not answer the talk query in time still offers the
// microphone; the Info line comes once, the config is fetched when audio
// arrives and the session starts.
func TestTalkProbeTimeoutAdvertisesAndRecovers(t *testing.T) {
	fastIdle(t)
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	f := newFakeCamera(t)
	f.abilityIgnore = 1
	f.talkAbility = adpcmAbility(8000, 400)
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)

	medias := p.GetMedias()
	require.Len(t, medias, 3, "the microphone is advertised while the camera is silent")
	require.Equal(t, core.DirectionSendonly, medias[2].Direction)
	require.Equal(t, 1, log.infoCount("did not answer the talk query"))
	require.Equal(t, 1, f.abilityQueries())

	back := medias[2]
	track := mic()
	require.NoError(t, p.AddTrack(back, pcmaCodec, track))
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, 1, f.abilityQueries(), "AddTrack does not ask the camera")
	require.Empty(t, f.sessionEvents())

	feed(track, tone(401, true))
	require.Eventually(t, func() bool { return len(f.blocks()) == 1 }, 3*time.Second, 5*time.Millisecond)
	require.Equal(t, []string{"config:200"}, f.sessionEvents())
	require.Equal(t, 2, f.abilityQueries())
	require.Equal(t, 1, log.infoCount("did not answer the talk query"), "logged once")
	require.Zero(t, log.warnCount(""))
}

// A camera that keeps ignoring the query is asked again only after
// talkRetryEvery, and says nothing more about it.
func TestTalkLazyTimeoutIsRateLimited(t *testing.T) {
	fastIdle(t)
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	setVar(t, &talkRetryEvery, 600*time.Millisecond)
	f := newFakeCamera(t)
	f.abilityIgnore = 2 // creation and the first lazy query
	f.talkAbility = adpcmAbility(8000, 400)
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)

	track := mic()
	require.NoError(t, p.AddTrack(p.GetMedias()[2], pcmaCodec, track))
	feed(track, tone(401, true))
	require.Eventually(t, func() bool { return f.abilityQueries() == 2 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(250 * time.Millisecond) // the second query timed out by now
	feed(track, tone(401, true))
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 2, f.abilityQueries(), "no retry within talkRetryEvery")
	require.Empty(t, f.sessionEvents())

	time.Sleep(600 * time.Millisecond)
	feed(track, tone(401, true))
	require.Eventually(t, func() bool { return len(f.blocks()) >= 1 }, 3*time.Second, 5*time.Millisecond)
	require.Equal(t, 3, f.abilityQueries())
	require.Equal(t, 1, log.infoCount("did not answer"), "logged once per producer")
}

// Talkers that start together send one query.
func TestTalkLazyProbeIsShared(t *testing.T) {
	fastIdle(t)
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	setVar(t, &talkRetryEvery, 0) // only the in-flight check may keep the queries apart
	f := newFakeCamera(t)
	f.abilityIgnore = 1
	f.abilityDelay = 300 * time.Millisecond
	f.talkAbility = adpcmAbility(8000, 400)
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)

	talkAbilityTimeout = 2 * time.Second // long enough for the delayed answer
	back := p.GetMedias()[2]
	a, b, c := mic(), mic(), mic()
	for _, m := range []*core.Receiver{a, b, c} {
		require.NoError(t, p.AddTrack(back, pcmaCodec, m))
	}
	for _, m := range []*core.Receiver{a, b, c} {
		feed(m, tone(401, true))
	}
	require.Eventually(t, func() bool { return len(f.blocks()) >= 1 }, 3*time.Second, 5*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 2, f.abilityQueries(), "creation plus one lazy query for all talkers")
}

// A "no talk" answer to the lazy query is final: Warn once, no more queries,
// the audio is dropped.
func TestTalkLazyNoTalkIsCached(t *testing.T) {
	fastIdle(t)
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	setVar(t, &talkRetryEvery, 0)
	f := newFakeCamera(t)
	f.abilityIgnore = 1 // talkAbility stays nil: the next query is refused
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)

	back := p.GetMedias()[2]
	a := mic()
	require.NoError(t, p.AddTrack(back, pcmaCodec, a))
	feed(a, tone(401, true))
	require.Eventually(t, func() bool { return log.warnCount("no usable talk") == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, 2, f.abilityQueries())

	// a camera that learned talk since is not asked again
	f.mu.Lock()
	f.talkAbility = adpcmAbility(8000, 400)
	f.mu.Unlock()
	require.Error(t, p.AddTrack(back, pcmaCodec, mic()), "no talk is known, nothing to attach")
	feed(a, tone(401, true))
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 2, f.abilityQueries())
	require.Equal(t, 1, log.warnCount("no usable talk"))
	require.Empty(t, f.sessionEvents())
}

// Ending the producer's talk (Stop, or release on a shared connection whose
// client stays up) does not wait for a lazy query the camera never answers.
func TestTalkLazyProbeEndsWithStop(t *testing.T) {
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	f := newFakeCamera(t)
	f.abilityIgnore = 2
	f.talkAbility = adpcmAbility(8000, 400)
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)

	talkAbilityTimeout = 10 * time.Second // the lazy query would wait this long
	track := mic()
	require.NoError(t, p.AddTrack(p.GetMedias()[2], pcmaCodec, track))
	tk := talkerOf(p, 0)
	feed(track, tone(401, true))
	require.Eventually(t, func() bool { return f.abilityQueries() == 2 }, 2*time.Second, 5*time.Millisecond)

	start := time.Now()
	p.stopTalk(0) // the client stays up here, as with a shared connection
	select {
	case <-tk.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the talker still waits for the camera after the talk was stopped")
	}
	require.Less(t, time.Since(start), 2*time.Second)

	start = time.Now()
	require.NoError(t, p.Stop())
	require.Less(t, time.Since(start), 2*time.Second)
}

// --- Item 3: silence

func TestTalkQuietOnlyNeverOpensASession(t *testing.T) {
	fastIdle(t)
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 400)
	p := newTalkProducer(t, f)

	track := mic()
	require.NoError(t, p.AddTrack(p.GetMedias()[2], pcmaCodec, track))
	feed(track, silence(1600))
	feed(track, hiss(1600))
	time.Sleep(300 * time.Millisecond)
	require.Empty(t, f.sessionEvents())
	require.Empty(t, f.blocks())
}

// Sound, then a mic that keeps sending silence: the session ends about
// talkSilenceTail + talkIdle after the sound, while the silence goes on.
func TestTalkSilenceEndsSession(t *testing.T) {
	setVar(t, &talkIdle, 150*time.Millisecond)
	setVar(t, &talkSilenceTail, 300*time.Millisecond)
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 400)
	p := newTalkProducer(t, f)

	track := mic()
	require.NoError(t, p.AddTrack(p.GetMedias()[2], pcmaCodec, track))
	feed(track, tone(401, true))
	soundAt := time.Now()
	stop := startPump(t, track, silence(160))
	defer stop()

	require.Eventually(t, func() bool { return len(f.sessionEvents()) == 2 }, 2*time.Second, 5*time.Millisecond)
	ended := f.eventTime("reset", 0).Sub(soundAt)
	require.GreaterOrEqual(t, ended, 400*time.Millisecond, "not before tail + idle")
	require.Less(t, ended, 1500*time.Millisecond, "ends while the silence is still coming")

	time.Sleep(300 * time.Millisecond)
	require.Equal(t, []string{"config:200", "reset"}, f.sessionEvents(), "silence starts no new session")

	// the same mic speaks again: a new session
	feed(track, tone(401, true))
	require.Eventually(t, func() bool { return len(f.sessionEvents()) == 3 }, 2*time.Second, 5*time.Millisecond)
}

// A muted owner (silence keeps coming) loses the slot to a talker with sound.
func TestTalkMutedOwnerIsTakenOver(t *testing.T) {
	setVar(t, &talkIdle, 150*time.Millisecond)
	setVar(t, &talkSilenceTail, time.Hour) // the muted mic keeps being forwarded
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 400)
	f.talkExclusive = true
	p := newTalkProducer(t, f)
	back := p.GetMedias()[2]

	a, b := mic(), mic()
	require.NoError(t, p.AddTrack(back, pcmaCodec, a))
	require.NoError(t, p.AddTrack(back, pcmaCodec, b))
	feed(a, tone(401, true))
	require.Eventually(t, func() bool { return len(f.blocks()) == 1 }, 3*time.Second, 5*time.Millisecond)
	stop := startPump(t, a, silence(160))
	defer stop()

	time.Sleep(400 * time.Millisecond) // a has been quiet longer than talkIdle
	feed(b, tone(401, true))
	require.Eventually(t, func() bool { return len(f.sessionEvents()) == 3 }, 3*time.Second, 5*time.Millisecond)
	require.Equal(t, []string{"config:200", "reset", "config:200"}, f.sessionEvents())
	require.Empty(t, f.violationList())
}

// A connected but muted microphone is not a dead track: a new AddTrack after
// talkRetire does not retire it.
func TestTalkQuietTalkerIsNotPruned(t *testing.T) {
	setVar(t, &talkRetire, 300*time.Millisecond)
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 400)
	p := newTalkProducer(t, f)
	back := p.GetMedias()[2]

	muted, dead := mic(), mic()
	require.NoError(t, p.AddTrack(back, pcmaCodec, muted))
	require.NoError(t, p.AddTrack(back, pcmaCodec, dead))
	stop := startPump(t, muted, silence(160))
	defer stop()
	time.Sleep(600 * time.Millisecond)

	require.NoError(t, p.AddTrack(back, pcmaCodec, mic()))
	require.Eventually(t, func() bool { return p.hub.count() == 2 }, 2*time.Second, 5*time.Millisecond,
		"the dead track goes, the muted one stays")
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, 2, p.hub.count())
}

// --- Item 4: backchannel=0

func TestParseBackchannelFlag(t *testing.T) {
	for v, off := range map[string]bool{
		"": false, "1": false, "yes": false, "on": false, "true": false, "x": false,
		"0": true, "false": true, "no": true, "off": true, "OFF": true, "False": true, "No": true,
	} {
		raw := "bc://u:p@192.168.1.50?stream=main"
		if v != "" {
			raw += "&backchannel=" + url.QueryEscape(v)
		}
		_, cfg, _, err := parseSource(raw)
		require.NoError(t, err)
		require.Equal(t, off, cfg.noBackchannel, "backchannel=%q", v)
	}
}

func TestProducerBackchannelOff(t *testing.T) {
	f := newFakeCamera(t)
	f.stream = swan(t)
	f.talkAbility = adpcmAbility(8000, 400)

	prod, err := Dial("bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + "?stream=main&backchannel=0")
	require.NoError(t, err)
	p := prod.(*Producer)
	defer p.Stop()

	require.Len(t, p.GetMedias(), 2)
	for _, m := range p.GetMedias() {
		require.Equal(t, core.DirectionRecvonly, m.Direction)
	}
	require.Zero(t, f.abilityQueries(), "no talk query at all")
	require.Error(t, p.AddTrack(nil, nil, core.NewReceiver(nil, pcmaCodec)))
}

// With sharedtcp one connection serves both; only the stream that did not opt
// out offers the microphone.
func TestSharedBackchannelOffOnOneStream(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.stream = swan(t)
	f.talkAbility = adpcmAbility(8000, 400)

	c1, err := Dial(sharedSrc(f, "main", "&backchannel=0"))
	require.NoError(t, err)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	main, sub := c1.(*Producer), c2.(*Producer)
	defer main.Stop()
	defer sub.Stop()

	require.Same(t, main.client, sub.client, "backchannel is not part of the connection key")
	require.Equal(t, 1, f.count(&f.accepts))
	require.Equal(t, 1, f.count(&f.logins))
	require.Equal(t, 1, f.abilityQueries(), "only the sub stream asked")
	require.Len(t, main.GetMedias(), 2)
	require.Len(t, sub.GetMedias(), 3)
	require.Error(t, main.AddTrack(nil, nil, core.NewReceiver(nil, pcmaCodec)))
	require.NoError(t, sub.AddTrack(sub.GetMedias()[2], pcmaCodec, mic()))
}

// --- review round 1

func TestTalkProbeDebugLine(t *testing.T) {
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(16000, 1016)
	var log logSink
	newLoggedTalkProducer(t, f, &log)
	require.Equal(t, 1, log.count(&log.debugs, "talk: rate 16000 Hz, block 512 bytes (508 data), duplex FDX, mode followVideoStream"))
}

// A refusal is final even if the camera sends capability XML with it.
func TestTalkRefusedAbilityWithBodyIsNoTalk(t *testing.T) {
	t.Run("eager", func(t *testing.T) {
		f := newFakeCamera(t)
		f.talkAbility = adpcmAbility(8000, 400)
		f.abilityRefuse = true
		p := newTalkProducer(t, f)
		require.Len(t, p.GetMedias(), 2)
		require.Error(t, p.AddTrack(nil, nil, mic()))
	})
	t.Run("lazy", func(t *testing.T) {
		fastIdle(t)
		setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
		setVar(t, &talkRetryEvery, 0)
		f := newFakeCamera(t)
		f.abilityIgnore = 1
		f.talkAbility = adpcmAbility(8000, 400)
		f.abilityRefuse = true
		var log logSink
		p := newLoggedTalkProducer(t, f, &log)

		back := p.GetMedias()[2]
		a := mic()
		require.NoError(t, p.AddTrack(back, pcmaCodec, a))
		feed(a, tone(401, true))
		require.Eventually(t, func() bool { return log.warnCount("no usable talk") == 1 }, 2*time.Second, 5*time.Millisecond)
		feed(a, tone(401, true))
		time.Sleep(200 * time.Millisecond)
		require.Equal(t, 2, f.abilityQueries())
		require.Equal(t, 1, log.warnCount("no usable talk"))
		require.Empty(t, f.sessionEvents())
		require.Error(t, p.AddTrack(back, pcmaCodec, mic()), "no talk is known now")
	})
}

// A lazy probe that took longer than talkStale does not send the audio that
// triggered it; the next fresh sound starts the session with the cached config.
func TestTalkLazyStaleTriggerIsDropped(t *testing.T) {
	fastIdle(t)
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	f := newFakeCamera(t)
	f.abilityIgnore = 1
	f.abilityDelay = 750 * time.Millisecond
	f.talkAbility = adpcmAbility(8000, 400)
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)

	talkAbilityTimeout = 3 * time.Second
	track := mic()
	require.NoError(t, p.AddTrack(p.GetMedias()[2], pcmaCodec, track))
	feed(track, tone(401, true)) // one packet, then nothing
	require.Eventually(t, func() bool { return f.abilityQueries() == 2 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(1200 * time.Millisecond)
	require.Empty(t, f.sessionEvents(), "the old packet is not sent")
	require.Empty(t, f.blocks())

	feed(track, tone(401, true))
	require.Eventually(t, func() bool { return len(f.blocks()) == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, []string{"config:200"}, f.sessionEvents())
	require.Equal(t, 2, f.abilityQueries(), "the config is cached")
}

// Stopping the talk starts no new query, however many talkers wait for it.
func TestTalkLazyStopStartsNoQuery(t *testing.T) {
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	setVar(t, &talkRetryEvery, 0)
	f := newFakeCamera(t)
	f.abilityIgnore = 2
	f.talkAbility = adpcmAbility(8000, 400)
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)

	talkAbilityTimeout = 10 * time.Second
	var talkers []*talker
	for i := 0; i < 8; i++ {
		m := mic()
		require.NoError(t, p.AddTrack(p.GetMedias()[2], pcmaCodec, m))
		feed(m, tone(401, true))
	}
	for i := 0; i < 8; i++ {
		talkers = append(talkers, talkerOf(p, i))
	}
	require.Eventually(t, func() bool { return f.abilityQueries() == 2 }, 2*time.Second, 5*time.Millisecond)

	p.stopTalk(0) // the client stays up
	for _, tk := range talkers {
		select {
		case <-tk.done:
		case <-time.After(2 * time.Second):
			t.Fatal("a talker still waits")
		}
	}
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 2, f.abilityQueries(), "no query during or after the stop")
}

// --- shared connection: one talk slot for main and sub

func TestSharedMutedMainYieldsToSub(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	setVar(t, &talkIdle, 150*time.Millisecond)
	setVar(t, &talkSilenceTail, time.Hour) // the muted main keeps being forwarded
	f := newMultiFake(t)
	f.stream = swan(t)
	f.talkAbility = adpcmAbility(8000, 400)
	f.talkExclusive = true
	f.talkReplies = make(chan *Message, 8)
	nextReply := func(id uint32) *Message {
		t.Helper()
		select {
		case m := <-f.talkReplies:
			require.Equal(t, id, m.MsgID)
			return m
		case <-time.After(3 * time.Second):
			t.Fatalf("camera never received message %d", id)
			return nil
		}
	}

	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	main, sub := c1.(*Producer), c2.(*Producer)
	t.Cleanup(func() { _ = main.Stop(); _ = sub.Stop() })
	require.Same(t, main.client, sub.client)

	x, y := mic(), mic()
	require.NoError(t, main.AddTrack(talkMedia(), pcmaCodec, x))
	require.NoError(t, sub.AddTrack(talkMedia(), pcmaCodec, y))
	feed(x, tone(401, true))
	f.write(nextReply(MsgTalkConfig))
	require.Eventually(t, func() bool { return len(f.blocks()) == 1 }, 2*time.Second, 5*time.Millisecond)
	stop := startPump(t, x, silence(160))
	defer stop()

	time.Sleep(400 * time.Millisecond) // main is muted for longer than talkIdle
	feed(y, tone(401, true))
	reset := nextReply(MsgTalkReset) // main ends gracefully
	blocksAtReset := len(f.blocks())
	select {
	case m := <-f.talkReplies:
		t.Fatalf("message %d before the reset was acknowledged", m.MsgID)
	case <-time.After(200 * time.Millisecond):
	}
	f.write(reset)
	f.write(nextReply(MsgTalkConfig))
	require.Eventually(t, func() bool { return len(f.blocks()) > blocksAtReset }, 2*time.Second, 5*time.Millisecond,
		"sub's audio reaches the camera after its 201")
	require.Equal(t, []string{"config:200", "reset", "config:200"}, f.sessionEvents())
	require.Equal(t, 1, f.count(&f.logins))
	require.Empty(t, f.violationList())
	require.Same(t, talkerOf(sub, 0), sub.client.talkSlot.current())
}

// After the stop no query may start, even by a direct call, on a live client.
func TestTalkLazyResolveAfterStop(t *testing.T) {
	setVar(t, &talkAbilityTimeout, 100*time.Millisecond)
	f := newFakeCamera(t)
	f.abilityIgnore = 1
	f.talkAbility = adpcmAbility(8000, 400) // ready to answer
	var log logSink
	p := newLoggedTalkProducer(t, f, &log)
	require.Equal(t, 1, f.abilityQueries())

	p.stopTalk(0)
	require.Nil(t, p.talkLazy.resolve(nil))
	require.Equal(t, 1, f.abilityQueries())
}

// --- the claim of a talker whose producer stopped while it waited for the slot

// holdSlot blocks the client's slot mutex until the returned function runs.
func holdSlot(p *Producer) (unlock func()) {
	p.client.talkSlot.mu.Lock()
	return p.client.talkSlot.mu.Unlock
}

func TestTalkClaimAfterStopTakesNoSlot(t *testing.T) {
	fastIdle(t)
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 400)
	p := newTalkProducer(t, f)

	track := mic()
	require.NoError(t, p.AddTrack(p.GetMedias()[2], pcmaCodec, track))
	unlock := holdSlot(p)
	feed(track, tone(401, true))
	time.Sleep(150 * time.Millisecond) // the worker waits for the slot mutex
	p.stopTalk(0)
	unlock()

	time.Sleep(300 * time.Millisecond)
	require.Empty(t, f.sessionEvents(), "no 201 after the producer stopped")
	require.Nil(t, p.client.talkSlot.current())
}

func TestTalkClaimAfterStopLeavesThePeerAlone(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	setVar(t, &talkIdle, 150*time.Millisecond)
	setVar(t, &talkSilenceTail, time.Hour)
	f := newMultiFake(t)
	f.stream = swan(t)
	f.talkAbility = adpcmAbility(8000, 400)
	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	main, sub := c1.(*Producer), c2.(*Producer)
	t.Cleanup(func() { _ = main.Stop(); _ = sub.Stop() })

	x, y := mic(), mic()
	require.NoError(t, main.AddTrack(talkMedia(), pcmaCodec, x))
	require.NoError(t, sub.AddTrack(talkMedia(), pcmaCodec, y))
	feed(x, tone(401, true))
	require.Eventually(t, func() bool { return len(f.blocks()) == 1 }, 2*time.Second, 5*time.Millisecond)
	stop := startPump(t, x, silence(160))
	defer stop()
	time.Sleep(400 * time.Millisecond) // main is muted past talkIdle
	owner := main.client.talkSlot.current()
	require.NotNil(t, owner)

	unlock := holdSlot(sub)
	feed(y, tone(401, true))
	time.Sleep(150 * time.Millisecond) // sub's worker waits for the slot mutex
	sub.stopTalk(0)
	unlock()

	time.Sleep(300 * time.Millisecond)
	require.Equal(t, []string{"config:200"}, f.sessionEvents(), "main was not asked to reset")
	require.Same(t, owner, main.client.talkSlot.current())
}

var talkYieldBarriers sync.Map // *talkHub -> one-shot barrier

func init() {
	beforeTalkYieldCheck = func(h *talkHub) {
		if pause, ok := talkYieldBarriers.LoadAndDelete(h); ok {
			pause.(func())()
		}
	}
}

// Main is speaking throughout sub's lifetime. Becoming quiet later must never
// let the departed contender reset main's session.
func TestTalkReleasedBeforeOwnerFallsSilent(t *testing.T) {
	setVar(t, &talkIdle, 250*time.Millisecond)
	setVar(t, &talkSilenceTail, time.Hour)
	f := newMultiFake(t)
	f.stream = swan(t)
	f.talkAbility = adpcmAbility(8000, 400)
	c1, err := Dial(sharedSrc(f, "main", ""))
	require.NoError(t, err)
	main := c1.(*Producer)
	t.Cleanup(func() { _ = main.Stop() })
	c2, err := Dial(sharedSrc(f, "sub", ""))
	require.NoError(t, err)
	sub := c2.(*Producer)
	t.Cleanup(func() { _ = sub.Stop() })

	checked, resume := make(chan struct{}), make(chan struct{})
	resumeClaim := sync.OnceFunc(func() { close(resume) })
	defer resumeClaim()
	talkYieldBarriers.Store(sub.hub, func() {
		close(checked)
		<-resume
	})
	t.Cleanup(func() { talkYieldBarriers.Delete(sub.hub) })
	x, y := mic(), mic()
	require.NoError(t, main.AddTrack(talkMedia(), pcmaCodec, x))
	require.NoError(t, sub.AddTrack(talkMedia(), pcmaCodec, y))
	owner, contender := talkerOf(main, 0), talkerOf(sub, 0)
	stopSpeech := startPump(t, x, tone(160, true))
	require.Eventually(t, func() bool { return len(f.blocks()) >= 2 }, time.Second, time.Millisecond)
	pcmaPush(y, tone(401, true))
	select {
	case <-checked:
	case <-time.After(2 * time.Second):
		t.Fatal("sub never reached the takeover decision")
	}

	// If release can pass the paused claim, run it to completion first.
	// Otherwise the decision must finish while main is still speaking.
	canRelease := sub.hub.mu.TryLock()
	if canRelease {
		sub.hub.mu.Unlock()
	} else {
		resumeClaim()
	}
	sub.release()
	releasedAt := time.Now().UnixNano()
	require.Eventually(t, func() bool { return owner.lastSound.Load() > releasedAt }, time.Second, time.Millisecond)
	stopSpeech()
	startPump(t, x, silence(160))
	require.Eventually(t, func() bool {
		return time.Since(time.Unix(0, owner.lastSound.Load())) >= talkIdle
	}, 2*time.Second, time.Millisecond)
	resumeClaim()
	select {
	case <-contender.done:
	case <-time.After(2 * time.Second):
		t.Fatal("sub's worker did not exit")
	}

	// Quiet packets can extend main's session but cannot open a new one.
	blocks := len(f.blocks())
	require.Eventually(t, func() bool {
		return len(f.sessionEvents()) > 1 || len(f.blocks()) >= blocks+4
	}, 2*time.Second, time.Millisecond)
	require.Equal(t, []string{"config:200"}, f.sessionEvents())
	require.Same(t, owner, main.client.talkSlot.current())
	require.False(t, canRelease, "release overtook the decision")
}
