package bc

import (
	"bytes"
	"crypto/sha256"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/h264/annexb"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

const refetchStep = 60_000 // µs between frames, as long as one ADPCM block of the fixture

// refetchFrames is a stream of n video frames, a keyframe every 10, each
// followed by an ADPCM block (distinct unless silent), starting at camera
// time 5 s.
func refetchFrames(t *testing.T, n int, silent bool) []*Media {
	var key, pf, adpcm *Media
	for _, m := range swanFrames(t) {
		switch {
		case m.Kind == KindIframe && key == nil:
			key = m
		case m.Kind == KindPframe && pf == nil:
			pf = m
		case m.Kind == KindADPCM && adpcm == nil:
			adpcm = m
		}
	}
	var out []*Media
	for i := 0; i < n; i++ {
		v := *pf
		if i%10 == 0 {
			v = *key
		}
		v.Microseconds = 5_000_000 + uint32(i*refetchStep)
		// the payload makes every frame distinct, as real frames are
		v.Data = append(append([]byte(nil), v.Data...), 0, 0, 1, 0x0C, byte(i), byte(i>>8)) // filler NAL
		a := *adpcm
		a.Data = append([]byte(nil), a.Data...)
		if !silent {
			a.Data[len(a.Data)-1] ^= byte(i + 1)
		}
		out = append(out, &v, &a)
	}
	return out
}

// video returns the video frames of a refetchFrames slice by index.
func pick(frames []*Media, idx ...int) []*Media {
	var out []*Media
	for _, i := range idx {
		out = append(out, frames[2*i], frames[2*i+1])
	}
	return out
}

func span(a, b int) []int {
	var out []int
	for i := a; i < b; i++ {
		out = append(out, i)
	}
	return out
}

type rtpLog struct {
	mu  sync.Mutex
	pkt []*rtp.Packet
}

func (l *rtpLog) add(p *rtp.Packet) { l.mu.Lock(); l.pkt = append(l.pkt, p); l.mu.Unlock() }
func (l *rtpLog) n() int            { l.mu.Lock(); defer l.mu.Unlock(); return len(l.pkt) }

func (l *rtpLog) snapshot() []*rtp.Packet {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.pkt)
}

// handover runs a source over two connections of a fake camera like go2rtc
// does: the first breaks off, the old producer is stopped, the replacement
// is dialed, the consumers move over. It returns the consumers' logs and the
// preRec of the second preview.
func handover(t *testing.T, first, second []byte, extra string) (video, audio *rtpLog, pre uint8, err2 error) {
	return handoverOpt(t, first, second, extra, true)
}

func handoverOpt(t *testing.T, first, second []byte, extra string, refetch bool) (video, audio *rtpLog, pre uint8, err2 error) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.closeAfter = true
	f.streams = [][]byte{first, second}

	opt := "?x=1"
	if refetch {
		opt = "?refetch=1"
	}
	src := "bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + opt + extra + "&x=" + uniq("r")
	c1, err := Dial(src)
	require.NoError(t, err)
	p1 := c1.(*Producer)
	video, audio = new(rtpLog), new(rtpLog)
	attach(t, p1.video, video.add)
	if p1.audio != nil {
		attach(t, p1.audio, audio.add)
	}
	require.Error(t, p1.Start()) // runs until the connection breaks
	// go2rtc parks the readers and stops the failed producer before it dials:
	// that Stop keeps the handover
	p1.stopOnPurpose()

	c2, err := Dial(src)
	require.NoError(t, err)
	p2 := c2.(*Producer)
	t.Cleanup(func() { _ = p2.Stop() })
	f.mu.Lock()
	pre = f.previews[1].PreRec
	f.mu.Unlock()

	p1.video.Replace(p2.video)
	if p1.audio != nil && p2.audio != nil {
		p1.audio.Replace(p2.audio)
	}
	_ = p1.Stop()
	err2 = p2.Start()
	return
}

func ts(l *rtpLog) []uint32 {
	var out []uint32
	for _, p := range l.pkt {
		out = append(out, p.Timestamp)
	}
	return out
}

func requireSteps(t *testing.T, l *rtpLog, step uint32) {
	t.Helper()
	tt := ts(l)
	for i := 1; i < len(tt); i++ {
		require.InDelta(t, step, tt[i]-tt[i-1], 1, "step %d", i)
	}
}

// The gap is filled: every frame once, one timeline, audio too.
func TestRefetchFillsTheGap(t *testing.T) {
	for _, silent := range []bool{false, true} {
		frames := refetchFrames(t, 20, silent)
		// first connection: 0..12, then it breaks; the replay starts at the
		// keyframe 10 and goes on to 19
		video, audio, pre, _ := handover(t, frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, span(10, 20)...)...), "")
		require.NotZero(t, pre, "the replacement did not ask for the buffer")
		require.Equal(t, 20, video.n(), "video lost or doubled (silent %v)", silent)
		requireSteps(t, video, refetchStep*9/100)
		require.Equal(t, 20, audio.n(), "audio lost or doubled (silent %v)", silent)
		requireSteps(t, audio, 480) // 60 ms ADPCM blocks, back to back
	}
}

// Audio that went out after the last video frame is skipped by order, even
// more of it than a short memory would hold.
func TestRefetchLongAudioTail(t *testing.T) {
	frames := refetchFrames(t, 20, false)
	// 40 distinct audio blocks after video 12, before the break
	var tail []*Media
	for i := 0; i < 40; i++ {
		a := *frames[1]
		a.Data = append([]byte(nil), a.Data...)
		a.Data[0] ^= byte(i + 1)
		a.Data[1] ^= 0x5A
		tail = append(tail, &a)
	}
	first := append(pick(frames, span(0, 13)...), tail...)
	second := append(append(pick(frames, span(10, 13)...), tail...), pick(frames, span(13, 20)...)...)
	video, audio, _, _ := handover(t, frameBytes(t, first...), frameBytes(t, second...), "")
	require.Equal(t, 20, video.n())
	require.Equal(t, 13+40+7, audio.n(), "audio repeated or lost")
	tt := ts(audio)
	for i := 1; i < len(tt); i++ {
		require.Greater(t, tt[i], tt[i-1], "audio %d went back", i)
	}
}

// A frame missing from the replay right after the resume point, or later,
// holds video back until the next keyframe: the P frames after it would
// decode wrong.
func TestRefetchMissingFrame(t *testing.T) {
	frames := refetchFrames(t, 30, false)
	for name, replay := range map[string][]int{
		"right after": append(span(10, 13), span(14, 30)...),
		"later":       append(span(10, 16), span(17, 30)...),
	} {
		video, _, _, _ := handover(t, frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, replay...)...), "")
		got := video.n() - 13
		want := 10 // 20..29
		if name == "later" {
			want += 3 // 13..15
		}
		require.Equal(t, want, got, name)
	}
}

// Without the frame in the replay the stream goes on live from a keyframe,
// placed at the end of the old timeline, not after the discarded replay.
func TestRefetchNoOverlapGoesLive(t *testing.T) {
	frames := refetchFrames(t, 40, false)
	// the replay starts at keyframe 0 but lacks 12: 13 is past it; 0..19 are
	// discarded (1.3 s of camera time), live from keyframe 20
	replay := append(span(0, 12), span(13, 40)...)
	start := time.Now()
	video, _, _, _ := handover(t, frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, replay...)...), "")
	require.Equal(t, 13+20, video.n())
	tt := ts(video)
	gap := time.Duration(tt[13]-tt[12]) * time.Second / 90_000
	require.Less(t, gap, time.Since(start)+100*time.Millisecond, "the discarded replay was added to the timeline")
}

// The search running out while still in old footage ends the producer (the
// next connection starts live) instead of showing older pictures.
func TestRefetchSearchExpires(t *testing.T) {
	setVar(t, &refetchMaxSkip, 3)
	frames := refetchFrames(t, 30, false)
	video, _, _, err := handover(t, frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, span(0, 30)...)...), "")
	require.ErrorIs(t, err, errRefetchExpired)
	require.Equal(t, 13, video.n())
}

// The consumers' parameter sets carry over: a PPS announced only on the
// first keyframe before the break is still known after it.
func TestRefetchKeepsDecoderState(t *testing.T) {
	b, err := os.ReadFile("testdata/intermittent_pps.h264")
	require.NoError(t, err)
	aus := bytes.Split(b, []byte{0, 0, 0, 1, 9, 0xf0})[1:]
	require.Len(t, aus, 30)
	var frames []*Media
	for i, au := range aus {
		m := &Media{Codec: "H264", Kind: KindPframe, Data: au, Microseconds: 5_000_000 + uint32(i*100_000)}
		if i%5 == 0 {
			m.Kind = KindIframe
		}
		frames = append(frames, m)
	}
	// 0..12, then the replay from keyframe 10 to 29 (PPS 1 was announced on
	// keyframe 0 only and is used by 11 and 21)
	video, _, _, _ := handover(t, frameBytes(t, frames[:13]...), frameBytes(t, frames[10:]...), "")
	require.Equal(t, 30, video.n(), "frames lost after the handover")
	requireSteps(t, video, 9000)
}

// A format change hands nothing over: the replacement starts live and
// probes the new format at once.
func TestRefetchNotAfterFormatChange(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	frames := refetchFrames(t, 13, false)
	f := newMultiFake(t)
	f.streams = [][]byte{
		frameBytes(t, append(pick(frames, span(0, 13)...), h265Key(0))...),
		frameBytes(t, h265Key(0), h265P(66000)),
	}
	src := "bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + "?refetch=1&x=" + uniq("r")
	c1, err := Dial(src)
	require.NoError(t, err)
	require.ErrorIs(t, c1.Start(), ErrFormatChanged)
	c1.(*Producer).stopOnPurpose()
	c2, err := Dial(src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Stop() })
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Zero(t, f.previews[1].PreRec)
	require.Equal(t, "H265", c2.(*Producer).videoCodec)
}

// A camera that refuses the buffered start is asked again live.
func TestRefetchPreviewRefused(t *testing.T) {
	frames := refetchFrames(t, 20, false)
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	f.closeAfter = true
	f.refusePreRec = true
	f.streams = [][]byte{frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, span(10, 20)...)...)}
	src := "bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + "?refetch=1&x=" + uniq("r")
	c1, err := Dial(src)
	require.NoError(t, err)
	_ = c1.Start()
	c1.(*Producer).stopOnPurpose()
	c2, err := Dial(src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Stop() })
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Len(t, f.previews, 3)
	require.NotZero(t, f.previews[1].PreRec)
	require.Zero(t, f.previews[2].PreRec)
	require.Nil(t, c2.(*Producer).resume)
}

// A running producer's progress is private, and one stopped on purpose
// (nobody watches) hands nothing over: the next viewer gets the live stream.
func TestRefetchNotWhileRunningOrAfterStop(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	frames := refetchFrames(t, 20, false)
	f := newMultiFake(t)
	f.streams = [][]byte{frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, span(10, 20)...)...),
		frameBytes(t, pick(frames, span(10, 20)...)...)}

	src := "bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + "?refetch=1&x=" + uniq("r")
	c1, err := Dial(src)
	require.NoError(t, err)
	p1 := c1.(*Producer)
	var log rtpLog
	attach(t, p1.video, log.add)
	go func() { _ = p1.Start() }()
	require.Eventually(t, func() bool { return log.n() == 13 }, 2*time.Second, 5*time.Millisecond)
	require.Nil(t, sourceOf(src).handoff.take(), "a running producer published its progress")
	_ = p1.Stop()

	c2, err := Dial(src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Stop() })
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Zero(t, f.previews[1].PreRec)
}

func TestRefetchOnlyWhenAsked(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	frames := refetchFrames(t, 20, false)
	f := newMultiFake(t)
	f.closeAfter = true
	f.streams = [][]byte{frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, span(10, 20)...)...)}
	src := "bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + "?x=" + uniq("r")
	c1, err := Dial(src)
	require.NoError(t, err)
	_ = c1.Start()
	_ = c1.Stop()
	c2, err := Dial(src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Stop() })
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Zero(t, f.previews[1].PreRec)
}

// A resume point early on the process clock with a replay whose clock is
// already further: the base lies before 0, the timestamps are still right.
func TestRefetchEarlyBase(t *testing.T) {
	frames := refetchFrames(t, 20, false)
	m := frames[2*12]
	p := &Producer{src: sourceOf(uniq("early"))}
	key := *frames[0]
	key.PTS = 0
	require.True(t, p.probeVideo(&key))
	cfg := fastConfig()
	cfg.Log = Log
	p.client = &Client{cfg: cfg}
	var log rtpLog
	p.dry = true // the consumers' state as the old producer left it
	_, err := p.handle(&key)
	require.NoError(t, err)
	p.dry = false
	p.video.Input = log.add
	h := &handoff{raw: m.Microseconds, sum: sha256.Sum256(m.Data), us: 1000, at: time.Now(),
		steps: []uint32{refetchStep, refetchStep, refetchStep, refetchStep}}
	h.video = videoState{codec: p.videoCodec, params: p.params, sets: p.sets, spsID: p.spsID, ppsID: p.ppsID, keyPPS: p.keyPPS}
	p.resume = &resumeState{h: h, started: time.Now()}

	k := *frames[0]
	k.PTS = 0
	_, err = p.forward(&k)
	require.NoError(t, err)
	at := *m
	at.PTS = 3_000_000 // the replay's clock is 3 s on at the resume point
	_, err = p.forward(&at)
	require.NoError(t, err)
	require.Nil(t, p.resume, "not matched")
	next := *frames[2*13]
	next.PTS = 3_000_000 + refetchStep
	useful, err := p.forward(&next)
	require.NoError(t, err)
	require.True(t, useful)
	require.Equal(t, uint32((1000+refetchStep)*9/100), log.pkt[0].Timestamp)
}

func TestPreRecord(t *testing.T) {
	now := uint64(time.Since(processStart) / time.Microsecond)
	mark := func(sent, captured time.Duration) *handoff {
		return &handoff{at: time.Now().Add(-sent), us: now - uint64(captured/time.Microsecond)}
	}
	require.Zero(t, preRecord(nil))
	require.Equal(t, uint8(4), preRecord(mark(500*time.Millisecond, 500*time.Millisecond)))
	require.Equal(t, uint8(24), preRecord(mark(20500*time.Millisecond, 0)))
	require.Zero(t, preRecord(mark(23*time.Second, 0)))
	// forwarded recently, but captured long ago (out of a stalled buffer)
	require.Equal(t, uint8(19), preRecord(mark(time.Second, 15500*time.Millisecond)))
	require.Zero(t, preRecord(mark(time.Second, 23*time.Second)))
}

// Without refetch an ordinary reconnect keeps audio after the predecessor's
// audio, also when the replacement sees audio before its first keyframe.
func TestReconnectAudioStaysAfter(t *testing.T) {
	frames := refetchFrames(t, 30, false)
	// the replacement starts with P frames and one audio block, its first
	// keyframe is 20: its audio clock is behind its video clock there
	second := []*Media{frames[2*13], frames[2*13+1]}
	for i := 14; i < 20; i++ {
		second = append(second, frames[2*i])
	}
	second = append(second, pick(frames, span(20, 30)...)...)
	_, audio, _, _ := handoverOpt(t, frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, second...), "", false)
	require.Greater(t, audio.n(), 13)
	tt := ts(audio)
	for i := 1; i < len(tt); i++ {
		require.Greater(t, int32(tt[i]-tt[i-1]), int32(0), "audio %d went back", i)
	}
}

// The cadence of the old stream is needed to tell a missing frame: with too
// little of it, the replay is used from its next keyframe.
func TestRefetchCadence(t *testing.T) {
	t.Run("one frame only", func(t *testing.T) {
		frames := refetchFrames(t, 20, false)
		// only the keyframe 0 went out; the replay lacks P1
		video, _, _, _ := handover(t, frameBytes(t, pick(frames, 0)...), frameBytes(t, pick(frames, append([]int{0}, span(2, 20)...)...)...), "")
		require.Equal(t, 1+10, video.n()) // 10..19
	})

	alternating := func(t *testing.T, n int) []*Media {
		frames := refetchFrames(t, n, false)
		at := uint32(5_000_000)
		for i := 0; i < n; i++ {
			frames[2*i].Microseconds = at
			if i%2 == 0 {
				at += 50_000
			} else {
				at += 150_000
			}
		}
		return frames
	}
	t.Run("alternating, complete", func(t *testing.T) {
		frames := alternating(t, 30)
		video, _, _, _ := handover(t, frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, span(10, 30)...)...), "")
		require.Equal(t, 30, video.n())
	})
	t.Run("alternating, one missing", func(t *testing.T) {
		frames := alternating(t, 30)
		replay := append(span(10, 13), span(14, 30)...)
		video, _, _, _ := handover(t, frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, replay...)...), "")
		require.Equal(t, 13+10, video.n()) // P14..19 held back, 20..29
	})
}

// One old audio block missing from the replay: the rest of the repeats are
// still recognized in order.
func TestRefetchAudioTailWithLoss(t *testing.T) {
	frames := refetchFrames(t, 20, false)
	var tail []*Media
	for i := 0; i < 40; i++ {
		a := *frames[1]
		a.Data = append([]byte(nil), a.Data...)
		a.Data[0] ^= byte(i + 1)
		a.Data[1] ^= 0x5A
		tail = append(tail, &a)
	}
	first := append(pick(frames, span(0, 13)...), tail...)
	second := append(append(pick(frames, span(10, 13)...), tail[1:]...), pick(frames, span(13, 20)...)...)
	video, audio, _, _ := handover(t, frameBytes(t, first...), frameBytes(t, second...), "")
	require.Equal(t, 20, video.n())
	require.Equal(t, 13+40+7, audio.n(), "audio repeated or lost")
}

// Audio that had stopped before the break and comes back after it keeps its
// place next to the video, not right after the old audio.
func TestRefetchAudioAfterAudioOutage(t *testing.T) {
	frames := refetchFrames(t, 20, false)
	var first []*Media
	for i := 0; i < 13; i++ {
		first = append(first, frames[2*i])
		if i < 3 {
			first = append(first, frames[2*i+1]) // audio stops after frame 2
		}
	}
	var second []*Media
	for i := 10; i < 20; i++ {
		second = append(second, frames[2*i])
		if i >= 13 {
			second = append(second, frames[2*i+1])
		}
	}
	video, audio, _, _ := handover(t, frameBytes(t, first...), frameBytes(t, second...), "")
	require.Equal(t, 20, video.n())
	require.Equal(t, 3+7, audio.n())
	vt := int64(ts(video)[13]) * 1_000_000 / 90_000 // frame 13, µs
	at := int64(ts(audio)[3]) * 1_000_000 / 8000    // its audio, µs
	v0 := int64(ts(video)[0]) * 1_000_000 / 90_000
	a0 := int64(ts(audio)[0]) * 1_000_000 / 8000
	require.InDelta(t, vt-v0, at-a0, 100_000, "audio placed %d µs off its video", (at-a0)-(vt-v0))
}

// A buffered start that fails to probe uses the handover up: the next start
// is live.
func TestRefetchFailedProbeIsLive(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	setVar(t, &probeVideoTimeout, 300*time.Millisecond)
	frames := refetchFrames(t, 20, false)
	f := newMultiFake(t)
	f.closeAfter = true
	f.streams = [][]byte{frameBytes(t, pick(frames, span(0, 13)...)...), frameBytes(t, pick(frames, 11, 12, 13)...),
		frameBytes(t, pick(frames, span(10, 20)...)...)}
	src := "bc://" + fakeUser + ":" + fakePass + "@" + f.addr() + "?refetch=1&x=" + uniq("r")
	c1, err := Dial(src)
	require.NoError(t, err)
	_ = c1.Start()
	c1.(*Producer).stopOnPurpose()
	_, err = Dial(src)
	require.Error(t, err) // only P frames
	c3, err := Dial(src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c3.Stop() })
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotZero(t, f.previews[1].PreRec)
	require.Zero(t, f.previews[2].PreRec)
}

// When the stream changed meanwhile, the frame the replay resumes at only
// goes through the checks: a keyframe has to reach the consumers first.
func TestRefetchChangedStreamWaitsForKeyframe(t *testing.T) {
	frames := refetchFrames(t, 30, false)
	key := *frames[0]
	p := &Producer{src: sourceOf(uniq("changed"))}
	require.True(t, p.probeVideo(&key))
	cfg := fastConfig()
	cfg.Log = Log
	p.client = &Client{cfg: cfg}
	var log rtpLog
	p.video.Input = log.add
	m := *frames[2*10] // the resume point is a keyframe
	m.PTS = 0
	h := &handoff{raw: m.Microseconds, sum: sha256.Sum256(m.Data), us: 1000, at: time.Now(),
		steps: []uint32{refetchStep, refetchStep, refetchStep, refetchStep}}
	h.video = videoState{codec: "H264", params: map[byte][]byte{7: {0x67, 1, 2, 3}, 8: {0x68, 1}}}
	p.resume = &resumeState{h: h, started: time.Now()}

	_, err := p.forward(&m)
	require.NoError(t, err)
	require.Nil(t, p.resume)
	pf := *frames[2*11]
	pf.PTS = refetchStep
	useful, err := p.forward(&pf)
	require.NoError(t, err)
	require.False(t, useful, "a P frame went out before a keyframe")
	k2 := *frames[2*20]
	k2.PTS = 10 * refetchStep
	useful, err = p.forward(&k2)
	require.NoError(t, err)
	require.True(t, useful)
	require.Len(t, log.pkt, 1)
}

// Decode the recording as one stream so missing references affect the hashes
// just as they would in a consumer which kept its decoder over reconnect.
func decodedRefetchFrames(t *testing.T, stream []byte) []string {
	t.Helper()
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("FFmpeg is required for decoded frame comparison")
	}
	cmd := exec.Command(ffmpeg, "-v", "error", "-f", "h264", "-i", "pipe:0", "-f", "framemd5", "-")
	cmd.Stdin = bytes.NewReader(stream)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, stderr.String())
	require.Empty(t, stderr.String())
	var hashes []string
	for _, line := range strings.Split(string(out), "\n") {
		if line != "" && line[0] != '#' {
			fields := strings.Split(line, ",")
			require.Len(t, fields, 6)
			hashes = append(hashes, strings.TrimSpace(fields[5]))
		}
	}
	return hashes
}

func TestRefetchDecodedReplayLoss(t *testing.T) {
	raw, err := os.ReadFile("testdata/intermittent_pps.h264")
	require.NoError(t, err)
	aus := bytes.Split(raw, []byte{0, 0, 0, 1, 9, 0xf0})[1:]
	reference := decodedRefetchFrames(t, raw)
	require.Len(t, reference, 30)
	require.Len(t, aus, len(reference))
	for _, tc := range []struct {
		name  string
		steps []uint32
		lost  map[int]bool
	}{
		{"two losses", []uint32{100_000}, map[int]bool{13: true, 17: true}},
		{"ambiguous long interval", []uint32{100_000, 10_000}, map[int]bool{13: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first, replay []*Media
			at := uint32(5_000_000)
			index := make(map[uint32]int)
			for i, au := range aus {
				m := &Media{Kind: KindPframe, Codec: "H264", Data: au, Microseconds: at}
				if i%5 == 0 {
					m.Kind = KindIframe
				}
				if i <= 12 {
					first = append(first, m)
				}
				if i >= 10 && !tc.lost[i] {
					replay = append(replay, m)
				}
				index[(at-5_000_000)*9/100] = i
				at += tc.steps[i%len(tc.steps)]
			}
			video, _, pre, _ := handover(t, frameBytes(t, first...), frameBytes(t, replay...), "")
			require.NotZero(t, pre)
			packets := video.snapshot()
			require.NotEmpty(t, packets)
			var encoded []byte
			var want []string
			var delivered []int
			for _, pkt := range packets {
				i, ok := index[pkt.Timestamp-packets[0].Timestamp]
				require.True(t, ok)
				delivered = append(delivered, i)
				want = append(want, reference[i])
				encoded = append(encoded, annexb.DecodeAVCC(pkt.Payload, true)...)
			}
			require.Equal(t, want, decodedRefetchFrames(t, encoded), "source pictures %v", delivered)
			if len(tc.steps) == 1 {
				require.Equal(t, append(append(span(0, 13), 15, 16), span(20, 30)...), delivered)
			} else {
				require.Subset(t, delivered, append(span(0, 13), 15, 16, 20, 25))
				require.NotContains(t, delivered, 14)
			}
		})
	}
}

func TestRefetchAudioOverlapOrder(t *testing.T) {
	frames := refetchFrames(t, 70, false)
	var want [][]byte
	for i := 0; i < 70; i++ {
		block := frames[2*i+1].Data
		for j := 4; j < len(block); j++ {
			block[j] = byte(i + j)
		}
		samples, err := DecodeADPCM(block)
		require.NoError(t, err)
		payload := make([]byte, len(samples))
		for j, s := range samples {
			payload[j] = pcm.PCMtoPCMA(s)
		}
		want = append(want, payload)
	}
	for _, name := range []string{"replay missed 13", "predecessor missed 13", "missing block repeats last payload"} {
		oldMissed := name != "replay missed 13"
		t.Run(name, func(t *testing.T) {
			first := pick(frames, span(0, 13)...)
			replay := pick(frames, span(10, 13)...)
			for i := 13; i < 53; i++ {
				if i != 13 || !oldMissed {
					first = append(first, frames[2*i+1])
				}
				if i != 13 || oldMissed {
					block := frames[2*i+1]
					if name == "missing block repeats last payload" && i == 13 {
						block = frames[2*52+1]
					}
					replay = append(replay, block)
				}
			}
			replay = append(replay, frames[2*53:]...)
			_, audio, pre, _ := handover(t, frameBytes(t, first...), frameBytes(t, replay...), "")
			require.NotZero(t, pre)
			order := span(0, 70)
			if oldMissed {
				order = append(span(0, 13), span(14, 70)...)
			}
			packets := audio.snapshot()
			require.Equal(t, len(order), len(packets))
			for n, i := range order {
				require.Equal(t, want[i], packets[n].Payload, "block %d", i)
				// The predecessor paced its own packets. The replacement
				// starts at the later of its camera time and the old audio end.
				pos := i
				if oldMissed && i < 53 {
					pos = n
				}
				require.InDelta(t, uint32(pos*480), packets[n].Timestamp-packets[0].Timestamp, 1, "timestamp of block %d", i)
			}
		})
	}
}

// An incomplete tail must not survive as a new handover. The next preview
// requests live media, both on overflow and if the last hash never reappears.
func TestRefetchUnresolvedAudioStartsLive(t *testing.T) {
	for _, name := range []string{"terminal block absent", "tail too large"} {
		t.Run(name, func(t *testing.T) {
			frames := refetchFrames(t, 150, false)
			first := pick(frames, span(0, 13)...)
			tail := *frames[1]
			tail.Data = slices.Clone(tail.Data)
			tail.Data[0] ^= 1 // distinct from every replay block
			first = append(first, &tail)
			f := newMultiFake(t)
			f.closeAfter = true
			f.streams = [][]byte{frameBytes(t, first...)}
			if name == "tail too large" {
				setVar(t, &refetchMaxAudio, 1)
			} else {
				f.streams = append(f.streams, frameBytes(t, frames[20:]...))
			}
			f.streams = append(f.streams, frameBytes(t, frames[280:]...))
			src := sharedSrc(f, "main", "&refetch=1")
			c, err := Dial(src)
			require.NoError(t, err)
			require.Error(t, c.Start())
			if name == "terminal block absent" {
				c, err = Dial(src)
				require.NoError(t, err)
				require.ErrorIs(t, c.Start(), errRefetchAudioOverlap)
			}
			c, err = Dial(src)
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Stop() })
			f.mu.Lock()
			defer f.mu.Unlock()
			require.Zero(t, f.previews[len(f.previews)-1].PreRec)
			if name == "terminal block absent" {
				require.NotZero(t, f.previews[1].PreRec)
			}
		})
	}
}
