package streams

import (
	"bytes"
	"encoding/base64"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/AlexxIT/go2rtc/pkg/rtsp"
	"github.com/stretchr/testify/require"
)

// Fix-all round 4. Every test asserts what is DELIVERED (packets, decoded video,
// wire bytes), not only that AddConsumer returned nil. Master outcomes are in
// .orch/implementer-claude-sonnet-fixall-r4.md.

// plainQueue hands out the connections wrapped as producers without EndSession
// (DVRIP, BC and most others): the reconnect stops the old session itself.
func plainQueue(conns ...*reconConn) Handler {
	var mu sync.Mutex
	return func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(conns) == 0 {
			return nil, errors.New("no more connections")
		}
		c := conns[0]
		conns = conns[1:]
		return plainConn{c}, nil
	}
}

func isUnavailable(p *Producer) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.unavailable
}

// ---- item 2: a shared receiver of another stream is not parked ----

// A connection borrows a receiver that an external publisher of ANOTHER stream
// feeds (the FFmpeg `#audio=auto` shape). While only the borrower's stream
// redials, the independent reader keeps receiving, and so does the borrower's own
// reader (on master nothing moved either: the old connection stays until the
// replacement exists).
func TestSharedReceiverKeepsServingOtherStreamsWhileTheBorrowerRedials(t *testing.T) {
	isolateRegistry(t, "borrow")
	m := video("", core.CodecH265)
	r := core.NewReceiver(m, m.Codecs[0])
	pub := newReconConn(m)
	pub.fixed = r
	other := NewStream(nil)
	require.NoError(t, other.AddProducer(pub))
	independent := &protReader{}
	require.NoError(t, other.AddConsumer(independent))

	b1 := newReconConn(m)
	b1.fixed = r
	redial, release := make(chan struct{}), make(chan struct{})
	var dials atomic.Int32
	HandleFunc("borrow", func(string) (core.Producer, error) {
		if dials.Add(1) == 1 {
			return plainConn{b1}, nil
		}
		close(redial)
		<-release
		return nil, errors.New("offline")
	})
	dependent, err := New("dep", "borrow://x")
	require.NoError(t, err)
	reader := &protReader{}
	require.NoError(t, dependent.AddConsumer(reader))

	send(r, 6)
	require.Eventually(t, func() bool { return len(independent.payloads()) == 1 && len(reader.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	b1.drop()
	<-redial // the replacement dial is held
	send(r, 7)
	// both readers are delivered asynchronously: wait for both before asserting either
	require.Eventually(t, func() bool { return len(independent.payloads()) == 2 && len(reader.payloads()) == 2 }, 2*time.Second, time.Millisecond,
		"a reader lost playback while the other stream redials")
	require.Equal(t, []byte{6, 7}, independent.payloads())
	require.Equal(t, []byte{6, 7}, reader.payloads(), "the borrower's own reader keeps its receiver while the dial is held")
	close(release)

	// (the borrower counts only its own readers as demand: it stops once its own
	// last reader left, whatever the other stream's reader does)
	other.RemoveConsumer(independent)
	dependent.RemoveConsumer(reader)
	require.Eventually(t, func() bool { return dependent.producerList()[0].currentConn() == nil }, 2*time.Second, time.Millisecond)
}

// ---- item 3: backchannel demand through the migration ----

// micPlain is a duplex producer without EndSession: AddTrack binds a sender to the
// consumer's microphone track, Stop closes its senders (what the real producers do).
type micPlain struct {
	c       *reconConn
	mu      sync.Mutex
	senders []*core.Sender
	got     []byte
	codecs  []*core.Codec // the codec of every AddTrack
}

func (m *micPlain) GetMedias() []*core.Media { return m.c.GetMedias() }
func (m *micPlain) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	return m.c.GetTrack(media, codec)
}
func (m *micPlain) Start() error { return m.c.Start() }
func (m *micPlain) Stop() error {
	m.mu.Lock()
	ss := m.senders
	m.senders = nil
	m.mu.Unlock()
	for _, s := range ss {
		s.Close()
	}
	return m.c.Stop()
}
func (m *micPlain) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	s := core.NewSender(media, codec)
	s.Output = func(p *core.Packet) {
		m.mu.Lock()
		m.got = append(m.got, p.Payload[0])
		m.mu.Unlock()
	}
	s.Bind(track)
	s.Start()
	m.mu.Lock()
	m.senders = append(m.senders, s)
	m.codecs = append(m.codecs, codec)
	m.mu.Unlock()
	return nil
}
func (m *micPlain) mic() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]byte(nil), m.got...)
}

// micReader is a pure microphone consumer; stopping it closes its track.
type micReader struct {
	protReader
	tmu   sync.Mutex
	track *core.Receiver
}

func (r *micReader) Start() error { return nil }
func (r *micReader) GetMedias() []*core.Media {
	return []*core.Media{{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
		Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}}
}
func (r *micReader) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	t := core.NewReceiver(media, codec)
	r.tmu.Lock()
	r.track = t
	r.tmu.Unlock()
	return t, nil
}
func (r *micReader) Stop() error {
	r.tmu.Lock()
	t := r.track
	r.tmu.Unlock()
	if t != nil {
		t.Close()
	}
	return r.protReader.Stop()
}
func (r *micReader) mictrack() *core.Receiver {
	r.tmu.Lock()
	defer r.tmu.Unlock()
	return r.track
}

// A microphone delivered packet 21 on the first connection. While the replacement's
// discovery is withheld the last video viewer leaves; the microphone consumer stays.
// The replacement is not disposed and delivers microphone packet 42.
func TestBackchannelDemandIsCountedThroughTheMigration(t *testing.T) {
	isolateRegistry(t)
	back := func() *core.Media {
		return &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly,
			Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}
	}
	m1 := &micPlain{c: newReconConn(video("", core.CodecH264), back())}
	m2 := &micPlain{c: newReconConn(video("", core.CodecH264), back())}
	gate, in := make(chan struct{}), make(chan struct{})
	m2.c.mediasGate, m2.c.mediasIn = gate, in
	var mu sync.Mutex
	queue := []*micPlain{m1, m2}
	HandleFunc("mic", func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(queue) == 0 {
			return nil, errors.New("no more connections")
		}
		c := queue[0]
		queue = queue[1:]
		return c, nil
	})
	stream, err := New("cam", "mic://x")
	require.NoError(t, err)

	viewer := &codecReader{&protReader{}, core.CodecH264}
	mic := &micReader{}
	require.NoError(t, stream.AddConsumer(viewer))
	require.NoError(t, stream.AddConsumer(mic))
	prod := stream.producerList()[0]

	mic.mictrack().Input(pkt(21))
	require.Eventually(t, func() bool { return len(m1.mic()) == 1 }, 2*time.Second, time.Millisecond)

	m1.c.drop()
	<-in // the replacement's discovery is held; the predecessor is stopped
	require.Eventually(t, func() bool { return len(mic.mictrack().Senders()) == 0 }, 2*time.Second, time.Millisecond,
		"the predecessor's stop removed its microphone sender")
	removed := make(chan struct{})
	go func() { stream.RemoveConsumer(viewer); close(removed) }() // the last video viewer leaves, the microphone stays
	select {
	case <-removed:
	case <-time.After(300 * time.Millisecond):
		// a disposal would wait for the withheld discovery: the demand was lost
		close(gate)
		<-removed
		t.Fatal("the microphone's demand was not counted: the replacement was disposed")
	}

	close(gate)
	waitConn(t, prod, m2)
	require.Eventually(t, func() bool { return len(mic.mictrack().Senders()) > 0 }, 2*time.Second, time.Millisecond,
		"the replacement took the microphone over")
	mic.mictrack().Input(pkt(42))
	require.Eventually(t, func() bool { return len(m2.mic()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{42}, m2.mic())

	stream.RemoveConsumer(mic) // the last demand ends: now the connection is disposed, once
	require.Eventually(t, func() bool { return prod.currentConn() == nil }, 2*time.Second, time.Millisecond)
	require.Equal(t, int32(1), m2.c.stops.Load())
}

// ---- item 6: the physical stop happens exactly once ----

func TestFailedRedialThenLastReaderLeavesStopsThePredecessorOnce(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("", core.CodecH264))
	HandleFunc("plain", plainQueue(c1)) // the replacement dial fails
	stream, err := New("cam", "plain://x")
	require.NoError(t, err)
	reader := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(reader))
	prod := stream.producerList()[0]

	c1.drop()
	require.Eventually(t, func() bool { return isUnavailable(prod) }, 5*time.Second, time.Millisecond)
	require.Equal(t, int32(1), c1.stops.Load(), "the reconnect stopped the old session before the dial")

	stream.RemoveConsumer(reader) // the last reader leaves during the backoff
	require.Eventually(t, func() bool { return prod.currentConn() == nil }, 2*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int32(1), c1.stops.Load(), "the predecessor is stopped exactly once")
}

// ---- non-blocking: admission that matched the primary before its redial failed ----

func TestAdmissionMatchedBeforeAFailedRedialIsServedByTheFallback(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("", core.CodecH264))
	fb := newReconConn(video("", core.CodecH264))
	HandleFunc("prim", plainQueue(c1)) // the replacement dial fails
	HandleFunc("fb", connQueue(fb))
	stream, err := New("cam", "prim://a", "fb://b")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1))
	prod := stream.producerList()[0]

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookBeforeGetTrack = func() { once.Do(func() { close(entered); <-release }) }
	t.Cleanup(func() { testHookBeforeGetTrack = nil })

	r2 := &codecReader{&protReader{}, core.CodecH264}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(r2) }()
	<-entered // r2 matched the primary's media and is about to select its track

	c1.drop()
	require.Eventually(t, func() bool { return isUnavailable(prod) }, 5*time.Second, time.Millisecond)
	close(release)

	require.NoError(t, <-added, "served by the fallback source")
	send(fb.track("", core.CodecH264), 42)
	require.Eventually(t, func() bool { return len(r2.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{42}, r2.payloads())

	stream.RemoveConsumer(r1)
	stream.RemoveConsumer(r2)
}

// ---- non-blocking: a reader delayed across many reconnects ----

func TestLongDelayedBindAcrossManyReconnectsReceivesAndSurvives(t *testing.T) {
	isolateRegistry(t)
	const reconnects = 24
	conns := make([]*phConn, reconnects+1)
	for i := range conns {
		conns[i] = newPhConn(nil)
	}
	var mu sync.Mutex
	queue := append([]*phConn(nil), conns...)
	HandleFunc("ph", func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		c := queue[0]
		queue = queue[1:]
		return c, nil
	})
	stream, err := New("cam", "ph://camera")
	require.NoError(t, err)

	first := &protReader{kind: core.KindAudio}
	require.NoError(t, stream.AddConsumer(first))
	require.Eventually(t, func() bool { return conns[0].backend() != nil }, 2*time.Second, time.Millisecond)

	late := &gatedReader{protReader: &protReader{kind: core.KindAudio}, entered: make(chan struct{}), release: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(late) }()
	<-late.entered // the reader holds the FIRST connection's receiver

	prod := stream.producerList()[0]
	for i := 0; i < reconnects; i++ {
		_ = conns[i].Stop()
		waitConn(t, prod, conns[i+1])
		require.Eventually(t, func() bool { return conns[i+1].backend() != nil }, 2*time.Second, time.Millisecond)
	}
	close(late.release)
	require.NoError(t, <-added)

	end := conns[reconnects].backend()
	send(end, 5)
	require.Eventually(t, func() bool { return len(first.payloads()) == 1 && len(late.payloads()) == 1 }, 2*time.Second, time.Millisecond,
		"the delayed reader receives from the live endpoint")

	stream.RemoveConsumer(first)
	require.Zero(t, conns[reconnects].stopCount(), "the other reader is left: the backend stays")
	send(end, 6)
	require.Eventually(t, func() bool { return len(late.payloads()) == 2 }, 2*time.Second, time.Millisecond)
	stream.RemoveConsumer(late)
	require.Equal(t, 1, conns[reconnects].stopCount())
}

// ---- item 1 at the producer: the old binding of a changed codec ends, a vanished
// control is parked ----

func TestCodecChangeEndsTheOldBindingAndAVanishedControlIsParked(t *testing.T) {
	isolateRegistry(t)
	closing := func(c *reconConn) *reconConn { return c }
	c1 := closing(newReconConn(video("", core.CodecH264)))
	c2 := newReconConn(video("", core.CodecH265))                                           // the control is offered with another codec
	c3 := newReconConn(&core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, // the video control vanished
		Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}})
	HandleFunc("plain", plainQueue(c1, c2, c3))
	p := NewProducer("plain://camera")
	require.NoError(t, p.Dial())
	rc := getTrack(t, p, c1.medias[0], core.CodecH264)
	keep := attachReader(rc)
	_ = keep
	p.start()
	t.Cleanup(p.stop)

	// c1 -> c2: H.264 cannot continue on H.265: the binding ends for good
	c1.drop()
	require.Eventually(t, func() bool { return p.currentConn() == core.Producer(plainConn{c2}) }, 5*time.Second, time.Millisecond)
	require.Eventually(t, rc.Terminal, 2*time.Second, time.Millisecond, "the old binding ended for good")
	p.mu.Lock()
	require.Empty(t, p.receivers, "an ended binding is not kept")
	p.mu.Unlock()

	// a new binding on c2, then c2 -> c3: its control vanished (no video at all): parked, not ended
	r2 := getTrack(t, p, c2.medias[0], core.CodecH265)
	rd2 := attachReader(r2)
	_ = rd2
	c2.drop()
	require.Eventually(t, func() bool { return p.currentConn() == core.Producer(plainConn{c3}) }, 5*time.Second, time.Millisecond)
	require.False(t, r2.Terminal(), "a binding whose control vanished waits for it")
}

// ---- item 4: MP4 rollback ----

// annexB splits an Annex B file into NAL units.
func annexB(t *testing.T, name string) [][]byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "pkg", "livehls", "testdata", name))
	require.NoError(t, err)
	return splitAnnexB(raw)
}

func splitAnnexB(raw []byte) [][]byte {
	var out [][]byte
	start := -1
	for i := 0; i+2 < len(raw); i++ {
		if raw[i] == 0 && raw[i+1] == 0 && raw[i+2] == 1 {
			if start >= 0 {
				end := i
				for end > start && raw[end-1] == 0 {
					end--
				}
				out = append(out, raw[start:end])
			}
			start = i + 3
			i += 2
		}
	}
	if start >= 0 {
		out = append(out, raw[start:])
	}
	return out
}

func avcc(nals ...[]byte) []byte {
	var out []byte
	for _, n := range nals {
		out = append(out, byte(len(n)>>24), byte(len(n)>>16), byte(len(n)>>8), byte(len(n)))
		out = append(out, n...)
	}
	return out
}

type esFixture struct {
	fmtp  string
	au    []byte // the first access unit (key frame) in AVCC form
	vclAU []byte // the same without the in-band parameter sets
}

// loadES builds the fmtp parameter sets and the first key frame of a fixture.
func loadES(t *testing.T, name string, hevc bool) esFixture {
	t.Helper()
	return esFromNALs(annexB(t, name), hevc)
}

func esFromNALs(nals [][]byte, hevc bool) esFixture {
	b64 := base64.StdEncoding.EncodeToString
	var vps, sps, pps []byte
	var au, vclOnly [][]byte
	vcl := false
	for _, n := range nals {
		var typ byte
		var first bool
		if hevc {
			typ, first = (n[0]>>1)&0x3f, n[2]&0x80 != 0
		} else {
			typ, first = n[0]&0x1f, n[1]&0x80 != 0
		}
		isVCL := (hevc && typ <= 31) || (!hevc && typ >= 1 && typ <= 5)
		if isVCL && vcl && first {
			break
		}
		if !isVCL && vcl {
			break
		}
		switch {
		case hevc && typ == 32:
			vps = n
		case hevc && typ == 33:
			sps = n
		case hevc && typ == 34:
			pps = n
		case !hevc && typ == 7:
			sps = n
		case !hevc && typ == 8:
			pps = n
		}
		if isVCL {
			vcl = true
		}
		au = append(au, n)
		if isVCL {
			vclOnly = append(vclOnly, n)
		}
	}
	f := esFixture{au: avcc(au...), vclAU: avcc(vclOnly...)}
	if hevc {
		f.fmtp = "sprop-vps=" + b64(vps) + ";sprop-sps=" + b64(sps) + ";sprop-pps=" + b64(pps)
	} else {
		f.fmtp = "packetization-mode=1;sprop-parameter-sets=" + b64(sps) + "," + b64(pps)
	}
	return f
}

func rawVideo(name, fmtp string) *core.Media {
	return &core.Media{Kind: core.KindVideo, Direction: core.DirectionRecvonly,
		Codecs: []*core.Codec{{Name: name, ClockRate: 90000, FmtpLine: fmtp, PayloadType: core.PayloadTypeRAW}}}
}

// afterAddTrackMP4 is the real MP4 consumer whose AddTrack, once it bound, waits.
type afterAddTrackMP4 struct {
	*mp4.Consumer
	entered, release chan struct{}
	once             sync.Once
}

func (g *afterAddTrackMP4) AddTrack(m *core.Media, c *core.Codec, t *core.Receiver) error {
	err := g.Consumer.AddTrack(m, c, t)
	g.once.Do(func() { close(g.entered); <-g.release })
	return err
}

// collector keeps everything a consumer writes.
type collector struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *collector) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(b)
}
func (c *collector) bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bytes.Clone(c.buf.Bytes())
}

// decodedFrames decodes a (fragmented) MP4 with ffmpeg and returns the frame count.
func decodedFrames(t *testing.T, data []byte) int {
	t.Helper()
	ff, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is not installed")
	}
	cmd := exec.Command(ff, "-v", "error", "-xerror", "-i", "pipe:0", "-map", "0:v:0",
		"-fps_mode", "passthrough", "-f", "framecrc", "pipe:1")
	cmd.Stdin = bytes.NewReader(data)
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	out, err := cmd.Output()
	require.NoError(t, err, diagnostics.String())
	require.Empty(t, diagnostics.String())
	n := 0
	for _, line := range bytes.Split(out, []byte("\n")) {
		if bytes.HasPrefix(line, []byte("0,")) {
			n++
		}
	}
	return n
}

func newRollbackFixture(t *testing.T) (stream *Stream, a, b *reconConn, avc, hevc esFixture) {
	t.Helper()
	isolateRegistry(t)
	avc = loadES(t, "h264_high.h264", false)
	hevc = loadES(t, "hevc_main.h265", true)
	a = newReconConn(rawVideo(core.CodecH264, avc.fmtp))
	b = newReconConn(rawVideo(core.CodecH265, hevc.fmtp))
	stream = NewStream(nil)
	require.NoError(t, stream.AddProducer(a))
	require.NoError(t, stream.AddProducer(b))
	return
}

func mp4Medias() []*core.Media {
	return []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecH264}, {Name: core.CodecH265}}}}
}

// A real MP4 consumer buffered a key frame of the AVC publisher before it
// withdrew during admission. The healthy HEVC fallback supplies the track. Nothing
// of the withdrawn footage is delivered, and the first fallback fragment decodes
// against the advertised initialization segment.
func TestRolledBackMP4TrackDropsWithdrawnFootageAndFallbackDecodes(t *testing.T) {
	stream, a, _, avc, hevc := newRollbackFixture(t)
	cons := &afterAddTrackMP4{Consumer: mp4.NewConsumer(mp4Medias()), entered: make(chan struct{}), release: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(cons) }()
	<-cons.entered // the AVC sender is bound, the admission is still provisional

	// the AVC key frame reaches the consumer's muxer (it is buffered)
	handled := make(chan struct{})
	h := cons.Senders[0].Handler
	cons.Senders[0].Handler = func(p *core.Packet) { h(p); close(handled) }
	a.track("", core.CodecH264).Input(&core.Packet{Payload: avc.au})
	<-handled
	a.track("", core.CodecH264).Close() // the publisher withdraws
	close(cons.release)
	require.NoError(t, <-added, "the healthy HEVC fallback serves the reader")
	require.Len(t, cons.Senders, 1)

	col := &collector{}
	done := make(chan struct{})
	go func() { _, _ = cons.WriteTo(col); close(done) }()
	require.Eventually(t, func() bool { return len(col.bytes()) > 0 }, 2*time.Second, time.Millisecond)
	before := col.bytes()
	require.Contains(t, string(before), "hev1", "the advertised sample entry is HEVC")
	require.NotContains(t, string(before), "avc1")
	require.Zero(t, bytes.Count(before, []byte("moof")), "no fragment before the first fallback frame: the withdrawn AVC footage was discarded")
	require.NotContains(t, string(before), string(avc.au[:64]))

	hevcTrack := cons.Senders[0].Codec // (the consumer's sender; the publisher side is b)
	_ = hevcTrack
	bTrack := stream.producerList()[1].currentConn().(*reconConn).track("", core.CodecH265)
	bTrack.Input(&core.Packet{Payload: hevc.au})
	require.Eventually(t, func() bool { return bytes.Count(col.bytes(), []byte("moof")) == 1 }, 2*time.Second, time.Millisecond)
	stream.RemoveConsumer(cons)
	<-done

	all := col.bytes()
	require.Equal(t, 1, bytes.Count(all, []byte("moof")))
	require.Equal(t, 1, decodedFrames(t, all), "the first delivered fallback fragment decodes against the advertised init")
}

// A packet the withdrawn sender still had queued never reaches the muxer: the
// rollback waits for its sender (quiesce) before the slot is reused.
func TestRollbackQuiescesTheWithdrawnSenderBeforeItsSlotIsReused(t *testing.T) {
	stream, a, _, avc, hevc := newRollbackFixture(t)
	cons := &afterAddTrackMP4{Consumer: mp4.NewConsumer(mp4Medias()), entered: make(chan struct{}), release: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(cons) }()
	<-cons.entered

	gate, inHandler := make(chan struct{}), make(chan struct{})
	h := cons.Senders[0].Handler
	cons.Senders[0].Handler = func(p *core.Packet) { close(inHandler); <-gate; h(p) }
	a.track("", core.CodecH264).Input(&core.Packet{Payload: avc.au})
	<-inHandler // the withdrawn sender is inside its handler
	a.track("", core.CodecH264).Close()
	close(cons.release)

	select {
	case <-added:
		t.Fatal("the rollback did not wait for the withdrawn sender")
	case <-time.After(100 * time.Millisecond):
	}
	close(gate)
	require.NoError(t, <-added)

	col := &collector{}
	done := make(chan struct{})
	go func() { _, _ = cons.WriteTo(col); close(done) }()
	require.Eventually(t, func() bool { return len(col.bytes()) > 0 }, 2*time.Second, time.Millisecond)
	require.Zero(t, bytes.Count(col.bytes(), []byte("moof")), "the late packet of the withdrawn sender wrote nothing")
	stream.producerList()[1].currentConn().(*reconConn).track("", core.CodecH265).Input(&core.Packet{Payload: hevc.au})
	require.Eventually(t, func() bool { return bytes.Count(col.bytes(), []byte("moof")) == 1 }, 2*time.Second, time.Millisecond)
	stream.RemoveConsumer(cons)
	<-done
	require.Equal(t, 1, decodedFrames(t, col.bytes()))
}

// ---- item 7: RTSP terminal withdrawal on the wire ----

type afterAddTrackRTSP struct {
	*rtsp.Conn
	entered, release chan struct{}
	once             sync.Once
}

func (g *afterAddTrackRTSP) AddTrack(m *core.Media, c *core.Codec, t *core.Receiver) error {
	err := g.Conn.AddTrack(m, c, t)
	g.once.Do(func() { close(g.entered); <-g.release })
	return err
}

// A passive RTSP consumer bound the withdrawing publisher's track before the
// healthy fallback. DESCRIBE advertises ONE track, SETUP selects its channel and
// PLAY delivers the fallback's byte 42 on exactly that channel.
func TestRTSPTerminalWithdrawalAdvertisesAndUsesOnlyTheNegotiatedTrack(t *testing.T) {
	isolateRegistry(t)
	opus := func() *reconConn {
		return newReconConn(&core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}}})
	}
	b1, b2 := opus(), opus()
	stream := NewStream(nil)
	require.NoError(t, stream.AddProducer(b1))
	require.NoError(t, stream.AddProducer(b2))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	gatedCh := make(chan *afterAddTrackRTSP, 1)
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		c, err := ln.Accept()
		if err != nil {
			return
		}
		conn := rtsp.NewServer(c)
		gated := &afterAddTrackRTSP{Conn: conn, entered: make(chan struct{}), release: make(chan struct{})}
		gatedCh <- gated
		conn.Listen(func(msg any) {
			if msg == rtsp.MethodDescribe {
				conn.Medias = []*core.Media{{Kind: core.KindAudio, Direction: core.DirectionSendonly,
					Codecs: []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}}}}
				_ = stream.AddConsumer(gated)
			}
		})
		_ = conn.Accept()
	}()

	cl := rtsp.NewClient("rtsp://" + ln.Addr().String() + "/cam")
	require.NoError(t, cl.Dial())
	t.Cleanup(func() { _ = cl.Stop() })
	describeDone := make(chan error, 1)
	go func() { describeDone <- cl.Describe() }()

	var gated *afterAddTrackRTSP
	select {
	case gated = <-gatedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("the server never accepted")
	}
	<-gated.entered // the withdrawing publisher's track is bound, the admission is provisional
	b1.track("", core.CodecOpus).Close()
	close(gated.release)
	require.NoError(t, <-describeDone)

	require.Len(t, cl.Medias, 1, "DESCRIBE advertises exactly the negotiated track")
	track, err := cl.GetTrack(cl.Medias[0], cl.Medias[0].Codecs[0]) // SETUP
	require.NoError(t, err)
	require.Equal(t, byte(0), track.ID, "SETUP selects the first channel pair")
	rd := attachReader(track)
	go func() { _ = cl.Start() }() // PLAY

	require.Eventually(t, func() bool {
		send(b2.track("", core.CodecOpus), 42)
		return len(rd.bytes()) >= 1
	}, 3*time.Second, 10*time.Millisecond, "the fallback's packet arrives on the negotiated channel")
	for _, b := range rd.bytes() {
		require.Equal(t, byte(42), b)
	}
	stream.RemoveConsumer(gated)
}
