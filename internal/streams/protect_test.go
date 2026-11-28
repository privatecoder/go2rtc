package streams

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// ---- fixtures ----

const protScheme = "protx"

// isolate gives the test its own registry and handler table entries.
func isolate(t *testing.T) {
	t.Helper()
	streamsMu.Lock()
	old := streams
	streams = map[string]*Stream{}
	streamsMu.Unlock()
	t.Cleanup(func() {
		streamsMu.Lock()
		streams = old
		streamsMu.Unlock()
		delete(handlers, protScheme)
	})
}

// protCam is a fake producer family: one dial = one protConn.
type protCam struct {
	mu    sync.Mutex
	dials int
	conns []*protConn
	// optional gates and per-dial media
	medias func() []*core.Media
}

func (c *protCam) handler(string) (core.Producer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dials++
	conn := &protConn{done: make(chan struct{})}
	if c.medias != nil {
		conn.medias = c.medias()
	}
	c.conns = append(c.conns, conn)
	return conn, nil
}

func (c *protCam) dialCount() int { c.mu.Lock(); defer c.mu.Unlock(); return c.dials }
func (c *protCam) last() *protConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conns[len(c.conns)-1]
}

type protConn struct {
	mu        sync.Mutex
	medias    []*core.Media
	recvs     []*core.Receiver
	gate      chan struct{} // GetTrack blocks until closed (nil: immediate)
	entered   chan struct{} // closed when GetTrack was entered
	enterOnce sync.Once
	done      chan struct{}
	stopGate  chan struct{} // Stop blocks until closed (nil: immediate)
	once      sync.Once
	stops     atomic.Int32
	trackReqs []string // media IDs GetTrack was asked for
}

func (c *protConn) GetMedias() []*core.Media {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.medias == nil {
		c.medias = []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{{Name: core.CodecH265, ClockRate: 90000, PayloadType: core.PayloadTypeRAW}}}}
	}
	return c.medias
}

func (c *protConn) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c.mu.Lock()
	c.trackReqs = append(c.trackReqs, media.ID)
	gate, entered := c.gate, c.entered
	c.mu.Unlock()
	if entered != nil {
		c.enterOnce.Do(func() { close(entered) })
	}
	if gate != nil {
		<-gate
	}
	r := core.NewReceiver(media, codec)
	c.mu.Lock()
	c.recvs = append(c.recvs, r)
	c.mu.Unlock()
	return r, nil
}

func (c *protConn) Start() error { <-c.done; return nil }
func (c *protConn) Stop() error {
	c.stops.Add(1)
	if g := c.stopGate; g != nil {
		<-g
	}
	c.once.Do(func() { close(c.done) })
	return nil
}
func (c *protConn) receiver() *core.Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.recvs) == 0 {
		return nil
	}
	return c.recvs[0]
}

// protReader is an ordinary RTSP/WebRTC-shaped consumer (a Sender child).
type protReader struct {
	mu      sync.Mutex
	got     []byte
	senders []*core.Sender
	kind    string
}

func (l *protReader) GetMedias() []*core.Media {
	kind, codec, rate := core.KindVideo, core.CodecH265, uint32(90000)
	if l.kind == core.KindAudio {
		kind, codec, rate = core.KindAudio, core.CodecPCMA, 8000
	}
	return []*core.Media{{Kind: kind, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: codec, ClockRate: rate}}}}
}
func (l *protReader) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	s := core.NewSender(media, codec)
	s.Output = func(p *core.Packet) {
		l.mu.Lock()
		l.got = append(l.got, p.Payload[0])
		l.mu.Unlock()
	}
	s.Bind(track)
	s.Start()
	l.mu.Lock()
	l.senders = append(l.senders, s)
	l.mu.Unlock()
	return nil
}
func (l *protReader) Stop() error {
	l.mu.Lock()
	ss := l.senders
	l.senders = nil
	l.mu.Unlock()
	for _, s := range ss {
		s.Close()
	}
	return nil
}
func (l *protReader) payloads() []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]byte(nil), l.got...)
}

type nullPub struct{}

func (nullPub) GetMedias() []*core.Media { return nil }
func (nullPub) GetTrack(*core.Media, *core.Codec) (*core.Receiver, error) {
	return nil, errors.New("no")
}
func (nullPub) Start() error { return nil }
func (nullPub) Stop() error  { return nil }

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

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		require.True(t, time.Now().Before(deadline), "timeout: %s", what)
		time.Sleep(time.Millisecond)
	}
}

func pkt(b byte) *core.Packet { return &rtp.Packet{Payload: []byte{b}} }

func newProtected(t *testing.T, name string) (*Stream, *protCam) {
	t.Helper()
	cam := &protCam{}
	HandleFunc(protScheme, cam.handler)
	stream, err := New(name, protScheme+"://a")
	require.NoError(t, err)
	got, err := Protect(name)
	require.NoError(t, err)
	require.Same(t, stream, got)
	return stream, cam
}

// ---- protection: every rejected path ----

func TestProtectResolvesTheConfiguredStream(t *testing.T) {
	isolate(t)
	_, err := Protect("nope")
	require.Error(t, err)

	stream, _ := newProtected(t, "front")
	require.True(t, stream.Protected())
	stream.Unprotect()
	require.False(t, stream.Protected())
	stream.Protect()
	stream.Protect()
	stream.Unprotect()
	require.True(t, stream.Protected(), "holds are counted")
	stream.Unprotect()
	stream.Unprotect() // never below zero
	stream.Protect()
	require.True(t, stream.Protected())
}

func TestProtectedStreamRejectsEverySourceChange(t *testing.T) {
	isolate(t)
	stream, cam := newProtected(t, "front")
	before := stream.Sources()

	_, err := Patch("front", protScheme+"://b")
	require.ErrorIs(t, err, ErrProtected)
	require.ErrorIs(t, stream.SetSource(protScheme+"://b"), ErrProtected)
	_, err = New("front", protScheme+"://b")
	require.ErrorIs(t, err, ErrProtected)
	require.ErrorIs(t, Delete("front"), ErrProtected)
	require.ErrorIs(t, stream.AddProducer(nullPub{}), ErrProtected)
	require.ErrorIs(t, stream.AddInternalProducer(nullPub{}), ErrProtected)

	require.Equal(t, before, stream.Sources())
	require.Same(t, stream, Get("front"))
	require.Len(t, stream.producers, 1, "no publisher was added")
	require.Zero(t, cam.dialCount(), "nothing was dialed")
}

func TestProtectedStreamRefusesPlayBeforeAnyDial(t *testing.T) {
	// review sequence 3: Play must be refused before it can call GetProducer
	isolate(t)
	stream, cam := newProtected(t, "front")
	var srcCalls atomic.Int32
	HandleFunc("protsrc", func(string) (core.Producer, error) { srcCalls.Add(1); return &protConn{done: make(chan struct{})}, nil })
	t.Cleanup(func() { delete(handlers, "protsrc") })

	require.ErrorIs(t, stream.Play("protsrc://x"), ErrProtected)
	require.ErrorIs(t, stream.Play(&protConn{done: make(chan struct{})}), ErrProtected)
	require.Zero(t, cam.dialCount(), "no second session to the camera")
	require.Zero(t, srcCalls.Load())
}

func TestProtectionFollowsTheStreamThroughEveryName(t *testing.T) {
	// review sequence 1: PATCH of another name must neither link to the
	// protected Stream nor change it through an alias
	isolate(t)
	stream, cam := newProtected(t, "front")

	_, err := Patch("side", "front") // linking another name to it
	require.ErrorIs(t, err, ErrProtected)
	_, err = Patch("side", "rtsp://localhost:8554/front")
	require.ErrorIs(t, err, ErrProtected)
	require.Nil(t, Get("side"), "no alias was created")

	// an unprotected name patched to a new source is an unrelated stream
	other, err := Patch("side", protScheme+"://b")
	require.NoError(t, err)
	require.NotSame(t, stream, other)
	require.Equal(t, []string{protScheme + "://a"}, stream.Sources())

	// an alias created BEFORE the protection is protected too
	isolate2 := Get("front")
	streamsMu.Lock()
	streams["early"] = isolate2
	streamsMu.Unlock()
	_, err = Patch("early", protScheme+"://c")
	require.ErrorIs(t, err, ErrProtected)
	require.ErrorIs(t, Delete("early"), ErrProtected)
	_, err = New("early", protScheme+"://c")
	require.ErrorIs(t, err, ErrProtected)
	require.Same(t, stream, Get("early"))

	// overwriting a protected name through a link is refused as well
	_, err = Patch("early", "side")
	require.ErrorIs(t, err, ErrProtected)
	require.Same(t, stream, Get("early"))

	require.Equal(t, []string{protScheme + "://a"}, stream.Sources())
	require.Zero(t, cam.dialCount())
}

func TestProtectedStreamRejectsPublishersAndMapsTo409(t *testing.T) {
	// review sequence 2: a publisher upload must be refused before it can be selected
	isolate(t)
	stream, _ := newProtected(t, "front")
	err := stream.AddProducer(nullPub{})
	require.ErrorIs(t, err, ErrProtected)
	require.Equal(t, http.StatusConflict, PublisherStatus(err))
	require.Equal(t, http.StatusInternalServerError, PublisherStatus(errors.New("other")))
	require.Len(t, stream.producers, 1)
}

func TestProtectedStreamRejectsTheAPIWith409(t *testing.T) {
	isolate(t)
	stream, cam := newProtected(t, "front")
	do := func(method, target string) int {
		w := httptest.NewRecorder()
		apiStreams(w, httptest.NewRequest(method, target, nil))
		return w.Code
	}
	require.Equal(t, 409, do("PUT", "/api/streams?name=front&src="+protScheme+"://b"))
	require.Equal(t, 409, do("PATCH", "/api/streams?name=front&src="+protScheme+"://b"))
	require.Equal(t, 409, do("PATCH", "/api/streams?name=side&src=front"))
	require.Equal(t, 409, do("DELETE", "/api/streams?src=front"))
	require.Equal(t, 409, do("POST", "/api/streams?dst=front&src="+protScheme+"://x"))
	require.Same(t, stream, Get("front"))
	require.Nil(t, Get("side"))
	require.Equal(t, []string{protScheme + "://a"}, stream.Sources())
	require.Zero(t, cam.dialCount())
}

// ---- master parity ----

func TestUnprotectedStreamsBehaveAsOnMaster(t *testing.T) {
	isolate(t)
	cam := &protCam{}
	HandleFunc(protScheme, cam.handler)
	stream, err := New("plain", protScheme+"://a")
	require.NoError(t, err)

	got, err := Patch("plain", protScheme+"://b")
	require.NoError(t, err)
	require.Same(t, stream, got)
	require.Equal(t, []string{protScheme + "://b"}, stream.Sources())

	linked, err := Patch("alias", "plain")
	require.NoError(t, err)
	require.Same(t, stream, linked)
	require.Same(t, stream, Get("alias"))

	require.NoError(t, stream.AddProducer(nullPub{}))
	require.NoError(t, stream.AddInternalProducer(nullPub{}))
	require.Len(t, stream.producers, 3)

	require.NoError(t, Delete("alias"))
	require.Nil(t, Get("alias"))
	repl, err := New("plain", protScheme+"://c")
	require.NoError(t, err)
	require.NotSame(t, stream, repl)

	// and the protection is lifted again by the last release
	repl.Protect()
	require.ErrorIs(t, Delete("plain"), ErrProtected)
	repl.Unprotect()
	require.NoError(t, Delete("plain"))
}

func TestOrdinaryReadersOfAProtectedStreamBehaveAsOnAnyStream(t *testing.T) {
	isolate(t)
	stream, cam := newProtected(t, "front")
	r1, r2 := &protReader{}, &protReader{}
	require.NoError(t, stream.AddConsumer(r1))
	require.NoError(t, stream.AddConsumer(r2))
	require.Equal(t, 1, cam.dialCount(), "one dial for two readers")

	eventually(t, "receiver", func() bool { return cam.last().receiver() != nil })
	cam.last().receiver().Input(pkt(7))
	eventually(t, "delivery", func() bool { return len(r1.payloads()) == 1 && len(r2.payloads()) == 1 })

	stream.RemoveConsumer(r1)
	require.Zero(t, cam.last().stops.Load(), "the producer stays while a reader is left")
	stream.RemoveConsumer(r2)
	require.Equal(t, int32(1), cam.last().stops.Load(), "the last reader stops it")
}

// Master parity: an FFmpeg-style wrapper hands out a placeholder receiver that
// is replaced by the backend's receiver when it starts. A second ordinary
// reader joining must not stop the backend nor cut the first reader.
func TestFFmpegStylePlaceholderReceiverKeepsTheFirstReader(t *testing.T) {
	isolate(t)
	back := &placeholderConn{done: make(chan struct{})}
	HandleFunc(protScheme, func(string) (core.Producer, error) { return back, nil })
	stream, err := New("cam", protScheme+"://a")
	require.NoError(t, err)

	r1 := &protReader{kind: core.KindAudio}
	require.NoError(t, stream.AddConsumer(r1))
	eventually(t, "backend running", func() bool { return back.backend() != nil })
	back.backend().Input(pkt(1))
	eventually(t, "first packet", func() bool { return len(r1.payloads()) == 1 })

	r2 := &protReader{kind: core.KindAudio}
	require.NoError(t, stream.AddConsumer(r2))
	require.Zero(t, back.stops.Load(), "the backend stays up when a second reader joins")

	back.backend().Input(pkt(2))
	eventually(t, "reader 1 still receives", func() bool { return len(r1.payloads()) == 2 })
	require.Equal(t, []byte{1, 2}, r1.payloads())

	stream.RemoveConsumer(r1)
	stream.RemoveConsumer(r2)
}

// placeholderConn: GetTrack returns a placeholder; Start negotiates a backend
// receiver and moves the placeholder's children to it (as the exec/ffmpeg wrapper does).
type placeholderConn struct {
	mu          sync.Mutex
	placeholder *core.Receiver
	back        *core.Receiver
	medias      []*core.Media
	done        chan struct{}
	stops       atomic.Int32
	once        sync.Once
}

func (c *placeholderConn) GetMedias() []*core.Media {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.medias == nil {
		c.medias = []*core.Media{{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}}
	}
	return c.medias
}
func (c *placeholderConn) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.placeholder = core.NewReceiver(media, codec)
	return c.placeholder, nil
}
func (c *placeholderConn) Start() error {
	c.mu.Lock()
	c.back = core.NewReceiver(c.medias[0], c.medias[0].Codecs[0])
	c.placeholder.Replace(c.back)
	c.mu.Unlock()
	<-c.done
	return nil
}
func (c *placeholderConn) Stop() error {
	c.stops.Add(1)
	c.once.Do(func() { close(c.done) })
	return nil
}
func (c *placeholderConn) backend() *core.Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.back
}

// Master parity: a reader that picked one control of a multi-control camera
// gets exactly that media on the reconnected connection (the stale media is
// passed through to the new connection unchanged).
func TestReconnectPassesTheReadersSelectedMediaThrough(t *testing.T) {
	isolate(t)
	cam := &protCam{}
	cam.medias = func() []*core.Media {
		mk := func(id string) *core.Media {
			return &core.Media{ID: id, Kind: core.KindVideo, Direction: core.DirectionRecvonly,
				Codecs: []*core.Codec{{Name: core.CodecH265, ClockRate: 90000, PayloadType: core.PayloadTypeRAW}}}
		}
		return []*core.Media{mk("sub"), mk("main")}
	}
	HandleFunc(protScheme, cam.handler)
	prod := NewProducer(protScheme + "://a")
	require.NoError(t, prod.Dial())

	subMedia := prod.GetMedias()[0]
	require.Equal(t, "sub", subMedia.ID)

	// the camera reconnects before the reader asks for its track
	conn1 := cam.last()
	prod.mu.Lock()
	prod.state = stateTracks // as if a first track existed, so the worker may run
	prod.mu.Unlock()
	prod.start()
	conn1.Stop()
	eventually(t, "redial", func() bool { return cam.dialCount() == 2 })
	eventually(t, "swapped", func() bool { prod.mu.Lock(); defer prod.mu.Unlock(); return prod.conn != core.Producer(conn1) })

	_, err := prod.GetTrack(subMedia, subMedia.Codecs[0])
	require.NoError(t, err)
	conn2 := cam.last()
	conn2.mu.Lock()
	reqs := append([]string(nil), conn2.trackReqs...)
	conn2.mu.Unlock()
	require.Equal(t, "sub", reqs[len(reqs)-1], "the selected control is what the new connection is asked for")
	prod.stop()
}

// Master parity: foreign I/O inside one producer (an RTSP SETUP that does not
// answer) must not stall the registry or unrelated streams.
func TestBusyProducerDoesNotStallUnrelatedWork(t *testing.T) {
	isolate(t)
	busyCam := &protCam{}
	busyCam.medias = func() []*core.Media {
		return []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{{Name: core.CodecH265, ClockRate: 90000, PayloadType: core.PayloadTypeRAW}}}}
	}
	gate := make(chan struct{})
	entered := make(chan struct{})
	HandleFunc("protbusy", func(u string) (core.Producer, error) {
		c, _ := busyCam.handler(u)
		conn := c.(*protConn)
		conn.gate, conn.entered = gate, entered
		return conn, nil
	})
	healthy := &protCam{}
	HandleFunc("prothealthy", healthy.handler)
	t.Cleanup(func() { delete(handlers, "protbusy"); delete(handlers, "prothealthy") })

	busy, err := New("busy", "protbusy://a")
	require.NoError(t, err)
	_, err = New("healthy", "prothealthy://a")
	require.NoError(t, err)
	pub := nullPub{}
	require.NoError(t, busy.AddProducer(pub))

	attached := make(chan error, 1)
	go func() { attached <- busy.AddConsumer(&protReader{}) }() // holds the producer lock in GetTrack
	<-entered

	within(t, "registry lookup", func() { _ = Get("healthy") })
	within(t, "unrelated PATCH", func() { _, err := Patch("other", "prothealthy://b"); require.NoError(t, err) })
	within(t, "unrelated PUT", func() { _, err := New("third", "prothealthy://c"); require.NoError(t, err) })
	within(t, "healthy attach", func() { require.NoError(t, Get("healthy").AddConsumer(&protReader{})) })
	within(t, "publisher removal", func() { busy.RemoveProducer(pub) })

	close(gate)
	require.NoError(t, <-attached)
}
