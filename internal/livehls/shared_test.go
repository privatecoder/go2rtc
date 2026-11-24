package livehls

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// The camera invariant with the real stream registry, the real ordered-track
// subscription and ordinary RTSP/WebRTC-shaped readers on the same stream:
// exactly one producer connection, however many HLS viewers, aliases,
// restarts and reconnects.

const sharedScheme = "lhshared"

var sharedCams sync.Map // url -> *sharedCamera

func init() {
	streams.HandleFunc(sharedScheme, func(url string) (core.Producer, error) {
		v, ok := sharedCams.Load(url)
		if !ok {
			return nil, errors.New("unknown fake camera")
		}
		return v.(*sharedCamera).dial(), nil
	})
}

type sharedCamera struct {
	mu                  sync.Mutex
	dials, active, peak int
	conns               []*sharedConn
	codecs              []string // codecs[i]: the video codec of dial i (default H.265)
	controls            []string // optional media ID for each dial
	closing             bool     // a connection's Stop closes its receiver (as BC, RTSP and DVRIP do)
}

func (c *sharedCamera) dial() core.Producer {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn := &sharedConn{cam: c, done: make(chan struct{}), codec: core.CodecH265, closing: c.closing}
	if c.dials < len(c.codecs) {
		conn.codec = c.codecs[c.dials]
	}
	if c.dials < len(c.controls) {
		conn.control = c.controls[c.dials]
	}
	c.conns = append(c.conns, conn)
	c.dials++
	c.active++
	c.peak = max(c.peak, c.active)
	return conn
}

func (c *sharedCamera) stats() (dials, active, peak int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dials, c.active, c.peak
}

func (c *sharedCamera) last() *sharedConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conns[len(c.conns)-1]
}

type sharedConn struct {
	cam      *sharedCamera
	mu       sync.Mutex
	medias   []*core.Media
	recv     *core.Receiver
	done     chan struct{}
	once     sync.Once
	released bool
	codec    string
	control  string
	closing  bool
}

// GetMedias returns the same media objects on every call, like real producers
// (the stream matches shared tracks by codec identity).
func (c *sharedConn) GetMedias() []*core.Media {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.medias == nil {
		c.medias = []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionRecvonly, ID: c.control,
			Codecs: []*core.Codec{{Name: c.codec, ClockRate: 90000, PayloadType: core.PayloadTypeRAW}}}}
	}
	return c.medias
}

func (c *sharedConn) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	r := core.NewReceiver(media, codec)
	c.mu.Lock()
	c.recv = r
	c.mu.Unlock()
	return r, nil
}

func (c *sharedConn) Start() error { <-c.done; c.release(); return nil }
func (c *sharedConn) Stop() error {
	c.end()
	if c.closing {
		if r := c.receiver(); r != nil {
			r.Close() // the physical stop closes the receiver
		}
	}
	return nil
}

func (c *sharedConn) end() {
	c.once.Do(func() { close(c.done) })
	c.release()
}

func (c *sharedConn) release() {
	c.cam.mu.Lock()
	if !c.released {
		c.released = true
		c.cam.active--
	}
	c.cam.mu.Unlock()
}

func (c *sharedConn) receiver() *core.Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.recv
}

// legacyReader is an RTSP/WebRTC-shaped ordinary consumer (a Sender child).
type legacyReader struct {
	mu      sync.Mutex
	got     int
	senders []*core.Sender
}

func (l *legacyReader) GetMedias() []*core.Media {
	return []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecH265, ClockRate: 90000}}}}
}
func (l *legacyReader) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	s := core.NewSender(media, codec)
	s.Output = func(*core.Packet) { l.mu.Lock(); l.got++; l.mu.Unlock() }
	s.Bind(track)
	s.Start()
	l.mu.Lock()
	l.senders = append(l.senders, s)
	l.mu.Unlock()
	return nil
}
func (l *legacyReader) Stop() error {
	l.mu.Lock()
	ss := l.senders
	l.senders = nil
	l.mu.Unlock()
	for _, s := range ss {
		s.Close()
	}
	return nil
}
func (l *legacyReader) count() int { l.mu.Lock(); defer l.mu.Unlock(); return l.got }

func pushRaw(c *sharedConn, au []byte, ts uint32) {
	c.receiver().Input(&core.Packet{Header: rtp.Header{Timestamp: ts}, Payload: au})
}

func TestOneProducerDialWithRealStreamAndOrdinaryReaders(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cam := &sharedCamera{}
	url := sharedScheme + "://frontdoor"
	sharedCams.Store(url, cam)
	t.Cleanup(func() { sharedCams.Delete(url) })

	stream, err := streams.New("frontdoor/main", url)
	require.NoError(t, err)
	t.Cleanup(func() { streams.Delete("frontdoor/main") })

	cfg := defaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Streams = map[string]AliasConfig{
		"frontdoor": {Stream: "frontdoor/main", Warm: true},
		"preview":   {Stream: "frontdoor/main"}, // a second alias on the same stream
	}
	svc, err := New(cfg, Deps{Logger: zerolog.Nop(), Scheme: sharedScheme})
	require.NoError(t, err)
	require.NoError(t, svc.Start())
	t.Cleanup(svc.Close)

	warm, preview := svc.aliases["frontdoor"], svc.aliases["preview"]
	waitUntil := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				ws, _ := warm.run.att.src.State()
				nq, _ := warm.run.att.in.queued()
				t.Fatalf("timeout: %s (dials/active/peak: %v) warm=%+v preview=%+v warmsrc=%+v queued=%d loss=%d",
					what, func() []int { d, a, p := cam.stats(); return []int{d, a, p} }(), warm.snapshot(), preview.snapshot(), ws.Kind, nq, warm.run.att.in.loss.Load())
			}
			time.Sleep(time.Millisecond)
		}
	}

	// the warm alias dialed the one connection; ordinary readers join it
	waitUntil("warm attach", func() bool { return warm.snapshot().Attached })
	rtsp, webrtc := &legacyReader{}, &legacyReader{}
	require.NoError(t, stream.AddConsumer(rtsp))
	require.NoError(t, stream.AddConsumer(webrtc))

	// two simultaneous HLS viewers of the lazy alias
	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := serveRecorded(svc, "/preview.m3u8")
			codes <- rec
		}()
	}
	waitUntil("lazy attach", func() bool { return preview.snapshot().Attached })

	var ts uint32 = 90000
	i := 0
	pushAUs := func(n int) {
		conn := cam.last()
		for k := 0; k < n; k++ {
			pushRaw(conn, fx.aus[i%20], ts)
			ts += 4500
			i++
		}
	}
	pushAUs(41)
	wg.Wait()
	require.Equal(t, 200, <-codes)
	require.Equal(t, 200, <-codes)
	waitUntil("both aliases live", func() bool {
		return warm.snapshot().State == stateLive && preview.snapshot().State == stateLive
	})
	waitUntil("legacy delivery", func() bool { return rtsp.count() >= 41 && webrtc.count() >= 41 })

	dials, active, peak := cam.stats()
	require.Equal(t, 1, dials)
	require.Equal(t, 1, active)
	require.Equal(t, 1, peak)

	// one forced disconnect: the producer redials once; both HLS aliases and the
	// ordinary readers recover on the replacement, with no extra connection
	gen := warm.snapshot().Generation
	old := cam.last()
	old.end()
	waitUntil("redial", func() bool { d, _, _ := cam.stats(); return d == 2 })
	waitUntil("source replaced", func() bool { return cam.last() != old && cam.last().receiver() != nil })
	i += 10 - i%10
	for round := 0; round < 3; round++ {
		pushAUs(21)
	}
	waitUntil("new generation", func() bool { return warm.snapshot().Generation > gen && warm.snapshot().State == stateLive })
	before := rtsp.count()
	pushAUs(5)
	waitUntil("legacy delivery after redial", func() bool { return rtsp.count() > before })

	dials, _, peak = cam.stats()
	require.Equal(t, 2, dials, "one lifetime redial, no dial to rebind HLS")
	require.Equal(t, 1, peak, "never two simultaneous camera sessions")

	// removing every reader, HLS last, stops the producer exactly once
	stream.RemoveConsumer(rtsp)
	stream.RemoveConsumer(webrtc)
	svc.Close()
	waitUntil("producer stopped", func() bool { _, a, _ := cam.stats(); return a == 0 })
	dials, _, peak = cam.stats()
	require.Equal(t, 2, dials)
	require.Equal(t, 1, peak)
}
