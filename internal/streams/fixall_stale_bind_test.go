package streams

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all item 9: a reader that obtained the receiver of a connection just
// before the stream's reconnect retired it, and binds just after, ends on the
// successor (on master it ends on the retired receiver: counted, but no video).

// gatedReader is an ordinary reader whose AddTrack waits, so a test can run a
// reconnect between GetTrack (receiver handed out) and AddTrack (sender bound).
type gatedReader struct {
	*protReader
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedReader) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	g.once.Do(func() { close(g.entered) })
	<-g.release
	return g.protReader.AddTrack(media, codec, track)
}

func connQueue(conns ...*reconConn) Handler {
	var mu sync.Mutex
	return func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(conns) == 0 {
			return nil, errors.New("no more connections")
		}
		c := conns[0]
		conns = conns[1:]
		return c, nil
	}
}

func TestReaderBindingBetweenReconnectAndItsAddTrackEndsOnTheSuccessor(t *testing.T) {
	isolateRegistry(t)
	c1, c2, c3 := newReconConn(video("", core.CodecH265)), newReconConn(video("", core.CodecH265)), newReconConn(video("", core.CodecH265))
	HandleFunc("recon", connQueue(c1, c2, c3))
	stream, err := New("cam", "recon://camera")
	require.NoError(t, err)

	first := &protReader{}
	require.NoError(t, stream.AddConsumer(first))
	late := &gatedReader{protReader: &protReader{}, entered: make(chan struct{}), release: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(late) }()
	<-late.entered // GetTrack returned the receiver of the first connection

	prod := stream.producerList()[0]
	_ = c1.Stop() // the first connection ends: the worker reconnects and retires its receivers
	require.Eventually(t, func() bool { return prod.currentConn() == core.Producer(c2) }, 5*time.Second, time.Millisecond)

	close(late.release) // the reader binds now, to the retired receiver
	require.NoError(t, <-added)

	// a second reconnect before any packet: the chain is followed
	_ = c2.Stop()
	require.Eventually(t, func() bool { return prod.currentConn() == core.Producer(c3) }, 5*time.Second, time.Millisecond)

	send(c3.track("", core.CodecH265), 5)
	require.Eventually(t, func() bool { return len(first.payloads()) == 1 && len(late.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	// both readers detach independently; the producer stops once, on the last one
	stream.RemoveConsumer(first)
	require.Zero(t, c3.stops.Load(), "a reader is left: the connection stays")
	send(c3.track("", core.CodecH265), 6)
	require.Eventually(t, func() bool { return len(late.payloads()) == 2 }, 2*time.Second, time.Millisecond)
	stream.RemoveConsumer(late)
	require.Equal(t, int32(1), c3.stops.Load(), "exactly one final Stop")
}

// ---- reconnect into an FFmpeg-style placeholder, then its backend move ----

type phConn struct {
	mu          sync.Mutex
	placeholder *core.Receiver
	back        *core.Receiver
	medias      []*core.Media
	startGate   chan struct{} // Start waits for it before it negotiates the backend (nil: no wait)
	done        chan struct{}
	stopOnce    sync.Once
	stops       int
}

func newPhConn(gate chan struct{}) *phConn {
	return &phConn{startGate: gate, done: make(chan struct{}), medias: []*core.Media{{Kind: core.KindAudio,
		Direction: core.DirectionRecvonly, Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}}}
}

// stable media objects: the producer caches receivers by codec identity
func (c *phConn) GetMedias() []*core.Media { return c.medias }
func (c *phConn) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.placeholder = core.NewReceiver(media, codec)
	return c.placeholder, nil
}
func (c *phConn) Start() error {
	if c.startGate != nil {
		<-c.startGate
	}
	c.mu.Lock()
	c.back = core.NewReceiver(c.placeholder.Media, c.placeholder.Codec)
	c.placeholder.Replace(c.back) // the ordinary backend move: Replace, as the wrapper does
	c.mu.Unlock()
	<-c.done
	return nil
}
func (c *phConn) Stop() error {
	c.mu.Lock()
	c.stops++
	c.mu.Unlock()
	c.stopOnce.Do(func() { close(c.done) })
	return nil
}
func (c *phConn) backend() *core.Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.back
}
func (c *phConn) stopCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stops
}

func TestReconnectIntoAPlaceholderFollowedByItsBackendMove(t *testing.T) {
	isolateRegistry(t)
	gate := make(chan struct{})
	c1, c2 := newPhConn(nil), newPhConn(gate)
	var mu sync.Mutex
	queue := []*phConn{c1, c2}
	HandleFunc("ph", func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(queue) == 0 {
			return nil, errors.New("no more connections")
		}
		c := queue[0]
		queue = queue[1:]
		return c, nil
	})
	stream, err := New("cam", "ph://camera")
	require.NoError(t, err)

	first := &protReader{kind: core.KindAudio}
	require.NoError(t, stream.AddConsumer(first))
	require.Eventually(t, func() bool { return c1.backend() != nil }, 2*time.Second, time.Millisecond)
	send(c1.backend(), 1)
	require.Eventually(t, func() bool { return len(first.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	// a reader that holds the first connection's placeholder while the stream reconnects
	late := &gatedReader{protReader: &protReader{kind: core.KindAudio}, entered: make(chan struct{}), release: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(late) }()
	<-late.entered

	prod := stream.producerList()[0]
	_ = c1.Stop()
	require.Eventually(t, func() bool { return prod.currentConn() == core.Producer(c2) }, 5*time.Second, time.Millisecond)
	close(late.release) // binds to the retired placeholder: forwarded to the new placeholder
	require.NoError(t, <-added)

	close(gate) // the new connection negotiates its backend: the placeholder's readers move to it
	require.Eventually(t, func() bool { return c2.backend() != nil }, 2*time.Second, time.Millisecond)
	send(c2.backend(), 7)
	require.Eventually(t, func() bool { return len(late.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{7}, late.payloads())

	stream.RemoveConsumer(late)
	stream.RemoveConsumer(first)
	require.Equal(t, 1, c2.stopCount(), "exactly one final Stop of the new connection")
}
