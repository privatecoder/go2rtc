package streams

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all item 11: foreign I/O under the producer's transport lock does not
// stall the registry, the stream's other work or healthy readers; one physical
// session at a time.

// ioWorld counts the physical sessions of one scripted camera.
type ioWorld struct {
	mu       sync.Mutex
	dials    int
	active   int
	peak     int
	conns    []*ioConn
	dialGate chan struct{} // the next dial blocks until it is closed (nil: no wait)
	dialing  chan struct{} // closed when the gated dial has started

	// applied to the connections the world creates
	mediasGate chan struct{} // GetMedias blocks until closed
	mediasIn   chan struct{} // closed when GetMedias entered
	backMedia  *core.Media   // an extra (backchannel) media
	backGate   chan struct{} // AddTrack blocks until closed
}

func (w *ioWorld) handler(string) (core.Producer, error) {
	w.mu.Lock()
	gate, dialing := w.dialGate, w.dialing
	w.dialGate, w.dialing = nil, nil
	w.mu.Unlock()
	if dialing != nil {
		close(dialing)
	}
	if gate != nil {
		<-gate
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.dials++
	w.active++
	if w.active > w.peak {
		w.peak = w.active
	}
	c := &ioConn{w: w, medias: []*core.Media{video("", core.CodecH264), video("", core.CodecH265)}, tracks: map[string]*core.Receiver{}}
	// the media/codec objects are stable per connection: the producer caches receivers by codec identity
	if w.backMedia != nil {
		c.medias = append(c.medias, w.backMedia)
	}
	c.mediasG, c.mediasIn, c.backG = w.mediasGate, w.mediasIn, w.backGate
	w.mediasGate, w.mediasIn = nil, nil
	w.conns = append(w.conns, c)
	return c, nil
}

func (w *ioWorld) stats() (dials, active, peak int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dials, w.active, w.peak
}

func (w *ioWorld) last() *ioConn {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conns[len(w.conns)-1]
}

type ioConn struct {
	w      *ioWorld
	medias []*core.Media

	mu       sync.Mutex
	tracks   map[string]*core.Receiver
	mediasG  chan struct{} // GetMedias blocks until closed
	mediasIn chan struct{} // closed when GetMedias entered (once)
	trackG   map[string]chan struct{}
	trackIn  map[string]chan struct{} // closed when GetTrack(codec) entered
	stopG    chan struct{}
	stopIn   chan struct{}
	stopOnce sync.Once
	backs    atomic.Int32
	backG    chan struct{}
	backIn   atomic.Int32
	backMax  atomic.Int32
	backCur  atomic.Int32

	interrupted atomic.Bool
	interruptCh chan struct{} // closed by Interrupt (nil: not interruptible)
	done        chan struct{}
	stopped     atomic.Bool
}

func (c *ioConn) GetMedias() []*core.Media {
	c.mu.Lock()
	g, in := c.mediasG, c.mediasIn
	c.mediasIn = nil
	c.mu.Unlock()
	if in != nil {
		close(in)
	}
	if g != nil {
		<-g
	}
	return c.medias
}

func (c *ioConn) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c.mu.Lock()
	g, in := c.trackG[codec.Name], c.trackIn[codec.Name]
	ic := c.interruptCh
	c.mu.Unlock()
	if in != nil {
		select {
		case <-in:
		default:
			close(in)
		}
	}
	if g != nil {
		if ic != nil {
			select {
			case <-g:
			case <-ic:
				return nil, errors.New("interrupted")
			}
		} else {
			<-g
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.tracks[codec.Name]; ok {
		return r, nil
	}
	r := core.NewReceiver(media, codec)
	c.tracks[codec.Name] = r
	return r, nil
}

func (c *ioConn) AddTrack(*core.Media, *core.Codec, *core.Receiver) error {
	cur := c.backCur.Add(1)
	for {
		m := c.backMax.Load()
		if cur <= m || c.backMax.CompareAndSwap(m, cur) {
			break
		}
	}
	c.backIn.Add(1)
	c.mu.Lock()
	g := c.backG
	c.mu.Unlock()
	if g != nil {
		<-g
	}
	c.backs.Add(1)
	c.backCur.Add(-1)
	return nil
}

func (c *ioConn) Start() error {
	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
	}
	d := c.done
	c.mu.Unlock()
	<-d
	return nil
}

func (c *ioConn) Stop() error {
	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
	}
	d, g, in := c.done, c.stopG, c.stopIn
	c.mu.Unlock()
	if in != nil {
		select {
		case <-in:
		default:
			close(in)
		}
	}
	if g != nil {
		<-g
	}
	c.stopOnce.Do(func() {
		close(d)
		c.stopped.Store(true)
		c.w.mu.Lock()
		c.w.active--
		c.w.mu.Unlock()
	})
	return nil
}

func (c *ioConn) Interrupt() {
	c.mu.Lock()
	ch := c.interruptCh
	c.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	c.interrupted.Store(true)
}

func (c *ioConn) MarshalJSON() ([]byte, error) { return []byte(`{}`), nil }

func (c *ioConn) track(codec string) *core.Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tracks[codec]
}

func newIOStream(t *testing.T) (*Stream, *ioWorld) {
	t.Helper()
	isolateRegistry(t)
	w := &ioWorld{}
	HandleFunc("io", w.handler)
	stream, err := New("cam", "io://camera")
	require.NoError(t, err)
	_, err = New("other", "io://other")
	require.NoError(t, err)
	return stream, w
}

// unrelatedWorkCompletes runs the operations that must not wait for a producer's
// transport: registry lookup/listing/PUT/PATCH/DELETE of other names, the busy
// stream's own metadata, publisher registration and removal on it.
func unrelatedWorkCompletes(t *testing.T, busy *Stream) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if Get("other") == nil {
			t.Error("lookup")
		}
		_ = GetAllNames()
		_ = GetAllSources()
		if _, err := New("created", "io://x"); err != nil {
			t.Error(err)
		}
		if _, err := Patch("created", "io://y"); err != nil {
			t.Error(err)
		}
		_ = Delete("created")
		pub := &reconConn{}
		if err := busy.AddProducer(pub); err != nil {
			t.Error(err)
		}
		busy.RemoveProducer(pub)
		_ = busy.Sources()
		_, _ = busy.MarshalJSON()
		_ = AppendDOT(nil, busy)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("registry, publisher or metadata work waited for a producer's transport")
	}
}

func gateTrack(c *ioConn, codec string) (release, entered chan struct{}) {
	release, entered = make(chan struct{}), make(chan struct{})
	c.mu.Lock()
	if c.trackG == nil {
		c.trackG, c.trackIn = map[string]chan struct{}{}, map[string]chan struct{}{}
	}
	c.trackG[codec], c.trackIn[codec] = release, entered
	c.mu.Unlock()
	return
}

func h264Reader() *protReader { return &protReader{kind: core.KindVideo} }

// a reader of H.264 (the protReader default is H.265)
type codecReader struct {
	*protReader
	codec string
}

func (r *codecReader) GetMedias() []*core.Media {
	return []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: r.codec, ClockRate: 90000}}}}
}

// held SETUP: unrelated work and a healthy reader of a cached track complete.
func TestHeldSetupDoesNotStallUnrelatedWorkOrHealthyReaders(t *testing.T) {
	stream, w := newIOStream(t)
	b := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(b)) // the H.264 track exists now
	conn := w.last()
	release, entered := gateTrack(conn, core.CodecH265)

	a := &codecReader{&protReader{}, core.CodecH265}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(a) }()
	<-entered // a SETUP is in flight

	unrelatedWorkCompletes(t, stream)

	// a healthy reader of the cached H.264 track
	c := &codecReader{&protReader{}, core.CodecH264}
	healthy := make(chan error, 1)
	go func() { healthy <- stream.AddConsumer(c) }()
	select {
	case err := <-healthy:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("a healthy reader of a cached track waited for another reader's SETUP")
	}
	send(conn.track(core.CodecH264), 1)
	require.Eventually(t, func() bool { return len(b.payloads()) == 1 && len(c.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	close(release)
	require.NoError(t, <-added)
	send(conn.track(core.CodecH265), 2)
	require.Eventually(t, func() bool { return len(a.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	dials, _, peak := w.stats()
	require.Equal(t, 1, dials, "one dial for all readers")
	require.Equal(t, 1, peak)
	stream.RemoveConsumer(a)
	stream.RemoveConsumer(b)
	stream.RemoveConsumer(c)
	require.True(t, conn.stopped.Load())
}

// held discovery (HomeKit GetMedias): the same guarantees.
func TestHeldDiscoveryDoesNotStallUnrelatedWork(t *testing.T) {
	stream, w := newIOStream(t)
	// the first connection's GetMedias blocks (the accessory is being asked)
	gate, entered := make(chan struct{}), make(chan struct{})
	w.mu.Lock()
	w.mediasGate, w.mediasIn = gate, entered
	w.mu.Unlock()

	a := &codecReader{&protReader{}, core.CodecH264}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(a) }()
	<-entered // the discovery is in flight

	unrelatedWorkCompletes(t, stream)

	close(gate)
	require.NoError(t, <-added)
	dials, _, peak := w.stats()
	require.Equal(t, 1, dials)
	require.Equal(t, 1, peak)
	stream.RemoveConsumer(a)
}

// held cold dial: unrelated work completes, the second reader waits for the
// first dial and shares it (one session).
func TestHeldColdDialDoesNotStallUnrelatedWorkAndStaysOneSession(t *testing.T) {
	stream, w := newIOStream(t)
	gate, dialing := make(chan struct{}), make(chan struct{})
	w.mu.Lock()
	w.dialGate, w.dialing = gate, dialing
	w.mu.Unlock()

	a := &codecReader{&protReader{}, core.CodecH264}
	b := &codecReader{&protReader{}, core.CodecH264}
	addedA, addedB := make(chan error, 1), make(chan error, 1)
	go func() { addedA <- stream.AddConsumer(a) }()
	<-dialing
	go func() { addedB <- stream.AddConsumer(b) }()

	unrelatedWorkCompletes(t, stream)

	close(gate)
	require.NoError(t, <-addedA)
	require.NoError(t, <-addedB)
	dials, _, peak := w.stats()
	require.Equal(t, 1, dials, "the second reader shared the first reader's dial")
	require.Equal(t, 1, peak)
	send(w.last().track(core.CodecH264), 3)
	require.Eventually(t, func() bool { return len(a.payloads()) == 1 && len(b.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	stream.RemoveConsumer(a)
	stream.RemoveConsumer(b)
}

// held Stop: the last reader's removal waits for the camera; everything else
// completes, and a reader that arrives meanwhile gets a fresh connection only
// after the old one is gone (peak one session) and receives from it.
func TestHeldStopDoesNotStallUnrelatedWorkAndReplacementWaitsForIt(t *testing.T) {
	stream, w := newIOStream(t)
	a := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(a))
	first := w.last()
	first.mu.Lock()
	first.stopG, first.stopIn = make(chan struct{}), make(chan struct{})
	gate, in := first.stopG, first.stopIn
	first.mu.Unlock()

	removed := make(chan struct{})
	go func() { stream.RemoveConsumer(a); close(removed) }()
	<-in // the camera's Stop is in flight

	unrelatedWorkCompletes(t, stream)

	// a new reader arrives while the old connection is being stopped
	b := &codecReader{&protReader{}, core.CodecH264}
	addedB := make(chan error, 1)
	go func() { addedB <- stream.AddConsumer(b) }()
	time.Sleep(50 * time.Millisecond)
	dials, active, peak := w.stats()
	require.Equal(t, 1, dials, "no second dial while the first connection is not gone")
	require.Equal(t, 1, active)
	require.Equal(t, 1, peak)

	close(gate)
	<-removed
	require.NoError(t, <-addedB)
	dials, _, peak = w.stats()
	require.Equal(t, 2, dials)
	require.Equal(t, 1, peak, "never two simultaneous camera sessions")
	send(w.last().track(core.CodecH264), 9)
	require.Eventually(t, func() bool { return len(b.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	stream.RemoveConsumer(b)
}

// A reader that is being admitted when the last other reader leaves is never
// handed a track of a connection that is disposed: the producer stays.
func TestAdmissionAndLastReaderRemovalAreAtomic(t *testing.T) {
	stream, w := newIOStream(t)
	a := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(a))
	conn := w.last()
	release, entered := gateTrack(conn, core.CodecH265)

	b := &codecReader{&protReader{}, core.CodecH265}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(b) }()
	<-entered // b is being admitted (holds the producer)

	stream.RemoveConsumer(a) // the last bound reader leaves meanwhile
	require.False(t, conn.stopped.Load(), "an admission in progress keeps the connection")

	close(release)
	require.NoError(t, <-added)
	send(conn.track(core.CodecH265), 4)
	require.Eventually(t, func() bool { return len(b.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	stream.RemoveConsumer(b)
	require.True(t, conn.stopped.Load())
}

// A forced stop interrupts a SETUP blocked in a transport that has a local
// interrupt; the reader gets an error, the connection is stopped, nothing hangs.
func TestStopInterruptsABlockedSetup(t *testing.T) {
	stream, w := newIOStream(t)
	// a first reader makes the connection exist (and gives the SETUP of the second a target)
	a := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(a))
	conn := w.last()
	conn.mu.Lock()
	conn.interruptCh = make(chan struct{})
	conn.mu.Unlock()
	_, entered := gateTrack(conn, core.CodecH265)

	b := &codecReader{&protReader{}, core.CodecH265}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(b) }()
	<-entered

	stopped := make(chan struct{})
	go func() { stream.producerList()[0].stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("the stop waited for the blocked SETUP instead of interrupting it")
	}
	require.True(t, conn.interrupted.Load())
	require.True(t, conn.stopped.Load())
	require.Error(t, <-added, "the reader whose SETUP was interrupted gets an error")
}

// Backchannel setups are applied one at a time, each once, on one connection.
func TestBackchannelSetupsAreSerializedAndAppliedOnce(t *testing.T) {
	stream, w := newIOStream(t)
	gate := make(chan struct{})
	w.mu.Lock()
	// the camera offers a sendonly media (the backchannel); its AddTrack waits
	w.backMedia = &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}
	w.backGate = gate
	w.mu.Unlock()

	const n = 4
	readers := make([]*backReader, n)
	var wg sync.WaitGroup
	for i := range readers {
		readers[i] = &backReader{}
		wg.Add(1)
		go func(r *backReader) { defer wg.Done(); _ = stream.AddConsumer(r) }(readers[i])
	}
	require.Eventually(t, func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return len(w.conns) == 1 && w.conns[0].backIn.Load() >= 1
	}, 3*time.Second, time.Millisecond)
	conn := w.last()
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int32(1), conn.backCur.Load(), "one setup in flight at a time")
	close(gate)
	wg.Wait()
	require.Equal(t, int32(n), conn.backs.Load(), "each backchannel setup applied once")
	require.Equal(t, int32(1), conn.backMax.Load(), "never two at once")
	dials, _, peak := w.stats()
	require.Equal(t, 1, dials)
	require.Equal(t, 1, peak)
	for _, r := range readers {
		stream.RemoveConsumer(r)
	}
}

// backReader is a pure backchannel consumer: it wants to send audio to the
// camera, so the stream asks it for a track (it is a producer too).
type backReader struct{ protReader }

func (r *backReader) Start() error { return nil }

func (r *backReader) GetMedias() []*core.Media {
	return []*core.Media{{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
		Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}}
}
func (r *backReader) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	return core.NewReceiver(media, codec), nil
}
