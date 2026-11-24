package streams

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all round 2 (items 9, 10, 11).

func withinT(t *testing.T, d time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("timeout: %s", what)
	}
}

func waitConn(t *testing.T, p *Producer, c core.Producer) {
	t.Helper()
	require.Eventually(t, func() bool { return p.currentConn() == c }, 5*time.Second, time.Millisecond)
}

// ---- item 9: a receiver that comes back (A, B, A) ----

func TestReceiverObjectsReusedByLaterConnectionsDoNotHangTheReconnect(t *testing.T) {
	isolateRegistry(t)
	m := video("", core.CodecH265)
	A, B := core.NewReceiver(m, m.Codecs[0]), core.NewReceiver(m, m.Codecs[0])
	c1, c2, c3 := newReconConn(m), newReconConn(m), newReconConn(m)
	c1.fixed, c2.fixed, c3.fixed = A, B, A
	HandleFunc("recon", connQueue(c1, c2, c3))
	stream, err := New("cam", "recon://camera")
	require.NoError(t, err)

	first := &protReader{}
	require.NoError(t, stream.AddConsumer(first))
	send(A, 1)
	require.Eventually(t, func() bool { return len(first.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	prod := stream.producerList()[0]
	c1.drop()
	waitConn(t, prod, c2)
	send(B, 2)
	require.Eventually(t, func() bool { return len(first.payloads()) == 2 }, 2*time.Second, time.Millisecond)

	c2.drop() // the third connection hands out A again: it is current once more
	withinT(t, 5*time.Second, "the reconnect to a reused receiver hangs", func() { waitConn(t, prod, c3) })
	send(A, 3)
	require.Eventually(t, func() bool { return len(first.payloads()) == 3 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{1, 2, 3}, first.payloads())

	late := &protReader{} // a late attach binds the current receiver
	require.NoError(t, stream.AddConsumer(late))
	send(A, 4)
	require.Eventually(t, func() bool { return len(first.payloads()) == 4 && len(late.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	// a reader that holds the intermediate receiver B still ends on A
	withinT(t, 5*time.Second, "detach", func() {
		stream.RemoveConsumer(first)
		stream.RemoveConsumer(late)
	})
	require.Equal(t, int32(1), c3.stops.Load(), "one final Stop")
}

// ---- item 9: terminal closure rejects a dead binding ----

func TestBindingToAReceiverClosedForGoodFailsTheAttach(t *testing.T) {
	isolateRegistry(t)
	pub := newReconConn(video("", core.CodecH265))
	stream := NewStream(nil)
	require.NoError(t, stream.AddProducer(pub))

	late := &gatedReader{protReader: &protReader{}, entered: make(chan struct{}), release: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(late) }()
	<-late.entered // the receiver was handed out

	pub.track("", core.CodecH265).Close() // the publisher leaves: closed for good
	close(late.release)
	require.Error(t, <-added, "the attach must not succeed on a dead receiver")
}

// ---- item 9: FFmpeg-style placeholder, reconnect FFmpeg -> FFmpeg ----

func TestPlaceholderReconnectKeepsBothReadersAndStopsOnce(t *testing.T) {
	isolateRegistry(t)
	c1, c2 := newPhConn(nil), newPhConn(nil)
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

	a := &protReader{kind: core.KindAudio}
	require.NoError(t, stream.AddConsumer(a))
	require.Eventually(t, func() bool { return c1.backend() != nil }, 2*time.Second, time.Millisecond)

	// the second subscriber (the fix-6 probe): joins after the backend move
	b := &protReader{kind: core.KindAudio}
	require.NoError(t, stream.AddConsumer(b))
	require.Zero(t, c1.stopCount(), "the backend stays up when a second reader joins")
	send(c1.backend(), 1)
	require.Eventually(t, func() bool { return len(a.payloads()) == 1 && len(b.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	prod := stream.producerList()[0]
	_ = c1.Stop() // the connection ends; the stream reconnects into a new placeholder
	waitConn(t, prod, c2)
	require.Eventually(t, func() bool { return c2.backend() != nil }, 2*time.Second, time.Millisecond)
	send(c2.backend(), 2)
	require.Eventually(t, func() bool { return len(a.payloads()) == 2 && len(b.payloads()) == 2 }, 2*time.Second, time.Millisecond)

	// either reader may leave: the survivor keeps receiving, the backend stays up
	stream.RemoveConsumer(a)
	require.Zero(t, c2.stopCount())
	send(c2.backend(), 3)
	require.Eventually(t, func() bool { return len(b.payloads()) == 3 }, 2*time.Second, time.Millisecond)

	stream.RemoveConsumer(b)
	require.Equal(t, 1, c2.stopCount(), "single final Stop")
	require.Equal(t, 1, c1.stopCount()-1, "the first connection was stopped once by the reconnect (plus the test's own drop)")
}

// ---- item 11: a replacement that discovers other media must not serve the predecessor's ----

func TestReaderDuringReplacementWaitsAndTheFallbackIsDialed(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("", core.CodecH264))
	c2 := newReconConn(video("", core.CodecH265)) // the primary now offers H.265 only
	mediasGate, mediasIn := make(chan struct{}), make(chan struct{})
	c2.mediasGate, c2.mediasIn = mediasGate, mediasIn
	c3 := newReconConn(video("", core.CodecH264)) // the fallback source
	HandleFunc("prim", connQueue(c1, c2))
	HandleFunc("fb", connQueue(c3))
	stream, err := New("cam", "prim://a", "fb://b")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1))
	prod := stream.producerList()[0]
	c1.drop()
	<-mediasIn // the replacement's discovery is held

	r2 := &codecReader{&protReader{}, core.CodecH264}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(r2) }()
	select {
	case <-added:
		t.Fatal("a newcomer was served from the predecessor during the replacement")
	case <-time.After(150 * time.Millisecond):
	}

	close(mediasGate)
	require.NoError(t, <-added)
	_ = prod // (the replacement ends as idle: its only reader's H.264 binding cannot continue on H.265)
	send(c3.track("", core.CodecH264), 42)
	require.Eventually(t, func() bool { return len(r2.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{42}, r2.payloads(), "the fallback source delivers")
}

// ---- item 11: last-reader removal while the replacement's discovery is withheld ----

func TestLastReaderRemovalDoesNotWaitForAWithheldDiscovery(t *testing.T) {
	isolateRegistry(t)
	m := video("", core.CodecH264)
	c1, c2 := newReconConn(m), newReconConn(video("", core.CodecH264))
	mediasIn := make(chan struct{})
	c2.mediasGate, c2.mediasIn, c2.intr = make(chan struct{}), mediasIn, make(chan struct{})
	HandleFunc("recon", connQueue(c1, c2))
	stream, err := New("cam", "recon://camera")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1))
	c1.drop()
	<-mediasIn // the peer withholds its response to the replacement's discovery

	withinT(t, 3*time.Second, "last-reader removal waited for the withheld discovery", func() { stream.RemoveConsumer(r1) })
	require.True(t, c2.interrupted.Load(), "the provisional successor was interrupted")
	require.GreaterOrEqual(t, int(c2.stops.Load()), 1, "and disposed")
	require.Nil(t, stream.producerList()[0].currentConn())
}

// ---- item 11: a newcomer is never admitted to an incarnation that is being disposed ----

func TestNewcomerDuringDisposalWaitsAndReceivesFromAFreshConnection(t *testing.T) {
	isolateRegistry(t)
	m := video("", core.CodecH264)
	c1, c2, c3 := newReconConn(m), newReconConn(video("", core.CodecH264)), newReconConn(video("", core.CodecH264))
	stopGate, stopIn := make(chan struct{}), make(chan struct{})
	c1.stopGate, c1.stopIn = stopGate, stopIn
	HandleFunc("recon", connQueue(c1, c2, c3))
	stream, err := New("cam", "recon://camera")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1))
	prod := stream.producerList()[0]
	c1.drop()
	<-stopIn // the reconnect committed the successor and waits for the predecessor's physical Stop
	waitConn(t, prod, c2)

	removed := make(chan struct{})
	go func() { stream.RemoveConsumer(r1); close(removed) }() // the last reader: the successor is chosen for disposal
	require.Eventually(t, func() bool { return c2.interrupted.Load() }, 3*time.Second, time.Millisecond)

	r2 := &codecReader{&protReader{}, core.CodecH264}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(r2) }()
	select {
	case <-added:
		t.Fatal("a newcomer was admitted to the incarnation that is being disposed")
	case <-time.After(100 * time.Millisecond):
	}

	close(stopGate)
	<-removed
	require.NoError(t, <-added)
	waitConn(t, prod, c3)
	send(c3.track("", core.CodecH264), 5)
	require.Eventually(t, func() bool { return len(r2.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, int32(1), c2.stops.Load(), "the disposed incarnation was stopped once")
}

// ---- item 11: the old physical session ends before the next one starts ----

func TestReconnectEndsTheOldSessionBeforeDialingTheNextOne(t *testing.T) {
	isolateRegistry(t)
	w := &sessWorld{}
	mk := func() *reconConn { return newReconConn(video("", core.CodecH264)) }
	conns := []*reconConn{mk(), mk(), mk(), mk()}
	var mu sync.Mutex
	queue := append([]*reconConn(nil), conns...)
	HandleFunc("recon", func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(queue) == 0 {
			return nil, errors.New("no more connections")
		}
		c := queue[0]
		queue = queue[1:]
		return c.withSession(w), nil // the camera counts a session from the dial
	})
	stream, err := New("cam", "recon://camera")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1))
	prod := stream.producerList()[0]
	for i := 0; i < 3; i++ {
		conns[i].drop() // a read timeout: the old session was never torn down
		waitConn(t, prod, conns[i+1])
	}
	send(conns[3].track("", core.CodecH264), 7)
	require.Eventually(t, func() bool { return len(r1.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	dials, active, peak := w.stats()
	require.Equal(t, 4, dials)
	require.Equal(t, 1, peak, "never two physical sessions on one configured stream")
	require.Equal(t, 1, active)
	stream.RemoveConsumer(r1)
	_, active, _ = w.stats()
	require.Zero(t, active)
}

// ---- item 11: shutdown during the first dial ----

func TestShutdownDuringTheColdDialDisposesTheResult(t *testing.T) {
	stream, w := newIOStream(t)
	gate, dialing := make(chan struct{}), make(chan struct{})
	w.mu.Lock()
	w.dialGate, w.dialing = gate, dialing
	w.mu.Unlock()

	a := &codecReader{&protReader{}, core.CodecH264}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(a) }()
	<-dialing

	withinT(t, 2*time.Second, "the forced stop waited for the cold dial", func() { stream.producerList()[0].stop() })
	close(gate) // the dial returns after the shutdown: its result is stale
	require.Error(t, <-added)
	_, active, peak := w.stats()
	require.Equal(t, 1, peak)
	require.Zero(t, active, "no live session is left by the overtaken dial")
	require.Nil(t, stream.producerList()[0].currentConn())
}
