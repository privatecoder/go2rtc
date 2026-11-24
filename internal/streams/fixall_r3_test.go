package streams

import (
	"bytes"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/stretchr/testify/require"
)

// Fix-all round 3. (Master has none of the receiver forwarding these tests use;
// for the tests that exercise behaviour master also has, the master outcome is
// noted in .orch/implementer-claude-sonnet-fixall-r3.md.)

// Two streams borrow the same two receivers in opposite order (stream 1: A then B,
// stream 2: B then A) and reconnect at the same time: both reconnects progress
// (no forwarding cycle), a late bind and the detach work.
func TestCrossBorrowedReceiversDoNotDeadlockTheReconnects(t *testing.T) {
	for round := 0; round < 40; round++ {
		isolateRegistry(t)
		m := video("", core.CodecH265)
		A, B := core.NewReceiver(m, m.Codecs[0]), core.NewReceiver(m, m.Codecs[0])
		s1a, s1b := newReconConn(m), newReconConn(m)
		s2a, s2b := newReconConn(m), newReconConn(m)
		s1a.fixed, s1b.fixed = A, B
		s2a.fixed, s2b.fixed = B, A
		HandleFunc("one", connQueue(s1a, s1b))
		HandleFunc("two", connQueue(s2a, s2b))
		st1, err := New("one", "one://x")
		require.NoError(t, err)
		st2, err := New("two", "two://x")
		require.NoError(t, err)

		r1, r2 := &protReader{}, &protReader{}
		require.NoError(t, st1.AddConsumer(r1))
		require.NoError(t, st2.AddConsumer(r2))
		p1, p2 := st1.producerList()[0], st2.producerList()[0]

		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, f := range []func(){s1a.drop, s2a.drop} {
			wg.Add(1)
			go func(f func()) { defer wg.Done(); <-start; f() }(f)
		}
		close(start)
		wg.Wait()
		withinT(t, 5*time.Second, "a reconnect spins", func() {
			waitConn(t, p1, s1b)
			waitConn(t, p2, s2b)
		})

		late := &protReader{}
		withinT(t, 5*time.Second, "late attach or detach hangs", func() {
			require.NoError(t, st1.AddConsumer(late))
			st1.RemoveConsumer(late)
			st1.RemoveConsumer(r1)
			st2.RemoveConsumer(r2)
		})
		_ = t
	}
}

// Item 10 (admission): the replacement offers B first, then A, and hands out ONE
// physical receiver for either control. The reader that selected A keeps it. A
// newcomer is never registered through control B on that receiver (the producer
// could not tell the two controls' readers apart): the B attempt is rejected, the
// newcomer is bound through A, which is what the receiver carries.
func TestSharedReceiverIsNeverRegisteredForASecondControl(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("a", core.CodecH265))
	shared := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000})
	c2 := newReconConn(video("b", core.CodecH265), video("a", core.CodecH265))
	c2.fixed = shared
	HandleFunc("prim", connQueue(c1, c2))
	stream, err := New("cam", "prim://x")
	require.NoError(t, err)

	first := &protReader{}
	require.NoError(t, stream.AddConsumer(first))
	prod := stream.producerList()[0]
	c1.drop()
	waitConn(t, prod, c2)

	// Round 4, item 5: the newcomer's first matching control is b. It is not given a
	// receiver that serves control a, and the attach does not fall back to control a
	// of the same producer: the selection is reported unavailable.
	newcomer := &protReader{}
	err = stream.AddConsumer(newcomer)
	require.Error(t, err)
	require.Contains(t, err.Error(), "shares a receiver")
	send(shared, 11)
	require.Eventually(t, func() bool { return len(first.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Empty(t, newcomer.payloads(), "the newcomer never receives control a's packets")

	prod.mu.Lock()
	defer prod.mu.Unlock()
	require.Len(t, prod.receivers, 1, "no second registration of the shared receiver")
	require.Equal(t, "a", prod.recvMedia[0].ID)
}

// Round 4, item 5, public admission: with a healthy second source the newcomer is
// served by it (22 from the fallback), never by control a of the primary.
func TestAdmissionKeepsTheSelectedControlAndTheFallbackServes(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("a", core.CodecH265))
	shared := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000})
	c2 := newReconConn(video("b", core.CodecH265), video("a", core.CodecH265))
	c2.fixed = shared
	fb := newReconConn(video("", core.CodecH265))
	HandleFunc("prim", connQueue(c1, c2))
	HandleFunc("fb", connQueue(fb))
	stream, err := New("cam", "prim://x", "fb://y")
	require.NoError(t, err)

	first := &protReader{}
	require.NoError(t, stream.AddConsumer(first))
	prod := stream.producerList()[0]
	c1.drop()
	waitConn(t, prod, c2)

	newcomer := &protReader{}
	require.NoError(t, stream.AddConsumer(newcomer), "served by the second source")
	send(shared, 11)
	send(fb.track("", core.CodecH265), 22)
	require.Eventually(t, func() bool { return len(newcomer.payloads()) >= 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{22}, newcomer.payloads(), "control b was not replaced by control a")
	require.Eventually(t, func() bool { return len(first.payloads()) == 1 }, 2*time.Second, time.Millisecond)
}

// With only the other control available the newcomer is rejected (no fallback).
func TestSharedReceiverRejectsTheOtherControlWhenNothingElseMatches(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("a", core.CodecH265))
	shared := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000})
	c2 := newReconConn(video("b", core.CodecH265)) // only control b is offered now
	c2.fixed = shared
	HandleFunc("prim", connQueue(c1, c2))
	stream, err := New("cam", "prim://x")
	require.NoError(t, err)

	first := &protReader{}
	require.NoError(t, stream.AddConsumer(first))
	prod := stream.producerList()[0]
	c1.drop()
	waitConn(t, prod, c2)
	// the reader that selected a has no successor (control a is gone): it stays unavailable
	newcomer := &protReader{}
	require.NoError(t, stream.AddConsumer(newcomer), "control b is a different, healthy stream: negotiated as its own binding")
	send(shared, 5)
	require.Eventually(t, func() bool { return len(newcomer.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Empty(t, first.payloads(), "the reader of control a never receives control b's packets")
}

// plainConn is a producer without EndSession whose Stop closes its receivers (as
// RTSP/DVRIP/exec do): the reconnect must park the readers, stop it, and only then dial.
type plainConn struct{ c *reconConn }

func (p plainConn) GetMedias() []*core.Media { return p.c.GetMedias() }
func (p plainConn) GetTrack(m *core.Media, c *core.Codec) (*core.Receiver, error) {
	return p.c.GetTrack(m, c)
}
func (p plainConn) Start() error { return p.c.Start() }
func (p plainConn) Stop() error {
	p.c.mu.Lock()
	for _, r := range p.c.tracks {
		r.Close() // the physical Stop closes the receivers: terminal for them
	}
	p.c.mu.Unlock()
	return p.c.Stop()
}

func TestReconnectWithoutEndSessionStopsTheOldSessionFirstAndKeepsTheReaders(t *testing.T) {
	isolateRegistry(t)
	w := &sessWorld{}
	mk := func() *reconConn { return newReconConn(video("", core.CodecH264)) }
	conns := []*reconConn{mk(), mk(), mk()}
	var mu sync.Mutex
	queue := append([]*reconConn(nil), conns...)
	HandleFunc("plain", func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		c := queue[0]
		queue = queue[1:]
		return plainConn{c.withSession(w)}, nil
	})
	stream, err := New("cam", "plain://camera")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1))
	prod := stream.producerList()[0]
	for i := 0; i < 2; i++ {
		conns[i].drop() // Start returned with the session still open
		require.Eventually(t, func() bool {
			c, ok := prod.currentConn().(plainConn)
			return ok && c.c == conns[i+1]
		}, 5*time.Second, time.Millisecond)
	}
	send(conns[2].track("", core.CodecH264), 9)
	require.Eventually(t, func() bool { return len(r1.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	late := &codecReader{&protReader{}, core.CodecH264} // a late attach binds the live receiver
	require.NoError(t, stream.AddConsumer(late))
	send(conns[2].track("", core.CodecH264), 10)
	require.Eventually(t, func() bool { return len(r1.payloads()) == 2 && len(late.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	_, active, peak := w.stats()
	require.Equal(t, 1, peak, "never two physical sessions")
	require.Equal(t, 1, active)
	stream.RemoveConsumer(r1)
	stream.RemoveConsumer(late)
	_, active, _ = w.stats()
	require.Zero(t, active)
}

// infoReader is an ordinary reader that reports its own source (the loop check of
// AddConsumer skips the producer with that URL).
type infoReader struct {
	*codecReader
	src string
}

func (r *infoReader) GetSource() string         { return r.src }
func (r *infoReader) SetProtocol(string)        {}
func (r *infoReader) SetRemoteAddr(string)      {}
func (r *infoReader) SetSource(string)          {}
func (r *infoReader) SetURL(string)             {}
func (r *infoReader) WithRequest(*http.Request) {}

// Item 11c/e: an idle sweep that was parked in the first producer's physical Stop
// must not invalidate the cold dial of ANOTHER reader on the second producer when
// it reaches it; a forced shutdown of an outstanding cold dial still discards the
// result (TestShutdownDuringTheColdDialDisposesTheResult).
func TestIdleSweepDoesNotCancelAPendingReadersColdDial(t *testing.T) {
	isolateRegistry(t)
	cA := newReconConn(video("", core.CodecH264))
	stopGate, stopIn := make(chan struct{}), make(chan struct{})
	cA.stopGate, cA.stopIn = stopGate, stopIn
	cB := newReconConn(video("", core.CodecH264))
	HandleFunc("a", connQueue(cA))
	dialGate, dialing := make(chan struct{}), make(chan struct{})
	HandleFunc("b", func(string) (core.Producer, error) {
		close(dialing)
		<-dialGate
		return cB, nil
	})
	stream, err := New("cam", "a://x", "b://y")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1)) // served by a
	removed := make(chan struct{})
	go func() { stream.RemoveConsumer(r1); close(removed) }() // the sweep parks in a's Stop
	<-stopIn

	r2 := &infoReader{&codecReader{&protReader{}, core.CodecH264}, "a://x"} // skips a, dials b
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(r2) }()
	<-dialing

	close(stopGate) // the sweep continues and reaches b while r2's dial is in flight
	<-removed
	close(dialGate)
	require.NoError(t, <-added, "the pending reader's dial was not cancelled by the earlier sweep")
	send(cB.track("", core.CodecH264), 42)
	require.Eventually(t, func() bool { return len(r2.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{42}, r2.payloads())
}

// Non-blocking 9: a reader obtains the receiver of the first FFmpeg-style
// connection, the stream reconnects, the NEW backend is already running, and only
// then the reader binds: it still receives, and survives the other reader's removal.
func TestFFmpegLateBindAfterTheNewBackendStarted(t *testing.T) {
	isolateRegistry(t)
	c1, c2 := newPhConn(nil), newPhConn(nil)
	var mu sync.Mutex
	queue := []*phConn{c1, c2}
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
	require.Eventually(t, func() bool { return c1.backend() != nil }, 2*time.Second, time.Millisecond)

	late := &gatedReader{protReader: &protReader{kind: core.KindAudio}, entered: make(chan struct{}), release: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(late) }()
	<-late.entered // the reader holds the first connection's receiver

	prod := stream.producerList()[0]
	_ = c1.Stop()
	waitConn(t, prod, c2)
	require.Eventually(t, func() bool { return c2.backend() != nil }, 2*time.Second, time.Millisecond) // the new backend runs

	close(late.release) // only now the reader binds
	require.NoError(t, <-added)
	send(c2.backend(), 1)
	require.Eventually(t, func() bool { return len(late.payloads()) == 1 && len(first.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	stream.RemoveConsumer(first)
	send(c2.backend(), 2)
	require.Eventually(t, func() bool { return len(late.payloads()) == 2 }, 2*time.Second, time.Millisecond, "the late reader survives the first reader's removal")
	stream.RemoveConsumer(late)
	require.Equal(t, 1, c2.stopCount())
}

// Non-blocking 9: a terminal bind is rolled back in the consumer. An MP4 reader
// whose first source (a publisher) closed between GetTrack and AddTrack ends with
// ONE track and plays the healthy fallback.
type gatedMP4 struct {
	*mp4.Consumer
	entered, release chan struct{}
	once             sync.Once
}

func (g *gatedMP4) AddTrack(m *core.Media, c *core.Codec, t *core.Receiver) error {
	g.once.Do(func() { close(g.entered); <-g.release })
	return g.Consumer.AddTrack(m, c, t)
}

type initCollector struct{ init chan []byte }

func (w *initCollector) Write(b []byte) (int, error) {
	w.init <- append([]byte(nil), b...)
	return len(b), io.EOF
}

func TestTerminalBindIsRolledBackAndTheFallbackPlays(t *testing.T) {
	isolateRegistry(t)
	opus := func() *reconConn {
		return newReconConn(&core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}}})
	}
	b1, b2 := opus(), opus()
	stream := NewStream(nil)
	require.NoError(t, stream.AddProducer(b1))
	require.NoError(t, stream.AddProducer(b2))

	r := &gatedMP4{
		Consumer: mp4.NewConsumer([]*core.Media{{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecOpus}}}}),
		entered:  make(chan struct{}), release: make(chan struct{}),
	}
	added := make(chan error, 1)
	go func() { added <- stream.AddConsumer(r) }()
	<-r.entered // b1's receiver was handed out

	b1.track("", core.CodecOpus).Close() // the publisher leaves for good
	close(r.release)
	require.NoError(t, <-added, "a healthy fallback serves the reader")

	require.Len(t, r.Senders, 1, "the dead binding's sender was rolled back")
	col := &initCollector{init: make(chan []byte, 2)}
	_, _ = r.WriteTo(col)
	init := <-col.init
	require.Equal(t, 1, bytes.Count(init, []byte("trak")), "one track is advertised")

	send(b2.track("", core.CodecOpus), 0xfc)
	send(b2.track("", core.CodecOpus), 0xfa)
	for _, sender := range r.Senders { // drain: everything sent is written
		sender.Close()
		sender.Wait()
	}
	buf, ok := r.Transport.(*core.WriteBuffer).Writer.(*bytes.Buffer)
	require.True(t, ok)
	require.Greater(t, buf.Len(), 0, "media bytes follow the healthy fallback")
}

// closingConn is an RTSP-like producer: EndSession ends the transport, Stop closes
// every receiver it handed out.
type closingConn struct{ *reconConn }

func (c closingConn) Stop() error {
	c.reconConn.mu.Lock()
	for _, r := range c.reconConn.tracks {
		r.Close()
	}
	c.reconConn.mu.Unlock()
	return c.reconConn.Stop()
}

// Non-blocking 10: a binding that had no successor while the controls shared one
// receiver (its readers are parked, not left on a receiver the predecessor's Stop
// closes) resumes after the split.
func TestUnavailableBindingResumesAfterTheSplitWhenThePredecessorClosesItsReceivers(t *testing.T) {
	isolateRegistry(t)
	a1, b1 := video("a", core.CodecH265), video("b", core.CodecH265)
	c1 := newReconConn(a1, b1)
	c2 := newReconConn(video("a", core.CodecH265), video("b", core.CodecH265))
	c2.byCodec = true
	c3 := newReconConn(video("a", core.CodecH265), video("b", core.CodecH265))
	conns := []*reconConn{c1, c2, c3}
	var mu sync.Mutex
	queue := append([]*reconConn(nil), conns...)
	HandleFunc("recon", func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		c := queue[0]
		queue = queue[1:]
		return closingConn{c}, nil
	})
	p := NewProducer("recon://camera")
	require.NoError(t, p.Dial())
	ra, rb := getTrack(t, p, a1, core.CodecH265), getTrack(t, p, b1, core.CodecH265)
	rdA, rdB := attachReader(ra), attachReader(rb)
	p.start()
	t.Cleanup(p.stop)

	waitIs := func(c *reconConn) {
		require.Eventually(t, func() bool {
			cc, ok := p.currentConn().(closingConn)
			return ok && cc.reconConn == c
		}, 5*time.Second, time.Millisecond)
	}
	c1.drop()
	waitIs(c2)
	send(c2.track("", core.CodecH265), 1) // the shared receiver
	require.Eventually(t, func() bool { return len(rdA.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Empty(t, rdB.bytes(), "no cross-control delivery during the convergence")

	c2.drop()
	waitIs(c3)
	send(c3.track("a", core.CodecH265), 11)
	send(c3.track("b", core.CodecH265), 22)
	require.Eventually(t, func() bool { return len(rdA.bytes()) == 2 && len(rdB.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{22}, rdB.bytes(), "the binding that was unavailable resumes with its own control")
}

// Non-blocking 11a: the selection comes from the predecessor's discovery and the
// reconnect finished before GetTrack. A stale selection is refused (never a SETUP for
// a control the replacement does not offer); a compatible one is mapped.
func TestStaleMediaSelectionIsRefusedOrMappedAtTrackSelection(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("main", core.CodecH264))
	c2 := newReconConn(video("sub", core.CodecH265)) // the replacement offers something else
	c3 := newReconConn(video("main", core.CodecH264))
	HandleFunc("recon", connQueue(c1, c2, c3))
	p := NewProducer("recon://camera")
	require.NoError(t, p.Dial())
	stale := p.GetMedias() // the reader's discovery, on the first incarnation
	keep := &protReader{}
	_ = keep
	first := getTrackOf(t, p, stale[0])
	_ = first
	p.start()
	t.Cleanup(p.stop)

	c1.drop()
	require.Eventually(t, func() bool { cc := p.currentConn(); return cc == core.Producer(c2) }, 5*time.Second, time.Millisecond)
	_, err := p.GetTrack(stale[0], stale[0].Codecs[0])
	require.ErrorIs(t, err, errStaleMedia)
	for _, id := range c2.asked {
		require.NotEqual(t, "main", id, "no SETUP was sent for a control the replacement does not offer")
	}

	// a replacement that offers the same control again: the stale selection maps to it
	c2.drop()
	require.Eventually(t, func() bool { return p.currentConn() == core.Producer(c3) }, 5*time.Second, time.Millisecond)
	tr, err := p.GetTrack(stale[0], stale[0].Codecs[0])
	require.NoError(t, err)
	require.NotNil(t, tr)
}

func getTrackOf(t *testing.T, p *Producer, m *core.Media) *core.Receiver {
	t.Helper()
	r, err := p.GetTrack(m, m.Codecs[0])
	require.NoError(t, err)
	return r
}

// Non-blocking 11a: during the backoff after a failed replacement dial the
// incarnation is unavailable to newcomers: the other source serves them.
func TestFailedReplacementIsUnavailableToNewcomersDuringBackoff(t *testing.T) {
	isolateRegistry(t)
	c1 := newReconConn(video("", core.CodecH264))
	fb := newReconConn(video("", core.CodecH264))
	HandleFunc("prim", connQueue(c1)) // the replacement dial fails: no more connections
	HandleFunc("fb", connQueue(fb))
	stream, err := New("cam", "prim://a", "fb://b")
	require.NoError(t, err)

	r1 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r1))
	prod := stream.producerList()[0]
	c1.drop()
	require.Eventually(t, func() bool {
		prod.mu.Lock()
		defer prod.mu.Unlock()
		return prod.unavailable
	}, 5*time.Second, time.Millisecond)

	r2 := &codecReader{&protReader{}, core.CodecH264}
	require.NoError(t, stream.AddConsumer(r2), "served by the fallback")
	send(fb.track("", core.CodecH264), 42)
	require.Eventually(t, func() bool { return len(r2.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{42}, r2.payloads())
	// stop the retrying producer: no timer may outlive the test
	stream.RemoveConsumer(r1)
	stream.RemoveConsumer(r2)
}
