package streams

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// ---- a scripted producer connection ----

type reconConn struct {
	medias   []*core.Media
	failName string         // GetTrack of this codec name fails
	byCodec  bool           // GetTrack returns one receiver per codec, whatever the media (RTSP does this)
	fixed    *core.Receiver // GetTrack always returns this receiver (reused across connections)

	mu     sync.Mutex
	tracks map[string]*core.Receiver
	asked  []string // media IDs that GetTrack was called with

	stop     chan struct{}
	stops    atomic.Int32 // Stop calls
	stopOnce sync.Once
	backs    atomic.Int32 // AddTrack calls (backchannel)

	// scripted blocking points
	mediasGate  chan struct{} // GetMedias blocks until closed
	mediasIn    chan struct{} // closed when GetMedias entered
	intr        chan struct{} // closed by Interrupt; a blocked GetMedias returns then (nil: not interruptible)
	interrupted atomic.Bool
	stopGate    chan struct{} // Stop blocks until closed
	stopIn      chan struct{} // closed when Stop entered

	sess        *sessWorld // physical session accounting (nil: none)
	sessionOnce sync.Once
}

// sessWorld counts the camera's physical sessions: one per connection, from its
// creation until its session ends (EndSession or Stop).
type sessWorld struct {
	mu     sync.Mutex
	active int
	peak   int
	dials  int
}

func (w *sessWorld) begin() {
	w.mu.Lock()
	w.dials++
	w.active++
	if w.active > w.peak {
		w.peak = w.active
	}
	w.mu.Unlock()
}

func (w *sessWorld) stats() (dials, active, peak int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dials, w.active, w.peak
}

func newReconConn(medias ...*core.Media) *reconConn {
	return &reconConn{medias: medias, tracks: map[string]*core.Receiver{}, stop: make(chan struct{})}
}

// withSession makes the connection count as one physical session of w.
func (c *reconConn) withSession(w *sessWorld) *reconConn {
	c.sess = w
	w.begin()
	return c
}

func (c *reconConn) endSession() {
	if c.sess != nil {
		c.sessionOnce.Do(func() {
			c.sess.mu.Lock()
			c.sess.active--
			c.sess.mu.Unlock()
		})
	}
}

// EndSession ends the physical session only (the receivers stay), like rtsp.Conn.
func (c *reconConn) EndSession() { c.endSession() }

// drop makes Start return (the connection's read loop ended) without ending the session.
func (c *reconConn) drop() { c.stopOnce.Do(func() { close(c.stop) }) }

func (c *reconConn) Interrupt() {
	c.mu.Lock()
	ch := c.intr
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

func (c *reconConn) GetMedias() []*core.Media {
	c.mu.Lock()
	g, in, ic := c.mediasGate, c.mediasIn, c.intr
	c.mediasIn = nil
	c.mu.Unlock()
	if in != nil {
		close(in)
	}
	if g != nil {
		if ic != nil {
			select {
			case <-g:
			case <-ic:
				return nil
			}
		} else {
			<-g
		}
	}
	return c.medias
}
func (c *reconConn) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, media.ID)
	if codec.Name == c.failName {
		return nil, errors.New("scripted failure")
	}
	if c.fixed != nil { // a producer that reuses receiver objects across connections
		return c.fixed, nil
	}
	key := media.ID + "/" + codec.Name
	if c.byCodec {
		key = codec.Name
	}
	if r, ok := c.tracks[key]; ok {
		return r, nil
	}
	r := core.NewReceiver(media, codec)
	c.tracks[key] = r
	return r, nil
}
func (c *reconConn) AddTrack(*core.Media, *core.Codec, *core.Receiver) error {
	c.backs.Add(1)
	return nil
}
func (c *reconConn) Start() error { <-c.stop; return nil }
func (c *reconConn) Stop() error {
	c.stops.Add(1)
	c.mu.Lock()
	g, in := c.stopGate, c.stopIn
	c.stopIn = nil
	c.mu.Unlock()
	if in != nil {
		close(in)
	}
	if g != nil {
		<-g
	}
	c.stopOnce.Do(func() { close(c.stop) })
	c.endSession()
	return nil
}
func (c *reconConn) MarshalJSON() ([]byte, error) { return []byte(`{}`), nil }

func (c *reconConn) track(id, codec string) *core.Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byCodec {
		return c.tracks[codec]
	}
	return c.tracks[id+"/"+codec]
}

func video(id string, codecs ...string) *core.Media {
	m := &core.Media{Kind: core.KindVideo, Direction: core.DirectionRecvonly, ID: id}
	for _, name := range codecs {
		m.Codecs = append(m.Codecs, &core.Codec{Name: name, ClockRate: 90000})
	}
	return m
}

// reader attaches a sender to a receiver and records the payload bytes.
type reader struct {
	mu  sync.Mutex
	got []byte
	snd *core.Sender
}

func attachReader(r *core.Receiver) *reader {
	rd := &reader{}
	rd.snd = core.NewSender(nil, r.Codec)
	rd.snd.Handler = func(p *core.Packet) {
		rd.mu.Lock()
		rd.got = append(rd.got, p.Payload[0])
		rd.mu.Unlock()
	}
	rd.snd.HandleRTP(r)
	return rd
}

func (r *reader) bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.got...)
}

func send(r *core.Receiver, b byte) { r.Input(&rtp.Packet{Payload: []byte{b}}) }

// reconSetup dials the first connection, takes one track per (media, codec)
// like readers do, starts the producer and returns it with the conn of the next dial scripted.
func reconSetup(t *testing.T, first *reconConn, next *reconConn, take func(p *Producer, c *reconConn)) *Producer {
	t.Helper()
	isolateRegistry(t)
	var mu sync.Mutex
	queue := []*reconConn{first, next}
	HandleFunc("recon", func(string) (core.Producer, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(queue) == 0 {
			return nil, errors.New("no more connections")
		}
		c := queue[0]
		queue = queue[1:]
		return c, nil
	})

	p := NewProducer("recon://camera")
	require.NoError(t, p.Dial())
	take(p, first)
	p.start()
	t.Cleanup(p.stop)
	return p
}

func getTrack(t *testing.T, p *Producer, m *core.Media, codec string) *core.Receiver {
	t.Helper()
	r, err := p.GetTrack(m, m.MatchCodec(&core.Codec{Name: codec, ClockRate: 90000}))
	require.NoError(t, err)
	return r
}

// endConnection makes the running connection end, as a camera disconnect does:
// the worker then reconnects and moves the receivers to the new connection.
func endConnection(t *testing.T, p *Producer, old, next *reconConn) {
	t.Helper()
	_ = old.Stop()
	require.Eventually(t, func() bool { return p.currentConn() == core.Producer(next) }, 5*time.Second, time.Millisecond)
}

// One media offering two codecs, a reader on each: both move (the first
// matching codec only moved before).
func TestReconnectMovesEveryCodecOfOneMedia(t *testing.T) {
	m1 := video("", core.CodecH264, core.CodecH265)
	m2 := video("", core.CodecH264, core.CodecH265)
	first, next := newReconConn(m1), newReconConn(m2)

	var r264, r265 *core.Receiver
	p := reconSetup(t, first, next, func(p *Producer, c *reconConn) {
		r264 = getTrack(t, p, m1, core.CodecH264)
		r265 = getTrack(t, p, m1, core.CodecH265)
	})
	rd264, rd265 := attachReader(r264), attachReader(r265)

	endConnection(t, p, first, next)
	n264, n265 := next.track("", core.CodecH264), next.track("", core.CodecH265)
	require.NotNil(t, n264)
	require.NotNil(t, n265)
	send(n264, 1)
	send(n265, 2)
	require.Eventually(t, func() bool { return len(rd264.bytes()) == 1 && len(rd265.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{1}, rd264.bytes())
	require.Equal(t, []byte{2}, rd265.bytes())
}

// Two same-codec controls come back in the other order: each reader keeps
// its own control (it was the other one on the legacy path).
func TestReconnectKeepsTheSelectedControlWhenOrderChanges(t *testing.T) {
	main1, sub1 := video("main", core.CodecH265), video("sub", core.CodecH265)
	first := newReconConn(main1, sub1)
	next := newReconConn(video("sub", core.CodecH265), video("main", core.CodecH265))

	var rMain, rSub *core.Receiver
	p := reconSetup(t, first, next, func(p *Producer, c *reconConn) {
		rMain = getTrack(t, p, main1, core.CodecH265)
		rSub = getTrack(t, p, sub1, core.CodecH265)
	})
	rdMain, rdSub := attachReader(rMain), attachReader(rSub)

	endConnection(t, p, first, next)
	send(next.track("main", core.CodecH265), 10)
	send(next.track("sub", core.CodecH265), 20)
	require.Eventually(t, func() bool { return len(rdMain.bytes()) == 1 && len(rdSub.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{10}, rdMain.bytes(), "the main reader still receives main")
	require.Equal(t, []byte{20}, rdSub.bytes(), "the sub reader still receives sub")
}

// The selected control vanished (main still there): the sub reader is NOT moved
// to main, the main reader is.
func TestReconnectDoesNotMoveAReaderToAnotherControl(t *testing.T) {
	main1, sub1 := video("main", core.CodecH265), video("sub", core.CodecH265)
	first := newReconConn(main1, sub1)
	next := newReconConn(video("main", core.CodecH265))

	var rMain, rSub *core.Receiver
	p := reconSetup(t, first, next, func(p *Producer, c *reconConn) {
		rMain = getTrack(t, p, main1, core.CodecH265)
		rSub = getTrack(t, p, sub1, core.CodecH265)
	})
	rdMain, rdSub := attachReader(rMain), attachReader(rSub)

	endConnection(t, p, first, next)
	send(next.track("main", core.CodecH265), 7)
	require.Eventually(t, func() bool { return len(rdMain.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Empty(t, rdSub.bytes(), "the sub reader never receives main")
	for _, id := range next.asked {
		require.Equal(t, "main", id, "only the available control was set up")
	}
}

// One failed GetTrack leaves the other receiver's move intact.
func TestReconnectOneFailedGetTrackKeepsTheOtherMove(t *testing.T) {
	m1 := video("", core.CodecH264, core.CodecH265)
	first := newReconConn(m1)
	next := newReconConn(video("", core.CodecH264, core.CodecH265))
	next.failName = core.CodecH265

	var r264, r265 *core.Receiver
	p := reconSetup(t, first, next, func(p *Producer, c *reconConn) {
		r264 = getTrack(t, p, m1, core.CodecH264)
		r265 = getTrack(t, p, m1, core.CodecH265)
	})
	rd264, rd265 := attachReader(r264), attachReader(r265)

	endConnection(t, p, first, next)
	send(next.track("", core.CodecH264), 3)
	require.Eventually(t, func() bool { return len(rd264.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Empty(t, rd265.bytes())
}

// reconSetupN dials the first of several scripted connections.
func reconSetupN(t *testing.T, conns []*reconConn, take func(p *Producer)) *Producer {
	t.Helper()
	isolateRegistry(t)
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
		return c, nil
	})
	p := NewProducer("recon://camera")
	require.NoError(t, p.Dial())
	take(p)
	p.start()
	t.Cleanup(p.stop)
	return p
}

// Fix-all r2 item 10: two readers selected controls A and B. A reconnect hands
// out ONE physical receiver for both, the next one distinct ones again. A reader
// never receives the other control: B has no identifiable owner on the shared
// receiver and stays unavailable until its own control is back.
func TestSelectedControlsSurviveAMergeAndASplit(t *testing.T) {
	a1, b1 := video("a", core.CodecH265), video("b", core.CodecH265)
	c1 := newReconConn(a1, b1)
	c2 := newReconConn(video("a", core.CodecH265), video("b", core.CodecH265))
	c2.byCodec = true
	c3 := newReconConn(video("a", core.CodecH265), video("b", core.CodecH265))

	var ra, rb *core.Receiver
	p := reconSetupN(t, []*reconConn{c1, c2, c3}, func(p *Producer) {
		ra, rb = getTrack(t, p, a1, core.CodecH265), getTrack(t, p, b1, core.CodecH265)
	})
	rdA, rdB := attachReader(ra), attachReader(rb)

	endConnection(t, p, c1, c2)
	send(c2.track("", core.CodecH265), 1) // the shared physical receiver
	require.Eventually(t, func() bool { return len(rdA.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Empty(t, rdB.bytes(), "the reader of control b never gets control a's packets")

	endConnection(t, p, c2, c3)
	send(c3.track("a", core.CodecH265), 11)
	send(c3.track("b", core.CodecH265), 22)
	require.Eventually(t, func() bool { return len(rdA.bytes()) == 2 && len(rdB.bytes()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{1, 11}, rdA.bytes())
	require.Equal(t, []byte{22}, rdB.bytes(), "each reader receives exactly its own control after the split")
}

// A producer that hands out one receiver for two explicit controls: the second
// control is refused at admission (its readers could not be told apart), so no
// receiver ever carries two controls and the reconnect never has to guess.
func TestSharedReceiverOfTwoControlsIsRefusedAtAdmission(t *testing.T) {
	a, b := video("a", core.CodecH265), video("b", core.CodecH265)
	first := newReconConn(a, b)
	first.byCodec = true
	next := newReconConn(video("a", core.CodecH265), video("b", core.CodecH265))

	var ra *core.Receiver
	p := reconSetupN(t, []*reconConn{first, next}, func(p *Producer) {
		ra = getTrack(t, p, a, core.CodecH265)
		_, err := p.GetTrack(b, b.MatchCodec(&core.Codec{Name: core.CodecH265, ClockRate: 90000}))
		require.Error(t, err, "control b shares control a's receiver")
	})
	rd := attachReader(ra)

	endConnection(t, p, first, next)
	send(next.track("a", core.CodecH265), 3)
	require.Eventually(t, func() bool { return len(rd.bytes()) == 1 }, 2*time.Second, time.Millisecond)
}

// The backchannel (sendonly) path of a reconnect is unchanged: the sender is
// added once to the new connection.
func TestReconnectBackchannelIsAddedOnce(t *testing.T) {
	m1 := video("", core.CodecH264)
	back := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}
	first := newReconConn(m1, back)
	next := newReconConn(video("", core.CodecH264), &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}})

	p := reconSetup(t, first, next, func(p *Producer, c *reconConn) {
		getTrack(t, p, m1, core.CodecH264)
		require.NoError(t, p.AddTrack(back, back.Codecs[0], core.NewReceiver(back, back.Codecs[0])))
	})
	require.Equal(t, int32(1), first.backs.Load())

	endConnection(t, p, first, next)
	require.Equal(t, int32(1), next.backs.Load())
}

// A plain table test of the planning itself.
func TestMatchReceiversPlan(t *testing.T) {
	h265 := &core.Codec{Name: core.CodecH265, ClockRate: 90000}
	mk := func(id string) *core.Media { return video(id, core.CodecH265) }
	rc := core.NewReceiver(nil, h265)

	// unlabeled receivers of the same codec are paired in order with distinct medias
	plan := matchReceivers([]*core.Receiver{rc, core.NewReceiver(nil, h265)},
		[]*core.Media{mk(""), mk("")}, []*core.Media{mk(""), mk("")})
	require.NotNil(t, plan[0])
	require.NotNil(t, plan[1])
	require.NotSame(t, plan[0].media, plan[1].media)

	// an explicit control never matches another one
	plan = matchReceivers([]*core.Receiver{rc}, []*core.Media{mk("sub")}, []*core.Media{mk("main")})
	require.Nil(t, plan[0])

	// an explicit control offered twice is ambiguous: unavailable
	plan = matchReceivers([]*core.Receiver{rc}, []*core.Media{mk("sub")}, []*core.Media{mk("sub"), mk("sub")})
	require.Nil(t, plan[0])

	// the kind must match
	audio := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{h265}}
	plan = matchReceivers([]*core.Receiver{rc}, []*core.Media{mk("")}, []*core.Media{audio})
	require.Nil(t, plan[0])
}
