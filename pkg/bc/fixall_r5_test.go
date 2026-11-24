package bc

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all rounds 5 and 6: the production BC producer behind a stream, an in-memory camera.

// r5Source wraps the production producer with the two scripted waits of the test:
// Start returns only when resumed (after the transport was cut) and the
// replacement's discovery is withheld.
type r5Source struct {
	*Producer
	ended, resume, discover, release chan struct{}
	discoverOnce, interruptOnce      sync.Once
	releaseOnce, resumeOnce          sync.Once
	interrupted                      chan struct{}
}

func (p *r5Source) Start() error {
	err := p.Producer.Start()
	if p.ended != nil {
		close(p.ended)
		<-p.resume
	}
	return err
}

func (p *r5Source) GetMedias() []*core.Media {
	if p.discover != nil {
		p.discoverOnce.Do(func() { close(p.discover) })
		select {
		case <-p.release:
		case <-p.interrupted:
		}
	}
	return p.Producer.GetMedias()
}

func (p *r5Source) Interrupt() { p.interruptOnce.Do(func() { close(p.interrupted) }) }
func (p *r5Source) letGo() {
	if p.release != nil {
		p.releaseOnce.Do(func() { close(p.release) })
	}
}
func (p *r5Source) resumeNow() {
	if p.resume != nil {
		p.resumeOnce.Do(func() { close(p.resume) })
	}
}

// r5User is a minimal consumer: it binds a sender to the track it is given.
type r5User struct{ core.Connection }

func (c *r5User) Start() error { return nil }
func (c *r5User) AddTrack(m *core.Media, k *core.Codec, tr *core.Receiver) error {
	s := core.NewSender(m, k).WithParent(tr)
	c.Senders = append(c.Senders, s)
	return nil
}

type r5Talk struct {
	s           *streams.Stream
	viewer, mic *r5User
	old, next   *r5Source
	newCam      *fakeCamera
	track       *core.Receiver
}

// r5Setup starts a stream with one viewer and one microphone consumer, talks one
// block through the first session and cuts its transport. The replacement's
// discovery is withheld. Everything is cleaned up when the test ends, also when an
// assertion fails (no retry is left running into the next test).
func r5Setup(t *testing.T, scheme string) *r5Talk {
	camera := func() *fakeCamera {
		f := newBareFake(t)
		f.talkAbility = adpcmAbility(8000, 400)
		f.stream = swan(t)
		return f
	}
	oldCam := camera()
	x := &r5Talk{
		old:    &r5Source{ended: make(chan struct{}), resume: make(chan struct{}), interrupted: make(chan struct{})},
		next:   &r5Source{discover: make(chan struct{}), release: make(chan struct{}), interrupted: make(chan struct{})},
		newCam: camera(),
	}
	var dials atomic.Int32
	streams.HandleFunc(scheme, func(string) (core.Producer, error) {
		var f *fakeCamera
		var src *r5Source
		switch dials.Add(1) {
		case 1:
			f, src = oldCam, x.old
		case 2:
			f, src = x.newCam, x.next
		default:
			return nil, errors.New("no more sessions")
		}
		a, b := net.Pipe()
		go f.serveConn(b)
		p, err := NewProducer(a, fastConfig(), StreamMain, "bc://r5")
		if err != nil {
			return nil, err
		}
		src.Producer = p
		return src, nil
	})
	x.s = streams.NewStream(scheme + "://stream")
	user := func(kind, dir, codec string, hz uint32) *r5User {
		return &r5User{core.Connection{Medias: []*core.Media{{Kind: kind, Direction: dir, Codecs: []*core.Codec{{Name: codec, ClockRate: hz}}}}}}
	}
	x.viewer, x.mic = user("video", core.DirectionSendonly, core.CodecH264, 90000), user("audio", core.DirectionRecvonly, core.CodecPCMA, 8000)
	t.Cleanup(func() {
		x.old.resumeNow()
		x.next.letGo()
		x.s.RemoveConsumer(x.mic)
		x.s.RemoveConsumer(x.viewer)
	})
	require.NoError(t, x.s.AddConsumer(x.viewer))
	require.NoError(t, x.s.AddConsumer(x.mic))
	x.track = x.mic.Receivers[0]

	feed(x.track, tone(401, true))
	require.Eventually(t, func() bool { return len(oldCam.blocks()) == 1 }, 2*time.Second, 2*time.Millisecond)

	_ = x.old.client.conn.Close() // the transport is lost
	select {
	case <-x.old.ended:
	case <-time.After(3 * time.Second):
		t.Fatal("BC Start still running after transport close")
	}
	require.Eventually(t, func() bool { return len(x.track.Senders()) == 0 }, 2*time.Second, time.Millisecond,
		"BC removes the dead socket's microphone sender")

	return x
}

func (x *r5Talk) startReplacement(t *testing.T) {
	x.old.resumeNow()
	select {
	case <-x.next.discover:
	case <-time.After(3 * time.Second):
		t.Fatal("no replacement was dialed: the producer was disposed as idle")
	}
}

// A microphone consumer talked through the first camera session. The transport is
// lost: BC removes its sender from the microphone track as its client ends, while
// the consumer stays. During the replacement's discovery the only video viewer
// leaves. The microphone is still demand: the replacement is not disposed and the
// microphone's next 802 samples arrive as two talk blocks on the new session.
func TestBCTalkSurvivesTheLastViewerLeavingDuringTheReconnect(t *testing.T) {
	x := r5Setup(t, "r5bctalk")
	x.startReplacement(t)

	removed := make(chan struct{})
	go func() { x.s.RemoveConsumer(x.viewer); close(removed) }()
	var interrupted bool
	select {
	case <-removed:
	case <-x.next.interrupted:
		interrupted = true
	case <-time.After(100 * time.Millisecond):
	}
	x.next.letGo()
	<-removed
	require.False(t, interrupted, "the replacement was disposed while the microphone consumer remained")

	// the viewer's removal can return before the replacement's sender attaches: feed
	// the samples only once the microphone is attached to the new session
	require.Eventually(t, func() bool { return len(x.track.Senders()) > 0 }, 5*time.Second, time.Millisecond,
		"the microphone was never attached to the replacement")
	feed(x.track, tone(802, true))
	require.Eventually(t, func() bool { return len(x.newCam.blocks()) == 2 }, 2*time.Second, time.Millisecond,
		"two talk blocks must be delivered on the replacement session")
}

// The only viewer leaves after BC removed the microphone's sender but BEFORE the
// reconnect started (the worker had not taken its snapshot yet): the producer is
// not disposed as idle, the replacement is dialed and the microphone talks on it.
func TestBCTalkSurvivesTheViewerLeavingBeforeTheReconnectStarts(t *testing.T) {
	x := r5Setup(t, "r5bcgap")

	x.s.RemoveConsumer(x.viewer) // the worker is still parked inside Start

	x.startReplacement(t)
	x.next.letGo()
	require.Eventually(t, func() bool { return len(x.track.Senders()) > 0 }, 5*time.Second, time.Millisecond,
		"the microphone was never attached to the replacement")
	feed(x.track, tone(802, true))
	require.Eventually(t, func() bool { return len(x.newCam.blocks()) == 2 }, 2*time.Second, time.Millisecond,
		"two talk blocks must be delivered on the replacement session")
}
