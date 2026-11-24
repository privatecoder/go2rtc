package ffmpeg

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all round 4 on the production `#audio=auto` wrapper (NewProducer) over a
// synthetic backend. Master outcomes are in .orch/implementer-claude-sonnet-fixall-r4.md.

// r4Backend is the synthetic FFmpeg backend: it hands out one receiver, runs until
// disconnect is closed, and its Stop closes nothing (a pool-backed session).
type r4Backend struct {
	core.Connection
	r          *core.Receiver
	start      chan struct{}
	disconnect chan struct{}
	stops      atomic.Int32
	startOnce  sync.Once
}

func newR4Backend(m *core.Media, r *core.Receiver) *r4Backend {
	return &r4Backend{Connection: core.Connection{Medias: []*core.Media{m}}, r: r,
		start: make(chan struct{}), disconnect: make(chan struct{})}
}

func (b *r4Backend) GetTrack(*core.Media, *core.Codec) (*core.Receiver, error) { return b.r, nil }
func (b *r4Backend) Start() error {
	b.startOnce.Do(func() { close(b.start) })
	<-b.disconnect
	return nil
}
func (b *r4Backend) Stop() error { b.stops.Add(1); return nil }

func r4Media() *core.Media {
	return &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
		Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 16000}}}
}

// r4Reader is an ordinary audio consumer that records its payload bytes.
type r4Reader struct {
	mu      sync.Mutex
	got     []byte
	senders []*core.Sender
	gate    chan struct{} // AddTrack waits for it (nil: no wait)
	entered chan struct{}
	once    sync.Once
}

func (r *r4Reader) GetMedias() []*core.Media {
	return []*core.Media{{Kind: core.KindAudio, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 16000}}}}
}
func (r *r4Reader) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	if r.gate != nil {
		r.once.Do(func() { close(r.entered) })
		<-r.gate
	}
	s := core.NewSender(media, codec)
	s.Output = func(p *core.Packet) {
		r.mu.Lock()
		r.got = append(r.got, p.Payload[0])
		r.mu.Unlock()
	}
	s.Bind(track)
	s.Start()
	r.mu.Lock()
	r.senders = append(r.senders, s)
	r.mu.Unlock()
	return nil
}
func (r *r4Reader) Stop() error {
	r.mu.Lock()
	ss := r.senders
	r.senders = nil
	r.mu.Unlock()
	for _, s := range ss {
		s.Close()
	}
	return nil
}
func (r *r4Reader) payloads() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.got...)
}

func r4Packet(b byte) *core.Packet { return &core.Packet{Payload: []byte{b}} }

// The wrapper's backend borrows the receiver that an external publisher of ANOTHER
// stream feeds. While only the FFmpeg stream redials (the dial is held), the
// publisher's own reader keeps receiving: nothing of the other stream is moved.
func TestIndependentStreamKeepsPlayingWhileFFmpegRedials(t *testing.T) {
	m := r4Media()
	r := core.NewReceiver(m, m.Codecs[0])
	backend := newR4Backend(m, r)
	var outer atomic.Int32
	redial, release := make(chan struct{}), make(chan struct{})
	streams.HandleFunc("r4indep", func(u string) (core.Producer, error) {
		if strings.HasSuffix(u, "#audio=auto") {
			if outer.Add(1) > 1 {
				close(redial)
				<-release
				return nil, errors.New("unavailable")
			}
			return NewProducer(u)
		}
		return backend, nil
	})
	s := streams.NewStream("r4indep:input#audio=auto")
	reader := &r4Reader{}
	require.NoError(t, s.AddConsumer(reader))
	<-backend.start

	ordinary := streams.NewStream(nil)
	require.NoError(t, ordinary.AddProducer(newR4Backend(m, r)))
	independent := &r4Reader{}
	require.NoError(t, ordinary.AddConsumer(independent))

	r.Input(r4Packet(6))
	require.Eventually(t, func() bool { return len(reader.payloads()) == 1 && len(independent.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	close(backend.disconnect)
	<-redial // the replacement dial of the FFmpeg stream is held
	r.Input(r4Packet(7))
	require.Eventually(t, func() bool { return len(independent.payloads()) == 2 }, 2*time.Second, time.Millisecond,
		"the independent stream lost playback while FFmpeg redials")
	require.Equal(t, []byte{6, 7}, independent.payloads())
	close(release)

	ordinary.RemoveConsumer(independent)
	s.RemoveConsumer(reader)
}

// A reader that holds the first wrapper's receiver is delayed across 24
// reconnects of the production wrapper, then binds: it receives from the live
// endpoint, and the backend is not stopped while it is the last reader.
func TestLongDelayedBindAcrossManyFFmpegReconnects(t *testing.T) {
	const reconnects = 24
	backends := make([]*r4Backend, reconnects+1)
	for i := range backends {
		m := r4Media()
		backends[i] = newR4Backend(m, core.NewReceiver(m, m.Codecs[0]))
	}
	var n atomic.Int32
	streams.HandleFunc("r4late", func(u string) (core.Producer, error) {
		if strings.HasSuffix(u, "#audio=auto") {
			return NewProducer(u)
		}
		i := int(n.Add(1)) - 1
		if i >= len(backends) {
			return nil, errors.New("exhausted")
		}
		return backends[i], nil
	})
	s := streams.NewStream("r4late:fixture#audio=auto")
	first := &r4Reader{}
	require.NoError(t, s.AddConsumer(first))
	<-backends[0].start

	late := &r4Reader{gate: make(chan struct{}), entered: make(chan struct{})}
	added := make(chan error, 1)
	go func() { added <- s.AddConsumer(late) }()
	<-late.entered // the reader holds the first connection's receiver

	for i := 1; i <= reconnects; i++ {
		close(backends[i-1].disconnect)
		select {
		case <-backends[i].start:
		case <-time.After(3 * time.Second):
			t.Fatalf("backend %d never started", i)
		}
	}
	close(late.gate)
	require.NoError(t, <-added)

	end := backends[reconnects]
	end.r.Input(r4Packet(5))
	require.Eventually(t, func() bool { return len(first.payloads()) == 1 && len(late.payloads()) == 1 }, 2*time.Second, time.Millisecond,
		"the delayed reader receives from the live endpoint")
	s.RemoveConsumer(first)
	require.Zero(t, end.stops.Load(), "removing the other reader stopped the backend under the delayed one")
	end.r.Input(r4Packet(6))
	require.Eventually(t, func() bool { return len(late.payloads()) == 2 }, 2*time.Second, time.Millisecond)
	s.RemoveConsumer(late)
}
