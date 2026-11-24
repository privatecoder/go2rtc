package streams

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/AlexxIT/go2rtc/pkg/rtsp"
	"github.com/AlexxIT/go2rtc/pkg/tcp"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// Fix-all round 5. Every test runs past the dial completion / across both commits
// / across two tracks and asserts what is DELIVERED. Master outcomes are in
// .orch/implementer-claude-sonnet-fixall-r5.md.

// sharedConn is a producer without EndSession whose connection hands out one
// receiver that other streams share; closes makes its Stop close that receiver
// (the owner of a pooled session).
type sharedConn struct {
	c      *reconConn
	closes *core.Receiver
}

func (s *sharedConn) GetMedias() []*core.Media { return s.c.GetMedias() }
func (s *sharedConn) GetTrack(m *core.Media, c *core.Codec) (*core.Receiver, error) {
	return s.c.GetTrack(m, c)
}
func (s *sharedConn) Start() error { return s.c.Start() }
func (s *sharedConn) Stop() error {
	if s.closes != nil {
		s.closes.Close()
	}
	return s.c.Stop()
}

func sharedMedia() *core.Media { return video("", core.CodecH265) }

// ---- blocking 1: the handoff of a borrower never moves another stream's readers ----

// Stream A borrows a receiver that an independent stream feeds (a connection that
// does not close it). Past the commit of A's reconnect the independent reader gets
// the shared receiver's packets exclusively and A's reader gets the successor's
// exclusively.
func TestSharedReceiverAfterTheBorrowersCommitServesEachReaderItsOwnSource(t *testing.T) {
	isolateRegistry(t, "r5borrow")
	m := sharedMedia()
	shared := core.NewReceiver(m, m.Codecs[0])
	pub := newReconConn(m)
	pub.fixed = shared
	other := NewStream(nil)
	require.NoError(t, other.AddProducer(pub))
	independent := &protReader{}
	require.NoError(t, other.AddConsumer(independent))

	first := newReconConn(m)
	first.fixed = shared
	next := newReconConn(m)
	redial, release := make(chan struct{}), make(chan struct{})
	var dials atomic.Int32
	nextConn := &sharedConn{c: next}
	HandleFunc("r5borrow", func(string) (core.Producer, error) {
		switch dials.Add(1) {
		case 1:
			return &sharedConn{c: first}, nil
		case 2:
			close(redial)
			<-release
			return nextConn, nil
		}
		return nil, errors.New("exhausted")
	})
	dep, err := New("r5dep", "r5borrow://x")
	require.NoError(t, err)
	reader := &protReader{}
	require.NoError(t, dep.AddConsumer(reader))

	send(shared, 6)
	require.Eventually(t, func() bool { return len(independent.payloads()) == 1 && len(reader.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	first.drop()
	<-redial
	send(shared, 7) // while the dial is held
	require.Eventually(t, func() bool { return len(independent.payloads()) == 2 && len(reader.payloads()) == 2 }, 2*time.Second, time.Millisecond)
	close(release)
	waitConn(t, dep.producerList()[0], nextConn)

	send(shared, 8)                          // the independent stream's own packet
	send(next.track("", core.CodecH265), 42) // the successor's packet
	require.Eventually(t, func() bool { return len(independent.payloads()) == 3 && len(reader.payloads()) == 3 }, 2*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, []byte{6, 7, 8}, independent.payloads(), "the independent reader got the other stream's packet")
	require.Equal(t, []byte{6, 7, 42}, reader.payloads(), "the borrower's reader still received the shared receiver's packet")

	other.RemoveConsumer(independent)
	dep.RemoveConsumer(reader)
}

// ---- blocking 2: overlapping reconnects on one shared receiver ----

// Two streams share one physical receiver; the owner closes it while the borrower
// is redialing. After both commits reader A receives its stream's successor only,
// and reader B its own.
func TestOverlappingReconnectsOnOneSharedReceiverKeepEachOwnersReaders(t *testing.T) {
	isolateRegistry(t, "r5a", "r5b")
	m := sharedMedia()
	shared := core.NewReceiver(m, m.Codecs[0])
	mk := func(fixed *core.Receiver) *reconConn {
		c := newReconConn(m)
		c.fixed = fixed
		return c
	}
	succA, succB := mk(core.NewReceiver(m, m.Codecs[0])), mk(core.NewReceiver(m, m.Codecs[0]))
	a0, b0 := &sharedConn{c: mk(shared)}, &sharedConn{c: mk(shared), closes: shared}
	a1, b1 := &sharedConn{c: succA}, &sharedConn{c: succB}

	serve := func(scheme string, old, next core.Producer) (*Stream, *protReader, chan struct{}, chan struct{}) {
		var calls atomic.Int32
		entered, release := make(chan struct{}), make(chan struct{})
		HandleFunc(scheme, func(string) (core.Producer, error) {
			switch calls.Add(1) {
			case 1:
				return old, nil
			case 2:
				close(entered)
				<-release
				return next, nil
			}
			return nil, errors.New("exhausted")
		})
		s, err := New(scheme+"-stream", scheme+"://x")
		require.NoError(t, err)
		r := &protReader{}
		require.NoError(t, s.AddConsumer(r))
		return s, r, entered, release
	}
	as, ar, aEntered, aRelease := serve("r5a", a0, a1)
	bs, br, bEntered, bRelease := serve("r5b", b0, b1)

	send(shared, 6)
	require.Eventually(t, func() bool { return len(ar.payloads()) == 1 && len(br.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	a0.c.drop()
	<-aEntered // the borrower has stopped its session and waits for its dial
	b0.c.drop()
	<-bEntered // the owner has stopped physically and closed the shared receiver

	close(aRelease)
	waitConn(t, as.producerList()[0], a1)
	close(bRelease)
	waitConn(t, bs.producerList()[0], b1)

	send(succA.fixed, 11)
	send(succB.fixed, 22)
	require.Eventually(t, func() bool { return len(ar.payloads()) == 2 && len(br.payloads()) == 2 }, 2*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, []byte{6, 11}, ar.payloads(), "reader A must receive its own successor only")
	require.Equal(t, []byte{6, 22}, br.payloads(), "reader B must receive its own successor only")

	as.RemoveConsumer(ar)
	bs.RemoveConsumer(br)
}

// ---- blocking 3: MP4 audio withdrawal keeps the healthy video ----

type afterAudioMP4 struct {
	*mp4.Consumer
	onAudio func()
	calls   int
}

func (g *afterAudioMP4) AddTrack(m *core.Media, c *core.Codec, t *core.Receiver) error {
	err := g.Consumer.AddTrack(m, c, t)
	if err == nil && c.Name == core.CodecAAC {
		g.calls++
		if g.calls == 1 {
			g.onAudio()
		}
	}
	return err
}

func aacMedia() *core.Media {
	return &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
		Codecs: []*core.Codec{{Name: core.CodecAAC, ClockRate: 48000, Channels: 2, PayloadType: core.PayloadTypeRAW, FmtpLine: "config=1190"}}}
}

// A healthy AVC track buffered a valid key frame; a provisional AAC publisher then
// withdrew and a second AAC publisher supplied the audio. The key frame of the
// healthy video track is delivered and decodes; only the withdrawn track's output
// is dropped.
func TestWithdrawnAudioTrackKeepsTheAcceptedVideoKeyFrame(t *testing.T) {
	isolateRegistry(t)
	avc := loadES(t, "h264_high.h264", false)
	vconn := newReconConn(rawVideo(core.CodecH264, avc.fmtp))
	audio := newReconConn(aacMedia())
	spare := newReconConn(aacMedia())
	stream := NewStream(nil)
	require.NoError(t, stream.AddProducer(vconn))
	require.NoError(t, stream.AddProducer(audio))
	require.NoError(t, stream.AddProducer(spare))

	cons := &afterAudioMP4{Consumer: mp4.NewConsumer(nil)}
	cons.onAudio = func() {
		// the healthy video track delivers its key frame while the audio binding is
		// provisional, then the audio publisher withdraws
		handled := make(chan struct{})
		h := cons.Senders[0].Handler
		var once sync.Once
		cons.Senders[0].Handler = func(p *core.Packet) { h(p); once.Do(func() { close(handled) }) }
		vconn.track("", core.CodecH264).Input(&core.Packet{Payload: avc.au})
		<-handled
		audio.track("", core.CodecAAC).Close()
	}
	require.NoError(t, stream.AddConsumer(cons))
	require.Len(t, cons.Senders, 2, "video and the fallback audio")

	col := &collector{}
	done := make(chan struct{})
	go func() { _, _ = cons.WriteTo(col); close(done) }()
	require.Eventually(t, func() bool { return bytes.Count(col.bytes(), []byte("moof")) == 1 }, 2*time.Second, time.Millisecond,
		"the accepted video key frame was erased by the audio rollback")

	// the key frame start of the healthy video track is intact: the next (inter)
	// frame is delivered too
	inter := interFrame(t, "h264_high.h264")
	vconn.track("", core.CodecH264).Input(&core.Packet{Header: rtp.Header{Timestamp: 3000}, Payload: inter})
	require.Eventually(t, func() bool { return bytes.Count(col.bytes(), []byte("moof")) == 2 }, 2*time.Second, time.Millisecond,
		"the audio rollback cleared the shared key frame flag of the video track")
	stream.RemoveConsumer(cons)
	<-done
	require.Equal(t, 2, decodedFrames(t, col.bytes()), "the accepted key frame and the next frame decode")
}

// interFrame returns the first non-IDR slice of a fixture in AVCC form.
func interFrame(t *testing.T, name string) []byte {
	t.Helper()
	seenIDR := false
	for _, n := range annexB(t, name) {
		switch n[0] & 0x1f {
		case 5:
			seenIDR = true
		case 1:
			if seenIDR {
				return avcc(n)
			}
		}
	}
	t.Fatal("no inter frame in the fixture")
	return nil
}

// The consumer's tracks are added while another track is muxing (the muxer is
// shared by the senders): race-free under the detector.
func TestMP4TrackAddedWhileAnotherTrackIsMuxingIsRaceFree(t *testing.T) {
	isolateRegistry(t)
	avc := loadES(t, "h264_high.h264", false)
	vconn := newReconConn(rawVideo(core.CodecH264, avc.fmtp))
	audio := newReconConn(aacMedia())
	stream := NewStream(nil)
	require.NoError(t, stream.AddProducer(vconn))
	require.NoError(t, stream.AddProducer(audio))

	cons := &afterAudioMP4{Consumer: mp4.NewConsumer(nil)}
	stop, stopped := make(chan struct{}), make(chan struct{})
	cons.onAudio = func() {}
	// feed the video continuously from before the audio track is added
	started := make(chan struct{})
	go func() {
		defer close(stopped)
		once := sync.Once{}
		for {
			select {
			case <-stop:
				return
			default:
			}
			if r := vconn.track("", core.CodecH264); r != nil {
				r.Input(&core.Packet{Payload: avc.au})
				once.Do(func() { close(started) })
			}
			time.Sleep(50 * time.Microsecond)
		}
	}()
	require.NoError(t, stream.AddConsumer(&videoFirst{afterAudioMP4: cons, started: started}))
	close(stop)
	<-stopped
	stream.RemoveConsumer(cons)
}

// videoFirst asks for the video track only, then waits for it to be muxing and
// adds the audio track.
type videoFirst struct {
	*afterAudioMP4
	started chan struct{}
}

func (v *videoFirst) AddTrack(m *core.Media, c *core.Codec, t *core.Receiver) error {
	if m.Kind == core.KindAudio {
		select {
		case <-v.started:
		case <-time.After(2 * time.Second):
		}
	}
	return v.afterAudioMP4.AddTrack(m, c, t)
}

// ---- blocking 4: a stale selection never substitutes another explicit control ----

type strictConn struct {
	*reconConn
	started chan struct{}
}

func (c *strictConn) Start() error {
	select {
	case <-c.started:
	default:
		close(c.started)
	}
	return c.reconConn.Start()
}
func (c *strictConn) GetTrack(m *core.Media, k *core.Codec) (*core.Receiver, error) {
	for _, offered := range c.medias {
		if offered.ID == m.ID {
			return c.reconConn.GetTrack(offered, k)
		}
	}
	return nil, errors.New("control is not offered")
}

// A newcomer matched control b, then waits before its track is selected. The
// primary redials and now offers b ambiguously (two entries) or not at all, next to
// control a. The newcomer is never given a's packets: it gets b from the healthy
// fallback or an explicit error.
func TestStaleSelectionNeverSubstitutesAnotherControl(t *testing.T) {
	for _, tc := range []struct {
		name string
		next []string
	}{{"b vanished", []string{"a"}}, {"b ambiguous", []string{"b", "b", "a"}}} {
		for _, withFallback := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/fallback=%v", tc.name, withFallback), func(t *testing.T) {
				isolateRegistry(t, "r5sel")
				mk := func(ids ...string) *strictConn {
					var mm []*core.Media
					for _, id := range ids {
						mm = append(mm, video(id, core.CodecH265))
					}
					return &strictConn{newReconConn(mm...), make(chan struct{})}
				}
				first, next, fallback := mk("b", "a"), mk(tc.next...), mk("b")
				var dials atomic.Int32
				HandleFunc("r5sel", func(u string) (core.Producer, error) {
					if strings.HasSuffix(u, "/fb") {
						return fallback, nil
					}
					if dials.Add(1) == 1 {
						return first, nil
					}
					return next, nil
				})
				sources := []string{"r5sel://cam"}
				if withFallback {
					sources = append(sources, "r5sel://cam/fb")
				}
				s := NewStream(sources)
				one := &protReader{}
				require.NoError(t, s.AddConsumer(one))
				defer s.RemoveConsumer(one)

				in, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				testHookBeforeGetTrack = func() {
					once.Do(func() {
						close(in)
						<-release
					})
				}
				defer func() { testHookBeforeGetTrack = nil }()
				two := &protReader{}
				added := make(chan error, 1)
				go func() { added <- s.AddConsumer(two) }()
				<-in // the newcomer matched control b and waits
				first.drop()
				select {
				case <-next.started:
				case <-time.After(2 * time.Second):
					t.Fatal("no replacement")
				}
				close(release)
				err := <-added
				if !withFallback {
					require.Error(t, err, "control b is gone and no other source offers it")
					return
				}
				require.NoError(t, err)
				defer s.RemoveConsumer(two)
				for _, src := range []*strictConn{next, fallback} {
					for _, id := range []string{"a", "b"} {
						if r := src.track(id, core.CodecH265); r != nil {
							v := byte(22)
							if id == "a" {
								v = 11
							}
							send(r, v)
						}
					}
				}
				require.Eventually(t, func() bool { return len(two.payloads()) >= 1 }, 2*time.Second, time.Millisecond)
				time.Sleep(50 * time.Millisecond)
				require.Equal(t, []byte{22}, two.payloads(), "the selected control b is served by the fallback, never a")
			})
		}
	}
}

// ---- non-blocking: Producer.AddTrack applies the unavailable check ----

// A microphone consumer matched the primary before its redial failed. Its
// AddTrack to the dead incarnation is refused, so the fallback takes it and the
// microphone's packets reach the fallback.
func TestBackchannelAdmissionAcrossAFailedRedialUsesTheFallback(t *testing.T) {
	isolateRegistry(t, "r5micfb")
	back := func() *core.Media {
		return &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly,
			Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}
	}
	primary := &micPlain{c: newReconConn(video("", core.CodecH265), back())}
	fallback := &micPlain{c: newReconConn(video("", core.CodecH265), back())}
	var dials atomic.Int32
	HandleFunc("r5micfb", func(u string) (core.Producer, error) {
		if strings.HasSuffix(u, "/fb") {
			return fallback, nil
		}
		if dials.Add(1) == 1 {
			return primary, nil
		}
		return nil, errors.New("offline")
	})
	s := NewStream([]string{"r5micfb://cam", "r5micfb://cam/fb"})
	viewer := &protReader{}
	require.NoError(t, s.AddConsumer(viewer))

	// the microphone consumer stops inside its own GetTrack (the producer matched)
	mic := &micReader{}
	in, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookBeforeGetTrack = nil
	gated := &gatedMic{micReader: mic, in: in, release: release, once: &once}
	added := make(chan error, 1)
	go func() { added <- s.AddConsumer(gated) }()
	<-in
	primary.c.drop() // the primary's connection ends and its redial fails
	require.Eventually(t, func() bool { return isUnavailable(s.producerList()[0]) }, 2*time.Second, time.Millisecond)
	close(release)
	require.NoError(t, <-added, "the fallback serves the microphone")

	mic.mictrack().Input(&core.Packet{Payload: []byte{42}})
	require.Eventually(t, func() bool { return len(fallback.mic()) == 1 }, 2*time.Second, time.Millisecond,
		"the microphone packet reaches the fallback")
	require.Empty(t, primary.mic(), "nothing was bound to the dead incarnation")
	s.RemoveConsumer(mic)
	s.RemoveConsumer(viewer)
}

// gatedMic is a microphone consumer that stops inside its GetTrack.
type gatedMic struct {
	*micReader
	in, release chan struct{}
	once        *sync.Once
}

func (g *gatedMic) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	g.once.Do(func() {
		close(g.in)
		<-g.release
	})
	return g.micReader.GetTrack(media, codec)
}

// ---- inherited race: RTSP SETUP versus the packet writer ----

type r5Pub struct{ core.Connection }

func (*r5Pub) Start() error { return nil }

type r5Endpoint struct{ *rtsp.Conn }

// A passive RTSP consumer writes packets while the client's SETUP changes the
// connection state: race-free under the detector, the negotiated channel carries
// the packets.
func TestRTSPSetupWhilePacketsFlowIsRaceFree(t *testing.T) {
	pub := &r5Pub{}
	pub.Medias = []*core.Media{{Kind: core.KindAudio, Direction: core.DirectionRecvonly,
		Codecs: []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2, PayloadType: 96}}}}
	s := NewStream(nil)
	require.NoError(t, s.AddProducer(pub))
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	conn := rtsp.NewServer(a)
	conn.Medias = []*core.Media{{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecOpus}}}}
	cons := &r5Endpoint{conn}
	added := make(chan error, 1)
	conn.Listen(func(ev any) {
		if ev == rtsp.MethodDescribe {
			added <- s.AddConsumer(cons)
		}
	})
	accepted := make(chan error, 1)
	go func() { accepted <- conn.Accept() }()
	br := bufio.NewReader(b)
	i := 0
	req := func(verb, path, extra string) *tcp.Response {
		i++
		_, err := fmt.Fprintf(b, "%s rtsp://example/stream%s RTSP/1.0\r\nCSeq: %d\r\n%s\r\n", verb, path, i, extra)
		require.NoError(t, err)
		r, err := tcp.ReadResponse(br)
		require.NoError(t, err)
		require.Equal(t, "200 OK", r.Status)
		return r
	}
	req("DESCRIBE", "", "")
	require.NoError(t, <-added)

	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				pub.Receivers[0].Input(&core.Packet{Payload: []byte{42}})
				time.Sleep(50 * time.Microsecond)
			}
		}
	}()
	time.Sleep(2 * time.Millisecond)
	setup := req("SETUP", "/trackID=0", "Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n")
	req("PLAY", "", "Session: "+strings.Split(setup.Header.Get("Session"), ";")[0]+"\r\n")
	require.NoError(t, <-accepted)
	close(stop)
	<-done
	pub.Receivers[0].Input(&core.Packet{Payload: []byte{42}})
	_ = b.SetReadDeadline(time.Now().Add(2 * time.Second))
	frame := make([]byte, 17)
	for {
		_, err := io.ReadFull(br, frame)
		require.NoError(t, err)
		if frame[16] == 42 {
			require.Equal(t, byte(0), frame[1], "the negotiated channel carries the packet")
			break
		}
	}
	s.RemoveConsumer(cons)
}
