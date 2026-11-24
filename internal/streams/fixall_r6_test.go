package streams

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// Fix-all round 6 (items 9/10 around the binding design). Every test asserts what
// is DELIVERED (packets, decoded video). Master outcomes are in
// .orch/implementer-codex-fixall-r6.md.

// genH264 encodes one H.264 key frame of the given size with ffmpeg (a raw
// Annex B stream), as the AU and parameter sets of a source at that resolution.
func genH264(t *testing.T, w, h int) esFixture {
	t.Helper()
	ff, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is not installed")
	}
	out := filepath.Join(t.TempDir(), "gen.h264")
	cmd := exec.Command(ff, "-v", "error", "-f", "lavfi", "-i", fmt.Sprintf("testsrc=size=%dx%d:rate=25", w, h),
		"-frames:v", "1", "-pix_fmt", "yuv420p", "-c:v", "libx264", "-f", "h264", out)
	outLog, err := cmd.CombinedOutput()
	require.NoError(t, err, string(outLog))
	raw, err := os.ReadFile(out)
	require.NoError(t, err)
	return esFromNALs(splitAnnexB(raw), false)
}

// ---- 1: a fresh reader after a reconnect negotiates the current format ----

// The reconnect keeps the control but changes the stream format (the resolution,
// or RTP to raw). A reader added after the commit must negotiate the successor's
// format: its first successor key frame decodes.
func TestFreshReaderAfterAFormatChangeNegotiatesTheCurrentFormat(t *testing.T) {
	small, big := genH264(t, 176, 144), genH264(t, 322, 242)
	for _, rtpFirst := range []bool{false, true} {
		name := "raw to raw (resolution change)"
		if rtpFirst {
			name = "RTP to raw"
		}
		t.Run(name, func(t *testing.T) {
			isolateRegistry(t)
			first := rawVideo(core.CodecH264, small.fmtp)
			if rtpFirst {
				first.Codecs[0].PayloadType = 96
			}
			c1 := newReconConn(first)
			c2 := newReconConn(rawVideo(core.CodecH264, big.fmtp))
			HandleFunc("r6fmt", connQueue(c1, c2))
			stream, err := New("r6fmt-s", "r6fmt://x")
			require.NoError(t, err)

			old := mp4.NewConsumer(mp4Medias())
			require.NoError(t, stream.AddConsumer(old))
			prod := stream.producerList()[0]
			c1.drop()
			waitConn(t, prod, c2)

			fresh := mp4.NewConsumer(mp4Medias())
			require.NoError(t, stream.AddConsumer(fresh))
			col := &collector{}
			done := make(chan struct{})
			go func() { _, _ = fresh.WriteTo(col); close(done) }()
			// the key frame carries no in-band parameter sets: the decoder only has
			// the init segment the reader negotiated
			c2.track("", core.CodecH264).Input(&core.Packet{Payload: big.vclAU})
			require.Eventually(t, func() bool { return bytes.Count(col.bytes(), []byte("moof")) == 1 }, 2*time.Second, time.Millisecond,
				"the fresh reader received no media of the successor")
			stream.RemoveConsumer(fresh)
			stream.RemoveConsumer(old)
			<-done
			file := col.bytes()
			firstFragment := bytes.Index(file, []byte("moof"))
			require.Positive(t, firstFragment)
			oldSPS, _ := h264.GetParameterSet(small.fmtp)
			newSPS, _ := h264.GetParameterSet(big.fmtp)
			require.True(t, bytes.Contains(file[:firstFragment], newSPS))
			require.False(t, bytes.Contains(file[:firstFragment], oldSPS))
			require.Equal(t, 1, decodedFrames(t, file), "the first successor frame decodes against the init of the fresh reader")
		})
	}
}

// ---- 2: the cache check follows the current physical track ----

// allocConn allocates a receiver on every GetTrack and feeds the latest one.
type allocConn struct {
	*reconConn
	amu  sync.Mutex
	all  []*core.Receiver
	gets int
}

func (c *allocConn) GetTrack(m *core.Media, k *core.Codec) (*core.Receiver, error) {
	r := core.NewReceiver(m, k)
	c.amu.Lock()
	c.all = append(c.all, r)
	c.gets++
	c.amu.Unlock()
	return r, nil
}
func (c *allocConn) latest() *core.Receiver {
	c.amu.Lock()
	defer c.amu.Unlock()
	return c.all[len(c.all)-1]
}
func (c *allocConn) getCount() int {
	c.amu.Lock()
	defer c.amu.Unlock()
	return c.gets
}

// After a same-codec reconnect of a producer that allocates a receiver on every
// GetTrack, a second reader is served from the cache (one physical GetTrack for the
// successor) and both readers receive what the successor emits.
func TestSecondReaderAfterASameCodecReconnectSharesTheSuccessorsTrack(t *testing.T) {
	isolateRegistry(t, "r6alloc")
	m := func() *core.Media { return video("", core.CodecH265) }
	a1, a2 := &allocConn{reconConn: newReconConn(m())}, &allocConn{reconConn: newReconConn(m())}
	var calls atomic.Int32
	HandleFunc("r6alloc", func(string) (core.Producer, error) {
		if calls.Add(1) == 1 {
			return a1, nil
		}
		return a2, nil
	})
	s, err := New("r6alloc-s", "r6alloc://x")
	require.NoError(t, err)
	r1 := &protReader{}
	require.NoError(t, s.AddConsumer(r1))
	a1.drop()
	waitConn(t, s.producerList()[0], a2)
	require.Equal(t, 1, a2.getCount(), "the reconnect negotiated the successor's track once")

	r2 := &protReader{}
	require.NoError(t, s.AddConsumer(r2))
	require.Equal(t, 1, a2.getCount(), "the second reader is served from the cache, not by a second physical GetTrack")
	send(a2.latest(), 42)
	require.Eventually(t, func() bool { return len(r1.payloads()) == 1 && len(r2.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{42}, r1.payloads())
	require.Equal(t, []byte{42}, r2.payloads())
	s.RemoveConsumer(r1)
	s.RemoveConsumer(r2)
}

// ---- 3: owner-first and borrower-first closure ----

// Two streams share one physical receiver; the owner's stop closes it. In both
// orders of the two redials, each stream's existing reader and a reader that is
// admitted after both commits receive its own successor exclusively.
func TestSharedReceiverClosureInEitherOrderKeepsBothStreamsServing(t *testing.T) {
	for _, order := range []string{"borrower first", "overlapping owner first", "owner completed first"} {
		t.Run(order, func(t *testing.T) {
			isolateRegistry(t, "r6a", "r6b")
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
			as, ar, aEntered, aRelease := serve("r6a", a0, a1)
			bs, br, bEntered, bRelease := serve("r6b", b0, b1)
			send(shared, 6)
			require.Eventually(t, func() bool { return len(ar.payloads()) == 1 && len(br.payloads()) == 1 }, 2*time.Second, time.Millisecond)

			if order != "borrower first" {
				b0.c.drop()
				<-bEntered
				if order == "owner completed first" {
					close(bRelease)
					waitConn(t, bs.producerList()[0], b1)
				}
				a0.c.drop()
				<-aEntered
			} else {
				a0.c.drop()
				<-aEntered
				b0.c.drop()
				<-bEntered
			}
			close(aRelease)
			waitConn(t, as.producerList()[0], a1)
			if order != "owner completed first" {
				close(bRelease)
				waitConn(t, bs.producerList()[0], b1)
			}

			freshA, freshB := &protReader{}, &protReader{}
			require.NoError(t, as.AddConsumer(freshA), "a fresh reader of the healthy borrower must be admitted")
			require.NoError(t, bs.AddConsumer(freshB), "a fresh reader of the owner must be admitted")
			send(succA.fixed, 11)
			send(succB.fixed, 22)
			require.Eventually(t, func() bool {
				return len(ar.payloads()) == 2 && len(br.payloads()) == 2 && len(freshA.payloads()) == 1 && len(freshB.payloads()) == 1
			}, 2*time.Second, time.Millisecond)
			time.Sleep(50 * time.Millisecond)
			require.Equal(t, []byte{6, 11}, ar.payloads())
			require.Equal(t, []byte{6, 22}, br.payloads())
			require.Equal(t, []byte{11}, freshA.payloads())
			require.Equal(t, []byte{22}, freshB.payloads())
			as.RemoveConsumer(ar)
			as.RemoveConsumer(freshA)
			bs.RemoveConsumer(br)
			bs.RemoveConsumer(freshB)
		})
	}
}

// ---- 4: a post-commit subscriber never receives a pre-commit packet ----

// A pooled predecessor's fan-out stalled after it took its child list for packet 7.
// A reader that subscribes after the commit and receives the successor's 42 must
// not get 7 when the old fan-out resumes.
func TestPostCommitSubscriberNeverReceivesAPreCommitPacket(t *testing.T) {
	isolateRegistry(t, "r6fence")
	m := sharedMedia()
	r1, r2 := core.NewReceiver(m, m.Codecs[0]), core.NewReceiver(m, m.Codecs[0])
	c1, c2 := newReconConn(m), newReconConn(m)
	c1.fixed, c2.fixed = r1, r2
	HandleFunc("r6fence", connQueue(c1, c2))
	s, err := New("r6fence-s", "r6fence://x")
	require.NoError(t, err)

	// a child ahead of the reader's attachment stalls the fan-out of packet 7
	in, release := make(chan struct{}), make(chan struct{})
	blocker := &core.Node{}
	blocker.Input = func(p *core.Packet) {
		if p.Payload[0] == 7 {
			close(in)
			<-release
		}
	}
	r1.AppendChild(blocker)

	old := &protReader{}
	require.NoError(t, s.AddConsumer(old))
	stalled := make(chan struct{})
	go func() { send(r1, 7); close(stalled) }()
	<-in // the old fan-out holds its child list

	c1.drop()
	waitConn(t, s.producerList()[0], c2)
	fresh := &protReader{}
	require.NoError(t, s.AddConsumer(fresh))
	send(r2, 42)
	require.Eventually(t, func() bool { return len(fresh.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	close(release) // the old fan-out resumes
	<-stalled
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, []byte{42}, fresh.payloads(), "the subscriber received a packet from before it subscribed")
	s.RemoveConsumer(old)
	s.RemoveConsumer(fresh)
}

// ---- 5: a parked control relays nothing of its predecessor ----

// The replacement offers control b only. A's binding is parked: an independent
// publisher that shares the predecessor keeps playing, A hears none of it, and A
// is served again when its control returns.
func TestParkedControlDoesNotRelayItsPredecessor(t *testing.T) {
	isolateRegistry(t, "r6park")
	shared := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000})
	pm := video("", core.CodecH265)
	pub := newReconConn(pm)
	pub.fixed = shared
	other := NewStream(nil)
	require.NoError(t, other.AddProducer(pub))
	indep := &protReader{}
	require.NoError(t, other.AddConsumer(indep))

	c1 := newReconConn(video("a", core.CodecH265))
	c1.fixed = shared
	c2 := newReconConn(video("b", core.CodecH265))
	back := core.NewReceiver(nil, &core.Codec{Name: core.CodecH265, ClockRate: 90000})
	c3 := newReconConn(video("a", core.CodecH265))
	c3.fixed = back
	HandleFunc("r6park", connQueue(c1, c2, c3))
	s, err := New("r6park-s", "r6park://x")
	require.NoError(t, err)
	a := &protReader{}
	require.NoError(t, s.AddConsumer(a))
	prod := s.producerList()[0]

	c1.drop()
	waitConn(t, prod, c2) // only control b is offered: a is parked
	send(shared, 8)
	require.Eventually(t, func() bool { return len(indep.payloads()) == 1 }, 2*time.Second, time.Millisecond, "the independent publisher stays live")
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, a.payloads(), "the parked control relayed its predecessor")

	c2.drop()
	waitConn(t, prod, c3) // control a returns
	send(back, 22)
	require.Eventually(t, func() bool { return len(a.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{22}, a.payloads())
	s.RemoveConsumer(a)
	other.RemoveConsumer(indep)
}

// ---- 6: MP4 video=all: withdrawing another video track keeps the accepted one ----

type afterNthVideo struct {
	*mp4.Consumer
	n, calls int
	hook     func()
}

func (g *afterNthVideo) AddTrack(m *core.Media, c *core.Codec, t *core.Receiver) error {
	err := g.Consumer.AddTrack(m, c, t)
	if err == nil && core.GetKind(t.Codec.Name) == core.KindVideo {
		g.calls++
		if g.calls == g.n {
			g.hook()
		}
	}
	return err
}

// Through the public video=all selection a healthy AVC track delivers its key frame
// and an inter frame while a second video publisher withdraws between them.
func TestWithdrawingASecondVideoTrackKeepsTheAcceptedTracksInterFrames(t *testing.T) {
	isolateRegistry(t)
	avc := loadES(t, "h264_high.h264", false)
	v1, v2 := newReconConn(rawVideo(core.CodecH264, avc.fmtp)), newReconConn(rawVideo(core.CodecH264, avc.fmtp))
	stream := NewStream(nil)
	require.NoError(t, stream.AddProducer(v1))
	require.NoError(t, stream.AddProducer(v2))

	cons := &afterNthVideo{Consumer: mp4.NewConsumer([]*core.Media{{Kind: core.KindVideo, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecAll}}}}), n: 2}
	cons.hook = func() {
		handled := make(chan struct{})
		h := cons.Senders[0].Handler
		var once sync.Once
		cons.Senders[0].Handler = func(p *core.Packet) { h(p); once.Do(func() { close(handled) }) }
		v1.track("", core.CodecH264).Input(&core.Packet{Payload: avc.au})
		<-handled
		v2.track("", core.CodecH264).Close() // the second publisher withdraws without a frame
	}
	require.NoError(t, stream.AddConsumer(cons))
	require.Len(t, cons.Senders, 1, "the withdrawn provisional track was removed")

	col := &collector{}
	done := make(chan struct{})
	go func() { _, _ = cons.WriteTo(col); close(done) }()
	require.Eventually(t, func() bool { return bytes.Count(col.bytes(), []byte("moof")) == 1 }, 2*time.Second, time.Millisecond)
	v1.track("", core.CodecH264).Input(&core.Packet{Header: rtp.Header{Timestamp: 3000}, Payload: interFrame(t, "h264_high.h264")})
	require.Eventually(t, func() bool { return bytes.Count(col.bytes(), []byte("moof")) == 2 }, 2*time.Second, time.Millisecond,
		"the healthy track's inter frame was dropped after the other video track withdrew")
	stream.RemoveConsumer(cons)
	<-done
	require.Equal(t, 2, decodedFrames(t, col.bytes()))
}

// ---- 8: the selected control is carried through fallback selection ----

// A newcomer matched explicit control b. The redial makes b ambiguous; a healthy
// fallback offers a before b (b is served: 22) or only a (an explicit error).
func TestSelectedControlIsCarriedThroughFallbackSelection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fallback []string
		want     []byte
		offline  bool
	}{
		{"fallback a,b", []string{"a", "b"}, []byte{22}, false},
		{"fallback a only", []string{"a"}, nil, false},
		{"unnamed then b", []string{"", "b"}, []byte{22}, false},
		{"unnamed and a", []string{"", "a"}, nil, false},
		{"failed redial", []string{"a", "b"}, []byte{22}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateRegistry(t, "r6carry")
			mk := func(ids ...string) *strictConn {
				var mm []*core.Media
				for _, id := range ids {
					mm = append(mm, video(id, core.CodecH265))
				}
				return &strictConn{newReconConn(mm...), make(chan struct{})}
			}
			first, next, fallback := mk("b", "a"), mk("b", "b", "a"), mk(tc.fallback...)
			var dials atomic.Int32
			HandleFunc("r6carry", func(u string) (core.Producer, error) {
				if strings.HasSuffix(u, "/fb") {
					return fallback, nil
				}
				if dials.Add(1) == 1 {
					return first, nil
				}
				if tc.offline {
					return nil, errors.New("primary offline")
				}
				return next, nil
			})
			s := NewStream([]string{"r6carry://cam", "r6carry://cam/fb"})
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
			<-in
			first.drop()
			if tc.offline {
				require.Eventually(t, func() bool { return isUnavailable(s.producerList()[0]) }, time.Second, time.Millisecond)
			} else {
				select {
				case <-next.started:
				case <-time.After(2 * time.Second):
					t.Fatal("no replacement")
				}
			}
			close(release)
			err := <-added
			if tc.want == nil {
				require.Error(t, err, "control b is offered nowhere: an explicit error, never a")
				return
			}
			require.NoError(t, err)
			defer s.RemoveConsumer(two)
			for _, src := range []*strictConn{next, fallback} {
				for _, id := range []string{"", "a", "b"} {
					if r := src.track(id, core.CodecH265); r != nil {
						v := byte(22)
						if id != "b" {
							v = 11
						}
						send(r, v)
					}
				}
			}
			require.Eventually(t, func() bool { return len(two.payloads()) >= 1 }, 2*time.Second, time.Millisecond)
			time.Sleep(50 * time.Millisecond)
			require.Equal(t, tc.want, two.payloads())
		})
	}
}

// ---- non-blocking: microphone incarnation revalidation after a successful redial ----

// A microphone consumer matched the primary and paused in its own GetTrack while the
// redial SUCCEEDED. Its AddTrack revalidates the media against the new incarnation:
// a changed payload type is used as the replacement advertises it, a codec the
// replacement no longer offers is refused so the fallback serves the microphone.
func TestMicrophoneAdmissionRevalidatesAgainstTheSuccessfulRedial(t *testing.T) {
	back := func(codec string, pt byte) *core.Media {
		return &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly,
			Codecs: []*core.Codec{{Name: codec, ClockRate: 8000, PayloadType: pt}}}
	}
	for _, tc := range []struct {
		name        string
		replacement *core.Media
		wantFB      bool
		wantPT      byte
	}{
		{"payload type 97 to 98", back(core.CodecPCMA, 98), false, 98},
		{"PCMA to PCMU", back(core.CodecPCMU, 0), true, 97}, // the fallback's own format
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateRegistry(t, "r6mic")
			primary := &micPlain{c: newReconConn(video("", core.CodecH265), back(core.CodecPCMA, 97))}
			next := &micPlain{c: newReconConn(video("", core.CodecH265), tc.replacement)}
			fallback := &micPlain{c: newReconConn(video("", core.CodecH265), back(core.CodecPCMA, 97))}
			var dials atomic.Int32
			HandleFunc("r6mic", func(u string) (core.Producer, error) {
				if strings.HasSuffix(u, "/fb") {
					return fallback, nil
				}
				if dials.Add(1) == 1 {
					return primary, nil
				}
				return next, nil
			})
			s := NewStream([]string{"r6mic://cam", "r6mic://cam/fb"})
			viewer := &protReader{}
			require.NoError(t, s.AddConsumer(viewer))

			mic := &micReader{}
			in, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			gated := &gatedMic{micReader: mic, in: in, release: release, once: &once}
			added := make(chan error, 1)
			go func() { added <- s.AddConsumer(gated) }()
			<-in
			primary.c.drop()
			waitConn(t, s.producerList()[0], next)
			close(release)
			require.NoError(t, <-added)

			mic.mictrack().Input(&core.Packet{Payload: []byte{42}})
			target := next
			if tc.wantFB {
				target = fallback
			}
			require.Eventually(t, func() bool { return len(target.mic()) == 1 }, 2*time.Second, time.Millisecond)
			target.mu.Lock()
			pt := target.codecs[0].PayloadType
			target.mu.Unlock()
			require.Equal(t, tc.wantPT, pt, "the microphone is negotiated with the replacement's own format")
			if tc.wantFB {
				require.Empty(t, next.mic(), "nothing was sent in the replacement's incompatible format")
			}
			s.RemoveConsumer(mic)
			s.RemoveConsumer(viewer)
		})
	}
}

// ---- non-blocking: no binding is retained after publisher cycles ----

// External publishers register, serve a reader and leave 24 times on the same
// physical receiver: the receiver keeps no relay, and its JSON never lists its own
// id as its child.
func TestPublisherCyclesLeaveNoBindingOnThePhysicalReceiver(t *testing.T) {
	isolateRegistry(t)
	m := sharedMedia()
	shared := core.NewReceiver(m, m.Codecs[0])
	s := NewStream(nil)
	for i := 0; i < 24; i++ {
		pub := newReconConn(m)
		pub.fixed = shared
		require.NoError(t, s.AddProducer(pub))
		rd := &protReader{}
		require.NoError(t, s.AddConsumer(rd))
		send(shared, byte(i))
		require.Eventually(t, func() bool { return bytes.Equal(rd.payloads(), []byte{byte(i)}) }, time.Second, time.Millisecond)
		s.RemoveConsumer(rd)
		s.RemoveProducer(pub)
	}
	require.Empty(t, shared.Senders(), "bindings were retained on the physical receiver")
	data, err := json.Marshal(shared)
	require.NoError(t, err)
	var info struct {
		ID     uint32   `json:"id"`
		Childs []uint32 `json:"childs"`
	}
	require.NoError(t, json.Unmarshal(data, &info))
	require.Empty(t, info.Childs)

	// and while a reader is attached the receiver does not list itself as its child
	pub := newReconConn(m)
	pub.fixed = shared
	require.NoError(t, s.AddProducer(pub))
	rd := &protReader{}
	require.NoError(t, s.AddConsumer(rd))
	data, err = json.Marshal(shared)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &info))
	require.Len(t, info.Childs, 1)
	require.NotEqual(t, info.ID, info.Childs[0], "the receiver lists its own id as its child")
	s.RemoveConsumer(rd)
	s.RemoveProducer(pub)
}

// A reader can match the predecessor before a reconnect and reach GetTrack after
// the successor was negotiated. Mapping the old selection must reuse that track.
func TestStaleSelectionSharesTheNegotiatedSuccessor(t *testing.T) {
	isolateRegistry(t, "allocating")
	old := newReconConn(video("b", core.CodecH265))
	next := &allocConn{reconConn: newReconConn(video("b", core.CodecH265))}
	var calls atomic.Int32
	HandleFunc("allocating", func(string) (core.Producer, error) {
		if calls.Add(1) == 1 {
			return old, nil
		}
		return next, nil
	})
	s := NewStream("allocating://camera")
	first, late := &protReader{}, &protReader{}
	require.NoError(t, s.AddConsumer(first))
	defer s.RemoveConsumer(first)
	matched, resume := make(chan struct{}), make(chan struct{})
	testHookBeforeGetTrack = func() { close(matched); <-resume }
	defer func() { testHookBeforeGetTrack = nil }()
	result := make(chan error, 1)
	go func() { result <- s.AddConsumer(late) }()
	<-matched
	old.drop()
	waitConn(t, s.producerList()[0], next)
	close(resume)
	require.NoError(t, <-result)
	defer s.RemoveConsumer(late)
	send(next.latest(), 42)
	require.Equal(t, 1, next.getCount())
	require.Eventually(t, func() bool {
		return bytes.Equal(first.payloads(), []byte{42}) && bytes.Equal(late.payloads(), []byte{42})
	}, time.Second, time.Millisecond)
}

type pendingPublisherTrack struct {
	*reconConn
	entered, resume chan struct{}
}

func (p *pendingPublisherTrack) GetTrack(m *core.Media, c *core.Codec) (*core.Receiver, error) {
	close(p.entered)
	<-p.resume
	return p.reconConn.GetTrack(m, c)
}

// Removing a publisher while GetTrack is in flight must invalidate its result.
// The removed publisher remains physically live and can be registered elsewhere.
func TestRemovedPublisherCannotInstallALateBinding(t *testing.T) {
	s := NewStream(nil)
	m := video("", core.CodecH265)
	old := &pendingPublisherTrack{newReconConn(m), make(chan struct{}), make(chan struct{})}
	old.fixed = core.NewReceiver(m, m.Codecs[0])
	fallback := newReconConn(m)
	fallback.fixed = core.NewReceiver(m, m.Codecs[0])
	require.NoError(t, s.AddProducer(old))
	require.NoError(t, s.AddProducer(fallback))
	defer s.RemoveProducer(fallback)
	rd := &protReader{}
	result := make(chan error, 1)
	go func() { result <- s.AddConsumer(rd) }()
	<-old.entered
	s.RemoveProducer(old)
	close(old.resume)
	require.NoError(t, <-result)
	defer s.RemoveConsumer(rd)
	send(old.fixed, 11)
	send(fallback.fixed, 42)
	require.Eventually(t, func() bool { return len(rd.payloads()) > 0 }, time.Second, time.Millisecond)
	require.Equal(t, []byte{42}, rd.payloads())
	require.Empty(t, old.fixed.Senders())
}

// Taps use the receiver nominated in the end callback to negotiate the new
// format. Existing consumers can continue to refer to their original codec.
func TestObserverRenegotiatesWithTheCurrentPhysicalFormat(t *testing.T) {
	isolateRegistry(t, "formatmove")
	first, next := newReconConn(video("main", core.CodecH265)), newReconConn(video("main", core.CodecH265))
	first.medias[0].Codecs[0].PayloadType = 96
	next.medias[0].Codecs[0].PayloadType = core.PayloadTypeRAW
	HandleFunc("formatmove", connQueue(first, next))
	s := NewStream("formatmove://camera")
	reader := &protReader{}
	require.NoError(t, s.AddConsumer(reader))
	defer s.RemoveConsumer(reader)
	prod := s.producerList()[0]
	m := first.medias[0]
	track, err := prod.GetTrack(m, m.Codecs[0])
	require.NoError(t, err)
	moved := make(chan *core.Receiver, 1)
	cancel := track.Observe(nil, func(r *core.Receiver) { moved <- r })
	defer cancel()
	first.drop()
	waitConn(t, prod, next)
	select {
	case successor := <-moved:
		require.NotNil(t, successor)
		require.Equal(t, byte(core.PayloadTypeRAW), successor.Codec.PayloadType)
	case <-time.After(time.Second):
		t.Fatal("missing successor notification")
	}
	send(next.track("main", core.CodecH265), 42)
	require.Eventually(t, func() bool { return bytes.Equal(reader.payloads(), []byte{42}) }, time.Second, time.Millisecond)
}
