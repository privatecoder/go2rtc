package streams

import (
	"bytes"
	"io"
	"net/url"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/magic"
	"github.com/AlexxIT/go2rtc/pkg/mjpeg"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/AlexxIT/go2rtc/pkg/probe"
	"github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/AlexxIT/go2rtc/pkg/y4m"
	"github.com/stretchr/testify/require"
)

// Finish the sender before inspecting its output. This includes any media the
// publisher managed to enqueue while its admission was still provisional.
func TestOutputAdmissionKeepsOnlyFallbackBytes(t *testing.T) {
	avc := loadES(t, "h264_high.h264", false)
	old := []byte{0x13, 0xa9, 0xde, 0xf2, 0x78, 0x19}
	good := []byte{0x42, 0xb1, 0x6e, 0x20, 0xd5, 0x7e}
	raw := func(name string) *core.Media { return rawVideo(name, "") }
	mjpegOut, snapshot := mjpeg.NewConsumer(), magic.NewKeyframe()
	adts, yuv, mp4shot := aac.NewConsumer(), y4m.NewConsumer(), mp4.NewKeyframe(nil)
	stats := probe.Create("test", url.Values{"video": {"copy"}})
	audio := raw(core.CodecAAC)
	audio.Kind = core.KindAudio
	audio.Codecs[0].ClockRate, audio.Codecs[0].FmtpLine = 48000, "config=1190"
	for _, tc := range []struct {
		name    string
		cons    core.Consumer
		info    *core.Connection
		media   *core.Media
		payload []byte
	}{
		{"MJPEG", mjpegOut, &mjpegOut.Connection, raw(core.CodecJPEG), good},
		{"keyframe", snapshot, &snapshot.Connection, raw(core.CodecJPEG), good},
		{"AAC", adts, &adts.Connection, audio, good},
		{"Y4M", yuv, &yuv.Connection, rawVideo(core.CodecRAW, "width=2;height=2;colorspace=420jpeg"), good},
		{"probe", stats, &stats.Connection, raw(core.CodecJPEG), good},
		{"MP4 keyframe", mp4shot, &mp4shot.Connection, rawVideo(core.CodecH264, avc.fmtp), avc.au},
	} {
		t.Run(tc.name, func(t *testing.T) {
			firstMedia := tc.media.Clone()
			if tc.name == "Y4M" {
				firstMedia.Codecs[0].FmtpLine = "width=12;height=12;colorspace=420jpeg"
			}
			first, fallback := newReconConn(firstMedia), newReconConn(tc.media)
			stream := NewStream(nil)
			require.NoError(t, stream.AddProducer(first))
			require.NoError(t, stream.AddProducer(fallback))
			name := tc.media.Codecs[0].Name
			consumer := &withdrawAfterTrack{Consumer: tc.cons, withdraw: func() {
				r := first.track("", name)
				payload := old
				if tc.name == "MP4 keyframe" {
					payload = avcc(append([]byte{0x65}, old...))
				}
				r.Input(&core.Packet{Payload: payload})
				r.Close()
			}}
			require.NoError(t, stream.AddConsumer(consumer))
			t.Cleanup(func() { stream.RemoveConsumer(consumer) })
			require.Len(t, tc.info.Senders, 1)
			fallback.track("", name).Input(&core.Packet{Payload: tc.payload})
			sender := tc.info.Senders[0]
			sender.Close()
			sender.Wait()
			if tc.name == "probe" {
				require.Equal(t, len(good), tc.info.Send)
				return
			}
			var got collector
			done := make(chan struct{})
			go func() { _, _ = tc.cons.(io.WriterTo).WriteTo(&got); close(done) }()
			require.Eventually(t, func() bool { return len(got.bytes()) > 0 && (tc.name != "Y4M" || bytes.Contains(got.bytes(), good)) }, time.Second, time.Millisecond)
			require.NoError(t, tc.cons.Stop())
			<-done
			data := got.bytes()
			require.False(t, bytes.Contains(data, old))
			switch tc.name {
			case "MP4 keyframe":
				require.Equal(t, 1, bytes.Count(data, []byte("trak")))
				require.Equal(t, 1, decodedFrames(t, data))
			case "Y4M":
				require.Equal(t, append([]byte("YUV4MPEG2 W2 H2 C420jpeg\nFRAME\n"), good...), data)
			case "AAC":
				require.Len(t, data, aac.ADTSHeaderSize+len(good))
				require.Equal(t, good, data[aac.ADTSHeaderSize:])
			default:
				require.Equal(t, good, data)
			}
		})
	}
}

type irreversibleConsumer struct {
	*protReader
	withdraw func()
	stops    int
}

func (c *irreversibleConsumer) AddTrack(m *core.Media, codec *core.Codec, r *core.Receiver) error {
	err := c.protReader.AddTrack(m, codec, r)
	c.withdraw()
	return err
}

func (c *irreversibleConsumer) Stop() error {
	c.stops++
	return c.protReader.Stop()
}

func TestIrreversibleAdmissionClosesTheWholeConsumer(t *testing.T) {
	stream := NewStream(nil)
	primary, fallback := newReconConn(video("v", core.CodecH265)), newReconConn(video("v", core.CodecH265))
	require.NoError(t, stream.AddProducer(primary))
	require.NoError(t, stream.AddProducer(fallback))
	c := &irreversibleConsumer{protReader: &protReader{}, withdraw: func() { primary.track("v", core.CodecH265).Close() }}
	require.ErrorIs(t, stream.AddConsumer(c), errDiscardConsumer)
	require.Equal(t, 1, c.stops)
	require.Empty(t, stream.consumers)
	require.Empty(t, fallback.asked)
}

// A previously negotiated WebRTC sender can be reused for a second source.
// Rejecting the second attachment must leave the first sender and its queued
// packets intact, including when it has already started writing.
func TestPreviouslyNegotiatedSenderSurvivesFallback(t *testing.T) {
	codec := &core.Codec{Name: core.CodecOpus, ClockRate: 48000, PayloadType: 111}
	m := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, ID: "audio", Codecs: []*core.Codec{codec}}
	first := core.NewReceiver(m, codec)
	snd := core.NewSender(m, codec)
	var got collector
	snd.Handler = func(p *core.Packet) { _, _ = got.Write(p.Payload) }
	snd.HandleRTP(first)
	defer snd.Close()
	c := &webrtc.Conn{Connection: core.Connection{Senders: []*core.Sender{snd}}}
	offer := m.Clone()
	offer.Direction = core.DirectionRecvonly
	primary, fallback := newReconConn(offer), newReconConn(offer.Clone())
	stream := NewStream(nil)
	require.NoError(t, stream.AddProducer(primary))
	require.NoError(t, stream.AddProducer(fallback))
	// Use the actual WebRTC AddTrack reuse path without renegotiating SDP.
	wrapper := &reusedWebRTC{withdrawAfterTrack: withdrawAfterTrack{Consumer: c}, media: m}
	wrapper.withdraw = func() {
		r := primary.track("audio", core.CodecOpus)
		r.Input(&core.Packet{Payload: []byte{7}})
		r.Close()
		first.Input(&core.Packet{Payload: []byte{11}})
	}
	require.NoError(t, stream.AddConsumer(wrapper))
	t.Cleanup(func() { stream.RemoveConsumer(wrapper) })
	fallback.track("audio", core.CodecOpus).Input(&core.Packet{Payload: []byte{42}})
	snd.Close()
	snd.Wait()
	require.Equal(t, []byte{11, 42}, got.bytes())
	require.Equal(t, []*core.Sender{snd}, c.Senders)
}

type reusedWebRTC struct {
	withdrawAfterTrack
	media *core.Media
}

func (c *reusedWebRTC) GetMedias() []*core.Media { return []*core.Media{c.media} }

// This sender already exists, so the fixture needs no peer connection.
func (c *reusedWebRTC) Stop() error { return c.Consumer.(*webrtc.Conn).Connection.Stop() }

type withdrawEarlierMP4 struct {
	*mp4.Consumer
	withdraw func()
}

func (c *withdrawEarlierMP4) AddTrack(m *core.Media, codec *core.Codec, r *core.Receiver) error {
	err := c.Consumer.AddTrack(m, codec, r)
	if err == nil && m.Kind == core.KindAudio {
		c.withdraw()
	}
	return err
}

func TestEarlierWithdrawalAbandonsMultiTrackMP4Admission(t *testing.T) {
	s := NewStream(nil)
	video := rawVideo(core.CodecH264, "")
	audio := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{
		{Name: core.CodecAAC, ClockRate: 48000, FmtpLine: "config=1190", PayloadType: core.PayloadTypeRAW},
	}}
	pub := newReconConn(video, audio)
	require.NoError(t, s.AddProducer(pub))
	c := &withdrawEarlierMP4{Consumer: mp4.NewConsumer(nil), withdraw: func() { pub.track("", core.CodecH264).Close() }}
	require.ErrorIs(t, s.AddConsumer(c), errDiscardConsumer)
	require.Empty(t, s.consumers)
	// Neither the previously accepted video nor the newly bound audio can
	// produce a response after the subscriber has been discarded.
	var output bytes.Buffer
	_, _ = c.WriteTo(&output)
	require.Empty(t, output.Bytes())
}

func TestHealthyEarlyPacketIsDeliveredAfterAdmission(t *testing.T) {
	s := NewStream(nil)
	pub := newReconConn(rawVideo(core.CodecJPEG, ""))
	require.NoError(t, s.AddProducer(pub))
	c := mjpeg.NewConsumer()
	reader := &withdrawAfterTrack{Consumer: c, withdraw: func() { pub.track("", core.CodecJPEG).Input(&core.Packet{Payload: []byte{41}}) }}
	require.NoError(t, s.AddConsumer(reader))
	t.Cleanup(func() { s.RemoveConsumer(reader) })
	pub.track("", core.CodecJPEG).Input(&core.Packet{Payload: []byte{42}})
	c.Senders[0].Close()
	c.Senders[0].Wait()
	var got collector
	done := make(chan struct{})
	go func() { _, _ = c.WriteTo(&got); close(done) }()
	require.Eventually(t, func() bool { return bytes.Equal(got.bytes(), []byte{41, 42}) }, time.Second, time.Millisecond)
	require.NoError(t, c.Stop())
	<-done
}

type audioOnlyReader struct{ protReader }

func (c *audioOnlyReader) GetMedias() []*core.Media {
	return []*core.Media{
		{Kind: core.KindVideo, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecH265}}},
		{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecPCMA}}},
	}
}

func (c *audioOnlyReader) AddTrack(m *core.Media, codec *core.Codec, r *core.Receiver) error {
	if m.Kind == core.KindVideo {
		return core.ErrCantGetTrack
	}
	return c.protReader.AddTrack(m, codec, r)
}

func TestRejectedVideoStillAdmitsAudioFromSameProducer(t *testing.T) {
	s := NewStream(nil)
	pub := newReconConn(video("v", core.CodecH265), &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, ID: "a", Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}})
	require.NoError(t, s.AddProducer(pub))
	c := &audioOnlyReader{}
	require.NoError(t, s.AddConsumer(c))
	t.Cleanup(func() { s.RemoveConsumer(c) })
	send(pub.track("a", core.CodecPCMA), 42)
	require.Eventually(t, func() bool { return bytes.Equal(c.payloads(), []byte{42}) }, time.Second, time.Millisecond)
}
