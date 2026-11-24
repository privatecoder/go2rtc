package streams

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/flv"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/AlexxIT/go2rtc/pkg/mpegts"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/pion/rtp"
	pionsrtp "github.com/pion/srtp/v3"
	pion "github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"
)

type withdrawAfterTrack struct {
	core.Consumer
	once     sync.Once
	withdraw func()
}

func (c *withdrawAfterTrack) AddTrack(m *core.Media, codec *core.Codec, track *core.Receiver) error {
	err := c.Consumer.AddTrack(m, codec, track)
	if err == nil {
		c.once.Do(c.withdraw)
	}
	return err
}

func (c *withdrawAfterTrack) RollbackStagedTrack() bool {
	r, ok := c.Consumer.(interface{ RollbackStagedTrack() bool })
	return ok && r.RollbackStagedTrack()
}

var healthyNAL = []byte{0x61, 0x80, 0x22, 0x33}
var withdrawnNAL = []byte{0x61, 0x80, 0xaa, 0xbb}

// The physical publisher emits a distinguishable NAL and closes after the real
// consumer's AddTrack has accepted it, just before control returns to the stream.
func admitProtocolFallback(t *testing.T, consumer core.Consumer) *core.Receiver {
	t.Helper()
	stream := NewStream(nil)
	primary := newReconConn(rawVideo(core.CodecH264, ""))
	fallback := newReconConn(rawVideo(core.CodecH264, ""))
	require.NoError(t, stream.AddProducer(primary))
	require.NoError(t, stream.AddProducer(fallback))
	c := &withdrawAfterTrack{Consumer: consumer, withdraw: func() {
		r := primary.track("", core.CodecH264)
		r.Input(&rtp.Packet{Payload: avcc(withdrawnNAL)})
		r.Close()
	}}
	t.Cleanup(func() { stream.RemoveConsumer(c) })
	require.NoError(t, stream.AddConsumer(c))
	r := fallback.track("", core.CodecH264)
	require.NotNil(t, r)
	return r
}

func readProtocolFallback(t *testing.T, c interface {
	core.Consumer
	io.WriterTo
}) []byte {
	t.Helper()
	r := admitProtocolFallback(t, c)
	col := &collector{}
	done := make(chan struct{})
	go func() { _, _ = c.WriteTo(col); close(done) }()
	r.Input(&rtp.Packet{Payload: avcc(healthyNAL)})
	require.Eventually(t, func() bool { return bytes.Contains(col.bytes(), healthyNAL) }, time.Second, time.Millisecond)
	require.NoError(t, c.Stop())
	<-done
	return col.bytes()
}

func TestProtocolAdmissionMPEGTSLegacyHLS(t *testing.T) {
	b := readProtocolFallback(t, mpegts.NewConsumer())
	packets := bytes.NewReader(b)
	d := mpegts.NewDemuxer()
	pmt, err := d.ReadPacket(packets)
	require.NoError(t, err)
	require.Equal(t, []byte{mpegts.StreamTypeH264}, pmt.Payload, "PMT must list only the fallback")
	require.Equal(t, uint16(0x100), binary.BigEndian.Uint16(b[2*mpegts.PacketSize+1:])&0x1fff, "first media PID")
	frame, err := d.ReadPacket(packets)
	require.NoError(t, err)
	require.True(t, bytes.HasSuffix(frame.Payload, avcc(healthyNAL)))
	require.Zero(t, packets.Len(), "the withdrawn track must not contribute a PES")
}

func TestProtocolAdmissionFLVRTMP(t *testing.T) {
	b := readProtocolFallback(t, flv.NewConsumer())
	require.Equal(t, byte(flv.FlagsVideo), b[4])
	var videoPackets []byte
	for tags := b[13:]; len(tags) > 0; {
		require.GreaterOrEqual(t, len(tags), 15)
		size := int(binary.BigEndian.Uint32(tags[:4]) & 0xffffff)
		require.GreaterOrEqual(t, len(tags), size+15)
		if tags[0] == flv.TagVideo {
			videoPackets = append(videoPackets, tags[12]) // AVC packet type
			if tags[12] == 1 {
				require.Equal(t, avcc(healthyNAL), tags[16:11+size])
			}
		}
		tags = tags[size+15:]
	}
	require.Equal(t, []byte{0, 1}, videoPackets, "one AVC configuration and one fallback NAL")
}

func TestProtocolAdmissionWebRTCWHEP(t *testing.T) {
	api, err := webrtc.NewServerAPI("", "", &webrtc.Filters{Loopback: true, IPs: []string{"127.0.0.1"}, Networks: []string{"udp4"}})
	require.NoError(t, err)
	viewer, err := api.NewPeerConnection(pion.Configuration{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = viewer.Close() })
	_, err = viewer.AddTransceiverFromKind(pion.RTPCodecTypeVideo, pion.RTPTransceiverInit{Direction: pion.RTPTransceiverDirectionRecvonly})
	require.NoError(t, err)
	got := make(chan *rtp.Packet, 1)
	viewer.OnTrack(func(track *pion.TrackRemote, _ *pion.RTPReceiver) {
		if p, _, err := track.ReadRTP(); err == nil {
			got <- p
		}
	})
	offer, err := viewer.CreateOffer(nil)
	require.NoError(t, err)
	gathered := pion.GatheringCompletePromise(viewer)
	require.NoError(t, viewer.SetLocalDescription(offer))
	<-gathered

	pc, err := api.NewPeerConnection(pion.Configuration{})
	require.NoError(t, err)
	consumer := webrtc.NewConn(pc)
	consumer.Mode = core.ModePassiveConsumer
	require.NoError(t, consumer.SetOffer(viewer.LocalDescription().SDP))
	r := admitProtocolFallback(t, consumer)
	answer, err := consumer.GetCompleteAnswer(nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(answer, "m=video "))
	require.Equal(t, 1, strings.Count(answer, "a=sendonly"))
	require.NoError(t, viewer.SetRemoteDescription(pion.SessionDescription{Type: pion.SDPTypeAnswer, SDP: answer}))
	require.Eventually(t, func() bool { return pc.ConnectionState() == pion.PeerConnectionStateConnected }, 5*time.Second, time.Millisecond)
	r.Input(&rtp.Packet{Header: rtp.Header{Timestamp: 9000}, Payload: avcc(healthyNAL)})
	select {
	case p := <-got:
		require.Equal(t, healthyNAL, p.Payload)
	case <-time.After(2 * time.Second):
		t.Fatal("negotiated WebRTC video track delivered no RTP")
	}
	require.Len(t, consumer.Senders, 1, "answer's video sender")
}

type homekitControlConn struct{ net.Conn }

func (c homekitControlConn) LocalAddr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

func TestProtocolAdmissionHomeKit(t *testing.T) {
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer peer.Close()
	left, right := net.Pipe()
	defer right.Close()
	server := srtp.NewServer("127.0.0.1:0")
	consumer := homekit.NewConsumer(homekitControlConn{left}, server)
	port := uint16(peer.LocalAddr().(*net.UDPAddr).Port)
	crypto := camera.SRTPCryptoSuite{MasterKey: strings.Repeat("k", 16), MasterSalt: strings.Repeat("s", 14)}
	consumer.SetOffer(&camera.SetupEndpointsRequest{SessionID: "test", Address: camera.Address{IPAddr: "127.0.0.1", VideoRTPPort: port, AudioRTPPort: port}, VideoCrypto: crypto, AudioCrypto: crypto})
	answer := consumer.GetAnswer()
	video := []camera.RTPParams{{SSRC: 123, PayloadType: 99, RTCPInterval: 60}}
	audio := []camera.RTPParams{{SSRC: 124, PayloadType: 110, RTCPInterval: 60}}
	require.True(t, consumer.SetConfig(&camera.SelectedStreamConfiguration{Control: camera.SessionControl{SessionID: "test"},
		VideoCodec: camera.VideoCodecConfiguration{RTPParams: video}, AudioCodec: camera.AudioCodecConfiguration{RTPParams: audio, CodecParams: []camera.AudioCodecParameters{{RTPTime: []byte{20}}}}}))
	for _, id := range []uint32{123, 124} {
		s := server.GetSession(id)
		require.NotNil(t, s)
		t.Cleanup(func() { server.DelSession(s) })
	}

	r := admitProtocolFallback(t, consumer)
	r.Input(&rtp.Packet{Payload: avcc(healthyNAL)})
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(2*time.Second)))
	buf := make([]byte, 1500)
	n, _, err := peer.ReadFromUDP(buf)
	require.NoError(t, err)
	ctx, err := pionsrtp.CreateContext([]byte(answer.VideoCrypto.MasterKey), []byte(answer.VideoCrypto.MasterSalt), pionsrtp.ProtectionProfileAes128CmHmacSha1_80)
	require.NoError(t, err)
	clear, err := ctx.DecryptRTP(nil, buf[:n], nil)
	require.NoError(t, err)
	var p rtp.Packet
	require.NoError(t, p.Unmarshal(clear))
	require.Equal(t, answer.VideoSSRC, p.SSRC)
	require.Equal(t, byte(99), p.PayloadType)
	require.Equal(t, healthyNAL, p.Payload)
	require.Len(t, consumer.Senders, 1, "only the selected video sender stays attached to the SRTP session")
}
