package homekit

import (
	"encoding/json"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
	"github.com/AlexxIT/go2rtc/pkg/homekit"
	"github.com/AlexxIT/go2rtc/pkg/mdns"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/stretchr/testify/require"
)

type controlConn struct{ net.Conn }

func (c controlConn) LocalAddr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

func prepareHomeKitStart(t *testing.T) (*server, *streams.Stream, *srtp.Server, func(byte), func()) {
	t.Helper()
	s := &server{stream: t.Name(), hap: &hap.Server{}, mdns: &mdns.ServiceEntry{}, accessory: camera.NewAccessory("test", "test", "test", "test", "1")}
	stream, err := streams.New(s.stream)
	require.NoError(t, err)
	t.Cleanup(func() { _ = streams.Delete(s.stream) })
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	control := controlConn{left}
	rtpServer := srtp.NewServer("127.0.0.1:0")
	c := homekit.NewConsumer(control, rtpServer)
	crypto := camera.SRTPCryptoSuite{MasterKey: strings.Repeat("k", 16), MasterSalt: strings.Repeat("s", 14)}
	c.SetOffer(&camera.SetupEndpointsRequest{SessionID: "abc", Address: camera.Address{IPAddr: "127.0.0.1"}, VideoCrypto: crypto, AudioCrypto: crypto})
	c.GetAnswer()
	s.consumer.Store(c)
	conf := camera.SelectedStreamConfiguration{
		Control:    camera.SessionControl{SessionID: "abc", Command: camera.SessionCommandStart},
		VideoCodec: camera.VideoCodecConfiguration{RTPParams: []camera.RTPParams{{SSRC: 42, PayloadType: 99}}},
		AudioCodec: camera.AudioCodecConfiguration{RTPParams: []camera.RTPParams{{SSRC: 43, PayloadType: 110}}, CodecParams: []camera.AudioCodecParameters{{RTPTime: []byte{20}}}},
	}
	command := func(cmd byte) {
		request := conf
		request.Control.Command = cmd
		b, err := tlv8.MarshalBase64(request)
		require.NoError(t, err)
		s.SetCharacteristic(control, s.accessory.AID, s.accessory.GetCharacter(camera.TypeSelectedStreamConfiguration).IID, b)
	}
	readReply := func() {
		require.NoError(t, right.SetReadDeadline(time.Now().Add(time.Second)))
		written := make(chan error, 1)
		go func() { _, err := left.Write([]byte("HAP")); written <- err }()
		b := make([]byte, 3)
		_, err := io.ReadFull(right, b)
		require.NoError(t, err, "the HAP control channel must still deliver the controller's response")
		require.NoError(t, <-written)
		require.Equal(t, []byte("HAP"), b)
	}
	return s, stream, rtpServer, command, readReply
}

func TestFailedAdmissionReleasesHomeKitSessions(t *testing.T) {
	s, _, rtpServer, command, readReply := prepareHomeKitStart(t)
	command(camera.SessionCommandStart)
	require.Empty(t, s.conns)
	require.Nil(t, rtpServer.GetSession(42))
	require.Nil(t, rtpServer.GetSession(43))
	readReply()
	require.Nil(t, s.GetCharacteristic(nil, s.accessory.AID, s.accessory.GetCharacter(camera.TypeSetupEndpoints).IID))
}

type pausedPublisher struct {
	core.Connection
	entered, release chan struct{}
}

func (p *pausedPublisher) Start() error { return nil }
func (p *pausedPublisher) GetTrack(m *core.Media, c *core.Codec) (*core.Receiver, error) {
	close(p.entered)
	<-p.release
	return p.Connection.GetTrack(m, c)
}

func homeKitConnections(t *testing.T, s *server) []json.RawMessage {
	t.Helper()
	b, err := json.Marshal(s)
	require.NoError(t, err)
	var info struct {
		Connections []json.RawMessage `json:"connections"`
	}
	require.NoError(t, json.Unmarshal(b, &info))
	return info.Connections
}

func TestHomeKitActiveSessionKeepsItsSetupAnswer(t *testing.T) {
	s, stream, rtpServer, command, readReply := prepareHomeKitStart(t)
	c := s.accessory.GetCharacter(camera.TypeSetupEndpoints)
	answer := s.GetCharacteristic(nil, s.accessory.AID, c.IID)
	require.NotNil(t, answer)
	p := &pausedPublisher{entered: make(chan struct{}), release: make(chan struct{})}
	close(p.release)
	p.Medias = []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}}}}
	require.NoError(t, stream.AddProducer(p))
	command(camera.SessionCommandStart)
	t.Cleanup(func() { command(camera.SessionCommandEnd) })
	require.Len(t, homeKitConnections(t, s), 1)
	require.Equal(t, answer, s.GetCharacteristic(nil, s.accessory.AID, c.IID))
	command(camera.SessionCommandStart)
	require.Len(t, homeKitConnections(t, s), 1, "duplicate Start must reuse the existing session")
	readReply()
	command(camera.SessionCommandEnd)
	require.Eventually(t, func() bool { return len(homeKitConnections(t, s)) == 0 }, time.Second, time.Millisecond)
	require.Nil(t, rtpServer.GetSession(42))
	require.Nil(t, s.GetCharacteristic(nil, s.accessory.AID, c.IID))
}

func TestHomeKitEndDuringPendingStart(t *testing.T) {
	s, stream, rtpServer, command, readReply := prepareHomeKitStart(t)
	p := &pausedPublisher{entered: make(chan struct{}), release: make(chan struct{})}
	p.Medias = []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}}}}
	require.NoError(t, stream.AddProducer(p))
	release := sync.OnceFunc(func() { close(p.release) })
	done := make(chan struct{})
	go func() { defer close(done); command(camera.SessionCommandStart) }()
	t.Cleanup(func() { release(); <-done; command(camera.SessionCommandEnd) })
	select {
	case <-p.entered:
	case <-time.After(time.Second):
		t.Fatal("Start never reached track admission")
	}
	require.NotNil(t, rtpServer.GetSession(42))
	require.Empty(t, homeKitConnections(t, s), "uncommitted HomeKit consumer in diagnostics")
	command(camera.SessionCommandEnd)
	require.Nil(t, rtpServer.GetSession(42), "End must retire the negotiated SRTP endpoint while admission is blocked")
	release()
	<-done
	require.Empty(t, homeKitConnections(t, s), "a late Start completion published an ended consumer")
	require.Nil(t, rtpServer.GetSession(43))
	b, err := json.Marshal(stream)
	require.NoError(t, err)
	var info struct {
		Consumers []json.RawMessage `json:"consumers"`
	}
	require.NoError(t, json.Unmarshal(b, &info))
	require.Empty(t, info.Consumers)
	readReply()
}
