package streams

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/rtsp"
	"github.com/AlexxIT/go2rtc/pkg/tcp"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// Hold the replacement's PLAY until the stream has committed it and the pending
// microphone has negotiated its backchannel. All RTSP and RTP use the real Conn.
type microphoneRTSP struct {
	*rtsp.Conn
	play <-chan struct{}
}

func (p *microphoneRTSP) Start() error {
	<-p.play
	return p.Conn.Start()
}

type micFrame struct {
	channel byte
	packet  rtp.Packet
}

func microphonePeer(t *testing.T, audio *core.Media, play <-chan struct{}) (*microphoneRTSP, <-chan micFrame) {
	t.Helper()
	v := video("video", core.CodecH265)
	v.Codecs[0].PayloadType = 96
	sdp, err := core.MarshalSDP("microphone test", []*core.Media{v, audio})
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	client := rtsp.NewClient("rtsp://" + ln.Addr().String() + "/stream")
	client.Backchannel = true
	require.NoError(t, client.Dial())
	t.Cleanup(client.Interrupt)
	socket, err := ln.Accept()
	require.NoError(t, err)
	frames := make(chan micFrame, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		server := rtsp.NewServer(socket)
		for {
			req, err := server.ReadRequest()
			if err != nil {
				return
			}
			res := &tcp.Response{Request: req, Header: make(textproto.MIMEHeader)}
			switch req.Method {
			case rtsp.MethodDescribe:
				res.Header.Set("Content-Type", "application/sdp")
				res.Body = sdp
			case rtsp.MethodSetup:
				res.Header.Set("Session", "1")
				res.Header.Set("Transport", req.Header.Get("Transport"))
			}
			if err := server.WriteResponse(res); err != nil {
				return
			}
			if req.Method == rtsp.MethodPlay {
				break
			}
		}

		// A client sends its first backchannel packet after the PLAY response.
		var header [4]byte
		if _, err := io.ReadFull(socket, header[:]); err != nil || header[0] != '$' {
			return
		}
		body := make([]byte, binary.BigEndian.Uint16(header[2:]))
		if _, err := io.ReadFull(socket, body); err != nil {
			return
		}
		frame := micFrame{channel: header[1]}
		if err := frame.packet.Unmarshal(body); err == nil {
			frames <- frame
		}
	}()
	t.Cleanup(func() {
		_ = socket.Close()
		<-done
	})
	require.NoError(t, client.Describe())
	return &microphoneRTSP{client, play}, frames
}

func TestMicrophoneSuccessfulRedialUsesNegotiatedRTSPPayloadOnTheWire(t *testing.T) {
	for _, tc := range []struct {
		name, codec string
		pt          byte
		fallback    bool
	}{
		{"unchanged", core.CodecPCMA, 97, false},
		{"new payload type", core.CodecPCMA, 98, false},
		{"incompatible codec", core.CodecPCMU, 98, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateRegistry(t, "r6micwire")
			audio := func(name string, pt byte) *core.Media {
				return &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, ID: "talk",
					Codecs: []*core.Codec{{Name: name, ClockRate: 8000, PayloadType: pt}}}
			}
			play := make(chan struct{})
			startPlaying := sync.OnceFunc(func() { close(play) })
			first := &micPlain{c: newReconConn(video("video", core.CodecH265), audio(core.CodecPCMA, 97))}
			next, primaryPackets := microphonePeer(t, audio(tc.codec, tc.pt), play)
			fallback, fallbackPackets := microphonePeer(t, audio(core.CodecPCMA, 99), play)
			var primaryDials, fallbackDials atomic.Int32
			HandleFunc("r6micwire", func(u string) (core.Producer, error) {
				if strings.HasSuffix(u, "/fallback") {
					if fallbackDials.Add(1) == 1 {
						return fallback, nil
					}
				} else {
					switch primaryDials.Add(1) {
					case 1:
						return first, nil
					case 2:
						return next, nil
					}
				}
				return nil, errors.New("unexpected redial")
			})
			s := NewStream([]string{"r6micwire://stream", "r6micwire://stream/fallback"})
			viewer := &protReader{}
			require.NoError(t, s.AddConsumer(viewer))
			t.Cleanup(func() { s.RemoveConsumer(viewer) })

			release := make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			mic := &gatedMic{micReader: &micReader{}, in: make(chan struct{}), release: release, once: &sync.Once{}}
			var addErr error
			added := make(chan struct{})
			go func() {
				defer close(added)
				addErr = s.AddConsumer(mic)
			}()
			t.Cleanup(func() {
				resume()
				<-added
				startPlaying()
				s.RemoveConsumer(mic)
			})
			select {
			case <-mic.in:
			case <-time.After(3 * time.Second):
				t.Fatal("microphone did not match the predecessor")
			}
			first.c.drop()
			waitConn(t, s.producerList()[0], next)
			resume()
			<-added
			require.NoError(t, addErr)
			startPlaying()

			samples := bytes.Repeat([]byte{42}, 1024) // one PCMA repacketizer block
			var got micFrame
			var onFallback bool
			require.Eventually(t, func() bool {
				select {
				case got = <-primaryPackets:
					return true
				case got = <-fallbackPackets:
					onFallback = true
					return true
				default:
					mic.mictrack().Input(&core.Packet{Payload: samples})
					return false
				}
			}, 3*time.Second, 5*time.Millisecond)
			require.Equal(t, byte(2), got.channel)
			require.Equal(t, samples, got.packet.Payload)
			require.Equal(t, tc.fallback, onFallback, "outgoing RTP payload type %d", got.packet.PayloadType)
			if tc.fallback {
				require.Equal(t, byte(99), got.packet.PayloadType)
				require.Empty(t, next.Senders, "incompatible successor accepted the microphone")
			} else {
				require.Equal(t, tc.pt, got.packet.PayloadType)
				require.Zero(t, fallbackDials.Load())
			}
		})
	}
}
