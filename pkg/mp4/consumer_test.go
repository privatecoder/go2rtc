package mp4

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

type observedPipe struct {
	*io.PipeWriter
	entered chan []byte
}

func (p *observedPipe) Write(b []byte) (int, error) {
	p.entered <- bytes.Clone(b)
	return p.PipeWriter.Write(b)
}

func (p *observedPipe) nextWrite(t *testing.T) []byte {
	t.Helper()
	select {
	case b := <-p.entered:
		return b
	case <-time.After(2 * time.Second):
		t.Fatal("MP4 writer never entered the sink")
		return nil
	}
}

// Exercise the real MP4 writer while the peer withholds reads. In the live
// fragment case it has already received the init and a complete AAC fragment.
func TestStopDoesNotWaitForABlockedOutputWrite(t *testing.T) {
	for _, stage := range []string{"initialization", "live fragment", "idle"} {
		t.Run(stage, func(t *testing.T) {
			codec := &core.Codec{Name: core.CodecAAC, ClockRate: 48000, Channels: 2,
				PayloadType: core.PayloadTypeRAW, FmtpLine: "config=1190"}
			media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{codec}}
			track := core.NewReceiver(media, codec)
			cons := NewConsumer(nil)
			require.NoError(t, cons.AddTrack(&core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly}, nil, track))

			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			sink := &observedPipe{PipeWriter: writer, entered: make(chan []byte, 1)}
			written := make(chan struct{})
			go func() { _, _ = cons.WriteTo(sink); close(written) }()

			init := sink.nextWrite(t)
			require.True(t, bytes.Contains(init, []byte("ftyp")))
			if stage != "initialization" {
				got := make([]byte, len(init))
				_, err := io.ReadFull(reader, got)
				require.NoError(t, err)
				require.Equal(t, init, got)

				sample := []byte{1, 2, 3, 4}
				track.Input(&core.Packet{Payload: sample})
				fragment := sink.nextWrite(t)
				require.True(t, bytes.Contains(fragment, []byte("moof")))
				got = make([]byte, len(fragment))
				_, err = io.ReadFull(reader, got)
				require.NoError(t, err)
				require.True(t, bytes.HasSuffix(got, sample))
			}
			if stage == "live fragment" {
				sample := []byte{5, 6, 7, 8}
				track.Input(&core.Packet{Header: rtp.Header{Timestamp: 1024}, Payload: sample})
				require.True(t, bytes.HasSuffix(sink.nextWrite(t), sample))
			}

			stopped := make(chan struct{})
			go func() { _ = cons.Stop(); close(stopped) }()
			select {
			case <-stopped:
			case <-time.After(2 * time.Second):
				t.Fatal("Stop waited for the peer")
			}
			select {
			case <-written:
			case <-time.After(2 * time.Second):
				t.Fatal("MP4 WriteTo was still running after Stop")
			}
		})
	}
}
