package wyoming

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

type audioPublisher struct{ core.Connection }

func (*audioPublisher) Start() error { return nil }

type withdrawAudio struct {
	core.Consumer
	withdraw func()
}

func (c *withdrawAudio) AddTrack(m *core.Media, codec *core.Codec, track *core.Receiver) error {
	if err := c.Consumer.AddTrack(m, codec, track); err != nil {
		return err
	}
	if c.withdraw != nil {
		c.withdraw()
		c.withdraw = nil
	}
	return nil
}

func (c *withdrawAudio) RollbackStagedTrack() bool {
	return c.Consumer.(interface{ RollbackStagedTrack() bool }).RollbackStagedTrack()
}

// Both consumers use their default media offers. Withdraw the primary after its
// sender has queued a whole microphone chunk, before AddTrack returns to the stream.
func addAudioFallback(t *testing.T, cons core.Consumer, rate uint32) *core.Receiver {
	t.Helper()
	stream := streams.NewStream(nil)
	var pubs [2]*audioPublisher
	for i := range pubs {
		c := &core.Codec{Name: core.CodecPCML, ClockRate: rate}
		m := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{c}}
		pubs[i] = &audioPublisher{core.Connection{Medias: []*core.Media{m}}}
		stream.AddProducer(pubs[i])
	}
	c := &withdrawAudio{Consumer: cons, withdraw: func() {
		r := pubs[0].Receivers[0]
		r.Input(&core.Packet{Payload: bytes.Repeat([]byte{7}, 640)})
		r.Close()
	}}
	t.Cleanup(func() { stream.RemoveConsumer(c) })
	require.NoError(t, stream.AddConsumer(c))
	require.Len(t, pubs[1].Receivers, 1)
	return pubs[1].Receivers[0]
}

func TestMicrophoneAdmissionDiscardsWithdrawnAudio(t *testing.T) {
	var mu sync.Mutex
	var chunks [][]byte
	mic := newMicConsumer(func(p []byte) {
		mu.Lock()
		defer mu.Unlock()
		chunks = append(chunks, bytes.Clone(p))
	})
	r := addAudioFallback(t, mic, 16000)
	require.Len(t, mic.Senders, 1)
	s := mic.Senders[0]
	require.Equal(t, core.CodecPCML, s.Codec.Name)
	require.Equal(t, uint32(16000), s.Codec.ClockRate)
	require.Equal(t, uint8(1), s.Codec.Channels)

	audio := bytes.Repeat([]byte{42}, 640)
	r.Input(&core.Packet{Payload: audio})
	s.Close()
	s.Wait()
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, [][]byte{audio}, chunks)
}

func TestBackchannelAdmissionDiscardsWithdrawnAudio(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	deadline := time.Now().Add(3 * time.Second)
	require.NoError(t, client.SetReadDeadline(deadline))
	require.NoError(t, server.SetWriteDeadline(deadline))
	b := newBackchannel(server)
	type recording struct {
		events []*Event
		err    error
	}
	read := make(chan recording, 1)
	go func() {
		api := NewAPI(client)
		var got recording
		for {
			e, err := api.ReadEvent()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					got.err = err
				}
				read <- got
				return
			}
			got.events = append(got.events, e)
		}
	}()

	r := addAudioFallback(t, b, 22050)
	require.Len(t, b.Senders, 1)
	s := b.Senders[0]
	require.Equal(t, core.CodecPCML, s.Codec.Name)
	require.Equal(t, uint32(22050), s.Codec.ClockRate)
	audio := bytes.Repeat([]byte{42}, 640)
	r.Input(&core.Packet{Payload: audio})
	s.Close()
	s.Wait()
	require.NoError(t, server.Close())
	got := <-read
	require.NoError(t, got.err)
	require.Len(t, got.events, 1)
	event := got.events[0]
	require.Equal(t, "audio-chunk", event.Type)
	require.Equal(t, audio, event.Payload)
	var format struct{ Rate, Width, Channels int }
	require.NoError(t, json.Unmarshal([]byte(event.Data), &format))
	require.Equal(t, 22050, format.Rate)
	require.Equal(t, 2, format.Width)
	require.Equal(t, 1, format.Channels)
}
