package rtsp

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

func TestAudioWritePreservesSharedPacketDuringAdmission(t *testing.T) {
	server, peer := net.Pipe()
	defer server.Close()
	defer peer.Close()
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(2*time.Second)))
	c := NewServer(server)
	c.state = StatePlay
	c.playOK.Store(true)
	write := c.packetWriter(&core.Codec{Name: core.CodecOpus, ClockRate: 48000}, 2, 111)
	packet := &core.Packet{Payload: []byte{42}}
	done := make(chan struct{})
	go func() { write(packet); close(done) }()
	var data [17]byte
	_, err := io.ReadFull(peer, data[:])
	require.NoError(t, err)
	<-done
	require.Equal(t, byte(2), data[1])
	require.Equal(t, uint16(13), binary.BigEndian.Uint16(data[2:4]))
	require.Equal(t, byte(111), data[5])
	require.Equal(t, byte(42), data[16])
	require.False(t, packet.Marker, "another subscriber may still have this same packet queued")
}
