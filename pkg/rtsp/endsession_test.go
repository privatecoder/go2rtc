package rtsp

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all round 2, item 11: EndSession ends the physical session (the socket)
// but leaves the receivers open for the stream's reconnect to move; Stop closes
// them, and does not close the socket a second time.
func TestEndSessionClosesTheSocketButNotTheReceivers(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()

	c := &Conn{mode: core.ModePassiveConsumer, conn: client, state: StateSetup}
	codec := &core.Codec{Name: core.CodecH265, ClockRate: 90000}
	r := core.NewReceiver(nil, codec)
	c.Receivers = append(c.Receivers, r)

	c.EndSession()
	require.Equal(t, StateNone, c.state)
	_, err := client.Write([]byte("x"))
	require.Error(t, err, "the socket is closed: the camera no longer counts the session")
	require.False(t, r.Terminal(), "the readers' receiver is untouched")

	c.EndSession() // idempotent
	require.NoError(t, c.Stop())
	require.True(t, r.Terminal(), "Stop closes the receivers")
}

// Interrupt closes the socket without taking the protocol lock a blocked SETUP holds.
func TestInterruptDoesNotNeedTheProtocolLock(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	c := &Conn{mode: core.ModePassiveConsumer, conn: client, state: StateSetup}

	c.stateMu.Lock() // a SETUP in flight holds it
	c.Interrupt()
	c.stateMu.Unlock()
	_, err := client.Write([]byte("x"))
	require.Error(t, err)
}

// The Handle loop reads the state while Stop (and EndSession) write it from
// another goroutine: both go through the state lock (the race detector failed
// this on master, pkg/rtsp/conn.go vs producer.go).
func TestHandleLoopAndStopDoNotRaceOnTheState(t *testing.T) {
	setTimeout(t, 5*time.Second)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	serve := func(conn net.Conn) {
		defer conn.Close()
		b := make([]byte, 8192)
		for {
			n, err := conn.Read(b)
			if err != nil || n < 4 {
				return
			}
			switch string(b[:4]) {
			case "DESC":
				body := "v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\ns=x\r\nc=IN IP4 0.0.0.0\r\nt=0 0\r\nm=video 0 RTP/AVP 98\r\na=rtpmap:98 H264/90000\r\na=control:track1\r\n"
				_, _ = conn.Write([]byte("RTSP/1.0 200 OK\r\nCSeq: 1\r\nContent-Type: application/sdp\r\nContent-Length: " + itoa(len(body)) + "\r\n\r\n" + body))
			case "SETU":
				_, _ = conn.Write([]byte("RTSP/1.0 200 OK\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\nCSeq: 3\r\nSession: 1\r\n\r\n"))
			case "PLAY":
				_, _ = conn.Write([]byte("RTSP/1.0 200 OK\r\nCSeq: 4\r\nSession: 1\r\n\r\n"))
			}
		}
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()

	for i := 0; i < 20; i++ {
		client := NewClient("rtsp://" + ln.Addr().String() + "/s")
		require.NoError(t, client.Dial())
		require.NoError(t, client.Describe())
		_, err := client.GetTrack(client.Medias[0], client.Medias[0].Codecs[0])
		require.NoError(t, err)

		started := make(chan struct{})
		go func() { _ = client.Start(); close(started) }()
		time.Sleep(5 * time.Millisecond)
		if i%2 == 0 {
			_ = client.Stop()
		} else {
			client.EndSession()
		}
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("Start did not return after the session ended")
		}
	}
}

func itoa(n int) string { return strconv.Itoa(n) }
