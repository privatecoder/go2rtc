package streams

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/dvrip"
)

// Fix-all round 3, item 11d: the production DVRIP client (login, claim, monitor
// start, codec probe, five-second read timeout) against a loopback camera. The first
// monitor session is kept open until EOF: the stream's reconnect must release it
// BEFORE the second `OPMonitor Start` (DVRIP has no EndSession: the readers are parked,
// the old connection is stopped, then the successor is dialed). Master peaks at 2.
func TestDVRIPReconnectNeverHoldsTwoMonitorSessions(t *testing.T) {
	if testing.Short() {
		t.Skip("takes the five-second read timeout of the DVRIP client")
	}
	isolateRegistry(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var peak, active int
	firstEOF := make(chan struct{})
	secondStart := make(chan struct{})
	allowSecondFrames := make(chan struct{})
	var workers sync.WaitGroup
	defer workers.Wait()

	workers.Add(1)
	go func() {
		defer workers.Done()
		for index := 1; index <= 2; index++ {
			c, e := ln.Accept()
			if e != nil {
				return
			}
			workers.Add(1)
			go func(index int, c net.Conn) {
				defer workers.Done()
				defer c.Close()
				for _, cmd := range []uint16{dvrip.Login, dvrip.OPMonitorClaim, dvrip.OPMonitorStart} {
					var h [20]byte
					if _, e := io.ReadFull(c, h[:]); e != nil {
						return
					}
					n := binary.LittleEndian.Uint32(h[16:])
					if _, e := io.CopyN(io.Discard, c, int64(n)); e != nil {
						return
					}
					if got := binary.LittleEndian.Uint16(h[14:]); got != cmd {
						t.Errorf("received %d wanted %d", got, cmd)
						return
					}
					if cmd != dvrip.OPMonitorStart {
						if e := dvripSend(c, []byte("{\"Ret\":100}\n\x00")); e != nil {
							return
						}
					}
				}
				mu.Lock()
				active++
				if active > peak {
					peak = active
				}
				mu.Unlock()
				if index == 2 {
					close(secondStart)
					<-allowSecondFrames
				}
				video := []byte{0, 0, 1, 0xfc, 2, 25, 80, 60, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 1, 0x65, 0x80}
				audio := []byte{0, 0, 1, 0xfa, 10, 2, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0}
				if err := dvripSend(c, append(video, audio...)); err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, c) // the session stays open until the client closes it
				mu.Lock()
				active--
				mu.Unlock()
				if index == 1 {
					close(firstEOF)
				}
			}(index, c)
		}
	}()

	HandleFunc("dvrip", dvrip.Dial)
	s := NewStream("dvrip://fixture:fixture@" + ln.Addr().String())
	r := &codecReader{&protReader{}, core.CodecH264}
	if e := s.AddConsumer(r); e != nil {
		t.Fatal(e)
	}
	select {
	case <-secondStart:
	case <-time.After(15 * time.Second):
		t.Fatal("no successor monitor")
	}
	// the successor's monitor start is held: the predecessor must already be gone
	select {
	case <-firstEOF:
	case <-time.After(time.Second):
		t.Fatal("the predecessor's monitor session was still open while the successor started")
	}
	close(allowSecondFrames)
	s.RemoveConsumer(r)
	mu.Lock()
	p := peak
	mu.Unlock()
	if p != 1 {
		t.Fatalf("monitor sessions peaked at %d", p)
	}
}

func dvripSend(c net.Conn, body []byte) error {
	h := make([]byte, 20, 20+len(body))
	h[0] = 255
	binary.LittleEndian.PutUint32(h[4:], 1)
	binary.LittleEndian.PutUint32(h[16:], uint32(len(body)))
	n, e := c.Write(append(h, body...))
	if e == nil && n != 20+len(body) {
		return fmt.Errorf("short write: %d", n)
	}
	return e
}
