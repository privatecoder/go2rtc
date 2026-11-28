package core

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReceiverConcurrentInputCounters(t *testing.T) {
	r := newTestReceiver()
	var stats struct{ Bytes, Packets int }
	data, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(data), `"bytes"`)
	require.NotContains(t, string(data), `"packets"`)

	p := &Packet{Payload: []byte{1, 2, 3}}
	var wg sync.WaitGroup
	const writers, packets = 4, 200
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range packets {
				r.Input(p)
			}
		}()
	}
	for range packets {
		_, err = json.Marshal(r)
		require.NoError(t, err)
	}
	wg.Wait()
	data, err = json.Marshal(r)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &stats))
	require.Equal(t, writers*packets, stats.Packets)
	require.Equal(t, writers*packets*len(p.Payload), stats.Bytes)
}

// A packet may already be inside the binding when its source is replaced.
// The completed handoff fences even this packet from the next generation.
func TestRebindDrainsAdmittedPacket(t *testing.T) {
	old, next := newSrc(), newSrc()
	bind := NewBinding(old, true)
	defer bind.End()
	attachment := bind.bind.cur
	inside, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	bind.AppendChild(&Node{Input: func(p *Packet) {
		if p.Payload[0] == 1 {
			close(inside)
			<-release
		}
	}})
	go feedByte(old, 1)
	<-inside
	switched := make(chan bool, 1)
	go func() { switched <- bind.Rebind(next) }()
	require.Eventually(t, func() bool { return attachment.inFlight.Load() < 0 }, time.Second, time.Millisecond)
	require.Empty(t, switched)
	unblock()
	require.True(t, <-switched)

	var got []byte
	bind.AppendChild(&Node{Input: func(p *Packet) { got = append(got, p.Payload[0]) }})
	attachment.Input(&Packet{Payload: []byte{2}})
	feedByte(next, 3)
	require.Equal(t, []byte{3}, got)
}

// A slow topology mutation must not delay delivery down an established path.
func TestReceiverInputDoesNotWaitForTopologyLocks(t *testing.T) {
	src := newSrc()
	bind := NewBinding(src, true)
	defer bind.End()
	delivered := make(chan struct{})
	bind.AppendChild(&Node{Input: func(*Packet) { close(delivered) }})

	bind.bind.mu.Lock()
	defer bind.bind.mu.Unlock()
	src.mu.Lock()
	defer src.mu.Unlock()
	bind.mu.Lock()
	defer bind.mu.Unlock()

	go feedByte(src, 1)
	select {
	case <-delivered:
	case <-time.After(time.Second):
		t.Fatal("packet delivery blocked while topology locks were held")
	}
}
