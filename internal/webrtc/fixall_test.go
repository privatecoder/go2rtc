package webrtc

import (
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	pkgwebrtc "github.com/AlexxIT/go2rtc/pkg/webrtc"
	pion "github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"
)

// newWHIPPeer builds a real Pion peer connection wrapped like the handler does,
// with the close handler installed right after creation.
func newWHIPPeer(t *testing.T, stream *streams.Stream, id string) (*pkgwebrtc.Conn, *whipPeer, *pion.PeerConnection) {
	t.Helper()
	pc, err := pion.NewPeerConnection(pion.Configuration{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })

	prod := pkgwebrtc.NewConn(pc)
	prod.Mode = core.ModePassiveProducer
	peer := &whipPeer{}
	prod.Listen(func(msg any) {
		if state, ok := msg.(pion.PeerConnectionState); ok && state == pion.PeerConnectionStateClosed {
			peer.closePeer(stream, prod, id)
		}
	})
	return prod, peer, pc
}

func peerClosed(peer *whipPeer) bool {
	sessionsMu.Lock()
	defer sessionsMu.Unlock()
	return peer.closed
}

func sessionExists(id string) bool {
	sessionsMu.Lock()
	defer sessionsMu.Unlock()
	_, ok := sessions[id]
	return ok
}

func nothingLeft(t *testing.T, stream *streams.Stream, id string) {
	t.Helper()
	require.False(t, sessionExists(id), "no dead session entry")
	require.Equal(t, []string{"whiptest://a"}, stream.Sources(), "no dead producer")
}

// Fix-all item 3: a real Pion closed event that fires BEFORE the session is
// registered is remembered and refuses the admission.
func TestRealCloseBeforeRegistrationIsRefused(t *testing.T) {
	streams.HandleFunc("whiptest", func(string) (core.Producer, error) { return nil, nil })
	stream := streams.NewStream("whiptest://a")
	prod, peer, pc := newWHIPPeer(t, stream, "early")

	require.NoError(t, pc.Close())
	require.Eventually(t, func() bool { return peerClosed(peer) }, 5*time.Second, time.Millisecond)

	err := admitSession(stream, prod, "early", peer)
	require.ErrorIs(t, err, errPeerClosed)
	nothingLeft(t, stream, "early")
}

// The close arrives while the admission is running, at every interleaving the
// scheduler produces: nothing is left once the closure was reported.
func TestRealCloseDuringAdmissionLeavesNothing(t *testing.T) {
	streams.HandleFunc("whiptest", func(string) (core.Producer, error) { return nil, nil })
	for i := 0; i < 60; i++ {
		stream := streams.NewStream("whiptest://a")
		id := "race"
		prod, peer, pc := newWHIPPeer(t, stream, id)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); _ = pc.Close() }()
		go func() { defer wg.Done(); _ = admitSession(stream, prod, id, peer) }()
		wg.Wait()

		require.Eventually(t, func() bool { return peerClosed(peer) }, 5*time.Second, time.Millisecond)
		nothingLeft(t, stream, id)
	}
}

// DELETE (takeSession + Close) racing the peer's own close: one owner, no leftovers.
func TestConcurrentDeleteAndCloseLeaveNothing(t *testing.T) {
	streams.HandleFunc("whiptest", func(string) (core.Producer, error) { return nil, nil })
	for i := 0; i < 30; i++ {
		stream := streams.NewStream("whiptest://a")
		id := "del"
		prod, peer, _ := newWHIPPeer(t, stream, id)
		require.NoError(t, admitSession(stream, prod, id, peer))
		require.True(t, sessionExists(id))
		require.Equal(t, 2, len(stream.Sources()), "the admitted publisher")

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if conn, ok := takeSession(id); ok {
				_ = conn.Close()
			}
		}()
		go func() { defer wg.Done(); _ = prod.Close() }()
		wg.Wait()

		require.Eventually(t, func() bool { return peerClosed(peer) }, 5*time.Second, time.Millisecond)
		nothingLeft(t, stream, id)
	}
}

// A normal admission keeps the session and the producer; a protected stream is
// refused without keeping an entry.
func TestAdmissionKeepsALivePeerAndRefusesProtectedStreams(t *testing.T) {
	streams.HandleFunc("whiptest", func(string) (core.Producer, error) { return nil, nil })
	stream := streams.NewStream("whiptest://a")
	prod, peer, _ := newWHIPPeer(t, stream, "live")
	require.NoError(t, admitSession(stream, prod, "live", peer))
	require.True(t, sessionExists("live"))
	require.Len(t, stream.Sources(), 2)
	takeSession("live")

	other, err := streams.New("whipprot2", "whiptest://b")
	require.NoError(t, err)
	t.Cleanup(func() { other.Unprotect(); _ = streams.Delete("whipprot2") })
	_, err = streams.Protect("whipprot2")
	require.NoError(t, err)
	prod2, peer2, _ := newWHIPPeer(t, other, "prot")
	require.ErrorIs(t, admitSession(other, prod2, "prot", peer2), streams.ErrProtected)
	require.False(t, sessionExists("prot"))
}
