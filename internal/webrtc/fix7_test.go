package webrtc

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	pkgwebrtc "github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/stretchr/testify/require"
)

// Fix 7 row 7: a WHIP upload to a protected stream is refused (409) without
// registering a session, so no map write can race the peer's close callback.
func TestWHIPToAProtectedStreamRegistersNoSession(t *testing.T) {
	streams.HandleFunc("whiptest", func(string) (core.Producer, error) { return nil, nil })
	stream, err := streams.New("whipprot", "whiptest://a")
	require.NoError(t, err)
	t.Cleanup(func() { stream.Unprotect(); _ = streams.Delete("whipprot") })
	_, err = streams.Protect("whipprot")
	require.NoError(t, err)

	w := httptest.NewRecorder()
	inputWebRTC(w, httptest.NewRequest("POST", "/api/webrtc?dst=whipprot", strings.NewReader("v=0")))
	require.Equal(t, http.StatusConflict, w.Code)
	sessionsMu.Lock()
	n := len(sessions)
	sessionsMu.Unlock()
	require.Zero(t, n)
}

// The session map has one synchronized cleanup owner: DELETE and the peer's
// close callback may run at once, only one of them gets the connection.
func TestSessionCleanupHasOneSynchronizedOwner(t *testing.T) {
	for i := 0; i < 100; i++ {
		conn := &pkgwebrtc.Conn{}
		sessionsMu.Lock()
		sessions["s"] = conn
		sessionsMu.Unlock()

		var wg sync.WaitGroup
		var owners sync.Map
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func(j int) {
				defer wg.Done()
				if _, ok := takeSession("s"); ok {
					owners.Store(j, true)
				}
			}(j)
		}
		wg.Wait()
		count := 0
		owners.Range(func(any, any) bool { count++; return true })
		require.Equal(t, 1, count)
	}
}

// Fix 8: a peer that closes between the session registration and the end of
// the stream's admission leaves neither a session entry nor a producer.
func TestPeerClosedDuringAdmissionLeavesNothing(t *testing.T) {
	streams.HandleFunc("whiptest", func(string) (core.Producer, error) { return nil, nil })
	for i := 0; i < 200; i++ {
		stream := streams.NewStream("whiptest://a")
		prod := &pkgwebrtc.Conn{}
		id := "race"

		// the close callback of the handler, run concurrently with the admission
		closed := func() {
			takeSession(id)
			stream.RemoveProducer(prod)
		}
		var wg sync.WaitGroup
		var err error
		// the close runs concurrently, but only after the registration (as in the handler)
		started := make(chan struct{})
		wg.Add(2)
		go func() { defer wg.Done(); <-started; closed() }()
		go func() { defer wg.Done(); err = admitSession(stream, prod, id, func() { close(started) }) }()
		wg.Wait()

		sessionsMu.Lock()
		_, left := sessions[id]
		sessionsMu.Unlock()
		require.False(t, left, "no dead session entry")
		_ = err // admitted-then-removed or reported closed: both are clean
		require.Equal(t, []string{"whiptest://a"}, stream.Sources(), "no dead producer")
	}

	// deterministic: closed right after the registration
	stream := streams.NewStream("whiptest://a")
	prod := &pkgwebrtc.Conn{}
	err := admitSession(stream, prod, "det", func() { takeSession("det"); stream.RemoveProducer(prod) })
	require.ErrorIs(t, err, errPeerClosed)
	sessionsMu.Lock()
	_, left := sessions["det"]
	sessionsMu.Unlock()
	require.False(t, left)
}
