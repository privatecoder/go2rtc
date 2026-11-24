package streams

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// Fix 8 row 1: the hooks run after the configured streams exist and before the
// streams API can answer; until then it answers 503, afterwards a protected
// stream refuses the link request of the reviewer's boundary sequence.
func TestLoadProtectsBeforeTheAPIIsReachable(t *testing.T) {
	isolate(t)
	cam := &protCam{}
	HandleFunc(protScheme, cam.handler)

	hooksMu.Lock()
	savedHooks, savedLoaded := loadedHooks, loaded
	loadedHooks, loaded = nil, false
	hooksMu.Unlock()
	ready.Store(false)
	t.Cleanup(func() {
		hooksMu.Lock()
		loadedHooks, loaded = savedHooks, savedLoaded
		hooksMu.Unlock()
		ready.Store(true)
	})

	patch := func(q string) int {
		w := httptest.NewRecorder()
		apiStreams(w, httptest.NewRequest("PATCH", "/api/streams?"+q, nil))
		return w.Code
	}

	var inHook int
	OnLoaded(func() {
		// the streams exist, the API is still closed: the link request cannot dispatch
		require.NotNil(t, Get("door"))
		inHook = patch("name=door&src=garden")
		_, err := Protect("door")
		require.NoError(t, err)
	})
	require.Equal(t, http.StatusServiceUnavailable, patch("name=door&src=garden"), "before load")

	load(map[string]any{"door": protScheme + "://a", "garden": protScheme + "://b"})

	require.Equal(t, http.StatusServiceUnavailable, inHook)
	require.True(t, Get("door").Protected())
	require.False(t, Get("garden").Protected())
	require.Equal(t, http.StatusConflict, patch("name=door&src=garden"), "after load the protected stream refuses")
	require.Equal(t, []string{protScheme + "://a"}, Get("door").Sources())
	require.Zero(t, cam.dialCount())

	// a hook registered after the load runs at once
	ran := false
	OnLoaded(func() { ran = true })
	require.True(t, ran)
}
