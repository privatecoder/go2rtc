package streams

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// Fix-all item 4: the registry routes are registered once (by the API before it
// listens, or by Init), they exist on the real mux before the streams are
// loaded and answer 503, then the protected stream answers 409.
func TestRegistryRoutesAnswer503WhileLoadingThen409(t *testing.T) {
	isolate(t)
	cam := &protCam{}
	HandleFunc(protScheme, cam.handler)

	registerAPI()
	registerAPI() // the API hook and Init both call it: no duplicate registration

	serve := func(method, target string) int {
		req := httptest.NewRequest(method, target, nil)
		h, pattern := http.DefaultServeMux.Handler(req)
		require.NotEmpty(t, pattern, target)
		require.NotEqual(t, "/", pattern, "the static fallback must not answer %s", target)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}

	ready.Store(false)
	t.Cleanup(func() { ready.Store(true) })
	for _, target := range []string{"/api/streams", "/api/streams.dot", "/api/preload"} {
		require.Equal(t, http.StatusServiceUnavailable, serve("GET", target), target)
	}
	require.Equal(t, http.StatusServiceUnavailable, serve("PATCH", "/api/streams?name=door&src=garden"))
	require.Equal(t, http.StatusOK, serve("GET", "/api/schemes"), "the read-only schemes list is always served")

	streamsMu.Lock()
	streams["door"] = NewStream(protScheme + "://a")
	streams["garden"] = NewStream(protScheme + "://b")
	streamsMu.Unlock()
	_, err := Protect("door")
	require.NoError(t, err)

	ready.Store(true)
	require.Equal(t, http.StatusConflict, serve("PATCH", "/api/streams?name=door&src=garden"))
	require.Equal(t, []string{protScheme + "://a"}, Get("door").Sources())
	require.Zero(t, cam.dialCount())
}
