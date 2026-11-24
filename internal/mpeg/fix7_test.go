package mpeg

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix 7: the protected destination is refused before the body is probed, so an
// empty upload gets the same 409 as a valid one.
func TestUploadToAProtectedStreamIs409EvenWhenEmpty(t *testing.T) {
	streams.HandleFunc("mpegtest", func(string) (core.Producer, error) { return nil, nil })
	stream, err := streams.New("mpegprot", "mpegtest://a")
	require.NoError(t, err)
	t.Cleanup(func() { stream.Unprotect(); _ = streams.Delete("mpegprot") })

	// unprotected: an empty body is the probe error as before
	w := httptest.NewRecorder()
	inputMpegTS(w, httptest.NewRequest("POST", "/api/stream.ts?dst=mpegprot", strings.NewReader("")))
	require.Equal(t, http.StatusInternalServerError, w.Code)

	_, err = streams.Protect("mpegprot")
	require.NoError(t, err)
	w = httptest.NewRecorder()
	inputMpegTS(w, httptest.NewRequest("POST", "/api/stream.ts?dst=mpegprot", strings.NewReader("")))
	require.Equal(t, http.StatusConflict, w.Code)
	require.Len(t, stream.Sources(), 1)
}
