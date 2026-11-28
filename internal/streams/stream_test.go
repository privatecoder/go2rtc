package streams

import (
	"net/url"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// isolateRegistry gives a test an empty stream registry and its own producer
// handlers (a stub for the given schemes); the global state is restored after.
func isolateRegistry(t *testing.T, schemes ...string) {
	t.Helper()

	streamsMu.Lock()
	savedStreams := streams
	streams = map[string]*Stream{}
	streamsMu.Unlock()
	savedHandlers := handlers
	handlers = map[string]Handler{}
	for _, scheme := range schemes {
		handlers[scheme] = func(string) (core.Producer, error) { return nil, nil }
	}

	t.Cleanup(func() {
		streamsMu.Lock()
		streams = savedStreams
		streamsMu.Unlock()
		handlers = savedHandlers
	})
}

func TestRecursion(t *testing.T) {
	isolateRegistry(t, "test")

	// create stream with some source
	stream1, err := New("from_yaml", "test://does_not_matter")
	require.NoError(t, err)
	require.Len(t, streams, 1)

	// ask another unnamed stream that links go2rtc
	query, err := url.ParseQuery("src=rtsp://localhost:8554/from_yaml?video")
	require.NoError(t, err)
	stream2, err := GetOrPatch(query)
	require.NoError(t, err)

	// check stream is same
	require.Equal(t, stream1, stream2)
	// check stream urls is same
	require.Equal(t, stream1.producers[0].url, stream2.producers[0].url)
	require.Len(t, streams, 2)
}

func TestTempate(t *testing.T) {
	// stubs for the schemes of the template and of the substituted source
	isolateRegistry(t, "ffmpeg", "rtsp")

	// config from yaml
	stream1, err := New("camera.from_hass", "ffmpeg:{input}#video=copy")
	require.NoError(t, err)
	// request from hass
	stream2, err := Patch("camera.from_hass", "rtsp://example.com")
	require.NoError(t, err)

	require.Equal(t, stream1, stream2)
	require.Equal(t, "ffmpeg:rtsp://example.com#video=copy", stream1.producers[0].url)
}
