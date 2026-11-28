//go:build (unix && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly) || freebsd || netbsd || openbsd || dragonfly

package device

import (
	"net/url"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// v4l2 on Linux and the BSDs, alsa (Linux) or oss (BSD) for audio only.
func TestQueryToInputV4L2(t *testing.T) {
	savedV, savedA := videos, audios
	t.Cleanup(func() { videos, audios = savedV, savedA })
	videos, audios = []string{"/dev/video0"}, []string{"hw:0"}

	input := func(q string) string {
		query, err := url.ParseQuery(q)
		require.NoError(t, err)
		return queryToInput(query)
	}

	require.Equal(t, `-f v4l2 -video_size 1920x1080 -i /dev/video0`, input("video=0&video_size=1920x1080"))
	require.Equal(t, `-f v4l2 -framerate 20 -i /dev/video0`, input("video=0&framerate=20"))
	require.Equal(t, `-f v4l2 -i /dev/video9`, input("video=/dev/video9"))
	// video wins, audio is only used without video
	require.Equal(t, `-f v4l2 -i /dev/video0`, input("video=0&audio=0"))

	audio := `-f alsa -channels 2 -i hw:0`
	switch runtime.GOOS {
	case "freebsd", "netbsd", "openbsd", "dragonfly":
		audio = `-f oss -channels 2 -i hw:0`
	}
	require.Equal(t, audio, input("audio=0&channels=2"))
	require.Equal(t, "", input("framerate=20"))
}
