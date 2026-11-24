//go:build windows

package device

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueryToInputDShow(t *testing.T) {
	savedV, savedA := videos, audios
	t.Cleanup(func() { videos, audios = savedV, savedA })
	videos, audios = []string{"FaceTime HD Camera"}, []string{"Studio Microphone"}

	input := func(q string) string {
		query, err := url.ParseQuery(q)
		require.NoError(t, err)
		return queryToInput(query)
	}

	require.Equal(t, `-f dshow -video_size 1920x1080 -i "video=FaceTime HD Camera"`, input("video=0&video_size=1920x1080"))
	require.Equal(t, `-f dshow -framerate 20 -i "video=FaceTime HD Camera"`, input("video=0&framerate=20"))
	require.Equal(t, `-f dshow -i "video=FaceTime HD Camera:audio=Studio Microphone"`, input("video=0&audio=0"))
	require.Equal(t, `-f dshow -i "audio=Studio Microphone"`, input("audio=0"))
	require.Equal(t, `-f dshow -i "video=Other Camera"`, input("video=Other Camera"))
	require.Equal(t, "", input("framerate=20"))
}
