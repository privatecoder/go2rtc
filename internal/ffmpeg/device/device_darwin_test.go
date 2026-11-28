//go:build darwin || ios

package device

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueryToInputAVFoundation(t *testing.T) {
	savedV, savedA := videos, audios
	t.Cleanup(func() { videos, audios = savedV, savedA })
	videos, audios = []string{"FaceTime HD Camera"}, []string{"Studio Microphone"}

	input := func(q string) string {
		query, err := url.ParseQuery(q)
		require.NoError(t, err)
		return queryToInput(query)
	}

	require.Equal(t, `-f avfoundation -video_size 1920x1080 -i "FaceTime HD Camera:"`, input("video=0&video_size=1920x1080"))
	require.Equal(t, `-f avfoundation -framerate 20 -i "FaceTime HD Camera:"`, input("video=0&framerate=20"))
	require.Equal(t, `-f avfoundation -i "FaceTime HD Camera:Studio Microphone"`, input("video=0&audio=0"))
	require.Equal(t, `-f avfoundation -i ":Studio Microphone"`, input("audio=0"))
	// a name that is not an index is used as it is
	require.Equal(t, `-f avfoundation -i "Other Camera:"`, input("video=Other Camera"))
	require.Equal(t, "", input("framerate=20"))
}
