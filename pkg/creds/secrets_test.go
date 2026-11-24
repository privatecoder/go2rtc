package creds

import (
	"bytes"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// isolate gives a test its own secret list and restores the global state.
func isolate(t *testing.T) {
	t.Helper()
	secretsMu.Lock()
	saved := secrets
	secrets, secretsReplacer = nil, nil
	secretsMu.Unlock()
	t.Cleanup(func() {
		secretsMu.Lock()
		secrets, secretsReplacer = saved, nil
		secretsMu.Unlock()
	})
}

func TestString(t *testing.T) {
	isolate(t)
	AddSecret("admin")
	AddSecret("pa$$word")

	// the whole userinfo becomes one marker, then registered secrets are replaced
	s := SecretString("rtsp://admin:pa$$word@192.168.1.123/stream1")
	require.Equal(t, "rtsp://***@192.168.1.123/stream1", s)

	// a secret outside a URL is replaced too
	require.Equal(t, "login *** with ***", SecretString("login admin with pa$$word"))
}

// The former pkg/core TestStripUserinfo: userinfo is redacted in configs and
// logs, an `@` outside the authority is not touched.
func TestSecretStringStripsUserinfo(t *testing.T) {
	isolate(t)
	s := `streams:
  test:
    - ffmpeg:rtsp://username:password@10.1.2.3:554/stream1
    - ffmpeg:rtsp://10.1.2.3:554/stream1@#video=copy
`
	require.Equal(t, `streams:
  test:
    - ffmpeg:rtsp://***@10.1.2.3:554/stream1
    - ffmpeg:rtsp://10.1.2.3:554/stream1@#video=copy
`, SecretString(s))
}

func TestSecretWriteAndWriter(t *testing.T) {
	isolate(t)
	AddSecret("token123")

	var buf bytes.Buffer
	n, err := SecretWrite(&buf, "http://user:pw@host/x?t=token123")
	require.NoError(t, err)
	require.Equal(t, buf.Len(), n)
	require.Equal(t, "http://***@host/x?t=***", buf.String())

	buf.Reset()
	_, err = SecretWriter(&buf).Write([]byte("rtsp://u:p@h/s token123"))
	require.NoError(t, err)
	require.Equal(t, "rtsp://***@h/s ***", buf.String())

	rec := httptest.NewRecorder()
	_, err = SecretResponse(rec).Write([]byte(`{"url":"rtsp://u:p@h/s","k":"token123"}`))
	require.NoError(t, err)
	require.Equal(t, `{"url":"rtsp://***@h/s","k":"***"}`, rec.Body.String())
}
