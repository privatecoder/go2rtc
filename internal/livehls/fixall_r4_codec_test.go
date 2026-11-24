package livehls

import (
	"bytes"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Fix-all round 4, item 1: the camera's redial offers AVC where the attached
// alias had HEVC. The old HEVC binding cannot continue on the replacement, so it
// ends for good, the attached alias is told, renegotiates on the ONE replacement
// session (no second dial) and publishes decodable AVC in a new generation.
// (The fixture's stop closes the receiver, like the BC, RTSP and DVRIP clients.)
//
// Round 5: the same must hold when the old connection's Stop leaves its receiver
// open (a source whose receivers are owned elsewhere): the binding ends because the
// control's codec changed, not because the receiver was closed.
func TestCodecChangeOnRedialRenegotiatesTheAttachedAlias(t *testing.T) {
	for _, closing := range []bool{true, false} {
		name := "stop closes the receiver"
		if !closing {
			name = "stop leaves the receiver open"
		}
		t.Run(name, func(t *testing.T) { codecChangeRenegotiates(t, closing) })
	}
	t.Run("non-closing producer changes control and codec", func(t *testing.T) {
		codecChangeRenegotiates(t, false, "old-video", "new-video")
	})
}

func codecChangeRenegotiates(t *testing.T, closing bool, controls ...string) {
	fx265 := loadFixture(t, "hevc_main.h265", true)
	fx264 := loadFixture(t, "h264_high.h264", false)
	cam := &sharedCamera{codecs: []string{core.CodecH265, core.CodecH264}, controls: controls, closing: closing}
	url := sharedScheme + "://codecchange"
	sharedCams.Store(url, cam)
	t.Cleanup(func() { sharedCams.Delete(url) })

	stream, err := streams.New("codecchange/main", url)
	require.NoError(t, err)
	t.Cleanup(func() { streams.Delete("codecchange/main") })

	cfg := defaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Streams = map[string]AliasConfig{"codecchange": {Stream: "codecchange/main", Warm: true}}
	svc, err := New(cfg, Deps{Logger: zerolog.Nop(), Scheme: sharedScheme})
	require.NoError(t, err)
	require.NoError(t, svc.Start())
	t.Cleanup(svc.Close)
	warm := svc.aliases["codecchange"]

	waitUntil := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				d, a, p := cam.stats()
				t.Fatalf("timeout: %s (dials/active/peak %d/%d/%d) warm=%+v", what, d, a, p, warm.snapshot())
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitUntil("warm attach", func() bool { return warm.snapshot().Attached })

	// an ordinary reader on the same stream (it must see the same single connection)
	rd := &legacyReader{}
	require.NoError(t, stream.AddConsumer(rd))

	var ts uint32 = 90000
	i := 0
	push := func(fx *fixtureAUs, n int) {
		conn := cam.last()
		for k := 0; k < n; k++ {
			pushRaw(conn, fx.aus[i%20], ts)
			ts += 4500
			i++
		}
	}
	push(fx265, 41)
	waitUntil("hevc live", func() bool { return warm.snapshot().State == stateLive })
	gen := warm.snapshot().Generation
	require.Contains(t, string(fetchBody(t, svc, firstInit(t, svc, "/codecchange.m3u8"))), "hvcC")

	// the redial: the physical stop closes the receiver of the HEVC connection
	old := cam.last()
	old.end()
	waitUntil("redial", func() bool { d, _, _ := cam.stats(); return d == 2 })
	waitUntil("replacement", func() bool { return cam.last() != old && cam.last().receiver() != nil })

	// the replacement offers AVC only; the alias renegotiates and publishes it
	i = 0
	waitUntil("new generation with AVC", func() bool {
		push(fx264, 21)
		s := warm.snapshot()
		return s.Generation > gen && s.State == stateLive
	})
	initSeg := fetchBody(t, svc, firstInit(t, svc, "/codecchange.m3u8"))
	require.Contains(t, string(initSeg), "avcC")
	require.NotContains(t, string(initSeg), "hvcC")

	dials, _, peak := cam.stats()
	require.Equal(t, 2, dials, "the alias renegotiated on the one replacement session")
	require.Equal(t, 1, peak, "never two camera sessions")

	// the published AVC decodes against the advertised initialization segment
	decodeFrames(t, svc, "/codecchange.m3u8", initSeg, 1)

	stream.RemoveConsumer(rd)
}

// Round 6: a camera that allocates a receiver on every GetTrack redials with the
// SAME codec; an ordinary reader is added after the commit. The reader is served
// from the producer's cache (one physical track for the successor), so the warm
// alias keeps publishing decodable segments from the replacement.
func TestWarmAliasKeepsPublishingWhenAnOrdinaryReaderJoinsAfterASameCodecRedial(t *testing.T) {
	for _, closing := range []bool{true, false} {
		name := "stop closes the receiver"
		if !closing {
			name = "stop leaves the receiver open"
		}
		t.Run(name, func(t *testing.T) {
			fx := loadFixture(t, "hevc_main.h265", true)
			cam := &sharedCamera{closing: closing}
			url := sharedScheme + "://samecodec"
			sharedCams.Store(url, cam)
			t.Cleanup(func() { sharedCams.Delete(url) })
			stream, err := streams.New("samecodec/main", url)
			require.NoError(t, err)
			t.Cleanup(func() { streams.Delete("samecodec/main") })

			cfg := defaultConfig()
			cfg.Listen = "127.0.0.1:0"
			cfg.Streams = map[string]AliasConfig{"samecodec": {Stream: "samecodec/main", Warm: true}}
			svc, err := New(cfg, Deps{Logger: zerolog.Nop(), Scheme: sharedScheme})
			require.NoError(t, err)
			require.NoError(t, svc.Start())
			t.Cleanup(svc.Close)
			warm := svc.aliases["samecodec"]
			waitUntil := func(what string, cond func() bool) {
				t.Helper()
				deadline := time.Now().Add(10 * time.Second)
				for !cond() {
					if time.Now().After(deadline) {
						t.Fatalf("timeout: %s warm=%+v", what, warm.snapshot())
					}
					time.Sleep(time.Millisecond)
				}
			}
			waitUntil("warm attach", func() bool { return warm.snapshot().Attached })

			var ts uint32 = 90000
			i := 0
			push := func(n int) {
				conn := cam.last()
				for k := 0; k < n; k++ {
					pushRaw(conn, fx.aus[i%20], ts)
					ts += 4500
					i++
				}
			}
			push(41)
			waitUntil("live", func() bool { return warm.snapshot().State == stateLive })
			gen := warm.snapshot().Generation

			old := cam.last()
			old.end()
			waitUntil("redial", func() bool { d, _, _ := cam.stats(); return d == 2 })
			waitUntil("replacement", func() bool { return cam.last() != old && cam.last().receiver() != nil })
			rd := &legacyReader{}
			require.NoError(t, stream.AddConsumer(rd)) // joins after the commit
			before := map[string]bool{}
			for _, u := range playlistURIs(string(fetchBody(t, svc, "/samecodec.m3u8"))) {
				before[u] = true
			}
			waitUntil("new segments from the successor", func() bool {
				push(21)
				for _, u := range playlistURIs(string(fetchBody(t, svc, "/samecodec.m3u8"))) {
					if !before[u] && strings.HasSuffix(u, ".m4s") {
						return true
					}
				}
				return false
			})
			require.Greater(t, warm.snapshot().Generation, gen)
			decodeFrames(t, svc, "/samecodec.m3u8", fetchBody(t, svc, firstInit(t, svc, "/samecodec.m3u8")), 1)
			require.Eventually(t, func() bool { rd.mu.Lock(); defer rd.mu.Unlock(); return rd.got > 0 }, 5*time.Second, time.Millisecond,
				"the ordinary reader receives the successor's frames too")
			stream.RemoveConsumer(rd)
		})
	}
}

// ---- helpers ----

func fetchBody(t *testing.T, svc *Service, path string) []byte {
	t.Helper()
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, mkReq("GET", path, "192.0.2.1:5000"))
	require.Equal(t, 200, rec.Result().StatusCode, path)
	return rec.Body.Bytes()
}

// firstInit returns the host-relative path of the playlist's CURRENT (last)
// initialization segment: a window that spans a generation change lists both.
func firstInit(t *testing.T, svc *Service, playlist string) string {
	t.Helper()
	pl := string(fetchBody(t, svc, playlist))
	last := ""
	for _, u := range playlistURIs(pl) { // sorted: the newest generation is last
		if strings.HasSuffix(u, "init.mp4") {
			last = absPath(u)
		}
	}
	if last == "" {
		t.Fatalf("no init segment in %q", pl)
	}
	return last
}

func absPath(u string) string {
	if strings.HasPrefix(u, "/") {
		return u
	}
	return "/" + u
}

// decodeFrames concatenates the init and the playlist's segments, decodes them
// with ffmpeg and requires at least min decoded frames.
func decodeFrames(t *testing.T, svc *Service, playlist string, init []byte, min int) {
	t.Helper()
	ff, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is not installed")
	}
	pl := string(fetchBody(t, svc, playlist))
	data := bytes.Clone(init)
	dir := firstInit(t, svc, playlist)
	dir = dir[:strings.LastIndex(dir, "/")+1] // only the segments of the init's generation
	for _, u := range strings.Fields(pl) {
		if strings.HasSuffix(u, ".m4s") && strings.HasPrefix(absPath(u), dir) {
			data = append(data, fetchBody(t, svc, absPath(u))...)
		}
	}
	cmd := exec.Command(ff, "-v", "error", "-xerror", "-i", "pipe:0", "-map", "0:v:0", "-f", "framecrc", "pipe:1")
	cmd.Stdin = bytes.NewReader(data)
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	out, err := cmd.Output()
	require.NoError(t, err, diagnostics.String())
	require.Empty(t, diagnostics.String())
	frames := 0
	for _, line := range bytes.Split(out, []byte("\n")) {
		if bytes.HasPrefix(line, []byte("0,")) {
			frames++
		}
	}
	require.GreaterOrEqual(t, frames, min)
}
