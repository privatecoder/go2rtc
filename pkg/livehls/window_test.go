package livehls

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var t0 = time.Unix(10_000, 0)

// mustWindow builds a Window for fixed, valid test configurations.
func mustWindow(cfg WindowConfig) *Window {
	w, err := NewWindow(cfg)
	if err != nil {
		panic(err)
	}
	return w
}

func newTestWindow(entries, maxBytes int) *Window {
	return mustWindow(WindowConfig{Alias: "frontdoor", Token: "tok", Target: 1, Entries: entries, MaxBytes: maxBytes})
}

func wseg(gen uint64, ticks uint64, size int) Segment {
	return Segment{Gen: gen, Data: make([]byte, size), DurationTicks: ticks, Duration: time.Duration(ticks) * time.Second / 90000, Samples: 1}
}

func wgen(gen uint64, size int) NewGeneration {
	b := make([]byte, size)
	b[0] = byte(gen)
	return NewGeneration{Gen: gen, Init: b, Width: 322, Height: 242}
}

func mustPlaylist(t *testing.T, w *Window, now time.Time) string {
	t.Helper()
	pl, ok := w.Playlist(now)
	if !ok {
		t.Fatal("no playlist")
	}
	return string(pl)
}

func TestWindowConstructorValidation(t *testing.T) {
	for name, cfg := range map[string]WindowConfig{
		"timescale":        {Target: 1, Timescale: 1000},
		"negative target":  {Target: -1},
		"huge target":      {Target: 100000},
		"negative entries": {Target: 1, Entries: -1},
		"negative budget":  {Target: 1, MaxBytes: -1},
	} {
		if _, err := NewWindow(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	w, err := NewWindow(WindowConfig{Alias: "a", Token: "t"})
	require.NoError(t, err)
	require.Equal(t, 1, w.cfg.Target)
	require.Equal(t, 5, w.cfg.Entries)
	require.Equal(t, uint32(90000), w.cfg.Timescale)
}

func TestWindowPlaylistFormat(t *testing.T) {
	w := newTestWindow(5, 0)
	if _, ok := w.Playlist(t0); ok {
		t.Fatal("playlist before first segment")
	}
	require.True(t, w.Apply(wgen(1, 10), t0))
	if _, ok := w.Playlist(t0); ok {
		t.Fatal("playlist with init only")
	}
	require.True(t, w.Apply(wseg(1, 90000, 100), t0))
	require.True(t, w.Apply(wseg(1, 90450, 100), t0.Add(time.Second)))
	want := "#EXTM3U\n" +
		"#EXT-X-VERSION:7\n" +
		"#EXT-X-TARGETDURATION:1\n" +
		"#EXT-X-MEDIA-SEQUENCE:0\n" +
		"#EXT-X-DISCONTINUITY-SEQUENCE:0\n" +
		"#EXT-X-INDEPENDENT-SEGMENTS\n" +
		"#EXT-X-MAP:URI=\"frontdoor/tok-1/init.mp4\"\n" +
		"#EXTINF:1.000000,\n" +
		"frontdoor/tok-1/0.m4s\n" +
		"#EXTINF:1.005000,\n" +
		"frontdoor/tok-1/1.m4s\n"
	if got := mustPlaylist(t, w, t0); got != want {
		t.Errorf("playlist:\n%s\nwant:\n%s", got, want)
	}
	if !w.LastPublish().Equal(t0.Add(time.Second)) {
		t.Errorf("last publish %v", w.LastPublish())
	}
	for _, p := range []string{"tok-1/init.mp4", "tok-1/0.m4s", "tok-1/1.m4s"} {
		if _, ok := w.Object(p, t0); !ok {
			t.Errorf("object %s missing", p)
		}
	}
	for _, p := range []string{"tok-1/2.m4s", "tok-2/init.mp4", "other-1/0.m4s", "", "../tok-1/0.m4s", "0.m4s"} {
		if _, ok := w.Object(p, t0); ok {
			t.Errorf("object %q should not exist", p)
		}
	}
	require.True(t, w.Apply(Dropped{Reason: "x"}, t0), "Dropped is a no-op that is accepted")
	require.False(t, w.Apply(wseg(7, 90000, 1), t0), "unknown generation is declined")
}

func TestWindowSlidesAndMediaSequence(t *testing.T) {
	w := newTestWindow(5, 0)
	w.Apply(wgen(1, 10), t0)
	for i := 0; i < 8; i++ {
		w.Apply(wseg(1, 90000, 100), t0.Add(time.Duration(i)*time.Second))
	}
	pl := mustPlaylist(t, w, t0.Add(7*time.Second))
	if !strings.Contains(pl, "#EXT-X-MEDIA-SEQUENCE:3\n") || strings.Count(pl, "#EXTINF") != 5 {
		t.Errorf("playlist:\n%s", pl)
	}
	if strings.Contains(pl, "tok-1/2.m4s") || !strings.Contains(pl, "tok-1/3.m4s") || !strings.Contains(pl, "tok-1/7.m4s") {
		t.Errorf("playlist:\n%s", pl)
	}
}

// RFC 8216 6.2.2: removing a segment must not leave less than three target durations.
func TestWindowKeepsThreeTargetDurationsOnFirstEviction(t *testing.T) {
	w := newTestWindow(5, 0)
	w.Apply(wgen(1, 10), t0)
	half := uint64(45000) // 0.5 s
	for i := 0; i < 6; i++ {
		w.Apply(wseg(1, half, 10), t0.Add(time.Duration(i)*500*time.Millisecond))
	}
	// six entries: removing the first would leave 2.5 s
	require.Len(t, w.listed, 6)
	require.Empty(t, w.evicted)
	pl := mustPlaylist(t, w, t0)
	require.Contains(t, pl, "#EXT-X-MEDIA-SEQUENCE:0\n")

	w.Apply(wseg(1, half, 10), t0.Add(3*time.Second)) // seventh: removal now leaves exactly 3 s
	require.Len(t, w.listed, 6)
	require.Len(t, w.evicted, 1)
	require.Contains(t, mustPlaylist(t, w, t0), "#EXT-X-MEDIA-SEQUENCE:1\n")
	require.GreaterOrEqual(t, w.listedTicks(), uint64(3*90000))

	// the invariant holds for every later publication
	for i := 0; i < 20; i++ {
		w.Apply(wseg(1, half, 10), t0.Add(4*time.Second+time.Duration(i)*500*time.Millisecond))
		require.GreaterOrEqual(t, w.listedTicks(), uint64(3*90000))
	}
}

func TestWindowGenerationChangeAndDiscontinuitySequence(t *testing.T) {
	w := newTestWindow(3, 0)
	now := t0
	tick := func() time.Time { now = now.Add(time.Second); return now }
	w.Apply(wgen(1, 10), now)
	w.Apply(wseg(1, 90000, 10), tick()) // msn 0
	w.Apply(wseg(1, 90000, 10), tick()) // msn 1
	w.Apply(wgen(2, 10), now)
	w.Apply(wseg(2, 90000, 10), tick()) // msn 2, DISCONTINUITY
	w.Apply(wseg(2, 90000, 10), tick()) // msn 3 (evicts msn 0)

	pl := mustPlaylist(t, w, now)
	want := "#EXT-X-MEDIA-SEQUENCE:1\n#EXT-X-DISCONTINUITY-SEQUENCE:0\n#EXT-X-INDEPENDENT-SEGMENTS\n" +
		"#EXT-X-MAP:URI=\"frontdoor/tok-1/init.mp4\"\n#EXTINF:1.000000,\nfrontdoor/tok-1/1.m4s\n" +
		"#EXT-X-DISCONTINUITY\n#EXT-X-MAP:URI=\"frontdoor/tok-2/init.mp4\"\n#EXTINF:1.000000,\nfrontdoor/tok-2/2.m4s\n" +
		"#EXTINF:1.000000,\nfrontdoor/tok-2/3.m4s\n"
	if !strings.Contains(pl, want) {
		t.Errorf("playlist:\n%s", pl)
	}
	if strings.Count(pl, "#EXT-X-MAP") != 2 || strings.Count(pl, "#EXT-X-DISCONTINUITY\n") != 1 {
		t.Errorf("playlist:\n%s", pl)
	}

	w.Apply(wseg(2, 90000, 10), tick()) // msn 4: evicts msn 1 (gen 1)
	pl = mustPlaylist(t, w, now)
	// first listed is the discontinuity segment itself; the tag has not slid out yet
	if !strings.Contains(pl, "#EXT-X-MEDIA-SEQUENCE:2\n#EXT-X-DISCONTINUITY-SEQUENCE:0\n") || !strings.Contains(pl, "#EXT-X-DISCONTINUITY\n#EXT-X-MAP") {
		t.Errorf("playlist:\n%s", pl)
	}
	w.Apply(wseg(2, 90000, 10), tick()) // msn 5: msn 2 (with the tag) slides out
	pl = mustPlaylist(t, w, now)
	if !strings.Contains(pl, "#EXT-X-MEDIA-SEQUENCE:3\n#EXT-X-DISCONTINUITY-SEQUENCE:1\n") || strings.Contains(pl, "#EXT-X-DISCONTINUITY\n") {
		t.Errorf("playlist:\n%s", pl)
	}
	if !strings.Contains(pl, "#EXT-X-MAP:URI=\"frontdoor/tok-2/init.mp4\"\n#EXTINF") {
		t.Errorf("first listed segment needs a MAP:\n%s", pl)
	}
}

func TestWindowExplicitDiscontinuity(t *testing.T) {
	w := newTestWindow(5, 0)
	w.Discontinuity() // nothing published yet: no tag
	w.Apply(wgen(1, 10), t0)
	w.Apply(wseg(1, 90000, 10), t0)
	w.Discontinuity()
	w.Apply(wseg(1, 90000, 10), t0)
	pl := mustPlaylist(t, w, t0)
	if strings.Count(pl, "#EXT-X-DISCONTINUITY\n") != 1 || strings.Count(pl, "#EXT-X-MAP") != 2 {
		t.Errorf("playlist:\n%s", pl)
	}
	if strings.Index(pl, "#EXT-X-DISCONTINUITY\n") < strings.Index(pl, "tok-1/0.m4s") {
		t.Errorf("tag before first segment:\n%s", pl)
	}
}

func TestWindowRetentionTiming(t *testing.T) {
	w := newTestWindow(3, 0)
	w.Apply(wgen(1, 10), t0)
	for i := 0; i < 3; i++ {
		w.Apply(wseg(1, 90000, 10), t0.Add(time.Duration(i)*time.Second)) // msn 0..2
	}
	evictAt := t0.Add(3 * time.Second)
	w.Apply(wseg(1, 90000, 10), evictAt) // msn 3 evicts msn 0
	// msn 0 was listed in a 3 s playlist: expiry = evictedAt + 1 s + 3 s
	expiry := evictAt.Add(4 * time.Second)
	if _, ok := w.Object("tok-1/0.m4s", expiry.Add(-time.Millisecond)); !ok {
		t.Error("evicted object expired too early")
	}
	if strings.Contains(mustPlaylist(t, w, evictAt), "tok-1/0.m4s") {
		t.Error("evicted segment still listed")
	}
	if _, ok := w.Object("tok-1/0.m4s", expiry); ok {
		t.Error("evicted object did not expire")
	}
	if _, ok := w.Object("tok-1/1.m4s", expiry); !ok {
		t.Error("listed object lost")
	}
	// listed objects never expire by time
	if _, ok := w.Object("tok-1/3.m4s", expiry.Add(time.Hour)); !ok {
		t.Error("listed object expired")
	}
}

// The expiry uses the longest playlist that contained the segment, not the current one.
func TestWindowRetentionUsesLongestContainingPlaylist(t *testing.T) {
	w := newTestWindow(5, 0)
	w.Apply(wgen(1, 10), t0)
	long := uint64(126000) // 1.4 s
	for i := 0; i < 5; i++ {
		w.Apply(wseg(1, long, 10), t0.Add(time.Duration(i)*time.Second))
	}
	// the five-entry playlist lasted 7.0 s
	evictAt := t0.Add(5 * time.Second)
	w.Apply(wseg(1, 54000, 10), evictAt) // a 0.6 s segment: playlist is now 6.2 s, msn 0 is evicted
	require.Len(t, w.evicted, 1)

	expiry := evictAt.Add(8400 * time.Millisecond) // 1.4 s + 7.0 s, not 1.4 s + 6.2 s
	_, ok := w.Object("tok-1/0.m4s", evictAt.Add(8*time.Second))
	require.True(t, ok, "must still be fetchable 8 s after eviction")
	_, ok = w.Object("tok-1/0.m4s", expiry.Add(-time.Millisecond))
	require.True(t, ok)
	_, ok = w.Object("tok-1/0.m4s", expiry)
	require.False(t, ok)
}

func TestWindowOldInitRetainedThroughSameDeadline(t *testing.T) {
	w := newTestWindow(3, 0)
	w.Apply(wgen(1, 10), t0)
	w.Apply(wseg(1, 90000, 10), t0)
	w.Apply(wgen(2, 10), t0)
	for i := 1; i <= 3; i++ {
		w.Apply(wseg(2, 90000, 10), t0.Add(time.Duration(i)*time.Second)) // msn 1..3; msn 0 evicted at +3 s
	}
	// msn 0 (gen 1) listed in playlists of up to 3 s: expiry = +3 s + 1 s + 3 s
	if _, ok := w.Object("tok-1/init.mp4", t0.Add(6900*time.Millisecond)); !ok {
		t.Error("old init lost while the old segment is retained")
	}
	if _, ok := w.Object("tok-1/0.m4s", t0.Add(6900*time.Millisecond)); !ok {
		t.Error("old segment lost")
	}
	if _, ok := w.Object("tok-1/init.mp4", t0.Add(7*time.Second)); ok {
		t.Error("old init kept after its last segment expired")
	}
	if _, ok := w.Object("tok-2/init.mp4", t0.Add(time.Hour)); !ok {
		t.Error("current init lost")
	}
}

// Admission control: a candidate that does not fit is declined and nothing that is
// still promised is deleted.
func TestWindowAdmissionControl(t *testing.T) {
	// init 10 B, segments 1000 B, 1 s each; budget fits 4 segments + init
	w := newTestWindow(3, 4100)
	require.True(t, w.Apply(wgen(1, 10), t0))
	for i := 0; i < 4; i++ {
		require.True(t, w.Apply(wseg(1, 90000, 1000), t0.Add(time.Duration(i)*time.Second)), "segment %d", i)
	}
	// msn 0 is evicted but still promised; a fifth segment would need 5010 B
	playlistBefore := mustPlaylist(t, w, t0.Add(3*time.Second))
	publishBefore := w.LastPublish()
	require.Contains(t, playlistBefore, "#EXT-X-MAP:URI=\"frontdoor/tok-1/init.mp4\"")

	declineAt := t0.Add(4 * time.Second)
	require.False(t, w.Apply(wseg(1, 90000, 1000), declineAt), "candidate must be declined")
	require.Equal(t, playlistBefore, mustPlaylist(t, w, declineAt), "previous snapshot stays")
	require.True(t, w.LastPublish().Equal(publishBefore), "publication time stays")

	// everything promised by the fetched playlist (and the evicted object) is still servable
	for _, l := range strings.Split(playlistBefore, "\n") {
		path := ""
		switch {
		case strings.HasPrefix(l, "#EXT-X-MAP:URI=\""):
			path = strings.TrimSuffix(strings.TrimPrefix(l, "#EXT-X-MAP:URI=\"frontdoor/"), "\"")
		case l != "" && !strings.HasPrefix(l, "#"):
			path = strings.TrimPrefix(l, "frontdoor/")
		}
		if path == "" {
			continue
		}
		if _, ok := w.Object(path, declineAt); !ok {
			t.Errorf("promised object %s was deleted under pressure", path)
		}
	}
	if _, ok := w.Object("tok-1/0.m4s", declineAt); !ok {
		t.Error("still-required evicted object deleted")
	}

	// the declined candidate did not consume a media sequence number
	// msn 0 was evicted at +3 s, expiry = +3 s + 1 s + 3 s = +7 s
	require.False(t, w.Apply(wseg(1, 90000, 1000), t0.Add(6900*time.Millisecond)))
	require.True(t, w.Apply(wseg(1, 90000, 1000), t0.Add(7*time.Second)), "fits again after expiry")
	pl := mustPlaylist(t, w, t0.Add(7*time.Second))
	require.Contains(t, pl, "frontdoor/tok-1/4.m4s", "msn 4: the declined attempts consumed no sequence numbers")
	require.Contains(t, pl, "#EXT-X-MEDIA-SEQUENCE:2\n")

	// a budget smaller than the unavoidable window declines everything beyond it
	tiny := newTestWindow(3, 100)
	tiny.Apply(wgen(1, 10), t0)
	require.False(t, tiny.Apply(wseg(1, 90000, 1000), t0))
	_, ok := tiny.Playlist(t0)
	require.False(t, ok)
}

func TestWindowReleasesRemovedObjects(t *testing.T) {
	w := newTestWindow(3, 0)
	w.Apply(wgen(1, 10), t0)
	for i := 0; i < 3; i++ {
		w.Apply(wseg(1, 90000, 100), t0.Add(time.Duration(i)*time.Second))
	}
	listedBefore := w.listed // shares the backing array
	first := w.listed[0]
	w.Apply(wseg(1, 90000, 100), t0.Add(3*time.Second)) // evicts msn 0
	require.Nil(t, listedBefore[0], "vacated listed slot must be cleared")

	evictedBefore := w.evicted
	require.Same(t, first, evictedBefore[0])
	_, ok := w.Object("tok-1/0.m4s", t0.Add(time.Hour)) // expires and purges
	require.False(t, ok)
	require.Nil(t, evictedBefore[0], "vacated evicted slot must be cleared")
	require.Nil(t, first.data, "removed object must drop its bytes")
}

func TestWindowReset(t *testing.T) {
	w := newTestWindow(3, 0)
	w.Apply(wgen(1, 10), t0)
	w.Apply(wseg(1, 90000, 10), t0)
	w.Apply(wseg(1, 90000, 10), t0)
	w.Reset()
	if _, ok := w.Playlist(t0); ok {
		t.Error("playlist after reset")
	}
	if len(w.ObjectPaths()) != 0 {
		t.Errorf("objects after reset: %v", w.ObjectPaths())
	}
	// restart: media sequence keeps increasing, the first new segment is a discontinuity
	w.Apply(wgen(2, 10), t0)
	w.Apply(wseg(2, 90000, 10), t0)
	pl := mustPlaylist(t, w, t0)
	if !strings.Contains(pl, "#EXT-X-MEDIA-SEQUENCE:2\n") || !strings.Contains(pl, "#EXT-X-DISCONTINUITY\n") {
		t.Errorf("playlist:\n%s", pl)
	}
	// a segment of an unannounced generation is ignored
	require.False(t, w.Apply(wseg(9, 90000, 10), t0))
	if strings.Count(mustPlaylist(t, w, t0), "#EXTINF") != 1 {
		t.Error("segment of unknown generation listed")
	}
}
