package livehls

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// ---- feeding helpers ----

func (e *testEnv) waitFor(what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timeout waiting for %s (state %+v)", what, e.snap())
		}
		time.Sleep(time.Millisecond)
	}
}

func (e *testEnv) waitState(s state) {
	e.t.Helper()
	e.waitFor("state "+s.String(), func() bool { return e.snap().State == s })
}

func (e *testEnv) waitSegments(n uint64) {
	e.t.Helper()
	e.waitFor("segments", func() bool { return e.snap().Segments >= n })
}

// feeder pushes fixture AUs (20 fps, a key frame every 10 frames) into a fake source.
type feeder struct {
	e     *testEnv
	fx    *fixtureAUs
	src   *fakeSource
	epoch uint64
	i     int
}

func (f *feeder) push(n int) {
	for k := 0; k < n; k++ {
		f.src.push(f.epoch, f.fx.aus[f.i%20], uint32(90000+f.i*4500))
		f.i++
	}
}

func (f *feeder) drained() {
	f.e.t.Helper()
	f.e.waitFor("queue drained", func() bool { n, _ := f.src.in.queued(); return n == 0 })
}

// pump feeds `halves` half-seconds of media and moves the clock with it.
func (f *feeder) pump(halves int) {
	for h := 0; h < halves; h++ {
		f.push(10)
		f.drained()
		f.e.clock.Advance(500 * time.Millisecond)
	}
}

// readySource makes attaches succeed with a ready H.265 source.
func (e *testEnv) readyOnAttach() {
	e.hook = func(f *fakeSource) error {
		f.set(srcReady, h265Codec())
		return nil
	}
}

func (e *testEnv) feeder(fx *fixtureAUs) *feeder {
	e.t.Helper()
	e.waitFor("source", func() bool { return e.lastSource() != nil })
	src := e.lastSource()
	e.waitFor("source ready", func() bool { s, _ := src.State(); return s.Kind == srcReady })
	return &feeder{e: e, fx: fx, src: src, epoch: src.epoch()}
}

func fetchAll(t *testing.T, e *testEnv, pl string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, uri := range playlistURIs(pl) {
		r := e.get("/" + uri)
		require.Equal(t, 200, r.code, uri)
		out[uri] = r.body
	}
	return out
}

// ---- cold start, single flight, broadcast ----

func TestColdSingleFlightAndBroadcast(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	e := newFakeEnv(t, testConfig(), nil)
	gate := make(chan struct{})
	e.hook = func(f *fakeSource) error {
		<-gate // AddConsumer takes longer than any request
		f.set(srcReady, h265Codec())
		return nil
	}

	type result struct {
		r  resp
		id int
	}
	results := make(chan result, 3)
	ctx3, cancel3 := context.WithCancel(context.Background())
	for i := 0; i < 3; i++ {
		ctx := context.Background()
		if i == 2 {
			ctx = ctx3
		}
		go func(i int, ctx context.Context) {
			results <- result{e.doCtx(ctx, "GET", "/frontdoor.m3u8", "192.168.1.20:5000"), i}
		}(i, ctx)
	}
	e.waitFor("one attach", func() bool { return e.attaches.Load() == 1 })

	// cancelling one waiter abandons only that waiter
	cancel3()
	r := <-results
	require.Equal(t, 2, r.id)
	require.Equal(t, 503, r.r.code)
	require.Equal(t, "1", r.r.h.Get("Retry-After"))

	close(gate)
	f := e.feeder(fx)

	// init alone is not enough: five frames open a generation, no segment yet
	f.push(5)
	f.drained()
	select {
	case r := <-results:
		t.Fatalf("early response %d", r.r.code)
	case <-time.After(30 * time.Millisecond):
	}

	f.push(30) // second key closes the first segment
	var bodies [][]byte
	for i := 0; i < 2; i++ {
		r := <-results
		require.Equal(t, 200, r.r.code)
		require.Equal(t, "application/vnd.apple.mpegurl", r.r.h.Get("Content-Type"))
		require.Equal(t, "no-store", r.r.h.Get("Cache-Control"))
		bodies = append(bodies, r.r.body)
	}
	require.NotEmpty(t, bodies[0])
	require.Equal(t, int64(1), e.attaches.Load(), "exactly one attach for all viewers")
	require.Equal(t, uint64(1), e.snap().Attaches)
}

func TestColdStartupWaitTimeout(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	gate := make(chan struct{})
	e.hook = func(f *fakeSource) error { <-gate; f.set(srcReady, h265Codec()); return nil }

	done := make(chan resp, 1)
	go func() { done <- e.get("/frontdoor.m3u8") }()
	e.waitFor("attach", func() bool { return e.attaches.Load() == 1 })

	e.clock.Advance(7*time.Second + 999*time.Millisecond)
	select {
	case <-done:
		t.Fatal("answered before startup_wait")
	case <-time.After(30 * time.Millisecond):
	}
	e.clock.Advance(time.Millisecond) // the absolute deadline
	r := <-done
	require.Equal(t, 503, r.code)
	require.Equal(t, "1", r.h.Get("Retry-After"))
	require.Equal(t, int64(1), e.attaches.Load())

	// the attach continues; releasing it late leaves a normal owned lease that is removed once
	close(gate)
	e.waitFor("attached", func() bool { return e.snap().Attached })
	e.svc.Close()
	require.Equal(t, int64(1), e.detaches.Load())
}

// ---- warm and lazy ----

func TestWarmPublishesWithoutHTTPAndIgnoresIdle(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams = map[string]AliasConfig{"frontdoor": {Stream: "frontdoor/main", Warm: true}}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())

	f := e.feeder(fx)
	f.pump(6)
	e.waitState(stateLive)
	require.Equal(t, int64(1), e.attaches.Load())

	f.pump(80) // 40 s of media: far past idle (30 s) without a single HTTP request
	e.waitState(stateLive)
	require.Zero(t, e.snap().Releases)
	require.Equal(t, int64(0), e.detaches.Load())

	// HLS is available without any viewer having started it
	r := e.get("/frontdoor.m3u8")
	require.Equal(t, 200, r.code)
	require.Equal(t, int64(1), e.attaches.Load())

	e.svc.Close()
	require.Equal(t, e.attaches.Load(), e.detaches.Load(), "successful adds equal removals")
}

func TestLazyIdleReleaseAndRetainedObjects(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	e := newFakeEnv(t, testConfig(), nil)
	e.readyOnAttach()

	done := make(chan resp, 1)
	go func() { done <- e.get("/frontdoor.m3u8") }()
	f := e.feeder(fx)
	f.pump(4) // 2 s: first segments
	r := <-done
	require.Equal(t, 200, r.code)
	pl := string(r.body)
	objects := fetchAll(t, e, pl)
	require.NotEmpty(t, objects)

	// probes, OPTIONS and 404s do not renew the idle deadline; a reload and an object hit do
	f.pump(40) // 20 s
	require.Equal(t, 405, e.do("POST", "/frontdoor.m3u8", "192.168.1.20:5000").code)
	require.Equal(t, 204, e.do("OPTIONS", "/frontdoor.m3u8", "192.168.1.20:5000").code)
	require.Equal(t, 404, e.get("/frontdoor/tok-1/99.m4s").code)
	require.Equal(t, 200, e.get("/frontdoor.m3u8").code) // reload at ~20 s renews
	f.pump(40)                                           // 20 s later: only 20 s since the reload
	require.Equal(t, stateLive, e.snap().State)
	// an object hit renews as well: take a currently listed segment without touching the alias
	e.a.mu.Lock()
	cur, _ := e.a.win.Playlist(e.clock.Now())
	e.a.mu.Unlock()
	hit := false
	for _, uri := range playlistURIs(string(cur)) {
		if strings.HasSuffix(uri, ".m4s") {
			require.Equal(t, 200, e.get("/"+uri).code)
			hit = true
			break
		}
	}
	require.True(t, hit)
	f.pump(40)
	require.Equal(t, stateLive, e.snap().State, "object hit renewed the deadline")

	// no demand for idle (30 s after the object hit): release exactly once
	f.pump(19)
	require.Equal(t, stateLive, e.snap().State)
	// what the playlist promises right before the release (read without touching the alias)
	e.a.mu.Lock()
	last, _ := e.a.win.Playlist(e.clock.Now())
	objects = map[string][]byte{}
	for _, uri := range playlistURIs(string(last)) {
		data, ok := e.a.win.Object(strings.TrimPrefix(uri, "frontdoor/"), e.clock.Now())
		require.True(t, ok)
		objects[uri] = data
	}
	e.a.mu.Unlock()
	require.NotEmpty(t, objects)
	e.clock.Advance(time.Second)
	e.waitState(stateIdle)
	e.waitFor("detach", func() bool { return e.detaches.Load() == 1 })
	require.Equal(t, int64(1), e.attaches.Load())
	require.Equal(t, uint64(1), e.snap().Releases)

	// the retired playlist is gone, but promised objects stay until their deadline and never start an attach
	require.Equal(t, 503, e.do("HEAD", "/frontdoor.m3u8", "192.168.1.20:5000").code)
	for uri, want := range objects {
		r := e.get("/" + uri)
		require.Equal(t, 200, r.code, uri)
		require.Equal(t, want, r.body, "same bytes at the same URL")
	}
	require.Equal(t, int64(1), e.attaches.Load(), "a retained hit never restarts the alias")

	e.clock.Advance(30 * time.Second)
	for uri := range objects {
		require.Equal(t, 404, e.get("/"+uri).code, "finite lifetime: "+uri)
	}
	require.Zero(t, e.snap().Retired, "retired ledger pruned by the timer without traffic")
}

func TestAttachRetryScheduleDespiteRequestStorm(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	var n int
	var mu sync.Mutex
	e.hook = func(f *fakeSource) error {
		mu.Lock()
		defer mu.Unlock()
		n++
		if n <= 4 {
			return errNope
		}
		f.set(srcReady, h265Codec())
		return nil
	}
	storm := func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		for i := 0; i < 20; i++ {
			e.doCtx(ctx, "GET", "/frontdoor.m3u8", "192.168.1.20:5000")
		}
	}

	storm()
	e.waitFor("attempt 1", func() bool { return e.attaches.Load() == 1 })
	e.waitFor("failure 1", func() bool { return e.snap().AttachFailures == 1 })
	storm()
	require.Equal(t, int64(1), e.attaches.Load(), "a request cannot bypass the timer")

	steps := []struct {
		advance time.Duration
		want    int64
	}{{999 * time.Millisecond, 1}, {time.Millisecond, 2}, {1999 * time.Millisecond, 2}, {time.Millisecond, 3}, {4 * time.Second, 4}, {8 * time.Second, 5}}
	for i, s := range steps {
		e.clock.Advance(s.advance)
		e.waitFor("attempt", func() bool { return e.attaches.Load() == s.want })
		storm()
		require.Equal(t, s.want, e.attaches.Load(), "step %d", i)
		if s.want < 5 {
			e.waitFor("failure", func() bool { return e.snap().AttachFailures == uint64(s.want) })
		}
	}
	e.waitFor("attached", func() bool { return e.snap().Attached })
}

// ---- source events, fences, outage ----

func TestSourceLossReplacementAndStaleInput(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())

	f := e.feeder(fx)
	f.pump(6)
	e.waitState(stateLive)
	before := e.get("/frontdoor.m3u8")
	require.Equal(t, 200, before.code)
	gen1 := e.snap().Generation

	// loss: degraded, the last playlist is still served within the grace period
	f.src.set(srcLost, h265Codec())
	e.waitState(stateDegraded)
	require.Equal(t, 200, e.get("/frontdoor.m3u8").code)
	segsAtLoss := e.snap().Segments

	// replacement (identical codec): a higher epoch; input of the old epoch is ignored
	oldEpoch := f.epoch
	newEpoch := f.src.set(srcReady, h265Codec())
	require.Greater(t, newEpoch, oldEpoch)
	f.src.push(oldEpoch, fx.aus[0], 90000+uint32(f.i)*4500) // stale: must not start anything
	f.epoch = newEpoch
	f.pump(6)
	e.waitState(stateLive)
	require.Greater(t, e.snap().Segments, segsAtLoss)
	require.Greater(t, e.snap().Generation, gen1, "the new source starts a new generation")

	after := string(e.get("/frontdoor.m3u8").body)
	require.Contains(t, after, "#EXT-X-DISCONTINUITY")
	require.NotContains(t, after, "ENDLIST")
	// media sequence never goes backwards
	require.GreaterOrEqual(t, mediaSequence(t, after), mediaSequence(t, string(before.body)))
	// URLs of the old generation stay fetchable with the same bytes while promised
	for uri, want := range fetchAll(t, e, string(before.body)) {
		require.Equal(t, want, e.get("/"+uri).body)
	}

	// terminal removal: the consumer is removed and the attach resumes with the backoff schedule
	attaches := e.attaches.Load()
	f.src.set(srcRemoved, h265Codec())
	e.waitFor("removed consumer", func() bool { return e.detaches.Load() == 1 })
	// the retry timer is armed by the re-attach goroutine after the removal: advance
	// until it exists and fires (a single advance can come before it is armed)
	e.waitFor("re-attach", func() bool {
		e.clock.Advance(time.Second)
		return e.attaches.Load() == attaches+1
	})
}

func mediaSequence(t *testing.T, pl string) int {
	t.Helper()
	for _, l := range strings.Split(pl, "\n") {
		if v, ok := strings.CutPrefix(l, "#EXT-X-MEDIA-SEQUENCE:"); ok {
			n := 0
			for _, c := range v {
				n = n*10 + int(c-'0')
			}
			return n
		}
	}
	t.Fatal("no media sequence")
	return 0
}

func TestOutageGraceBoundaryAndRecovery(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())

	f := e.feeder(fx)
	f.pump(8)
	e.waitState(stateLive)
	pl := string(e.get("/frontdoor.m3u8").body)
	objects := fetchAll(t, e, pl)
	seq1 := mediaSequence(t, pl)

	// the stream stalls: degraded, but the final window is served right up to the boundary
	published := e.lastPub()
	e.advanceTo(published.Add(15*time.Second - time.Millisecond))
	e.waitState(stateDegraded)
	require.Equal(t, 200, e.get("/frontdoor.m3u8").code)
	require.Equal(t, seq1, mediaSequence(t, string(e.get("/frontdoor.m3u8").body)), "stable media sequence during the stall")

	e.advanceTo(published.Add(15 * time.Second)) // age == outage_grace
	e.waitState(stateOutage)
	r := e.get("/frontdoor.m3u8")
	require.Equal(t, 503, r.code, "immediate playlist 503 in outage")
	require.Equal(t, "1", r.h.Get("Retry-After"))
	// objects stay fetchable, bytes unchanged, for a finite time
	for uri, want := range objects {
		require.Equal(t, want, e.get("/"+uri).body)
	}

	// recovery at the same URL: a new validated generation
	src := e.lastSource()
	f.epoch = src.set(srcReady, h265Codec())
	f.pump(8)
	e.waitState(stateLive)
	pl2 := string(e.get("/frontdoor.m3u8").body)
	require.NotContains(t, pl2, "ENDLIST")
	require.Contains(t, pl2, "#EXT-X-DISCONTINUITY")
	require.Greater(t, mediaSequence(t, pl2), seq1)
	for uri, want := range objects { // never different bytes at the same URI
		if got := e.get("/" + uri); got.code == 200 {
			require.Equal(t, want, got.body)
		}
	}

	e.clock.Advance(time.Minute)
	for uri := range objects {
		require.Equal(t, 404, e.get("/"+uri).code, "finite object lifetime")
	}
}

func TestSilenceFencesInputOncePerSpell(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	f := e.feeder(fx)
	f.pump(6)
	e.waitState(stateLive)

	lastUsable := e.lastUsable()
	epoch := e.a.silenceSeq.Load()
	e.advanceTo(lastUsable.Add(2 * time.Second)) // exactly 2 x target: not yet silent
	require.Equal(t, epoch, e.a.silenceSeq.Load())
	e.advanceTo(lastUsable.Add(2*time.Second + time.Nanosecond)) // greater than 2 x target
	require.Equal(t, epoch+1, e.a.silenceSeq.Load(), "the silent spell is fenced")
	e.waitState(stateDegraded)
	e.clock.Advance(time.Second) // later in the same spell: no second fence
	require.Equal(t, epoch+1, e.a.silenceSeq.Load(), "once per silent spell")

	// non-key AUs after the gap cannot publish anything; a key with parameter sets starts a new generation
	segs, gen := e.snap().Segments, e.snap().Generation
	f.i += 10 - f.i%10 + 1 // next GOP, first non-key frame
	f.push(8)
	f.drained()
	require.Equal(t, segs, e.snap().Segments)
	f.i += 10 - f.i%10 // next key
	f.pump(6)
	e.waitState(stateLive)
	require.Greater(t, e.snap().Generation, gen)
}

func (e *testEnv) lastPub() time.Time {
	e.a.mu.Lock()
	defer e.a.mu.Unlock()
	return e.a.lastPublish
}

func (e *testEnv) lastUsable() time.Time {
	e.a.mu.Lock()
	defer e.a.mu.Unlock()
	return e.a.run.lastUsable
}

func (e *testEnv) advanceTo(t time.Time) { e.clock.Advance(t.Sub(e.clock.Now())) }

func TestQueueLossFencesGOPAndNeedsFreshKey(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	f := e.feeder(fx)
	f.pump(6)
	e.waitState(stateLive)
	gen := e.snap().Generation

	// an overflow in the middle of a GOP: the epoch is bumped, following items carry it
	f.push(3) // key + 2 frames of the next GOP
	f.drained()
	e.waitFor("third segment", func() bool { return e.snap().Segments >= 3 })
	segs := e.snap().Segments
	f.src.in.lossEpoch.Store(f.epoch) // the loss belongs to the current source epoch
	f.src.in.loss.Add(1)
	f.push(5) // non-key AUs after the loss: the GOP is fenced, nothing may publish from them
	f.drained()
	e.waitState(stateDegraded)
	require.Equal(t, segs, e.snap().Segments)

	// the next keyframe (with parameter sets) starts a new generation; publication resumes
	f.i += 10 - f.i%10 // align to the next key
	f.pump(6)
	e.waitState(stateLive)
	require.Greater(t, e.snap().Generation, gen)
	require.Greater(t, e.snap().QueueLosses, uint64(0))
}

// ---- close ----

func TestCloseRemovesEveryAddOnce(t *testing.T) {
	cfg := testConfig()
	cfg.Streams = map[string]AliasConfig{
		"frontdoor": {Stream: "frontdoor/main", Warm: true},
		"garden":    {Stream: "garden/main", Warm: true},
	}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	e.waitFor("attaches", func() bool { return e.attaches.Load() == 2 })
	e.waitFor("attached", func() bool {
		for _, a := range e.svc.aliases {
			if !a.snapshot().Attached {
				return false
			}
		}
		return true
	})
	e.svc.Close()
	require.Equal(t, int64(2), e.detaches.Load())
	e.svc.Close() // idempotent
	require.Equal(t, int64(2), e.detaches.Load())
}
