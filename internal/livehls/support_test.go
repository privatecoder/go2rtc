package livehls

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// ---- injected clock ----

type fakeTimer struct {
	c       *fakeClock
	at      time.Time
	f       func()
	stopped bool
	fired   bool
}

func (t *fakeTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	was := !t.stopped && !t.fired
	t.stopped = true
	return was
}

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) AfterFunc(d time.Duration, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{c: c, at: c.now.Add(d), f: f}
	c.timers = append(c.timers, t)
	return t
}

// Skip moves the time forward WITHOUT firing any timer: the callbacks are late
// (a delayed timer), as they can be on a loaded machine.
func (c *fakeClock) Skip(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// Advance moves the time forward and runs every due timer in order, outside the clock lock.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	c.mu.Unlock()
	for {
		c.mu.Lock()
		var next *fakeTimer
		for _, t := range c.timers {
			if !t.stopped && !t.fired && !t.at.After(target) && (next == nil || t.at.Before(next.at)) {
				next = t
			}
		}
		if next == nil {
			c.now = target
			// drop finished timers
			live := c.timers[:0]
			for _, t := range c.timers {
				if !t.stopped && !t.fired {
					live = append(live, t)
				}
			}
			c.timers = live
			c.mu.Unlock()
			return
		}
		if next.at.After(c.now) {
			c.now = next.at
		}
		next.fired = true
		f := next.f
		c.mu.Unlock()
		f()
	}
}

// ---- fixtures ----

func splitAnnexB(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var starts []int
	for i := 0; i+3 <= len(b); i++ {
		if b[i] == 0 && b[i+1] == 0 && b[i+2] == 1 {
			starts = append(starts, i+3)
			i += 2
		}
	}
	var nals [][]byte
	for i, s := range starts {
		e := len(b)
		if i+1 < len(starts) {
			e = starts[i+1] - 3
		}
		n := b[s:e]
		for len(n) > 0 && n[len(n)-1] == 0 {
			n = n[:len(n)-1]
		}
		nals = append(nals, n)
	}
	return nals
}

func avccOf(nals ...[]byte) []byte {
	var out []byte
	for _, n := range nals {
		out = append(out, byte(len(n)>>24), byte(len(n)>>16), byte(len(n)>>8), byte(len(n)))
		out = append(out, n...)
	}
	return out
}

type fixtureAUs struct {
	hevc bool
	aus  [][]byte   // AVCC access units, 20 frames, keys at 0 and 10
	nals [][][]byte // the NAL units of each AU
}

func loadFixture(t *testing.T, name string, hevc bool) *fixtureAUs {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "pkg", "livehls", "testdata", name))
	require.NoError(t, err)

	isVCL := func(n []byte) bool {
		if hevc {
			return (n[0]>>1)&0x3f <= 31
		}
		tt := n[0] & 0x1f
		return tt >= 1 && tt <= 5
	}
	first := func(n []byte) bool {
		if hevc {
			return n[2]&0x80 != 0
		}
		return n[1]&0x80 != 0
	}

	f := &fixtureAUs{hevc: hevc}
	var cur [][]byte
	has := false
	flush := func() {
		if len(cur) > 0 {
			f.aus = append(f.aus, avccOf(cur...))
			f.nals = append(f.nals, cur)
		}
		cur, has = nil, false
	}
	for _, n := range splitAnnexB(t, raw) {
		if isVCL(n) {
			if has && first(n) {
				flush()
			}
			has = true
		} else if has {
			flush()
		}
		cur = append(cur, n)
	}
	flush()
	require.Len(t, f.aus, 20)
	return f
}

// ---- fake source (the seam of source.go) ----

type fakeSource struct {
	env *testEnv
	in  *ingress

	mu     sync.Mutex
	st     sourceState
	ch     chan struct{}
	closed bool
}

func (f *fakeSource) Attach(stream *streams.Stream) error {
	return f.env.attach(f)
}
func (f *fakeSource) Detach(stream *streams.Stream) {
	if g := f.env.detachGate; g != nil {
		<-g // a slow RemoveConsumer
	}
	f.env.detaches.Add(1)
}
func (f *fakeSource) Close() {
	f.mu.Lock()
	if !f.closed {
		f.closed = true
		f.st = sourceState{Kind: srcClosed, Epoch: f.st.Epoch + 1}
		close(f.ch)
		f.ch = make(chan struct{})
	}
	f.mu.Unlock()
	f.in.stop()
}
func (f *fakeSource) State() (sourceState, <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.st, f.ch
}

// set publishes a new state with a strictly higher epoch.
func (f *fakeSource) set(kind srcKind, codec core.Codec) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return f.st.Epoch
	}
	f.st = sourceState{Kind: kind, Epoch: f.st.Epoch + 1, Codec: codec}
	close(f.ch)
	f.ch = make(chan struct{})
	return f.st.Epoch
}

func (f *fakeSource) epoch() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.st.Epoch
}

// push offers one raw AU like the producer's tap would.
func (f *fakeSource) push(epoch uint64, au []byte, ts uint32) {
	f.in.offer(epoch, &core.Packet{Payload: au, Header: rtpHeader(ts)})
}

func h265Codec() core.Codec {
	return core.Codec{Name: core.CodecH265, ClockRate: 90000, PayloadType: core.PayloadTypeRAW}
}
func h264Codec() core.Codec {
	return core.Codec{Name: core.CodecH264, ClockRate: 90000, PayloadType: core.PayloadTypeRAW}
}

// ---- environment ----

type testEnv struct {
	t     *testing.T
	clock *fakeClock
	svc   *Service
	a     *alias

	attaches atomic.Int64
	detaches atomic.Int64
	hook     func(f *fakeSource) error // attach behaviour; nil = success

	detachGate chan struct{} // Detach blocks until closed (nil: immediate)

	mu      sync.Mutex
	sources []*fakeSource
}

func (e *testEnv) attach(f *fakeSource) error {
	e.attaches.Add(1)
	if e.hook != nil {
		return e.hook(f)
	}
	return nil
}

func (e *testEnv) lastSource() *fakeSource {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.sources) == 0 {
		return nil
	}
	return e.sources[len(e.sources)-1]
}

func testConfig() Config {
	c := defaultConfig()
	c.Listen = "127.0.0.1:0"
	c.Streams = map[string]AliasConfig{"frontdoor": {Stream: "frontdoor/main"}}
	return c
}

// newFakeEnv builds a service whose attachments use fake sources.
func newFakeEnv(t *testing.T, cfg Config, tune func(*Deps)) *testEnv {
	t.Helper()
	e := &testEnv{t: t, clock: newFakeClock()}
	stream := streams.NewStream("lhtest://unused")
	deps := Deps{
		Protect: func(string) (*streams.Stream, error) { stream.Protect(); return stream, nil },
		Clock:   e.clock,
		Scheme:  "lhtest",
		Token:   func() (string, error) { return "tok", nil },
		Logger:  zerolog.Nop(),
		NewSource: func(d *Deps, in *ingress) source {
			f := &fakeSource{env: e, in: in, ch: make(chan struct{})}
			e.mu.Lock()
			e.sources = append(e.sources, f)
			e.mu.Unlock()
			return f
		},
	}
	if tune != nil {
		tune(&deps)
	}
	svc, err := New(cfg, deps)
	require.NoError(t, err)
	e.svc = svc
	for _, a := range svc.aliases {
		e.a = a
	}
	t.Cleanup(svc.Close)
	return e
}

func (e *testEnv) snap() snapshot { return e.a.snapshot() }

// ---- HTTP helpers ----

type resp struct {
	code int
	h    http.Header
	body []byte
}

func mkReq(method, raw, remote string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Method = method
	r.RequestURI = raw
	r.RemoteAddr = remote
	return r
}

func (e *testEnv) do(method, raw, remote string) resp {
	return e.doCtx(context.Background(), method, raw, remote)
}

func (e *testEnv) doCtx(ctx context.Context, method, raw, remote string) resp {
	r := mkReq(method, raw, remote).WithContext(ctx)
	rec := httptest.NewRecorder()
	e.svc.Handler().ServeHTTP(rec, r)
	res := rec.Result()
	b, _ := io.ReadAll(res.Body)
	return resp{code: res.StatusCode, h: res.Header, body: b}
}

func (e *testEnv) serveReq(r *http.Request) resp {
	rec := httptest.NewRecorder()
	e.svc.Handler().ServeHTTP(rec, r)
	res := rec.Result()
	b, _ := io.ReadAll(res.Body)
	return resp{code: res.StatusCode, h: res.Header, body: b}
}

// serveRecorded performs one GET against a service and returns the status code.
func serveRecorded(svc *Service, raw string) int {
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, mkReq("GET", raw, "192.168.1.20:5000"))
	return rec.Result().StatusCode
}

func failingListen(string) (net.Listener, error) { return nil, errNope }

func (e *testEnv) get(raw string) resp { return e.do("GET", raw, "192.168.1.20:5000") }

// playlistURIs extracts the MAP and segment URIs of a playlist (relative to the host root).
func playlistURIs(pl string) []string {
	var out []string
	for _, l := range strings.Split(pl, "\n") {
		switch {
		case strings.HasPrefix(l, "#EXT-X-MAP:URI=\""):
			out = append(out, strings.TrimSuffix(strings.TrimPrefix(l, "#EXT-X-MAP:URI=\""), "\""))
		case l != "" && !strings.HasPrefix(l, "#"):
			out = append(out, l)
		}
	}
	sort.Strings(out)
	return out
}

func rtpHeader(ts uint32) (h rtp.Header) {
	h.Timestamp = ts
	return
}

var errNope = errors.New("nope")

func base64Std(b []byte) string { return base64.StdEncoding.EncodeToString(b) }
