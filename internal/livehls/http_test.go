package livehls

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/yaml"
	"github.com/stretchr/testify/require"
)

func TestConfigDecodeAndValidation(t *testing.T) {
	var root struct {
		LiveHLS Config `yaml:"livehls"`
	}
	root.LiveHLS = defaultConfig()
	err := yaml.Unmarshal([]byte(`
livehls:
  listen: ":8580"
  allow: ["192.168.1.0/24", "2001:db8::1"]
  idle: 45s
  target: 2
  startup_wait: 5s
  outage_grace: 20s
  streams:
    frontdoor:
      stream: "frontdoor/main"
      warm: true
`), &root)
	require.NoError(t, err)
	c := root.LiveHLS
	require.Equal(t, 45*time.Second, c.Idle)
	require.Equal(t, Seconds(2), c.Target)
	require.True(t, c.Streams["frontdoor"].Warm)
	_, err = c.validate()
	require.NoError(t, err)

	// defaults
	d := defaultConfig()
	require.Equal(t, 30*time.Second, d.Idle)
	require.Equal(t, Seconds(1), d.Target)
	require.Equal(t, 8*time.Second, d.StartupWait)
	require.Equal(t, 15*time.Second, d.OutageGrace)

	// a mistyped allowlist is a decode error, never an unrestricted listener
	root.LiveHLS = defaultConfig()
	require.Error(t, yaml.Unmarshal([]byte("livehls:\n  allow: \"192.168.1.0/24\"\n"), &root))

	good := testConfig()
	for name, mod := range map[string]func(*Config){
		"listen without port": func(c *Config) { c.Listen = "localhost" },
		"bad cidr":            func(c *Config) { c.Allow = []string{"192.168.1.0/33"} },
		"not an ip":           func(c *Config) { c.Allow = []string{"lan"} },
		"mapped ipv4":         func(c *Config) { c.Allow = []string{"::ffff:192.168.1.0/120"} },
		"idle":                func(c *Config) { c.Idle = 0 },
		"grace":               func(c *Config) { c.OutageGrace = -time.Second },
		"startup":             func(c *Config) { c.StartupWait = 0 },
		"target zero":         func(c *Config) { c.Target = 0 },
		"target huge":         func(c *Config) { c.Target = 1 << 30 },
		"target above cap":    func(c *Config) { c.Target = maxTarget + 1 },
		"alias chars":         func(c *Config) { c.Streams = map[string]AliasConfig{"front door": {Stream: "a"}} },
		"alias slash":         func(c *Config) { c.Streams = map[string]AliasConfig{"a/b": {Stream: "a"}} },
		"alias empty stream":  func(c *Config) { c.Streams = map[string]AliasConfig{"a": {}} },
		"no streams":          func(c *Config) { c.Streams = nil },
	} {
		c := good
		c.Streams = map[string]AliasConfig{"frontdoor": {Stream: "frontdoor/main"}}
		mod(&c)
		if _, err := c.validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestNewHasNoSideEffectsAndRejectsUnknownStream(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	require.Zero(t, e.attaches.Load())
	require.Nil(t, e.svc.Addr())

	cfg := testConfig()
	cfg.Streams = map[string]AliasConfig{"frontdoor": {Stream: "nope"}}
	_, err := New(cfg, Deps{Protect: func(string) (*streams.Stream, error) { return nil, errNope }})
	require.Error(t, err)

	// a failed bind starts zero warm attaches
	cfg = testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e = newFakeEnv(t, cfg, func(d *Deps) { d.Listen = failingListen })
	require.Error(t, e.svc.Start())
	require.Zero(t, e.attaches.Load())
}

func TestAllowlistAndRouting(t *testing.T) {
	cfg := testConfig()
	cfg.Allow = []string{"192.168.1.0/24", "2001:db8::/32"}
	e := newFakeEnv(t, cfg, nil)

	for remote, want := range map[string]int{
		"192.168.1.20:5000":          503, // allowed: HEAD of a cold alias
		"[2001:db8::7]:5000":         503,
		"[::ffff:192.168.1.20]:5000": 503, // mapped IPv4 is normalized
		"192.168.2.1:5000":           403,
		"[::ffff:10.0.0.1]:5000":     403,
		"[2001:db9::1]:5000":         403,
		"not-an-address":             403,
		"":                           403,
		"192.168.1.20":               403, // no port: unparsable
	} {
		for _, m := range []string{"HEAD", "GET", "OPTIONS"} {
			if m == "GET" && want == 503 {
				continue // would start the alias
			}
			r := e.do(m, "/frontdoor.m3u8", remote)
			exp := want
			if m == "OPTIONS" && want == 503 {
				exp = 204
			}
			require.Equal(t, exp, r.code, "%s %q", m, remote)
			require.Equal(t, "*", r.h.Get("Access-Control-Allow-Origin"), "CORS on every response, also 403")
		}
	}
	// forwarded-IP headers are ignored
	r := mkReq("HEAD", "/frontdoor.m3u8", "10.9.9.9:1")
	r.Header.Set("X-Forwarded-For", "192.168.1.5")
	r.Header.Set("X-Real-IP", "192.168.1.5")
	require.Equal(t, 403, e.serveReq(r).code)

	// a denied request has no lifecycle effect
	require.Zero(t, e.attaches.Load())
	require.Equal(t, stateIdle, e.snap().State)
}

func TestRoutesMethodsAndHeaders(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	peer := "192.168.1.20:5000"

	for _, raw := range []string{
		"/nope.m3u8", "/frontdoor.m3u8?x=1", "/frontdoor.m3u8?", "/frontdoor.m3u8?src=rtsp://x",
		"/frontdoor%2em3u8", "/frontdoor/tok-1/init%2emp4", "/front%64oor.m3u8", "/frontdoor/tok-1%2f0.m4s",
		"/frontdoor/../frontdoor.m3u8", "/./frontdoor.m3u8", "//frontdoor.m3u8", "/frontdoor.m3u8/",
		"/frontdoor//tok-1/init.mp4", "/frontdoor/tok-1/init.mp4/", "/frontdoor/tok-1/init.mp4/x",
		"/frontdoor/tok-1/x.m4s", "/frontdoor/tok-1/01.m4s", "/frontdoor/tok-01/init.mp4", "/frontdoor/tok-/init.mp4",
		"/frontdoor/-1/init.mp4", "/frontdoor/tok-1/18446744073709551616.m4s", "/frontdoor/tok-99999999999999999999/init.mp4",
		"/other/tok-1/init.mp4", "/frontdoor", "/frontdoor/", "/frontdoor.m3u8x", "/api", "/api/streams", "/", "/index.html",
		"/frontdoor\\x.m3u8", "frontdoor.m3u8", "/frontdoor/tok-1/0.m4s?x=1",
	} {
		for _, m := range []string{"GET", "HEAD", "OPTIONS"} {
			r := e.do(m, raw, peer)
			require.Equal(t, 404, r.code, "%s %q", m, raw)
			require.Equal(t, "*", r.h.Get("Access-Control-Allow-Origin"))
			require.Equal(t, "no-store", r.h.Get("Cache-Control"))
			if m == "HEAD" {
				require.Empty(t, r.body)
			} else {
				require.Equal(t, strconv.Itoa(len(r.body)), r.h.Get("Content-Length"))
			}
		}
	}
	require.Zero(t, e.attaches.Load(), "404s never start anything")

	// OPTIONS: 204 for recognized syntax of a configured alias, regardless of object existence
	for _, raw := range []string{"/frontdoor.m3u8", "/frontdoor/tok-1/init.mp4", "/frontdoor/tok-7/12.m4s", "/frontdoor/zzz-0/0.m4s"} {
		r := e.do("OPTIONS", raw, peer)
		require.Equal(t, 204, r.code, raw)
		require.Empty(t, r.body)
		require.Empty(t, r.h.Get("Content-Length"))
		require.Equal(t, "GET, HEAD, OPTIONS", r.h.Get("Access-Control-Allow-Methods"))
		require.Equal(t, "GET, HEAD, OPTIONS", r.h.Get("Allow"))
	}

	// other methods: 405 with Allow
	for _, m := range []string{"POST", "PUT", "DELETE", "PATCH"} {
		for _, raw := range []string{"/frontdoor.m3u8", "/frontdoor/tok-1/init.mp4"} {
			r := e.do(m, raw, peer)
			require.Equal(t, 405, r.code)
			require.Equal(t, "GET, HEAD, OPTIONS", r.h.Get("Allow"))
		}
	}

	// cold HEAD: immediate 503 with Retry-After, never starts a camera
	r := e.do("HEAD", "/frontdoor.m3u8", peer)
	require.Equal(t, 503, r.code)
	require.Equal(t, "1", r.h.Get("Retry-After"))
	require.Empty(t, r.body)
	require.Zero(t, e.attaches.Load())

	// unknown object of a configured alias: 404 and never an attach
	require.Equal(t, 404, e.do("GET", "/frontdoor/tok-1/init.mp4", peer).code)
	require.Zero(t, e.attaches.Load())
}

func TestRepresentationAndConcurrentViewers(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	f := e.feeder(fx)
	f.pump(8)
	e.waitState(stateLive)

	r := e.get("/frontdoor.m3u8")
	require.Equal(t, 200, r.code)
	require.Equal(t, "application/vnd.apple.mpegurl", r.h.Get("Content-Type"))
	require.Equal(t, "no-store", r.h.Get("Cache-Control"))
	require.Equal(t, strconv.Itoa(len(r.body)), r.h.Get("Content-Length"))
	require.Equal(t, "*", r.h.Get("Access-Control-Allow-Origin"))
	pl := string(r.body)
	require.Contains(t, pl, "#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:1\n")
	require.Contains(t, pl, "\"frontdoor/"+"tok-1/init.mp4\"")

	head := e.do("HEAD", "/frontdoor.m3u8", "192.168.1.20:5000")
	require.Equal(t, 200, head.code)
	require.Empty(t, head.body)
	require.Equal(t, r.h.Get("Content-Length"), head.h.Get("Content-Length"))

	// read a playlist, then immediately fetch every URI; concurrent viewers see identical bytes
	canon := fetchAll(t, e, pl)
	for uri, b := range canon {
		o := e.get("/" + uri)
		require.Equal(t, "video/mp4", o.h.Get("Content-Type"))
		require.Equal(t, "private, max-age=60, immutable", o.h.Get("Cache-Control"))
		require.Equal(t, strconv.Itoa(len(b)), o.h.Get("Content-Length"))
		h := e.do("HEAD", "/"+uri, "192.168.1.20:5000")
		require.Equal(t, 200, h.code)
		require.Empty(t, h.body)
		require.Equal(t, o.h.Get("Content-Length"), h.h.Get("Content-Length"))
	}
	var wg sync.WaitGroup
	for v := 0; v < 8; v++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for uri, want := range canon {
				got := e.get("/" + uri)
				if got.code != 200 || string(got.body) != string(want) {
					t.Errorf("viewer mismatch for %s", uri)
				}
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int64(1), e.attaches.Load())
}

func TestBodyWritersAreBoundedPerAlias(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams = map[string]AliasConfig{
		"frontdoor": {Stream: "frontdoor/main", Warm: true},
		"garden":    {Stream: "garden/main"},
	}
	e := newFakeEnv(t, cfg, func(d *Deps) { d.MaxWriters = 1 })
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	e.a = e.svc.aliases["frontdoor"]
	f := e.feeder(fx)
	f.pump(8)
	e.waitState(stateLive)

	pl := string(e.get("/frontdoor.m3u8").body)
	uri := ""
	for _, u := range playlistURIs(pl) {
		uri = u
	}
	require.Equal(t, 200, e.get("/"+uri).code)

	a := e.svc.aliases["frontdoor"]
	a.writers <- struct{}{} // a slow client holds the only slot
	r := e.get("/" + uri)
	require.Equal(t, 503, r.code, "saturation answers 503 without blocking")
	require.Equal(t, "1", r.h.Get("Retry-After"))
	// another alias is unaffected
	require.Equal(t, 404, e.get("/garden/tok-1/0.m4s").code)
	<-a.writers
	require.Equal(t, 200, e.get("/"+uri).code)
}
