package livehls

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/yaml"
	"github.com/stretchr/testify/require"
)

// ---- the protected source (S4-tap) ----

func TestConfigRejectsNonConcreteSources(t *testing.T) {
	cfg := testConfig()
	cfg.Streams = map[string]AliasConfig{"frontdoor": {Stream: "x"}}
	build := func(src string) error {
		s := streams.NewStream(src)
		_, err := New(cfg, Deps{Scheme: "lhtest", Protect: func(string) (*streams.Stream, error) { s.Protect(); return s, nil }})
		return err
	}
	for name, src := range map[string]string{
		"template": "lhtest://{input}",
		"opaque":   "lhtest:opaque",
		"no host":  "lhtest://",
	} {
		err := build(src)
		require.Error(t, err, name)
		require.NotContains(t, err.Error(), "opaque")
	}
	require.NoError(t, build("lhtest://192.168.1.50"))
}

func TestRevokedSourceReleasesTheLeaseAndStaysUnavailable(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	e.readyOnAttach()
	done := make(chan resp, 1)
	go func() { done <- e.get("/frontdoor.m3u8") }()
	f := e.feeder(loadFixture(t, "hevc_main.h265", true))
	f.pump(6)
	require.Equal(t, 200, (<-done).code)

	f.src.set(srcRevoked, core.Codec{})
	e.waitFor("revoked", func() bool { return e.snap().Revoked })
	e.waitFor("lease released", func() bool { return e.detaches.Load() == 1 })
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)
	e.clock.Advance(40 * time.Second)
	require.Equal(t, 503, e.get("/frontdoor.m3u8").code)
	require.Equal(t, int64(1), e.attaches.Load())
}

// ---- must 2: retired packets, entry stamps, epoch-tied loss ----

func TestRetiredCallbackNeverTakesCapacityOrLoss(t *testing.T) {
	in, _ := newTestIngress(queueLimits{rawAUs: 1, bytes: 100, maxAU: 40})
	var cur atomic.Uint64
	cur.Store(2)
	in.live = func(epoch uint64) bool { return epoch == cur.Load() }

	// a retired source's AU, even an oversized one: no slot, no loss
	in.offer(1, &core.Packet{Payload: bytes.Repeat([]byte{1}, 10)})
	in.offer(1, &core.Packet{Payload: bytes.Repeat([]byte{1}, 90)})
	n, _ := in.queued()
	require.Zero(t, n)
	require.Zero(t, in.loss.Load())

	// the replacement's packet gets the only slot
	in.offer(2, &core.Packet{Payload: []byte{2}})
	n, _ = in.queued()
	require.Equal(t, 1, n)

	// the source is replaced while the copy of an admitted AU runs: it is discarded
	// and its reservation released
	in.pop()
	var calls atomic.Int32
	in.live = func(epoch uint64) bool { return calls.Add(1) == 1 }
	in.offer(2, &core.Packet{Payload: []byte{3}})
	n, b := in.queued()
	require.Zero(t, n)
	require.Zero(t, b)
	in.live = func(uint64) bool { return true }
	in.offer(2, &core.Packet{Payload: []byte{4}})
	n, _ = in.queued()
	require.Equal(t, 1, n, "the reservation of the discarded copy was released")
	require.Zero(t, in.loss.Load())
}

func TestEntryStampIsTakenBeforeAnyWait(t *testing.T) {
	epoch := uint64(0)
	clockNow := time.Unix(1000, 0)
	in := newIngress(defaultLimits(), func() time.Time { return clockNow }, func() uint64 { return epoch })
	in.live = func(uint64) bool {
		// the callback waits (here: inside the binding check) while the alias
		// fences and time passes
		epoch++
		clockNow = clockNow.Add(time.Second)
		return true
	}
	in.offer(1, &core.Packet{Payload: []byte{1}})
	it, ok := in.pop()
	require.True(t, ok)
	require.Equal(t, uint64(0), it.inputEpoch, "stamped on entry, not after the wait")
	require.Equal(t, time.Unix(1000, 0), it.arrival)
}

func TestLossOfARetiredSourceDoesNotFenceTheReplacement(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)

	oldEpoch := f.epoch
	f.epoch = f.src.set(srcReady, h265Codec()) // replaced
	f.i += 10 - f.i%10
	// a loss that belongs to the old source is recorded after the replacement
	f.src.in.lossEpoch.Store(oldEpoch)
	f.src.in.loss.Add(1)
	f.pump(6)
	e.waitFor("new generation", func() bool { return e.snap().Generation >= 2 })
	e.waitState(stateLive)
	require.Zero(t, e.snap().QueueLosses, "the old source's loss is absorbed, the replacement is not degraded by it")
}

func TestStaleSourceItemDoesNotAdvanceSilence(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	seq := e.a.silenceSeq.Load()

	oldEpoch := f.epoch
	f.epoch = f.src.set(srcReady, h265Codec())
	e.clock.Skip(5 * time.Second) // a long gap, every timer late
	// a legitimately queued item of the retired source arrives after the gap
	f.src.push(oldEpoch, f.fx.aus[0], 99)
	f.drained()
	time.Sleep(30 * time.Millisecond)
	require.Equal(t, seq, e.a.silenceSeq.Load(), "an item of a retired source causes no transition")
}

// ---- must 3: the first complete post-gap GOP, outage fences, re-armed silence ----

func trunSamples(data []byte) uint32 {
	i := bytes.Index(data, []byte("trun"))
	if i < 0 {
		return 0
	}
	return binary.BigEndian.Uint32(data[i+8:])
}

func TestFirstCompletePostGapGOPIsPreserved(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	gen := e.snap().Generation

	e.clock.Skip(5 * time.Second) // a gap longer than 2 x target; the timer callbacks are late
	f.i += 10 - f.i%10
	// the whole post-gap GOP is queued before the worker handles its first AU
	e.a.mu.Lock()
	f.push(21) // two GOPs and the next key, which completes the first segment of the new generation
	time.Sleep(20 * time.Millisecond)
	e.a.mu.Unlock()
	f.drained()
	e.waitFor("new generation", func() bool { return e.snap().Generation > gen })

	pl := string(e.get("/frontdoor.m3u8").body)
	var count uint32
	for _, u := range playlistURIs(pl) {
		if len(u) > 4 && u[len(u)-4:] == ".m4s" {
			count = trunSamples(e.get("/" + u).body) // the newest segment is the last in the sorted list
		}
	}
	require.Equal(t, uint32(20), count, "no sample of the first post-gap GOP was lost")
}

func TestOutageFencedKeyIsNeverRelabeledCurrent(t *testing.T) {
	e, f := warmEnv(t, nil)
	f.pump(6)
	e.waitState(stateLive)
	segs, gen := e.snap().Segments, e.snap().Generation

	e.clock.Skip(5 * time.Second)
	f.i += 10 - f.i%10
	e.a.mu.Lock()
	f.push(21)                                         // the key is popped and the worker waits for the alias lock
	time.Sleep(20 * time.Millisecond)                  //
	e.a.enterOutageLocked(e.clock.Now(), "test fence") // the grace boundary passes meanwhile
	e.a.mu.Unlock()
	f.drained()
	time.Sleep(30 * time.Millisecond)
	require.Equal(t, segs, e.snap().Segments, "work from before the outage fence contributes nothing")
	require.Equal(t, gen, e.snap().Generation)
}

func TestNextSilentSpellIsArmedAfterARecovery(t *testing.T) {
	for _, n := range []int{1, 2} { // a lone recovery key, a key plus one P-frame
		e, f := warmEnv(t, nil)
		f.pump(6)
		e.waitState(stateLive)
		seq := e.a.silenceSeq.Load()
		e.advanceTo(e.lastUsable().Add(2*time.Second + time.Nanosecond))
		require.Equal(t, seq+1, e.a.silenceSeq.Load())

		f.i += 10 - f.i%10
		f.push(n)
		f.drained()
		e.waitFor("recovery key accepted", func() bool { return e.lastUsable().Equal(e.clock.Now()) })
		now := e.clock.Now()
		e.advanceTo(now.Add(2 * time.Second))
		require.Equal(t, seq+1, e.a.silenceSeq.Load(), "not yet: exactly 2 x target")
		e.advanceTo(now.Add(2*time.Second + time.Nanosecond))
		require.Equal(t, seq+2, e.a.silenceSeq.Load(), "the second silent spell is fenced (n=%d)", n)
		e.svc.Close()
	}
}

// ---- must 4: demand is rechecked after the teardown ----

func TestCancelledDemandDoesNotStartASuccessorAfterTheCleanup(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	e.readyOnAttach()
	gate := make(chan struct{})
	first := make(chan resp, 1)
	go func() { first <- e.get("/frontdoor.m3u8") }()
	f := e.feeder(loadFixture(t, "hevc_main.h265", true))
	e.detachGate = gate

	f.src.set(srcRemoved, h265Codec())
	e.waitFor("cleanup", func() bool { e.a.mu.Lock(); defer e.a.mu.Unlock(); return e.a.cleaning == 1 })
	e.clock.Advance(9 * time.Second) // the only waiting GET gives up
	require.Equal(t, 503, (<-first).code)
	e.clock.Advance(40 * time.Second) // and the idle deadline passes
	e.waitState(stateIdle)

	close(gate)
	e.waitFor("detach", func() bool { return e.detaches.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int64(1), e.attaches.Load(), "no demand left: no second add")
	require.False(t, e.snap().HasRun)
}

// ---- should: redaction and the explicit null target ----

func TestExplicitNullTargetIsRejected(t *testing.T) {
	root := struct {
		LiveHLS Config `yaml:"livehls"`
	}{LiveHLS: defaultConfig()}
	err := yaml.Unmarshal([]byte("livehls:\n  target: null\n"), &root)
	require.Error(t, err)
	require.Contains(t, safeConfigReason(err), "target")
	root.LiveHLS = defaultConfig()
	require.NoError(t, yaml.Unmarshal([]byte("livehls:\n  listen: \":8580\"\n"), &root), "an omitted target keeps the default")
	require.Equal(t, Seconds(1), root.LiveHLS.Target)
}

func TestDecodeAndListenErrorsAreRedacted(t *testing.T) {
	root := struct {
		LiveHLS Config `yaml:"livehls"`
	}{LiveHLS: defaultConfig()}
	err := yaml.Unmarshal([]byte("livehls:\n  idle: SENTINEL-secret-123\n"), &root)
	require.Error(t, err)
	require.NotContains(t, safeConfigReason(err), "SENTINEL")
	require.NotContains(t, safeConfigReason(err), "secret")

	cfg := testConfig()
	e := newFakeEnv(t, cfg, func(d *Deps) {
		d.Listen = func(addr string) (net.Listener, error) {
			return nil, errors.New("listen tcp SENTINEL-service: unknown port")
		}
	})
	err = e.svc.Start()
	require.Error(t, err)
	require.NotContains(t, err.Error(), "SENTINEL")
}
