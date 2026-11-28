package livehls

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	mediahls "github.com/AlexxIT/go2rtc/pkg/livehls"
	"github.com/stretchr/testify/require"
)

// ---- ingress ----

func newTestIngress(l queueLimits) (*ingress, *uint64) {
	epoch := new(uint64)
	return newIngress(l, time.Now, func() uint64 { return *epoch }), epoch
}

func TestIngressBoundsAndLossEpoch(t *testing.T) {
	in, _ := newTestIngress(queueLimits{rawAUs: 3, bytes: 100, maxAU: 40})
	pkt := func(n int) *core.Packet { return &core.Packet{Payload: bytes.Repeat([]byte{1}, n)} }

	// count overflow: the incoming item is discarded, the loss epoch bumps, later items carry it
	for i := 0; i < 3; i++ {
		in.offer(1, pkt(10))
	}
	require.Zero(t, in.loss.Load())
	in.offer(1, pkt(10))
	require.Equal(t, uint64(1), in.loss.Load())
	n, b := in.queued()
	require.Equal(t, 3, n)
	require.Equal(t, 30, b, "the overflowing item was not retained")

	it, ok := in.pop()
	require.True(t, ok)
	require.Zero(t, it.loss)
	in.offer(1, pkt(10)) // room again
	for i := 0; i < 2; i++ {
		in.pop()
	}
	last, _ := in.pop()
	require.Equal(t, uint64(1), last.loss, "items after the overflow carry the new epoch")
	n, b = in.queued()
	require.Zero(t, n)
	require.Zero(t, b, "reservations are released on dequeue")

	// byte overflow and oversize are separate triggers (oversize is checked before any copy)
	in.offer(1, pkt(40))
	in.offer(1, pkt(40))
	require.Equal(t, uint64(1), in.loss.Load())
	in.offer(1, pkt(40)) // 120 > 100 bytes
	require.Equal(t, uint64(2), in.loss.Load())
	in.offer(1, pkt(41)) // > maxAU
	require.Equal(t, uint64(3), in.loss.Load())
	n, b = in.queued()
	require.Equal(t, 2, n)
	require.Equal(t, 80, b)
}

func TestIngressOwnsBytesAndStampsOnEntry(t *testing.T) {
	in, epoch := newTestIngress(defaultLimits())
	*epoch = 7
	buf := []byte{1, 2, 3, 4}
	in.offer(3, &core.Packet{Payload: buf})
	copy(buf, []byte{9, 9, 9, 9}) // the producer reuses its buffer after the callback returns
	it, _ := in.pop()
	require.Equal(t, []byte{1, 2, 3, 4}, it.payload)
	require.Equal(t, uint64(7), it.inputEpoch)
	require.Equal(t, uint64(3), it.srcEpoch)
	require.False(t, it.arrival.IsZero())

	in.stop()
	in.stop()
	in.offer(3, &core.Packet{Payload: buf}) // never blocks or panics after stop
	n, _ := in.queued()
	require.Zero(t, n)
}

// ---- presentation ----

func TestSetMfhdSeq(t *testing.T) {
	data, err := mediahls.BuildFragment(1, 0, []mediahls.Sample{{Data: []byte{1, 2, 3, 4}, Duration: 3000, Key: true}})
	require.NoError(t, err)
	orig := append([]byte(nil), data...)

	require.NoError(t, setMfhdSeq(data, 41))
	require.Equal(t, uint32(41), binary.BigEndian.Uint32(data[20:]))
	// only the four sequence bytes changed
	diff := 0
	for i := range data {
		if data[i] != orig[i] {
			diff++
			require.GreaterOrEqual(t, i, 20)
			require.Less(t, i, 24)
		}
	}
	require.LessOrEqual(t, diff, 4)
	require.NoError(t, setMfhdSeq(data, 41)) // already equal: no write needed

	// a moof that ends in stray bytes after its last complete child box is malformed
	stray := append([]byte(nil), data...)
	// shrink the trailing child so one byte is left over inside the moof
	moof := int(binary.BigEndian.Uint32(stray))
	traf := bytes.LastIndex(stray[:moof], []byte("traf")) - 4
	binary.BigEndian.PutUint32(stray[traf:], binary.BigEndian.Uint32(stray[traf:])-1)
	require.Error(t, setMfhdSeq(stray, 1), "one byte after the final complete box")

	bad := map[string][]byte{
		"short":    data[:10],
		"not moof": append([]byte{0, 0, 0, 16}, append([]byte("free"), make([]byte, 40)...)...),
		"moof too big": func() []byte {
			b := append([]byte(nil), data...)
			binary.BigEndian.PutUint32(b, uint32(len(b)+1))
			return b
		}(),
		"mfhd version":  func() []byte { b := append([]byte(nil), data...); b[16] = 1; return b }(),
		"child too big": func() []byte { b := append([]byte(nil), data...); binary.BigEndian.PutUint32(b[8:], 4000); return b }(),
		"no mfhd":       func() []byte { b := append([]byte(nil), data...); copy(b[12:16], "free"); return b }(),
	}
	for name, b := range bad {
		require.Error(t, setMfhdSeq(b, 1), name)
	}
}

func TestPublicationLinearizationPoint(t *testing.T) {
	e := newFakeEnv(t, testConfig(), nil)
	e.readyOnAttach()
	done := make(chan resp, 1)
	go func() { done <- e.get("/frontdoor.m3u8") }()
	f := e.feeder(loadFixture(t, "hevc_main.h265", true))
	_ = f

	a := e.a
	a.mu.Lock()
	att := a.run.att
	st, _ := att.src.State()
	w := &worker{a: a, att: att, in: att.in, src: att.src, srcEpoch: st.Epoch, srcReady: true}
	it := item{inputEpoch: a.inputEpoch.Load(), loss: att.in.loss.Load()}
	require.True(t, w.currentLocked(it))

	a.inputEpoch.Add(1)
	require.False(t, w.currentLocked(it), "an input fence supersedes in-flight work")
	it.inputEpoch = a.inputEpoch.Load()
	require.True(t, w.currentLocked(it))

	att.in.loss.Add(1)
	require.False(t, w.currentLocked(it), "a local loss supersedes in-flight work")
	it.loss = att.in.loss.Load()
	require.True(t, w.currentLocked(it))

	w.srcEpoch++
	require.False(t, w.currentLocked(it), "a source change supersedes in-flight work")
	w.srcEpoch--
	require.True(t, w.currentLocked(it))

	a.tearing = true
	require.False(t, w.currentLocked(it))
	a.tearing = false
	a.mu.Unlock()

	e.svc.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waiter not released by Close")
	}
}

func TestFragmentSequenceAndGenerationContinuity(t *testing.T) {
	fx := loadFixture(t, "hevc_main.h265", true)
	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.readyOnAttach()
	require.NoError(t, e.svc.Start())
	f := e.feeder(fx)
	f.pump(10)
	e.waitState(stateLive)

	lastSeq := uint32(0)
	for _, u := range playlistURIs(string(e.get("/frontdoor.m3u8").body)) {
		if strings.HasSuffix(u, ".m4s") {
			lastSeq = max(lastSeq, binary.BigEndian.Uint32(e.get("/" + u).body[20:]))
		}
	}
	require.NotZero(t, lastSeq)

	f.epoch = f.src.set(srcReady, h265Codec()) // physical replacement with identical codec and parameters
	f.i += 10 - f.i%10
	f.pump(12)
	e.waitFor("second generation", func() bool { return e.snap().Generation >= 2 })
	e.waitState(stateLive)

	pl := string(e.get("/frontdoor.m3u8").body)
	var prev uint32
	n := 0
	for _, l := range bytes.Split([]byte(pl), []byte("\n")) {
		s := string(l)
		if len(s) == 0 || s[0] == '#' || !strings.HasSuffix(s, ".m4s") {
			continue
		}
		data := e.get("/" + s).body
		require.NotEmpty(t, data)
		seq := binary.BigEndian.Uint32(data[20:])
		if prev != 0 {
			require.Equal(t, prev+1, seq, "mfhd sequence is the alias counter, contiguous")
		}
		prev = seq
		n++
	}
	require.GreaterOrEqual(t, n, 3)
	require.Greater(t, prev, lastSeq, "the sequence continues across the source change, never restarts")
	require.Contains(t, pl, "tok-2/init.mp4", "the new source runs in a new generation")
	require.Contains(t, pl, "#EXT-X-DISCONTINUITY")
}
