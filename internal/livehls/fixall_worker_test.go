package livehls

import (
	"reflect"
	"testing"
	"time"

	mediahls "github.com/AlexxIT/go2rtc/pkg/livehls"
	"github.com/stretchr/testify/require"
)

// Fix-all item 7: the worker's own generation state, measured on a test-owned
// worker driven synchronously (no goroutine, no clock): at most one current
// mapping and one pending generation, whatever the number of local generations.
func TestWorkerGenerationStateStaysBoundedAcrossManyGenerations(t *testing.T) {
	fx := loadFixture(t, "h264_high.h264", false)
	var spsA []byte
	for _, n := range fx.nals[0] {
		if n[0]&0x1f == 7 {
			spsA = n
		}
	}
	require.NotNil(t, spsA)
	spsB := append([]byte(nil), spsA...)
	spsB[3]++
	withSPS := func(au [][]byte, sps []byte) []byte {
		var out [][]byte
		for _, n := range au {
			if n[0]&0x1f == 7 {
				n = sps
			}
			out = append(out, n)
		}
		return avccOf(out...)
	}

	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main"}
	e := newFakeEnv(t, cfg, nil)
	a := e.a

	seg, err := mediahls.NewSegmenter(mediahls.SegmenterConfig{
		Codec: mediahls.CodecH264, Target: a.targetDur(), MaxGap: 2 * a.targetDur(),
		MaxAUBytes: 4 << 20, MaxGOPBytes: 32 << 20,
	})
	require.NoError(t, err)
	w := &worker{a: a, seg: seg, srcReady: true}

	// the representation itself holds no per-generation collection
	wt := reflect.TypeOf(*w)
	for i := 0; i < wt.NumField(); i++ {
		switch wt.Field(i).Type.Kind() {
		case reflect.Map, reflect.Slice:
			if wt.Field(i).Name != "codec" {
				t.Errorf("worker field %s can grow with the number of generations", wt.Field(i).Name)
			}
		}
	}

	retained := func() int {
		n := 0
		if w.mapped {
			n++
		}
		if w.pend != nil {
			n++
		}
		return n
	}

	push := func(payload []byte, ts uint32) {
		outs, err := w.seg.Push(payload, ts)
		a.mu.Lock()
		a.applyOutputsLocked(w, outs, err, a.now())
		a.mu.Unlock()
		require.LessOrEqual(t, retained(), 2)
	}

	ts := uint32(90000)
	var lastLocal uint64
	locals := map[uint64]bool{}
	for g := 0; g < 8; g++ {
		sps := spsA
		if g%2 == 1 {
			sps = spsB
		}
		for k := 0; k < 30; k++ {
			push(withSPS(fx.nals[k%20], sps), ts)
			ts += 4500
			if w.mapped {
				locals[w.mapLocal] = true
				require.GreaterOrEqual(t, w.mapLocal, lastLocal, "mapped local generations never go backwards")
				lastLocal = w.mapLocal
				a.mu.Lock()
				require.Equal(t, a.pubGen, w.mapPub, "the mapping is the latest public generation")
				a.mu.Unlock()
			}
		}
	}
	push(withSPS(fx.nals[0], spsA), ts) // completes the last generation
	require.GreaterOrEqual(t, len(locals), 7, "the worker went through many local generations")

	a.mu.Lock()
	pubGen, pubSeq := a.pubGen, a.pubSeq
	a.mu.Unlock()
	require.GreaterOrEqual(t, pubGen, uint64(7))

	// an old local segment presented again without a new-generation announcement
	// is discarded: neither the public generation nor the sequence moves
	old := mediahls.Segment{Gen: w.mapLocal - 1, Data: moofOnly(), Duration: time.Second}
	a.mu.Lock()
	a.publishSegmentLocked(w, old, a.now())
	require.Equal(t, pubGen, a.pubGen)
	require.Equal(t, pubSeq, a.pubSeq)
	a.mu.Unlock()
	require.LessOrEqual(t, retained(), 2)

	// a reset or rejection releases the pending init
	w.pend = &pendingGen{local: 99, init: make([]byte, 1<<10)}
	w.fence("test")
	require.Nil(t, w.pend)
}

// moofOnly is a minimal valid moof with an mfhd (the layout publish rewrites).
func moofOnly() []byte {
	return []byte{
		0, 0, 0, 24, 'm', 'o', 'o', 'f',
		0, 0, 0, 16, 'm', 'f', 'h', 'd', 0, 0, 0, 0, 0, 0, 0, 1,
	}
}
