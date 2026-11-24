package livehls

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// bareAU returns the key AU without its parameter sets.
func bareAU(t *testing.T, codec Codec, key []byte) []byte {
	t.Helper()
	info, err := PrepareSampleInfo(codec, key)
	require.NoError(t, err)
	return info.Data
}

// withChangedPPS returns the NAL units of au preceded by the PPS of the key AU
// altered (same id, different bytes): in-band evidence of a replacement.
func withChangedPPS(t *testing.T, key, au []byte) []byte {
	t.Helper()
	var changed []byte
	for _, n := range nalsOf(t, key) {
		if (n[0]>>1)&0x3f == hevcPPS {
			changed = append([]byte(nil), n...)
			changed[len(changed)-1] ^= 0x01
		}
	}
	require.NotNil(t, changed)
	return avcc(append([][]byte{changed}, nalsOf(t, au)...)...)
}

// Stage 2 fix 4, must 1: a known change of the in-band parameter sets
// invalidates the cached configuration whatever happens to the AU carrying it.
func TestSegmenterInvalidatesCacheOnEveryPathOfAChange(t *testing.T) {
	keyA, nonA := keyNon(t, fixtures[0]) // Main
	keyB, _ := keyNon(t, fixtures[1])    // Main 10, same PPS id 0
	bareB := bareAU(t, CodecHEVC, keyB)
	bareA := bareAU(t, CodecHEVC, keyA)

	started := func() *Segmenter {
		s := newSeg(CodecHEVC)
		feed(t, s, gopFrames(keyA, nonA, 10, 5, 100, 4500))
		return s
	}
	changedNonKey := withChangedPPS(t, keyA, nonA)

	t.Run("changed non-key AU on a duplicate timestamp", func(t *testing.T) {
		s := started()
		outs, err := s.Push(changedNonKey, 100+4*4500) // duplicate timestamp: dropped before it could be judged
		require.NoError(t, err)
		require.NotEmpty(t, outs)
		_, err = s.Push(bareB, 100+10*4500)
		require.ErrorIs(t, err, ErrMissingParams, "a bare key must not restart with the old init")
	})

	t.Run("changed non-key AU while waiting after a timing fault", func(t *testing.T) {
		s := started()
		_, err := s.Push(nonA, 100+4*4500) // duplicate timestamp: waiting for a key
		require.NoError(t, err)
		_, err = s.Push(changedNonKey, 100+8*4500) // ignored while waiting, but it is evidence of a change
		require.NoError(t, err)
		_, err = s.Push(bareB, 100+10*4500)
		require.ErrorIs(t, err, ErrMissingParams)
	})

	t.Run("replacement key rejected by the GOP budget", func(t *testing.T) {
		small, large := keyA, keyB
		if len(bareAU(t, CodecHEVC, small)) > len(bareAU(t, CodecHEVC, large)) {
			small, large = large, small
		}
		budget := len(bareAU(t, CodecHEVC, small))
		require.Less(t, budget, len(bareAU(t, CodecHEVC, large)), "fixtures must differ in size")
		s := mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxGOPBytes: budget})
		outs, err := s.Push(small, 0)
		require.NoError(t, err)
		require.Equal(t, 1, count[NewGeneration](outs))
		// a fully configured replacement that cannot be held
		outs, err = s.Push(large, 4500)
		require.NoError(t, err)
		require.GreaterOrEqual(t, count[Dropped](outs), 1)
		require.Equal(t, "gop exceeds byte budget", outs[len(outs)-1].(Dropped).Reason)
		require.Zero(t, count[NewGeneration](outs))
		// the old source's bare key must not be accepted with the old init
		_, err = s.Push(bareAU(t, CodecHEVC, small), 9000)
		require.ErrorIs(t, err, ErrMissingParams)
	})

	t.Run("damaged AU", func(t *testing.T) {
		s := started()
		_, err := s.Push([]byte{0, 0, 0, 9, 1}, 100+5*4500)
		require.Error(t, err)
		_, err = s.Push(bareA, 100+10*4500)
		require.ErrorIs(t, err, ErrMissingParams, "a damaged AU may hide a replacement")
	})

	t.Run("oversized AU", func(t *testing.T) {
		s := mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxAUBytes: len(keyA) + 10})
		feed(t, s, gopFrames(keyA, nonA, 10, 3, 100, 4500))
		// an oversized AU that also carries a changed parameter set (a rejected replacement)
		huge := avcc(append(nalsOf(t, withChangedPPS(t, keyA, nonA)), make([]byte, len(keyA)+100))...)
		outs, err := s.Push(huge, 100+3*4500)
		require.NoError(t, err)
		require.NotEmpty(t, outs)
		_, err = s.Push(bareA, 100+10*4500)
		require.ErrorIs(t, err, ErrMissingParams)
	})

	t.Run("identical repeats keep the cache", func(t *testing.T) {
		s := started()
		_, err := s.Push(nonA, 100+4*4500) // duplicate timestamp: waiting
		require.NoError(t, err)
		_, err = s.Push(keyA, 100+10*4500) // identical sets repeated: still the same source
		require.NoError(t, err)
		outs, err := s.Push(bareA, 100+20*4500)
		require.NoError(t, err)
		_ = outs
		require.True(t, s.hasCfg)
	})
}

// Stage 2 fix 4, should: one rejection per oversized key.
func TestSegmenterOversizedKeyReportsOnce(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	budget := 40000

	// a key far larger than the whole GOP budget (padded with an SEI)
	pad := make([]byte, 50000)
	sei := append([]byte{0x4E, 0x01, 5}, append(append(make([]byte, 0, 200), repeatFF(196)...), 20)...)
	sei = append(sei, pad[:50000]...)
	sei = append(sei, 0x80)
	var nals [][]byte
	for _, n := range nalsOf(t, key) {
		nals = append(nals, n)
		if (n[0]>>1)&0x3f == hevcPPS {
			nals = append(nals, sei)
		}
	}
	bigKey := avcc(nals...)
	info, err := PrepareSampleInfo(CodecHEVC, bigKey)
	require.NoError(t, err)
	require.Greater(t, len(info.Data), budget)

	s := mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxGOPBytes: budget, MaxAUBytes: 1 << 20})
	frames := gopFrames(key, non, 20, 21, 0, 4500)
	frames[20].au = bigKey // the key that would cut the segment is larger than the whole budget
	outs := feed(t, s, frames)
	require.Equal(t, 1, count[Segment](outs), "the valid cut is emitted")
	require.Equal(t, 1, count[Dropped](outs), "exactly one rejection for the oversized key")
}

func repeatFF(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = 0xFF
	}
	return b
}

// Stage 2 fix 4, nit: compaction only when needed.
func TestCompactOnlyWhenNeeded(t *testing.T) {
	exact := make([]byte, 10)
	require.Same(t, &exact[0], &compact(exact)[0], "an exact slice is kept")

	spare := make([]byte, 10, 100)
	spare[3] = 9
	c := compact(spare)
	require.Equal(t, spare, c)
	require.Equal(t, 10, cap(c))
	require.NotSame(t, &spare[0], &c[0])

	// a non-key AU ignored while waiting is not copied: nothing is retained
	key, non := keyNon(t, fixtures[0])
	s := newSeg(CodecHEVC)
	outs, err := s.Push(non, 1)
	require.NoError(t, err)
	require.Empty(t, outs)
	require.Zero(t, s.held)
	// the retained key is exactly sized
	_, err = s.Push(key, 2)
	require.NoError(t, err)
	require.Equal(t, cap(s.pending.Data), len(s.pending.Data))
	require.Equal(t, len(s.pending.Data), s.held)
}

// Stage 2 fix 4, must 2: deadlines of long segments must not overflow.
func TestWindowRetentionDoesNotOverflowForLongSegments(t *testing.T) {
	w := mustWindow(WindowConfig{Alias: "a", Token: "t", Target: 3600, Entries: 28})
	w.Apply(wgen(1, 10), t0)
	hour := uint64(3600 * 90000)
	var evictAt time.Time
	for i := 0; i < 29; i++ {
		now := t0.Add(time.Duration(i) * time.Hour)
		require.True(t, w.Apply(wseg(1, hour, 10), now))
		evictAt = now
	}
	require.Len(t, w.evicted, 1)
	// listed in a 28 h playlist: retained for its own hour plus 28 h = 29 h
	_, ok := w.Object("t-1/0.m4s", evictAt.Add(29*time.Hour-time.Second))
	require.True(t, ok, "must not expire at the instant of eviction (overflowed deadline)")
	_, ok = w.Object("t-1/0.m4s", evictAt.Add(29*time.Hour))
	require.False(t, ok)

	// the conversion itself
	require.Equal(t, 29*time.Hour, ticksToDuration(29*hour, 90000))
	require.Equal(t, 500*time.Millisecond, ticksToDuration(45000, 90000))
	require.Equal(t, maxDuration, ticksToDuration(^uint64(0), 90000), "saturates instead of wrapping")
	require.Equal(t, ^uint64(0), addTicks(^uint64(0), 5))
}

// Stage 2 fix 4, integration note: the candidate init stays private until init and media fit.
func TestWindowApplyFirstIsAllOrNothing(t *testing.T) {
	w := newTestWindow(3, 100)
	require.True(t, w.Apply(wgen(1, 10), t0))
	require.True(t, w.Apply(wseg(1, 90000, 90), t0)) // 100 bytes retained
	require.Equal(t, 100, w.totalBytes())

	ng := wgen(2, 71)
	require.False(t, w.ApplyFirst(ng, wseg(2, 90000, 5), t0.Add(time.Second)))
	require.Equal(t, 100, w.totalBytes(), "the refused init was never stored")
	_, ok := w.Object("tok-2/init.mp4", t0.Add(time.Second))
	require.False(t, ok)
	require.Equal(t, uint64(1), w.curGen, "the current generation did not change")

	// repeated init-only generations cannot accumulate
	for g := uint64(3); g < 20; g++ {
		require.False(t, w.ApplyFirst(wgen(g, 71), wseg(g, 90000, 5), t0.Add(time.Second)))
	}
	require.Equal(t, 100, w.totalBytes())
	require.Len(t, w.gens, 1)

	// a generation that fits is published together with its first segment
	big := newTestWindow(3, 1000)
	require.True(t, big.Apply(wgen(1, 10), t0))
	require.True(t, big.Apply(wseg(1, 90000, 90), t0))
	require.True(t, big.ApplyFirst(wgen(2, 71), wseg(2, 90000, 5), t0.Add(time.Second)))
	require.Contains(t, mustPlaylist(t, big, t0.Add(time.Second)), "tok-2/init.mp4")
	require.False(t, big.ApplyFirst(wgen(3, 10), wseg(9, 90000, 5), t0), "init and segment must belong together")
}
