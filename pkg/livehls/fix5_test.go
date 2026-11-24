package livehls

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fix 5: Active tells whether a Push left usable video in an open generation.
func TestSegmenterActiveReflectsUsableVideo(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	s := newSeg(CodecHEVC)
	require.False(t, s.Active())

	_, err := s.Push(non, 100) // no key yet: ignored while waiting, no error
	require.NoError(t, err)
	require.False(t, s.Active(), "an ignored AU is not usable video")

	_, err = s.Push(key, 100+4500)
	require.NoError(t, err)
	require.True(t, s.Active())

	s.Reset("test")
	_, err = s.Push(non, 100+9000)
	require.NoError(t, err)
	require.False(t, s.Active(), "after a reset only a key AU reopens the generation")
}

// Fix 5: bytes promised by retired URLs are charged to the window's budget.
func TestWindowHeldBytesAreChargedOnAdmission(t *testing.T) {
	held := 0
	w := mustWindow(WindowConfig{
		Alias: "frontdoor", Token: "tok", Target: 1, Entries: 3, MaxBytes: 300,
		Held: func(time.Time) int { return held },
	})
	require.True(t, w.Apply(wgen(1, 28), t0))
	require.True(t, w.Apply(wseg(1, 90000, 100), t0)) // 128 retained

	held = 100
	require.False(t, w.Apply(wseg(1, 90000, 100), t0), "128 + 100 held + 100 exceeds 300")
	held = 0
	require.True(t, w.Apply(wseg(1, 90000, 100), t0))

	held = 250
	require.False(t, w.ApplyFirst(wgen(2, 28), wseg(2, 90000, 10), t0))
}

// Fix 5: an oversized key AU is refused before any parameter-set bookkeeping,
// and a truncated HEVC parameter-set header is a defined rejection.
func TestSegmenterOversizeBeforeIndexAndTruncatedPPSHeader(t *testing.T) {
	keyA, nonA := keyNon(t, fixtures[0]) // Main
	keyB, _ := keyNon(t, fixtures[1])    // Main 10, the same parameter set ids
	bareB := bareAU(t, CodecHEVC, keyB)

	// primed with a valid Main key (cached configuration), then a rejected AU:
	// a later bare Main 10 key must NOT silently reuse the stale Main config
	primed := func(maxAU int) *Segmenter {
		s := mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, Timescale: 90000, MaxAUBytes: maxAU})
		feed(t, s, gopFrames(keyA, nonA, 10, 5, 100, 4500))
		require.True(t, s.Active())
		return s
	}
	ts := uint32(100 + 10*4500)

	t.Run("oversized AU", func(t *testing.T) {
		s := primed(len(keyA) + 64)
		_, err := s.Push(make([]byte, len(keyA)+65), ts) // rejected before any NAL indexing
		require.NoError(t, err)
		require.False(t, s.Active())
		_, err = s.Push(bareB, ts+4500)
		require.ErrorIs(t, err, ErrMissingParams, "the cache did not survive the rejection")
	})

	t.Run("truncated parameter-set header", func(t *testing.T) {
		s := primed(0)
		// a one-byte PPS NAL: its type is known from the first byte alone
		require.NotPanics(t, func() { _, _ = s.Push(avcc([]byte{hevcPPS << 1}), ts) })
		_, err := s.Push(bareB, ts+4500)
		require.ErrorIs(t, err, ErrMissingParams, "the truncated header invalidated the cached configuration")
	})
}
