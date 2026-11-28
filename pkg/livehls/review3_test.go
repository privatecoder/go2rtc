package livehls

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func nalsOf(t *testing.T, au []byte) [][]byte {
	t.Helper()
	nals, err := SplitAU(au)
	require.NoError(t, err)
	return nals
}

// splitKey returns the parameter set NALs and the VCL/other NALs of an HEVC key AU.
func splitKey(t *testing.T, au []byte) (vps, sps, pps []byte, rest [][]byte) {
	t.Helper()
	for _, n := range nalsOf(t, au) {
		switch (n[0] >> 1) & 0x3f {
		case hevcVPS:
			vps = n
		case hevcSPS:
			sps = n
		case hevcPPS:
			pps = n
		default:
			rest = append(rest, n)
		}
	}
	require.NotNil(t, vps)
	require.NotNil(t, sps)
	require.NotNil(t, pps)
	return
}

// ---- stage 1 ----

func TestPPSChangeWithinPictureRejected(t *testing.T) {
	// HEVC IDR: first slice PPS 0, continuation of the same IDR type with PPS 1
	_, err := PrepareSampleInfo(CodecHEVC, avcc(mkHEVCSlice(19, 0, true), mkHEVCSlice(19, 1, false)))
	require.ErrorIs(t, err, ErrBadAU)
	// AVC IDR likewise
	_, err = PrepareSampleInfo(CodecH264, avcc(mkAVCSlice(5, 0, true, 7), mkAVCSlice(5, 1, false, 7)))
	require.ErrorIs(t, err, ErrBadAU)

	// the genuine multi-slice positives keep one PPS
	info, err := PrepareSampleInfo(CodecHEVC, avcc(mkHEVCSlice(19, 1, true), mkHEVCSlice(19, 1, false)))
	require.NoError(t, err)
	require.Equal(t, []uint32{1}, info.SlicePPS)
	info, err = PrepareSampleInfo(CodecH264, avcc(mkAVCSlice(5, 3, true, 7), mkAVCSlice(5, 3, false, 7)))
	require.NoError(t, err)
	require.Equal(t, []uint32{3}, info.SlicePPS)
}

func TestSingleSubLayerNestingFlagRequired(t *testing.T) {
	ptl := mainPTL(93)

	// SPS alone: one sub-layer without nesting is invalid even with a matching VPS
	spec := defaultHEVCSPS()
	spec.nested = false
	_, err := ParseHEVCSPS(mkHEVCSPS(spec))
	require.ErrorIs(t, err, ErrParse)

	// VPS alone
	_, err = ParseHEVCVPS(mkHEVCVPSx(0, ptl, 0, false, nil, nil))
	require.ErrorIs(t, err, ErrParse)

	// each isolated through NewConfig, the other parameter set being valid
	ps := ParamSets{VPS: [][]byte{mkHEVCVPSx(0, ptl, 0, false, nil, nil)}, SPS: [][]byte{mkHEVCSPS(defaultHEVCSPS())}, PPS: [][]byte{mkHEVCPPS(0, 0)}}
	_, err = NewConfig(CodecHEVC, ps)
	require.ErrorIs(t, err, ErrParse)
	ps = ParamSets{VPS: [][]byte{mkHEVCVPS(0, ptl)}, SPS: [][]byte{mkHEVCSPS(spec)}, PPS: [][]byte{mkHEVCPPS(0, 0)}}
	_, err = NewConfig(CodecHEVC, ps)
	require.ErrorIs(t, err, ErrParse)

	// multi-layer streams may clear the flag
	sub := func(n int) ([]bool, []bool) { return make([]bool, n), make([]bool, n) }
	p, l := sub(1)
	vps := mkHEVCVPSx(0, ptl, 1, false, p, l)
	multi := defaultHEVCSPS()
	multi.maxSub, multi.nested = 1, false
	multi.subProf, multi.subLev = sub(1)
	_, err = NewConfig(CodecHEVC, ParamSets{VPS: [][]byte{vps}, SPS: [][]byte{mkHEVCSPS(multi)}, PPS: [][]byte{mkHEVCPPS(0, 0)}})
	require.NoError(t, err)
}

// A signed 32-bit accumulation would wrap the payload type to 3 (a filler
// message) and accept an oversized length; both need more than 2^31.
func TestSEISigned32BitBoundary(t *testing.T) {
	ff := func(n int) []byte { return bytes.Repeat([]byte{0xFF}, n) }

	// type = 255*16843009 + 4 = 2^32 + 3: a 32-bit wrap would read 3 (filler)
	rbsp := bytes.Join([][]byte{ff(16843009), {4}, {0}, {0x80}}, nil)
	filler, err := seiHasFiller(rbsp)
	require.NoError(t, err)
	require.False(t, filler, "payload type 2^32+3 is not filler payload")

	// size = 255*8421506 = 2147484030 > MaxInt32: must be rejected, not wrapped negative
	rbsp = bytes.Join([][]byte{{5}, ff(8421506), {0}, {0x80}}, nil)
	_, err = seiHasFiller(rbsp)
	require.ErrorIs(t, err, ErrBadAU)
}

func TestAVCSerializedMaxPPSCount(t *testing.T) {
	sps := avcSPSList(1)
	c, err := NewConfig(CodecH264, ParamSets{SPS: sps, PPS: avcPPSList(255)})
	require.NoError(t, err)
	// header 6 bytes, SPS length 2 bytes + SPS, then the PPS count byte
	off := 6 + 2 + len(sps[0])
	require.Equal(t, byte(255), c.Record[off])
	require.Equal(t, byte(0xE0|1), c.Record[5])
}

// ---- stage 2 ----

// B1: an over-target GOP ends the generation; good segments on both sides.
func TestSegmenterOverTargetGOPStartsNewGeneration(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	keysAt := map[int]bool{0: true, 20: true, 70: true, 90: true, 110: true} // 1 s, 2.5 s, 1 s, 1 s
	var frames []frame
	for i := 0; i <= 110; i++ {
		au := non
		if keysAt[i] {
			au = key
		}
		frames = append(frames, frame{au, 1000 + uint32(i)*4500})
	}
	s := newSeg(CodecHEVC)
	w := mustWindow(WindowConfig{Alias: "frontdoor", Token: "tok", Target: 1})
	now := t0
	var outs []Output
	for _, o := range feed(t, s, frames) {
		now = now.Add(time.Second)
		require.True(t, w.Apply(o, now))
		outs = append(outs, o)
	}
	segs := segments(outs)
	require.Len(t, segs, 3)
	require.Equal(t, uint64(1), segs[0].Gen)
	require.Equal(t, uint64(2), segs[1].Gen)
	require.Equal(t, uint64(2), segs[2].Gen)
	require.Equal(t, 2, count[NewGeneration](outs)-0, "one start and one restart after the drop")
	require.Equal(t, 1, count[Dropped](outs))

	_, dts0, _ := parseFrag(t, segs[0].Data)
	_, dts1, _ := parseFrag(t, segs[1].Data)
	_, dts2, _ := parseFrag(t, segs[2].Data)
	require.Zero(t, dts0)
	require.Zero(t, dts1, "the new generation restarts at DTS 0 instead of carrying the discarded time")
	require.Equal(t, uint64(90000), dts2)
	require.Equal(t, uint32(1), segs[0].Seq)
	require.Equal(t, uint32(2), segs[1].Seq, "mfhd keeps increasing")

	pl := mustPlaylist(t, w, now)
	require.Contains(t, pl, "#EXT-X-DISCONTINUITY\n#EXT-X-MAP:URI=\"frontdoor/tok-2/init.mp4\"\n")
	require.Contains(t, pl, "#EXT-X-MAP:URI=\"frontdoor/tok-1/init.mp4\"\n")
	require.Contains(t, pl, "#EXT-X-MEDIA-SEQUENCE:0\n")
}

// B2: cached decoder configuration is cleared on source replacement and on an invalid in-band replacement.
func TestSegmenterCachedConfigInvalidation(t *testing.T) {
	keyA, nonA := keyNon(t, fixtures[0]) // Main
	keyB, _ := keyNon(t, fixtures[1])    // Main 10, also PPS 0
	bareB, err := PrepareSampleInfo(CodecHEVC, keyB)
	require.NoError(t, err)

	// source replaced: the bare key of the new source must not get the old init
	s := newSeg(CodecHEVC)
	feed(t, s, gopFrames(keyA, nonA, 10, 5, 0, 4500))
	s.Reset("source replaced")
	_, err = s.Push(bareB.Data, 10*4500)
	require.ErrorIs(t, err, ErrMissingParams)
	outs, err := s.Push(keyB, 11*4500)
	require.NoError(t, err)
	require.Len(t, outs, 1)
	ngB := outs[0].(NewGeneration)
	require.NotEmpty(t, ngB.Init)
	// and now the source is known again: bare keys work after a plain timing fault
	_, err = s.Push(nonA, 11*4500)
	require.NoError(t, err) // duplicate timestamp -> Dropped
	outs, err = s.Push(bareB.Data, 20*4500)
	require.NoError(t, err)
	require.IsType(t, NewGeneration{}, outs[len(outs)-1])

	// invalid in-band replacement: only an SPS of another stream, no VPS/PPS
	s = newSeg(CodecHEVC)
	feed(t, s, gopFrames(keyA, nonA, 10, 5, 0, 4500))
	_, spsB, _, _ := splitKey(t, keyB)
	_, _, _, restA := splitKey(t, keyA)
	broken := avcc(append([][]byte{spsB}, restA...)...)
	outs, err = s.Push(broken, 5*4500)
	require.Error(t, err)
	require.Equal(t, 1, count[Dropped](outs))
	bareA, err := PrepareSampleInfo(CodecHEVC, keyA)
	require.NoError(t, err)
	_, err = s.Push(bareA.Data, 6*4500)
	require.ErrorIs(t, err, ErrMissingParams, "the failed in-band replacement cleared the cache")
}

// B3: the GOP byte budget applies to opening keys and every sample, and is reported.
func TestSegmenterGOPBudgetEnforcement(t *testing.T) {
	key, non := keyNon(t, fixtures[0])

	// (1) an opening key above the budget is rejected visibly, no generation starts,
	// and two keys one second apart publish nothing
	s := mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxGOPBytes: 1})
	outs, err := s.Push(key, 0)
	require.NoError(t, err)
	require.Len(t, outs, 1)
	require.Equal(t, "gop exceeds byte budget", outs[0].(Dropped).Reason)
	outs, err = s.Push(key, 90000)
	require.NoError(t, err)
	require.Len(t, outs, 1)
	require.Zero(t, count[NewGeneration](outs))
	require.Zero(t, count[Segment](outs))

	// (2) an oversized AU while waiting is reported
	s = mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxAUBytes: 10})
	outs, err = s.Push(non, 0)
	require.NoError(t, err)
	require.Len(t, outs, 1)
	require.Equal(t, "access unit exceeds byte budget", outs[0].(Dropped).Reason)

	// (3) the charge is the memory actually held, not the length of the stripped data
	info, err := PrepareSampleInfo(CodecHEVC, key)
	require.NoError(t, err)
	s = newSeg(CodecHEVC)
	_, err = s.Push(key, 0)
	require.NoError(t, err)
	require.Equal(t, cap(s.pending.Data), s.held)
	require.Less(t, s.held, cap(info.Data), "held memory must be a right-sized copy, not the input-sized buffer")
	require.GreaterOrEqual(t, s.held, len(info.Data))
	_, err = s.Push(non, 4500)
	require.NoError(t, err)
	want := cap(s.samples[0].Data) + cap(s.pending.Data)
	require.Equal(t, want, s.held)

	// a budget that fits exactly one sample rejects the next one and restarts at the next key
	s = mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxGOPBytes: s.held - 1})
	outs, err = s.Push(key, 0)
	require.NoError(t, err)
	require.Equal(t, 1, count[NewGeneration](outs))
	outs, err = s.Push(non, 4500)
	require.NoError(t, err)
	require.Len(t, outs, 1)
	require.Equal(t, "gop exceeds byte budget", outs[0].(Dropped).Reason)
}

// Review: in-band parameter sets between complete key configurations.
func TestSegmenterInBandParameterSets(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	vps, sps, pps, rest := splitKey(t, key)
	_ = vps
	_ = sps

	run := func(t *testing.T) *Segmenter {
		s := newSeg(CodecHEVC)
		feed(t, s, gopFrames(key, non, 20, 5, 0, 4500))
		return s
	}

	t.Run("identical subset on a key keeps the healthy GOP", func(t *testing.T) {
		s := run(t)
		onlyPPS := avcc(append([][]byte{pps}, rest...)...)
		outs, err := s.Push(onlyPPS, 5*4500)
		require.NoError(t, err)
		require.Empty(t, outs, "no drop and no new generation")
		require.True(t, s.active)
		require.Equal(t, uint64(1), s.gen)
	})

	t.Run("identical subset on a non-key AU is fine", func(t *testing.T) {
		s := run(t)
		nonNALs := nalsOf(t, non)
		outs, err := s.Push(avcc(append([][]byte{pps}, nonNALs...)...), 5*4500)
		require.NoError(t, err)
		require.Empty(t, outs)
		require.True(t, s.active)
	})

	t.Run("changed set on a non-key AU drops the GOP and waits for a configured key", func(t *testing.T) {
		s := run(t)
		changed := append([]byte(nil), pps...)
		changed[len(changed)-1] ^= 0x01
		outs, err := s.Push(avcc(append([][]byte{changed}, nalsOf(t, non)...)...), 5*4500)
		require.NoError(t, err)
		require.Len(t, outs, 1)
		require.Contains(t, outs[0].(Dropped).Reason, "parameter sets changed")
		require.False(t, s.active)

		bare, err := PrepareSampleInfo(CodecHEVC, key)
		require.NoError(t, err)
		_, err = s.Push(bare.Data, 6*4500)
		require.ErrorIs(t, err, ErrMissingParams)
		outs, err = s.Push(key, 7*4500)
		require.NoError(t, err)
		require.Equal(t, uint64(2), outs[0].(NewGeneration).Gen)
	})
}

func TestSegmenterConstructorContract(t *testing.T) {
	bad := map[string]SegmenterConfig{
		"timescale":     {Codec: CodecHEVC, Timescale: 1000},
		"fractional":    {Codec: CodecHEVC, Target: 1500 * time.Millisecond},
		"sub second":    {Codec: CodecHEVC, Target: 500 * time.Millisecond},
		"negative":      {Codec: CodecHEVC, Target: -time.Second},
		"huge target":   {Codec: CodecHEVC, Target: 2 * time.Hour},
		"no codec":      {Target: time.Second},
		"unknown codec": {Codec: Codec(9)},
		"huge gap":      {Codec: CodecHEVC, MaxGap: 48 * time.Hour},
	}
	for name, cfg := range bad {
		if _, err := NewSegmenter(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	s, err := NewSegmenter(SegmenterConfig{Codec: CodecH264, Target: 2 * time.Second})
	require.NoError(t, err)
	require.Equal(t, uint64(180000), s.targetTicks)
	require.Equal(t, uint64(360000), s.maxGapTicks)
	require.True(t, errors.Is(func() error { _, e := NewSegmenter(SegmenterConfig{}); return e }(), ErrUnsupported))
}
