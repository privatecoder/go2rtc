package livehls

import (
	"bytes"
	"errors"
	"math"
	"strconv"
	"testing"
)

// ---- (1) avcC array limits ----

func avcSPSList(n int) [][]byte {
	var out [][]byte
	for i := 0; i < n; i++ {
		s := defaultAVCSPS()
		s.id = uint64(i)
		out = append(out, mkAVCSPS(s))
	}
	return out
}

func avcPPSList(n int) [][]byte {
	var out [][]byte
	for i := 0; i < n; i++ {
		out = append(out, mkAVCPPS(uint64(i), 0))
	}
	return out
}

func TestAVCArrayLimits(t *testing.T) {
	pps0 := avcPPSList(1)
	// SPS: 31 is the maximum (5-bit count), 32 distinct ones are rejected
	c, err := NewConfig(CodecH264, ParamSets{SPS: avcSPSList(31), PPS: pps0})
	if err != nil || c.Record[5] != 0xE0|31 {
		t.Errorf("31 SPS: %v", err)
	}
	if _, err := NewConfig(CodecH264, ParamSets{SPS: avcSPSList(32), PPS: pps0}); !errors.Is(err, ErrUnsupported) {
		t.Errorf("32 SPS: %v", err)
	}
	// a repeat at the maximum is merged, not counted twice
	twice := append(avcSPSList(31), avcSPSList(31)...)
	if _, err := NewConfig(CodecH264, ParamSets{SPS: twice, PPS: pps0}); err != nil {
		t.Errorf("31 SPS repeated: %v", err)
	}
	// PPS: 255 maximum (8-bit count), 256 distinct are rejected
	sps0 := avcSPSList(1)
	c, err = NewConfig(CodecH264, ParamSets{SPS: sps0, PPS: avcPPSList(255)})
	if err != nil || len(c.pps) != 255 {
		t.Errorf("255 PPS: %v", err)
	}
	if _, err := NewConfig(CodecH264, ParamSets{SPS: sps0, PPS: avcPPSList(256)}); !errors.Is(err, ErrUnsupported) {
		t.Errorf("256 PPS: %v", err)
	}
	twicePPS := append(avcPPSList(255), avcPPSList(255)...)
	if _, err := NewConfig(CodecH264, ParamSets{SPS: sps0, PPS: twicePPS}); err != nil {
		t.Errorf("255 PPS repeated: %v", err)
	}
}

// ---- (2) random access determined by the first VCL ----

func vclNALs(t *testing.T, au []byte, codec Codec) (out [][]byte) {
	t.Helper()
	nals, err := SplitAU(au)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range nals {
		if isVCL(codec, n) {
			out = append(out, n)
		}
	}
	return
}

func TestKeyIndependenceFromFirstVCL(t *testing.T) {
	for _, f := range []fixture{fixtures[3], fixtures[4]} {
		t.Run(f.name, func(t *testing.T) {
			aus := loadAUs(t, f.codec, f.name)
			idr := vclNALs(t, aus[0], f.codec)
			p := vclNALs(t, aus[1], f.codec)
			if len(idr) < 2 || len(p) < 2 {
				t.Fatalf("fixture is not multi-slice: %d/%d", len(idr), len(p))
			}
			// first slice of a P picture + IDR continuation slice
			if _, err := PrepareSampleInfo(f.codec, avcc(p[0], idr[1])); !errors.Is(err, ErrBadAU) {
				t.Errorf("P first + IDR continuation: %v", err)
			}
			// IDR first slice + P continuation slice
			if _, err := PrepareSampleInfo(f.codec, avcc(idr[0], p[1])); !errors.Is(err, ErrBadAU) {
				t.Errorf("IDR first + P continuation: %v", err)
			}
			// two pictures in one key AU
			if _, err := PrepareSampleInfo(f.codec, avcc(idr[0], idr[0])); !errors.Is(err, ErrBadAU) {
				t.Errorf("second picture: %v", err)
			}
			// the genuine multi-slice IDR stays valid
			if info, err := PrepareSampleInfo(f.codec, avcc(idr...)); err != nil || !info.Key {
				t.Errorf("genuine IDR: %v", err)
			}
		})
	}

	// HEVC: a single IDR type is fine, a 19/20 mixture within one picture is not
	if info, err := PrepareSampleInfo(CodecHEVC, avcc(mkHEVCSlice(20, 0, true), mkHEVCSlice(20, 0, false))); err != nil || !info.Key {
		t.Errorf("20+20: %v", err)
	}
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(mkHEVCSlice(19, 0, true), mkHEVCSlice(20, 0, false))); !errors.Is(err, ErrBadAU) {
		t.Errorf("19+20: %v", err)
	}
	// CRA first, IDR continuation
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(mkHEVCSlice(21, 0, true), mkHEVCSlice(19, 0, false))); !errors.Is(err, ErrBadAU) {
		t.Errorf("CRA + IDR: %v", err)
	}
	// P first, IDR continuation (hand-built)
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(mkHEVCSlice(1, 0, true), mkHEVCSlice(19, 0, false))); !errors.Is(err, ErrBadAU) {
		t.Errorf("P + IDR: %v", err)
	}
	if _, err := PrepareSampleInfo(CodecH264, avcc(mkAVCSlice(1, 0, true, 5), mkAVCSlice(5, 0, false, 7))); !errors.Is(err, ErrBadAU) {
		t.Errorf("avc P + IDR: %v", err)
	}

	// IDR header constraints
	hdr := mkHEVCSlice(19, 0, true)
	hdr[1] = 0x02 // nuh_temporal_id_plus1 = 2
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(hdr)); !errors.Is(err, ErrBadAU) {
		t.Errorf("HEVC IDR temporal id: %v", err)
	}
	hdr = mkHEVCSlice(19, 0, true)
	hdr2 := mkHEVCSlice(19, 0, false)
	hdr2[1] = 0x02
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(hdr, hdr2)); !errors.Is(err, ErrBadAU) {
		t.Errorf("HEVC IDR continuation temporal id: %v", err)
	}
	a := mkAVCSlice(5, 0, true, 7)
	a[0] &^= 0x60 // nal_ref_idc = 0
	if _, err := PrepareSampleInfo(CodecH264, avcc(a)); !errors.Is(err, ErrBadAU) {
		t.Errorf("AVC IDR nal_ref_idc 0: %v", err)
	}
	a2 := mkAVCSlice(5, 0, false, 7)
	a2[0] &^= 0x60
	if _, err := PrepareSampleInfo(CodecH264, avcc(mkAVCSlice(5, 0, true, 7), a2)); !errors.Is(err, ErrBadAU) {
		t.Errorf("AVC IDR continuation nal_ref_idc 0: %v", err)
	}
	// non-IDR slices may use temporal id 2 / nal_ref_idc 0
	p := mkHEVCSlice(1, 0, true)
	p[1] = 0x02
	if info, err := PrepareSampleInfo(CodecHEVC, avcc(p)); err != nil || info.Key {
		t.Errorf("non-IDR temporal id 2: %v", err)
	}
}

// ---- (3a) AVC level decoding (level 1b) ----

func TestAVCLevel1b(t *testing.T) {
	mk := func(profile, level, cons byte, id uint64) []byte {
		s := defaultAVCSPS()
		s.profile, s.level, s.cons, s.id = profile, level, cons, id
		return mkAVCSPS(s)
	}
	pps := [][]byte{mkAVCPPS(0, 0)}
	cases := []struct {
		name      string
		a, b      []byte
		level, cs byte
	}{
		{"high 1b + 1", mk(100, 9, 0, 0), mk(100, 10, 0, 1), 9, 0},
		{"high 1b + 1.1", mk(100, 9, 0, 0), mk(100, 11, 0, 1), 11, 0},
		{"high 1b + 1b", mk(100, 9, 0, 0), mk(100, 9, 0, 1), 9, 0},
		{"main 1b + 1", mk(77, 11, 0x10, 0), mk(77, 10, 0, 1), 11, 0x10},
		{"main 1b + 1.1", mk(77, 11, 0x10, 0), mk(77, 11, 0, 1), 11, 0},
		{"main 1b + 1.2", mk(77, 11, 0x10, 0), mk(77, 12, 0, 1), 12, 0},
		{"baseline 1b + 1b", mk(66, 11, 0x10, 0), mk(66, 11, 0x10, 1), 11, 0x10},
	}
	for _, tc := range cases {
		for _, order := range [][][]byte{{tc.a, tc.b}, {tc.b, tc.a}} {
			c, err := NewConfig(CodecH264, ParamSets{SPS: order, PPS: pps})
			if err != nil {
				t.Errorf("%s: %v", tc.name, err)
				continue
			}
			if c.Record[3] != tc.level || c.Record[2]&0x10 != tc.cs {
				t.Errorf("%s: level %d compat %02x, want %d / %02x", tc.name, c.Record[3], c.Record[2], tc.level, tc.cs)
			}
		}
	}
	// a single 1b SPS is written back unchanged
	c, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{mk(77, 11, 0x10, 0)}, PPS: pps})
	if err != nil || c.Record[3] != 11 || c.Record[2] != 0x10 {
		t.Errorf("single main 1b: %v %x", err, c.Record[:4])
	}
}

// ---- (3b) HEVC temporal layers against the VPS ----

func TestHEVCTemporalLayersAgainstVPS(t *testing.T) {
	sub := func(n int) ([]bool, []bool) { return make([]bool, n), make([]bool, n) }
	vps := func(maxSub int, nested bool) []byte {
		p, l := sub(maxSub)
		return mkHEVCVPSx(0, mainPTL(93), maxSub, nested, p, l)
	}
	sps := func(id uint64, maxSub int, nested bool) []byte {
		s := defaultHEVCSPS()
		s.spsID, s.maxSub, s.nested = id, maxSub, nested
		s.subProf, s.subLev = sub(maxSub)
		return mkHEVCSPS(s)
	}
	pps := [][]byte{mkHEVCPPS(0, 0)}

	// SPS with more sub-layers than its VPS
	if _, err := NewConfig(CodecHEVC, ParamSets{VPS: [][]byte{vps(0, true)}, SPS: [][]byte{sps(0, 2, true)}, PPS: pps}); !errors.Is(err, ErrInconsistent) {
		t.Errorf("sub-layer excess: %v", err)
	}
	// VPS nesting 1 contradicts SPS nesting 0
	if _, err := NewConfig(CodecHEVC, ParamSets{VPS: [][]byte{vps(2, true)}, SPS: [][]byte{sps(0, 2, false)}, PPS: pps}); !errors.Is(err, ErrInconsistent) {
		t.Errorf("nesting contradiction: %v", err)
	}
	// layer count = max over SPS; VPS permits 3
	for _, order := range [][][]byte{{sps(0, 1, true), sps(1, 2, true)}, {sps(1, 2, true), sps(0, 1, true)}} {
		c, err := NewConfig(CodecHEVC, ParamSets{VPS: [][]byte{vps(2, true)}, SPS: order, PPS: [][]byte{mkHEVCPPS(0, 0)}})
		if err != nil {
			t.Fatal(err)
		}
		if got := c.Record[21]; got != 3<<3|1<<2|3 {
			t.Errorf("byte 21 = %02x", got)
		}
	}
	// nested = AND over SPS and VPS: VPS 0 allows both values
	c, err := NewConfig(CodecHEVC, ParamSets{VPS: [][]byte{vps(2, false)}, SPS: [][]byte{sps(0, 2, true)}, PPS: pps})
	if err != nil || c.Record[21] != 3<<3|0<<2|3 {
		t.Errorf("nested AND: %v %02x", err, c.Record[21])
	}
	c, err = NewConfig(CodecHEVC, ParamSets{VPS: [][]byte{vps(2, true)}, SPS: [][]byte{sps(0, 2, true), sps(1, 2, true)}, PPS: pps})
	if err != nil || c.Record[21] != 3<<3|1<<2|3 {
		t.Errorf("nested all: %v", err)
	}
}

// ---- (4) AVC profile support ----

func TestAVCProfileSupport(t *testing.T) {
	// literal lists, independent of the package's predicates
	high := map[uint8]bool{100: true, 110: true, 122: true, 244: true, 44: true, 83: true, 86: true,
		118: true, 128: true, 138: true, 139: true, 134: true, 135: true}
	plain := map[uint8]bool{66: true, 77: true, 88: true}
	for p := 0; p < 256; p++ {
		if h264HighProfile(uint8(p)) != high[uint8(p)] {
			t.Errorf("h264HighProfile(%d) = %v", p, !high[uint8(p)])
		}
		if h264SupportedProfile(uint8(p)) != (high[uint8(p)] || plain[uint8(p)]) {
			t.Errorf("h264SupportedProfile(%d)", p)
		}
	}
	for _, p := range []uint8{0, 1, 42, 99, 101, 144, 255} {
		s := defaultAVCSPS()
		s.profile = p
		nal := mkAVCSPS(s)
		if _, err := ParseH264SPS(nal); !errors.Is(err, ErrUnsupported) {
			t.Errorf("parse profile %d: %v", p, err)
		}
		if _, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{nal}, PPS: [][]byte{mkAVCPPS(0, 0)}}); !errors.Is(err, ErrUnsupported) {
			t.Errorf("config profile %d: %v", p, err)
		}
	}
	// plain profiles: no extension bytes; high profiles: 4 extension bytes
	for _, p := range []uint8{66, 77, 88, 100, 110, 122, 244, 44} {
		s := defaultAVCSPS()
		s.profile = p
		if p == 110 || p == 122 || p == 244 {
			s.chroma = 1
		}
		c, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{mkAVCSPS(s)}, PPS: [][]byte{mkAVCPPS(0, 0)}})
		if err != nil {
			t.Errorf("profile %d: %v", p, err)
			continue
		}
		ext := bytes.HasSuffix(c.Record, []byte{0xFD, 0xF8, 0xF8, 0})
		if ext != high[p] {
			t.Errorf("profile %d: extension present=%v", p, ext)
		}
	}
}

// ---- (5) SEI scanner ----

func TestSEIScanner(t *testing.T) {
	ff := func(n int) []byte { return bytes.Repeat([]byte{0xFF}, n) }
	cat3 := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	tests := []struct {
		name   string
		rbsp   []byte
		filler bool
		err    bool
	}{
		{"ordinary", []byte{5, 2, 1, 2, 0x80}, false, false},
		{"filler", []byte{3, 2, 0xFF, 0xFF, 0x80}, true, false},
		{"filler second", []byte{5, 1, 9, 3, 1, 0, 0x80}, true, false},
		{"filler via extended type", cat3(ff(1), []byte{0, 0}, []byte{0x80}), false, false}, // type 255, size 0
		{"empty", []byte{}, false, true},
		{"only trailing", []byte{0x80}, false, true},
		{"missing trailing", []byte{5, 1, 9}, false, true},
		{"garbage instead of trailing", []byte{5, 1, 9, 0x00}, false, true},
		{"truncated type", cat3([]byte{5, 1, 9}, ff(3)), false, true},
		{"truncated size", []byte{5}, false, true},
		{"truncated size continuation", cat3([]byte{5}, ff(2)), false, true},
		{"truncated payload", []byte{5, 4, 1, 2, 0x80}, false, true},
		{"size exactly to end then no trailing", []byte{5, 3, 1, 2, 3}, false, true},
		// size 255*20000 bytes exceeds the buffer; must not wrap or panic
		{"huge size", cat3([]byte{5}, ff(20000), []byte{1, 0x80}), false, true},
		// large type value is not 3 (not a filler)
		{"huge type", cat3(ff(5000), []byte{3, 1, 7, 0x80}), false, false},
	}
	for _, tt := range tests {
		got, err := seiHasFiller(tt.rbsp)
		if (err != nil) != tt.err || (err != nil && !errors.Is(err, ErrBadAU)) || got != tt.filler {
			t.Errorf("%s: filler=%v err=%v", tt.name, got, err)
		}
	}
	// through PrepareSampleInfo: empty HEVC / AVC SEI and unterminated SEI are rejected
	slice := mkAVCSlice(5, 0, true, 7)
	for name, sei := range map[string][]byte{
		"avc empty":        {0x06},
		"avc only 0x80":    {0x06, 0x80},
		"avc unterminated": {0x06, 5, 1, 9},
	} {
		if _, err := PrepareSampleInfo(CodecH264, avcc(sei, slice)); !errors.Is(err, ErrBadAU) {
			t.Errorf("%s: %v", name, err)
		}
	}
	hslice := mkHEVCSlice(19, 0, true)
	for name, sei := range map[string][]byte{
		"hevc empty":        {0x4E, 0x01},
		"hevc only 0x80":    {0x4E, 0x01, 0x80},
		"hevc unterminated": {0x4E, 0x01, 5, 1, 9},
	} {
		if _, err := PrepareSampleInfo(CodecHEVC, avcc(sei, hslice)); !errors.Is(err, ErrBadAU) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// ---- (6) 32-bit safe size arithmetic ----

func TestFragmentLayoutHostBoundary(t *testing.T) {
	moof := uint64(moofFixed + trunPerSamp) // n = 1
	hostRoom := uint64(math.MaxInt) - (moof + 8)
	mdatRoom := uint64(math.MaxUint32 - 8)
	okMax := min(hostRoom, mdatRoom)
	if strconv.IntSize == 32 && okMax != hostRoom {
		t.Fatalf("on 32-bit the host allocation limit must bind: %d vs %d", hostRoom, mdatRoom)
	}
	if m, err := fragmentLayout(1, okMax); err != nil || m != moof {
		t.Errorf("max total: %d %v", m, err)
	}
	if _, err := fragmentLayout(1, okMax+1); err == nil {
		t.Error("max total + 1 accepted")
	}
}

// ---- should: CheckKey binds the codec ----

func TestCheckKeyBindsCodec(t *testing.T) {
	hc, hps := fixtureConfig(t, fixtures[0])
	ac, aps := fixtureConfig(t, fixtures[2])
	_, _ = hps, aps
	hKey, _ := keyNon(t, fixtures[0])
	aKey, _ := keyNon(t, fixtures[2])
	hInfo, err := PrepareSampleInfo(CodecHEVC, hKey)
	if err != nil {
		t.Fatal(err)
	}
	aInfo, err := PrepareSampleInfo(CodecH264, aKey)
	if err != nil {
		t.Fatal(err)
	}
	if hInfo.Codec != CodecHEVC || aInfo.Codec != CodecH264 {
		t.Fatalf("codecs %v %v", hInfo.Codec, aInfo.Codec)
	}
	// both fixtures reference PPS 0: only the codec distinguishes them
	if len(hInfo.SlicePPS) != 1 || hInfo.SlicePPS[0] != 0 || len(aInfo.SlicePPS) != 1 || aInfo.SlicePPS[0] != 0 {
		t.Fatalf("PPS ids %v %v", hInfo.SlicePPS, aInfo.SlicePPS)
	}
	if err := hc.CheckKey(hInfo); err != nil {
		t.Error(err)
	}
	if err := ac.CheckKey(aInfo); err != nil {
		t.Error(err)
	}
	if err := hc.CheckKey(aInfo); !errors.Is(err, ErrInconsistent) {
		t.Errorf("HEVC config, AVC sample: %v", err)
	}
	if err := ac.CheckKey(hInfo); !errors.Is(err, ErrInconsistent) {
		t.Errorf("AVC config, HEVC sample: %v", err)
	}
}

// ---- should: fixture reader AU membership of prefix/suffix NAL units ----

func TestGroupAUsPrefixSuffix(t *testing.T) {
	check := func(name string, codec Codec, nals [][]byte, want [][][]byte) {
		t.Helper()
		got := groupAUs(codec, nals)
		if len(got) != len(want) {
			t.Fatalf("%s: %d AUs, want %d", name, len(got), len(want))
		}
		for i := range want {
			if !bytes.Equal(got[i], avcc(want[i]...)) {
				t.Errorf("%s: AU %d membership differs", name, i)
			}
		}
		for i, au := range got { // every grouped AU is also a valid sample
			if _, err := PrepareSampleInfo(codec, au); err != nil {
				t.Errorf("%s: AU %d: %v", name, i, err)
			}
		}
	}
	s1, s2, s3 := mkHEVCSlice(19, 0, true), mkHEVCSlice(1, 0, true), mkHEVCSlice(1, 0, true)
	pre := []byte{0x4E, 0x01, 5, 1, 9, 0x80} // type 39: prefix SEI
	suf := []byte{0x50, 0x01, 5, 1, 9, 0x80} // type 40: suffix SEI
	eos := []byte{0x48, 0x01}                // type 36
	check("hevc", CodecHEVC,
		[][]byte{s1, suf, eos, pre, s2, pre, s3},
		[][][]byte{{s1, suf, eos}, {pre, s2}, {pre, s3}})

	a1, a2 := mkAVCSlice(5, 0, true, 7), mkAVCSlice(1, 0, true, 5)
	filler := []byte{0x0C, 0xFF, 0x80}
	sei := []byte{0x06, 5, 1, 9, 0x80}
	check("avc", CodecH264,
		[][]byte{a1, filler, sei, a2, sei, a2},
		[][][]byte{{a1, filler}, {sei, a2}, {sei, a2}})
}
