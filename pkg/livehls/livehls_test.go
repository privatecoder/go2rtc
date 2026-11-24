package livehls

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
)

// ---- bit writer and hand-built bitstreams ----

type bw struct {
	b []byte
	n int // bits written
}

func (w *bw) bit(v uint64) {
	if w.n%8 == 0 {
		w.b = append(w.b, 0)
	}
	if v&1 != 0 {
		w.b[len(w.b)-1] |= 0x80 >> uint(w.n%8)
	}
	w.n++
}

func (w *bw) bits(v uint64, n int) {
	for i := n - 1; i >= 0; i-- {
		w.bit(v >> uint(i))
	}
}

func (w *bw) flag(v bool) {
	if v {
		w.bit(1)
	} else {
		w.bit(0)
	}
}

func (w *bw) ue(v uint64) {
	v++
	l := 0
	for x := v; x > 0; x >>= 1 {
		l++
	}
	w.bits(0, l-1)
	w.bits(v, l)
}

func (w *bw) se(v int64) {
	if v > 0 {
		w.ue(uint64(2*v - 1))
	} else {
		w.ue(uint64(-2 * v))
	}
}

// trailing writes rbsp_trailing_bits and returns the bytes.
func (w *bw) trailing() []byte {
	w.bit(1)
	for w.n%8 != 0 {
		w.bit(0)
	}
	return w.b
}

// escape inserts emulation prevention bytes.
func escape(b []byte) []byte {
	var out []byte
	zeros := 0
	for _, c := range b {
		if zeros >= 2 && c <= 3 {
			out = append(out, 3)
			zeros = 0
		}
		out = append(out, c)
		if c == 0 {
			zeros++
		} else {
			zeros = 0
		}
	}
	return out
}

func mkNAL(hdr []byte, rbsp []byte) []byte {
	return append(append([]byte(nil), hdr...), escape(rbsp)...)
}

func writePTL(w *bw, p PTL, maxSub int, subProf, subLev []bool) {
	w.bits(uint64(p.ProfileSpace), 2)
	w.bits(uint64(p.Tier), 1)
	w.bits(uint64(p.ProfileIDC), 5)
	w.bits(uint64(p.Compatibility), 32)
	w.bits(p.Constraints, 48)
	w.bits(uint64(p.LevelIDC), 8)
	for i := 0; i < maxSub; i++ {
		w.flag(subProf[i])
		w.flag(subLev[i])
	}
	if maxSub > 0 {
		for i := maxSub; i < 8; i++ {
			w.bits(0, 2)
		}
	}
	for i := 0; i < maxSub; i++ {
		if subProf[i] {
			w.bits(0x5A5A5A5A5A5, 44)
			w.bits(0x3C3C3C3C3C3, 44)
		}
		if subLev[i] {
			w.bits(0x5A, 8)
		}
	}
}

func mainPTL(level uint8) PTL {
	return PTL{ProfileIDC: 1, Compatibility: 0x60000000, Constraints: 0x900000000000, LevelIDC: level}
}

func mkHEVCVPS(id uint8, ptl PTL) []byte {
	return mkHEVCVPSx(id, ptl, 0, true, nil, nil)
}

func mkHEVCVPSx(id uint8, ptl PTL, maxSub int, nested bool, subProf, subLev []bool) []byte {
	w := &bw{}
	w.bits(uint64(id), 4)
	w.bits(3, 2) // base layer internal/available
	w.bits(0, 6) // vps_max_layers_minus1
	w.bits(uint64(maxSub), 3)
	w.flag(nested)
	w.bits(0xffff, 16)
	writePTL(w, ptl, maxSub, subProf, subLev)
	w.bit(1) // vps_sub_layer_ordering_info_present_flag
	return mkNAL([]byte{0x40, 0x01}, w.trailing())
}

type hevcSPSSpec struct {
	vpsID    uint8
	maxSub   int
	nested   bool
	ptl      PTL
	subProf  []bool
	subLev   []bool
	spsID    uint64
	chroma   uint64
	sep      bool
	w, h     uint64
	crop     *[4]uint64 // left, right, top, bottom
	bdl, bdc uint64     // minus8 values
}

func defaultHEVCSPS() hevcSPSSpec {
	return hevcSPSSpec{ptl: mainPTL(93), chroma: 1, w: 640, h: 480, nested: true}
}

func mkHEVCSPS(s hevcSPSSpec) []byte {
	w := &bw{}
	w.bits(uint64(s.vpsID), 4)
	w.bits(uint64(s.maxSub), 3)
	w.flag(s.nested)
	writePTL(w, s.ptl, s.maxSub, s.subProf, s.subLev)
	w.ue(s.spsID)
	w.ue(s.chroma)
	if s.chroma == 3 {
		w.flag(s.sep)
	}
	w.ue(s.w)
	w.ue(s.h)
	if s.crop != nil {
		w.bit(1)
		for _, c := range s.crop {
			w.ue(c)
		}
	} else {
		w.bit(0)
	}
	w.ue(s.bdl)
	w.ue(s.bdc)
	w.ue(4) // log2_max_pic_order_cnt_lsb_minus4
	return mkNAL([]byte{0x42, 0x01}, w.trailing())
}

func mkHEVCPPS(id, spsID uint64) []byte {
	w := &bw{}
	w.ue(id)
	w.ue(spsID)
	w.bits(0, 2) // dependent_slice_segments_enabled, output_flag_present
	w.bits(0, 3) // num_extra_slice_header_bits
	w.bits(0, 2) // sign_data_hiding, cabac_init_present
	w.ue(0)
	w.ue(0)
	w.se(0)
	w.bits(0, 2) // constrained_intra, transform_skip
	w.bit(0)     // cu_qp_delta_enabled
	w.se(0)
	w.se(0)
	w.bits(0, 4)
	w.bits(0, 2) // tiles, entropy sync
	return mkNAL([]byte{0x44, 0x01}, w.trailing())
}

func mkHEVCSlice(typ byte, ppsID uint64, first bool) []byte {
	w := &bw{}
	w.flag(first)
	if typ >= 16 && typ <= 23 {
		w.bit(0)
	}
	w.ue(ppsID)
	w.bits(0xAA, 8)
	return mkNAL([]byte{typ << 1, 0x01}, w.b)
}

type avcSPSSpec struct {
	profile, cons, level byte
	id                   uint64
	chroma               uint64
	sep                  bool
	bdl, bdc             uint64
	scaling              func(*bw)
	frameMbsOnly         bool
	wMbs, hMap           uint64
	crop                 *[4]uint64
	poc1                 bool
}

func defaultAVCSPS() avcSPSSpec {
	return avcSPSSpec{profile: 100, level: 30, chroma: 1, frameMbsOnly: true, wMbs: 39, hMap: 29}
}

func mkAVCSPS(s avcSPSSpec) []byte {
	w := &bw{}
	w.bits(uint64(s.profile), 8)
	w.bits(uint64(s.cons), 8)
	w.bits(uint64(s.level), 8)
	w.ue(s.id)
	if h264HighProfile(s.profile) {
		w.ue(s.chroma)
		if s.chroma == 3 {
			w.flag(s.sep)
		}
		w.ue(s.bdl)
		w.ue(s.bdc)
		w.bit(0) // qpprime
		if s.scaling != nil {
			w.bit(1)
			s.scaling(w)
		} else {
			w.bit(0)
		}
	}
	w.ue(0) // log2_max_frame_num_minus4
	if s.poc1 {
		w.ue(1)
		w.bit(1)
		w.se(-3)
		w.se(2)
		w.ue(2)
		w.se(1)
		w.se(-1)
	} else {
		w.ue(0)
		w.ue(0)
	}
	w.ue(4) // max_num_ref_frames
	w.bit(0)
	w.ue(s.wMbs)
	w.ue(s.hMap)
	w.flag(s.frameMbsOnly)
	if !s.frameMbsOnly {
		w.bit(1)
	}
	w.bit(1) // direct_8x8
	if s.crop != nil {
		w.bit(1)
		for _, c := range s.crop {
			w.ue(c)
		}
	} else {
		w.bit(0)
	}
	w.bit(0) // vui
	return mkNAL([]byte{0x67}, w.trailing())
}

func mkAVCPPS(id, spsID uint64) []byte {
	w := &bw{}
	w.ue(id)
	w.ue(spsID)
	w.bits(0, 2)
	w.ue(0)
	w.ue(0)
	w.ue(0)
	w.bit(0)
	w.bits(0, 2)
	w.se(0)
	w.se(0)
	w.se(0)
	w.bit(1)
	w.bits(0, 2)
	return mkNAL([]byte{0x68}, w.trailing())
}

func mkAVCSlice(typ byte, ppsID uint64, first bool, sliceType uint64) []byte {
	w := &bw{}
	if first {
		w.ue(0)
	} else {
		w.ue(5)
	}
	w.ue(sliceType)
	w.ue(ppsID)
	w.bits(0xAA, 8)
	return mkNAL([]byte{0x60 | typ}, w.b)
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

func avcc(nals ...[]byte) []byte {
	var out []byte
	for _, n := range nals {
		out = binary.BigEndian.AppendUint32(out, uint32(len(n)))
		out = append(out, n...)
	}
	return out
}

func isVCL(codec Codec, n []byte) bool {
	if codec == CodecHEVC {
		return (n[0]>>1)&0x3f <= 31
	}
	tt := n[0] & 0x1f
	return tt >= 1 && tt <= 5
}

func startsPicture(codec Codec, n []byte) bool {
	if codec == CodecHEVC {
		return n[2]&0x80 != 0 // first_slice_segment_in_pic_flag
	}
	return n[1]&0x80 != 0 // first_mb_in_slice == 0 (ue '1')
}

// followsVCL reports whether a non-VCL NAL unit belongs to the picture whose
// VCL NAL units precede it (HEVC end of sequence/bitstream, filler data and
// suffix SEI 40; H.264 end of sequence/stream and filler). Everything else,
// including HEVC prefix SEI 39, starts the next AU.
func followsVCL(codec Codec, n []byte) bool {
	if codec == CodecHEVC {
		switch (n[0] >> 1) & 0x3f {
		case 36, 37, 38, 40:
			return true
		}
		return false
	}
	typ := n[0] & 0x1f
	return typ >= 10 && typ <= 12
}

// groupAUs groups NAL units into access units: a new picture starts at a VCL
// NAL with first_slice_segment_in_pic_flag / first_mb_in_slice == 0 together
// with the non-VCL NAL units that precede it.
func groupAUs(codec Codec, nals [][]byte) [][]byte {
	var aus [][]byte
	var cur [][]byte
	hasVCL := false
	flush := func() {
		if len(cur) > 0 {
			aus = append(aus, avcc(cur...))
		}
		cur, hasVCL = nil, false
	}
	for _, n := range nals {
		if isVCL(codec, n) {
			if hasVCL && startsPicture(codec, n) {
				flush()
			}
			hasVCL = true
		} else if hasVCL && !followsVCL(codec, n) {
			flush()
		}
		cur = append(cur, n)
	}
	flush()
	return aus
}

// loadAUs reads a fixture and returns AVCC access units.
func loadAUs(t *testing.T, codec Codec, name string) [][]byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return groupAUs(codec, splitAnnexB(t, raw))
}

type fixture struct {
	name   string
	codec  Codec
	w, h   uint32
	depth  uint8
	chroma uint8
	prof   uint8
	level  uint8
	slices bool
}

var fixtures = []fixture{
	{"hevc_main.h265", CodecHEVC, 322, 242, 8, 1, 1, 60, false},
	{"hevc_main10.h265", CodecHEVC, 322, 242, 10, 1, 2, 60, false},
	{"h264_high.h264", CodecH264, 322, 242, 8, 1, 100, 13, false},
	{"hevc_slices.h265", CodecHEVC, 322, 242, 8, 1, 1, 60, true},
	{"h264_slices.h264", CodecH264, 322, 242, 8, 1, 100, 13, true},
}

// collect returns the parameter sets of the first AU and all AUs of a fixture.
func collect(t *testing.T, f fixture) (ParamSets, [][]byte) {
	t.Helper()
	aus := loadAUs(t, f.codec, f.name)
	if len(aus) != 20 {
		t.Fatalf("%s: got %d AUs, want 20", f.name, len(aus))
	}
	info, err := PrepareSampleInfo(f.codec, aus[0])
	if err != nil {
		t.Fatal(err)
	}
	return info.Params, aus
}

func fixtureConfig(t *testing.T, f fixture) (Config, ParamSets) {
	t.Helper()
	ps, _ := collect(t, f)
	c, err := NewConfig(f.codec, ps)
	if err != nil {
		t.Fatal(err)
	}
	return c, ps
}

// ---- finding 7: parser branches (hand-built vectors) ----

func TestParseSPS(t *testing.T) {
	for _, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			ps, _ := collect(t, f)
			if len(ps.SPS) == 0 {
				t.Fatal("no SPS")
			}
			if f.codec == CodecHEVC {
				s, err := ParseHEVCSPS(ps.SPS[0])
				if err != nil {
					t.Fatal(err)
				}
				if s.Width != f.w || s.Height != f.h || s.CodedWidth != 328 || s.CodedHeight != 248 {
					t.Errorf("display %dx%d coded %dx%d", s.Width, s.Height, s.CodedWidth, s.CodedHeight)
				}
				if s.BitDepthLuma != f.depth || s.BitDepthChroma != f.depth || s.ChromaFormatIDC != f.chroma ||
					s.ProfileIDC != f.prof || s.LevelIDC != f.level {
					t.Errorf("%+v", s)
				}
			} else {
				s, err := ParseH264SPS(ps.SPS[0])
				if err != nil {
					t.Fatal(err)
				}
				if s.Width != f.w || s.Height != f.h || s.BitDepthLuma != f.depth || s.ChromaFormatIDC != f.chroma ||
					s.ProfileIDC != f.prof || s.LevelIDC != f.level || !s.FrameMbsOnly {
					t.Errorf("%+v", s)
				}
			}
		})
	}
}

func TestHEVCSPSVectorSubLayers(t *testing.T) {
	spec := defaultHEVCSPS()
	spec.vpsID, spec.maxSub, spec.nested = 5, 2, true
	spec.ptl = PTL{ProfileSpace: 0, Tier: 1, ProfileIDC: 2, Compatibility: 0x60000000, Constraints: 0xB00000000123, LevelIDC: 93}
	spec.subProf = []bool{true, false}
	spec.subLev = []bool{false, true}
	spec.spsID, spec.chroma = 3, 2
	spec.w, spec.h = 640, 480
	spec.crop = &[4]uint64{1, 2, 3, 4}
	spec.bdl, spec.bdc = 2, 4
	s, err := ParseHEVCSPS(mkHEVCSPS(spec))
	if err != nil {
		t.Fatal(err)
	}
	// 4:2:2: SubWidthC=2, SubHeightC=1 -> 640-2*(1+2)=634, 480-1*(3+4)=473
	if s.VPSID != 5 || s.MaxSubLayersMinus1 != 2 || !s.TemporalIDNesting || s.Tier != 1 || s.ProfileIDC != 2 ||
		s.Compatibility != 0x60000000 || s.Constraints != 0xB00000000123 || s.LevelIDC != 93 ||
		s.SPSID != 3 || s.ChromaFormatIDC != 2 || s.BitDepthLuma != 10 || s.BitDepthChroma != 12 ||
		s.Width != 634 || s.Height != 473 || s.CodedWidth != 640 || s.CodedHeight != 480 {
		t.Errorf("%+v", s)
	}
}

func TestHEVCSPSVectorSeparatePlaneAndCrop(t *testing.T) {
	spec := defaultHEVCSPS()
	spec.chroma, spec.sep, spec.w, spec.h = 3, true, 100, 60
	spec.crop = &[4]uint64{3, 4, 5, 6}
	s, err := ParseHEVCSPS(mkHEVCSPS(spec))
	if err != nil {
		t.Fatal(err)
	}
	// separate colour planes: crop units 1 -> 93x49
	if s.Width != 93 || s.Height != 49 || s.ChromaFormatIDC != 3 || !s.SeparateColour {
		t.Errorf("%+v", s)
	}
	spec.chroma, spec.sep, spec.w = 1, false, 100 // 4:2:0: 100 - 2*7 = 86, 60-2*11 = 38
	s, err = ParseHEVCSPS(mkHEVCSPS(spec))
	if err != nil || s.Width != 86 || s.Height != 38 {
		t.Errorf("%+v %v", s, err)
	}
	spec.crop = &[4]uint64{25, 25, 0, 0} // 2*50 >= 100
	if _, err := ParseHEVCSPS(mkHEVCSPS(spec)); !errors.Is(err, ErrDimensions) {
		t.Errorf("over-crop: %v", err)
	}
}

func TestH264SPSVectorScalingInterlaced(t *testing.T) {
	spec := defaultAVCSPS()
	spec.scaling = func(w *bw) {
		for i := 0; i < 8; i++ {
			switch i {
			case 0: // list ends early: delta_scale -8 -> nextScale 0
				w.bit(1)
				w.se(-8)
			case 1: // full 16 entries
				w.bit(1)
				for j := 0; j < 16; j++ {
					w.se(1)
				}
			case 6: // 64 entries list ends early
				w.bit(1)
				w.se(-8)
			default:
				w.bit(0)
			}
		}
	}
	spec.poc1 = true
	spec.frameMbsOnly = false
	spec.wMbs, spec.hMap = 39, 14 // 640 x (2*15*16 = 480)
	spec.crop = &[4]uint64{1, 2, 3, 1}
	s, err := ParseH264SPS(mkAVCSPS(spec))
	if err != nil {
		t.Fatal(err)
	}
	// interlaced 4:2:0: CropUnitX=2, CropUnitY=2*2=4 -> 640-2*3=634, 480-4*4=464
	if s.Width != 634 || s.Height != 464 || s.FrameMbsOnly || s.MaxNumRefFrames != 4 || s.ProfileIDC != 100 {
		t.Errorf("%+v", s)
	}

	spec.crop = &[4]uint64{40, 40, 0, 0} // 2*80 = 160 < 640 fine
	if _, err := ParseH264SPS(mkAVCSPS(spec)); err != nil {
		t.Error(err)
	}
	spec.wMbs = 9 // 160 wide: crop 160 >= 160
	if _, err := ParseH264SPS(mkAVCSPS(spec)); !errors.Is(err, ErrDimensions) {
		t.Errorf("over-crop: %v", err)
	}
}

func TestParseErrorsAndRanges(t *testing.T) {
	if _, err := ParseHEVCSPS([]byte{0x42, 0x01, 0x01}); !errors.Is(err, ErrParse) {
		t.Errorf("truncated HEVC SPS: %v", err)
	}
	if _, err := ParseH264SPS([]byte{0x67, 100, 0, 40, 0x80}); !errors.Is(err, ErrParse) {
		t.Errorf("truncated H.264 SPS: %v", err)
	}
	if _, err := ParseHEVCSPS([]byte{0x40, 0x01, 0, 0}); !errors.Is(err, ErrParse) {
		t.Errorf("wrong NAL type: %v", err)
	}
	// chroma_format_idc 257 must not wrap to 1 (4:2:0)
	spec := defaultHEVCSPS()
	spec.chroma = 257
	if _, err := ParseHEVCSPS(mkHEVCSPS(spec)); !errors.Is(err, ErrParse) {
		t.Errorf("hevc chroma 257: %v", err)
	}
	a := defaultAVCSPS()
	a.chroma = 257
	if _, err := ParseH264SPS(mkAVCSPS(a)); !errors.Is(err, ErrParse) {
		t.Errorf("avc chroma 257: %v", err)
	}
	// sps id 16 (HEVC) / 32 (AVC) out of range
	spec = defaultHEVCSPS()
	spec.spsID = 16
	if _, err := ParseHEVCSPS(mkHEVCSPS(spec)); !errors.Is(err, ErrParse) {
		t.Errorf("hevc sps id: %v", err)
	}
	a = defaultAVCSPS()
	a.id = 32
	if _, err := ParseH264SPS(mkAVCSPS(a)); !errors.Is(err, ErrParse) {
		t.Errorf("avc sps id: %v", err)
	}
	// HEVC width wrapped past 32 bit
	spec = defaultHEVCSPS()
	spec.w = 1<<32 + 640
	if _, err := ParseHEVCSPS(mkHEVCSPS(spec)); !errors.Is(err, ErrDimensions) {
		t.Errorf("hevc width: %v", err)
	}
	// AVC depth parse boundary: 6 parses, 7 does not
	a = defaultAVCSPS()
	a.bdl, a.bdc = 6, 6
	if _, err := ParseH264SPS(mkAVCSPS(a)); err != nil {
		t.Errorf("avc depth 6: %v", err)
	}
	a.bdl = 7
	if _, err := ParseH264SPS(mkAVCSPS(a)); !errors.Is(err, ErrParse) {
		t.Errorf("avc depth 7: %v", err)
	}
	// HEVC depth parse boundary: 8 parses, 9 does not
	spec = defaultHEVCSPS()
	spec.bdl = 9
	if _, err := ParseHEVCSPS(mkHEVCSPS(spec)); !errors.Is(err, ErrParse) {
		t.Errorf("hevc depth 9: %v", err)
	}
}

func TestExpGolombLimits(t *testing.T) {
	// 32 zeros, 1, 32 ones: largest accepted value 2^33-2
	r := newReader([]byte{0, 0, 0, 0, 0x80 | 0x7f, 0xff, 0xff, 0xff, 0x80})
	if v := r.ue(); r.err || v != 1<<33-2 {
		t.Errorf("v=%d err=%v", v, r.err)
	}
	// 33 zeros: rejected
	r = newReader([]byte{0, 0, 0, 0, 0x40, 0, 0, 0, 0, 0})
	if r.ue(); !r.err {
		t.Error("33 zeros accepted")
	}
	r = newReader([]byte{0, 0})
	if r.ue(); !r.err {
		t.Error("EOF accepted")
	}
}

func TestUnescape(t *testing.T) {
	tests := []struct{ in, want []byte }{
		{[]byte{0, 0, 3, 1}, []byte{0, 0, 1}},
		{[]byte{0, 0, 3}, []byte{0, 0}},
		{[]byte{0, 0, 3, 4}, []byte{0, 0, 3, 4}},
		{[]byte{0, 0, 3, 0, 0, 3, 2}, []byte{0, 0, 0, 0, 2}},
		{[]byte{1, 3, 0, 3}, []byte{1, 3, 0, 3}},
	}
	for _, tt := range tests {
		if got := unescape(tt.in); !bytes.Equal(got, tt.want) {
			t.Errorf("unescape(%x) = %x, want %x", tt.in, got, tt.want)
		}
	}
	for _, in := range [][]byte{{0, 0, 1}, {0, 0, 0, 2, 0, 0, 3, 7}, {0xAA, 0, 0, 0}} {
		if got := unescape(escape(in)); !bytes.Equal(got, in) {
			t.Errorf("roundtrip %x -> %x", in, got)
		}
	}
}

func TestSplitAU(t *testing.T) {
	nals, err := SplitAU(avcc([]byte{1, 2}, []byte{3}))
	if err != nil || len(nals) != 2 || !bytes.Equal(nals[0], []byte{1, 2}) {
		t.Fatalf("%v %v", nals, err)
	}
	for _, bad := range [][]byte{{0, 0, 0}, {0, 0, 0, 5, 1}, {0, 0, 0, 0}} {
		if _, err := SplitAU(bad); !errors.Is(err, ErrBadAU) {
			t.Errorf("SplitAU(%x): %v", bad, err)
		}
	}
}

// ---- configuration (findings 1, 2, 4, 8) ----

func be16(b []byte) int { return int(binary.BigEndian.Uint16(b)) }

func TestHEVCConfigFixtures(t *testing.T) {
	for _, f := range fixtures {
		if f.codec != CodecHEVC {
			continue
		}
		t.Run(f.name, func(t *testing.T) {
			c, ps := fixtureConfig(t, f)
			cfg := c.Record
			s, _ := ParseHEVCSPS(ps.SPS[0])
			if c.Codec != CodecHEVC || c.Width != f.w || c.Height != f.h {
				t.Errorf("config %v %dx%d", c.Codec, c.Width, c.Height)
			}
			if cfg[0] != 1 || cfg[1] != s.ProfileSpace<<6|s.Tier<<5|s.ProfileIDC ||
				binary.BigEndian.Uint32(cfg[2:]) != s.Compatibility || cfg[12] != s.LevelIDC {
				t.Errorf("header %x", cfg[:13])
			}
			var cons uint64
			for _, b := range cfg[6:12] {
				cons = cons<<8 | uint64(b)
			}
			if cons != s.Constraints {
				t.Errorf("constraints %x vs %x", cons, s.Constraints)
			}
			if cfg[13] != 0xF0 || cfg[14] != 0 || cfg[15] != 0xFC || cfg[16] != 0xFC|1 ||
				cfg[17] != 0xF8|(f.depth-8) || cfg[18] != 0xF8|(f.depth-8) || cfg[19] != 0 || cfg[20] != 0 {
				t.Errorf("fields %x", cfg[13:21])
			}
			if cfg[21]&0xC0 != 0 || (cfg[21]>>3)&7 != 1 || cfg[21]&3 != 3 || cfg[22] != 3 {
				t.Errorf("byte21 %02x arrays %d", cfg[21], cfg[22])
			}
			pos := 23
			for i, typ := range []byte{hevcVPS, hevcSPS, hevcPPS} {
				want := [][][]byte{ps.VPS, ps.SPS, ps.PPS}[i]
				if cfg[pos] != 0x80|typ || be16(cfg[pos+1:]) != len(want) {
					t.Errorf("array %d header %x", i, cfg[pos:pos+3])
				}
				pos += 3
				for _, w := range want {
					l := be16(cfg[pos:])
					if !bytes.Equal(cfg[pos+2:pos+2+l], w) {
						t.Errorf("array %d nal mismatch", i)
					}
					pos += 2 + l
				}
			}
			if pos != len(cfg) {
				t.Errorf("trailing bytes: %d != %d", pos, len(cfg))
			}
		})
	}
}

func handHEVC() ParamSets {
	spec := defaultHEVCSPS()
	return ParamSets{
		VPS: [][]byte{mkHEVCVPS(0, mainPTL(93))},
		SPS: [][]byte{mkHEVCSPS(spec)},
		PPS: [][]byte{mkHEVCPPS(0, 0)},
	}
}

func TestHEVCConfigHandBuiltExactRecord(t *testing.T) {
	ptl := PTL{Tier: 1, ProfileIDC: 2, Compatibility: 0x60000000, Constraints: 0xB00000000123, LevelIDC: 93}
	spec := defaultHEVCSPS()
	spec.maxSub, spec.nested, spec.ptl = 2, true, ptl
	spec.subProf, spec.subLev = []bool{true, false}, []bool{false, true}
	spec.chroma, spec.bdl, spec.bdc = 2, 2, 4
	ps := ParamSets{
		VPS: [][]byte{mkHEVCVPSx(0, ptl, 2, true, []bool{true, false}, []bool{false, true})},
		SPS: [][]byte{mkHEVCSPS(spec)},
		PPS: [][]byte{mkHEVCPPS(0, 0)},
	}
	c, err := NewConfig(CodecHEVC, ps)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{1, 0x22, 0x60, 0, 0, 0, 0xB0, 0, 0, 0, 0x01, 0x23, 93, 0xF0, 0, 0xFC, 0xFC | 2, 0xF8 | 2, 0xF8 | 4, 0, 0, 3<<3 | 1<<2 | 3, 3}
	if !bytes.Equal(c.Record[:len(want)], want) {
		t.Errorf("record header\n got %x\nwant %x", c.Record[:len(want)], want)
	}
	if c.Width != 640 || c.Height != 480 {
		t.Errorf("%dx%d", c.Width, c.Height)
	}
}

func TestHEVCConfigDisagreement(t *testing.T) {
	base := func() hevcSPSSpec { return defaultHEVCSPS() }
	mk := func(mod func(*hevcSPSSpec)) []byte {
		s := base()
		s.spsID = 1
		mod(&s)
		return mkHEVCSPS(s)
	}
	cases := map[string]func(*hevcSPSSpec){
		"bit depth": func(s *hevcSPSSpec) { s.bdl, s.bdc = 2, 2 },
		"chroma":    func(s *hevcSPSSpec) { s.chroma = 2 },
		"size":      func(s *hevcSPSSpec) { s.w = 320 },
		"tier":      func(s *hevcSPSSpec) { s.ptl.Tier = 1 },
		"profile":   func(s *hevcSPSSpec) { s.ptl.ProfileIDC = 2 },
		"space":     func(s *hevcSPSSpec) { s.ptl.ProfileSpace = 1 },
	}
	for name, mod := range cases {
		a := mkHEVCSPS(func() hevcSPSSpec { s := base(); return s }())
		b := mk(mod)
		for _, order := range [][][]byte{{a, b}, {b, a}} {
			ps := handHEVC()
			ps.SPS = order
			ps.PPS = [][]byte{mkHEVCPPS(0, 0), mkHEVCPPS(1, 1)}
			if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrInconsistent) {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
	// real fixtures: Main and Main 10 parameter sets combined, both orders
	psMain, _ := collect(t, fixtures[0])
	psMain10, _ := collect(t, fixtures[1])
	for _, order := range []struct{ a, b ParamSets }{{psMain, psMain10}, {psMain10, psMain}} {
		ps := ParamSets{
			VPS: append(append([][]byte{}, order.a.VPS...), order.b.VPS...),
			SPS: append(append([][]byte{}, order.a.SPS...), order.b.SPS...),
			PPS: append(append([][]byte{}, order.a.PPS...), order.b.PPS...),
		}
		if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrInconsistent) {
			t.Errorf("fixture combination: %v", err)
		}
	}
	// SPS refers to a missing VPS; PPS to a missing SPS
	ps := handHEVC()
	ps.VPS = [][]byte{mkHEVCVPS(3, mainPTL(93))}
	if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrInconsistent) {
		t.Errorf("missing VPS: %v", err)
	}
	ps = handHEVC()
	ps.PPS = [][]byte{mkHEVCPPS(0, 7)}
	if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrInconsistent) {
		t.Errorf("missing SPS: %v", err)
	}
	// VPS profile differs from SPS
	ps = handHEVC()
	v := mainPTL(93)
	v.ProfileIDC = 2
	ps.VPS = [][]byte{mkHEVCVPS(0, v)}
	if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrInconsistent) {
		t.Errorf("VPS profile: %v", err)
	}
}

func TestHEVCConfigLevelIsMax(t *testing.T) {
	ps := handHEVC()
	ps.VPS = [][]byte{mkHEVCVPS(0, mainPTL(123))} // VPS level above SPS level 93
	c, err := NewConfig(CodecHEVC, ps)
	if err != nil || c.Record[12] != 123 {
		t.Fatalf("vps higher: level %v %v", c.Record[12], err)
	}
	ps = handHEVC()
	ps.VPS = [][]byte{mkHEVCVPS(0, mainPTL(60))}
	c, err = NewConfig(CodecHEVC, ps)
	if err != nil || c.Record[12] != 93 {
		t.Fatalf("vps lower: level %v %v", c.Record[12], err)
	}
	// two SPS, different levels, both orders
	hi, lo := defaultHEVCSPS(), defaultHEVCSPS()
	hi.ptl.LevelIDC, lo.ptl.LevelIDC, hi.spsID = 120, 90, 1
	for _, order := range [][][]byte{{mkHEVCSPS(hi), mkHEVCSPS(lo)}, {mkHEVCSPS(lo), mkHEVCSPS(hi)}} {
		ps = handHEVC()
		ps.VPS = [][]byte{mkHEVCVPS(0, mainPTL(60))}
		ps.SPS = order
		ps.PPS = [][]byte{mkHEVCPPS(0, 0)}
		c, err = NewConfig(CodecHEVC, ps)
		if err != nil || c.Record[12] != 120 {
			t.Fatalf("two SPS: level %v %v", c.Record[12], err)
		}
	}
}

func TestHEVCConfigIDs(t *testing.T) {
	ps := handHEVC()
	spec1 := defaultHEVCSPS()
	spec1.spsID = 1
	sps1 := mkHEVCSPS(spec1)
	sps0 := ps.SPS[0]
	ps.SPS = [][]byte{sps1, sps0, sps1} // out of order + exact repeat
	p0, p1, p9 := mkHEVCPPS(0, 0), mkHEVCPPS(1, 1), mkHEVCPPS(9, 0)
	ps.PPS = [][]byte{p9, p0, p1, p0}
	c, err := NewConfig(CodecHEVC, ps)
	if err != nil {
		t.Fatal(err)
	}
	// arrays: 1 VPS, 2 SPS, 3 PPS, repeats merged
	pos := 23
	var counts []int
	for i := 0; i < 3; i++ {
		n := be16(c.Record[pos+1:])
		counts = append(counts, n)
		pos += 3
		for j := 0; j < n; j++ {
			pos += 2 + be16(c.Record[pos:])
		}
	}
	if counts[0] != 1 || counts[1] != 2 || counts[2] != 3 {
		t.Errorf("array counts %v", counts)
	}
	// ascending by id
	if bytes.Index(c.Record, sps0) > bytes.Index(c.Record, sps1) {
		t.Error("SPS not ascending by id")
	}
	if counts[0] != 1 || counts[1] != 2 || counts[2] != 3 {
		t.Errorf("array counts %v", counts)
	}
	// order check by locating the NALs
	i0, i1, i9 := bytes.Index(c.Record, p0), bytes.Index(c.Record, p1), bytes.Index(c.Record, p9)
	if !(i0 < i1 && i1 < i9) {
		t.Errorf("PPS order %d %d %d", i0, i1, i9)
	}
	if _, ok := c.pps[9]; !ok || len(c.pps) != 3 {
		t.Errorf("pps ids %v", c.pps)
	}

	// conflicting definition of PPS id 0 (same ids, different bytes)
	w := &bw{}
	w.ue(0)
	w.ue(0)
	w.bits(0, 2)
	w.bits(0, 3)
	w.bits(0, 2)
	w.ue(0)
	w.ue(0)
	w.se(3) // differs: init_qp
	w.bits(0, 2)
	w.bit(0)
	w.se(0)
	w.se(0)
	w.bits(0, 4)
	w.bits(0, 2)
	conflict := mkNAL([]byte{0x44, 0x01}, w.trailing())
	ps = handHEVC()
	ps.PPS = [][]byte{p0, conflict}
	if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrInconsistent) {
		t.Errorf("conflict: %v", err)
	}
	// conflicting SPS id
	other := defaultHEVCSPS()
	other.w = 320
	ps = handHEVC()
	ps.SPS = [][]byte{ps.SPS[0], mkHEVCSPS(other)}
	if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrInconsistent) {
		t.Errorf("sps conflict: %v", err)
	}
	// id out of range: PPS id 64
	ps = handHEVC()
	ps.PPS = [][]byte{mkHEVCPPS(64, 0)}
	if _, err := NewConfig(CodecHEVC, ps); !errors.Is(err, ErrParse) {
		t.Errorf("pps id 64: %v", err)
	}
	ps.PPS = [][]byte{mkHEVCPPS(63, 0)}
	if _, err := NewConfig(CodecHEVC, ps); err != nil {
		t.Errorf("pps id 63: %v", err)
	}
}

func TestConfigMissingAndTruncated(t *testing.T) {
	ps := handHEVC()
	for name, mod := range map[string]func(*ParamSets){
		"VPS": func(p *ParamSets) { p.VPS = nil },
		"SPS": func(p *ParamSets) { p.SPS = nil },
		"PPS": func(p *ParamSets) { p.PPS = nil },
	} {
		p := ps
		mod(&p)
		if _, err := NewConfig(CodecHEVC, p); !errors.Is(err, ErrMissingParams) {
			t.Errorf("missing %s: %v", name, err)
		}
	}
	// header-only VPS / PPS, truncated SPS
	p := handHEVC()
	p.VPS = [][]byte{{0x40, 0x01, 0x0c}}
	if _, err := NewConfig(CodecHEVC, p); !errors.Is(err, ErrParse) {
		t.Errorf("header-only VPS: %v", err)
	}
	p = handHEVC()
	p.PPS = [][]byte{{0x44, 0x01, 0xc0, 0xf3}}
	if _, err := NewConfig(CodecHEVC, p); !errors.Is(err, ErrParse) {
		t.Errorf("short PPS: %v", err)
	}
	p = handHEVC()
	p.SPS = [][]byte{p.SPS[0][:8]}
	if _, err := NewConfig(CodecHEVC, p); !errors.Is(err, ErrParse) {
		t.Errorf("truncated SPS: %v", err)
	}
	// AVC
	a := ParamSets{SPS: [][]byte{mkAVCSPS(defaultAVCSPS())}, PPS: [][]byte{mkAVCPPS(0, 0)}}
	q := a
	q.SPS = nil
	if _, err := NewConfig(CodecH264, q); !errors.Is(err, ErrMissingParams) {
		t.Errorf("avc missing SPS: %v", err)
	}
	q = a
	q.PPS = [][]byte{mkAVCPPS(0, 1)}
	if _, err := NewConfig(CodecH264, q); !errors.Is(err, ErrInconsistent) {
		t.Errorf("avc pps mismatch: %v", err)
	}
	q = a
	q.PPS = [][]byte{{0x68, 0xCE}}
	if _, err := NewConfig(CodecH264, q); !errors.Is(err, ErrParse) {
		t.Errorf("avc short PPS: %v", err)
	}
	if _, err := NewConfig(Codec(9), a); !errors.Is(err, ErrUnsupported) {
		t.Errorf("codec: %v", err)
	}
}

func TestAVCConfig(t *testing.T) {
	c, ps := fixtureConfig(t, fixtures[2])
	sps, pps := ps.SPS[0], ps.PPS[0]
	want := []byte{1, sps[1], sps[2], sps[3], 0xFF, 0xE1}
	want = append(want, byte(len(sps)>>8), byte(len(sps)))
	want = append(want, sps...)
	want = append(want, 1, byte(len(pps)>>8), byte(len(pps)))
	want = append(want, pps...)
	want = append(want, 0xFD, 0xF8, 0xF8, 0)
	if !bytes.Equal(c.Record, want) {
		t.Errorf("avcC mismatch\n got %x\nwant %x", c.Record, want)
	}
	if c.Codec != CodecH264 || c.Width != 322 || c.Height != 242 {
		t.Errorf("%v %dx%d", c.Codec, c.Width, c.Height)
	}
}

func TestAVCConfigIDsLevelAndProfile(t *testing.T) {
	s0, s1 := defaultAVCSPS(), defaultAVCSPS()
	s0.level, s1.level, s1.id = 30, 40, 1
	s1.cons = 0xFF
	s0.cons = 0x0C
	sps0, sps1 := mkAVCSPS(s0), mkAVCSPS(s1)
	p1, p3, p0 := mkAVCPPS(1, 1), mkAVCPPS(3, 0), mkAVCPPS(0, 0)
	for _, spsOrder := range [][][]byte{{sps0, sps1}, {sps1, sps0, sps1}} {
		c, err := NewConfig(CodecH264, ParamSets{SPS: spsOrder, PPS: [][]byte{p3, p1, p0, p3}})
		if err != nil {
			t.Fatal(err)
		}
		// profile 100, compat 0x0C & 0xFF, level max 40, 2 SPS
		if !bytes.Equal(c.Record[:6], []byte{1, 100, 0x0C, 40, 0xFF, 0xE2}) {
			t.Errorf("header %x", c.Record[:6])
		}
		i0, i1 := bytes.Index(c.Record, sps0), bytes.Index(c.Record, sps1)
		if i0 > i1 {
			t.Error("SPS not ascending by id")
		}
		j0, j1, j3 := bytes.Index(c.Record, p0), bytes.Index(c.Record, p1), bytes.Index(c.Record, p3)
		if !(j0 < j1 && j1 < j3) || len(c.pps) != 3 {
			t.Errorf("PPS order %d %d %d", j0, j1, j3)
		}
	}
	// different profile -> reject
	s2 := defaultAVCSPS()
	s2.profile, s2.id = 110, 1
	if _, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{sps0, mkAVCSPS(s2)}, PPS: [][]byte{p0}}); !errors.Is(err, ErrInconsistent) {
		t.Errorf("profile: %v", err)
	}
	// different size, different depth
	for name, mod := range map[string]func(*avcSPSSpec){
		"size":   func(s *avcSPSSpec) { s.wMbs = 19 },
		"depth":  func(s *avcSPSSpec) { s.bdl, s.bdc = 2, 2 },
		"chroma": func(s *avcSPSSpec) { s.chroma = 2 },
	} {
		s := defaultAVCSPS()
		s.id = 1
		mod(&s)
		if _, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{sps0, mkAVCSPS(s)}, PPS: [][]byte{p0}}); !errors.Is(err, ErrInconsistent) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// conflicting PPS id 0 (different sps ids are fine, same id different bytes is not)
	w := &bw{}
	w.ue(0)
	w.ue(0)
	w.bits(0, 2)
	w.ue(0)
	w.ue(0)
	w.ue(0)
	w.bit(0)
	w.bits(0, 2)
	w.se(5)
	w.se(0)
	w.se(0)
	w.bit(1)
	w.bits(0, 2)
	conflict := mkNAL([]byte{0x68}, w.trailing())
	if _, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{sps0}, PPS: [][]byte{p0, conflict}}); !errors.Is(err, ErrInconsistent) {
		t.Errorf("pps conflict: %v", err)
	}
	// PPS id 255 ok, 256 rejected
	if _, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{sps0}, PPS: [][]byte{mkAVCPPS(255, 0)}}); err != nil {
		t.Errorf("pps 255: %v", err)
	}
	if _, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{sps0}, PPS: [][]byte{mkAVCPPS(256, 0)}}); !errors.Is(err, ErrParse) {
		t.Errorf("pps 256: %v", err)
	}
}

func TestConfigDepthBoundaries(t *testing.T) {
	// HEVC record has 3 bits: minus8 = 7 ok, 8 rejected at config (parse accepts 8)
	for _, tc := range []struct {
		bd uint64
		ok bool
	}{{0, true}, {7, true}, {8, false}} {
		ps := handHEVC()
		s := defaultHEVCSPS()
		s.bdl, s.bdc = tc.bd, 0
		ps.SPS = [][]byte{mkHEVCSPS(s)}
		c, err := NewConfig(CodecHEVC, ps)
		switch {
		case tc.ok && err != nil:
			t.Errorf("hevc depth-8=%d: %v", tc.bd, err)
		case !tc.ok && !errors.Is(err, ErrUnsupported):
			t.Errorf("hevc depth-8=%d: %v", tc.bd, err)
		case tc.ok && c.Record[17] != 0xF8|byte(tc.bd):
			t.Errorf("hevc depth byte %x", c.Record[17])
		}
	}
	// AVC record supports 0..4 only (parse accepts up to 6)
	for _, tc := range []struct {
		bd uint64
		ok bool
	}{{0, true}, {4, true}, {5, false}, {6, false}} {
		s := defaultAVCSPS()
		s.profile = 244
		s.bdl, s.bdc = tc.bd, tc.bd
		c, err := NewConfig(CodecH264, ParamSets{SPS: [][]byte{mkAVCSPS(s)}, PPS: [][]byte{mkAVCPPS(0, 0)}})
		switch {
		case tc.ok && err != nil:
			t.Errorf("avc depth-8=%d: %v", tc.bd, err)
		case !tc.ok && !errors.Is(err, ErrUnsupported):
			t.Errorf("avc depth-8=%d: %v", tc.bd, err)
		case tc.ok && c.Record[len(c.Record)-3] != 0xF8|byte(tc.bd):
			t.Errorf("avc depth byte %x", c.Record[len(c.Record)-3])
		}
	}
	// FMO not supported
	w := &bw{}
	w.ue(0)
	w.ue(0)
	w.bits(0, 2)
	w.ue(1) // num_slice_groups_minus1
	w.ue(0)
	w.ue(0)
	w.bit(0)
	w.bits(0, 2)
	w.se(0)
	w.se(0)
	w.se(0)
	w.bit(1)
	w.bits(0, 2)
	if _, err := ParseH264PPS(mkNAL([]byte{0x68}, w.trailing())); !errors.Is(err, ErrUnsupported) {
		t.Errorf("FMO: %v", err)
	}
}

func TestBuildInitRequiresValidConfig(t *testing.T) {
	c, _ := fixtureConfig(t, fixtures[2])
	if _, err := BuildInit(c, 90000); err != nil {
		t.Fatal(err)
	}
	if _, err := BuildInit(Config{}, 90000); err == nil {
		t.Error("zero Config accepted")
	}
	if _, err := BuildInit(Config{Codec: CodecHEVC, Width: 10, Height: 10, Record: []byte{1}}, 0); err == nil {
		t.Error("hand-built Config accepted")
	}
	bad := c
	bad.Codec = CodecHEVC // AVC record with HEVC codec -> would become hvcC
	if _, err := BuildInit(bad, 90000); err == nil {
		t.Error("codec/config mismatch accepted")
	}
	bad = c
	bad.Width++
	if _, err := BuildInit(bad, 90000); err == nil {
		t.Error("modified size accepted")
	}
	bad = c
	bad.Record = append([]byte(nil), c.Record...)
	bad.Record[1] ^= 1
	if _, err := BuildInit(bad, 90000); err == nil {
		t.Error("modified record accepted")
	}
}

// ---- samples (findings 3, 5) ----

func TestPrepareSample(t *testing.T) {
	for _, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			c, _ := fixtureConfig(t, f)
			aus := loadAUs(t, f.codec, f.name)
			if len(aus) != 20 {
				t.Fatalf("%d AUs", len(aus))
			}
			keys, multi := 0, false
			for i, au := range aus {
				orig := append([]byte(nil), au...)
				info, err := PrepareSampleInfo(f.codec, au)
				if err != nil {
					t.Fatalf("AU %d: %v", i, err)
				}
				if !bytes.Equal(au, orig) {
					t.Fatal("input modified")
				}
				if info.Key != (i%10 == 0) || info.CRA {
					t.Errorf("AU %d key=%v cra=%v", i, info.Key, info.CRA)
				}
				if info.Key {
					keys++
					if len(info.Params.SPS) == 0 || len(info.Params.PPS) == 0 {
						t.Errorf("AU %d: params missing", i)
					}
					if err := c.CheckKey(info); err != nil {
						t.Errorf("AU %d: %v", i, err)
					}
				}
				nals, _ := SplitAU(au)
				var keep [][]byte
				vcl := 0
				for _, n := range nals {
					if isVCL(f.codec, n) {
						vcl++
					}
					if f.codec == CodecHEVC {
						if tt := (n[0] >> 1) & 0x3f; tt >= 32 && tt <= 35 {
							continue
						}
					} else if tt := n[0] & 0x1f; tt == 7 || tt == 8 || tt == 9 {
						continue
					}
					keep = append(keep, n)
				}
				if vcl > 1 {
					multi = true
				}
				if sha256.Sum256(info.Data) != sha256.Sum256(avcc(keep...)) {
					t.Errorf("AU %d: data differs", i)
				}
				if len(info.Data) > 0 && &info.Data[0] == &au[0] {
					t.Error("aliases input")
				}
			}
			if keys != 2 {
				t.Errorf("keys=%d", keys)
			}
			if multi != f.slices {
				t.Errorf("multi-slice pictures: %v, want %v", multi, f.slices)
			}
		})
	}
}

func TestKeyframeValidation(t *testing.T) {
	hevcIDR := mkHEVCSlice(19, 0, true)
	avcIDR := mkAVCSlice(5, 0, true, 7)

	// valid single and multi-slice IDR
	info, err := PrepareSampleInfo(CodecHEVC, avcc(hevcIDR, mkHEVCSlice(19, 0, false)))
	if err != nil || !info.Key || len(info.SlicePPS) != 1 {
		t.Fatalf("hevc multi-slice: %+v %v", info, err)
	}
	info, err = PrepareSampleInfo(CodecH264, avcc(avcIDR, mkAVCSlice(5, 0, false, 7)))
	if err != nil || !info.Key || len(info.SlicePPS) != 1 {
		t.Fatalf("avc multi-slice: %+v %v", info, err)
	}

	bad := []struct {
		name  string
		codec Codec
		nals  [][]byte
		want  error
	}{
		{"hevc 1 byte", CodecHEVC, [][]byte{{0x26}}, ErrBadAU},
		{"hevc header only", CodecHEVC, [][]byte{{0x26, 0x01}}, ErrBadAU},
		{"hevc truncated slice header", CodecHEVC, [][]byte{{0x26, 0x01, 0x80}}, ErrBadAU},
		{"hevc not first slice", CodecHEVC, [][]byte{mkHEVCSlice(19, 0, false)}, ErrBadAU},
		{"hevc forbidden bit", CodecHEVC, [][]byte{{0xA6, 0x01, 0xAF}}, ErrBadAU},
		{"hevc layer id", CodecHEVC, [][]byte{{0x27, 0x01, 0xAF}}, ErrUnsupported},
		{"hevc temporal id 0", CodecHEVC, [][]byte{{0x26, 0x00, 0xAF}}, ErrBadAU},
		{"hevc non-key too short", CodecHEVC, [][]byte{{0x02, 0x01}}, ErrBadAU},
		{"avc header only", CodecH264, [][]byte{{0x65}}, ErrBadAU},
		{"avc truncated slice header", CodecH264, [][]byte{{0x65, 0x00}}, ErrBadAU},
		{"avc not first mb", CodecH264, [][]byte{mkAVCSlice(5, 0, false, 7)}, ErrBadAU},
		{"avc IDR with P slice type", CodecH264, [][]byte{mkAVCSlice(5, 0, true, 5)}, ErrBadAU},
		{"avc forbidden bit", CodecH264, [][]byte{{0xE5, 0xAF}}, ErrBadAU},
		{"avc non-key too short", CodecH264, [][]byte{{0x41}}, ErrBadAU},
	}
	for _, tt := range bad {
		if _, err := PrepareSampleInfo(tt.codec, avcc(tt.nals...)); !errors.Is(err, tt.want) {
			t.Errorf("%s: %v, want %v", tt.name, err, tt.want)
		}
	}

	// unresolved slice PPS
	for _, tc := range []struct {
		codec Codec
		ps    ParamSets
		idr   []byte
	}{
		{CodecHEVC, handHEVC(), mkHEVCSlice(19, 5, true)},
		{CodecH264, ParamSets{SPS: [][]byte{mkAVCSPS(defaultAVCSPS())}, PPS: [][]byte{mkAVCPPS(0, 0)}}, mkAVCSlice(5, 5, true, 7)},
	} {
		c, err := NewConfig(tc.codec, tc.ps)
		if err != nil {
			t.Fatal(err)
		}
		info, err := PrepareSampleInfo(tc.codec, avcc(tc.idr))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.CheckKey(info); !errors.Is(err, ErrInconsistent) {
			t.Errorf("%v unresolved PPS: %v", tc.codec, err)
		}
	}
	// CheckKey on an invalid Config
	if err := (Config{}).CheckKey(SampleInfo{}); err == nil {
		t.Error("CheckKey on zero Config")
	}
}

func TestPrepareSampleDropsAndRejects(t *testing.T) {
	hSlice := mkHEVCSlice(19, 0, true)
	aSlice := mkAVCSlice(5, 0, true, 7)
	hSEI := []byte{0x4E, 0x01, 5, 3, 1, 2, 3, 0x80}          // user data, ordinary
	hFillerSEI := []byte{0x4E, 0x01, 3, 2, 0xFF, 0xFF, 0x80} // payload type 3
	hFillerNAL := []byte{0x4C, 0x01, 0xFF, 0xFF, 0x80}
	hAUD := []byte{0x46, 0x01, 0x50}
	aSEI := []byte{0x06, 5, 3, 1, 2, 3, 0x80}
	aFillerSEI := []byte{0x06, 0xFF, 0x80}
	aFillerSEI = []byte{0x06, 3, 2, 0xFF, 0xFF, 0x80}
	aFillerNAL := []byte{0x0C, 0xFF, 0xFF, 0x80}
	aAUD := []byte{0x09, 0xF0}

	info, err := PrepareSampleInfo(CodecHEVC, avcc(hAUD, hSEI, hFillerNAL, hSlice))
	if err != nil || !bytes.Equal(info.Data, avcc(hSEI, hSlice)) {
		t.Errorf("hevc: %x %v", info.Data, err)
	}
	info, err = PrepareSampleInfo(CodecH264, avcc(aAUD, aSEI, aFillerNAL, aSlice))
	if err != nil || !bytes.Equal(info.Data, avcc(aSEI, aSlice)) {
		t.Errorf("avc: %x %v", info.Data, err)
	}
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(hFillerSEI, hSlice)); !errors.Is(err, ErrUnsupported) {
		t.Errorf("hevc filler SEI: %v", err)
	}
	if _, err := PrepareSampleInfo(CodecH264, avcc(aFillerSEI, aSlice)); !errors.Is(err, ErrUnsupported) {
		t.Errorf("avc filler SEI: %v", err)
	}
	// filler as second message of a multi-message SEI
	multi := []byte{0x06, 5, 1, 9, 3, 1, 0xFF, 0x80}
	if _, err := PrepareSampleInfo(CodecH264, avcc(multi, aSlice)); !errors.Is(err, ErrUnsupported) {
		t.Errorf("avc multi-message filler SEI: %v", err)
	}
	if _, err := PrepareSampleInfo(CodecH264, avcc([]byte{0x06, 5, 9, 1, 0x80}, aSlice)); !errors.Is(err, ErrBadAU) {
		t.Errorf("truncated SEI: %v", err)
	}
	if _, err := PrepareSampleInfo(CodecH264, avcc([]byte{0x0D, 0x01, 0x02}, aSlice)); !errors.Is(err, ErrUnsupported) {
		t.Errorf("avc SPS extension: %v", err)
	}
	// CRA is flagged but not key
	cra := []byte{0x2A, 0x01, 0xAA}
	info, err = PrepareSampleInfo(CodecHEVC, avcc(cra))
	if err != nil || info.Key || !info.CRA {
		t.Errorf("cra: %+v %v", info, err)
	}
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(hAUD)); !errors.Is(err, ErrNoVCL) {
		t.Errorf("no VCL: %v", err)
	}
	if _, err := PrepareSampleInfo(CodecHEVC, avcc(hFillerNAL)); !errors.Is(err, ErrNoVCL) {
		t.Errorf("only filler: %v", err)
	}
	if _, _, _, err := PrepareSample(CodecH264, []byte{0, 0, 0, 9, 1}); !errors.Is(err, ErrBadAU) {
		t.Errorf("truncated: %v", err)
	}
	// wrapper
	data, key, params, err := PrepareSample(CodecH264, avcc(aSlice))
	if err != nil || !key || !bytes.Equal(data, avcc(aSlice)) || !params.Empty() {
		t.Errorf("PrepareSample: %v", err)
	}
}

// ---- fragments (finding 6) ----

func TestFragmentErrors(t *testing.T) {
	if _, err := BuildFragment(1, 0, nil); err == nil {
		t.Error("empty")
	}
	if _, err := BuildFragment(1, 0, []Sample{{Data: []byte{1}, Duration: 1}}); err == nil {
		t.Error("first not key")
	}
	if _, err := BuildFragment(1, 0, []Sample{{Data: []byte{1}, Key: true}}); err == nil {
		t.Error("zero duration")
	}
	if _, err := BuildFragment(1, 0, []Sample{{Duration: 1, Key: true}}); err == nil {
		t.Error("empty sample")
	}
}

func TestFragmentLayoutLimits(t *testing.T) {
	m, err := fragmentLayout(1, 0)
	if err != nil || m != moofFixed+trunPerSamp {
		t.Fatalf("n=1: %d %v", m, err)
	}
	// largest n whose data_offset (moof+8) fits a signed 32-bit value
	nMax := (math.MaxInt32 - 8 - moofFixed) / trunPerSamp
	if m, err := fragmentLayout(nMax, 0); err != nil || m+8 > math.MaxInt32 {
		t.Errorf("nMax: %d %v", m, err)
	}
	if _, err := fragmentLayout(nMax+1, 0); err == nil {
		t.Error("nMax+1 accepted")
	}
	if _, err := fragmentLayout(0, 0); err == nil {
		t.Error("n=0 accepted")
	}
	if strconv.IntSize == 64 {
		tooMany := uint64(math.MaxUint32) + 1 // a variable: the conversion must not be a constant on 32-bit builds
		if _, err := fragmentLayout(int(tooMany), 0); err == nil {
			t.Error("n > 2^32 accepted")
		}
		// mdat size field is 8+total, must fit 32 bits
		if _, err := fragmentLayout(1, math.MaxUint32-8); err != nil {
			t.Errorf("total max: %v", err)
		}
		if _, err := fragmentLayout(1, math.MaxUint32-7); err == nil {
			t.Error("total max+1 accepted")
		}
		if _, err := fragmentLayout(1, math.MaxUint64); err == nil {
			t.Error("overflowing total accepted")
		}
	}
}

// ---- box-level helpers ----

type boxInfo struct {
	typ        string
	start, end int
}

func childBoxes(t *testing.T, b []byte, start, end int) []boxInfo {
	t.Helper()
	var out []boxInfo
	for p := start; p < end; {
		if p+8 > end {
			t.Fatalf("truncated box header at %d", p)
		}
		sz := int(binary.BigEndian.Uint32(b[p:]))
		if sz < 8 || p+sz > end {
			t.Fatalf("bad box size %d at %d", sz, p)
		}
		out = append(out, boxInfo{string(b[p+4 : p+8]), p, p + sz})
		p += sz
	}
	return out
}

func findBox(t *testing.T, b []byte, parent boxInfo, typ string) boxInfo {
	t.Helper()
	for _, c := range childBoxes(t, b, parent.start+8, parent.end) {
		if c.typ == typ {
			return c
		}
	}
	t.Fatalf("box %s not found in %s", typ, parent.typ)
	return boxInfo{}
}

type segment struct {
	data    []byte
	samples []Sample
	dts     uint64
}

func buildSegments(t *testing.T, f fixture) (init []byte, segs []segment) {
	t.Helper()
	cfg, _ := fixtureConfig(t, f)
	_, aus := collect(t, f)
	init, err := BuildInit(cfg, 90000)
	if err != nil {
		t.Fatal(err)
	}
	var groups [][]Sample
	var cur []Sample
	for i, au := range aus {
		info, err := PrepareSampleInfo(f.codec, au)
		if err != nil {
			t.Fatal(err)
		}
		if info.Key {
			if err := cfg.CheckKey(info); err != nil {
				t.Fatal(err)
			}
			if len(cur) > 0 {
				groups = append(groups, cur)
			}
			cur = nil
		}
		_ = i
		cur = append(cur, Sample{Data: info.Data, Duration: 4500, Key: info.Key})
	}
	groups = append(groups, cur)
	var dts uint64
	for i, g := range groups {
		seg, err := BuildFragment(uint32(i+1), dts, g)
		if err != nil {
			t.Fatal(err)
		}
		segs = append(segs, segment{seg, g, dts})
		for _, x := range g {
			dts += uint64(x.Duration)
		}
	}
	return
}

// checkFragment verifies every box field of a fragment against the samples.
func checkFragment(t *testing.T, seg []byte, seq uint32, baseDTS uint64, samples []Sample) {
	t.Helper()
	top := childBoxes(t, seg, 0, len(seg))
	if len(top) != 2 || top[0].typ != "moof" || top[1].typ != "mdat" {
		t.Fatalf("top boxes %+v", top)
	}
	moof, mdat := top[0], top[1]
	mfhd := findBox(t, seg, moof, "mfhd")
	if binary.BigEndian.Uint32(seg[mfhd.start+12:]) != seq {
		t.Error("mfhd sequence")
	}
	traf := findBox(t, seg, moof, "traf")
	tfhd := findBox(t, seg, traf, "tfhd")
	if binary.BigEndian.Uint32(seg[tfhd.start+8:]) != 0x020000 || binary.BigEndian.Uint32(seg[tfhd.start+12:]) != 1 {
		t.Error("tfhd")
	}
	tfdt := findBox(t, seg, traf, "tfdt")
	if seg[tfdt.start+8] != 1 || tfdt.end-tfdt.start != 20 {
		t.Error("tfdt version/size")
	}
	if got := binary.BigEndian.Uint64(seg[tfdt.start+12:]); got != baseDTS {
		t.Errorf("tfdt %d, want %d", got, baseDTS)
	}
	trun := findBox(t, seg, traf, "trun")
	if binary.BigEndian.Uint32(seg[trun.start+8:]) != 0x000701 {
		t.Error("trun flags")
	}
	n := int(binary.BigEndian.Uint32(seg[trun.start+12:]))
	if n != len(samples) {
		t.Fatalf("trun count %d, want %d", n, len(samples))
	}
	off := int(binary.BigEndian.Uint32(seg[trun.start+16:]))
	if off != mdat.start+8 {
		t.Errorf("data_offset %d, want %d", off, mdat.start+8)
	}
	p, pos := trun.start+20, off
	for j := 0; j < n; j++ {
		dur := binary.BigEndian.Uint32(seg[p:])
		sz := int(binary.BigEndian.Uint32(seg[p+4:]))
		fl := binary.BigEndian.Uint32(seg[p+8:])
		p += 12
		wantFl := uint32(0x01010000)
		if samples[j].Key {
			wantFl = 0x02000000
		}
		if dur != samples[j].Duration || fl != wantFl || sz != len(samples[j].Data) {
			t.Errorf("sample %d: dur %d size %d flags %x", j, dur, sz, fl)
		}
		if !bytes.Equal(seg[pos:pos+sz], samples[j].Data) {
			t.Errorf("sample %d data", j)
		}
		pos += sz
	}
	if p != trun.end || pos != mdat.end {
		t.Errorf("trun end %d/%d mdat end %d/%d", p, trun.end, pos, mdat.end)
	}
}

func TestFragmentBoxes(t *testing.T) {
	for _, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			_, segs := buildSegments(t, f)
			if len(segs) != 2 {
				t.Fatalf("segments %d", len(segs))
			}
			for i, s := range segs {
				if len(s.samples) != 10 {
					t.Fatalf("samples %d", len(s.samples))
				}
				checkFragment(t, s.data, uint32(i+1), uint64(i)*10*4500, s.samples)
			}
		})
	}
}

func TestFragmentLargeTFDTAndUnequalDurations(t *testing.T) {
	var samples []Sample
	for i := 0; i < 7; i++ {
		samples = append(samples, Sample{Data: bytes.Repeat([]byte{byte(i + 1)}, 5+i*3), Duration: uint32(1000 + 777*i), Key: i == 0})
	}
	for _, base := range []uint64{1<<32 - 1, 1 << 32, 1<<33 + 5, 1<<53 + 7} {
		seg, err := BuildFragment(0xFFFFFFFF, base, samples)
		if err != nil {
			t.Fatal(err)
		}
		checkFragment(t, seg, 0xFFFFFFFF, base, samples)
	}
}

func TestInitBoxes(t *testing.T) {
	for _, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			init, _ := buildSegments(t, f)
			top := childBoxes(t, init, 0, len(init))
			if len(top) != 2 || top[0].typ != "ftyp" || top[1].typ != "moov" {
				t.Fatalf("%+v", top)
			}
			if !bytes.Equal(init[8:12], []byte("iso5")) || binary.BigEndian.Uint32(init[12:]) != 512 ||
				!bytes.Equal(init[16:28], []byte("iso5iso6mp41")) {
				t.Error("ftyp")
			}
			moov := top[1]
			trak := findBox(t, init, moov, "trak")
			mdia := findBox(t, init, trak, "mdia")
			minf := findBox(t, init, mdia, "minf")
			stbl := findBox(t, init, minf, "stbl")
			stsd := findBox(t, init, stbl, "stsd")
			entry := childBoxes(t, init, stsd.start+16, stsd.end)
			if len(entry) != 1 {
				t.Fatal("entries")
			}
			want := "hvc1"
			if f.codec == CodecH264 {
				want = "avc1"
			}
			if entry[0].typ != want {
				t.Errorf("entry %s", entry[0].typ)
			}
			if be16(init[entry[0].start+8+24:]) != int(f.w) || be16(init[entry[0].start+8+26:]) != int(f.h) {
				t.Error("entry dimensions")
			}
			findBox(t, init, moov, "mvex")
		})
	}
}

// ---- ffprobe / ffmpeg end-to-end ----

func TestEndToEndFFmpeg(t *testing.T) {
	ffprobe, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe not on PATH")
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not on PATH")
	}
	for _, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			init, segs := buildSegments(t, f)
			file := filepath.Join(t.TempDir(), "out.mp4")
			data := append([]byte(nil), init...)
			for _, s := range segs {
				data = append(data, s.data...)
			}
			if err := os.WriteFile(file, data, 0o600); err != nil {
				t.Fatal(err)
			}

			out, err := exec.Command(ffprobe, "-v", "error", "-count_frames", "-show_entries",
				"stream=codec_type,codec_name,codec_tag_string,width,height,nb_read_frames", "-of", "json", file).CombinedOutput()
			if err != nil {
				t.Fatalf("ffprobe: %v\n%s", err, out)
			}
			var res struct {
				Streams []struct {
					CodecType  string `json:"codec_type"`
					CodecName  string `json:"codec_name"`
					Tag        string `json:"codec_tag_string"`
					Width      int    `json:"width"`
					Height     int    `json:"height"`
					ReadFrames string `json:"nb_read_frames"`
				} `json:"streams"`
			}
			if err := json.Unmarshal(out, &res); err != nil {
				t.Fatal(err)
			}
			if len(res.Streams) != 1 || res.Streams[0].CodecType != "video" {
				t.Fatalf("streams: %s", out)
			}
			s := res.Streams[0]
			wantTag := "hvc1"
			if f.codec == CodecH264 {
				wantTag = "avc1"
			}
			if s.Tag != wantTag || s.Width != int(f.w) || s.Height != int(f.h) || s.ReadFrames != "20" {
				t.Errorf("stream %+v", s)
			}

			out, err = exec.Command(ffmpeg, "-v", "error", "-i", file, "-f", "null", "-").CombinedOutput()
			if err != nil || len(bytes.TrimSpace(out)) != 0 {
				t.Errorf("ffmpeg decode: %v\n%s", err, out)
			}
		})
	}
}
