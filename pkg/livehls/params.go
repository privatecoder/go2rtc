// Package livehls contains the pure media building blocks for direct live HLS
// (fMP4, hvc1/avc1): parameter set parsing, decoder configuration records,
// init segment and fragment writers. No HTTP, goroutines, globals or logging.
//
// Validation limit: the parsers here are metadata extractors for a single-layer
// stream. They require that every field they read is present (no EOF) and in
// range, and that VPS/PPS carry a plausible amount of syntax, but they do not
// validate the complete mandatory syntax of SPS/PPS/VPS beyond that. Anything
// that would need multi-layer or multi-view decoding is rejected.
package livehls

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Codec is the video codec family of an access unit.
type Codec uint8

const (
	CodecH264 Codec = iota + 1
	CodecHEVC
)

func (c Codec) String() string {
	switch c {
	case CodecH264:
		return "h264"
	case CodecHEVC:
		return "hevc"
	}
	return "unknown"
}

// HEVC NAL unit types.
const (
	hevcIDRWRADL = 19
	hevcIDRNLP   = 20
	hevcCRA      = 21
	hevcVPS      = 32
	hevcSPS      = 33
	hevcPPS      = 34
	hevcAUD      = 35
	hevcFiller   = 38
	hevcSEIPre   = 39
	hevcSEISuf   = 40
)

// H.264 NAL unit types.
const (
	h264IDR    = 5
	h264SEI    = 6
	h264SPS    = 7
	h264PPS    = 8
	h264AUD    = 9
	h264Filler = 12
	h264SPSExt = 13
)

// Sentinel errors, wrapped with context by the functions below.
var (
	ErrMissingParams = errors.New("livehls: missing parameter set")
	ErrParse         = errors.New("livehls: parameter set parse error")
	ErrInconsistent  = errors.New("livehls: inconsistent parameter sets")
	ErrDimensions    = errors.New("livehls: invalid dimensions")
	ErrNoVCL         = errors.New("livehls: access unit has no VCL NAL unit")
	ErrBadAU         = errors.New("livehls: malformed access unit")
	ErrUnsupported   = errors.New("livehls: unsupported stream feature")
)

// SplitAU splits an AVCC access unit (4-byte big-endian length prefixes) into
// NAL units. The returned slices alias au. Truncated or zero lengths are rejected.
func SplitAU(au []byte) ([][]byte, error) {
	var nals [][]byte
	for len(au) > 0 {
		if len(au) < 4 {
			return nil, fmt.Errorf("%w: truncated length prefix", ErrBadAU)
		}
		n := binary.BigEndian.Uint32(au)
		au = au[4:]
		if n == 0 {
			return nil, fmt.Errorf("%w: zero length NAL unit", ErrBadAU)
		}
		if uint64(n) > uint64(len(au)) {
			return nil, fmt.Errorf("%w: NAL length %d exceeds %d remaining bytes", ErrBadAU, n, len(au))
		}
		nals = append(nals, au[:n:n])
		au = au[n:]
	}
	return nals, nil
}

// hevcHeader validates the 2-byte HEVC NAL header (forbidden bit, base layer,
// nuh_temporal_id_plus1 != 0) and returns the NAL unit type.
func hevcHeader(n []byte) (byte, error) {
	if len(n) < 2 {
		return 0, fmt.Errorf("%w: HEVC NAL shorter than its header", ErrBadAU)
	}
	if n[0]&0x80 != 0 {
		return 0, fmt.Errorf("%w: forbidden_zero_bit set", ErrBadAU)
	}
	if layer := (n[0]&1)<<5 | n[1]>>3; layer != 0 {
		return 0, fmt.Errorf("%w: nuh_layer_id=%d", ErrUnsupported, layer)
	}
	if n[1]&7 == 0 {
		return 0, fmt.Errorf("%w: nuh_temporal_id_plus1=0", ErrBadAU)
	}
	return (n[0] >> 1) & 0x3f, nil
}

// h264Header validates the 1-byte H.264 NAL header and returns the NAL unit type.
func h264Header(n []byte) (byte, error) {
	if len(n) < 1 {
		return 0, fmt.Errorf("%w: empty NAL", ErrBadAU)
	}
	if n[0]&0x80 != 0 {
		return 0, fmt.Errorf("%w: forbidden_zero_bit set", ErrBadAU)
	}
	return n[0] & 0x1f, nil
}

// unescape removes emulation prevention bytes (00 00 03 -> 00 00), only when
// the 03 is followed by a byte <= 3 or ends the data.
func unescape(b []byte) []byte {
	out := make([]byte, 0, len(b))
	zeros := 0
	for i := 0; i < len(b); i++ {
		c := b[i]
		if zeros >= 2 && c == 3 && (i+1 == len(b) || b[i+1] <= 3) {
			zeros = 0
			continue
		}
		if c == 0 {
			zeros++
		} else {
			zeros = 0
		}
		out = append(out, c)
	}
	return out
}

// bitReader is a small MSB-first reader with sticky error.
type bitReader struct {
	b   []byte
	pos int // bit position
	err bool
}

func newReader(b []byte) *bitReader { return &bitReader{b: b} }

func (r *bitReader) bit() uint32 {
	if r.pos>>3 >= len(r.b) {
		r.err = true
		return 0
	}
	v := (r.b[r.pos>>3] >> (7 - uint(r.pos&7))) & 1
	r.pos++
	return uint32(v)
}

func (r *bitReader) bits(n int) uint64 {
	var v uint64
	for i := 0; i < n; i++ {
		v = v<<1 | uint64(r.bit())
	}
	return v
}

func (r *bitReader) skip(n int) {
	r.pos += n
	if r.pos > len(r.b)*8 {
		r.err = true
	}
}

// ue reads an unsigned Exp-Golomb value. Up to 32 leading zeros are accepted
// (value < 2^33 - 1, held in uint64); more is an error. Callers range-check.
func (r *bitReader) ue() uint64 {
	zeros := 0
	for r.bit() == 0 {
		if r.err || zeros >= 32 {
			r.err = true
			return 0
		}
		zeros++
	}
	if zeros == 0 {
		return 0
	}
	return (uint64(1)<<uint(zeros) - 1) + r.bits(zeros)
}

func (r *bitReader) se() int64 {
	v := r.ue()
	if v&1 == 0 {
		return -int64(v / 2)
	}
	return int64((v + 1) / 2)
}

// PTL is the general part of profile_tier_level().
type PTL struct {
	ProfileSpace  uint8
	Tier          uint8
	ProfileIDC    uint8
	Compatibility uint32
	Constraints   uint64 // 48 bits
	LevelIDC      uint8
}

// parsePTL reads profile_tier_level(1, maxSubLayersMinus1) and skips the
// sub-layer parts.
func parsePTL(r *bitReader, maxSubLayersMinus1 int) PTL {
	var p PTL
	p.ProfileSpace = uint8(r.bits(2))
	p.Tier = uint8(r.bit())
	p.ProfileIDC = uint8(r.bits(5))
	p.Compatibility = uint32(r.bits(32))
	p.Constraints = r.bits(48)
	p.LevelIDC = uint8(r.bits(8))
	var profPresent, levPresent [8]bool
	for i := 0; i < maxSubLayersMinus1; i++ {
		profPresent[i] = r.bit() == 1
		levPresent[i] = r.bit() == 1
	}
	if maxSubLayersMinus1 > 0 {
		for i := maxSubLayersMinus1; i < 8; i++ {
			r.skip(2) // reserved_zero_2bits
		}
	}
	for i := 0; i < maxSubLayersMinus1; i++ {
		if profPresent[i] {
			r.skip(88)
		}
		if levPresent[i] {
			r.skip(8)
		}
	}
	return p
}

// HEVCVPS holds the fields of an HEVC VPS the configuration needs.
type HEVCVPS struct {
	PTL
	ID                 uint8
	MaxSubLayersMinus1 uint8
	TemporalIDNesting  bool
}

// ParseHEVCVPS parses a complete HEVC VPS NAL unit (with 2-byte header).
func ParseHEVCVPS(nal []byte) (*HEVCVPS, error) {
	if typ, err := hevcHeader(nal); err != nil || typ != hevcVPS {
		return nil, fmt.Errorf("%w: not an HEVC VPS", ErrParse)
	}
	r := newReader(unescape(nal[2:]))
	v := &HEVCVPS{}
	v.ID = uint8(r.bits(4))
	r.skip(2) // vps_base_layer_internal_flag, vps_base_layer_available_flag
	maxLayersMinus1 := r.bits(6)
	v.MaxSubLayersMinus1 = uint8(r.bits(3))
	v.TemporalIDNesting = r.bit() == 1
	reserved := r.bits(16)
	if r.err {
		return nil, fmt.Errorf("%w: HEVC VPS truncated", ErrParse)
	}
	if reserved != 0xffff || v.MaxSubLayersMinus1 > 6 {
		return nil, fmt.Errorf("%w: HEVC VPS header", ErrParse)
	}
	// vps_temporal_id_nesting_flag shall be 1 when vps_max_sub_layers_minus1 is 0
	if v.MaxSubLayersMinus1 == 0 && !v.TemporalIDNesting {
		return nil, fmt.Errorf("%w: single-sub-layer VPS without temporal id nesting", ErrParse)
	}
	if maxLayersMinus1 != 0 {
		return nil, fmt.Errorf("%w: vps_max_layers_minus1=%d", ErrUnsupported, maxLayersMinus1)
	}
	v.PTL = parsePTL(r, int(v.MaxSubLayersMinus1))
	if r.err {
		return nil, fmt.Errorf("%w: HEVC VPS truncated", ErrParse)
	}
	return v, nil
}

// HEVCSPS holds the fields of an HEVC SPS needed for hvcC and the sample entry.
type HEVCSPS struct {
	PTL
	VPSID              uint8
	MaxSubLayersMinus1 uint8
	TemporalIDNesting  bool
	SPSID              uint32
	ChromaFormatIDC    uint8
	SeparateColour     bool
	CodedWidth         uint32
	CodedHeight        uint32
	ConfWinLeft        uint32
	ConfWinRight       uint32
	ConfWinTop         uint32
	ConfWinBottom      uint32
	BitDepthLuma       uint8 // real bit depth (minus8 applied)
	BitDepthChroma     uint8
	Width              uint32 // display (after conformance window)
	Height             uint32
}

const maxDim = 65535

// ParseHEVCSPS parses a complete HEVC SPS NAL unit (with 2-byte header) up to
// and including the bit depths.
func ParseHEVCSPS(nal []byte) (*HEVCSPS, error) {
	if typ, err := hevcHeader(nal); err != nil || typ != hevcSPS || len(nal) < 3 {
		return nil, fmt.Errorf("%w: not an HEVC SPS", ErrParse)
	}
	r := newReader(unescape(nal[2:]))
	s := &HEVCSPS{}
	s.VPSID = uint8(r.bits(4))
	s.MaxSubLayersMinus1 = uint8(r.bits(3))
	s.TemporalIDNesting = r.bit() == 1
	if s.MaxSubLayersMinus1 > 6 {
		return nil, fmt.Errorf("%w: sps_max_sub_layers_minus1=%d", ErrParse, s.MaxSubLayersMinus1)
	}
	// sps_temporal_id_nesting_flag shall be 1 when sps_max_sub_layers_minus1 is 0
	if s.MaxSubLayersMinus1 == 0 && !s.TemporalIDNesting {
		return nil, fmt.Errorf("%w: single-sub-layer SPS without temporal id nesting", ErrParse)
	}
	s.PTL = parsePTL(r, int(s.MaxSubLayersMinus1))
	spsID := r.ue()
	chroma := r.ue()
	if !r.err && chroma > 3 {
		return nil, fmt.Errorf("%w: chroma_format_idc=%d", ErrParse, chroma)
	}
	if chroma == 3 {
		s.SeparateColour = r.bit() == 1
	}
	cw, ch := r.ue(), r.ue()
	var l, rr, t, b uint64
	if r.bit() == 1 {
		l, rr, t, b = r.ue(), r.ue(), r.ue(), r.ue()
	}
	bdl, bdc := r.ue(), r.ue()
	if r.err {
		return nil, fmt.Errorf("%w: HEVC SPS truncated", ErrParse)
	}
	if spsID > 15 || bdl > 8 || bdc > 8 {
		return nil, fmt.Errorf("%w: HEVC SPS values out of range", ErrParse)
	}
	if cw == 0 || ch == 0 || cw > maxDim || ch > maxDim || l > maxDim || rr > maxDim || t > maxDim || b > maxDim {
		return nil, fmt.Errorf("%w: HEVC SPS size %dx%d", ErrDimensions, cw, ch)
	}
	s.SPSID = uint32(spsID)
	s.ChromaFormatIDC = uint8(chroma)
	s.CodedWidth, s.CodedHeight = uint32(cw), uint32(ch)
	s.ConfWinLeft, s.ConfWinRight, s.ConfWinTop, s.ConfWinBottom = uint32(l), uint32(rr), uint32(t), uint32(b)
	s.BitDepthLuma = uint8(bdl) + 8
	s.BitDepthChroma = uint8(bdc) + 8

	subW, subH := uint64(1), uint64(1)
	if !s.SeparateColour {
		switch s.ChromaFormatIDC {
		case 1:
			subW, subH = 2, 2
		case 2:
			subW = 2
		}
	}
	cropW := subW * (l + rr)
	cropH := subH * (t + b)
	if cropW >= cw || cropH >= ch {
		return nil, fmt.Errorf("%w: conformance window %dx%d exceeds %dx%d", ErrDimensions, cropW, cropH, cw, ch)
	}
	s.Width = uint32(cw - cropW)
	s.Height = uint32(ch - cropH)
	return s, nil
}

// HEVCPPS holds the ids of an HEVC PPS.
type HEVCPPS struct {
	ID    uint32
	SPSID uint32
}

// ParseHEVCPPS parses an HEVC PPS NAL unit through entropy_coding_sync_enabled_flag
// (the fields that exist in every PPS), so that truncated sets are rejected.
func ParseHEVCPPS(nal []byte) (*HEVCPPS, error) {
	if typ, err := hevcHeader(nal); err != nil || typ != hevcPPS || len(nal) < 3 {
		return nil, fmt.Errorf("%w: not an HEVC PPS", ErrParse)
	}
	r := newReader(unescape(nal[2:]))
	id, spsID := r.ue(), r.ue()
	r.bit()           // dependent_slice_segments_enabled_flag
	r.bit()           // output_flag_present_flag
	r.skip(3)         // num_extra_slice_header_bits
	r.bit()           // sign_data_hiding_enabled_flag
	r.bit()           // cabac_init_present_flag
	r.ue()            // num_ref_idx_l0_default_active_minus1
	r.ue()            // num_ref_idx_l1_default_active_minus1
	r.se()            // init_qp_minus26
	r.bit()           // constrained_intra_pred_flag
	r.bit()           // transform_skip_enabled_flag
	if r.bit() == 1 { // cu_qp_delta_enabled_flag
		r.ue() // diff_cu_qp_delta_depth
	}
	r.se()    // pps_cb_qp_offset
	r.se()    // pps_cr_qp_offset
	r.skip(4) // slice_chroma_qp_offsets_present, weighted_pred, weighted_bipred, transquant_bypass
	r.skip(2) // tiles_enabled_flag, entropy_coding_sync_enabled_flag
	if r.err {
		return nil, fmt.Errorf("%w: HEVC PPS truncated", ErrParse)
	}
	if id > 63 || spsID > 15 {
		return nil, fmt.Errorf("%w: HEVC PPS ids %d/%d out of range", ErrParse, id, spsID)
	}
	return &HEVCPPS{ID: uint32(id), SPSID: uint32(spsID)}, nil
}

// H264SPS holds the fields of an H.264 SPS needed for avcC and the sample entry.
type H264SPS struct {
	ProfileIDC      uint8
	ConstraintFlags uint8
	LevelIDC        uint8
	SPSID           uint32
	ChromaFormatIDC uint8
	SeparateColour  bool
	BitDepthLuma    uint8 // real bit depth
	BitDepthChroma  uint8
	FrameMbsOnly    bool
	MaxNumRefFrames uint32
	CropLeft        uint32
	CropRight       uint32
	CropTop         uint32
	CropBottom      uint32
	Width           uint32 // display (after cropping)
	Height          uint32
}

// h264HighProfile lists the profile_idc values whose SPS carries chroma format
// and bit depth, and for which avcC carries the extension fields.
func h264HighProfile(p uint8) bool {
	switch p {
	case 100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135:
		return true
	}
	return false
}

// h264SupportedProfile reports whether avcC can describe the profile: 66, 77
// and 88 have no extension fields, the high list always has them.
func h264SupportedProfile(p uint8) bool {
	return p == 66 || p == 77 || p == 88 || h264HighProfile(p)
}

func skipScalingList(r *bitReader, size int) {
	last, next := int64(8), int64(8)
	for j := 0; j < size; j++ {
		if next != 0 {
			delta := r.se()
			if delta < -128 || delta > 127 {
				r.err = true
				return
			}
			next = (last + delta + 256) % 256
		}
		if next != 0 {
			last = next
		}
		if r.err {
			return
		}
	}
}

// ParseH264SPS parses a complete H.264 SPS NAL unit (with 1-byte header)
// through vui_parameters_present_flag.
func ParseH264SPS(nal []byte) (*H264SPS, error) {
	if typ, err := h264Header(nal); err != nil || typ != h264SPS || len(nal) < 5 {
		return nil, fmt.Errorf("%w: not an H.264 SPS", ErrParse)
	}
	r := newReader(unescape(nal[1:]))
	s := &H264SPS{}
	s.ProfileIDC = uint8(r.bits(8))
	s.ConstraintFlags = uint8(r.bits(8))
	s.LevelIDC = uint8(r.bits(8))
	if !r.err && !h264SupportedProfile(s.ProfileIDC) {
		return nil, fmt.Errorf("%w: H.264 profile_idc=%d", ErrUnsupported, s.ProfileIDC)
	}
	spsID := r.ue()
	chroma, bdl, bdc := uint64(1), uint64(0), uint64(0)
	if h264HighProfile(s.ProfileIDC) {
		chroma = r.ue()
		if !r.err && chroma > 3 {
			return nil, fmt.Errorf("%w: chroma_format_idc=%d", ErrParse, chroma)
		}
		if chroma == 3 {
			s.SeparateColour = r.bit() == 1
		}
		bdl, bdc = r.ue(), r.ue()
		if !r.err && (bdl > 6 || bdc > 6) {
			return nil, fmt.Errorf("%w: H.264 bit depth out of range", ErrParse)
		}
		r.bit() // qpprime_y_zero_transform_bypass_flag
		if r.bit() == 1 {
			lists := 8
			if chroma == 3 {
				lists = 12
			}
			for i := 0; i < lists && !r.err; i++ {
				if r.bit() == 1 {
					if i < 6 {
						skipScalingList(r, 16)
					} else {
						skipScalingList(r, 64)
					}
				}
			}
		}
	}
	log2FrameNum := r.ue()
	pocType := r.ue()
	var pocLSB uint64
	switch pocType {
	case 0:
		pocLSB = r.ue()
	case 1:
		r.bit()
		r.se()
		r.se()
		n := r.ue()
		if !r.err && n > 255 {
			return nil, fmt.Errorf("%w: num_ref_frames_in_pic_order_cnt_cycle=%d", ErrParse, n)
		}
		for i := uint64(0); i < n && !r.err; i++ {
			r.se()
		}
	case 2:
	default:
		if !r.err {
			return nil, fmt.Errorf("%w: pic_order_cnt_type=%d", ErrParse, pocType)
		}
	}
	maxRef := r.ue()
	r.bit() // gaps_in_frame_num_value_allowed_flag
	wMbs, hMap := r.ue(), r.ue()
	s.FrameMbsOnly = r.bit() == 1
	if !s.FrameMbsOnly {
		r.bit() // mb_adaptive_frame_field_flag
	}
	r.bit() // direct_8x8_inference_flag
	var cl, cr, ct, cb uint64
	if r.bit() == 1 {
		cl, cr, ct, cb = r.ue(), r.ue(), r.ue(), r.ue()
	}
	r.bit() // vui_parameters_present_flag
	if r.err {
		return nil, fmt.Errorf("%w: H.264 SPS truncated", ErrParse)
	}
	if spsID > 31 || log2FrameNum > 12 || pocLSB > 12 || maxRef > 16 {
		return nil, fmt.Errorf("%w: H.264 SPS values out of range", ErrParse)
	}
	if wMbs > 4095 || hMap > 4095 || cl > maxDim || cr > maxDim || ct > maxDim || cb > maxDim {
		return nil, fmt.Errorf("%w: H.264 SPS size out of range", ErrDimensions)
	}
	s.SPSID = uint32(spsID)
	s.ChromaFormatIDC = uint8(chroma)
	s.BitDepthLuma, s.BitDepthChroma = uint8(bdl)+8, uint8(bdc)+8
	s.MaxNumRefFrames = uint32(maxRef)
	s.CropLeft, s.CropRight, s.CropTop, s.CropBottom = uint32(cl), uint32(cr), uint32(ct), uint32(cb)

	subW, subH := uint64(1), uint64(1)
	if !s.SeparateColour {
		switch s.ChromaFormatIDC {
		case 1:
			subW, subH = 2, 2
		case 2:
			subW = 2
		}
	}
	cropY := subH
	mapUnitH := uint64(1)
	if !s.FrameMbsOnly {
		cropY *= 2
		mapUnitH = 2
	}
	cropW := subW * (cl + cr)
	cropH := cropY * (ct + cb)
	fullW := (wMbs + 1) * 16
	fullH := mapUnitH * (hMap + 1) * 16
	if cropW >= fullW || cropH >= fullH {
		return nil, fmt.Errorf("%w: crop %dx%d exceeds %dx%d", ErrDimensions, cropW, cropH, fullW, fullH)
	}
	s.Width = uint32(fullW - cropW)
	s.Height = uint32(fullH - cropH)
	return s, nil
}

// H264PPS holds the ids of an H.264 PPS.
type H264PPS struct {
	ID    uint32
	SPSID uint32
}

// ParseH264PPS parses an H.264 PPS NAL unit through redundant_pic_cnt_present_flag.
// Slice groups (FMO) are not supported.
func ParseH264PPS(nal []byte) (*H264PPS, error) {
	if typ, err := h264Header(nal); err != nil || typ != h264PPS || len(nal) < 3 {
		return nil, fmt.Errorf("%w: not an H.264 PPS", ErrParse)
	}
	r := newReader(unescape(nal[1:]))
	id, spsID := r.ue(), r.ue()
	r.bit() // entropy_coding_mode_flag
	r.bit() // bottom_field_pic_order_in_frame_present_flag
	groups := r.ue()
	r.ue()    // num_ref_idx_l0_default_active_minus1
	r.ue()    // num_ref_idx_l1_default_active_minus1
	r.bit()   // weighted_pred_flag
	r.skip(2) // weighted_bipred_idc
	r.se()    // pic_init_qp_minus26
	r.se()    // pic_init_qs_minus26
	r.se()    // chroma_qp_index_offset
	r.skip(3) // deblocking_filter_control_present, constrained_intra_pred, redundant_pic_cnt_present
	if r.err {
		return nil, fmt.Errorf("%w: H.264 PPS truncated", ErrParse)
	}
	if groups != 0 {
		return nil, fmt.Errorf("%w: slice groups (FMO)", ErrUnsupported)
	}
	if id > 255 || spsID > 31 {
		return nil, fmt.Errorf("%w: H.264 PPS ids %d/%d out of range", ErrParse, id, spsID)
	}
	return &H264PPS{ID: uint32(id), SPSID: uint32(spsID)}, nil
}

// sliceInfo is the prefix of a slice header needed for random access checks.
type sliceInfo struct {
	First bool // first slice (segment) of a picture
	PPSID uint32
}

func prefix(b []byte, n int) []byte {
	if len(b) > n {
		b = b[:n]
	}
	return b
}

// parseHEVCSlice reads first_slice_segment_in_pic_flag, no_output_of_prior_pics_flag
// (IRAP) and slice_pic_parameter_set_id of a slice segment NAL unit.
func parseHEVCSlice(nal []byte, typ byte) (sliceInfo, error) {
	if len(nal) < 3 {
		return sliceInfo{}, fmt.Errorf("%w: HEVC slice without payload", ErrBadAU)
	}
	r := newReader(unescape(prefix(nal[2:], 16)))
	var s sliceInfo
	s.First = r.bit() == 1
	if typ >= 16 && typ <= 23 {
		r.bit()
	}
	id := r.ue()
	if r.err || id > 63 {
		return sliceInfo{}, fmt.Errorf("%w: HEVC slice header prefix", ErrBadAU)
	}
	s.PPSID = uint32(id)
	return s, nil
}

// parseH264Slice reads first_mb_in_slice, slice_type and pic_parameter_set_id.
// idr additionally requires an I or SI slice type.
func parseH264Slice(nal []byte, idr bool) (sliceInfo, error) {
	if len(nal) < 2 {
		return sliceInfo{}, fmt.Errorf("%w: H.264 slice without payload", ErrBadAU)
	}
	r := newReader(unescape(prefix(nal[1:], 16)))
	first := r.ue()
	st := r.ue()
	id := r.ue()
	if r.err || st > 9 || id > 255 {
		return sliceInfo{}, fmt.Errorf("%w: H.264 slice header prefix", ErrBadAU)
	}
	if idr && st%5 != 2 && st%5 != 4 {
		return sliceInfo{}, fmt.Errorf("%w: IDR slice with slice_type %d", ErrBadAU, st)
	}
	return sliceInfo{First: first == 0, PPSID: uint32(id)}, nil
}
