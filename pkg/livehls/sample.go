package livehls

import (
	"encoding/binary"
	"fmt"
)

// SampleInfo is the result of preparing one access unit for an fMP4 sample.
type SampleInfo struct {
	Codec    Codec     // codec the AU was prepared for; Config.CheckKey compares it
	Data     []byte    // length-prefixed NAL units without parameter sets, AUDs and filler NALs; fresh slice
	Key      bool      // first VCL is an IDR first slice and all other VCLs continue the same IDR picture
	CRA      bool      // HEVC: the first VCL is a CRA; not reported as Key in this stage
	Params   ParamSets // parameter sets found in the AU (copies)
	SlicePPS []uint32  // PPS ids referenced by the IDR slices (key AUs only); see Config.CheckKey
}

// seiHasFiller reports whether an SEI RBSP (without NAL header, unescaped)
// contains a filler payload message (payloadType 3). The RBSP must hold at
// least one message and end with the stop bit byte 0x80; anything else is
// malformed (ErrBadAU). All arithmetic is done in uint64 and bounds are
// checked before values are converted to indexes, so 32-bit hosts are safe.
func seiHasFiller(rbsp []byte) (bool, error) {
	n := uint64(len(rbsp))
	p := uint64(0)
	readVar := func() (uint64, bool) {
		v := uint64(0)
		for {
			if p >= n {
				return 0, false
			}
			b := rbsp[p]
			p++
			v += uint64(b)
			if b != 0xFF {
				return v, true
			}
		}
	}
	messages := 0
	filler := false
	for {
		if p >= n {
			return false, fmt.Errorf("%w: SEI without rbsp trailing bits", ErrBadAU)
		}
		if p == n-1 && rbsp[p] == 0x80 {
			if messages == 0 {
				return false, fmt.Errorf("%w: SEI without messages", ErrBadAU)
			}
			return filler, nil
		}
		typ, ok := readVar()
		if !ok {
			return false, fmt.Errorf("%w: truncated SEI payload type", ErrBadAU)
		}
		size, ok := readVar()
		if !ok {
			return false, fmt.Errorf("%w: truncated SEI payload size", ErrBadAU)
		}
		if size > n-p {
			return false, fmt.Errorf("%w: SEI payload size %d exceeds %d remaining bytes", ErrBadAU, size, n-p)
		}
		if typ == 3 {
			filler = true
		}
		p += size
		messages++
	}
}

// PrepareSampleInfo splits an AVCC access unit, validates NAL headers, collects
// parameter sets, drops parameter sets, AUD and filler NAL units and re-emits
// every other NAL unit byte-identical. AUs with filler-payload SEI messages or
// AVC SPS extensions are rejected (ErrUnsupported); SEI is never rewritten.
//
// Random access is decided by the first VCL NAL unit: it must be an IDR slice
// with the first-slice flag, every later VCL NAL unit must be a slice of the
// same IDR type that does not start a new picture. An IDR slice after a
// non-IDR first VCL, or any other mixture in a key AU, is ErrBadAU.
func PrepareSampleInfo(codec Codec, au []byte) (SampleInfo, error) {
	var info SampleInfo
	nals, err := SplitAU(au)
	if err != nil {
		return info, err
	}
	out := make([]byte, 0, len(au))
	vcl := false
	var firstType byte
	for _, n := range nals {
		keep := true
		switch codec {
		case CodecHEVC:
			t, err := hevcHeader(n)
			if err != nil {
				return SampleInfo{}, err
			}
			switch {
			case t == hevcVPS:
				info.Params.VPS = append(info.Params.VPS, append([]byte(nil), n...))
				keep = false
			case t == hevcSPS:
				info.Params.SPS = append(info.Params.SPS, append([]byte(nil), n...))
				keep = false
			case t == hevcPPS:
				info.Params.PPS = append(info.Params.PPS, append([]byte(nil), n...))
				keep = false
			case t == hevcAUD || t == hevcFiller:
				keep = false
			case t == hevcSEIPre || t == hevcSEISuf:
				filler, err := seiHasFiller(unescape(n[2:]))
				if err != nil {
					return SampleInfo{}, err
				}
				if filler {
					return SampleInfo{}, fmt.Errorf("%w: filler payload SEI", ErrUnsupported)
				}
			case t <= 31:
				if len(n) < 3 {
					return SampleInfo{}, fmt.Errorf("%w: HEVC slice without payload", ErrBadAU)
				}
				idr := t == hevcIDRWRADL || t == hevcIDRNLP
				switch {
				case !vcl:
					firstType = t
					if idr {
						si, err := parseHEVCIDR(n, t)
						if err != nil {
							return SampleInfo{}, err
						}
						if !si.First {
							return SampleInfo{}, fmt.Errorf("%w: AU does not start with a first slice segment", ErrBadAU)
						}
						info.Key = true
						info.SlicePPS = appendUnique(info.SlicePPS, si.PPSID)
					}
					if t == hevcCRA {
						info.CRA = true
					}
				case info.Key:
					if t != firstType {
						return SampleInfo{}, fmt.Errorf("%w: NAL type %d in IDR picture of type %d", ErrBadAU, t, firstType)
					}
					si, err := parseHEVCIDR(n, t)
					if err != nil {
						return SampleInfo{}, err
					}
					if si.First {
						return SampleInfo{}, fmt.Errorf("%w: second picture in key AU", ErrBadAU)
					}
					// all slice segments of a picture use the same PPS
					if si.PPSID != info.SlicePPS[0] {
						return SampleInfo{}, fmt.Errorf("%w: PPS changes within a picture", ErrBadAU)
					}
				case idr:
					return SampleInfo{}, fmt.Errorf("%w: IDR slice after non-IDR slice", ErrBadAU)
				}
				vcl = true
			}
		case CodecH264:
			t, err := h264Header(n)
			if err != nil {
				return SampleInfo{}, err
			}
			switch t {
			case h264SPS:
				info.Params.SPS = append(info.Params.SPS, append([]byte(nil), n...))
				keep = false
			case h264PPS:
				info.Params.PPS = append(info.Params.PPS, append([]byte(nil), n...))
				keep = false
			case h264AUD, h264Filler:
				keep = false
			case h264SPSExt:
				return SampleInfo{}, fmt.Errorf("%w: AVC SPS extension", ErrUnsupported)
			case h264SEI:
				if len(n) < 2 {
					return SampleInfo{}, fmt.Errorf("%w: empty SEI", ErrBadAU)
				}
				filler, err := seiHasFiller(unescape(n[1:]))
				if err != nil {
					return SampleInfo{}, err
				}
				if filler {
					return SampleInfo{}, fmt.Errorf("%w: filler payload SEI", ErrUnsupported)
				}
			case 1, 2, 3, 4, 5:
				if len(n) < 2 {
					return SampleInfo{}, fmt.Errorf("%w: H.264 slice without payload", ErrBadAU)
				}
				idr := t == h264IDR
				switch {
				case !vcl:
					if idr {
						if n[0]>>5&3 == 0 {
							return SampleInfo{}, fmt.Errorf("%w: IDR with nal_ref_idc 0", ErrBadAU)
						}
						si, err := parseH264Slice(n, true)
						if err != nil {
							return SampleInfo{}, err
						}
						if !si.First {
							return SampleInfo{}, fmt.Errorf("%w: AU does not start with first_mb_in_slice=0", ErrBadAU)
						}
						info.Key = true
						info.SlicePPS = appendUnique(info.SlicePPS, si.PPSID)
					}
				case info.Key:
					if !idr {
						return SampleInfo{}, fmt.Errorf("%w: non-IDR slice in IDR picture", ErrBadAU)
					}
					if n[0]>>5&3 == 0 {
						return SampleInfo{}, fmt.Errorf("%w: IDR with nal_ref_idc 0", ErrBadAU)
					}
					si, err := parseH264Slice(n, true)
					if err != nil {
						return SampleInfo{}, err
					}
					if si.First {
						return SampleInfo{}, fmt.Errorf("%w: second picture in key AU", ErrBadAU)
					}
					// a PPS change between slices would start a new picture
					if si.PPSID != info.SlicePPS[0] {
						return SampleInfo{}, fmt.Errorf("%w: PPS changes within a picture", ErrBadAU)
					}
				case idr:
					return SampleInfo{}, fmt.Errorf("%w: IDR slice after non-IDR slice", ErrBadAU)
				}
				vcl = true
			}
		default:
			return SampleInfo{}, fmt.Errorf("%w: codec %d", ErrUnsupported, codec)
		}
		if keep {
			out = binary.BigEndian.AppendUint32(out, uint32(len(n)))
			out = append(out, n...)
		}
	}
	if !vcl {
		return SampleInfo{}, ErrNoVCL
	}
	info.Data = out
	info.Codec = codec
	return info, nil
}

// parseHEVCIDR checks the IDR-specific header constraint (nuh_temporal_id_plus1
// == 1) and parses the slice header prefix.
func parseHEVCIDR(n []byte, t byte) (sliceInfo, error) {
	if n[1]&7 != 1 {
		return sliceInfo{}, fmt.Errorf("%w: IDR with nuh_temporal_id_plus1 %d", ErrBadAU, n[1]&7)
	}
	return parseHEVCSlice(n, t)
}

func appendUnique(s []uint32, v uint32) []uint32 {
	for _, x := range s {
		if x == v {
			return s
		}
	}
	return append(s, v)
}

// PrepareSample is PrepareSampleInfo without the CRA flag and slice PPS ids.
func PrepareSample(codec Codec, au []byte) (data []byte, key bool, params ParamSets, err error) {
	info, err := PrepareSampleInfo(codec, au)
	if err != nil {
		return nil, false, ParamSets{}, err
	}
	return info.Data, info.Key, info.Params, nil
}
