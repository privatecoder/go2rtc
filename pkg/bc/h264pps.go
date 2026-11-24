package bc

import (
	"bytes"
	mathbits "math/bits"

	"github.com/AlexxIT/go2rtc/pkg/bits"
)

// completePPS checks the PPS syntax, including slice group maps and optional
// scaling lists, before these bytes can be repeated on later keyframes.
func completePPS(nal, sps []byte) bool {
	if nal[0]&0x60 == 0 || nal[0]&0x80 != 0 {
		return false
	}
	// Annex B can leave trailing_zero_8bits after the RBSP stop bit.
	data := bytes.TrimRight(rbspBytes(nal, len(nal)-1), "\x00")
	if len(data) == 0 {
		return false
	}
	stop := len(data)*8 - 1 - mathbits.TrailingZeros8(data[len(data)-1])

	r := bits.NewReader(data)
	r.ReadUEGolomb() // PPS and SPS IDs were checked by the caller
	r.ReadUEGolomb()
	r.ReadBits(2) // entropy coding and bottom-field POC flags
	if !readSliceGroups(r) {
		return false
	}
	if r.ReadUEGolomb() > 31 || r.ReadUEGolomb() > 31 {
		return false
	}
	r.ReadBit() // weighted_pred_flag
	if r.ReadBits(2) > 2 {
		return false
	}
	r.ReadSEGolomb() // pic_init_qp_minus26
	r.ReadSEGolomb() // pic_init_qs_minus26
	r.ReadSEGolomb() // chroma_qp_index_offset
	r.ReadBits(3)    // deblocking, constrained intra prediction, redundant pictures
	if r.EOF || ppsBitPos(r) > stop {
		return false
	}
	if ppsBitPos(r) == stop {
		return true
	}

	transform8 := r.ReadBit() != 0
	matrices := r.ReadBit() != 0
	if matrices {
		for range 6 {
			readPPSScalingList(r, 16)
		}
		if transform8 {
			for range 2 {
				readPPSScalingList(r, 64)
			}
			// Before the SPS arrives either layout can be complete. learn checks
			// the cached definition again when the referenced SPS becomes known.
			if sps == nil {
				short := *r
				if ppsExtensionEnds(&short, stop) {
					return true
				}
			}
			if sps == nil || h264Chroma444(sps) {
				for range 4 {
					readPPSScalingList(r, 64)
				}
			}
		}
	}
	return ppsExtensionEnds(r, stop)
}

func ppsBitPos(r *bits.Reader) int {
	pos, left := r.Pos()
	return (pos+1)*8 - int(left)
}

func ppsExtensionEnds(r *bits.Reader, stop int) bool {
	offset := r.ReadSEGolomb()
	return !r.EOF && offset >= -12 && offset <= 12 && ppsBitPos(r) == stop
}

// Read the variable-length slice-group fields before the mandatory PPS tail.
func readSliceGroups(r *bits.Reader) bool {
	last := r.ReadUEGolomb() // num_slice_groups_minus1
	if last == 0 {
		return true
	}
	if last > 7 {
		return false
	}
	switch r.ReadUEGolomb() {
	case 0:
		for range last + 1 {
			r.ReadUEGolomb() // run_length_minus1
		}
	case 1: // dispersed map, no further fields
	case 2:
		for range last {
			r.ReadUEGolomb() // top_left
			r.ReadUEGolomb() // bottom_right
		}
	case 3, 4, 5:
		if last != 1 {
			return false
		}
		r.ReadBit()
		r.ReadUEGolomb() // change direction and rate
	case 6:
		sizeMinus1 := r.ReadUEGolomb()
		width := byte(mathbits.Len32(last))
		// The explicit map is bounded by available input, even on a corrupt size.
		for i := uint64(0); i <= uint64(sizeMinus1); i++ {
			if r.ReadBits(width) > last || r.EOF {
				return false
			}
		}
	default:
		return false
	}
	return !r.EOF
}

func readPPSScalingList(r *bits.Reader, size int) {
	if r.ReadBit() == 0 {
		return
	}
	scale := int32(8)
	for range size {
		delta := r.ReadSEGolomb()
		scale = (scale + delta + 256) & 255
		if scale == 0 || r.EOF {
			break
		}
	}
}

func h264Chroma444(sps []byte) bool {
	r := bits.NewReader(rbspHead(sps))
	switch r.ReadUint8() {
	case 44, 83, 86, 100, 110, 118, 122, 128, 134, 135, 138, 139, 144, 244:
		r.ReadUint16()   // constraints and level
		r.ReadUEGolomb() // SPS ID
		return r.ReadUEGolomb() == 3 && !r.EOF
	default:
		return false
	}
}
