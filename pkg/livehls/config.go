package livehls

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"sort"
)

// ParamSets are the parameter set NAL units (without length prefix) of an access unit.
type ParamSets struct {
	VPS [][]byte // HEVC only
	SPS [][]byte
	PPS [][]byte
}

// Empty reports whether no parameter set was found.
func (p ParamSets) Empty() bool {
	return len(p.VPS) == 0 && len(p.SPS) == 0 && len(p.PPS) == 0
}

// Config is a validated codec configuration: codec, display size and the
// hvcC/avcC record belong together. Only NewConfig creates a usable Config;
// BuildInit rejects hand-built or modified values.
type Config struct {
	Codec  Codec
	Width  uint32 // display width
	Height uint32 // display height
	Record []byte // hvcC / avcC payload

	pps  map[uint32]struct{} // PPS ids included in Record
	nals map[string]struct{} // every parameter set NAL unit of Record, by content
	sum  [sha256.Size]byte
}

// HasNAL reports whether the NAL unit is byte-identical to one of the
// configuration's parameter sets.
func (c Config) HasNAL(n []byte) bool {
	_, ok := c.nals[string(n)]
	return ok
}

// ContainsSets reports whether every given parameter set is byte-identical to
// one of the configuration's sets (so same type, id and bytes). Identical
// subsets are repeats of the active configuration; anything else (different
// bytes for an id, or an id the configuration does not have) is a change.
func (c Config) ContainsSets(ps ParamSets) bool {
	for _, list := range [][][]byte{ps.VPS, ps.SPS, ps.PPS} {
		for _, n := range list {
			if _, ok := c.nals[string(n)]; !ok {
				return false
			}
		}
	}
	return true
}

func (c Config) checksum() [sha256.Size]byte {
	h := sha256.New()
	h.Write([]byte{byte(c.Codec), byte(c.Width >> 24), byte(c.Width >> 16), byte(c.Width >> 8), byte(c.Width),
		byte(c.Height >> 24), byte(c.Height >> 16), byte(c.Height >> 8), byte(c.Height)})
	h.Write(c.Record)
	var s [sha256.Size]byte
	copy(s[:], h.Sum(nil))
	return s
}

// Valid reports whether c was produced by NewConfig and is unmodified.
func (c Config) Valid() bool {
	return len(c.Record) > 0 && c.sum == c.checksum()
}

// CheckKey verifies that the slice headers of a key access unit refer to a PPS
// included in the configuration (which resolves to its SPS and VPS).
func (c Config) CheckKey(info SampleInfo) error {
	if !c.Valid() {
		return fmt.Errorf("%w: invalid Config", ErrMissingParams)
	}
	if info.Codec != c.Codec {
		return fmt.Errorf("%w: sample codec %v, configuration codec %v", ErrInconsistent, info.Codec, c.Codec)
	}
	if info.Key && len(info.SlicePPS) == 0 {
		return fmt.Errorf("%w: key frame without slice PPS reference", ErrBadAU)
	}
	for _, id := range info.SlicePPS {
		if _, ok := c.pps[id]; !ok {
			return fmt.Errorf("%w: slice refers to PPS %d not in configuration", ErrInconsistent, id)
		}
	}
	return nil
}

// NewConfig validates parameter sets and builds the decoder configuration
// record. All given sets must describe one single-layer configuration:
// byte-identical repeats are merged, conflicting definitions of one id,
// dangling references, or SPSs that disagree on profile, tier, bit depth,
// chroma format or display size are rejected.
func NewConfig(codec Codec, ps ParamSets) (Config, error) {
	var c Config
	var err error
	switch codec {
	case CodecHEVC:
		c, err = newHEVCConfig(ps)
	case CodecH264:
		c, err = newAVCConfig(ps)
	default:
		return Config{}, fmt.Errorf("%w: codec %d", ErrUnsupported, codec)
	}
	if err != nil {
		return Config{}, err
	}
	if c.Width == 0 || c.Height == 0 || c.Width > maxDim || c.Height > maxDim {
		return Config{}, fmt.Errorf("%w: %dx%d", ErrDimensions, c.Width, c.Height)
	}
	c.nals = map[string]struct{}{}
	for _, list := range [][][]byte{ps.VPS, ps.SPS, ps.PPS} {
		for _, n := range list {
			c.nals[string(n)] = struct{}{}
		}
	}
	c.sum = c.checksum()
	return c, nil
}

type indexed[T any] struct {
	nal []byte
	v   T
}

// indexSets indexes NAL units by their parameter set id: exact repeats are
// merged, conflicting definitions of one id are an error.
func indexSets[T any](kind string, nals [][]byte, parse func([]byte) (uint32, T, error)) (map[uint32]indexed[T], error) {
	m := map[uint32]indexed[T]{}
	for _, n := range nals {
		id, v, err := parse(n)
		if err != nil {
			return nil, err
		}
		if len(n) > 0xffff {
			return nil, fmt.Errorf("%w: %s too large", ErrParse, kind)
		}
		if old, ok := m[id]; ok {
			if !bytes.Equal(old.nal, n) {
				return nil, fmt.Errorf("%w: conflicting %s definitions for id %d", ErrInconsistent, kind, id)
			}
			continue
		}
		m[id] = indexed[T]{nal: n, v: v}
	}
	return m, nil
}

func sortedIDs[T any](m map[uint32]indexed[T]) []uint32 {
	ids := make([]uint32, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func nalsByID[T any](m map[uint32]indexed[T]) [][]byte {
	var out [][]byte
	for _, id := range sortedIDs(m) {
		out = append(out, m[id].nal)
	}
	return out
}

func appendArray(b []byte, typ byte, nals [][]byte) []byte {
	b = append(b, 0x80|typ, byte(len(nals)>>8), byte(len(nals)))
	for _, n := range nals {
		b = append(b, byte(len(n)>>8), byte(len(n)))
		b = append(b, n...)
	}
	return b
}

func newHEVCConfig(ps ParamSets) (Config, error) {
	vpsM, err := indexSets("VPS", ps.VPS, func(n []byte) (uint32, *HEVCVPS, error) {
		v, err := ParseHEVCVPS(n)
		if err != nil {
			return 0, nil, err
		}
		return uint32(v.ID), v, nil
	})
	if err != nil {
		return Config{}, err
	}
	spsM, err := indexSets("SPS", ps.SPS, func(n []byte) (uint32, *HEVCSPS, error) {
		s, err := ParseHEVCSPS(n)
		if err != nil {
			return 0, nil, err
		}
		return s.SPSID, s, nil
	})
	if err != nil {
		return Config{}, err
	}
	ppsM, err := indexSets("PPS", ps.PPS, func(n []byte) (uint32, *HEVCPPS, error) {
		p, err := ParseHEVCPPS(n)
		if err != nil {
			return 0, nil, err
		}
		return p.ID, p, nil
	})
	if err != nil {
		return Config{}, err
	}
	if len(vpsM) == 0 || len(spsM) == 0 || len(ppsM) == 0 {
		return Config{}, fmt.Errorf("%w: need VPS, SPS and PPS (have %d/%d/%d)", ErrMissingParams, len(vpsM), len(spsM), len(ppsM))
	}

	spsIDs := sortedIDs(spsM)
	first := spsM[spsIDs[0]].v
	level, compat, cons := first.LevelIDC, first.Compatibility, first.Constraints
	nested, maxSub := first.TemporalIDNesting, first.MaxSubLayersMinus1
	for _, id := range spsIDs {
		s := spsM[id].v
		v, ok := vpsM[uint32(s.VPSID)]
		if !ok {
			return Config{}, fmt.Errorf("%w: SPS %d refers to missing VPS %d", ErrInconsistent, s.SPSID, s.VPSID)
		}
		if s.MaxSubLayersMinus1 > v.v.MaxSubLayersMinus1 {
			return Config{}, fmt.Errorf("%w: SPS %d has %d sub-layers, VPS %d allows %d", ErrInconsistent,
				s.SPSID, s.MaxSubLayersMinus1+1, s.VPSID, v.v.MaxSubLayersMinus1+1)
		}
		if v.v.TemporalIDNesting && !s.TemporalIDNesting {
			return Config{}, fmt.Errorf("%w: SPS %d temporal id nesting contradicts VPS %d", ErrInconsistent, s.SPSID, s.VPSID)
		}
		if s.ProfileSpace != first.ProfileSpace || s.Tier != first.Tier || s.ProfileIDC != first.ProfileIDC ||
			s.BitDepthLuma != first.BitDepthLuma || s.BitDepthChroma != first.BitDepthChroma ||
			s.ChromaFormatIDC != first.ChromaFormatIDC || s.SeparateColour != first.SeparateColour ||
			s.Width != first.Width || s.Height != first.Height {
			return Config{}, fmt.Errorf("%w: SPS %d differs from SPS %d in profile/tier/depth/chroma/size", ErrInconsistent, s.SPSID, first.SPSID)
		}
		level = max(level, s.LevelIDC)
		compat &= s.Compatibility
		cons &= s.Constraints
		nested = nested && s.TemporalIDNesting
		maxSub = max(maxSub, s.MaxSubLayersMinus1)
	}
	for _, id := range sortedIDs(vpsM) {
		v := vpsM[id].v
		if v.ProfileSpace != first.ProfileSpace || v.Tier != first.Tier || v.ProfileIDC != first.ProfileIDC {
			return Config{}, fmt.Errorf("%w: VPS %d profile/tier differs from SPS", ErrInconsistent, v.ID)
		}
		level = max(level, v.LevelIDC)
		compat &= v.Compatibility
		cons &= v.Constraints
		nested = nested && v.TemporalIDNesting
	}
	for _, id := range sortedIDs(ppsM) {
		p := ppsM[id].v
		if _, ok := spsM[p.SPSID]; !ok {
			return Config{}, fmt.Errorf("%w: PPS %d refers to missing SPS %d", ErrInconsistent, p.ID, p.SPSID)
		}
	}
	// hvcC has 3 bits for bit_depth_minus8.
	if first.BitDepthLuma-8 > 7 || first.BitDepthChroma-8 > 7 {
		return Config{}, fmt.Errorf("%w: bit depth %d/%d not representable in hvcC", ErrUnsupported, first.BitDepthLuma, first.BitDepthChroma)
	}

	b := make([]byte, 0, 128)
	b = append(b, 1, first.ProfileSpace<<6|first.Tier<<5|first.ProfileIDC)
	b = append(b, byte(compat>>24), byte(compat>>16), byte(compat>>8), byte(compat))
	for i := 40; i >= 0; i -= 8 {
		b = append(b, byte(cons>>uint(i)))
	}
	b = append(b, level)
	b = append(b, 0xF0, 0x00) // min_spatial_segmentation_idc = 0
	b = append(b, 0xFC)       // parallelismType = 0
	b = append(b, 0xFC|first.ChromaFormatIDC)
	b = append(b, 0xF8|(first.BitDepthLuma-8), 0xF8|(first.BitDepthChroma-8))
	b = append(b, 0, 0) // avgFrameRate
	n := byte(0)
	if nested {
		n = 1
	}
	b = append(b, (maxSub+1)<<3|n<<2|3)
	b = append(b, 3)
	b = appendArray(b, hevcVPS, nalsByID(vpsM))
	b = appendArray(b, hevcSPS, nalsByID(spsM))
	b = appendArray(b, hevcPPS, nalsByID(ppsM))

	c := Config{Codec: CodecHEVC, Width: first.Width, Height: first.Height, Record: b, pps: map[uint32]struct{}{}}
	for id := range ppsM {
		c.pps[id] = struct{}{}
	}
	return c, nil
}

// avcLevel1b is the rank of level 1b: above level 1 (100), below level 1.1 (110).
const avcLevel1b = 105

// avcLevelRank decodes an SPS level into a comparable rank (level*10). Level 1b
// is level_idc 11 with constraint_set3_flag for Baseline/Main/Extended and
// level_idc 9 for the high profiles.
func avcLevelRank(s *H264SPS) int {
	baseline := s.ProfileIDC == 66 || s.ProfileIDC == 77 || s.ProfileIDC == 88
	if (baseline && s.LevelIDC == 11 && s.ConstraintFlags&0x10 != 0) || (!baseline && s.LevelIDC == 9) {
		return avcLevel1b
	}
	return int(s.LevelIDC) * 10
}

func newAVCConfig(ps ParamSets) (Config, error) {
	if len(ps.VPS) != 0 {
		return Config{}, fmt.Errorf("%w: VPS in H.264 parameter sets", ErrInconsistent)
	}
	spsM, err := indexSets("SPS", ps.SPS, func(n []byte) (uint32, *H264SPS, error) {
		s, err := ParseH264SPS(n)
		if err != nil {
			return 0, nil, err
		}
		return s.SPSID, s, nil
	})
	if err != nil {
		return Config{}, err
	}
	ppsM, err := indexSets("PPS", ps.PPS, func(n []byte) (uint32, *H264PPS, error) {
		p, err := ParseH264PPS(n)
		if err != nil {
			return 0, nil, err
		}
		return p.ID, p, nil
	})
	if err != nil {
		return Config{}, err
	}
	if len(spsM) == 0 || len(ppsM) == 0 {
		return Config{}, fmt.Errorf("%w: need SPS and PPS (have %d/%d)", ErrMissingParams, len(spsM), len(ppsM))
	}
	// avcC has a 5-bit SPS count: 31 is the maximum and 32 the first
	// unrepresentable count (it would wrap into the reserved bits); the PPS count has 8 bits.
	if len(spsM) > 31 || len(ppsM) > 255 {
		return Config{}, fmt.Errorf("%w: %d SPS / %d PPS exceed avcC array limits", ErrUnsupported, len(spsM), len(ppsM))
	}

	spsIDs := sortedIDs(spsM)
	first := spsM[spsIDs[0]].v
	compat := first.ConstraintFlags
	maxRank := avcLevelRank(first)
	for _, id := range spsIDs {
		s := spsM[id].v
		if s.ProfileIDC != first.ProfileIDC || s.BitDepthLuma != first.BitDepthLuma || s.BitDepthChroma != first.BitDepthChroma ||
			s.ChromaFormatIDC != first.ChromaFormatIDC || s.SeparateColour != first.SeparateColour ||
			s.Width != first.Width || s.Height != first.Height {
			return Config{}, fmt.Errorf("%w: SPS %d differs from SPS %d in profile/depth/chroma/size", ErrInconsistent, s.SPSID, first.SPSID)
		}
		maxRank = max(maxRank, avcLevelRank(s))
		compat &= s.ConstraintFlags
	}
	// Write the maximum decoded level back in the profile's own encoding (level 1b).
	var level byte
	baseline := first.ProfileIDC == 66 || first.ProfileIDC == 77 || first.ProfileIDC == 88
	switch {
	case maxRank == avcLevel1b && baseline:
		level, compat = 11, compat|0x10 // level_idc 11 + constraint_set3_flag
	case maxRank == avcLevel1b:
		level = 9
	default:
		level = byte(maxRank / 10)
		if baseline && level == 11 {
			compat &^= 0x10 // plain level 1.1, not 1b
		}
	}
	for _, id := range sortedIDs(ppsM) {
		p := ppsM[id].v
		if _, ok := spsM[p.SPSID]; !ok {
			return Config{}, fmt.Errorf("%w: PPS %d refers to missing SPS %d", ErrInconsistent, p.ID, p.SPSID)
		}
	}
	// The avcC extension carries 3-bit depths, but only 0..4 (8..12 bit) are supported.
	if first.BitDepthLuma-8 > 4 || first.BitDepthChroma-8 > 4 {
		return Config{}, fmt.Errorf("%w: bit depth %d/%d not supported in avcC", ErrUnsupported, first.BitDepthLuma, first.BitDepthChroma)
	}

	b := []byte{1, first.ProfileIDC, compat, level, 0xFC | 3, 0xE0 | byte(len(spsM))}
	for _, n := range nalsByID(spsM) {
		b = append(b, byte(len(n)>>8), byte(len(n)))
		b = append(b, n...)
	}
	b = append(b, byte(len(ppsM)))
	for _, n := range nalsByID(ppsM) {
		b = append(b, byte(len(n)>>8), byte(len(n)))
		b = append(b, n...)
	}
	if h264HighProfile(first.ProfileIDC) {
		b = append(b, 0xFC|first.ChromaFormatIDC, 0xF8|(first.BitDepthLuma-8), 0xF8|(first.BitDepthChroma-8), 0)
	}

	c := Config{Codec: CodecH264, Width: first.Width, Height: first.Height, Record: b, pps: map[uint32]struct{}{}}
	for id := range ppsM {
		c.pps[id] = struct{}{}
	}
	return c, nil
}
