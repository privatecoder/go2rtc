package livehls

import (
	"errors"
	"fmt"
	"math"
)

// Sample is one video sample of a fragment.
type Sample struct {
	Data     []byte // length-prefixed NAL units
	Duration uint32 // in track timescale units
	Key      bool
}

const (
	sampleFlagsKey    = 0x02000000
	sampleFlagsNonKey = 0x01010000

	// moof header part that does not depend on the sample count:
	// moof(8) + mfhd(16) + traf(8) + tfhd(16) + tfdt(20) + trun header(8+4+4+4).
	moofFixed   = 8 + 16 + 8 + 16 + 20 + 8 + 12
	trunPerSamp = 12
)

var errFragmentTooLarge = errors.New("livehls: fragment exceeds 32-bit box limits")

// fragmentLayout checks the box arithmetic with checked 64-bit math before any
// allocation and returns the moof size. The mdat size field (8+total) must fit
// 32 bits, and trun.data_offset (moof size + 8) must fit a signed 32-bit value.
func fragmentLayout(n int, total uint64) (moofSize uint64, err error) {
	if n <= 0 {
		return 0, errors.New("livehls: empty fragment")
	}
	if uint64(n) > math.MaxUint32 {
		return 0, errFragmentTooLarge
	}
	moofSize = moofFixed + trunPerSamp*uint64(n)
	if moofSize+8 > math.MaxInt32 {
		return 0, errFragmentTooLarge
	}
	if total > math.MaxUint32-8 {
		return 0, errFragmentTooLarge
	}
	if moofSize+8+total > uint64(math.MaxInt) {
		return 0, errFragmentTooLarge
	}
	return moofSize, nil
}

// BuildFragment builds moof+mdat with one multi-sample trun.
func BuildFragment(seq uint32, baseDTS uint64, samples []Sample) ([]byte, error) {
	if len(samples) == 0 {
		return nil, errors.New("livehls: empty fragment")
	}
	if !samples[0].Key {
		return nil, errors.New("livehls: first sample of fragment is not a key frame")
	}
	var total uint64
	for i, s := range samples {
		if s.Duration == 0 {
			return nil, fmt.Errorf("livehls: sample %d has zero duration", i)
		}
		if len(s.Data) == 0 {
			return nil, fmt.Errorf("livehls: sample %d is empty", i)
		}
		if uint64(len(s.Data)) > math.MaxUint32 {
			return nil, errFragmentTooLarge
		}
		total += uint64(len(s.Data))
		if total > math.MaxUint32 {
			return nil, errFragmentTooLarge
		}
	}
	n := len(samples)
	moofSize, err := fragmentLayout(n, total)
	if err != nil {
		return nil, err
	}

	trun := make([]byte, 0, 12+trunPerSamp*n)
	trun = append(trun, u32(0x000701)...)
	trun = append(trun, u32(uint32(n))...)
	trun = append(trun, u32(uint32(moofSize+8))...)
	for _, s := range samples {
		flags := uint32(sampleFlagsNonKey)
		if s.Key {
			flags = sampleFlagsKey
		}
		trun = append(trun, u32(s.Duration)...)
		trun = append(trun, u32(uint32(len(s.Data)))...)
		trun = append(trun, u32(flags)...)
	}

	mfhd := box("mfhd", u32(0), u32(seq))
	tfhd := box("tfhd", u32(0x020000), u32(1))
	tfdt := box("tfdt", u32(0x01000000), u64(baseDTS))
	moof := box("moof", mfhd, box("traf", tfhd, tfdt, box("trun", trun)))
	if uint64(len(moof)) != moofSize {
		return nil, fmt.Errorf("livehls: internal moof size mismatch %d != %d", len(moof), moofSize)
	}

	out := make([]byte, 0, int(moofSize)+8+int(total))
	out = append(out, moof...)
	out = append(out, u32(uint32(8+total))...)
	out = append(out, "mdat"...)
	for _, s := range samples {
		out = append(out, s.Data...)
	}
	return out, nil
}
