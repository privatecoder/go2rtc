package livehls

import (
	"fmt"
)

const maxRecordSize = 1 << 24

// BuildInit builds ftyp+moov for one video track (hvc1+hvcC or avc1+avcC) from a
// Config returned by NewConfig. timescale 0 means 90000. Configs that were not
// produced by NewConfig, or were modified afterwards (e.g. a codec that does not
// match the record), are rejected.
func BuildInit(c Config, timescale uint32) ([]byte, error) {
	if !c.Valid() {
		return nil, fmt.Errorf("%w: Config not created by NewConfig or modified", ErrMissingParams)
	}
	if c.Width == 0 || c.Height == 0 || c.Width > 0xffff || c.Height > 0xffff {
		return nil, fmt.Errorf("%w: %dx%d", ErrDimensions, c.Width, c.Height)
	}
	if len(c.Record) > maxRecordSize {
		return nil, fmt.Errorf("%w: decoder config too large", ErrParse)
	}
	var entryType, cfgType string
	switch c.Codec {
	case CodecHEVC:
		entryType, cfgType = "hvc1", "hvcC"
	case CodecH264:
		entryType, cfgType = "avc1", "avcC"
	default:
		return nil, fmt.Errorf("%w: codec %d", ErrUnsupported, c.Codec)
	}
	ts := timescale
	if ts == 0 {
		ts = 90000
	}

	ftyp := box("ftyp", []byte("iso5"), u32(512), []byte("iso5iso6mp41"))

	mvhd := box("mvhd", u32(0), u32(0), u32(0), u32(1000), u32(0),
		u32(0x00010000), u16(0x0100), zeros(10), unityMatrix, zeros(24), u32(2))

	tkhd := box("tkhd", u32(3), u32(0), u32(0), u32(1), u32(0), u32(0), zeros(8),
		u16(0), u16(0), u16(0), u16(0), unityMatrix, u32(c.Width<<16), u32(c.Height<<16))

	mdhd := box("mdhd", u32(0), u32(0), u32(0), u32(ts), u32(0), u16(0x55c4), u16(0))
	hdlr := box("hdlr", u32(0), u32(0), []byte("vide"), zeros(12), []byte("VideoHandler\x00"))

	vmhd := box("vmhd", u32(1), u16(0), zeros(6))
	dinf := box("dinf", box("dref", u32(0), u32(1), box("url ", u32(1))))

	entry := box(entryType,
		zeros(6), u16(1), // reserved, data_reference_index
		u16(0), u16(0), zeros(12), // pre_defined, reserved, pre_defined[3]
		u16(uint16(c.Width)), u16(uint16(c.Height)),
		u32(0x00480000), u32(0x00480000), u32(0), u16(1),
		zeros(32), u16(0x0018), u16(0xffff),
		box(cfgType, c.Record))
	stsd := box("stsd", u32(0), u32(1), entry)
	stbl := box("stbl", stsd,
		box("stts", u32(0), u32(0)),
		box("stsc", u32(0), u32(0)),
		box("stsz", u32(0), u32(0), u32(0)),
		box("stco", u32(0), u32(0)))
	minf := box("minf", vmhd, dinf, stbl)
	mdia := box("mdia", mdhd, hdlr, minf)
	trak := box("trak", tkhd, mdia)
	mvex := box("mvex", box("trex", u32(0), u32(1), u32(1), u32(0), u32(0), u32(0)))
	moov := box("moov", mvhd, trak, mvex)
	return cat(ftyp, moov), nil
}
