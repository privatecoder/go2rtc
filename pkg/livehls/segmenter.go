package livehls

import (
	"bytes"
	"errors"
	"fmt"
	"time"
)

// SegmenterConfig configures a Segmenter. Zero values get defaults:
// Target 1s, Timescale 90000, MaxGap 2*Target, MaxAUBytes 4 MiB, MaxGOPBytes 32 MiB.
//
// The product contract is enforced by NewSegmenter: input timestamps are
// 90 kHz and the output timescale is 90000 (any other Timescale is an error),
// and Target is a whole number of seconds >= 1.
type SegmenterConfig struct {
	Codec       Codec
	Target      time.Duration // whole seconds, fixed for the alias
	Timescale   uint32        // 90000 (0 = default)
	MaxGap      time.Duration // forward delta larger than this is a discontinuity
	MaxAUBytes  int
	MaxGOPBytes int
}

// Output is one of NewGeneration, Segment or Dropped.
type Output interface{ isOutput() }

// NewGeneration announces a new generation (init segment, DTS restarts at 0).
type NewGeneration struct {
	Gen           uint64
	Init          []byte
	Width, Height uint32
}

// Segment is one closed fragment (moof+mdat).
type Segment struct {
	Gen           uint64
	Seq           uint32 // mfhd sequence number
	Data          []byte
	Duration      time.Duration
	DurationTicks uint64
	Samples       int
}

// Dropped reports that the open GOP was discarded or an input was rejected.
type Dropped struct{ Reason string }

func (NewGeneration) isOutput() {}
func (Segment) isOutput()       {}
func (Dropped) isOutput()       {}

// Segmenter turns access units into fMP4 segments. It is pure and not safe for
// concurrent use: no clock, goroutines or logging.
type Segmenter struct {
	cfg         SegmenterConfig
	targetTicks uint64
	targetSec   uint64
	maxGapTicks uint64

	seq uint32 // last emitted mfhd sequence number, never reset
	gen uint64

	// hasCfg/lastCfg: the last valid configuration of the current source. A
	// keyframe without parameter sets may reuse it. Reset (source replacement)
	// and an invalid in-band replacement clear it.
	hasCfg  bool
	lastCfg Config

	active   bool // a generation is open: init emitted, pending sample valid
	curCfg   Config
	lastTS   uint32
	ticks    uint64 // unwrapped ticks of the pending AU
	genStart uint64

	pending      Sample // Duration unknown until the next AU
	samples      []Sample
	segTicks     uint64
	segBase      uint64 // DTS of the first sample of the open segment
	held         int    // memory held by the pending and accumulated samples
	lastDelta    uint64
	resetReason  string
	resetPending bool
}

// NewSegmenter validates the configuration and creates a Segmenter.
func NewSegmenter(cfg SegmenterConfig) (*Segmenter, error) {
	if cfg.Codec != CodecH264 && cfg.Codec != CodecHEVC {
		return nil, fmt.Errorf("%w: segmenter codec %d", ErrUnsupported, cfg.Codec)
	}
	if cfg.Target == 0 {
		cfg.Target = time.Second
	}
	if cfg.Target < time.Second || cfg.Target%time.Second != 0 || cfg.Target > time.Hour {
		return nil, errors.New("livehls: segmenter target must be a whole number of seconds between 1 and 3600")
	}
	if cfg.Timescale == 0 {
		cfg.Timescale = 90000
	}
	if cfg.Timescale != 90000 {
		return nil, errors.New("livehls: segmenter timescale must be 90000 (input timestamps are 90 kHz)")
	}
	if cfg.MaxGap <= 0 {
		cfg.MaxGap = 2 * cfg.Target
	}
	if cfg.MaxGap > 24*time.Hour {
		return nil, errors.New("livehls: segmenter max gap too large")
	}
	if cfg.MaxAUBytes <= 0 {
		cfg.MaxAUBytes = 4 << 20
	}
	if cfg.MaxGOPBytes <= 0 {
		cfg.MaxGOPBytes = 32 << 20
	}
	ts := uint64(cfg.Timescale)
	s := &Segmenter{cfg: cfg}
	s.targetTicks = uint64(cfg.Target) * ts / uint64(time.Second)
	s.targetSec = uint64(cfg.Target / time.Second)
	s.maxGapTicks = uint64(cfg.MaxGap) * ts / uint64(time.Second)
	return s, nil
}

// Active reports whether a generation is open, i.e. the last accepted access
// unit is pending in it. A Push that leaves the segmenter inactive (an AU that
// was ignored while waiting for a key, rejected or dropped) did not carry
// usable video.
func (s *Segmenter) Active() bool { return s.active }

// Reset discards the open GOP because the source was replaced or lost; a new
// generation starts at the next keyframe, which must carry complete parameter
// sets (the cached configuration belonged to the old source and is cleared).
// The next Push reports a Dropped output if anything was open.
func (s *Segmenter) Reset(reason string) {
	if s.active {
		s.resetPending, s.resetReason = true, reason
	}
	s.hasCfg, s.lastCfg = false, Config{}
	s.clear()
}

func (s *Segmenter) clear() {
	s.active = false
	s.pending = Sample{}
	s.samples = nil
	s.segTicks, s.held, s.lastDelta = 0, 0, 0
}

// drop discards the open GOP and reports it if one was open.
func (s *Segmenter) drop(outs []Output, reason string) []Output {
	if s.active {
		outs = append(outs, Dropped{Reason: reason})
	}
	s.clear()
	return outs
}

// reject discards the open GOP and always reports the rejection.
func (s *Segmenter) reject(outs []Output, reason string) []Output {
	s.clear()
	return append(outs, Dropped{Reason: reason})
}

// Push feeds one access unit (AVCC, length-prefixed) with its 32-bit 90 kHz
// timestamp. A returned error describes damaged or unusable input; outputs
// returned alongside it (Dropped) must still be applied.
func (s *Segmenter) Push(au []byte, ts uint32) ([]Output, error) {
	var outs []Output
	if s.resetPending {
		outs = append(outs, Dropped{Reason: s.resetReason})
		s.resetPending = false
	}
	// A change of the in-band parameter sets invalidates the cached decoder
	// configuration at once, whatever happens to the access unit next (timing
	// fault, being ignored while waiting, damage, a budget rejection).
	if len(au) > s.cfg.MaxAUBytes {
		// bound the work before any index is built; what was not inspected may
		// hide a replacement, so the cached configuration is dropped
		s.hasCfg, s.lastCfg = false, Config{}
		return s.reject(outs, "access unit exceeds byte budget"), nil
	}
	s.noteInBand(au)
	info, err := PrepareSampleInfo(s.cfg.Codec, au)
	if err != nil {
		return s.drop(outs, "damaged access unit: "+err.Error()), err
	}

	if s.active {
		d := ts - s.lastTS
		var reason string
		switch {
		case d == 0:
			reason = "duplicate timestamp"
		case d > 1<<31:
			reason = "backwards timestamp"
		case uint64(d) > s.maxGapTicks:
			reason = "timestamp gap"
		default:
			return s.advance(outs, info, ts, uint64(d))
		}
		outs = s.drop(outs, reason)
	}
	return s.start(outs, info, ts)
}

// noteInBand clears the cached configuration when an access unit carries a
// parameter set the configuration does not contain, or cannot be read (a
// damaged or oversized AU may hide a replacement). It only looks at NAL unit
// types; full validation is PrepareSampleInfo's and NewConfig's job.
func (s *Segmenter) noteInBand(au []byte) {
	if !s.hasCfg {
		return
	}
	nals, err := SplitAU(au)
	if err != nil {
		s.hasCfg, s.lastCfg = false, Config{}
		return
	}
	for _, n := range nals {
		var param bool
		switch s.cfg.Codec {
		case CodecHEVC:
			// the type is in the first byte: a header-truncated parameter set is still evidence
			t := (n[0] >> 1) & 0x3f
			param = t >= hevcVPS && t <= hevcPPS
		case CodecH264:
			t := n[0] & 0x1f
			param = t == h264SPS || t == h264PPS
		}
		if param && !s.lastCfg.HasNAL(n) {
			s.hasCfg, s.lastCfg = false, Config{}
			return
		}
	}
}

// maxDuration bounds duration conversions far below the int64 nanosecond limit.
const maxDuration = 100 * 365 * 24 * time.Hour

// ticksToDuration converts ticks to a duration without overflow: whole seconds
// by quotient, the remainder (< one second of ticks) by multiplication, and a
// saturating bound on the result.
func ticksToDuration(ticks uint64, timescale uint32) time.Duration {
	ts := uint64(timescale)
	secs, rem := ticks/ts, ticks%ts
	if secs >= uint64(maxDuration/time.Second) {
		return maxDuration
	}
	return time.Duration(secs)*time.Second + time.Duration(rem)*time.Second/time.Duration(ts)
}

// compact returns a right-sized copy of b if it carries spare capacity (the
// prepared slice has the capacity of the whole input); a slice that is
// already exact is kept as it is. make, not append: append rounds the
// capacity up to an allocator size class.
func compact(b []byte) []byte {
	if cap(b) == len(b) {
		return b
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// keyConfig returns the configuration of a key AU: the active one when the AU
// carries no sets or only byte-identical repeats of them, otherwise the one
// built from its own sets. An invalid in-band replacement clears the cache.
func (s *Segmenter) keyConfig(info SampleInfo) (Config, error) {
	var c Config
	switch {
	case info.Params.Empty():
		if !s.hasCfg {
			return Config{}, fmt.Errorf("%w: keyframe without parameter sets", ErrMissingParams)
		}
		c = s.lastCfg
	case s.hasCfg && s.lastCfg.ContainsSets(info.Params):
		c = s.lastCfg
	default:
		var err error
		if c, err = NewConfig(s.cfg.Codec, info.Params); err != nil {
			s.hasCfg, s.lastCfg = false, Config{}
			return Config{}, err
		}
	}
	if err := c.CheckKey(info); err != nil {
		if !info.Params.Empty() {
			s.hasCfg, s.lastCfg = false, Config{}
		}
		return Config{}, err
	}
	return c, nil
}

// start opens a new generation with a keyframe; non-key AUs are ignored.
func (s *Segmenter) start(outs []Output, info SampleInfo, ts uint32) ([]Output, error) {
	if !info.Key {
		return outs, nil
	}
	c, err := s.keyConfig(info)
	if err != nil {
		return outs, err
	}
	return s.startWith(outs, info, ts, c)
}

func (s *Segmenter) startWith(outs []Output, info SampleInfo, ts uint32, c Config) ([]Output, error) {
	cost := len(info.Data)
	if cost > s.cfg.MaxGOPBytes {
		return s.reject(outs, "gop exceeds byte budget"), nil
	}
	init, err := BuildInit(c, s.cfg.Timescale)
	if err != nil {
		return outs, err
	}
	info.Data = compact(info.Data)
	s.gen++
	s.lastCfg, s.hasCfg, s.curCfg = c, true, c
	s.active = true
	s.lastTS = ts
	s.ticks = uint64(ts)
	s.genStart = s.ticks
	s.pending = Sample{Data: info.Data, Key: true}
	s.samples = nil
	s.segTicks, s.segBase, s.lastDelta = 0, 0, 0
	s.held = cost
	return append(outs, NewGeneration{Gen: s.gen, Init: init, Width: c.Width, Height: c.Height}), nil
}

// advance handles an AU with a valid forward delta d inside an open generation.
func (s *Segmenter) advance(outs []Output, info SampleInfo, ts uint32, d uint64) ([]Output, error) {
	if info.Key {
		c, err := s.keyConfig(info)
		if err != nil {
			return s.drop(outs, "invalid keyframe: "+err.Error()), err
		}
		if !bytes.Equal(c.Record, s.curCfg.Record) {
			outs = s.drop(outs, "parameter sets changed")
			return s.startWith(outs, info, ts, c)
		}
	} else if !info.Params.Empty() && !s.curCfg.ContainsSets(info.Params) {
		// changed sets outside a keyframe: the picture cannot be decoded with
		// the active init; wait for a fully configured keyframe
		s.hasCfg, s.lastCfg = false, Config{}
		return s.drop(outs, "parameter sets changed outside a keyframe"), nil
	}

	// The pending AU's duration is now known.
	p := s.pending
	p.Duration = uint32(d)
	s.samples = append(s.samples, p)
	s.segTicks += d
	s.lastDelta = d
	s.lastTS = ts
	s.ticks += d

	if info.Key && s.segTicks+s.lastDelta >= s.targetTicks {
		var over bool
		var err error
		if outs, over, err = s.closeSegment(outs); err != nil {
			s.clear()
			return outs, err
		}
		if over {
			// the GOP is longer than the target envelope: the timeline has a
			// hole, so the generation ends and this keyframe starts a new one
			outs = s.drop(outs, "gop exceeds target")
			return s.start(outs, info, ts)
		}
	}

	cost := len(info.Data)
	if cost > s.cfg.MaxGOPBytes {
		// larger than the whole budget: it can never be held, not even as the
		// opening key of a new generation, so one rejection ends it
		return s.reject(outs, "gop exceeds byte budget"), nil
	}
	if s.held+cost > s.cfg.MaxGOPBytes {
		outs = s.reject(outs, "gop exceeds byte budget")
		if info.Key {
			return s.start(outs, info, ts)
		}
		return outs, nil
	}
	info.Data = compact(info.Data)
	s.held += cost
	s.pending = Sample{Data: info.Data, Key: info.Key}
	return outs, nil
}

// closeSegment emits the open segment. over reports that its duration exceeds
// the target envelope; nothing is emitted then and the caller ends the generation.
func (s *Segmenter) closeSegment(outs []Output) (_ []Output, over bool, err error) {
	ts := uint64(s.cfg.Timescale)
	sec := (s.segTicks + ts/2) / ts
	if sec > s.targetSec {
		return outs, true, nil
	}
	seq := s.seq + 1
	data, err := BuildFragment(seq, s.segBase, s.samples)
	if err != nil {
		return outs, false, err
	}
	s.seq = seq
	outs = append(outs, Segment{
		Gen:           s.gen,
		Seq:           seq,
		Data:          data,
		Duration:      ticksToDuration(s.segTicks, s.cfg.Timescale),
		DurationTicks: s.segTicks,
		Samples:       len(s.samples),
	})
	s.segBase = s.ticks - s.genStart
	s.samples = nil
	s.segTicks, s.held = 0, 0
	return outs, false, nil
}
