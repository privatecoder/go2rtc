package bc

import (
	"crypto/sha256"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Refetch (source option refetch=1) fills a short outage from the camera's
// own buffer. The preview request can ask the camera to start at a keyframe
// up to 25 s back (<preRec>) instead of at the live edge.
//
// A producer keeps its progress private: the last video frame it forwarded
// (capture timestamp, content, place on the timeline, the frame interval),
// the audio it forwarded after that frame, and the decoder state of its
// consumers (parameter sets, last keyframe). Only when its connection fails
// it hands that over to the source; a producer stopped on purpose, or ended
// by a format change, hands over nothing.
//
// The replacement takes the handover once, asks for enough buffer to reach
// back before the last frame, and runs the camera's replay through the
// checks without output until it finds that frame. From there it goes on on
// the same timeline with the consumers' decoder state: they get the frames
// they missed instead of a gap. While catching up, every video frame must
// follow the previous one at the stream's frame interval; a missing one (the
// camera's buffer or the transport lost it) holds video back until the next
// keyframe, because the following P frames would decode wrong. The audio the
// camera repeats from before the break is skipped by order and content.
//
// If the replay has no such frame (no buffer, firmware without preRec, outage
// too long), the stream goes on live from a keyframe on the normal timeline;
// if the search runs out while still in old footage, the producer ends and
// the next connection starts live.
//
// Verified on an RLC-810WA (over the Reolink relay): with preRec 10 the stream
// starts about 9 s back and catches up at roughly ten times real time, preRec
// 25 reaches about 19 s back, and every frame of an earlier session
// reappears with the same capture timestamp and content.

const maxPreRecord = 25 // s, what the camera accepts

var (
	refetchMaxAge   = 22 * time.Second // an older last frame is not worth looking for
	refetchMargin   = 3 * time.Second  // buffer asked for beyond the outage
	refetchSearch   = 8 * time.Second  // give up looking for the frame after this
	refetchBuffer   = 1024             // frames queued per stream while the buffer bursts in
	refetchMaxSkip  = 2000             // frames looked at before giving up
	refetchMaxAudio = 512              // audio frames remembered after the last video frame
	refetchSteps    = 32               // video intervals remembered, to learn the cadence
)

// errRefetchExpired ends a producer whose search ran out in old footage: what
// follows is older than what the consumers saw, the next connection starts
// live.
var errRefetchExpired = errors.New("bc: refetch: the last frame was not found in the camera's buffer")

var errRefetchAudioOverlap = errors.New("bc: refetch: audio overlap unresolved, restarting live")

// handoff is what a producer whose connection failed leaves its replacement.
type handoff struct {
	raw   uint32            // camera capture timestamp of the last video frame, µs
	sum   [sha256.Size]byte // of its payload
	us    uint64            // where it went on the source's timeline
	at    time.Time         // when it went out
	steps []uint32          // the camera intervals before it, µs, oldest first
	tried atomic.Bool       // a buffered start was asked for with it

	audio         [][sha256.Size]byte // audio forwarded after it, in order
	audioOverflow bool                // the ordered tail exceeded the handover budget
	audioEnd      uint64              // µs, the end of the audio forwarded
	hasAudio      bool

	video videoState // the decoder state of the consumers
}

// videoState is the part of a producer's video checks that its consumers'
// decoders depend on.
type videoState struct {
	codec   string
	params  map[byte][]byte
	sets    *h264Sets
	spsID   uint32
	ppsID   uint32
	keyPPS  map[uint32][]byte
	needKey bool
}

func (s *h264Sets) clone() *h264Sets {
	if s == nil {
		return nil
	}
	return &h264Sets{sps: maps.Clone(s.sps), pps: maps.Clone(s.pps), ref: maps.Clone(s.ref)}
}

// refetchSource is the per source handover slot.
type refetchSource struct {
	mu   sync.Mutex
	h    *handoff
	from uint32 // the producer that left it
}

func (r *refetchSource) publish(h *handoff, from uint32) {
	r.mu.Lock()
	r.h, r.from = h, from
	r.mu.Unlock()
}

// take returns the handover and clears it: it is used once.
func (r *refetchSource) take() *handoff {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.h
	r.h = nil
	return h
}

// restore puts back a handover whose taker could not use it (the dial
// failed), unless a newer one is there.
func (r *refetchSource) restore(h *handoff) {
	r.mu.Lock()
	if r.h == nil {
		r.h = h
	}
	r.mu.Unlock()
}

// retire removes a handover left by producer id.
func (r *refetchSource) retire(id uint32) {
	r.mu.Lock()
	if r.from == id {
		r.h = nil
	}
	r.mu.Unlock()
}

// preRecord is the buffer to ask for to reach back before h, 0 if h is
// missing or too old.
func preRecord(h *handoff) uint8 {
	if h == nil {
		return 0
	}
	// how long ago the frame was captured: its place on the timeline is the
	// process clock at capture (a frame forwarded late, out of a full socket
	// buffer after a stall, is older than when it went out)
	age := time.Since(h.at)
	if captured := time.Since(processStart) - time.Duration(h.us)*time.Microsecond; captured > age {
		age = captured
	}
	if age < 0 || age > refetchMaxAge {
		return 0
	}
	s := math.Ceil((age + refetchMargin).Seconds())
	return uint8(min(max(s, 1), maxPreRecord))
}

// --- the producer that may break off

// recordVideo notes a forwarded video frame.
func (p *Producer) recordVideo(m *Media, us uint64) {
	h := p.progress
	if h == nil {
		h = new(handoff)
		p.progress = h
	} else {
		if len(h.steps) == refetchSteps {
			h.steps = h.steps[1:]
		}
		h.steps = append(h.steps, m.Microseconds-h.raw)
	}
	h.raw, h.sum, h.us, h.at = m.Microseconds, sha256.Sum256(m.Data), us, time.Now()
	h.audio, h.audioOverflow = h.audio[:0], false
}

// recordAudio notes a forwarded audio frame ending at end.
func (p *Producer) recordAudio(m *Media, end uint64) {
	h := p.progress
	if h == nil {
		return // no video yet, nothing to resume after
	}
	if len(h.audio) < refetchMaxAudio {
		h.audio = append(h.audio, sha256.Sum256(m.Data))
	} else {
		h.audioOverflow = true
	}
	h.audioEnd, h.hasAudio = max(h.audioEnd, end), true
}

// handOver is called when Start ends with err: a failed connection leaves its
// progress to the replacement; a producer stopped on purpose, a format change
// or a replay that never found its frame leave nothing.
func (p *Producer) handOver(err error) {
	p.endMu.Lock()
	defer p.endMu.Unlock()
	p.ended = true
	if !p.refetch || p.progress == nil || p.stopping || p.resume != nil ||
		errors.Is(err, ErrFormatChanged) || errors.Is(err, errAudioFormat) || errors.Is(err, errRefetchExpired) {
		return
	}
	h := p.progress
	// A fresh live preview is the safe boundary when the tail is incomplete,
	// including a second disconnect before the previous overlap was resolved.
	if h.audioOverflow || len(p.catch.audioSkip) != 0 {
		return
	}
	h.steps = slices.Clone(h.steps)
	h.video = videoState{
		codec: p.videoCodec, params: maps.Clone(p.params), sets: p.sets.clone(),
		spsID: p.spsID, ppsID: p.ppsID, keyPPS: maps.Clone(p.keyPPS), needKey: p.needKey,
	}
	p.src.handoff.publish(h, p.ID)
}

// stopOnPurpose marks a Stop while Start still runs (nobody watches any
// more): a later viewer must get the live stream, not the buffer. A Stop
// after Start ended with a failure (go2rtc stops the old producer before it
// dials the replacement) keeps the handover.
func (p *Producer) stopOnPurpose() {
	p.endMu.Lock()
	defer p.endMu.Unlock()
	if !p.ended {
		p.stopping = true
		p.src.handoff.retire(p.ID)
	}
}

// --- the replacement

// resumeState is a producer's search for the frame it resumes after, and
// then its catch-up.
type resumeState struct {
	h       *handoff
	pre     uint8 // the buffer asked for, s
	started time.Time
	seen    int
}

type catchUp struct {
	on      bool
	prevRaw uint32
	cycle   []uint32 // the stream's recurring frame intervals, µs
	next    int      // next interval in cycle, or -1 after a loss
	steps   []uint32 // observations while learning a missing cadence
	until   uint64   // PTS, µs: the replay is caught up by then

	audioSkip    [][sha256.Size]byte
	audioConfirm int  // index that would confirm a jump over missing repeats
	audioAlign   bool // the next forwarded audio is put right after the audio sent
	audioEnd     uint64
}

// refetchStep decides what happens with a frame while the producer looks for
// the frame it resumes after: past true means it belongs to the already
// forwarded past (checked without output). Once resolved, p.resume is nil.
func (p *Producer) refetchStep(m *Media) (past bool, err error) {
	r := p.resume
	if m.Kind != KindIframe && m.Kind != KindPframe {
		return true, nil // audio before the frame was delivered already
	}
	r.seen++

	if m.Microseconds == r.h.raw && sha256.Sum256(m.Data) == r.h.sum {
		p.resume = nil
		if !p.adopt(r.h.video) {
			// the stream changed meanwhile: live from a keyframe that reaches
			// the consumers (this one only goes through the checks)
			p.client.cfg.Log.Infof("refetch: the stream changed meanwhile, going on live")
			p.goLive()
			p.gateKey = true
			return true, nil
		}
		// what follows continues the timeline seamlessly (modular: the base
		// may lie before the start of the process clock)
		p.based = true
		p.baseUS = r.h.us - m.PTS
		cycle, ok := cadence(r.h.steps)
		p.catch = catchUp{
			on: true, prevRaw: m.Microseconds, cycle: cycle,
			until:      m.PTS + uint64(time.Duration(r.pre)*time.Second/time.Microsecond) + 2_000_000,
			audioSkip:  r.h.audio,
			audioAlign: r.h.hasAudio, audioEnd: r.h.audioEnd,
		}
		if !ok {
			// too little of the stream seen to tell a missing frame: from the
			// next keyframe only, still on the same timeline
			p.needKey = true
			p.gateKey = true
		}
		p.client.cfg.Log.Infof("refetch: resuming from the camera's buffer, %s after the last frame",
			time.Since(r.h.at).Round(100*time.Millisecond))
		return true, nil
	}

	// a frame after the one looked for (wrap-safe): it is not there, go on live
	if int32(m.Microseconds-r.h.raw) > 0 {
		p.resume = nil
		p.goLive()
		p.client.cfg.Log.Infof("refetch: the camera's buffer does not reach back to the last frame, going on live")
		return false, nil
	}
	if r.seen > refetchMaxSkip || time.Since(r.started) > refetchSearch {
		p.resume = nil
		return false, errRefetchExpired
	}
	return true, nil
}

// adopt takes over the consumers' decoder state from the producer that broke
// off, if the stream is still the same.
func (p *Producer) adopt(v videoState) bool {
	if v.codec != p.videoCodec || len(v.params) != len(p.params) {
		return false
	}
	for typ, b := range v.params {
		if string(p.params[typ]) != string(b) {
			return false
		}
	}
	if !p.hevc {
		p.sets, p.spsID, p.ppsID, p.keyPPS = v.sets.clone(), v.spsID, v.ppsID, maps.Clone(v.keyPPS)
	}
	p.needKey = v.needKey
	return true
}

// goLive gives up resuming: video waits for a keyframe, and the first media
// forwarded is placed at the end of the source's timeline (the replay before
// it is not counted).
func (p *Producer) goLive() {
	p.needKey = true
	p.anchorFirst = true
}

// cadence finds the stream's recurring frame intervals in steps (oldest
// first): the shortest cycle that repeats over all of them, within 1/8. The
// next interval after the last step is cycle[0]. ok is false when there are
// too few steps or no cycle.
func cadence(steps []uint32) (cycle []uint32, ok bool) {
	n := len(steps)
	for period := 1; 2*period <= n && n >= 4; period++ {
		match := true
		for i := period; i < n && match; i++ {
			match = sameStep(steps[i], steps[i-period])
		}
		if match {
			return slices.Clone(steps[n-period:]), true
		}
	}
	return nil, false
}

func sameStep(a, b uint32) bool {
	if a == 0 || b == 0 {
		return false
	}
	return max(a, b)-min(a, b) <= max(a, b)/8
}

// continuous checks the next capture interval. After a gap the phase is
// unknown. A unique single-step match recovers it. Until then, consider
// every possible phase and reject a delta long enough to cover two steps.
func (c *catchUp) continuous(step uint32) bool {
	if len(c.cycle) == 0 {
		if len(c.steps) == refetchSteps {
			c.steps = c.steps[1:]
		}
		c.steps = append(c.steps, step)
		// A loss at the start of the replay can precede a stable cadence.
		for i := 0; i+4 <= len(c.steps); i++ {
			if cycle, ok := cadence(c.steps[i:]); ok {
				c.cycle, c.next, c.steps = cycle, len(cycle)-1, nil
				break
			}
		}
		if len(c.cycle) == 0 {
			return false
		}
	}

	first, end := 0, len(c.cycle)
	if c.next >= 0 {
		first, end = c.next, c.next+1
	}
	c.next = -1
	matches := 0
	for i := first; i < end; i++ {
		next := (i + 1) % len(c.cycle)
		// sameStep permits an observed delta down to 7/8 of the
		// nominal sum. Longer runs of skipped steps only raise that sum.
		two := uint64(c.cycle[i]) + uint64(c.cycle[next])
		if uint64(step)*8 >= two*7 {
			c.next = -1
			return false
		}
		if sameStep(step, c.cycle[i]) {
			matches++
			c.next = next
		}
	}
	if matches != 1 {
		c.next = -1
	}
	return matches > 0
}

// Each gap closes the decoder gate until handleVideo delivers a good
// keyframe. Continue checking later GOPs through the catch-up boundary.
func (p *Producer) catchVideo(m *Media) error {
	c := &p.catch
	step := m.Microseconds - c.prevRaw
	c.prevRaw = m.Microseconds
	if !c.continuous(step) && m.Kind != KindIframe {
		p.needKey = true
	}
	if m.PTS > c.until {
		if len(c.audioSkip) != 0 {
			return errRefetchAudioOverlap
		}
		c.on = false
	}
	return nil
}

// catchAudio skips the ordered tail already sent after the matched video.
// A match at the head always advances it. A match further ahead could be a
// block the predecessor missed with the same content as a later repeat:
// keep the head until the following block confirms the jump. Unknown blocks
// are discarded while the old tail is unresolved. Only an exhausted tail
// admits new audio, and an unresolved one at the catch-up limit restarts live.
func (p *Producer) catchAudio(m *Media) bool {
	c := &p.catch
	if len(c.audioSkip) == 0 {
		return false
	}
	sum := sha256.Sum256(m.Data)
	switch {
	case sum == c.audioSkip[0]:
		c.audioSkip = c.audioSkip[1:]
	case c.audioConfirm > 0 && c.audioConfirm < len(c.audioSkip) && sum == c.audioSkip[c.audioConfirm]:
		c.audioSkip = c.audioSkip[c.audioConfirm+1:]
	default:
		// Index returns -1 for an unknown block, clearing any earlier candidate.
		c.audioConfirm = slices.Index(c.audioSkip, sum) + 1
		return true
	}
	c.audioConfirm = 0
	return true
}
