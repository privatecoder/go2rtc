package livehls

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// WindowConfig configures a Window. Entries defaults to 5, Timescale to 90000.
// NewWindow enforces the product contract: Timescale is 90000 and Target is a
// whole number of seconds >= 1 (0 means 1).
type WindowConfig struct {
	Alias     string // public alias, used in URLs
	Token     string // opaque per-process token
	Target    int    // integer seconds, EXT-X-TARGETDURATION
	Entries   int    // minimum listed segments at steady state
	MaxBytes  int    // retained-object byte budget (0 = unlimited)
	Timescale uint32

	// Held, if set, reports bytes of still-promised objects that live outside
	// this window (a retired playlist's objects). They are charged to the same
	// MaxBytes budget on every admission, first and subsequent segments alike.
	Held func(now time.Time) int
}

// held returns the externally held promised bytes.
func (w *Window) held(now time.Time) int {
	if w.cfg.Held == nil {
		return 0
	}
	return w.cfg.Held(now)
}

type winSeg struct {
	gen     uint64
	msn     uint64
	ticks   uint64
	disc    bool // EXT-X-DISCONTINUITY precedes this segment
	path    string
	data    []byte
	maxPL   uint64 // longest playlist duration (ticks) of any snapshot that listed it
	evicted bool
	expiry  time.Time // set on eviction: evictedAt + duration + maxPL
}

type winGen struct {
	init []byte
	path string
}

// Window keeps the live playlist window and the retained objects of one alias.
// It is single-threaded; the caller locks.
type Window struct {
	cfg WindowConfig

	gens    map[uint64]*winGen
	curGen  uint64
	listed  []*winSeg
	evicted []*winSeg // oldest first, still required (not expired)
	byPath  map[string]*winSeg

	nextMSN     uint64
	discEvicted uint64 // DISCONTINUITY tags that slid out of the window
	pendingDisc bool
	published   bool // a segment was ever listed
	lastPublish time.Time
}

// NewWindow validates the configuration and creates a Window.
func NewWindow(cfg WindowConfig) (*Window, error) {
	if cfg.Entries < 0 || cfg.MaxBytes < 0 {
		return nil, errors.New("livehls: window entries and byte budget must not be negative")
	}
	if cfg.Entries == 0 {
		cfg.Entries = 5
	}
	if cfg.Timescale == 0 {
		cfg.Timescale = 90000
	}
	if cfg.Timescale != 90000 {
		return nil, errors.New("livehls: window timescale must be 90000")
	}
	if cfg.Target < 0 || cfg.Target > 3600 {
		return nil, errors.New("livehls: window target must be a whole number of seconds between 1 and 3600")
	}
	if cfg.Target == 0 {
		cfg.Target = 1
	}
	return &Window{cfg: cfg, gens: map[uint64]*winGen{}, byPath: map[string]*winSeg{}}, nil
}

func (w *Window) genDir(gen uint64) string {
	return w.cfg.Token + "-" + strconv.FormatUint(gen, 10)
}

// Apply feeds one segmenter output and reports whether it was accepted.
// Dropped and NewGeneration are always accepted (Dropped is a no-op: a lost
// generation is followed by NewGeneration). A Segment is declined (false)
// when its generation is unknown or when the candidate plus everything still
// required (listed segments, evicted segments that are still promised, and
// their inits) would exceed MaxBytes; a declined segment leaves the previous
// snapshot, media sequence and publication time untouched and deletes nothing
// that is still required.
func (w *Window) Apply(out Output, now time.Time) bool {
	switch o := out.(type) {
	case NewGeneration:
		w.gens[o.Gen] = &winGen{init: o.Init, path: w.genDir(o.Gen) + "/init.mp4"}
		w.curGen = o.Gen
		if w.published {
			w.pendingDisc = true
		}
		w.purge(now)
		return true

	case Segment:
		w.purge(now)
		if _, ok := w.gens[o.Gen]; !ok {
			return false
		}
		if w.cfg.MaxBytes > 0 && w.totalBytes()+w.held(now)+len(o.Data) > w.cfg.MaxBytes {
			return false
		}
		s := &winSeg{
			gen:   o.Gen,
			msn:   w.nextMSN,
			ticks: o.DurationTicks,
			disc:  w.pendingDisc,
			data:  o.Data,
		}
		w.nextMSN++
		w.pendingDisc = false
		s.path = w.genDir(o.Gen) + "/" + strconv.FormatUint(s.msn, 10) + ".m4s"
		// store the object first, then swap the playlist state
		w.byPath[s.path] = s
		w.listed = append(w.listed, s)
		w.published = true
		w.lastPublish = now

		// slide only while the remaining playlist keeps at least three target durations
		minTicks := 3 * uint64(w.cfg.Target) * uint64(w.cfg.Timescale)
		for len(w.listed) > w.cfg.Entries && w.listedTicks()-w.listed[0].ticks >= minTicks {
			w.evictOldest(now)
		}
		// the snapshot that is now published
		d := w.listedTicks()
		for _, l := range w.listed {
			l.maxPL = max(l.maxPL, d)
		}
		w.purge(now)
		return true

	case Dropped:
		w.purge(now)
		return true
	}
	return false
}

// bytesAfterRollover returns the retained bytes after a new generation with an
// init of the given size becomes current: listed and still-promised segments,
// the inits they depend on (an old current init nobody references is dropped
// by the rollover) and the new init.
func (w *Window) bytesAfterRollover(newInit int) int {
	n := newInit
	refs := map[uint64]bool{}
	for _, s := range w.listed {
		n += len(s.data)
		refs[s.gen] = true
	}
	for _, s := range w.evicted {
		n += len(s.data)
		refs[s.gen] = true
	}
	for g := range refs {
		if gen, ok := w.gens[g]; ok {
			n += len(gen.init)
		}
	}
	return n
}

// ApplyFirst publishes the first segment of a new generation together with
// its init. The candidate init stays private until init and media fit
// together: if they do not, nothing is stored (the caller discards the
// generation) and false is returned. If the generation's init already exists
// this is a plain Apply of the segment.
func (w *Window) ApplyFirst(ng NewGeneration, seg Segment, now time.Time) bool {
	w.purge(now)
	if seg.Gen != ng.Gen {
		return false
	}
	if _, ok := w.gens[ng.Gen]; ok {
		return w.Apply(seg, now)
	}
	if w.cfg.MaxBytes > 0 && w.bytesAfterRollover(len(ng.Init))+w.held(now)+len(seg.Data) > w.cfg.MaxBytes {
		return false
	}

	prevCur, prevDisc := w.curGen, w.pendingDisc
	w.Apply(ng, now)
	if !w.Apply(seg, now) {
		// cannot happen after the check above; keep the all-or-nothing contract anyway
		delete(w.gens, ng.Gen)
		w.curGen, w.pendingDisc = prevCur, prevDisc
		return false
	}
	return true
}

// Discontinuity marks the next segment with EXT-X-DISCONTINUITY.
func (w *Window) Discontinuity() {
	if w.published {
		w.pendingDisc = true
	}
}

// LastPublish returns the time of the last published segment.
func (w *Window) LastPublish() time.Time { return w.lastPublish }

// Reset drops everything (stop). Counters stay monotonic so a restart on the
// same Window continues with a higher media sequence and a discontinuity.
func (w *Window) Reset() {
	for _, s := range w.listed {
		if s.disc {
			w.discEvicted++
		}
	}
	w.listed, w.evicted = nil, nil
	w.byPath = map[string]*winSeg{}
	w.gens = map[uint64]*winGen{}
	w.curGen = 0
	w.pendingDisc = w.published
}

// RetiredObject is an object that was promised by a playlist and stays
// fetchable until Expiry after the window was retired.
type RetiredObject struct {
	Path   string // relative to /<alias>/
	Data   []byte // immutable, shared with the window
	Expiry time.Time
}

// Retire ends the playlist (idle release or outage) like Reset, but returns
// every object that is still promised with its deadline: a listed segment
// stays for its duration plus the longest playlist that contained it, an
// already evicted one keeps its own deadline, and an init stays through the
// last dependent segment. Counters stay monotonic as with Reset.
func (w *Window) Retire(now time.Time) []RetiredObject {
	w.purge(now)

	d := w.listedTicks()
	var out []RetiredObject
	initExpiry := map[uint64]time.Time{}
	note := func(s *winSeg, expiry time.Time) {
		out = append(out, RetiredObject{Path: s.path, Data: s.data, Expiry: expiry})
		if expiry.After(initExpiry[s.gen]) {
			initExpiry[s.gen] = expiry
		}
	}
	for _, s := range w.evicted {
		note(s, s.expiry)
	}
	for _, s := range w.listed {
		note(s, now.Add(w.ticksToDuration(addTicks(s.ticks, max(s.maxPL, d)))))
	}
	for g, exp := range initExpiry {
		if gen, ok := w.gens[g]; ok {
			out = append(out, RetiredObject{Path: gen.path, Data: gen.init, Expiry: exp})
		}
	}

	w.Reset()
	return out
}

func (w *Window) listedTicks() uint64 {
	var t uint64
	for _, s := range w.listed {
		t += s.ticks
	}
	return t
}

// ticksToDuration converts ticks to a duration without overflow (see
// ticksToDuration): a window of one-hour segments and many entries needs
// retention deadlines of tens of hours, far above what a multiplication
// before the division can hold.
func (w *Window) ticksToDuration(t uint64) time.Duration {
	return ticksToDuration(t, w.cfg.Timescale)
}

// addTicks adds tick counts, saturating instead of wrapping.
func addTicks(a, b uint64) uint64 {
	if s := a + b; s >= a {
		return s
	}
	return math.MaxUint64
}

// evictOldest moves the first listed segment out of the playlist. It stays
// fetchable until evictedAt + its duration + the longest playlist that
// contained it, and so does its init (through the generation reference).
func (w *Window) evictOldest(now time.Time) {
	s := w.listed[0]
	w.listed[0] = nil // do not keep the removed entry reachable through the backing array
	w.listed = w.listed[1:]
	if s.disc {
		w.discEvicted++
	}
	s.evicted = true
	s.expiry = now.Add(w.ticksToDuration(addTicks(s.ticks, s.maxPL)))
	w.evicted = append(w.evicted, s)
}

func (w *Window) removeSeg(s *winSeg) {
	delete(w.byPath, s.path)
	s.data = nil
}

// purge removes expired evicted objects and unreferenced old inits. Nothing
// that is still required is ever removed for byte pressure.
func (w *Window) purge(now time.Time) {
	kept := w.evicted[:0]
	for _, s := range w.evicted {
		if now.Before(s.expiry) {
			kept = append(kept, s)
		} else {
			w.removeSeg(s)
		}
	}
	for i := len(kept); i < len(w.evicted); i++ {
		w.evicted[i] = nil // clear the vacated slots
	}
	w.evicted = kept

	refs := map[uint64]int{}
	for _, s := range w.listed {
		refs[s.gen]++
	}
	for _, s := range w.evicted {
		refs[s.gen]++
	}
	for g := range w.gens {
		if g != w.curGen && refs[g] == 0 {
			delete(w.gens, g)
		}
	}
}

func (w *Window) totalBytes() int {
	n := 0
	for _, s := range w.listed {
		n += len(s.data)
	}
	for _, s := range w.evicted {
		n += len(s.data)
	}
	for _, g := range w.gens {
		n += len(g.init)
	}
	return n
}

// Playlist renders the live media playlist; false means no segment yet.
func (w *Window) Playlist(now time.Time) ([]byte, bool) {
	w.purge(now)
	if len(w.listed) == 0 {
		return nil, false
	}
	var b strings.Builder
	b.WriteString("#EXTM3U\n#EXT-X-VERSION:7\n")
	fmt.Fprintf(&b, "#EXT-X-TARGETDURATION:%d\n", w.cfg.Target)
	fmt.Fprintf(&b, "#EXT-X-MEDIA-SEQUENCE:%d\n", w.listed[0].msn)
	fmt.Fprintf(&b, "#EXT-X-DISCONTINUITY-SEQUENCE:%d\n", w.discEvicted)
	b.WriteString("#EXT-X-INDEPENDENT-SEGMENTS\n")
	var prev *winSeg
	for _, s := range w.listed {
		if s.disc {
			b.WriteString("#EXT-X-DISCONTINUITY\n")
		}
		if prev == nil || prev.gen != s.gen || s.disc {
			g := w.gens[s.gen]
			fmt.Fprintf(&b, "#EXT-X-MAP:URI=\"%s/%s\"\n", w.cfg.Alias, g.path)
		}
		fmt.Fprintf(&b, "#EXTINF:%.6f,\n", float64(s.ticks)/float64(w.cfg.Timescale))
		fmt.Fprintf(&b, "%s/%s\n", w.cfg.Alias, s.path)
		prev = s
	}
	return []byte(b.String()), true
}

// Object returns a retained object by its path relative to /<alias>/:
// "<token>-<gen>/init.mp4" or "<token>-<gen>/<msn>.m4s".
func (w *Window) Object(path string, now time.Time) ([]byte, bool) {
	w.purge(now)
	if s, ok := w.byPath[path]; ok {
		return s.data, true
	}
	for _, g := range w.gens {
		if g.path == path {
			return g.init, true
		}
	}
	return nil, false
}

// ObjectPaths lists the currently retained object paths (sorted); for tests and diagnostics.
func (w *Window) ObjectPaths() []string {
	var out []string
	for p := range w.byPath {
		out = append(out, p)
	}
	for _, g := range w.gens {
		out = append(out, g.path)
	}
	sort.Strings(out)
	return out
}
