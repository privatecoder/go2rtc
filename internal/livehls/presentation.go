package livehls

import (
	"encoding/binary"
	"errors"
	"math"
	"time"

	mediahls "github.com/AlexxIT/go2rtc/pkg/livehls"
)

// This file is the presentation adapter between the per-source segmenter and
// the alias window: one authority for public generation identity and fragment
// sequence numbers that survives source changes, plus the publication
// linearization point.

// currentLocked reports whether the work of an item is still the alias's
// current work: attachment, input epoch, local loss epoch and source epoch.
// This is the publication linearization point.
func (w *worker) currentLocked(it item) bool {
	a := w.a
	if a.run == nil || a.run != w.att.run || a.run.att != w.att || a.tearing {
		return false
	}
	if it.inputEpoch != a.inputEpoch.Load() || it.loss != w.in.loss.Load() {
		return false
	}
	st, _ := w.src.State()
	return st.Kind == srcReady && st.Epoch == w.srcEpoch && w.srcReady
}

// publish applies the outputs of one Push if their work is still current. seq
// is the silence sequence the Push ran under. It returns true if the item is
// post-gap and must be processed again from a fresh segmenter (another spell
// was recorded while it was pushed).
func (a *alias) publish(w *worker, it item, outs []mediahls.Output, err error, lastSample time.Time, seq uint64) (again bool) {
	a.mu.Lock()
	now := a.now()
	// time-based transitions are applied before the final identity check, even
	// if their timers have not run yet: a batch finished after grace or idle
	// expired must not refresh the expired generation
	a.applyExpiryLocked(now)
	if !w.currentLocked(it) {
		// superseded work: drop the entire result and reset private segmentation state
		a.mu.Unlock()
		w.fence("superseded")
		return false
	}
	// A silent spell recorded while this AU was pushed (a late timer) makes the
	// output obsolete: the segmenter held pre-gap state. The output is dropped.
	// If this very AU arrived after the gap it is the opening of the first
	// post-gap GOP and is processed again, from a fresh segmenter; the
	// attachment, source, loss, input epoch and grace were rechecked just above.
	if a.silenceSeq.Load() != seq {
		post := false
		if r := a.run; r != nil && r.att == w.att {
			post = it.arrival.Sub(a.silenceRefLocked(r, w.att)) > 2*a.targetDur()
		}
		a.mu.Unlock()
		w.fence("silence during push")
		return post
	}
	// silence is judged here, from ingress arrival stamps and the commit time,
	// whatever the timers did: (a) no input at all for longer than the outage
	// grace is an outage; (b) a segment whose last sample arrived more than two
	// targets before this commit is stale backlog, never published. Both drop
	// the whole batch and fence the segmenter, so only a keyframe that arrives
	// afterwards (a new generation) can recover.
	if last := w.in.lastArrival(); !last.IsZero() && now.Sub(last) > a.svc.cfg.OutageGrace {
		a.enterOutageLocked(now, "input silent beyond grace")
		a.mu.Unlock()
		w.fence("outage")
		return false
	}
	if hasSegment(outs) && now.Sub(lastSample) > 2*a.targetDur() {
		a.markDamagedLocked("stale input")
		a.svc.log.Debug().Str("alias", a.name).Msg("[livehls] stale batch dropped")
		a.mu.Unlock()
		w.fence("stale input")
		return false
	}
	// usable video: an AU the segmenter accepted into an open generation.
	// An AU that was ignored while waiting for a key or rejected by a budget
	// is not, even if Push returned no error. A Dropped output only reports the
	// previous GOP that a valid recovery key replaced: that key is usable, so a
	// drop does not suppress the update.
	usable := err == nil && w.seg.Active()
	if usable {
		r := a.run
		rearm := r.silenceHandled || !r.haveUsable
		r.lastUsable, r.haveUsable, r.silenceHandled = it.arrival, true, false
		if rearm {
			a.rescheduleLocked() // arm the timer of the next silent spell
		}
	}
	a.applyOutputsLocked(w, outs, err, now)
	a.mu.Unlock()
	return false
}

func (a *alias) applyOutputsLocked(w *worker, outs []mediahls.Output, err error, now time.Time) {
	for _, o := range outs {
		switch v := o.(type) {
		case mediahls.NewGeneration:
			w.pend = &pendingGen{local: v.Gen, init: v.Init, width: v.Width, height: v.Height}
		case mediahls.Segment:
			a.publishSegmentLocked(w, v, now)
		case mediahls.Dropped:
			a.svc.log.Debug().Str("alias", a.name).Str("reason", v.Reason).Msg("[livehls] dropped")
			a.markDamagedLocked(v.Reason)
		}
	}
	if err != nil {
		// never log the raw error text of media input
		a.markDamagedLocked("damaged input")
	}
}

func (a *alias) publishSegmentLocked(w *worker, seg mediahls.Segment, now time.Time) {
	local := seg.Gen // the segmenter's generation number
	known := w.mapped && w.mapLocal == local
	pub := w.mapPub
	first := !known
	if first {
		if w.pend == nil || w.pend.local != local {
			return // a generation we never saw start: discard
		}
		if a.pubGen == math.MaxUint64 {
			a.markDamagedLocked("generation counter exhausted")
			return
		}
		pub = a.pubGen + 1
	}

	if a.pubSeq == math.MaxUint32 {
		a.markDamagedLocked("fragment counter exhausted")
		return
	}
	next := a.pubSeq + 1
	if err := setMfhdSeq(seg.Data, next); err != nil {
		a.markDamagedLocked("unexpected fragment layout")
		w.fence("fragment layout")
		return
	}
	seg.Gen, seg.Seq = pub, next

	var ok bool
	if first {
		// the candidate init stays private until init and media fit together
		ok = a.win.ApplyFirst(mediahls.NewGeneration{Gen: pub, Init: w.pend.init, Width: w.pend.width, Height: w.pend.height}, seg, now)
	} else {
		ok = a.win.Apply(seg, now)
	}
	if !ok {
		// retained-byte budget: publish nothing, discard the open generation
		a.markDamagedLocked("retained byte budget")
		w.fence("budget")
		return
	}
	if first {
		a.pubGen = pub
		w.mapped, w.mapLocal, w.mapPub = true, local, pub // replaces the previous mapping: bounded
		w.pend = nil
	}
	a.pubSeq = next
	a.lastPublish, a.havePublish = a.win.LastPublish(), true
	a.segments.Add(1)
	a.svc.log.Debug().Str("alias", a.name).Uint64("generation", pub).Uint32("sequence", next).
		Dur("duration", seg.Duration).Int("bytes", len(seg.Data)).Msg("[livehls] segment")
	if a.state != stateLive {
		a.setStateLocked(stateLive, "segment published")
	} else {
		a.broadcastLocked()
	}
	a.rescheduleLocked()
}

var errFragmentLayout = errors.New("livehls: unexpected moof layout")

// setMfhdSeq rewrites the mfhd sequence number of a fragment in place: a
// checked box walk bounded to the leading moof, exactly one 16-byte version-0
// mfhd. Malformed layouts are an error (never a wrapped or reused number).
func setMfhdSeq(data []byte, seq uint32) error {
	if len(data) < 16 || string(data[4:8]) != "moof" {
		return errFragmentLayout
	}
	moof := uint64(binary.BigEndian.Uint32(data))
	if moof < 8 || moof > uint64(len(data)) {
		return errFragmentLayout
	}
	found := -1
	off := uint64(8)
	for off+8 <= moof {
		size := uint64(binary.BigEndian.Uint32(data[off:]))
		if size < 8 || off+size > moof {
			return errFragmentLayout
		}
		if string(data[off+4:off+8]) == "mfhd" {
			if found >= 0 || size != 16 || binary.BigEndian.Uint32(data[off+8:]) != 0 {
				return errFragmentLayout
			}
			found = int(off)
		}
		off += size
	}
	if off != moof {
		return errFragmentLayout // a trailing partial child header: the walk must land exactly on the boundary
	}
	if found < 0 {
		return errFragmentLayout
	}
	if binary.BigEndian.Uint32(data[found+12:]) != seq {
		binary.BigEndian.PutUint32(data[found+12:], seq)
	}
	return nil
}

func hasSegment(outs []mediahls.Output) bool {
	for _, o := range outs {
		if _, ok := o.(mediahls.Segment); ok {
			return true
		}
	}
	return false
}
