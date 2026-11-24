package livehls

import (
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	mediahls "github.com/AlexxIT/go2rtc/pkg/livehls"
)

// pendingGen is a generation announced by the segmenter that stays private
// until its first valid segment can be stored.
type pendingGen struct {
	local         uint64
	init          []byte
	width, height uint32
}

// worker is the single goroutine of an attachment. It owns the segmenter; HTTP
// never calls it. Only raw access units are supported (one AU per packet, a
// 90 kHz timestamp): BC delivers in-band parameter sets and self-contained
// I-frames.
type worker struct {
	a   *alias
	att *attachment
	in  *ingress
	src source

	seg *mediahls.Segmenter

	codec    core.Codec
	mcodec   mediahls.Codec
	srcEpoch uint64
	srcReady bool
	srcKind  srcKind

	inputEpoch  uint64
	localLoss   uint64
	silenceSeen uint64
	prevArr     time.Time // ingress arrival of the previously pushed AU

	pend *pendingGen
	// the one active local-to-public generation mapping (only the current and
	// the pending generation are ever needed: the segmenter's outputs are ordered)
	mapped   bool
	mapLocal uint64
	mapPub   uint64
}

func (a *alias) worker(att *attachment) {
	w := &worker{a: a, att: att, in: att.in, src: att.src, inputEpoch: a.inputEpoch.Load(), silenceSeen: a.silenceSeq.Load()}
	for {
		st, changed := w.src.State()
		if !w.handleState(st) {
			return
		}
		w.checkEpoch()
		w.checkLoss() // a loss is consumed on the wake itself, also when no later AU arrives
		for {
			it, ok := w.in.pop()
			if !ok {
				break
			}
			// re-read the source state per item: a replacement must be seen before its first packet is judged
			st, _ = w.src.State()
			if !w.handleState(st) {
				return
			}
			w.process(it)
		}
		select {
		case <-w.in.done:
			return
		case <-w.in.sig:
		case <-changed:
		}
	}
}

// handleState reacts to a source state; false ends the worker.
func (w *worker) handleState(st sourceState) bool {
	switch st.Kind {
	case srcReady:
		if !w.srcReady || st.Epoch != w.srcEpoch {
			w.newSource(st)
		}
	case srcLost, srcUnsupported:
		if w.srcReady || w.srcKind != st.Kind {
			w.dropSource()
			reason := "source lost"
			if st.Kind == srcUnsupported {
				reason = "unsupported source"
			}
			w.a.sourceDegraded(w.att, reason)
		}
	case srcRemoved:
		w.dropSource()
		w.a.sourceRemoved(w.att)
		w.srcKind = st.Kind
		return false
	case srcRevoked:
		w.dropSource()
		w.a.sourceRevoked(w.att)
		w.srcKind = st.Kind
		return false
	case srcClosed:
		w.dropSource()
		return false
	}
	w.srcKind = st.Kind
	return true
}

// newSource starts from scratch for a new physical source (or a replacement,
// even an identical one): a fresh segmenter with the actual codec; no state of
// the old source survives.
func (w *worker) newSource(st sourceState) {
	w.dropSource()

	name := mediahls.CodecH264
	if st.Codec.Name == core.CodecH265 {
		name = mediahls.CodecHEVC
	}
	seg, err := mediahls.NewSegmenter(mediahls.SegmenterConfig{
		Codec:       name,
		Target:      w.a.targetDur(),
		MaxGap:      2 * w.a.targetDur(),
		MaxAUBytes:  w.a.svc.limits.maxAU,
		MaxGOPBytes: 32 << 20,
	})
	if err != nil || !supportedCodec(&st.Codec) || st.Codec.IsRTP() {
		// only raw 90 kHz H.264/H.265 access units are supported
		w.a.sourceDegraded(w.att, "unsupported track")
		return
	}
	w.seg, w.mcodec, w.codec = seg, name, st.Codec
	w.srcEpoch, w.srcReady = st.Epoch, true
}

func (w *worker) dropSource() {
	w.seg, w.pend, w.mapped = nil, nil, false
	w.srcReady = false
}

// fence discards the open GOP and every partial state; a fresh independent
// access unit with complete parameter sets is needed afterwards.
func (w *worker) fence(reason string) {
	if w.seg != nil {
		w.seg.Reset(reason)
	}
	w.pend = nil
	w.prevArr = time.Time{}
}

// checkEpoch applies an alias-wide input fence (grace expiry, outage, release)
// and the reset that follows a silent spell.
func (w *worker) checkEpoch() {
	if e := w.a.inputEpoch.Load(); e != w.inputEpoch {
		w.inputEpoch = e
		w.fence("input fence")
	}
	if s := w.a.silenceSeq.Load(); s != w.silenceSeen {
		w.silenceSeen = s
		w.fence("silence")
	}
}

// checkLoss consumes a queue overflow/oversize of the current attachment. A
// loss belongs to the source epoch that delivered the item: one of a retired
// source is absorbed without touching the replacement, one of a source this
// worker has not seen yet waits until the worker has switched to it.
func (w *worker) checkLoss() {
	l := w.in.loss.Load()
	if l == w.localLoss {
		return
	}
	switch le := w.in.lossEpoch.Load(); {
	case w.in.lossInput.Load() < w.a.inputEpoch.Load():
		// the loss was charged to an input the alias has fenced since: the fence
		// already reset everything it could have damaged
		w.localLoss = l
		return
	case le > w.srcEpoch:
		return // the state change that makes it current is about to be handled
	case le < w.srcEpoch || !w.srcReady:
		w.localLoss = l // belonged to a source that is gone
		return
	}
	w.localLoss = l
	w.a.queueLosses.Add(1)
	w.fence("queue overflow")
	w.a.sourceDegraded(w.att, "queue overflow")
}

// testHookBeforePublish lets tests move the clock between Push and publication.
var testHookBeforePublish func()

// testHookAfterEpoch lets tests run a timer between the worker's epoch checks
// and its arrival-side silence check.
var testHookAfterEpoch func()

func (w *worker) process(it item) {
	// an item that proves post-gap although another silent spell was recorded
	// during its Push is processed once more, from a fresh segmenter
	for again, n := true, 0; again && n < 2; n++ {
		again = w.processOnce(it)
	}
}

// processOnce returns true if the item must be processed again.
func (w *worker) processOnce(it item) bool {
	a := w.a

	w.checkEpoch()
	w.checkLoss()

	// an item must be valid before it can cause any transition: one of a
	// retired source, an older input epoch or a loss fence is dropped silently
	if !w.srcReady || w.seg == nil || it.srcEpoch != w.srcEpoch || it.inputEpoch != w.inputEpoch || it.loss != w.localLoss {
		return false // stale work
	}
	if len(it.payload) == 0 {
		return false
	}
	if testHookAfterEpoch != nil {
		testHookAfterEpoch()
	}

	// The silence state is read once, under the alias mutex, whatever recorded
	// it: this AU's own arrival (a gap longer than twice the target, once per
	// spell, judged by ingress time) or a timer that ran earlier, also one that
	// ran after the epoch checks above. A spell the worker has not applied yet
	// resets the open GOP BEFORE this AU is pushed; this AU and everything
	// queued behind it are post-gap and stay valid (the input epoch is not
	// changed), so the first complete post-gap GOP is preserved.
	seq := a.silenceCheck(w.att, it.arrival)
	if seq != w.silenceSeen {
		w.silenceSeen = seq
		w.fence("silence")
	}

	// the arrival of the sample before this AU: a segment cut by this AU ends there
	last := w.prevArr
	if last.IsZero() {
		last = it.arrival
	}
	w.prevArr = it.arrival

	outs, err := w.seg.Push(it.payload, it.ts) // outside every lock
	if testHookBeforePublish != nil {
		testHookBeforePublish()
	}
	return a.publish(w, it, outs, err, last, seq)
}

// silenceCheck records a silent spell longer than twice the target ending at
// this arrival (measured from the last usable AU, or from the activation if
// there was none), once per spell, and returns the authoritative silence
// sequence, which includes a spell that a timer recorded.
func (a *alias) silenceCheck(att *attachment, arrival time.Time) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.run
	if r == nil || r != att.run || r.att != att || a.tearing || r.silenceHandled {
		return a.silenceSeq.Load()
	}
	ref := r.lastUsable
	if !r.haveUsable {
		ref = att.activatedAt
	}
	if !ref.IsZero() && arrival.Sub(ref) > 2*a.targetDur() {
		a.silenceSpellLocked(r)
	}
	return a.silenceSeq.Load()
}

// sourceDegraded records a source-side problem (loss, unsupported, overflow).
func (a *alias) sourceDegraded(att *attachment, reason string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if r := a.run; r != nil && r.att == att && !a.tearing {
		a.markDamagedLocked(reason)
	}
}
