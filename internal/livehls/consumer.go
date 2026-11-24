package livehls

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// This file is the generic ingress: the bounded queue between the producer's
// packet path and the alias worker. It knows nothing about how a source
// delivers packets or reports its state (see source.go for that boundary).
// livehls only supports raw access units (one AU per packet, 90 kHz timestamp).

// queueLimits are the internal ingress bounds of one attachment (per alias).
type queueLimits struct {
	rawAUs int // queued raw access units
	bytes  int // queued payload bytes
	maxAU  int // largest accepted access unit
}

func defaultLimits() queueLimits {
	return queueLimits{rawAUs: 256, bytes: 8 << 20, maxAU: 4 << 20}
}

// item is one owned entry of the ingress queue. Payload is a private copy:
// producer buffers are only borrowed for the duration of the offer.
type item struct {
	srcEpoch   uint64    // immutable source epoch of the delivering tap
	inputEpoch uint64    // alias input epoch, sampled on entry
	loss       uint64    // local loss epoch at admission
	arrival    time.Time // ingress arrival time, sampled on entry
	ts         uint32
	payload    []byte
}

// ingress is one bounded ingress queue.
type ingress struct {
	limits queueLimits
	now    func() time.Time
	epoch  func() uint64 // alias input epoch

	// qmu is the single short ingress section: an offer validates its identity
	// (source epoch and alias input epoch), checks the bound, copies at most one
	// admissible AU and enqueues it while holding it. A change of either epoch
	// is therefore linearized against the section (no reservation outlives it),
	// and a retired copy can never hold capacity. Nothing in it blocks, calls
	// the alias or the stream, or logs. The copy is bounded by maxAU.
	qmu      sync.Mutex
	q        []item
	qBytes   int
	curSrc   uint64 // highest source epoch admitted so far (qmu)
	curInput uint64 // highest alias input epoch admitted so far (qmu)

	// live reports whether srcEpoch is still the source's current ready epoch
	// (nil: always). It is evaluated inside the section, together with the
	// capacity check: a retired source's callback can never take capacity,
	// advance the loss accounting or touch the arrival clock.
	live func(srcEpoch uint64) bool

	lastArr time.Time // newest ingress arrival of a live source and current input, monotonic (qmu)

	loss      atomic.Uint64 // local loss epoch: bumped on overflow/oversize
	lossEpoch atomic.Uint64 // source epoch the latest loss belongs to
	lossInput atomic.Uint64 // alias input epoch the latest loss belongs to
	dropped   atomic.Uint64 // diagnostics

	sig  chan struct{} // coalesced wake-up for the worker
	done chan struct{} // closed by stop; the queue itself is never closed
	once sync.Once
}

func newIngress(limits queueLimits, now func() time.Time, epoch func() uint64) *ingress {
	return &ingress{limits: limits, now: now, epoch: epoch, sig: make(chan struct{}, 1), done: make(chan struct{})}
}

func (in *ingress) stop() { in.once.Do(func() { close(in.done) }) }

func (in *ingress) wake() {
	select {
	case in.sig <- struct{}{}:
	default:
	}
}

// testHookOfferEntered lets tests pause an offer right after its entry identity
// was captured and before it takes the queue lock.
var testHookOfferEntered func()

// offer runs on the producer's packet path: it stamps identity and time on
// entry, reserves bounded capacity, copies the payload outside the queue lock
// and signals the worker. No logging, no alias/stream locks. The caller
// (the source) only calls it for the current source epoch.
func (in *ingress) offer(srcEpoch uint64, p *core.Packet) {
	select {
	case <-in.done:
		return
	default:
	}

	// The entry identity (the time and the alias input epoch) is captured BEFORE
	// anything can make the offer wait, and validated under the queue lock before
	// the offer may touch bytes, loss or the arrival clock: an offer that entered
	// before a fence (grace, outage, release) belongs to the old input and is
	// dropped, whenever it gets the lock.
	// The identity is read BEFORE the clock: whatever the clock call waits for (the
	// scheduler, a lock), an offer that gets a time before a fence can only carry
	// the epoch from before it; reading the clock first would let an offer that
	// holds an old timestamp pick up the new epoch and pass the validation below.
	inputEpoch := in.epoch()
	arrival := in.now()
	size := len(p.Payload)
	if testHookOfferEntered != nil {
		testHookOfferEntered()
	}

	in.qmu.Lock()
	if inputEpoch != in.epoch() {
		in.qmu.Unlock() // an input that was fenced meanwhile: no capacity, no loss, no arrival
		return
	}
	if in.live != nil && !in.live(srcEpoch) {
		in.qmu.Unlock() // a retired source: touches neither capacity, loss nor the arrival clock
		return
	}
	// The first admission after an epoch change retires the old queue in the same
	// step (before the capacity decision): whatever a retired source or a fenced
	// input left queued is dead and must not hold the new identity's capacity.
	if srcEpoch > in.curSrc || inputEpoch > in.curInput {
		in.purgeLocked(func(it item) bool { return it.srcEpoch < srcEpoch || it.inputEpoch < inputEpoch })
		in.curSrc, in.curInput = max(in.curSrc, srcEpoch), max(in.curInput, inputEpoch)
	}
	if arrival.After(in.lastArr) {
		in.lastArr = arrival
	}
	if size > in.limits.maxAU || len(in.q) >= in.limits.rawAUs || in.qBytes+size > in.limits.bytes {
		// overflow or oversize: fence the open GOP, discard this item, tag
		// subsequent items with the new epoch; the worker consumes the loss
		// on its wake even if no later AU arrives. The loss belongs to the
		// source epoch and the input epoch that delivered the item.
		in.lossEpoch.Store(srcEpoch)
		in.lossInput.Store(inputEpoch)
		in.loss.Add(1)
		in.dropped.Add(1)
		in.qmu.Unlock()
		in.wake()
		return
	}
	loss := in.loss.Load()

	// one bounded copy (at most maxAU bytes) inside the section
	payload := append(make([]byte, 0, size), p.Payload...)

	in.q = append(in.q, item{
		srcEpoch:   srcEpoch,
		inputEpoch: inputEpoch,
		loss:       loss,
		arrival:    arrival,
		ts:         p.Timestamp,
		payload:    payload,
	})
	in.qBytes += size
	in.qmu.Unlock()

	in.wake()
}

// lastArrival is the ingress arrival time of the newest offered AU.
func (in *ingress) lastArrival() time.Time {
	in.qmu.Lock()
	defer in.qmu.Unlock()
	return in.lastArr
}

// pop returns the oldest queued item and releases its reservation.
func (in *ingress) pop() (item, bool) {
	in.qmu.Lock()
	defer in.qmu.Unlock()
	if len(in.q) == 0 {
		return item{}, false
	}
	it := in.q[0]
	in.q[0] = item{} // do not keep the payload reachable
	in.q = in.q[1:]
	if len(in.q) == 0 {
		in.q = nil
	}
	in.qBytes -= len(it.payload)
	return it, true
}

// flush discards what belongs to an input epoch that is no longer current (a
// fence: the caller bumped the alias input epoch first). An item admitted
// after the bump belongs to the new input and stays.
func (in *ingress) flush() {
	in.qmu.Lock()
	current := in.epoch()
	in.purgeLocked(func(it item) bool { return it.inputEpoch != current })
	in.qmu.Unlock()
}

// purgeLocked removes the queued items for which drop reports true (qmu held)
// and releases their accounting.
func (in *ingress) purgeLocked(drop func(item) bool) {
	kept := in.q[:0]
	for _, it := range in.q {
		if drop(it) {
			in.qBytes -= len(it.payload)
			continue
		}
		kept = append(kept, it)
	}
	for i := len(kept); i < len(in.q); i++ {
		in.q[i] = item{} // do not keep the payload reachable
	}
	in.q = kept
	if len(in.q) == 0 {
		in.q = nil
	}
}

// queued reports the queue occupancy (for tests and diagnostics).
func (in *ingress) queued() (n, bytes int) {
	in.qmu.Lock()
	defer in.qmu.Unlock()
	return len(in.q), in.qBytes
}
