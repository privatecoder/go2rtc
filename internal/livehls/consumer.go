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

	qmu       sync.Mutex
	q         []item
	qBytes    int
	reserved  int // admitted but not yet appended (copy in progress)
	reservedB int

	// live reports whether srcEpoch is still the source's current ready epoch
	// (nil: always). It is evaluated under qmu, together with the capacity
	// check, and again before the item is appended: a retired source's
	// callback can never take capacity or advance the loss accounting.
	live func(srcEpoch uint64) bool

	lastArr time.Time // ingress arrival of the newest AU of a live source (qmu)

	loss      atomic.Uint64 // local loss epoch: bumped on overflow/oversize
	lossEpoch atomic.Uint64 // source epoch the latest loss belongs to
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

	// identity and time are captured before anything can wait: a callback that
	// queues behind another packet's copy must not emerge on the far side of a fence
	inputEpoch := in.epoch()
	arrival := in.now()
	size := len(p.Payload)

	in.qmu.Lock()
	if in.live != nil && !in.live(srcEpoch) {
		in.qmu.Unlock() // a retired source: touches neither capacity nor loss
		return
	}
	in.lastArr = arrival
	if size > in.limits.maxAU || len(in.q)+in.reserved >= in.limits.rawAUs ||
		in.qBytes+in.reservedB+size > in.limits.bytes {
		// overflow or oversize: fence the open GOP, discard this item, tag
		// subsequent items with the new epoch; the worker consumes the loss
		// on its wake even if no later AU arrives. The loss belongs to the
		// source epoch that delivered the item.
		in.lossEpoch.Store(srcEpoch)
		in.loss.Add(1)
		in.dropped.Add(1)
		in.qmu.Unlock()
		in.wake()
		return
	}
	loss := in.loss.Load()
	in.reserved++
	in.reservedB += size
	in.qmu.Unlock()

	payload := append(make([]byte, 0, size), p.Payload...)

	in.qmu.Lock()
	in.reserved--
	in.reservedB -= size
	if in.live != nil && !in.live(srcEpoch) {
		in.qmu.Unlock() // the source was replaced while the copy ran: discard silently
		in.wake()
		return
	}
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

// flush discards everything queued (a fence).
func (in *ingress) flush() {
	in.qmu.Lock()
	in.q = nil
	in.qBytes = 0
	in.qmu.Unlock()
}

// queued reports the queue occupancy (for tests and diagnostics).
func (in *ingress) queued() (n, bytes int) {
	in.qmu.Lock()
	defer in.qmu.Unlock()
	return len(in.q), in.qBytes
}
