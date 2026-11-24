package livehls

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	mediahls "github.com/AlexxIT/go2rtc/pkg/livehls"
	"github.com/rs/zerolog"
)

type state uint8

const (
	stateIdle state = iota
	stateStarting
	stateLive
	stateDegraded
	stateOutage
)

func (s state) String() string {
	switch s {
	case stateIdle:
		return "idle"
	case stateStarting:
		return "starting"
	case stateLive:
		return "live"
	case stateDegraded:
		return "degraded"
	case stateOutage:
		return "outage"
	}
	return "unknown"
}

// attachment is one consumer attached to the stream plus its worker. A failed
// attach is followed by a new attachment (a closed binding cannot be reused).
type attachment struct {
	id  uint64
	run *run

	src source   // how the stream's video reaches us (see source.go)
	in  *ingress // bounded queue between the packet path and the worker

	started        bool // Stream.AddConsumer was called
	attached       bool // ... and succeeded
	attachFinished chan struct{}
	attachErr      error
	detachOnce     sync.Once

	workerDone  chan struct{}
	activatedAt time.Time
}

// run is one wanted period of an alias: from the first demand (or warm start)
// to the idle release.
type run struct {
	id      uint64
	startAt time.Time
	att     *attachment
	retry   Timer

	lastUsable     time.Time // ingress arrival of the last complete acceptable video AU
	haveUsable     bool
	silenceHandled bool // the current silent spell was already fenced
}

// alias owns the lifecycle of one public alias. One mutex guards all of its
// state; media work, network writes, Stream calls and goroutine joins happen
// outside of it.
type alias struct {
	svc    *Service
	name   string
	cfg    AliasConfig
	stream *streams.Stream

	mu             sync.Mutex
	state          state
	run            *run
	nextRunID      uint64
	nextAttID      uint64
	tearing        bool // an idle/shutdown teardown is running
	cleaning       int  // terminal-removal cleanups (detach + worker exit) still running
	waiters        int  // HTTP requests waiting for their first segment
	revoked        bool // the source became ineligible: unavailable until restart
	lastDemand     time.Time
	hasDemand      bool
	notify         chan struct{} // replaced and closed on every change that waiters care about
	win            *mediahls.Window
	pubGen         uint64
	pubSeq         uint32
	retired        map[string]mediahls.RetiredObject
	lastPublish    time.Time
	havePublish    bool
	failCount      int
	timer          Timer
	timerGen       uint64
	reason         string
	degradedInfoAt time.Time // pending info notice for a spell that began while live

	inputEpoch atomic.Uint64 // fences queued input; bumped on grace expiry, outage and release
	silenceSeq atomic.Uint64 // counts silent spells: a worker resets its segmenter, queued post-gap input stays valid
	writers    chan struct{} // bounds concurrent response bodies

	// diagnostics (atomics: read without the alias lock)
	attaches, attachFailures, releases, segments, drops, queueLosses atomic.Uint64
}

func newAlias(s *Service, name string, cfg AliasConfig, stream *streams.Stream) (*alias, error) {
	a := &alias{
		svc:     s,
		name:    name,
		cfg:     cfg,
		stream:  stream,
		notify:  make(chan struct{}),
		retired: map[string]mediahls.RetiredObject{},
		writers: make(chan struct{}, s.maxWriters),
	}
	win, err := mediahls.NewWindow(mediahls.WindowConfig{
		Alias:    name,
		Token:    s.token,
		Target:   int(s.cfg.Target),
		Entries:  5,
		MaxBytes: s.retainBytes,
		// retired URLs that are still promised count against the same budget as
		// the window's own objects; every window operation runs under a.mu
		Held: a.retiredBytes,
	})
	if err != nil {
		return nil, err
	}
	a.win = win
	return a, nil
}

// retiredBytes returns the bytes of unexpired retired objects (a.mu held).
func (a *alias) retiredBytes(now time.Time) int {
	n := 0
	for _, o := range a.retired {
		if now.Before(o.Expiry) {
			n += len(o.Data)
		}
	}
	return n
}

func (a *alias) now() time.Time { return a.svc.deps.Clock.Now() }

func (a *alias) targetDur() time.Duration { return time.Duration(a.svc.cfg.Target) * time.Second }

// ---- state and notification ----

func (a *alias) setStateLocked(s state, reason string) {
	if a.state == s {
		return
	}
	old := a.state
	level := zerolog.InfoLevel
	if old == stateDegraded {
		// A recovery or teardown can beat a delayed diagnostic timer.
		a.reportDegradedLocked(a.now())
		if s == stateLive && !a.degradedInfoAt.IsZero() {
			level = zerolog.DebugLevel
		}
		a.degradedInfoAt = time.Time{}
	} else if old == stateLive && s == stateDegraded {
		level = zerolog.DebugLevel
	}
	a.state = s
	a.reason = reason
	a.stateEventLocked(level).Str("from", old.String()).Str("to", s.String()).Msg("[livehls] state")
	a.broadcastLocked()
}

func (a *alias) stateEventLocked(level zerolog.Level) *zerolog.Event {
	e := a.svc.log.WithLevel(level).Str("alias", a.name).Str("reason", a.reason)
	if a.run != nil && a.run.att != nil {
		e = e.Uint64("attachment", a.run.att.id)
	}
	return e.Uint64("generation", a.pubGen).Uint32("sequence", a.pubSeq)
}

func (a *alias) reportDegradedLocked(now time.Time) {
	if !a.degradedInfoAt.IsZero() && !now.Before(a.degradedInfoAt) {
		a.stateEventLocked(zerolog.InfoLevel).Str("state", stateDegraded.String()).Msg("[livehls] still degraded")
		a.degradedInfoAt = time.Time{}
	}
}

func (a *alias) broadcastLocked() {
	close(a.notify)
	a.notify = make(chan struct{})
}

// wantedLocked reports whether the alias is wanted: warm, a request is still
// waiting for its first segment, or the last valid demand is younger than idle.
func (a *alias) wantedLocked(now time.Time) bool {
	if a.cfg.Warm || a.waiters > 0 {
		return true
	}
	return a.hasDemand && now.Before(a.lastDemand.Add(a.svc.cfg.Idle))
}

// busyLocked reports whether a previous teardown or cleanup of this alias is
// still running: no new run (and so no new add) may start meanwhile.
func (a *alias) busyLocked() bool { return a.tearing || a.cleaning > 0 }

// maybeStartLocked is the one place that starts a run: warm aliases at
// startup, a recorded demand after a teardown/cleanup. It never overwrites a
// run and never overlaps a remove with an add.
func (a *alias) maybeStartLocked() {
	if a.run != nil || a.busyLocked() || a.svc.isClosed() || a.revoked {
		return
	}
	// the demand is judged now, under the alias lock: a request that was
	// cancelled or expired while a teardown ran does not start anything
	if a.wantedLocked(a.now()) {
		a.startRunLocked(a.now())
	}
}

// revokeLocked makes the alias permanently unavailable (the source reported
// itself ineligible; the protected stream cannot change on its own): its lease is released, the playlist
// answers 503 and no substitute is ever dialed. Logged once, without the URL.
func (a *alias) revokeLocked(now time.Time, reason string) {
	if a.revoked {
		return
	}
	a.revoked = true
	a.svc.log.Error().Str("alias", a.name).Str("reason", reason).Msg("[livehls] alias unavailable until restart")
	a.releaseLocked(now, "source unavailable")
	a.broadcastLocked()
}

// sourceRevoked handles the terminal SourceRevoked of the producer.
func (a *alias) sourceRevoked(att *attachment) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if r := a.run; r != nil && r == att.run && r.att == att {
		a.revokeLocked(a.now(), "source identity changed")
	}
}

// ---- demand and runs ----

// noteDemandLocked records valid demand (once per HTTP request) and starts a
// run if the alias is cold; during teardown/cleanup the demand is remembered.
func (a *alias) noteDemandLocked(now time.Time) {
	a.lastDemand, a.hasDemand = now, true
	if a.svc.isClosed() {
		return
	}
	if a.run == nil {
		a.maybeStartLocked()
	}
	a.rescheduleLocked()
}

// touchLocked refreshes the idle deadline of an active alias; it never starts one.
func (a *alias) touchLocked(now time.Time) {
	if a.run != nil && !a.tearing {
		a.lastDemand, a.hasDemand = now, true
		a.rescheduleLocked()
	}
}

func (a *alias) startRunLocked(now time.Time) {
	a.nextRunID++
	r := &run{id: a.nextRunID, startAt: now}
	a.run = r
	a.failCount = 0
	a.havePublish = false
	a.setStateLocked(stateStarting, "run start")
	a.startAttachLocked(a.newAttachmentLocked(r))
	a.rescheduleLocked()
}

// newAttachmentLocked creates the consumer and starts its worker.
func (a *alias) newAttachmentLocked(r *run) *attachment {
	a.nextAttID++
	att := &attachment{id: a.nextAttID, run: r, attachFinished: make(chan struct{}), workerDone: make(chan struct{})}
	att.in = newIngress(a.svc.limits, a.now, a.inputEpoch.Load)
	att.src = a.svc.deps.NewSource(&a.svc.deps, att.in)
	r.att = att
	a.svc.wg.Add(1)
	go func() {
		defer a.svc.wg.Done()
		defer close(att.workerDone)
		a.worker(att)
	}()
	return att
}

// startAttachLocked runs the synchronous Stream.AddConsumer off the caller's goroutine.
func (a *alias) startAttachLocked(att *attachment) {
	att.started = true
	a.attaches.Add(1)
	a.svc.wg.Add(1)
	go func() {
		defer a.svc.wg.Done()
		err := att.src.Attach(a.stream)
		a.attachDone(att, err)
	}()
}

func (a *alias) attachDone(att *attachment, err error) {
	a.mu.Lock()
	att.attachErr = err
	close(att.attachFinished)

	r := a.run
	if r == nil || r != att.run || r.att != att {
		// the run was released or replaced meanwhile; retireAtt removes a late success exactly once
		a.mu.Unlock()
		return
	}
	now := a.now()
	if err != nil {
		a.attachFailures.Add(1)
		r.att = nil
		a.failCount++
		d := backoff(a.failCount)
		a.svc.log.Info().Str("alias", a.name).Int("failures", a.failCount).Dur("retry_in", d).Msg("[livehls] attach failed")
		a.scheduleRetryLocked(r, d)
		a.mu.Unlock()
		// the failed attachment's consumer and worker are ours to clean up
		a.svc.wg.Add(1)
		go func() {
			defer a.svc.wg.Done()
			a.retireAtt(att)
		}()
		return
	}
	att.attached = true
	att.activatedAt = now
	a.failCount = 0
	a.svc.log.Info().Str("alias", a.name).Uint64("attachment", att.id).Msg("[livehls] attached")
	a.rescheduleLocked()
	a.mu.Unlock()
}

// backoff is the retry schedule for failed attaches: 1, 2, 4, 8, 16, then 30 s.
func backoff(failures int) time.Duration {
	switch {
	case failures <= 1:
		return time.Second
	case failures == 2:
		return 2 * time.Second
	case failures == 3:
		return 4 * time.Second
	case failures == 4:
		return 8 * time.Second
	case failures == 5:
		return 16 * time.Second
	}
	return 30 * time.Second
}

func (a *alias) scheduleRetryLocked(r *run, d time.Duration) {
	if r.retry != nil {
		r.retry.Stop()
	}
	r.retry = a.svc.deps.Clock.AfterFunc(d, func() { a.retryAttach(r) })
}

func (a *alias) retryAttach(r *run) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.run != r || r.att != nil || a.svc.isClosed() {
		return
	}
	now := a.now()
	if !a.wantedLocked(now) {
		a.releaseLocked(now, "idle")
		return
	}
	a.startAttachLocked(a.newAttachmentLocked(r))
}

// retireAtt removes an attachment: it waits for an in-flight add (a late
// success is removed exactly once), stops the consumer and joins the worker.
// It must not be called with a.mu held.
func (a *alias) retireAtt(att *attachment) {
	a.mu.Lock()
	started := att.started
	a.mu.Unlock()

	if started {
		<-att.attachFinished
	}
	if started && att.attachErr == nil {
		att.detachOnce.Do(func() { att.src.Detach(a.stream) })
	}
	att.src.Close()
	<-att.workerDone
}

// sourceRemoved handles the terminal SourceRemoved of the producer: remove the
// old consumer, then resume the initial attach backoff while the alias is wanted.
func (a *alias) sourceRemoved(att *attachment) {
	a.mu.Lock()
	r := a.run
	if r == nil || r != att.run || r.att != att {
		a.mu.Unlock()
		return
	}
	r.att = nil
	a.failCount = 0
	a.svc.log.Info().Str("alias", a.name).Uint64("attachment", att.id).Str("reason", "source removed").Msg("[livehls] source removed")
	a.markDamagedLocked("source removed")
	// the cleanup keeps the alias busy until the detach and the worker exit
	// are done: no idle release may start a successor add meanwhile
	a.cleaning++
	a.svc.wg.Add(1)
	a.mu.Unlock()

	go func() {
		defer a.svc.wg.Done()
		a.retireAtt(att)
		a.mu.Lock()
		a.cleaning--
		if a.run == r && r.att == nil && !a.svc.isClosed() {
			a.scheduleRetryLocked(r, backoff(1))
		}
		a.maybeStartLocked()
		a.mu.Unlock()
	}()
}

// releaseLocked ends a run: fence the input, retire the playlist, and remove
// the consumer outside the lock. The alias is idle again once cleanup finished.
func (a *alias) releaseLocked(now time.Time, reason string) {
	r := a.run
	if r == nil {
		return
	}
	a.run = nil
	a.releases.Add(1)
	if r.retry != nil {
		r.retry.Stop()
	}
	att := r.att
	r.att = nil

	a.retireLocked(now)
	a.inputEpoch.Add(1)
	a.tearing = true
	a.setStateLocked(stateIdle, reason)
	a.rescheduleLocked()

	a.svc.wg.Add(1)
	go func() {
		defer a.svc.wg.Done()
		if att != nil {
			a.retireAtt(att)
		}
		a.mu.Lock()
		a.tearing = false
		a.maybeStartLocked() // recorded demand (or a warm alias) starts the successor; one owner at a time
		a.mu.Unlock()
	}()
}

// retireLocked ends the playlist: the window is reset (counters stay
// monotonic) and every still-promised object moves to the retired ledger with
// its deadline, so it stays fetchable without reviving the playlist.
func (a *alias) retireLocked(now time.Time) {
	for _, o := range a.win.Retire(now) {
		if old, ok := a.retired[o.Path]; ok && old.Expiry.Before(o.Expiry) {
			continue // keep earlier deadlines
		}
		a.retired[o.Path] = o
	}
	a.havePublish = false
}

// ---- degradation, outage, fences ----

func (a *alias) markDamagedLocked(reason string) {
	a.drops.Add(1)
	switch a.state {
	case stateLive:
		a.degradeLiveLocked(reason, a.now())
	case stateStarting:
		a.setStateLocked(stateDegraded, reason)
	}
}

func (a *alias) degradeLiveLocked(reason string, since time.Time) {
	a.degradedInfoAt = since.Add(2*a.targetDur() + time.Nanosecond)
	a.setStateLocked(stateDegraded, reason)
}

// The first instant strictly beyond 1.5 targets is shared by the timer and
// elapsed-time checks at publication and on HTTP requests.
func (a *alias) missedPublicationAtLocked() time.Time {
	var base time.Time
	switch {
	case a.state == stateLive:
		base = a.lastPublish
	case a.state == stateStarting && !a.havePublish && a.run.att != nil && a.run.att.attached:
		base = a.run.att.activatedAt
	default:
		return time.Time{}
	}
	return base.Add(3*a.targetDur()/2 + time.Nanosecond)
}

// fenceInputLocked invalidates queued input and all work in flight: workers
// compare the epoch before Push and again at publication.
func (a *alias) fenceInputLocked(reason string) {
	a.inputEpoch.Add(1)
	if r := a.run; r != nil && r.att != nil {
		r.att.in.flush()
		r.att.in.wake()
	}
	a.svc.log.Debug().Str("alias", a.name).Str("reason", reason).Msg("[livehls] input fenced")
}

func (a *alias) enterOutageLocked(now time.Time, reason string) {
	a.fenceInputLocked(reason)
	a.retireLocked(now)
	a.setStateLocked(stateOutage, reason)
}

// applyExpiryLocked applies the time-based transitions even if their timer has not run yet.
func (a *alias) applyExpiryLocked(now time.Time) {
	a.pruneRetiredLocked(now)
	if a.run == nil {
		return
	}
	if !a.cfg.Warm && a.waiters == 0 && !now.Before(a.lastDemand.Add(a.svc.cfg.Idle)) && !a.tearing {
		a.releaseLocked(now, "idle")
		return
	}
	switch a.state {
	case stateStarting, stateLive, stateDegraded:
		if !now.Before(a.graceBaseLocked().Add(a.svc.cfg.OutageGrace)) {
			a.enterOutageLocked(now, "no publication within grace")
			return
		}
	}
	if at := a.missedPublicationAtLocked(); !at.IsZero() && !now.Before(at) {
		if a.state == stateLive {
			a.degradeLiveLocked("no publication", a.lastPublish)
		} else {
			a.setStateLocked(stateDegraded, "no first publication")
		}
	}
	a.reportDegradedLocked(now)
}

func (a *alias) graceBaseLocked() time.Time {
	if a.havePublish {
		return a.lastPublish
	}
	return a.run.startAt
}

func (a *alias) pruneRetiredLocked(now time.Time) {
	for k, o := range a.retired {
		if !now.Before(o.Expiry) {
			delete(a.retired, k)
		}
	}
}

// ---- timer ----

// rescheduleLocked arms one timer for the earliest pending deadline.
func (a *alias) rescheduleLocked() {
	a.timerGen++
	if a.timer != nil {
		a.timer.Stop()
		a.timer = nil
	}
	if a.svc.isClosed() {
		return
	}
	now := a.now()
	var next time.Time
	consider := func(t time.Time) {
		if next.IsZero() || t.Before(next) {
			next = t
		}
	}

	for _, o := range a.retired {
		consider(o.Expiry)
	}
	if r := a.run; r != nil && !a.tearing {
		if !a.cfg.Warm && a.waiters == 0 {
			consider(a.lastDemand.Add(a.svc.cfg.Idle))
		}
		switch a.state {
		case stateStarting, stateLive, stateDegraded:
			consider(a.graceBaseLocked().Add(a.svc.cfg.OutageGrace))
		}
		if at := a.missedPublicationAtLocked(); !at.IsZero() {
			consider(at)
		}
		if !a.degradedInfoAt.IsZero() {
			consider(a.degradedInfoAt)
		}
		if att := r.att; att != nil && att.attached && !r.silenceHandled {
			consider(a.silenceRefLocked(r, att).Add(2*a.targetDur() + time.Nanosecond))
		}
	}
	if next.IsZero() {
		return
	}
	d := next.Sub(now)
	if d < 0 {
		d = 0
	}
	gen := a.timerGen
	a.timer = a.svc.deps.Clock.AfterFunc(d, func() { a.onTimer(gen) })
}

func (a *alias) silenceRefLocked(r *run, att *attachment) time.Time {
	if r.haveUsable {
		return r.lastUsable
	}
	return att.activatedAt
}

// silenceSpellLocked records one silent spell: the segmenter of the worker is
// reset (its open GOP is stale), but queued input that arrived after the gap
// stays valid, so the first complete post-gap GOP is preserved.
func (a *alias) silenceSpellLocked(r *run) {
	r.silenceHandled = true
	a.silenceSeq.Add(1)
	a.markDamagedLocked("silence")
	a.svc.log.Debug().Str("alias", a.name).Msg("[livehls] silent spell")
}

func (a *alias) onTimer(gen uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if gen != a.timerGen {
		return
	}
	now := a.now()
	a.applyExpiryLocked(now)

	if r := a.run; r != nil && !a.tearing {
		if att := r.att; att != nil && att.attached && !r.silenceHandled &&
			now.Sub(a.silenceRefLocked(r, att)) > 2*a.targetDur() {
			a.silenceSpellLocked(r)
		}
	}
	a.rescheduleLocked()
}

// ---- HTTP-facing operations ----

// getPlaylist records demand and returns one complete playlist snapshot, waiting
// for the first real segment up to one absolute startup_wait deadline measured
// from request entry. false means 503.
func (a *alias) getPlaylist(ctx context.Context, entry time.Time) ([]byte, bool) {
	deadline := make(chan struct{})
	var t Timer
	defer func() {
		if t != nil {
			t.Stop()
		}
	}()
	armed := false

	// demand is recorded once per request; a waiting request keeps the alias
	// wanted (no idle release) until it ends. Internal broadcast wakes never
	// renew the demand.
	a.mu.Lock()
	first := a.now()
	a.applyExpiryLocked(first)
	a.noteDemandLocked(first)
	a.waiters++
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.waiters--
		a.rescheduleLocked()
		a.mu.Unlock()
	}()

	for {
		a.mu.Lock()
		now := a.now()
		a.applyExpiryLocked(now)
		if data, ok := a.playlistLocked(now); ok {
			a.mu.Unlock()
			return data, true
		}
		if a.revoked || a.state == stateOutage {
			// the playlist is retired: answer 503 immediately, the producer owns the redial
			a.mu.Unlock()
			return nil, false
		}
		ch := a.notify
		a.mu.Unlock()

		if !armed {
			armed = true
			remaining := entry.Add(a.svc.cfg.StartupWait).Sub(a.now())
			if remaining <= 0 {
				return nil, false
			}
			t = a.svc.deps.Clock.AfterFunc(remaining, func() { close(deadline) })
		}
		select {
		case <-ch:
		case <-deadline:
			return nil, false
		case <-ctx.Done():
			return nil, false
		case <-a.svc.closed:
			return nil, false
		}
	}
}

// playlistLocked returns the playlist if one is servable in the current state.
func (a *alias) playlistLocked(now time.Time) ([]byte, bool) {
	if a.run == nil || a.tearing {
		return nil, false
	}
	switch a.state {
	case stateLive, stateDegraded:
		return a.win.Playlist(now)
	}
	return nil, false
}

// headPlaylist reports a ready playlist without starting anything.
func (a *alias) headPlaylist() ([]byte, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	a.applyExpiryLocked(now)
	data, ok := a.playlistLocked(now)
	if ok {
		a.touchLocked(now)
	}
	return data, ok
}

// getObject returns an immutable object: from the window, or from the retired
// ledger while its deadline has not passed. It never starts an attach.
func (a *alias) getObject(key string) ([]byte, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	a.applyExpiryLocked(now)
	if data, ok := a.win.Object(key, now); ok {
		a.touchLocked(now)
		return data, true
	}
	if o, ok := a.retired[key]; ok && now.Before(o.Expiry) {
		return o.Data, true
	}
	return nil, false
}

// snapshot is a copy of the externally visible state for tests and diagnostics.
type snapshot struct {
	State            state
	Reason           string
	Attaches         uint64
	AttachFailures   uint64
	Releases         uint64
	Segments         uint64
	Drops            uint64
	QueueLosses      uint64
	Generation       uint64
	Sequence         uint32
	Retired          int
	HasRun, Attached bool
	Revoked          bool
}

func (a *alias) snapshot() snapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := snapshot{State: a.state, Reason: a.reason, Attaches: a.attaches.Load(), AttachFailures: a.attachFailures.Load(),
		Releases: a.releases.Load(), Segments: a.segments.Load(), Drops: a.drops.Load(), QueueLosses: a.queueLosses.Load(),
		Generation: a.pubGen, Sequence: a.pubSeq, Retired: len(a.retired), HasRun: a.run != nil, Revoked: a.revoked}
	if a.run != nil && a.run.att != nil {
		s.Attached = a.run.att.attached
	}
	return s
}
