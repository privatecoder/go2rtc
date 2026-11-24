package livehls

import (
	"errors"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
)

// This file is the single seam between the module and the way a stream's
// video reaches it. Everything that touches the stream registry's consumers and
// Receiver.Observe lives here (tapSource). The HTTP, window, presentation and
// lifecycle code only know the source interface below and the ingress queue.
//
// tapSource is an ordinary stream consumer: it joins the stream through
// Stream.AddConsumer (so the producer keeps its single connection and every
// legacy rule of the core applies unchanged), keeps one no-op Sender on the
// receiver so the stream counts it as a reader, and observes the receiver's
// packets and its end through the additive core.Receiver.Observe tap.

// srcKind is the state of a source as seen by the alias worker.
type srcKind uint8

const (
	srcPending     srcKind = iota // nothing delivered yet
	srcReady                      // packets of Codec flow, tagged with Epoch
	srcLost                       // the connection ended; a new one is being attached
	srcUnsupported                // the current connection has no usable video
	srcRemoved                    // the producer was removed (terminal)
	srcClosed                     // closed locally (terminal)
	srcRevoked                    // the alias became ineligible (terminal, permanent)
)

// sourceState is an immutable snapshot of a source. Epoch strictly increases on
// every invalidation and on every newly installed ready source, also for an
// identical codec and parameters; the packets of a ready source carry its epoch.
type sourceState struct {
	Kind  srcKind
	Epoch uint64
	Codec core.Codec // value snapshot of the actual track codec (Ready only)
}

// source is one attachment's connection to the stream. A source feeds an
// ingress queue (offer with its current epoch) and reports its state.
type source interface {
	// Attach adds the source's consumer to the stream. It is synchronous and
	// may block; success means an owned lease.
	Attach(stream *streams.Stream) error
	// Detach removes it again; called exactly once after a successful Attach.
	Detach(stream *streams.Stream)
	// Close fences the source locally and permanently; idempotent.
	Close()
	// State returns the current snapshot and a channel that is closed on the
	// next change (consumers re-read after waking; changes may coalesce).
	State() (sourceState, <-chan struct{})
}

// sourceFactory builds the source of one attachment feeding the given queue.
type sourceFactory func(d *Deps, in *ingress) source

// tapSource is the source backed by an ordinary consumer plus a receiver tap.
type tapSource struct {
	deps *Deps
	in   *ingress

	cur atomic.Pointer[sourceState] // lock-free view for the packet path

	mu      sync.Mutex
	st      sourceState
	notify  chan struct{}
	closed  bool
	cons    *tapConsumer  // the authoritative consumer (owns the lease)
	loop    bool          // the re-attach loop runs
	reattch chan struct{} // coalesced "the connection ended" signal
	stopc   chan struct{} // closed by Detach/Close: the loop must end
	stopped bool
	loopEnd chan struct{} // closed when the loop returned
}

func newTapSource(d *Deps, in *ingress) source {
	if d.detachMu == nil { // a Deps that did not go through fill (tests)
		d.detachMu = new(sync.Mutex)
	}
	s := &tapSource{
		deps:    d,
		in:      in,
		notify:  make(chan struct{}),
		reattch: make(chan struct{}, 1),
		stopc:   make(chan struct{}),
		loopEnd: make(chan struct{}),
	}
	s.st = sourceState{Kind: srcPending}
	first := s.st
	s.cur.Store(&first)
	// the queue admits only the current ready epoch, checked under its own lock
	// together with the capacity decision
	in.live = func(epoch uint64) bool {
		st := s.cur.Load()
		return st.Kind == srcReady && st.Epoch == epoch
	}
	return s
}

// setLocked publishes a new snapshot (mu held). The epoch is the one passed in.
func (s *tapSource) setLocked(st sourceState) {
	s.st = st
	cp := st
	s.cur.Store(&cp)
	close(s.notify)
	s.notify = make(chan struct{})
}

// bumpLocked starts a new epoch in the given non-ready kind (mu held).
func (s *tapSource) bumpLocked(kind srcKind) uint64 {
	e := s.st.Epoch + 1
	s.setLocked(sourceState{Kind: kind, Epoch: e})
	return e
}

func (s *tapSource) State() (sourceState, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st, s.notify
}

// ---- lease ----

func (s *tapSource) Attach(stream *streams.Stream) error {
	c := &tapConsumer{s: s}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("livehls: source closed")
	}
	s.mu.Unlock()

	if err := s.deps.Attach(stream, c); err != nil {
		c.shutdown()
		return err
	}

	s.mu.Lock()
	s.cons = c
	if !s.closed && !s.loop {
		s.loop = true
		go s.reattachLoop(stream)
	}
	s.mu.Unlock()
	return nil
}

// Detach ends the re-attach loop, waits for it, then removes the owning
// consumer from the stream (one Detach per consumer that was added).
func (s *tapSource) Detach(stream *streams.Stream) {
	s.stopLoop()
	s.mu.Lock()
	c := s.cons
	s.cons = nil
	s.mu.Unlock()
	if c != nil {
		c.detach(stream, s.deps)
	}
}

func (s *tapSource) stopLoop() {
	s.mu.Lock()
	if !s.stopped {
		s.stopped = true
		close(s.stopc)
	}
	running := s.loop
	s.mu.Unlock()
	if running {
		<-s.loopEnd
	}
}

func (s *tapSource) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.bumpLocked(srcClosed)
	}
	c := s.cons
	if !s.stopped {
		s.stopped = true
		close(s.stopc)
	}
	s.mu.Unlock()
	if c != nil {
		s.deps.detachMu.Lock()
		c.shutdown()
		s.deps.detachMu.Unlock()
	}
	s.in.stop()
}

// reattachLoop re-joins the stream after the connection ended for good
// (onEnd(nil)): the new consumer is added first, the old one removed after. It
// is never run inside a tap callback.
func (s *tapSource) reattachLoop(stream *streams.Stream) {
	defer close(s.loopEnd)
	for {
		select {
		case <-s.stopc:
			return
		case <-s.reattch:
		}
		for attempt := 1; ; attempt++ {
			select {
			case <-s.stopc:
				return
			default:
			}
			c2 := &tapConsumer{s: s}
			err := s.deps.Attach(stream, c2)
			if err == nil {
				s.mu.Lock()
				old := s.cons
				s.cons = c2
				s.mu.Unlock()
				if old != nil {
					old.detach(stream, s.deps)
				}
				break
			}
			c2.shutdown()
			t := time.NewTimer(backoff(attempt))
			select {
			case <-s.stopc:
				t.Stop()
				return
			case <-t.C:
			}
		}
	}
}

// ---- the consumer ----

// tapConsumer is a normal core.Consumer. Its sender does nothing: it only makes
// the stream count the alias as a reader of the receiver.
type tapConsumer struct {
	s *tapSource

	// guarded by s.mu
	tracked bool
	dead    bool
	bound   bool // the first binding was published
	raced   bool // the receiver ended while the first binding was in progress
	sender  *core.Sender
	cancel  func()

	detachOnce sync.Once
}

// GetMedias asks for exactly one video track, H.265 or H.264.
func (c *tapConsumer) GetMedias() []*core.Media {
	return []*core.Media{{
		Kind:      core.KindVideo,
		Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{
			{Name: core.CodecH265, ClockRate: 90000},
			{Name: core.CodecH264, ClockRate: 90000},
		},
	}}
}

// AddTrack takes the physically selected receiver (never the consumer-side
// matched codec). Anything but a clean, current binding fails the add, so the
// alias retries the whole attachment with its backoff.
func (c *tapConsumer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	s := c.s
	s.mu.Lock()
	if c.tracked {
		s.mu.Unlock()
		return errors.New("livehls: only one video track is accepted")
	}
	c.tracked = true
	s.mu.Unlock()

	if track == nil || track.Codec == nil {
		return errors.New("livehls: no track codec")
	}
	if !supportedCodec(track.Codec) || track.Codec.IsRTP() {
		return errors.New("livehls: unsupported track codec")
	}
	if !c.bind(track) {
		return errors.New("livehls: the receiver ended while attaching")
	}
	return nil
}

func supportedCodec(c *core.Codec) bool {
	return (c.Name == core.CodecH264 || c.Name == core.CodecH265) && c.ClockRate == 90000
}

// Stop implements core.Consumer (called by Stream.RemoveConsumer).
func (c *tapConsumer) Stop() error {
	c.shutdown()
	return nil
}

// bind observes rcv and joins it as a (silent) reader. It returns false if the
// source is closed or the receiver ended before the binding was published (the
// ending callback then owns the next step).
func (c *tapConsumer) bind(rcv *core.Receiver) bool {
	s := c.s
	if !supportedCodec(rcv.Codec) || rcv.Codec.IsRTP() {
		s.mu.Lock()
		if !s.closed && !c.dead {
			s.bumpLocked(srcUnsupported)
		}
		s.mu.Unlock()
		return false
	}

	s.mu.Lock()
	if s.closed || c.dead {
		s.mu.Unlock()
		return false
	}
	e := s.bumpLocked(srcPending) // the old epoch is invalid from here on
	s.mu.Unlock()

	snd := core.NewSender(rcv.Media, rcv.Codec)
	snd.Handler = func(*core.Packet) {}

	cancel := rcv.Observe(
		func(p *core.Packet) { s.in.offer(e, p) },
		func(next *core.Receiver) { c.onEnd(e, next) },
	)
	snd.HandleRTP(rcv)

	s.mu.Lock()
	if s.closed || c.dead || c.raced || s.st.Epoch != e {
		// closed, or the receiver already ended: the binding is rolled back here,
		// before the failure is reported, so the stream's last-reader check sees
		// the true state
		s.mu.Unlock()
		snd.Close()
		cancel()
		return false
	}
	oldSnd, oldCancel := c.sender, c.cancel
	c.sender, c.cancel = snd, cancel
	c.bound = true
	s.setLocked(sourceState{Kind: srcReady, Epoch: e, Codec: *rcv.Codec})
	s.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}
	if oldSnd != nil {
		oldSnd.Close()
	}
	return true
}

// onEnd runs synchronously inside Receiver.Replace / Close. It never calls the
// stream and never blocks.
func (c *tapConsumer) onEnd(e uint64, next *core.Receiver) {
	s := c.s
	s.mu.Lock()
	if s.closed || c.dead || s.st.Epoch != e {
		s.mu.Unlock()
		return // superseded or closed
	}
	if !c.bound {
		// the first binding is still in progress: no provisional successor
		// binding is made; the add fails and the alias retries it whole
		c.raced = true
		s.mu.Unlock()
		return
	}
	if next == nil {
		// the connection ended: invalidate now (queued work of the old epoch is
		// dead), keep the old sender where it is so the stream keeps counting
		// the alias as a reader until the replacement lease exists
		s.bumpLocked(srcLost)
		s.mu.Unlock()
		select {
		case s.reattch <- struct{}{}:
		default:
		}
		return
	}
	// this observer's own end is running: its handle is retired here, before the
	// rebind, because Observe's cancel waits for a claimed end and bind would
	// otherwise wait for the very callback it runs in
	c.cancel = nil
	s.mu.Unlock()
	c.bind(next) // epoch bump, observer moves to the new receiver
}

// shutdown fences this consumer: observer cancelled, sender closed; idempotent.
func (c *tapConsumer) shutdown() {
	s := c.s
	s.mu.Lock()
	c.dead = true
	snd, cancel := c.sender, c.cancel
	c.sender, c.cancel = nil, nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if snd != nil {
		snd.Close()
	}
}

// detach shuts the consumer down and removes it from the stream exactly once.
func (c *tapConsumer) detach(stream *streams.Stream, d *Deps) {
	c.detachOnce.Do(func() {
		// the core reads a receiver's children without a lock (Receiver.Senders in
		// stopProducers) while another consumer's sender is closed: this module's
		// own removals never overlap each other
		d.detachMu.Lock()
		defer d.detachMu.Unlock()
		c.shutdown()
		d.Detach(stream, c)
	})
}

// validateStream checks the configured source of a protected stream: exactly
// one configured producer, a concrete URL of the supported scheme with a host.
// The reason never contains the URL.
func validateStream(stream *streams.Stream, scheme string) error {
	srcs := stream.Sources()
	if len(srcs) != 1 || srcs[0] == "" {
		return fmt.Errorf("stream must have exactly one configured concrete %s:// source", scheme)
	}
	u, err := url.Parse(srcs[0])
	if err != nil || u.Scheme != scheme || u.Opaque != "" || u.Hostname() == "" {
		return fmt.Errorf("stream must have exactly one configured concrete %s:// source", scheme)
	}
	return nil
}
