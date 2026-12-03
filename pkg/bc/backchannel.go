package bc

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	"github.com/pion/rtp"
)

// These are variables only so that tests do not have to wait for them.
var (
	// talkAbilityTimeout: how long the camera gets to answer the talk query.
	talkAbilityTimeout = 3 * time.Second
	// talkIdle: an owner that gets no audio for this long ends its camera
	// session (a muted or disconnected microphone), and another talker that
	// does deliver sound may take over (digital silence is no audio, see
	// talkSilenceTail). The same track starts a new session
	// with its next packet.
	talkIdle = 2 * time.Second
	// talkRetire: a talker that was silent this long and does not own the
	// session is dropped when the next track is added. Consumers that went
	// away only detach their track, nothing else tells us.
	talkRetire = 30 * time.Second
	// talkDrain: after the last block was played the camera gets this much
	// time before the reset, which would cut off what is still playing.
	talkDrain = 100 * time.Millisecond
	// talkSilenceTail: digital silence is still forwarded this long after the
	// last sound, so pauses inside speech stay continuous on the camera.
	// Later silence neither starts a session nor keeps one alive.
	talkSilenceTail = 2 * time.Second
	// talkRetryEvery: a camera that did not answer the talk query is asked
	// again at most this often, when a microphone sends audio.
	talkRetryEvery = 30 * time.Second
)

// talkQuietLevel: a payload whose decoded samples all lie within this range
// is digital silence (a muted browser keeps sending it).
const talkQuietLevel = 16

// talkOutcome is what a talk query came to.
type talkOutcome uint8

const (
	talkOK      talkOutcome = iota // a usable config
	talkNone                       // the camera has no usable talk (error reply, no ability, unusable format)
	talkTimeout                    // no answer in time
	talkAborted                    // cut short (transport closed, canceled, write failure): says nothing about the camera
)

// probeTalk asks the camera for its talk format, best effort. The caller
// decides what a timeout means; cancel (may be nil) cuts the wait short.
func probeTalk(client *Client, cancel <-chan struct{}) (*TalkConfig, talkOutcome) {
	ability, err := client.getTalkAbilityCancel(talkAbilityTimeout, cancel)
	if err != nil {
		switch {
		case errors.Is(err, ErrTimeout):
			return nil, talkTimeout
		case errors.Is(err, errNoTalkAbility):
			client.cfg.Log.Debugf("no backchannel: %v", err)
			return nil, talkNone
		}
		return nil, talkAborted
	}
	cfg, err := NewTalkConfig(ability, client.cfg.Channel)
	if err != nil {
		client.cfg.Log.Debugf("no backchannel: %v", err)
		return nil, talkNone
	}
	rate, dataBytes, _ := TalkFormat(cfg)
	client.cfg.Log.Debugf("talk: rate %d Hz, block %d bytes (%d data), duplex %s, mode %s", rate, dataBytes+4, dataBytes, cfg.Duplex, cfg.AudioStreamMode)
	return cfg, talkOK
}

// talkLazy resolves the talk config of a producer whose camera did not answer
// the query when it was created. Talkers call resolve from their worker
// goroutine; one query runs at a time for all of them.
type talkLazy struct {
	p *Producer

	mu      sync.Mutex
	cfg     *TalkConfig   // a usable config, cached
	none    bool          // the camera has no usable talk, cached
	busy    chan struct{} // closed when the running query ended
	lastTry time.Time
	stopped bool // the producer ends: no new query
}

// stop forbids any further query; waiters and a running query are ended by
// their cancel channels.
func (l *talkLazy) stop() {
	l.mu.Lock()
	l.stopped = true
	l.mu.Unlock()
}

// isNone reports a cached "the camera has no usable talk".
func (l *talkLazy) isNone() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.none
}

// resolve returns the config, or nil when there is none (yet): no talk at
// all, a camera that is still not answering (asked again after
// talkRetryEvery), or a stop.
func (l *talkLazy) resolve(cancel <-chan struct{}) *TalkConfig {
	client := l.p.client
	for {
		l.mu.Lock()
		if l.cfg != nil || l.none {
			cfg := l.cfg
			l.mu.Unlock()
			return cfg
		}
		if l.stopped {
			l.mu.Unlock()
			return nil
		}
		if busy := l.busy; busy != nil {
			l.mu.Unlock()
			select {
			case <-busy:
				continue
			case <-cancel:
				return nil
			case <-client.Done():
				return nil
			}
		}
		if !l.lastTry.IsZero() && time.Since(l.lastTry) < talkRetryEvery {
			l.mu.Unlock()
			return nil
		}
		l.busy = make(chan struct{})
		l.lastTry = time.Now()
		l.mu.Unlock()

		cfg, outcome := probeTalk(client, cancel)

		l.mu.Lock()
		switch outcome {
		case talkOK:
			l.cfg = cfg
		case talkNone:
			l.none = true
		case talkAborted:
			l.lastTry = time.Time{} // nothing was learned, the next one may ask
		}
		close(l.busy)
		l.busy = nil
		l.mu.Unlock()
		if outcome == talkNone {
			client.cfg.Log.Warnf("talk: the camera has no usable talk, microphone audio is dropped")
		}
		return cfg
	}
}

// talkMedia is the sendonly media a camera with talk offers.
func talkMedia() *core.Media {
	return &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{
			{Name: core.CodecPCMA, ClockRate: 8000},
			{Name: core.CodecPCMU, ClockRate: 8000},
		},
	}
}

// talkHub holds the talkers of a producer, one per track added with AddTrack,
// and decides which of them owns the camera's single talk session.
//
// AddTrack only registers. The session is claimed by the first talker that
// delivers audio; the most recent audio wins: a talker whose owner has been
// silent for talkIdle takes the session over, the old session is ended
// gracefully first. Only sound counts (a muted browser keeps sending digital
// silence), see talkQuietLevel. go2rtc replays every microphone it ever attached on a
// reconnect, in order, and ignores errors, so a historical one must neither
// take the session nor make the current one fail.
//
// Registration, pruning and stopping are per producer, but the camera's talk
// slot is per client (the streams of a shared connection use one slot): its
// owner is kept in Client.talkSlot, so a talker of another stream can ask the
// owner to yield too.
type talkHub struct {
	p *Producer

	mu      sync.Mutex
	talkers []*talker
	closed  bool
}

// talkSlot is the owner of a client's talk slot. A talker's released channel
// (made when it claims) is guarded by the slot's mutex.
type talkSlot struct {
	mu    sync.Mutex
	owner *talker
}

// give frees the slot if t holds it.
func (s *talkSlot) give(t *talker) {
	s.mu.Lock()
	if s.owner == t {
		s.owner = nil
		close(t.released)
	}
	s.mu.Unlock()
}

// current is the owner of the slot.
func (s *talkSlot) current() *talker {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.owner
}

func (h *talkHub) register(t *talker) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.talkers = append(h.talkers, t)
	return true
}

// remove drops a finished talker and frees what it held.
func (h *talkHub) remove(t *talker) {
	h.mu.Lock()
	for i, x := range h.talkers {
		if x == t {
			h.talkers = append(h.talkers[:i:i], h.talkers[i+1:]...)
			break
		}
	}
	h.mu.Unlock()
	h.p.client.talkSlot.give(t)
}

var beforeTalkYieldCheck func(*talkHub) // test hook, nil in production

// claim makes t the owner of the camera session if nobody is, or if the owner
// has had no sound for talkIdle (then it is asked to end its session first).
func (h *talkHub) claim(t *talker) bool {
	slot := &h.p.client.talkSlot
	for {
		// Hold slot then hub through the grant or yield request so cancelAll
		// cannot close the contender's hub midway through the decision.
		slot.mu.Lock()
		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			slot.mu.Unlock()
			return false
		}
		owner := slot.owner
		if owner == nil || owner == t {
			slot.owner = t
			t.released = make(chan struct{})
			h.mu.Unlock()
			slot.mu.Unlock()
			return true
		}
		if beforeTalkYieldCheck != nil {
			beforeTalkYieldCheck(h)
		}
		silent := time.Since(time.Unix(0, owner.lastSound.Load())) >= talkIdle
		released := owner.released
		if silent {
			select {
			case owner.yield <- struct{}{}: // never blocks
			default:
			}
		}
		h.mu.Unlock()
		slot.mu.Unlock()

		if !silent {
			return false // somebody is talking, this one waits for its turn
		}
		select {
		case <-released:
		case <-t.cancel:
			return false
		case <-time.After(5 * time.Second):
			return false
		}
	}
}

// release gives up ownership.
func (h *talkHub) release(t *talker) { h.p.client.talkSlot.give(t) }

// prune retires the talkers that delivered no packet for talkRetire and are
// not the owner: their tracks are long gone. A connected but muted microphone
// still delivers (silent) packets and stays.
func (h *talkHub) prune() {
	owner := h.p.client.talkSlot.current()
	h.mu.Lock()
	var old []*talker
	for _, t := range h.talkers {
		if t != owner && time.Since(time.Unix(0, t.lastPacket.Load())) >= talkRetire {
			old = append(old, t)
		}
	}
	h.mu.Unlock()

	for _, t := range old {
		t.abort()
	}
}

// count is the number of registered talkers.
func (h *talkHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.talkers)
}

// cancelAll stops everything at once and waits a moment for the workers to
// queue their resets. Nothing registers afterwards.
func (h *talkHub) cancelAll(wait time.Duration) {
	h.mu.Lock()
	h.closed = true
	all := append([]*talker(nil), h.talkers...)
	h.mu.Unlock()

	for _, t := range all {
		t.abort()
	}
	deadline := time.After(wait)
	for _, t := range all {
		select {
		case <-t.done:
		case <-deadline:
			return
		}
	}
}

// talkPacket is one payload of the sender.
type talkPacket struct {
	b     []byte
	quiet bool
}

// talker turns the G.711 of one consumer track into talk blocks. One worker
// goroutine owns all of its conversion state; other goroutines only signal it
// through channels.
type talker struct {
	h       *talkHub
	p       *Producer
	cfg     TalkConfig
	decode  func(byte) int16
	srcRate uint32
	sender  *core.Sender

	in       chan talkPacket // G.711 payloads from the sender
	closeReq chan struct{}   // the sender was closed: end gracefully
	cancel   chan struct{}   // forced stop: abort at once
	yield    chan struct{}   // another talker wants the session
	done     chan struct{}   // the worker exited
	released chan struct{}   // closed when this talker gives up the session (guarded by the slot mutex)

	cancelOnce, closeOnce sync.Once
	lastPacket            atomic.Int64 // unix nanoseconds, any payload: for retiring dead tracks
	lastSound             atomic.Int64 // unix nanoseconds, a non-quiet payload: for the takeover

	// worker only
	cfgKnown bool // cfg is set (at once, or after the lazy query)
	session  *Talk
	enc      ADPCMEncoder
	rs       *resampler
	samples  []int16
	next     time.Time // when the last block has played
	warned   bool
}

func (t *talker) abort() { t.cancelOnce.Do(func() { close(t.cancel) }) }

func (t *talker) requestClose() { t.closeOnce.Do(func() { close(t.closeReq) }) }

// AddTrack registers a microphone track for two-way audio. The camera's talk
// session starts with the first audio that arrives, see talkHub.
func (p *Producer) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	if p.talkCfg == nil && (p.talkLazy == nil || p.talkLazy.isNone()) {
		return errors.New("bc: camera does not support talk")
	}
	if track.Codec.Name == core.CodecAny {
		// a probe (e.g. Frigate's ?microphone check) only asks whether talk
		// exists; it never sends audio, so there is nothing to attach
		return nil
	}

	t := &talker{
		h: p.hub, p: p, srcRate: track.Codec.ClockRate,
		in: make(chan talkPacket, 64), closeReq: make(chan struct{}), cancel: make(chan struct{}),
		yield: make(chan struct{}, 1), done: make(chan struct{}),
	}
	if p.talkCfg != nil {
		t.cfg, t.cfgKnown = *p.talkCfg, true
	}
	t.lastPacket.Store(time.Now().UnixNano())
	if t.srcRate == 0 {
		t.srcRate = 8000
	}
	switch track.Codec.Name {
	case core.CodecPCMA:
		t.decode = pcm.PCMAtoPCM
	case core.CodecPCMU:
		t.decode = pcm.PCMUtoPCM
	default:
		return fmt.Errorf("bc: talk does not support codec %s", track.Codec.Name)
	}

	if !p.hub.register(t) {
		return errors.New("bc: producer stopped")
	}
	p.hub.prune()

	t.sender = core.NewSender(media, track.Codec)
	t.sender.Handler = t.push
	t.sender.HandleRTP(track)

	go t.run()
	go func() {
		t.sender.Wait() // returns when the sender is closed
		t.requestClose()
	}()
	return nil
}

// push is the sender's handler. It never blocks; a worker that cannot keep
// up loses audio. It tells sound from digital silence, which the worker drops
// unless it is a pause inside speech.
func (t *talker) push(packet *rtp.Packet) {
	if len(packet.Payload) == 0 {
		return
	}
	now := time.Now().UnixNano()
	t.lastPacket.Store(now)
	quiet := true
	for _, b := range packet.Payload {
		if s := t.decode(b); s > talkQuietLevel || s < -talkQuietLevel {
			quiet = false
			break
		}
	}
	if !quiet {
		t.lastSound.Store(now)
	}
	b := append([]byte(nil), packet.Payload...)
	select {
	case t.in <- talkPacket{b, quiet}:
	default:
	}
}

func (t *talker) run() {
	defer close(t.done)
	defer func() {
		t.h.remove(t)
		t.sender.Close() // frees the sender, its queue and its wait goroutine
	}()

	idle := time.NewTimer(time.Hour)
	defer idle.Stop()
	clientDone := t.p.client.Done()

	for {
		var idleC <-chan time.Time
		var rejected <-chan struct{}
		if t.session != nil {
			idleC, rejected = idle.C, t.session.Rejected()
		}

		select {
		case <-t.cancel:
			t.abortSession()
			return
		case <-clientDone:
			t.dropSession() // nobody to reset, but the session object and its slot are freed
			return

		case <-t.closeReq:
			// drain what the sender queued before it was closed, then end
			for more := true; more; {
				select {
				case g := <-t.in:
					if !t.handleAudio(g, idle) {
						t.abortSession()
						return
					}
				default:
					more = false
				}
			}
			t.endSession(true)
			return

		case <-t.yield:
			t.endSession(true)
		case <-idleC:
			t.endSession(true)
		case <-rejected:
			t.p.client.cfg.Log.Warnf("talk: %v, ending the session", t.session.Err())
			t.endSession(true)

		case g := <-t.in:
			if !t.handleAudio(g, idle) {
				t.abortSession()
				return
			}
		}
	}
}

// handleAudio converts and sends one packet. It returns false when canceled.
func (t *talker) handleAudio(pk talkPacket, idle *time.Timer) bool {
	if pk.quiet && (t.session == nil || time.Since(time.Unix(0, t.lastSound.Load())) >= talkSilenceTail) {
		return true // silence neither opens a session nor keeps one
	}
	g := pk.b
	if t.session == nil {
		if !t.cfgKnown {
			ok, stale := t.resolveConfig()
			if !ok {
				return !t.canceled()
			}
			if stale {
				// the wait was long: this payload and the queue are old
				t.discardBacklog()
				return true
			}
		}
		if !t.startSession() {
			return !t.canceled()
		}
	}
	if !idle.Stop() {
		select {
		case <-idle.C:
		default:
		}
	}
	idle.Reset(talkIdle)

	pcm16 := make([]int16, len(g))
	for i, b := range g {
		pcm16[i] = t.decode(b)
	}
	if t.rs != nil {
		pcm16 = t.rs.process(pcm16)
	}
	t.samples = append(t.samples, pcm16...)

	perBlock := ADPCMSamples(t.session.DataBytes)
	for t.session != nil && len(t.samples) >= perBlock {
		chunk := t.samples[:perBlock]
		t.samples = t.samples[perBlock:]
		if !t.sendBlock(chunk) {
			if t.canceled() {
				return false
			}
			t.failSession() // the camera refused, the transport is fine
		}
	}
	return true
}

// canceled reports a forced stop or a transport that is gone.
func (t *talker) canceled() bool {
	select {
	case <-t.cancel:
		return true
	case <-t.p.client.Done():
		return true
	default:
		return false
	}
}

// startSession claims the camera session for this talker and opens it.
func (t *talker) startSession() bool {
	if !t.h.claim(t) {
		return false // an active talker owns it, or we are stopping
	}
	session, err := t.p.client.StartTalkCancel(t.cfg, t.cancel)
	if err != nil {
		t.h.release(t)
		if !t.warned && !t.canceled() {
			t.warned = true
			t.p.client.cfg.Log.Warnf("talk: %v", err)
		}
		return false
	}
	t.warned = false

	t.session = session
	t.enc = ADPCMEncoder{}
	t.samples = t.samples[:0]
	t.next = time.Time{}
	t.rs = nil
	if session.SampleRate != t.srcRate {
		t.rs = newResampler(t.srcRate, session.SampleRate)
	}
	return true
}

// resolveConfig gets the talk config from the producer's lazy query, here on
// the worker so that nothing else waits for the camera. stale reports that it
// took longer than talkStale: the audio that triggered it is old.
func (t *talker) resolveConfig() (ok, stale bool) {
	start := time.Now()
	cfg := t.p.talkLazy.resolve(t.cancel)
	if cfg == nil {
		return false, false
	}
	t.cfg, t.cfgKnown = *cfg, true
	return true, time.Since(start) > talkStale
}

func (t *talker) blockDuration() time.Duration {
	return time.Duration(ADPCMSamples(t.session.DataBytes)) * time.Second / time.Duration(t.session.SampleRate)
}

// sleepUntil waits for the time, the forced stop or the transport. It
// reports false when it was cut short.
func (t *talker) sleepUntil(at time.Time) bool {
	d := time.Until(at)
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-t.cancel:
		return false
	case <-t.p.client.Done():
		return false
	}
}

// talkStale: a block that took this long to be written means the transport
// stalled; the audio queued meanwhile is old and is dropped rather than
// played as a burst afterwards.
var talkStale = 500 * time.Millisecond

// sendBlock encodes one block of samples (padded if short), sends it when the
// previous block has played and waits until the transport has written it. The
// playback deadline of the block counts from that write, so a stalled writer
// can neither make the blocks arrive in a burst nor let the final reset cut
// off what has just been delivered. Only one block is ever queued.
func (t *talker) sendBlock(samples []int16) bool {
	block, err := t.enc.EncodeBlock(samples, t.session.DataBytes)
	if err != nil {
		return true
	}
	if !t.sleepUntil(t.next) {
		return false
	}
	start := time.Now()
	written, err := t.session.SendNotify(block)
	if err != nil {
		if !errors.Is(err, ErrTalkStopped) {
			t.p.client.cfg.Log.Warnf("talk: %v", err)
		}
		return false
	}
	select {
	case <-written:
	case <-t.cancel:
		return false
	case <-t.p.client.Done():
		return false
	}

	now := time.Now()
	t.next = now.Add(t.blockDuration())
	t.p.talkSent.Add(int64(len(block)))
	if now.Sub(start) > talkStale {
		t.discardBacklog()
	}
	return true
}

// discardBacklog drops the microphone audio that piled up during a stall.
func (t *talker) discardBacklog() {
	t.samples = t.samples[:0]
	for {
		select {
		case <-t.in:
		default:
			return
		}
	}
}

// endSession ends the camera session. Gracefully the rest of the audio goes
// out as a final padded block and the reset waits until it has played (plus a
// margin), like neolink's talk_stream; a reset would cut it off. The session
// keeps the camera's slot until the reset has been answered.
func (t *talker) endSession(graceful bool) {
	s := t.session
	if s == nil {
		return
	}

	if graceful {
		ok := true
		if len(t.samples) > 0 && !s.Stopped() {
			chunk := t.samples
			t.samples = nil
			ok = t.sendBlock(chunk)
			if !ok && t.canceled() {
				t.abortSession()
				return
			}
		}
		// after a refused block there is nothing left to play
		if ok && !t.sleepUntil(t.next.Add(talkDrain)) {
			t.abortSession()
			return
		}
	}

	t.session = nil
	t.samples = t.samples[:0]
	_ = s.StopCancel(2*time.Second, t.cancel)
	t.h.release(t)
}

// failSession ends a session after an error on a healthy transport: the
// ordered stop, not the forced one, so the next session starts after the
// camera answered the reset.
func (t *talker) failSession() { t.endSession(false) }

// dropSession ends a session that failed.
func (t *talker) dropSession() {
	if s := t.session; s != nil {
		t.session = nil
		t.samples = t.samples[:0]
		s.StopAsync()
		t.h.release(t)
	}
}

// abortSession is the forced end: the reset is only queued.
func (t *talker) abortSession() { t.dropSession() }

// stopTalk cancels every talker and waits briefly for their resets to be
// queued. It never waits for the camera.
func (p *Producer) stopTalk(wait time.Duration) {
	if p.talkLazy != nil {
		p.talkLazy.stop() // before the talkers end: no query may start meanwhile
	}
	p.hub.cancelAll(wait)
}

// MarshalJSON adds the bytes sent for talk, which are counted atomically, to
// the connection info (core.Connection.Send is a plain int), and the camera's
// model and firmware.
func (p *Producer) MarshalJSON() ([]byte, error) {
	info := struct {
		core.Connection
		Device *VersionInfo `json:"device,omitempty"`
	}{Connection: p.Connection, Device: p.Device}
	info.Send = int(p.talkSent.Load())
	return json.Marshal(&info)
}
