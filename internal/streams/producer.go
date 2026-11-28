package streams

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type state byte

const (
	stateNone state = iota
	stateMedias
	stateTracks
	stateStart
	stateExternal
	stateInternal
)

// Producer wraps one physical connection of a stream's source.
//
// Locking. Two mutexes with different jobs:
//   - opMu serializes the operations that talk to the connection (the cold dial,
//     GetMedias, a GetTrack that has to negotiate, the backchannel AddTrack, the
//     reconnect negotiation and the physical Stop). It is held across foreign
//     I/O, that is what keeps "one dial, one SETUP per track, one connection" true.
//     It is never taken while mu, a stream lock or the registry lock is held.
//   - mu is the short state lock (state, conn, receivers, senders, ids). It is
//     never held across a call into the connection.
//
// Order: opMu, then mu, then node locks. Whoever must wait for opMu (a stop, a
// reader that needs a new track) waits outside every stream and registry lock, so
// a slow SETUP, dial or Stop of one producer stalls only the operations on that
// producer's transport.
//
// Incarnations. A connection lives from its dial (or its commit as a reconnect
// successor) to its disposal. Two marks protect the readers of an incarnation:
//   - replacing: a reconnect is negotiating its successor. The predecessor's
//     media and receivers must not be handed to a newcomer meanwhile (it would
//     bind a connection that is about to be replaced and skip the fallback
//     producers), so the fast paths wait for the replacement.
//   - retiring: the incarnation was chosen for disposal (it was idle). Set under
//     mu together with the idle decision, before anything is interrupted: a
//     newcomer waits for the disposal and then dials a fresh connection.
type Producer struct {
	core.Listener

	url      string     // guarded by urlMu: read it with URL() only
	template string     // immutable
	urlMu    sync.Mutex // a leaf lock: never held across a call, so no stream or registry operation waits on it

	opMu sync.Mutex

	// guarded by mu
	conn        core.Producer
	inflight    core.Producer    // the provisional successor a reconnect negotiates (interruptible)
	medias      []*core.Media    // GetMedias of conn, the last answer
	receivers   []*core.Receiver // receivers[i]: the binding receiver of this producer's i-th track (what the readers are bound to, stable across reconnects)
	recvLive    []*core.Receiver // recvLive[i]: the connection's own receiver the binding relays (as the connection returned it)
	recvMedia   []*core.Media    // recvMedia[i]: the producer media receivers[i] was taken from (its control/MID)
	recvParked  []bool           // recvParked[i]: unavailable on the current connection, never handed to a newcomer
	senders     []*core.Receiver
	state       state
	workerID    int
	epoch       int           // connection incarnation: bumped when the connection is disposed
	demand      int           // readers that are being admitted (see hold)
	dialing     bool          // a cold dial is in flight (provisional ownership)
	replacing   bool          // a reconnect is negotiating the successor
	retiring    bool          // the incarnation is being disposed
	oldStopped  bool          // a reconnect already stopped the old connection (readers parked)
	unavailable bool          // the replacement dial failed: newcomers are refused while it backs off
	retireDone  chan struct{} // closed when the disposal finished
	mu          sync.Mutex
}

const SourceTemplate = "{input}"

func NewProducer(source string) *Producer {
	if strings.Contains(source, SourceTemplate) {
		return &Producer{template: source}
	}

	return &Producer{url: source}
}

func (p *Producer) SetSource(s string) {
	p.urlMu.Lock()
	defer p.urlMu.Unlock()
	if p.template == "" {
		p.url = s
	} else {
		p.url = strings.Replace(p.template, SourceTemplate, s, 1)
	}
}

// URL returns the current source URL: one consistent snapshot, to be used for
// a whole operation (a dial attempt, a log line).
func (p *Producer) URL() string {
	p.urlMu.Lock()
	defer p.urlMu.Unlock()
	return p.url
}

// resolve follows a connection receiver that its connection replaced
// (Receiver.Replace) to the receiver that carries the packets now.
func (p *Producer) resolve(r *core.Receiver) *core.Receiver {
	r, _ = resolveChain(r)
	return r
}

// resolveChain follows the replaced chain; ok is false if it does not end within
// the bound (the receiver cannot be resolved to a live endpoint).
func resolveChain(r *core.Receiver) (*core.Receiver, bool) {
	for hops := 0; hops < 4096; hops++ {
		next := r.Replaced()
		if next == nil {
			return r, true
		}
		r = next
	}
	return r, false
}

var errUnresolved = errors.New("streams: the receiver's replacement chain does not end")

// errSharedControl: the connection returned a receiver that already serves another
// explicit control. A reader that selected this control is not given the other
// control's packets, and the attach does not substitute another control of the
// same producer for the one it selected.
var errSharedControl = errors.New("streams: control shares a receiver with another control")

var errUnavailable = errors.New("streams: source is reconnecting")

// waitRetired blocks while the incarnation is being disposed (mu held on entry,
// released on return); it reports whether it waited.
func (p *Producer) waitRetiredLocked() bool {
	if !p.retiring {
		return false
	}
	done := p.retireDone
	p.mu.Unlock()
	<-done
	return true
}

// Dial opens the connection if there is none. A producer that already has one
// answers at once, without waiting for an operation that is in flight; one that
// is being disposed is waited for and then dialed again.
func (p *Producer) Dial() error {
	for {
		p.mu.Lock()
		if p.waitRetiredLocked() {
			continue
		}
		if p.state != stateNone {
			unavailable := p.unavailable
			p.mu.Unlock()
			if unavailable {
				return errUnavailable
			}
			return nil
		}
		p.mu.Unlock()
		break
	}

	p.opMu.Lock()
	defer p.opMu.Unlock()

	p.mu.Lock()
	if p.state != stateNone { // dialed by the operation we waited for
		p.mu.Unlock()
		return nil
	}
	epoch := p.epoch
	p.dialing = true
	p.mu.Unlock()

	conn, err := GetProducer(p.URL()) // foreign I/O: under opMu only

	p.mu.Lock()
	p.dialing = false
	if err != nil {
		p.mu.Unlock()
		return err
	}
	if p.epoch != epoch || p.state != stateNone {
		// a shutdown overtook the dial (or the producer was filled): never keep a stale result
		p.mu.Unlock()
		_ = conn.Stop()
		return errors.New("streams: producer changed while dialing")
	}
	p.conn = conn
	p.medias = nil
	p.state = stateMedias
	p.mu.Unlock()

	return nil
}

// hold registers a reader that is being admitted to this producer: while any
// exists the producer is not disposed as idle. It fails if there is no
// connection or the incarnation is being disposed (the caller dials again, which
// waits for the disposal). The check and the registration are one step under mu,
// as is the disposal's idle decision, so a reader can never be handed a track of
// a connection that is being disposed.
func (p *Producer) hold() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == stateNone || p.retiring {
		return false
	}
	p.demand++
	return true
}

func (p *Producer) release() {
	p.mu.Lock()
	if p.demand > 0 {
		p.demand--
	}
	p.mu.Unlock()
}

// fastLocked reports whether a question may be answered from the current state
// without the transport: the incarnation is healthy (neither being replaced nor
// disposed).
func (p *Producer) fastLocked() bool { return !p.replacing && !p.retiring }

// GetMedias asks the connection (fresh, as before) when the transport is free.
// While an operation holds it (a SETUP in flight) the previous answer is
// returned, so a healthy reader is not stalled by another reader's SETUP; during
// a replacement or a disposal the answer is awaited, never the predecessor's.
func (p *Producer) GetMedias() []*core.Media {
	if p.opMu.TryLock() {
		defer p.opMu.Unlock()
		return p.askMedias()
	}

	p.mu.Lock()
	last, conn, fast := p.medias, p.conn, p.fastLocked()
	p.mu.Unlock()
	if conn == nil {
		return nil
	}
	if last != nil && fast {
		return last
	}

	p.opMu.Lock()
	defer p.opMu.Unlock()
	return p.askMedias()
}

// askMedias asks the connection (opMu held). A discovery that talks to the peer
// (HomeKit) blocks here, not under the state lock.
func (p *Producer) askMedias() []*core.Media {
	p.mu.Lock()
	conn, epoch := p.conn, p.epoch
	p.mu.Unlock()
	if conn == nil {
		return nil
	}

	medias := conn.GetMedias()

	p.mu.Lock()
	if p.epoch == epoch && p.conn == conn && medias != nil {
		p.medias = medias
	}
	p.mu.Unlock()
	return medias
}

// cachedTrackLocked returns the binding negotiated for this physical codec.
func (p *Producer) cachedTrackLocked(media *core.Media, codec *core.Codec) *core.Receiver {
	for i, live := range p.recvLive {
		if live.Codec == codec && !p.recvParked[i] && sameControl(p.recvMedia[i], media) {
			return p.receivers[i]
		}
	}
	return nil
}

func (p *Producer) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	// a track that exists answers at once (a healthy reader never waits for the
	// SETUP another reader is waiting on), unless its connection is being replaced
	p.mu.Lock()
	if p.state == stateNone {
		p.mu.Unlock()
		return nil, errors.New("get track from none state")
	}
	if p.unavailable {
		// the replacement failed after this reader matched the incarnation: its
		// receivers are dead, the stream's other sources serve the reader
		p.mu.Unlock()
		return nil, errUnavailable
	}
	if p.fastLocked() {
		if track := p.cachedTrackLocked(media, codec); track != nil {
			p.mu.Unlock()
			return track, nil
		}
	}
	p.mu.Unlock()

	p.opMu.Lock()
	defer p.opMu.Unlock()

	p.mu.Lock()
	if p.state == stateNone {
		p.mu.Unlock()
		return nil, errors.New("get track from none state")
	}
	if p.unavailable {
		p.mu.Unlock()
		return nil, errUnavailable
	}
	if track := p.cachedTrackLocked(media, codec); track != nil {
		p.mu.Unlock()
		return track, nil
	}
	conn, epoch := p.conn, p.epoch
	known := p.medias
	p.mu.Unlock()

	// The media the caller selected must belong to THIS incarnation: it may have
	// come from the predecessor's discovery, with the reconnect finished since. A
	// stale selection is mapped to its equivalent in the current incarnation (same
	// kind, explicit control and a compatible codec) or refused: it is never used
	// to negotiate (a SETUP for a control the replacement does not offer).
	if known == nil || !slices.Contains(known, media) {
		current := conn.GetMedias()
		if !slices.Contains(current, media) {
			m, c := equivalentMedia(current, media, codec)
			if m == nil {
				return nil, errStaleMedia
			}
			media, codec = m, c
			// The reconnect may already have acquired this receiver under its
			// new codec identity while the consumer held the old selection.
			p.mu.Lock()
			track := p.cachedTrackLocked(media, codec)
			p.mu.Unlock()
			if track != nil {
				return track, nil
			}
		}
	}

	track, err := conn.GetTrack(media, codec) // SETUP: foreign I/O under opMu only
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.epoch != epoch || p.conn != conn {
		return nil, errors.New("streams: producer changed while getting a track")
	}

	// The producer returned a receiver that already serves another explicit control
	// (one physical receiver for both): its readers' owner cannot be told apart, a
	// reader that selected this control must not get the other one's packets.
	for i, r := range p.recvLive {
		if p.resolve(r) != p.resolve(track) {
			continue
		}
		if !sameControl(p.recvMedia[i], media) {
			return nil, fmt.Errorf("%w: %s and %s", errSharedControl, media.ID, p.recvMedia[i].ID)
		}
		if p.recvParked[i] && !p.bindSuccessorLocked(i, track, media) {
			return nil, errUnavailable
		}
		return p.receivers[i], nil // the same control, the same receiver: already registered
	}

	// The readers get this producer's own binding receiver, not the connection's
	// receiver: a receiver that is shared with readers of other streams is never
	// moved or ended on their behalf, and a reconnect moves this binding only.
	// (a producer that reconnects keeps its bindings across the close of the
	// connection's receivers; an external publisher's binding ends with it)
	binding := core.NewBinding(track, p.state != stateExternal && p.state != stateInternal)
	if binding.Terminal() {
		return nil, errors.New("streams: track closed")
	}
	p.receivers = append(p.receivers, binding)
	p.recvLive = append(p.recvLive, track)
	p.recvMedia = append(p.recvMedia, media)
	p.recvParked = append(p.recvParked, false)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return p.receivers[len(p.receivers)-1], nil
}

func (p *Producer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	p.opMu.Lock()
	defer p.opMu.Unlock()

	p.mu.Lock()
	if p.state == stateNone {
		p.mu.Unlock()
		return errors.New("add track from none state")
	}
	if p.unavailable {
		// the replacement failed after the consumer matched this incarnation: the
		// stream's other sources serve the microphone
		p.mu.Unlock()
		return errUnavailable
	}
	conn, epoch := p.conn, p.epoch
	known := p.medias
	p.mu.Unlock()

	// The media the consumer selected must belong to THIS incarnation: it may come
	// from the predecessor's discovery with a reconnect finished since (the redial
	// can have succeeded with another payload type or codec). It is mapped to its
	// equivalent in the current connection, or refused so another source serves it.
	if known == nil || !slices.Contains(known, media) {
		current := conn.GetMedias()
		if !slices.Contains(current, media) {
			m, c := equivalentMedia(current, media, codec)
			if m == nil {
				return errStaleMedia
			}
			media, codec = m, c
		}
	}

	if err := conn.(core.Consumer).AddTrack(media, codec, track); err != nil { // foreign I/O under opMu only
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.epoch != epoch || p.conn != conn {
		return errors.New("streams: producer changed while adding a track")
	}

	p.senders = append(p.senders, track)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return nil
}

// currentConn returns the connection under the state lock (nil if none).
func (p *Producer) currentConn() core.Producer {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.conn
}

// snapshot returns the state and the connection under the state lock.
func (p *Producer) snapshot() (state, core.Producer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state, p.conn
}

func (p *Producer) MarshalJSON() ([]byte, error) {
	if conn := p.currentConn(); conn != nil {
		return json.Marshal(conn)
	}
	info := map[string]string{"url": p.URL()}
	return json.Marshal(info)
}

// internals

func (p *Producer) start() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state != stateTracks {
		return
	}

	log.Debug().Msgf("[streams] start producer url=%s", p.URL())

	p.state = stateStart
	p.workerID++

	go p.worker(p.conn, p.workerID)
}

func (p *Producer) worker(conn core.Producer, workerID int) {
	if err := conn.Start(); err != nil {
		p.mu.Lock()
		closed := p.workerID != workerID
		p.mu.Unlock()

		if closed {
			return
		}

		log.Warn().Err(err).Str("url", p.URL()).Caller().Send()
	}

	p.reconnect(workerID, 0)
}

// sessionEnder is implemented by connections that can end their physical
// session (the camera's view of it) without closing their receivers: the
// readers' graph stays intact until the reconnect has moved it.
type sessionEnder interface{ EndSession() }

func (p *Producer) reconnect(workerID, retry int) {
	p.opMu.Lock()
	defer p.opMu.Unlock()

	p.mu.Lock()
	if p.workerID != workerID || p.retiring {
		p.mu.Unlock()
		log.Trace().Msgf("[streams] stop reconnect url=%s", p.URL())
		return
	}
	epoch := p.epoch
	old := p.conn
	p.replacing = true // newcomers wait for the successor, they never get the predecessor
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.replacing = false
		p.inflight = nil
		p.mu.Unlock()
	}()

	// The physical session of the old connection ends BEFORE another one is
	// established for this configured stream (the camera may count a session that
	// was never torn down): the readers keep their receivers, only the transport ends.
	if e, ok := old.(sessionEnder); ok {
		e.EndSession()
	} else {
		// A producer whose Start can return with a live session and that cannot end
		// it without closing its receivers (DVRIP and every producer without
		// EndSession): the readers are parked on private receivers first, then the
		// old connection is stopped, then the successor is dialed; the parked
		// readers move on to it like any others.
		p.parkAndStop(old)
	}

	// one snapshot of the URL for the whole attempt (log and dial)
	url := p.URL()
	log.Debug().Msgf("[streams] retry=%d to url=%s", retry, url)

	conn, err := GetProducer(url) // foreign I/O: under opMu only
	if err != nil {
		log.Debug().Msgf("[streams] producer=%s", err)

		// the incarnation failed: newcomers are not admitted to the dead predecessor
		// while the reconnect backs off (the other sources of the stream serve them)
		p.mu.Lock()
		var bindings []*core.Receiver
		if p.workerID == workerID && !p.unavailable {
			p.unavailable = true
			bindings = slices.Clone(p.receivers)
		}
		p.mu.Unlock()
		for _, b := range bindings {
			b.RetireAdmission()
		}

		timeout := time.Minute
		if retry < 5 {
			timeout = time.Second
		} else if retry < 10 {
			timeout = time.Second * 5
		} else if retry < 20 {
			timeout = time.Second * 10
		}

		time.AfterFunc(timeout, func() {
			p.reconnect(workerID, retry+1)
		})
		return
	}

	// plan from a snapshot: receivers and senders only change under opMu, which
	// this attempt holds, and a disposal needs opMu too
	p.mu.Lock()
	if p.workerID != workerID || p.epoch != epoch || p.retiring {
		p.mu.Unlock()
		_ = conn.Stop() // a stale result is disposed before anything else can dial
		return
	}
	p.inflight = conn // a disposal interrupts the provisional successor too
	receivers := make([]*core.Receiver, len(p.recvLive))
	for i, r := range p.recvLive {
		receivers[i] = p.resolve(r) // the connection's effective receiver of each binding
	}
	origin := slices.Clone(p.recvMedia)
	senders := slices.Clone(p.senders)
	p.mu.Unlock()

	medias := conn.GetMedias() // may block on the peer (HomeKit): interruptible through inflight

	// Receivers: every old receiver is planned once against the media it was
	// taken from (see matchReceivers); the successor tracks are negotiated on the
	// new (still private) connection.
	plan := matchReceivers(receivers, origin, medias)

	// A physical receiver that carries bindings of different explicit controls
	// has no identifiable owner for its readers: moving them would deliver one
	// control to a reader that selected another. They stay unavailable.
	groups := map[*core.Receiver][]int{}
	for i, r := range receivers {
		groups[r] = append(groups[r], i)
	}
	for _, idxs := range groups {
		ids := map[string]bool{}
		for _, i := range idxs {
			if i < len(origin) && origin[i] != nil && origin[i].ID != "" {
				ids[origin[i].ID] = true
			}
		}
		if len(ids) > 1 {
			for _, i := range idxs {
				plan[i] = nil
			}
		}
	}

	type move struct {
		i     int
		track *core.Receiver
		media *core.Media
	}
	var moves []move
	taken := map[*core.Receiver]bool{} // successors that already serve a binding
	retired := map[*core.Receiver]*core.Receiver{}
	for i, m := range plan {
		if m == nil {
			continue // unavailable: no unambiguous successor
		}
		if succ, ok := retired[receivers[i]]; ok {
			// the same physical receiver of an earlier binding of this plan: it moves once
			moves = append(moves, move{i, succ, m.media})
			continue
		}
		track, err := conn.GetTrack(m.media, m.codec)
		if err != nil {
			continue
		}
		if taken[track] {
			// the successor already serves another binding: which readers belong to
			// which control is unknown, so this binding stays unavailable
			continue
		}
		taken[track] = true
		retired[receivers[i]] = track
		moves = append(moves, move{i, track, m.media})
	}

	for _, media := range medias {
		switch media.Direction {
		case core.DirectionSendonly:
			for _, sender := range senders {
				codec := media.MatchCodec(sender.Codec)
				if codec == nil {
					continue
				}

				_ = conn.(core.Consumer).AddTrack(media, codec, sender)
			}
		}
	}

	// commit: the readers move and the connection is swapped under the state lock
	// (no I/O inside), then the previous connection is stopped (fix ghost
	// exec/ffmpeg: after the tracks were moved)
	p.mu.Lock()
	if p.workerID != workerID || p.epoch != epoch || p.retiring {
		p.mu.Unlock()
		_ = conn.Stop()
		return
	}
	// An unchanged format keeps its binding. A format change retires only this
	// producer's binding so both newly admitted readers and reattaching taps
	// see the successor codec. Park fences any outstanding physical fan-out.
	moved := make([]bool, len(p.receivers))
	var closeAfter []*core.Receiver
	for _, mv := range moves {
		moved[mv.i] = p.bindSuccessorLocked(mv.i, mv.track, mv.media)
	}

	// Unmatched controls stop accepting taps. A codec change also ends new
	// sender admissions. Existing senders can finish on a still-fed source.
	// If a control is absent or ambiguous its readers wait silently for it.
	for i := len(p.receivers) - 1; i >= 0; i-- {
		if moved[i] {
			continue
		}
		binding := p.receivers[i]
		if codecChanged(origin[i], receivers[i], medias) {
			binding.RetireAdmission()
			if !receivers[i].Terminal() && binding.Active() {
				// A borrowed predecessor can still be fed by its owner.
				// Ordinary senders keep its bytes until their codec returns.
				p.recvParked[i] = true
				continue
			}
			binding.Park()
			closeAfter = append(closeAfter, binding)
			p.forgetReceiver(i)
		} else {
			binding.Park()
			binding.EndObservation()
			p.recvParked[i] = true
		}
	}
	p.unavailable = false
	p.conn = conn
	p.inflight = nil
	p.medias = nil
	stopped := p.oldStopped
	p.oldStopped = false
	p.mu.Unlock()

	for _, binding := range closeAfter {
		binding.End() // terminal: the readers end, the tap renegotiates on the new connection
	}
	if !stopped {
		_ = old.Stop()
	}

	go p.worker(conn, workerID)
}

// bindSuccessorLocked installs a negotiated track on its owner's binding. A
// parked track can recover during reconnect or during a later successful SETUP.
func (p *Producer) bindSuccessorLocked(i int, track *core.Receiver, media *core.Media) bool {
	current := p.receivers[i]
	terminal := current.Terminal()
	if !terminal && sameFormat(current.Codec, track.Codec) {
		if !current.Rebind(track) {
			return false
		}
	} else {
		next := core.NewBinding(track, true)
		if next.Terminal() {
			return false
		}
		current.Park()
		if terminal {
			// Only senders admitted before retirement move. A stale
			// admission to the old binding continues to see its end.
			core.MoveNode(&next.Node, &current.Node)
		} else {
			current.Retire(next)
		}
		current.End()
		p.receivers[i] = next
	}
	p.recvLive[i] = track
	p.recvMedia[i] = media
	p.recvParked[i] = false
	return true
}

// parkAndStop stops the physical connection BEFORE the successor is dialed while
// keeping the readers. Nothing is moved: the readers are bound to this producer's
// own binding receivers, which are told to survive the end of their source
// (core.Receiver.HoldEnd); if the stop closes the physical receiver the bindings
// stay, silent, until the commit attaches them to the successor. A receiver that
// is shared with readers of other streams is closed or not by its owner exactly as
// it always was, and those readers are never touched by this producer. The stop
// runs outside the state lock, under opMu; the connection is physically stopped
// exactly once (oldStopped is kept until the commit or the disposal has dealt
// with it).
func (p *Producer) parkAndStop(old core.Producer) {
	p.mu.Lock()
	if p.oldStopped || old == nil {
		p.mu.Unlock()
		return
	}
	for _, binding := range p.receivers {
		binding.HoldEnd()
	}
	p.oldStopped = true
	p.mu.Unlock()

	_ = old.Stop()
}

// releaseBindings ends every binding of a producer that was removed from its
// stream and forgets them.
func (p *Producer) releaseBindings() {
	p.mu.Lock()
	// A consumer can still hold the old producer list, or be negotiating
	// a track outside mu. Neither may install a binding after unregister.
	p.unavailable = true
	p.epoch++
	bindings := p.receivers
	p.receivers, p.recvLive, p.recvMedia, p.recvParked = nil, nil, nil, nil
	p.mu.Unlock()
	for _, b := range bindings {
		b.End()
	}
}

// sameFormat reports whether two codecs describe the same stream format (what a
// reader negotiates: name, rate, channels, parameter sets, payload type).
func sameFormat(a, b *core.Codec) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Name == b.Name && a.ClockRate == b.ClockRate && a.Channels == b.Channels &&
		a.FmtpLine == b.FmtpLine && a.PayloadType == b.PayloadType
}

// codecChanged reports whether the replacement offers the receiver's control (any
// control, if it had none) for its kind but no codec the receiver can continue
// with: its readers cannot be served by the new connection and the binding ends.
func codecChanged(from *core.Media, receiver *core.Receiver, medias []*core.Media) bool {
	present := false
	for _, media := range medias {
		if media.Direction != core.DirectionRecvonly {
			continue
		}
		if from != nil && media.Kind != from.Kind {
			continue
		}
		if from != nil && from.ID != "" && media.ID != from.ID {
			continue
		}
		present = true
		if media.MatchCodec(receiver.Codec) != nil {
			return false
		}
	}
	return present
}

// interrupter is implemented by transports that can abort a call that is blocked
// inside them without taking their protocol lock (RTSP, HomeKit): closing the
// socket makes the blocked SETUP or discovery return.
type interrupter interface{ Interrupt() }

// inUseLocked reports whether any reader is bound to a track of this producer
// or is being admitted to it (mu held; the node locks it takes are leaves). An
// external publisher is never idle (an internal one has no tracks and is
// disposed as before). Readers are counted at the effective receiver.
func (p *Producer) inUseLocked() bool {
	if p.state == stateExternal || p.demand > 0 {
		return true
	}
	for _, track := range p.receivers {
		if track.Active() {
			return true
		}
	}
	for _, track := range p.senders {
		// a microphone its consumer has not closed is demand, also when the
		// connection already removed its sender (BC does as its session ends)
		if !track.Terminal() {
			return true
		}
	}
	return false
}

// stop disposes the connection unconditionally (tests).
func (p *Producer) stop() { p.dispose(true, nil) }

// stopIfIdle disposes the connection if the producer has no reader and none is
// being admitted, and the stream-level condition still holds (no attach is
// pending). See dispose.
func (p *Producer) stopIfIdle(cond func() bool) {
	// A retired format may outlive its last reader while another codec on
	// the same producer stays active. Release its relay on this idle sweep.
	p.mu.Lock()
	var unused []*core.Receiver
	if !p.replacing {
		for i := len(p.receivers) - 1; i >= 0; i-- {
			if r := p.receivers[i]; p.recvParked[i] && r.Terminal() && !r.Active() {
				unused = append(unused, r)
				p.forgetReceiver(i)
			}
		}
	}
	p.mu.Unlock()
	for _, r := range unused {
		r.End()
	}
	p.dispose(false, cond)
}

// forgetReceiver removes one slot from the parallel track tables (mu held).
func (p *Producer) forgetReceiver(i int) {
	p.receivers = slices.Delete(p.receivers, i, i+1)
	p.recvLive = slices.Delete(p.recvLive, i, i+1)
	p.recvMedia = slices.Delete(p.recvMedia, i, i+1)
	p.recvParked = slices.Delete(p.recvParked, i, i+1)
}

// dispose runs outside every stream and registry lock. The idle decision (readers
// bound, readers being admitted, cond) and the mark "this incarnation is retiring"
// are ONE step under the state lock: from then on a newcomer cannot be admitted to
// it (it waits for the disposal and dials a fresh connection), so nothing that is
// interrupted below can carry a reader. Then the transports that may be blocked
// (the connection and the provisional successor of a reconnect) are interrupted,
// where they have a local interrupt, the transport is joined (opMu) and the
// connection is stopped; the physical Stop finishes under opMu, before any new dial.
func (p *Producer) dispose(force bool, cond func() bool) {
	p.mu.Lock()
	switch p.state {
	case stateExternal:
		p.mu.Unlock()
		log.Trace().Msgf("[streams] skip stop external producer")
		return
	case stateNone:
		// A cold dial is in flight. A forced shutdown makes its result stale (it is
		// disposed when it returns). An idle sweep never does: a dial in flight is
		// a reader that is being admitted (the stream's pending count), whose
		// dial belongs to it, not to the sweep that decided earlier.
		if p.dialing && (force || cond == nil || cond()) {
			p.epoch++
		}
		p.mu.Unlock()
		log.Trace().Msgf("[streams] skip stop none producer")
		return
	}
	if p.retiring {
		p.mu.Unlock() // a disposal is already running
		return
	}
	if !force && (p.inUseLocked() || (cond != nil && !cond())) {
		p.mu.Unlock()
		return
	}
	p.retiring = true
	done := make(chan struct{})
	p.retireDone = done
	targets := []core.Producer{p.conn, p.inflight}
	p.mu.Unlock()

	// finish the disposal for the waiters, whatever happens below
	finish := func() {
		p.mu.Lock()
		p.retiring = false
		p.mu.Unlock()
		close(done)
	}

	// An operation on the transport is in flight (a SETUP, a discovery, the
	// negotiation of a successor): abort it so the stop does not wait for the peer.
	// Transports without a local interrupt are bounded by their own deadlines and
	// a stale result is disposed by the operation itself.
	if !p.opMu.TryLock() {
		for _, t := range targets {
			if i, ok := t.(interrupter); ok && t != nil {
				i.Interrupt()
			}
		}
		p.opMu.Lock()
	}
	defer p.opMu.Unlock()

	p.mu.Lock()
	if p.state == stateNone || p.state == stateExternal {
		p.mu.Unlock()
		finish()
		return
	}
	if p.state == stateStart {
		p.workerID++
	}

	log.Debug().Msgf("[streams] stop producer url=%s", p.URL())

	conn := p.conn
	// A reconnect already stopped this connection physically (the readers were
	// parked): it is not stopped a second time. The bindings end with the incarnation.
	alreadyStopped := p.oldStopped
	bindings := p.receivers
	p.conn = nil
	p.inflight = nil
	p.medias = nil
	p.state = stateNone
	p.receivers = nil
	p.recvLive = nil
	p.recvMedia = nil
	p.recvParked = nil
	p.senders = nil
	p.oldStopped = false
	p.unavailable = false
	p.epoch++
	p.mu.Unlock()

	// newcomers may proceed now: they wait for opMu, i.e. for the physical Stop below
	finish()

	for _, binding := range bindings {
		binding.End() // the readers of the disposed incarnation end
	}
	if conn != nil && !alreadyStopped {
		_ = conn.Stop()
	}
}

var errStaleMedia = errors.New("streams: the selected media is not offered by the current connection")

// equivalentMedia finds, in the current connection's medias, the one a stale
// selection stands for: a receive media of the same kind with the same explicit
// control (if it had one) and a codec that matches the selected one.
func equivalentMedia(current []*core.Media, media *core.Media, codec *core.Codec) (*core.Media, *core.Codec) {
	var found *core.Media
	var foundCodec *core.Codec
	for _, m := range current {
		if m.Direction != media.Direction || m.Kind != media.Kind {
			continue
		}
		if media.ID != "" && m.ID != media.ID {
			continue
		}
		if c := m.MatchCodec(codec); c != nil {
			if found != nil && media.ID != "" {
				return nil, nil // an explicit control offered twice is ambiguous
			}
			if found == nil {
				found, foundCodec = m, c
			}
		}
	}
	return found, foundCodec
}

// sameControl reports whether two producer medias may share a receiver: unless
// both carry an explicit control/MID and the IDs differ.
func sameControl(a, b *core.Media) bool {
	return a == nil || b == nil || a.ID == "" || b.ID == "" || a.ID == b.ID
}

// recvMatch is the successor of one old receiver in a new connection.
type recvMatch struct {
	media *core.Media
	codec *core.Codec
}

// matchReceivers plans the successor of every old receiver against the new
// connection's medias. origin[i] is the media receivers[i] was taken from.
//   - An explicit control/MID (origin.ID) is kept: the successor must be the
//     media with the same ID, kind and a compatible codec. If the control is gone
//     or ambiguous the receiver has no successor (nil): a reader that selected
//     `sub` is never moved to `main`.
//   - An unlabeled origin takes the first compatible media of the same kind that
//     no earlier receiver of the same codec claimed (the legacy choice, now once per
//     receiver and without moving one receiver twice).
//   - Receivers of different codecs of one media all get their successor.
func matchReceivers(receivers []*core.Receiver, origin []*core.Media, medias []*core.Media) []*recvMatch {
	type claim struct {
		media *core.Media
		codec *core.Codec
	}
	claimed := map[claim]bool{}
	plan := make([]*recvMatch, len(receivers))

	for i, receiver := range receivers {
		var from *core.Media
		if i < len(origin) {
			from = origin[i]
		}
		explicit := from != nil && from.ID != ""

		var cands []*recvMatch
		for _, media := range medias {
			if media.Direction != core.DirectionRecvonly {
				continue
			}
			if from != nil && media.Kind != from.Kind {
				continue
			}
			if explicit && media.ID != from.ID {
				continue
			}
			if codec := media.MatchCodec(receiver.Codec); codec != nil {
				cands = append(cands, &recvMatch{media, codec})
			}
		}

		switch {
		case explicit:
			if len(cands) == 1 {
				plan[i] = cands[0]
			}
		default:
			for _, c := range cands {
				if !claimed[claim{c.media, c.codec}] {
					plan[i] = c
					break
				}
			}
		}
		if plan[i] != nil {
			claimed[claim{plan[i].media, plan[i].codec}] = true
		}
	}
	return plan
}
