package bc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h264/annexb"
	"github.com/AlexxIT/go2rtc/pkg/h265"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	"github.com/pion/rtp"
)

// These are variables only so that tests do not have to wait for them.
var (
	probeVideoTimeout = 15 * time.Second // first keyframe with parameter sets
	probeAudioTimeout = 2 * time.Second  // audio after the keyframe, cameras without mic never send any
	idleTimeout       = 15 * time.Second // no usable media while connected
	audioStallTimeout = 15 * time.Second // video flows, the probed audio stopped
	audioStallRearm   = 10 * time.Minute // at most one reconnect for stalled audio per source in this time
	stopFlushTimeout  = 500 * time.Millisecond
)

const (
	adpcmSampleRate = 8000 // the stream is always 8 kHz, whatever talk uses

	aacPayloadType = 96 // dynamic, the RTSP consumer assigns its own anyway

	// a replacement producer starts this much after the end of the previous one
	timelineGap = 1000 // µs
)

// go2rtc adds backchannel tracks through core.Consumer (streams.Producer.AddTrack).
var (
	_ core.Producer = (*Producer)(nil)
	_ core.Consumer = (*Producer)(nil)
)

// ErrFormatChanged is returned by Start when the camera changes codec,
// parameter sets or audio format mid-stream: the consumers were set up for
// the old format, go2rtc reconnects and probes again.
var ErrFormatChanged = errors.New("bc: video format changed")

var errAudioFormat = errors.New("bc: audio format changed")

// The RTP timeline of a source comes from the process clock, and what a
// producer hands out is remembered per source (the URL), so that a replacement
// producer (go2rtc reconnects and moves the consumers over) continues after the
// one it replaces instead of starting at 0 again: timestamps and, because the
// consumers keep one RTP session, the AAC sequence numbers too. One camera's
// clock never moves another camera's timeline.
var (
	processStart = time.Now()

	sourcesMu sync.Mutex
	sources   = map[string]*sourceState{}
)

type sourceState struct {
	endUS atomic.Uint64 // µs, the furthest timestamp handed out
	seq   atomic.Uint32 // last RTP sequence number of the audio packets

	audioStall atomic.Int64 // unix ns of the last reconnect for stalled audio

	handoff refetchSource // refetch: what a producer whose connection failed left
}

func sourceOf(key string) *sourceState {
	sourcesMu.Lock()
	defer sourcesMu.Unlock()
	s := sources[key]
	if s == nil {
		s = new(sourceState)
		sources[key] = s
	}
	return s
}

type audioKind uint8

const (
	audioNone audioKind = iota
	audioAAC
	audioADPCM
)

type Producer struct {
	core.Connection

	client *Client
	shared *sharedRef // the client is shared with other streams (sharedtcp=1)
	stream *Stream

	// frames read while probing, delivered first by Start
	pending []*Media

	video, audio *core.Receiver
	videoCodec   string // "H264" or "H265" as in BcMedia
	hevc         bool
	params       map[byte][]byte   // current parameter sets by NAL type (H.264: the pair in use)
	sets         *h264Sets         // H.264: every SPS and PPS seen, by id
	spsID        uint32            // H.264: id of the SPS in use
	ppsID        uint32            // H.264: advertised PPS ID
	keyPPS       map[uint32][]byte // H.264: the PPS on the last forwarded keyframe
	needKey      bool              // video is held back until a good keyframe

	audioKind   audioKind
	audioFormat uint32 // AAC: profile, rate and channels of the probed stream

	src *sourceState

	based  bool
	baseUS uint64 // where this producer's camera clock starts on the process timeline

	// Device is the camera's model and firmware for /api/streams, nil if the
	// camera did not tell
	Device *VersionInfo

	// refetch=1, see refetch.go
	refetch     bool
	dry         bool         // handle checks the frame but does not send it
	endMu       sync.Mutex   // ended and stopping
	ended       bool         // Start returned
	stopping    bool         // Stop was called while Start ran: nothing is handed over
	progress    *handoff     // what is handed over if the connection fails
	resume      *resumeState // looking for the frame to resume after
	catch       catchUp      // after it, until the replay is caught up
	gateKey     bool         // the frame checked without output must not count as the awaited keyframe
	anchorFirst bool         // the first media forwarded starts the timeline (refetch gave up)
	anchorUS    uint64       // where it went
	audioShift  uint64       // µs added to this producer's audio timeline (modular)

	talkCfg  *TalkConfig // nil if the camera has no usable talk, or has not answered yet (talkLazy)
	talkLazy *talkLazy   // set when the camera did not answer the talk query in time
	hub      *talkHub
	talkSent atomic.Int64 // bytes of talk blocks sent
}

// NewProducer logs in over conn, starts the stream and probes it. On error
// the connection is closed.
func NewProducer(conn io.ReadWriteCloser, cfg Config, kind StreamKind, source string) (*Producer, error) {
	client := NewClient(conn, cfg)
	_, err := client.Login()
	loginResult(cfg, err)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	return newProducer(client, nil, remoteOf(conn), cfg, kind, source)
}

func remoteOf(conn io.ReadWriteCloser) string {
	if rc, ok := conn.(interface{ RemoteAddr() net.Addr }); ok && rc.RemoteAddr() != nil {
		return rc.RemoteAddr().String()
	}
	return ""
}

// newProducer starts the stream on a logged in client and probes it. With
// ref the client is shared with other streams of the camera (sharedtcp=1):
// the producer then ends only its own stream and drops its reference, the
// last one closes the connection. On error the producer's part is undone.
func newProducer(client *Client, ref *sharedRef, remote string, cfg Config, kind StreamKind, source string) (*Producer, error) {
	undo := func(stream *Stream) {
		if stream != nil {
			_ = stream.Stop(0)
		}
		if ref != nil {
			_ = ref.Close()
		} else {
			_ = client.Close()
		}
	}

	// before the stream, so its frames do not queue up meanwhile; the
	// version query runs next to the talk probe
	key, _ := CameraKey(source)
	version := startVersion(client, key)
	var talkCfg *TalkConfig
	talkPending := false
	if !cfg.noBackchannel {
		var outcome talkOutcome
		talkCfg, outcome = probeTalk(client, nil)
		switch outcome {
		case talkTimeout:
			client.cfg.Log.Infof("talk: the camera did not answer the talk query within %s, it is asked again when a microphone sends audio", talkAbilityTimeout)
			talkPending = true
		}
	}
	device := version()

	if cfg.resume != nil && cfg.PreRecord > 0 {
		cfg.resume.tried.Store(true) // used up from here on, also if it fails
	}
	stream, err := client.startStream(kind, cfg.PreRecord, cfg.StreamBuffer)
	if err != nil && cfg.PreRecord > 0 && errors.Is(err, ErrPreviewRefused) {
		// a camera that does not take the buffer request: live, and no
		// refetch for this break
		client.cfg.Log.Infof("refetch: the camera refused the buffered start, going on live")
		cfg.PreRecord, cfg.resume = 0, nil
		stream, err = client.startStream(kind, 0, cfg.StreamBuffer)
	}
	if err != nil {
		undo(nil)
		return nil, err
	}

	var transport io.Closer = client
	if ref != nil {
		transport = ref
	}
	p := &Producer{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "bc",
			Protocol:   "tcp",
			Source:     source,
			RemoteAddr: remote,
			Transport:  transport,
		},
		client:  client,
		shared:  ref,
		stream:  stream,
		talkCfg: talkCfg,
		Device:  device,
	}
	p.hub = &talkHub{p: p}
	if talkPending {
		p.talkLazy = &talkLazy{p: p}
	}
	p.src = sourceOf(source)
	p.refetch = cfg.refetch
	if cfg.resume != nil {
		p.resume = &resumeState{h: cfg.resume, pre: cfg.PreRecord, started: time.Now()}
	}

	if err = p.probe(); err != nil {
		undo(stream)
		return nil, err
	}

	if talkCfg != nil || talkPending {
		p.Medias = append(p.Medias, talkMedia())
	}
	if key != "" {
		registerClient(key, client)
	}
	return p, nil
}

func (p *Producer) probe() error {
	timer := time.NewTimer(probeVideoTimeout)
	defer timer.Stop()

	for {
		select {
		case m, ok := <-p.stream.C:
			if !ok {
				if err := p.client.Err(); err != nil {
					return err
				}
				return io.EOF
			}
			if p.video == nil {
				if !p.probeVideo(m) {
					p.probeAudio(m)
					continue
				}
				// the keyframe starts the buffer, audio seen before it is not kept
				p.pending = append(p.pending, m)
				if p.audio != nil {
					return nil
				}
				timer.Reset(probeAudioTimeout)
				continue
			}
			p.pending = append(p.pending, m)
			if p.probeAudio(m) {
				return nil
			}

		case <-timer.C:
			if p.video == nil {
				return errors.New("bc: probe: no keyframe with parameter sets")
			}
			return nil // no audio
		}
	}
}

// nalUnit is one NAL unit of an AVCC access unit, without its length prefix.
type nalUnit struct {
	typ  byte
	data []byte
}

// splitAVCC splits an AVCC access unit and checks it completely: every NAL
// has its full length and at least its header (1 byte for H264, 2 for H265).
// The helpers in pkg/h264 and pkg/h265 and the consumers index into the data
// without checks, so nothing that fails here may reach them.
func splitAVCC(b []byte, hevc bool) ([]nalUnit, bool) {
	hdr := 1
	if hevc {
		hdr = 2
	}

	var nals []nalUnit
	for len(b) > 0 {
		if len(b) < 4+hdr {
			return nil, false
		}
		size := int(binary.BigEndian.Uint32(b))
		if size < hdr || size > len(b)-4 {
			return nil, false
		}
		data := b[4 : 4+size]
		typ := data[0] & 0x1F
		if hevc {
			typ = (data[0] >> 1) & 0x3F
		}
		nals = append(nals, nalUnit{typ, data})
		b = b[4+size:]
	}
	return nals, len(nals) > 0
}

// Parameter set sizes below these are nonsense and some helper indexes into
// them: h264.AVCCToCodec reads bytes 1..3 of the SPS (profile, constraints,
// level), h265.DecodeSPS skips the 2 byte NAL header.
const (
	minH264SPS = 4
	minH264PPS = 2
	minH265PS  = 4 // VPS, SPS and PPS
)

// hasVCL reports whether the access unit carries picture data. Without it
// there is nothing to show, and h264.RepairAVCC strips a leading SEI and
// would then index into an empty payload.
func hasVCL(nals []nalUnit, hevc bool) bool {
	for _, n := range nals {
		if hevc && n.typ < 32 || !hevc && n.typ >= 1 && n.typ <= 5 {
			return true
		}
	}
	return false
}

// paramTypes are the NAL types that make up the video configuration.
func paramTypes(hevc bool) []byte {
	if hevc {
		return []byte{h265.NALUTypeVPS, h265.NALUTypeSPS, h265.NALUTypePPS}
	}
	return []byte{h264.NALUTypeSPS, h264.NALUTypePPS}
}

func isParam(typ byte, hevc bool) bool {
	for _, t := range paramTypes(hevc) {
		if t == typ {
			return true
		}
	}
	return false
}

// canonicalSets is the current parameter sets as AVCC, in the order a
// decoder wants them (VPS, SPS, PPS).
func canonicalSets(params map[byte][]byte, hevc bool) []byte {
	var sets [][]byte
	for _, typ := range paramTypes(hevc) {
		sets = append(sets, params[typ])
	}
	return h264.JoinNALU(sets...)
}

func paramOK(typ byte, n int, hevc bool) bool {
	switch {
	case hevc:
		return n >= minH265PS
	case typ == h264.NALUTypeSPS:
		return n >= minH264SPS
	}
	return n >= minH264PPS
}

// probeVideo builds the video codec from a keyframe that carries its
// parameter sets and reports whether it did.
func (p *Producer) probeVideo(m *Media) bool {
	if m.Kind != KindIframe || (m.Codec != "H264" && m.Codec != "H265") {
		return false
	}
	hevc := m.Codec == "H265"

	avcc := annexb.EncodeToAVCC(m.Data)
	nals, ok := splitAVCC(avcc, hevc)
	if !ok || !hasVCL(nals, hevc) {
		return false
	}

	if !hevc {
		return p.probeH264(m, nals)
	}

	// every occurrence is checked, the helpers read all of them
	params := map[byte][]byte{}
	for _, n := range nals {
		if !isParam(n.typ, hevc) {
			continue
		}
		if !paramOK(n.typ, len(n.data), hevc) {
			return false
		}
		if params[n.typ] == nil {
			params[n.typ] = n.data
		}
	}
	if len(params) != len(paramTypes(hevc)) {
		return false
	}

	// the codec is made from the validated sets, not from the untrusted unit
	canon := canonicalSets(params, hevc)
	var codec *core.Codec
	if hevc {
		codec = h265.AVCCToCodec(canon)
	} else {
		codec = h264.AVCCToCodec(canon)
	}

	p.videoCodec, p.hevc, p.params = m.Codec, hevc, params
	p.addVideo(codec)
	return true
}

// probeH264 builds the codec from the SPS and PPS the keyframe's first slice
// uses. Only that one pair is advertised: the MP4 and FLV muxers keep a single
// PPS from the SDP. Other PPS travel in-band on the keyframes.
func (p *Producer) probeH264(m *Media, nals []nalUnit) bool {
	sets := newH264Sets()
	if !sets.learn(nals) {
		return false
	}
	refs, ok := slicePPS(nals)
	if !ok {
		return false
	}
	spsID, ok := sets.resolve(refs)
	if !ok {
		return false
	}
	sps, pps := sets.sps[spsID], sets.pps[refs[0]]
	codec := h264.AVCCToCodec(appendNAL(appendNAL(nil, sps), pps))

	p.videoCodec, p.hevc, p.sets = m.Codec, false, sets
	p.params = map[byte][]byte{h264.NALUTypeSPS: sps, h264.NALUTypePPS: pps}
	p.spsID, p.ppsID = spsID, refs[0]
	p.addVideo(codec)
	return true
}

func (p *Producer) addVideo(codec *core.Codec) {
	media := &core.Media{
		Kind:      core.KindVideo,
		Direction: core.DirectionRecvonly,
		Codecs:    []*core.Codec{codec},
	}
	p.Medias = append(p.Medias, media)
	p.video = core.NewReceiver(media, codec)
	p.Receivers = append(p.Receivers, p.video)
}

// probeAudio builds the audio codec from the first AAC or ADPCM frame.
func (p *Producer) probeAudio(m *Media) bool {
	if p.audio != nil {
		return true
	}

	var codec *core.Codec
	switch m.Kind {
	case KindAAC:
		info, ok := parseADTS(m.Data)
		if !ok {
			return false
		}
		if codec = aac.ADTSToCodec(m.Data); codec == nil {
			return false
		}
		// standard RFC 3640 packets (what RTSP cameras send), see writeAAC
		codec.PayloadType = aacPayloadType
		p.audioKind, p.audioFormat = audioAAC, info.format
	case KindADPCM:
		// decoded to PCM and sent as G.711 A-law, which every consumer takes
		codec = &core.Codec{Name: core.CodecPCMA, ClockRate: adpcmSampleRate}
		p.audioKind = audioADPCM
	default:
		return false
	}

	media := &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionRecvonly,
		Codecs:    []*core.Codec{codec},
	}
	p.Medias = append(p.Medias, media)
	p.audio = core.NewReceiver(media, codec)
	p.Receivers = append(p.Receivers, p.audio)
	return true
}

// Start forwards the stream until it fails. On every return the BC client is
// closed (the camera session must not outlive the producer while go2rtc is
// busy replacing it), but the receivers stay: go2rtc moves them to the
// replacement.
func (p *Producer) Start() (err error) {
	defer p.release()
	defer func() { p.handOver(err) }()

	pending := p.pending
	p.pending = nil
	for _, m := range pending {
		if _, err := p.forward(m); err != nil {
			p.client.cfg.Log.Warnf("%v, reconnecting", err)
			return err
		}
	}

	idle := time.NewTimer(idleTimeout)
	defer idle.Stop()

	// a camera can keep sending video while its audio stops (a recorder then
	// keeps recording silence): reconnect, but only once in a while, a camera
	// whose audio really ended must not lose video over and over
	var audioC <-chan time.Time
	var audio *time.Timer
	if p.audio != nil && p.video != nil {
		audio = time.NewTimer(audioStallTimeout)
		defer audio.Stop()
		audioC = audio.C
	}
	lastVideo := time.Now()

	for {
		select {
		case m, ok := <-p.stream.C:
			if !ok {
				if err := p.client.Err(); err != nil {
					return err
				}
				return io.EOF
			}
			useful, err := p.forward(m)
			if err != nil {
				p.client.cfg.Log.Warnf("%v, reconnecting", err)
				return err
			}
			// only media that was forwarded shows the stream is alive; with video
			// in the stream that is video, audio alone must not hide a video that
			// stalled or whose keyframes are all damaged
			if useful && (p.video == nil || m.Kind == KindIframe || m.Kind == KindPframe) {
				lastVideo = time.Now()
				if !idle.Stop() {
					select {
					case <-idle.C:
					default:
					}
				}
				idle.Reset(idleTimeout)
			}
			if useful && audio != nil && (m.Kind == KindAAC || m.Kind == KindADPCM) {
				if !audio.Stop() {
					select {
					case <-audio.C:
					default:
					}
				}
				audio.Reset(audioStallTimeout)
				audioC = audio.C // audio is back: watch it again after a suppressed stall
			}

		case <-idle.C:
			return fmt.Errorf("bc: no usable media for %s", idleTimeout)

		case <-audioC:
			if time.Since(lastVideo) > audioStallTimeout/2 {
				// video has stopped too: that is the idle timeout's business
				audio.Reset(audioStallTimeout)
				continue
			}
			if !p.src.claimAudioStall() {
				p.client.cfg.Log.Warnf("no audio for %s again, continuing without it", audioStallTimeout)
				audioC = nil
				continue
			}
			err := fmt.Errorf("bc: no audio for %s while video flows", audioStallTimeout)
			p.client.cfg.Log.Warnf("%v, reconnecting", err)
			return err
		}
	}
}

// release ends talk and the camera connection after Start. On a shared
// connection only this producer's stream ends, the connection stays for the
// other streams.
func (p *Producer) release() {
	p.stopTalk(0)
	if p.shared != nil {
		_ = p.stream.Stop(0)
		_ = p.shared.Close()
		return
	}
	_ = p.client.Close()
}

// Stop cancels at once. The goodbye to the camera (stream stop, talk reset)
// is best effort within a short budget and never delays the close.
func (p *Producer) Stop() error {
	p.stopOnPurpose()
	p.stopTalk(300 * time.Millisecond)
	_ = p.stream.Stop(0)
	p.client.Flush(stopFlushTimeout)
	return p.Connection.Stop()
}

// forward is handle behind refetch: while the producer looks for the frame
// it resumes after, frames of the already forwarded past still go through the
// checks (parameter sets, keyframe state) but are not sent; they count as
// proof of life. During the catch-up the video must be complete.
func (p *Producer) forward(m *Media) (bool, error) {
	if p.resume != nil {
		past, err := p.refetchStep(m)
		if err != nil {
			return false, err
		}
		if past {
			p.dry = true
			_, err = p.handle(m)
			p.dry = false
			if p.gateKey {
				p.needKey = true // a keyframe must reach the consumers first
			}
			return true, err
		}
	}
	if p.gateKey && m.Kind == KindIframe {
		p.gateKey = false
	}
	if p.catch.on && (m.Kind == KindIframe || m.Kind == KindPframe) {
		if err := p.catchVideo(m); err != nil {
			return false, err
		}
	}
	return p.handle(m)
}

// handle forwards one frame. useful says whether it counts as proof of life.
// An error means the format changed and the producer cannot continue.
func (p *Producer) handle(m *Media) (useful bool, err error) {
	switch m.Kind {
	case KindIframe, KindPframe:
		if p.video == nil {
			return false, nil
		}
		return p.handleVideo(m)

	case KindAAC:
		if p.audio == nil {
			return false, nil
		}
		if p.audioKind != audioAAC {
			return false, errAudioFormat
		}
		return p.writeAAC(m)

	case KindADPCM:
		if p.audio == nil {
			return false, nil
		}
		if p.audioKind != audioADPCM {
			return false, errAudioFormat
		}
		return p.writeADPCM(m)
	}
	return false, nil
}

func (p *Producer) handleVideo(m *Media) (bool, error) {
	if m.Codec != p.videoCodec {
		return false, fmt.Errorf("%w: %s to %s", ErrFormatChanged, p.videoCodec, m.Codec)
	}

	avcc := annexb.EncodeToAVCC(m.Data)
	nals, ok := splitAVCC(avcc, p.hevc)
	if !ok || (p.hevc && !hasVCL(nals, true)) {
		// damaged or empty: nothing from here until a good keyframe
		p.needKey = true
		return false, nil
	}

	if !p.hevc {
		var err error
		if avcc, ok, err = p.checkH264(m, nals, avcc); !ok || err != nil {
			return false, err
		}
	} else if m.Kind == KindIframe {
		// every parameter set in it must be sane, and must stay what the
		// consumers were set up with
		have := map[byte]bool{}
		for _, n := range nals {
			if !isParam(n.typ, p.hevc) {
				continue
			}
			if !paramOK(n.typ, len(n.data), p.hevc) {
				p.needKey = true
				return false, nil
			}
			if !bytes.Equal(p.params[n.typ], n.data) {
				return false, fmt.Errorf("%w: parameter set %d changed", ErrFormatChanged, n.typ)
			}
			have[n.typ] = true
		}
		if len(have) < len(paramTypes(p.hevc)) {
			avcc = p.selfContained(nals)
		}
		p.needKey = false
	} else if p.needKey {
		return false, nil
	}

	if p.dry {
		return true, nil
	}
	p.setBase(m.PTS)
	us := p.baseUS + m.PTS
	p.src.advance(us)
	if p.refetch {
		p.recordVideo(m, us)
	}

	p.video.WriteRTP(&rtp.Packet{
		Header:  rtp.Header{Timestamp: uint32(us * 9 / 100)}, // µs to 90 kHz
		Payload: avcc,
	})
	return true, nil
}

// checkH264 checks an H.264 access unit against the known parameter sets and
// returns what to forward. ok false drops the frame (and holds video back
// until a good keyframe), an error is a format change. See h264sets.go.
func (p *Producer) checkH264(m *Media, nals []nalUnit, avcc []byte) ([]byte, bool, error) {
	drop := func() ([]byte, bool, error) {
		p.needKey = true
		return nil, false, nil
	}

	if !p.sets.learn(nals) {
		return drop()
	}
	refs, ok := slicePPS(nals)
	if !ok {
		return drop()
	}
	spsID, ok := p.sets.resolve(refs)
	if !ok {
		return drop() // a set that never arrived, or a damaged picture
	}
	if !bytes.Equal(p.sets.sps[p.spsID], p.params[h264.NALUTypeSPS]) {
		return nil, false, fmt.Errorf("%w: SPS %d changed", ErrFormatChanged, p.spsID)
	}
	if advertised := p.sets.pps[p.ppsID]; advertised != nil && !bytes.Equal(advertised, p.params[h264.NALUTypePPS]) {
		return nil, false, fmt.Errorf("%w: PPS %d changed", ErrFormatChanged, p.ppsID)
	}
	if spsID != p.spsID {
		if m.Kind == KindIframe {
			return nil, false, fmt.Errorf("%w: keyframe uses SPS %d", ErrFormatChanged, spsID)
		}
		return drop() // only a keyframe can switch the SPS
	}

	if m.Kind != KindIframe {
		if p.needKey {
			return nil, false, nil
		}
		for _, id := range refs {
			if !bytes.Equal(p.keyPPS[id], p.sets.pps[id]) {
				return drop() // not on the last keyframe, a viewer that started there lacks it
			}
		}
		if !hasParams(nals) {
			return avcc, true, nil
		}
		var out []byte
		for _, n := range nals {
			if !isParam(n.typ, false) {
				out = appendNAL(out, n.data)
			}
		}
		return out, true, nil
	}

	sps := p.sets.sps[p.spsID]
	out := appendNAL(make([]byte, 0, len(avcc)+len(sps)+64), sps)
	keyPPS := map[uint32][]byte{}
	for _, id := range p.sets.ppsFor(p.spsID) {
		keyPPS[id] = p.sets.pps[id]
		out = appendNAL(out, keyPPS[id])
	}
	for _, n := range nals {
		if !isParam(n.typ, false) {
			out = appendNAL(out, n.data)
		}
	}
	p.keyPPS = keyPPS
	p.needKey = false
	return out, true, nil
}

func hasParams(nals []nalUnit) bool {
	for _, n := range nals {
		if isParam(n.typ, false) {
			return true
		}
	}
	return false
}

// selfContained puts the current parameter sets in front of a keyframe that
// lacks some of them. Consumers that were moved here from an earlier producer
// carry repair code that adds the sets they saw first to such keyframes; with
// the current ones in-band that never happens.
func (p *Producer) selfContained(nals []nalUnit) []byte {
	out := canonicalSets(p.params, p.hevc)
	for _, n := range nals {
		if !isParam(n.typ, p.hevc) {
			out = binary.BigEndian.AppendUint32(out, uint32(len(n.data)))
			out = append(out, n.data...)
		}
	}
	return out
}

// claimAudioStall takes the source's allowance for one reconnect over stalled
// audio, at most one per audioStallRearm, atomically across producers.
func (s *sourceState) claimAudioStall() bool {
	for {
		last := s.audioStall.Load()
		now := time.Now().UnixNano()
		if last != 0 && time.Duration(now-last) < audioStallRearm {
			return false
		}
		if s.audioStall.CompareAndSwap(last, now) {
			return true
		}
	}
}

// advance records how far the source's timeline has been used.
func (s *sourceState) advance(us uint64) {
	for end := s.endUS.Load(); us > end && !s.endUS.CompareAndSwap(end, us); end = s.endUS.Load() {
	}
}

// setBase puts this producer's camera clock on the source's timeline: the
// first media it forwards (at µs on its camera clock) goes out now, but never
// before the end of what earlier producers of the source sent. The base is
// modular: a stream resumed from the camera's buffer may start before 0.
func (p *Producer) setBase(at uint64) {
	if p.based {
		return
	}
	p.based = true
	start := max(uint64(time.Since(processStart)/time.Microsecond), p.src.endUS.Load()+timelineGap)
	if !p.anchorFirst {
		at = 0 // the camera clock's start goes there, as for every new stream
	}
	p.baseUS, p.anchorUS = start-at, start
}

// audioTS is the RTP timestamp of the audio frame's position pos on the
// timeline, in samples of the given rate.
func (p *Producer) audioTS(rate uint32, pos uint64) uint32 {
	p.setBase(pos * 1_000_000 / uint64(rate))
	base := int64(p.baseUS + p.audioShift) // signed: the base may be negative
	return uint32(floorDiv(base*int64(rate), 1_000_000) + int64(pos))
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// audioEnd moves the timeline to the end of an audio frame, so a replacement
// producer continues after the audio too.
func (p *Producer) audioEnd(m *Media, rate uint32, pos, samples uint64) {
	end := p.baseUS + p.audioShift + (pos+samples)*1_000_000/uint64(rate)
	p.src.advance(end)
	if p.refetch {
		p.recordAudio(m, end)
	}
}

// audioSkip reports whether an audio frame is not to be sent: checked only
// (refetch search) or repeated from before the break. The first audio sent
// after a resume continues right after the audio sent before it.
func (p *Producer) audioSkip(m *Media, rate uint32) bool {
	if p.dry {
		return true
	}
	if p.anchorFirst {
		// after giving up on resuming: audio starts with the video it goes
		// with, never before the place of the first video forwarded
		if !p.based {
			return true
		}
		if start := p.baseUS + m.AudioPos*1_000_000/uint64(rate); int64(start-p.anchorUS) < 0 {
			return true
		}
	}
	if !p.catch.audioAlign && len(p.catch.audioSkip) == 0 {
		return false
	}
	if p.catchAudio(m) {
		return true
	}
	if p.catch.audioAlign {
		// the first new audio after the resume: never before the end of the
		// audio sent (the two streams' audio clocks may differ a little), but
		// after an audio outage it keeps its later place
		p.catch.audioAlign = false
		start := p.baseUS + m.AudioPos*1_000_000/uint64(rate)
		if d := int64(p.catch.audioEnd - start); d > 0 {
			p.audioShift = uint64(d)
		}
	}
	return false
}

// nextSeq is the next audio RTP sequence number of the source.
func (p *Producer) nextSeq() uint16 { return uint16(p.src.seq.Add(1)) }

// writeAAC sends each ADTS frame as one standard RFC 3640 packet (AU headers
// section, one access unit), with the timestamps of the stream's audio clock.
// go2rtc's raw AAC packets would lose them in aac.RTPPay.
func (p *Producer) writeAAC(m *Media) (bool, error) {
	info, ok := parseADTS(m.Data)
	if !ok || m.AudioRate != info.rate {
		return false, nil
	}
	if info.format != p.audioFormat {
		return false, errAudioFormat
	}
	if p.audioSkip(m, info.rate) {
		return true, nil
	}

	pos, b := m.AudioPos, m.Data
	for _, f := range info.frames {
		au := b[f.header:f.size]
		b = b[f.size:]

		payload := make([]byte, 4+len(au))
		binary.BigEndian.PutUint16(payload, 16) // AU headers length in bits
		binary.BigEndian.PutUint16(payload[2:], uint16(len(au))<<3)
		copy(payload[4:], au)

		p.audio.WriteRTP(&rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				Marker:         true,
				PayloadType:    aacPayloadType,
				SequenceNumber: p.nextSeq(),
				Timestamp:      p.audioTS(info.rate, pos),
			},
			Payload: payload,
		})
		pos += uint64(f.blocks) * aac.AUTime
	}
	p.audioEnd(m, info.rate, pos, 0)
	return true, nil
}

func (p *Producer) writeADPCM(m *Media) (bool, error) {
	samples, err := DecodeADPCM(m.Data)
	if err != nil || len(samples) == 0 {
		return false, nil
	}
	if p.audioSkip(m, adpcmSampleRate) {
		return true, nil
	}

	payload := make([]byte, len(samples))
	for i, s := range samples {
		payload[i] = pcm.PCMtoPCMA(s)
	}

	p.audio.WriteRTP(&rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			Marker:         true,
			SequenceNumber: p.nextSeq(),
			Timestamp:      p.audioTS(adpcmSampleRate, m.AudioPos),
		},
		Payload: payload,
	})
	p.audioEnd(m, adpcmSampleRate, m.AudioPos, uint64(len(samples)))
	return true, nil
}
