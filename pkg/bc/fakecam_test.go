package bc

import (
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	fakeUser  = "admin"
	fakePass  = "123456"
	fakeNonce = "9E6D1FCB9E69846D"
)

type versionMode int

const (
	versionAnswer versionMode = iota
	versionReject
	versionIgnore
)

type pingMode int

const (
	pingLinkType pingMode = iota // answer like a normal camera
	pingIgnore                   // never answer
	pingEmpty                    // 200 without LinkType, "pings not supported"
	pingReject                   // 400
)

// fakeCamera is an in-process camera: it speaks the real wire format with
// AES negotiated, using the package's own codec on its side.
type fakeCamera struct {
	t  *testing.T
	ln net.Listener

	ping pingMode

	// talk: ability sent when set, else the command is refused with 400
	talkAbility *TalkAbility
	talkFail    int // answer this many TalkConfigs with 422 before accepting

	abilityIgnore int           // do not answer the first n ability queries
	abilityDelay  time.Duration // the ability answers come late
	abilityRefuse bool          // answer with 400 but still carry the TalkAbility body

	// talk session model: with talkExclusive the camera has one session between
	// an accepted config and the reset, a config while one is open gets 422 and
	// a block outside a session is recorded as a violation
	talkExclusive bool
	talkActive    bool
	violations    []string
	configDelay   time.Duration // the answers come late
	resetDelay    time.Duration
	talkReplies   chan *Message // when set, the test releases config and reset replies
	ackCode       uint16        // answer to blocks, 200 if 0
	eventAt       []time.Time
	stream        []byte   // BcMedia bytes sent after a video start
	streams       [][]byte // multi fake: per connection (by accept count) instead of stream
	closeAfter    bool     // close the connection once the stream was sent
	refusePreRec  bool     // answer a preview with preRec with 400
	silentPreview bool     // never answer a preview
	lateAfterStop []byte   // media sent on a stream after its stop
	lateDelay     time.Duration
	reqs          map[uint16]*Message
	stopNums      []uint16
	repeat        int // how many times, default 1

	mu       sync.Mutex
	conn     io.ReadWriteCloser
	codec    *Codec
	wmu      sync.Mutex
	pings    int
	previews []Preview
	types    []uint8 // header stream_type of each video start
	stops    []Preview
	replies  chan *Message // client messages with msg id 234
	started  chan struct{}

	// PTZ: a camera without PTZ has ptzType 0 and refuses msg 294
	version      versionMode
	versionDelay time.Duration
	versions     int // version queries received
	versionReqs  []Message

	loginDelay time.Duration // before answering the modern login
	refused    int           // modern logins refused

	noPTZ   bool
	zoomMax uint32 // 33 if 0
	zoomCur uint32
	presets []Preset
	logins  int // modern logins accepted
	accepts int // connections accepted by a multi fake
	closed  int // connections of a multi fake that ended

	loginCodes []uint16        // response codes of the legacy login requests
	videoReq   *Message        // the stream start request, media goes out under its msg_num
	binSent    map[uint16]bool // the first media message of the msg_num carried the binary-mode extension
	talkEvents []string        // "ability", "config:422", "config:200", "reset", in order
	talkConfig []TalkConfig    // every config received
	talkBlocks []talkBlock     // every msg 202 payload
	talkNums   map[uint16]bool // msg_nums used by msg 202
}

type talkBlock struct {
	at   time.Time
	num  uint16
	data []byte
}

// newBareFake is a fake camera without a transport, serveConn runs it on one.
func newBareFake(t *testing.T) *fakeCamera {
	f := &fakeCamera{
		t: t, repeat: 1,
		codec:   NewCodec(fakePass),
		replies: make(chan *Message, 16),
		started: make(chan struct{}, 4),
	}
	t.Cleanup(func() {
		if f.ln != nil {
			_ = f.ln.Close()
		}
		f.mu.Lock()
		if f.conn != nil {
			_ = f.conn.Close()
		}
		f.mu.Unlock()
	})
	return f
}

func newFakeCamera(t *testing.T) *fakeCamera {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	f := newBareFake(t)
	f.ln = ln
	go f.serve()
	return f
}

// newMultiFake accepts one connection after the other, with fresh codec state
// for each. accepts and closed count them.
func newMultiFake(t *testing.T) *fakeCamera {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	f := newBareFake(t)
	f.ln = ln
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.accepts++
			f.codec = NewCodec(fakePass)
			f.binSent = nil // binary mode is per connection
			f.mu.Unlock()
			f.serveConn(conn)
			f.mu.Lock()
			f.closed++
			f.mu.Unlock()
		}
	}()
	return f
}

func (f *fakeCamera) count(n *int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return *n
}

func (f *fakeCamera) addr() string { return f.ln.Addr().String() }

func (f *fakeCamera) pingCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pings
}

func (f *fakeCamera) write(m *Message) {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	b, err := f.codec.Encode(m)
	if err != nil {
		f.t.Errorf("fake camera encode: %v", err)
		return
	}
	f.conn.Write(b) // the client may be gone by now
}

// keepAlive is what the camera sends to check the client.
func (f *fakeCamera) keepAlive(num uint16) {
	f.write(&Message{MsgID: MsgUDPKeepAlive, MsgNum: num, Class: ClassModern24})
}

func reply(req *Message, code uint16) *Message {
	return &Message{
		MsgID: req.MsgID, ChannelID: req.ChannelID, StreamType: req.StreamType,
		MsgNum: req.MsgNum, ResponseCode: code, Class: ClassModern,
	}
}

func (f *fakeCamera) serve() {
	conn, err := f.ln.Accept()
	if err != nil {
		return
	}
	f.serveConn(conn)
}

func (f *fakeCamera) serveConn(conn io.ReadWriteCloser) {
	f.mu.Lock()
	f.conn = conn
	f.mu.Unlock()

	// Finish this connection's media writes before the multi-camera fixture
	// installs the transport and codec of the next connection.
	var media sync.WaitGroup
	defer media.Wait()
	rd := NewReader(conn, f.codec)
	for {
		m, err := rd.ReadMessage()
		if err != nil {
			return
		}

		switch m.MsgID {
		case MsgLogin:
			if m.Class == ClassLegacy {
				// encryption negotiation: the best the client offers, the
				// camera supports everything. The reply announces it with BC
				// encryption (plain for "none").
				f.mu.Lock()
				f.loginCodes = append(f.loginCodes, m.ResponseCode)
				f.mu.Unlock()

				var code uint16
				var announce, after Cipher
				switch m.ResponseCode {
				case 0xdc00:
					code, announce, after = 0xdd00, Cipher{Mode: ModeNone}, Cipher{Mode: ModeNone}
				case 0xdc01:
					code, announce, after = 0xdd01, Cipher{Mode: ModeBC}, Cipher{Mode: ModeBC}
				default:
					code, announce, after = 0xdd02, Cipher{Mode: ModeBC}, NewAESCipher(ModeAES, fakeNonce, fakePass)
					require.Equal(f.t, uint16(0xdc12), m.ResponseCode)
				}
				r := &Message{
					MsgID: MsgLogin, MsgNum: m.MsgNum, ResponseCode: code, Class: ClassModern20,
					Body: &Body{Encryption: &Encryption{Version: XMLVersion, Type: "md5", Nonce: fakeNonce}},
				}
				b, err := encodeMessage(r, announce)
				require.NoError(f.t, err)
				f.wmu.Lock()
				conn.Write(b)
				f.wmu.Unlock()
				f.codec.SetCipher(after)
				continue
			}

			u := m.Body.LoginUser
			f.mu.Lock()
			delay := f.loginDelay
			f.mu.Unlock()
			if delay > 0 {
				time.Sleep(delay)
			}
			if u.UserName != ModernHash(fakeUser+fakeNonce) || u.Password != ModernHash(fakePass+fakeNonce) {
				f.mu.Lock()
				f.refused++
				f.mu.Unlock()
				f.write(reply(m, 400))
				continue
			}
			f.mu.Lock()
			f.logins++
			f.mu.Unlock()
			r := reply(m, 200)
			r.Body = &Body{DeviceInfo: &DeviceInfo{
				Version: XMLVersion, Resolution: &Resolution{Name: "2560*1440", Width: 2560, Height: 1440},
			}}
			f.write(r)

		case MsgPing:
			f.mu.Lock()
			f.pings++
			f.mu.Unlock()
			switch f.ping {
			case pingLinkType:
				r := reply(m, 200)
				r.Body = &Body{LinkType: &LinkType{Type: "LAN"}}
				f.write(r)
			case pingEmpty:
				f.write(reply(m, 200))
			case pingReject:
				f.write(reply(m, 400))
			}

		case MsgUDPKeepAlive:
			f.replies <- m

		case MsgVideo:
			f.mu.Lock()
			if f.reqs == nil {
				f.reqs = map[uint16]*Message{}
			}
			f.reqs[m.MsgNum] = m
			silent := f.silentPreview
			f.previews = append(f.previews, *m.Body.Preview)
			f.types = append(f.types, m.StreamType)
			refuse := f.refusePreRec && m.Body.Preview.PreRec > 0
			f.mu.Unlock()
			if refuse {
				f.write(reply(m, 400))
				continue
			}
			if silent {
				continue // no answer, no media: the start times out
			}
			f.write(reply(m, 200))
			media.Add(1)
			go func() {
				defer media.Done()
				f.sendMedia(m)
			}()

		case MsgTalkAbility:
			f.mu.Lock()
			f.talkEvents = append(f.talkEvents, "ability")
			f.eventAt = append(f.eventAt, time.Now())
			ability := f.talkAbility
			ignore := f.abilityIgnore > 0
			if ignore {
				f.abilityIgnore--
			}
			delay := f.abilityDelay
			refuse := f.abilityRefuse
			f.mu.Unlock()
			if ignore {
				continue
			}
			if ability == nil {
				f.write(reply(m, 400))
				continue
			}
			r := reply(m, 200)
			if refuse {
				r = reply(m, 400)
			}
			r.Body = &Body{TalkAbility: ability}
			if delay > 0 {
				time.AfterFunc(delay, func() { f.write(r) })
				continue
			}
			f.write(r)

		case MsgTalkConfig:
			f.mu.Lock()
			f.talkConfig = append(f.talkConfig, *m.Body.TalkConfig)
			code := uint16(200)
			if f.talkFail > 0 {
				f.talkFail--
				code = 422
			} else if f.talkExclusive && f.talkActive {
				code = 422
			}
			if code == 200 {
				f.talkActive = true
			}
			f.talkEvents = append(f.talkEvents, fmt.Sprintf("config:%d", code))
			f.eventAt = append(f.eventAt, time.Now())
			delay := f.configDelay
			f.mu.Unlock()
			f.later(delay, reply(m, code))

		case MsgTalkReset:
			f.mu.Lock()
			f.talkActive = false
			f.talkEvents = append(f.talkEvents, "reset")
			f.eventAt = append(f.eventAt, time.Now())
			delay := f.resetDelay
			f.mu.Unlock()
			f.later(delay, reply(m, 200))

		case MsgTalk:
			f.mu.Lock()
			if f.talkExclusive && !f.talkActive {
				f.violations = append(f.violations, "block outside a session")
			}
			f.talkBlocks = append(f.talkBlocks, talkBlock{at: time.Now(), num: m.MsgNum, data: m.Binary})
			f.talkEvents = append(f.talkEvents, "block")
			f.eventAt = append(f.eventAt, time.Now())
			if f.talkNums == nil {
				f.talkNums = map[uint16]bool{}
			}
			f.talkNums[m.MsgNum] = true
			code := f.ackCode
			f.mu.Unlock()
			if code == 0 {
				code = 200
			}
			f.write(reply(m, code))

		case MsgVersion:
			f.mu.Lock()
			f.versions++
			f.versionReqs = append(f.versionReqs, *m)
			mode, vdelay := f.version, f.versionDelay
			f.mu.Unlock()
			if vdelay > 0 {
				time.Sleep(vdelay)
			}
			switch mode {
			case versionAnswer:
				r := reply(m, 200)
				r.Body = &Body{VersionInfo: &VersionInfo{
					Name: "Fake", Model: "RLC-TEST", FirmwareVersion: "v3.0.0.1_23010100", HardwareVersion: "IPC_TEST",
				}}
				f.write(r)
			case versionReject:
				f.write(reply(m, 400))
			}

		case MsgPTZControl, MsgPTZPreset, MsgGetPTZPreset, MsgGetSupport, MsgGetZoomFocus, MsgSetZoomFocus:
			f.servePTZ(m)

		case MsgVideoStop:
			f.mu.Lock()
			f.stops = append(f.stops, *m.Body.Preview)
			f.stopNums = append(f.stopNums, m.MsgNum)
			late, req := f.lateAfterStop, f.reqs[m.MsgNum]
			f.mu.Unlock()
			f.write(reply(m, 200))
			if late != nil && req != nil {
				f.mu.Lock()
				d := f.lateDelay
				f.mu.Unlock()
				time.Sleep(d)
				// the camera goes on a little on the stopped stream: plain
				// continuation messages, no binary extension any more
				for off := 0; off < len(late); off += 4000 {
					f.pushTo(req, late[off:min(off+4000, len(late))])
				}
			}
		}
	}
}

// sendMedia streams the BcMedia bytes in odd sized binary messages.
func (f *fakeCamera) sendMedia(req *Message) {
	const chunk = 12345
	f.mu.Lock()
	f.videoReq = req
	stream := f.stream
	if n := f.accepts - 1; n >= 0 && n < len(f.streams) {
		stream = f.streams[n]
	}
	closeAfter, conn := f.closeAfter, f.conn
	f.mu.Unlock()
	select {
	case f.started <- struct{}{}:
	default:
	}
	for i := 0; i < f.repeat; i++ {
		for off := 0; off < len(stream); off += chunk {
			f.pushTo(req, stream[off:min(off+chunk, len(stream))])
		}
	}
	if closeAfter {
		time.Sleep(300 * time.Millisecond) // after a probe that waits for audio
		_ = conn.Close()                   // the connection breaks off
	}
}

// push sends more media on the running stream; the first message announces
// binary mode in its extension, like the real camera.
func (f *fakeCamera) push(data []byte) {
	f.mu.Lock()
	req := f.videoReq
	f.mu.Unlock()
	f.pushTo(req, data)
}

// pushTo sends media under the msg_num of the stream start req.
func (f *fakeCamera) pushTo(req *Message, data []byte) {
	f.mu.Lock()
	if f.binSent == nil {
		f.binSent = map[uint16]bool{}
	}
	first := !f.binSent[req.MsgNum]
	f.binSent[req.MsgNum] = true
	f.mu.Unlock()

	m := reply(req, 200)
	m.Binary = data
	if first {
		m.Extension = NewExtension()
		m.Extension.BinaryData = new(uint32)
		*m.Extension.BinaryData = 1
	}
	f.write(m)
}

func fastConfig() Config {
	return Config{
		Username: fakeUser, Password: fakePass,
		ReplyTimeout: 2 * time.Second,
		Log:          Logger{},
	}
}

func dialFake(t *testing.T, f *fakeCamera, cfg Config) *Client {
	conn, err := DialTCP(f.addr())
	require.NoError(t, err)
	c := NewClient(conn, cfg)
	t.Cleanup(func() { c.Close() })
	return c
}

func adpcmAbility(rate, lengthPerEncoder uint16) *TalkAbility {
	return &TalkAbility{
		Version:             XMLVersion,
		DuplexList:          []DuplexList{{Duplex: "FDX"}},
		AudioStreamModeList: []AudioStreamModeList{{AudioStreamMode: []string{"followVideoStream"}}},
		AudioConfigList: []AudioConfigList{{AudioConfig: AudioConfig{
			AudioType: "adpcm", SampleRate: rate, SamplePrecision: 16,
			LengthPerEncoder: lengthPerEncoder, SoundTrack: "mono",
		}}},
	}
}

func (f *fakeCamera) events() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.talkEvents...)
}

// abilityQueries is how many talk ability queries (msg 10) arrived.
func (f *fakeCamera) abilityQueries() int {
	n := 0
	for _, e := range f.events() {
		if e == "ability" {
			n++
		}
	}
	return n
}

func (f *fakeCamera) blocks() []talkBlock {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]talkBlock(nil), f.talkBlocks...)
}

// sessionEvents is events() without the ability query and the blocks.
func (f *fakeCamera) sessionEvents() []string {
	var out []string
	for _, e := range f.events() {
		if e != "ability" && e != "block" {
			out = append(out, e)
		}
	}
	return out
}

// later answers after a delay without holding up the camera.
func (f *fakeCamera) later(d time.Duration, m *Message) {
	if f.talkReplies != nil {
		f.talkReplies <- m
		return
	}
	if d == 0 {
		f.write(m)
		return
	}
	time.AfterFunc(d, func() { f.write(m) })
}

// eventTime is when the n-th event of that name (counting from 0) arrived.
func (f *fakeCamera) eventTime(name string, n int) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, e := range f.talkEvents {
		if e == name {
			if n == 0 {
				return f.eventAt[i]
			}
			n--
		}
	}
	return time.Time{}
}

func (f *fakeCamera) violationList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.violations...)
}

func (f *fakeCamera) loginCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.logins
}

// ptzEvent records in the same list as the talk events.
func (f *fakeCamera) ptzEvent(format string, args ...any) {
	f.talkEvents = append(f.talkEvents, fmt.Sprintf(format, args...))
	f.eventAt = append(f.eventAt, time.Now())
}

func (f *fakeCamera) servePTZ(m *Message) {
	f.mu.Lock()
	r := reply(m, 200)
	switch m.MsgID {
	case MsgPTZControl:
		c := m.Body.PtzControl
		f.ptzEvent("ptz:%s:%g", c.Command, c.Speed)

	case MsgPTZPreset:
		p := m.Body.PtzPreset.PresetList.Presets[0]
		f.ptzEvent("preset:%s:%d", p.Command, p.ID)
		i := 0
		for i < len(f.presets) && f.presets[i].ID != p.ID {
			i++
		}
		switch p.Command {
		case "setPos":
			if i == len(f.presets) {
				f.presets = append(f.presets, Preset{ID: p.ID})
			}
			f.presets[i].Name = p.Name
		case "toPos":
			if i == len(f.presets) {
				r.ResponseCode = 400
			}
		}

	case MsgGetPTZPreset:
		list := make([]Preset, len(f.presets))
		copy(list, f.presets)
		r.Body = &Body{PtzPreset: &PtzPreset{Version: XMLVersion, PresetList: PresetList{Presets: list}}}

	case MsgGetSupport:
		var t uint32 = 1
		if f.noPTZ {
			t = 0
		}
		r.Body = &Body{Support: &Support{Version: XMLVersion, Items: []SupportItem{{ChnID: uint32(m.ChannelID), PtzType: &t}}}}

	case MsgGetZoomFocus:
		if f.noPTZ {
			r.ResponseCode = 400
			break
		}
		max := f.zoomMax
		if max == 0 {
			max = 33
		}
		r.Body = &Body{PtzZoomFocus: &PtzZoomFocus{
			Version: XMLVersion, Zoom: ZoomPos{Max: max, Cur: f.zoomCur}, Focus: ZoomPos{Max: 100},
		}}

	case MsgSetZoomFocus:
		pos := m.Body.StartZoomFocus.MovePos
		f.ptzEvent("zoom:%d", pos)
		f.zoomCur = pos
	}
	f.mu.Unlock()
	f.write(r)
}
