package udp

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fixtures from ../reolink-p2p protocol/messages.md (the old dmap replaced by a documentation address).
const (
	r2ctOld      = `<P2P><R2C_T><dev><ip>192.168.1.100</ip><port>57933</port></dev><dmap><ip>203.0.113.67</ip><port>57933</port></dmap><sid>495151439</sid><cid>254000</cid><rsp>0</rsp></R2C_T></P2P>`
	r2ctEmpty    = `<P2P><R2C_T><sid>67289464</sid><cid>294347633</cid><rsp>0</rsp></R2C_T></P2P>`
	m2cqUnknown1 = `<P2P><M2C_Q_R><timer/><retry><mrc>0</mrc></retry><debug>0</debug><ac>0</ac><rsp>-3</rsp></M2C_Q_R></P2P>`
	m2cqUnknown2 = `<P2P><M2C_Q_R><devinfo><type/><mac/><bat>0</bat><qr>0</qr></devinfo><rsp>-3</rsp></M2C_Q_R></P2P>`
	m2cqKnown    = `<P2P><M2C_Q_R><reg><ip>104.105.13.62</ip><port>58200</port></reg><relay><ip>104.105.13.62</ip><port>58101</port></relay>` +
		`<log><ip>104.105.13.62</ip><port>57850</port></log><t><ip>104.105.13.62</ip><port>9996</port></t>` +
		`<timer/><retry/><mtu>1350</mtu><debug>251658240</debug><ac>-1700607721</ac><rsp>0</rsp></M2C_Q_R></P2P>`
)

func TestR2CTFixtures(t *testing.T) {
	m, err := parseXML([]byte(r2ctOld))
	require.NoError(t, err)
	r := m.(*R2cT)
	require.Equal(t, uint32(495151439), r.SID)
	require.Equal(t, int32(254000), r.CID)
	dev, ok := r.Dev.Addr()
	require.True(t, ok)
	require.Equal(t, netip.MustParseAddrPort("192.168.1.100:57933"), dev)
	dmap, ok := r.Dmap.Addr()
	require.True(t, ok)
	require.Equal(t, netip.MustParseAddrPort("203.0.113.67:57933"), dmap)

	m, err = parseXML([]byte(r2ctEmpty))
	require.NoError(t, err)
	r = m.(*R2cT)
	require.Equal(t, uint32(67289464), r.SID)
	require.False(t, r.Dev.Valid())
	require.False(t, r.Dmap.Valid())
}

func TestM2CQRFixtures(t *testing.T) {
	for _, x := range []string{m2cqUnknown1, m2cqUnknown2} {
		m, err := parseXML([]byte(x))
		require.NoError(t, err)
		q := m.(*M2cQr)
		require.Equal(t, int32(-3), q.Rsp)
		require.False(t, q.Reg.Valid())
	}
	m, err := parseXML([]byte(m2cqKnown))
	require.NoError(t, err)
	require.True(t, m.(*M2cQr).Reg.Valid())
	require.Zero(t, m.(*M2cQr).Rsp)
}

// logs collects the discovery log lines.
type logs struct {
	mu    sync.Mutex
	lines []string
	warns int
}

func (l *logs) attach(o *Options) {
	add := func(warn bool) func(string, ...any) {
		return func(f string, a ...any) {
			l.mu.Lock()
			l.lines = append(l.lines, fmt.Sprintf(f, a...))
			if warn {
				l.warns++
			}
			l.mu.Unlock()
		}
	}
	o.Log = Logger{Debugf: add(false), Infof: add(false), Warnf: add(true)}
}

func (l *logs) has(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.lines {
		if strings.Contains(x, s) {
			return true
		}
	}
	return false
}

// dmap (and dev) only in an R2C_T that comes before R2C_C_R: taken over, the
// hole punch works.
func TestR2CTBeforeAnswerGivesDmap(t *testing.T) {
	c := newCloud(t)
	c.lanAnswers.Store(false)
	c.noDmap.Store(true)
	c.noDev.Store(true)
	c.push.Store(1)
	c.pushAddrs.Store(true)
	o := c.opts(t, MethodRelay)
	var l logs
	l.attach(&o)

	conn, err := discover(t, o, uniqueUID())
	require.NoError(t, err)
	works(t, conn, c.pub)
	require.Zero(t, c.relay.count("C2D_T", nil), "a working punch means no relay")
	require.True(t, l.has("register server offered dmap "+c.pub.addr.String()+" via R2C_T"))
}

// The empty R2C_T of today changes nothing: no dmap, straight to the relay,
// without waiting for the punch timeout.
func TestR2CTEmptyGoesToRelayAtOnce(t *testing.T) {
	c := newCloud(t)
	c.lanAnswers.Store(false)
	c.noDmap.Store(true)
	c.push.Store(1)
	o := c.opts(t, MethodRelay)
	o.MapTimeout = 5 * time.Second
	var l logs
	l.attach(&o)

	start := time.Now()
	conn, err := discover(t, o, uniqueUID())
	require.NoError(t, err)
	works(t, conn, c.relay)
	require.Less(t, time.Since(start), 2*time.Second, "waited for the punch")
	require.True(t, l.has("no public address for the hole punch, using the relay"))
	require.Zero(t, c.pub.count("C2D_T", nil))
	require.Zero(t, l.warns)
}

// A dmap that only turns up in an R2C_T after the registration is logged,
// while the relay is being set up and after it carries data; the path stays
// the relay and the pushes are no media.
func TestR2CTLateDmapIsLogged(t *testing.T) {
	for name, delay := range map[string]time.Duration{"during setup": 100 * time.Millisecond, "on the running relay": 1500 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			c := newCloud(t)
			c.lanAnswers.Store(false)
			c.noDmap.Store(true)
			c.push.Store(2)
			c.pushDelay.Store(int64(delay))
			c.pushAddrs.Store(true)
			o := c.opts(t, MethodRelay)
			var l logs
			l.attach(&o)

			conn, err := discover(t, o, uniqueUID())
			require.NoError(t, err)
			works(t, conn, c.relay)
			want := "register server offered dmap " + c.pub.addr.String() + " via R2C_T after the registration"
			require.Eventually(t, func() bool { return l.has(want) }, 3*time.Second, 10*time.Millisecond)
			require.Equal(t, c.relay.addr, conn.peer, "the path changed")
		})
	}
}

// Only pushes of the registration count: the same register endpoint and its
// sid (or our cid before the sid is known); another endpoint on the same IP
// or another sid is not taken.
func TestR2CTScopedToRegistration(t *testing.T) {
	o := &Options{}
	o.setDefaults()
	s := &session{cid: 7, o: o, subs: map[uint32]chan reply{}, handlers: map[chan reply]struct{}{}}
	regA := netip.MustParseAddrPort("10.0.0.1:58200")
	regB := netip.MustParseAddrPort("10.0.0.1:58201") // same IP, other port
	dm := &IpPort{IP: "1.2.3.4", Port: 5}
	allowReg(s, regA, regB)
	s.recordPush(&R2cT{SID: 1, CID: 7, Dmap: dm}, regB)
	s.recordPush(&R2cT{SID: 2, CID: 8, Dmap: dm}, regA)
	got, _ := s.pushesOf(regA, 1, 0)
	require.Empty(t, got)
	s.recordPush(&R2cT{SID: 0, CID: 7, Dmap: dm}, regA) // before the sid is known: our cid
	s.recordPush(&R2cT{SID: 1, CID: 9, Dmap: dm}, regA) // our sid, another client's cid
	s.recordPush(&R2cT{SID: 1, Dmap: dm}, regA)         // our sid, no cid
	got, _ = s.pushesOf(regA, 1, 0)
	require.Len(t, got, 2)

	// an address the answer gave is not replaced, a placeholder never takes one
	res := &regResult{sid: 1, dmap: netip.MustParseAddrPort("9.9.9.9:9")}
	require.False(t, s.mergePush(res, &R2cT{SID: 1, Dmap: dm}))
	res = &regResult{sid: 1}
	require.False(t, s.mergePush(res, &R2cT{SID: 1, Dmap: &IpPort{IP: "1.2.3.0", Port: 5}}))
	require.True(t, s.mergePush(res, &R2cT{SID: 1, Dmap: dm}))
}

// A push whose tid a running request happens to use is still recorded, and
// it does not go to that request.
func TestR2CTWithOccupiedTID(t *testing.T) {
	o := &Options{}
	o.setDefaults()
	s := &session{cid: 7, o: o, subs: map[uint32]chan reply{}, handlers: map[chan reply]struct{}{}}
	ch, unsub, err := s.subscribe(5)
	require.NoError(t, err)
	defer unsub()
	from := netip.MustParseAddrPort("10.0.0.1:58200")
	wire, err := (&Discovery{TID: 5, XML: &R2cT{SID: 1, CID: 7, Dmap: &IpPort{IP: "1.2.3.4", Port: 5}}}).Marshal()
	require.NoError(t, err)
	allowReg(s, from)
	s.onPacket(wire, from)
	got, _ := s.pushesOf(from, 1, 0)
	require.Len(t, got, 1)
	select {
	case <-ch:
		t.Fatal("the push went to the request with its tid")
	default:
	}
}

// A push and the answer queued together: the push is merged every time.
func TestR2CTBurstBeforeAnswer(t *testing.T) {
	c := newCloud(t)
	c.noDmap.Store(true)
	c.noDev.Store(true)
	c.push.Store(1)
	c.pushAddrs.Store(true)
	o := c.opts(t, MethodRelay)
	o.setDefaults()
	for i := 0; i < 30; i++ {
		s, err := newSession(&o)
		require.NoError(t, err)
		lk := lookupInfo{reg: c.reg.addr, relay: c.relay.addr}
		r, err := s.registerAddress(context.Background(), uniqueUID(), lk)
		s.close()
		require.NoError(t, err)
		require.Equal(t, c.pub.addr, r.dmap, "run %d lost the pushed dmap", i)
	}
}

// An answer with only the sid (no address) plus a push with the addresses is
// a usable registration.
func TestR2CTAnswerWithSIDOnly(t *testing.T) {
	c := newCloud(t)
	c.lanAnswers.Store(false)
	c.noDmap.Store(true)
	c.noDev.Store(true)
	c.noRelay.Store(true)
	c.push.Store(1)
	c.pushAddrs.Store(true)
	o := c.opts(t, MethodRelay)
	conn, err := discover(t, o, uniqueUID())
	require.NoError(t, err)
	works(t, conn, c.pub)
}

// Lookup servers that do not know the camera answer rsp -3: that is no
// answer for the quick give-up, ends their request at once and warns nobody.
func TestLookupUnknownAnswers(t *testing.T) {
	var asked atomic.Int32
	unknown := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2mQ); ok {
			asked.Add(1)
			e.reply(from, d.TID, &M2cQr{Rsp: -3})
		}
	})

	t.Run("one knows the camera", func(t *testing.T) {
		c := newCloud(t)
		c.lanAnswers.Store(false)
		c.noDmap.Store(true)
		o := c.opts(t, MethodRelay)
		o.LookupHosts = []string{unknown.addr.String(), c.lookup.addr.String()}
		var l logs
		l.attach(&o)
		conn, err := discover(t, o, uniqueUID())
		require.NoError(t, err)
		works(t, conn, c.relay)
		require.Zero(t, l.warns)
	})

	t.Run("none knows it, through Discover: no warnings", func(t *testing.T) {
		o := Options{Method: MethodRelay, LookupHosts: []string{unknown.addr.String()}, ReplyTimeout: time.Second,
			ResendWait: 40 * time.Millisecond, BackoffBase: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
			Broadcasts: []netip.AddrPort{newEndpoint(t).serve(nil).addr}, NoCache: true}
		var l logs
		l.attach(&o)
		ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
		defer cancel()
		_, err := Discover(ctx, uniqueUID(), o)
		require.Error(t, err)
		require.Zero(t, l.warns, "expected rsp -3 answers warned")
	})

	t.Run("none knows it", func(t *testing.T) {
		before := asked.Load()
		o := Options{LookupHosts: []string{unknown.addr.String()}, ReplyTimeout: 3 * time.Second,
			ResendWait: 40 * time.Millisecond, LookupTimeout: time.Second, NoCache: true}
		o.setDefaults()
		s, err := newSession(&o)
		require.NoError(t, err)
		t.Cleanup(s.close)
		start := time.Now()
		_, err = s.getRegistration(context.Background(), uniqueUID(), true)
		require.ErrorIs(t, err, ErrUIDUnknown)
		require.NotErrorIs(t, err, ErrNoLookupReply, "an rsp -3 answer counted as silence")
		require.Less(t, time.Since(start), 500*time.Millisecond, "the request was repeated")
		require.Equal(t, int32(1), asked.Load()-before)
	})
}

// Names that share an address are asked once.
func TestLookupSameAddressOnce(t *testing.T) {
	c := newCloud(t)
	c.lanAnswers.Store(false)
	o := c.opts(t, MethodRelay)
	o.LookupHosts = []string{c.lookup.addr.String(), c.lookup.addr.String()}
	_, err := discover(t, o, uniqueUID())
	require.NoError(t, err)
	require.Equal(t, int32(1), c.lookups.Load())
}

func TestLookupMappedIPv4Literal(t *testing.T) {
	c := newCloud(t)
	mapped := netip.AddrFrom16(c.lookup.addr.Addr().As16())
	o := c.opts(t, MethodRelay)
	o.LookupHosts = []string{netip.AddrPortFrom(mapped, c.lookup.addr.Port()).String()}
	o.setDefaults()
	s, err := newSession(&o)
	require.NoError(t, err)
	t.Cleanup(s.close)

	reg, err := s.getRegistration(context.Background(), uniqueUID(), false)
	require.NoError(t, err)
	require.Equal(t, c.reg.addr, reg.reg)
}

// bc:// without a discovery option is the relay method: punch first, the
// relay as the fallback.
func TestRelayIsDefault(t *testing.T) {
	var o Options
	require.Equal(t, MethodRelay, o.Method)
	m, ok := ParseMethod("")
	require.True(t, ok)
	require.Equal(t, MethodRelay, m)
}

// A slow log sink (one that even reads the connection's stats) does not hold
// up the media while a late offer is reported.
func TestR2CTLateDmapSlowLogger(t *testing.T) {
	c := newCloud(t)
	c.lanAnswers.Store(false)
	c.noDmap.Store(true)
	c.push.Store(2)
	c.pushDelay.Store(int64(800 * time.Millisecond))
	c.pushAddrs.Store(true)
	o := c.opts(t, MethodRelay)
	var l logs
	l.attach(&o)
	var conn atomic.Pointer[Conn]
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	info := o.Log.Infof
	o.Log.Infof = func(f string, a ...any) {
		if strings.Contains(f, "after the registration") {
			entered <- struct{}{}
			<-release
			if cn := conn.Load(); cn != nil {
				_ = cn.Stats()
			}
		}
		info(f, a...)
	}

	cn, err := discover(t, o, uniqueUID())
	require.NoError(t, err)
	conn.Store(cn)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the late offer was not reported")
	}
	works(t, cn, c.relay) // the sink is blocked, media still flows
	close(release)
	require.Eventually(t, func() bool { return l.has("after the registration") }, 2*time.Second, 10*time.Millisecond)
}

// The answer to a registration and to a lookup only counts from the server
// the request went to, whatever the tid.
func TestRepliesOnlyFromTheAskedServer(t *testing.T) {
	imposter := newEndpoint(t).serve(nil)
	reg := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2rC); ok {
			sid := uint32(5)
			imposter.reply(from, d.TID, &R2cCr{Relay: &IpPort{IP: "1.2.3.4", Port: 5}, SID: &sid})
		}
	})
	lookup := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2mQ); ok {
			imposter.reply(from, d.TID, &M2cQr{Rsp: -3})
		}
	})
	o := &Options{ReplyTimeout: 300 * time.Millisecond, ResendWait: 50 * time.Millisecond}
	o.setDefaults()
	s, err := newSession(o)
	require.NoError(t, err)
	t.Cleanup(s.close)

	_, err = s.registerAddress(context.Background(), uniqueUID(), lookupInfo{reg: reg.addr, relay: reg.addr})
	require.ErrorIs(t, err, ErrNoReply)
	_, err = s.lookup(context.Background(), uniqueUID(), lookup.addr)
	require.ErrorIs(t, err, ErrNoReply)
}

// Offers merged with the answer are not reported as late; a new one after
// it is, once.
func TestR2CTWatchStartsAfterTheAnswer(t *testing.T) {
	o := &Options{}
	o.setDefaults()
	var l logs
	l.attach(o)
	s := &session{cid: 7, o: o, subs: map[uint32]chan reply{}, handlers: map[chan reply]struct{}{}}
	reg := netip.MustParseAddrPort("10.0.0.1:58200")
	allowReg(s, reg)
	s.recordPush(&R2cT{SID: 1, Dmap: &IpPort{IP: "1.1.1.1", Port: 1}}, reg) // A, before the answer
	_, seq := s.pushesOf(reg, 1, 0)
	s.watchRegistration(&regResult{reg: reg, sid: 1, dmap: netip.MustParseAddrPort("2.2.2.2:2"), pushSeq: seq}) // answer had B
	time.Sleep(100 * time.Millisecond)
	require.False(t, l.has("after the registration"), "an offer merged with the answer was reported as late")

	s.recordPush(&R2cT{SID: 1, Dmap: &IpPort{IP: "3.3.3.3", Port: 3}}, reg) // C, after
	s.recordPush(&R2cT{SID: 1, Dmap: &IpPort{IP: "4.4.4.4", Port: 4}}, reg)
	require.Eventually(t, func() bool { return l.has("dmap 3.3.3.3:3 via R2C_T after the registration") }, time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.False(t, l.has("4.4.4.4"), "reported more than once")
}

func TestR2CTWatchInstalledWhileReaderPaused(t *testing.T) {
	var o Options
	o.setDefaults()
	offers := make(chan string, 2)
	o.Log.Infof = func(f string, args ...any) { offers <- fmt.Sprintf(f, args...) }
	s := &session{o: &o}
	reg := netip.MustParseAddrPort("192.0.2.1:58200")
	early := &R2cT{SID: 1, Dmap: &IpPort{IP: "192.0.2.10", Port: 5000}}
	late := &R2cT{SID: 1, Dmap: &IpPort{IP: "192.0.2.11", Port: 5001}}

	appended := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	s.afterPushRecord = sync.OnceFunc(func() {
		close(appended)
		<-resume
	})
	go func() {
		allowReg(s, reg)
		s.recordPush(early, reg)
		s.recordPush(late, reg)
	}()
	select {
	case <-appended:
	case <-time.After(time.Second):
		t.Fatal("reader did not record the early offer")
	}

	// Registration sees the early offer but its answer already has a dmap.
	pushes, seq := s.pushesOf(reg, 1, 0)
	require.Equal(t, []*R2cT{early}, pushes)
	s.watchRegistration(&regResult{reg: reg, sid: 1, dmap: netip.MustParseAddrPort("192.0.2.12:5002"), pushSeq: seq})
	release()

	select {
	case offer := <-offers:
		require.Contains(t, offer, "dmap 192.0.2.11:5001 via R2C_T after the registration")
	case <-time.After(time.Second):
		t.Fatal("watch did not report the late offer")
	}
}

// allowReg marks register servers as asked by the session.
func allowReg(s *session, regs ...netip.AddrPort) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.regTargets == nil {
		s.regTargets = map[netip.AddrPort]bool{}
	}
	for _, r := range regs {
		s.regTargets[r] = true
	}
}

// Pushes from an address the session never registered with are not kept.
func TestR2CTOnlyFromAskedRegisterServers(t *testing.T) {
	o := &Options{}
	o.setDefaults()
	s := &session{cid: 7, o: o, subs: map[uint32]chan reply{}, handlers: map[chan reply]struct{}{}}
	reg := netip.MustParseAddrPort("10.0.0.1:58200")
	stranger := netip.MustParseAddrPort("10.0.0.9:58200")
	allowReg(s, reg)
	s.recordPush(&R2cT{SID: 1, Dmap: &IpPort{IP: "1.2.3.4", Port: 5}}, reg)
	// a flood from elsewhere does not push the real one out
	for i := 0; i < 2*maxPushes; i++ {
		s.recordPush(&R2cT{SID: 1, Dmap: &IpPort{IP: "6.6.6.6", Port: 6}}, stranger)
	}
	got, _ := s.pushesOf(reg, 1, 0)
	require.Len(t, got, 1)
}

// The real server set: most lookup servers answer "unknown", one is silent.
// A camera none of them knows is no warning, also on the quick first try.
func TestLookupUnknownWithASilentServer(t *testing.T) {
	unknown := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2mQ); ok {
			e.reply(from, d.TID, &M2cQr{Rsp: -3})
		}
	})
	silent := newEndpoint(t).serve(nil)
	o := Options{Method: MethodRelay, LookupHosts: []string{unknown.addr.String(), silent.addr.String()},
		ReplyTimeout: 400 * time.Millisecond, LookupTimeout: 150 * time.Millisecond, ResendWait: 40 * time.Millisecond,
		BackoffBase: 20 * time.Millisecond, BackoffMax: 50 * time.Millisecond,
		Broadcasts: []netip.AddrPort{newEndpoint(t).serve(nil).addr}, NoCache: true}
	var l logs
	l.attach(&o)
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	_, err := Discover(ctx, uniqueUID(), o)
	require.Error(t, err)
	require.Zero(t, l.warns, "warned: %v", l.lines)
	require.True(t, l.has("1 unknown, 1 without answer"))
}

// Other non-zero rsp codes are not "unknown": the lookup keeps asking.
func TestLookupOtherRspIsNotUnknown(t *testing.T) {
	var asked atomic.Int32
	ep := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2mQ); ok {
			asked.Add(1)
			e.reply(from, d.TID, &M2cQr{Rsp: -1})
		}
	})
	o := &Options{ReplyTimeout: 300 * time.Millisecond, ResendWait: 50 * time.Millisecond}
	o.setDefaults()
	s, err := newSession(o)
	require.NoError(t, err)
	t.Cleanup(s.close)
	_, err = s.lookup(context.Background(), uniqueUID(), ep.addr)
	require.ErrorIs(t, err, ErrNoReply)
	require.NotErrorIs(t, err, ErrUIDUnknown)
	require.Greater(t, asked.Load(), int32(1))
}

// A register server that times out after a lookup answered is a real failure
// (warned, wrapped), not "unknown".
func TestRegisterTimeoutIsNotUnknown(t *testing.T) {
	deadReg := newEndpoint(t).serve(nil)
	good := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2mQ); ok {
			e.reply(from, d.TID, &M2cQr{Reg: ipport(deadReg.addr), Relay: ipport(deadReg.addr)})
		}
	})
	unknown := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2mQ); ok {
			e.reply(from, d.TID, &M2cQr{Rsp: -3})
		}
	})
	o := &Options{LookupHosts: []string{good.addr.String(), unknown.addr.String()},
		ReplyTimeout: 300 * time.Millisecond, ResendWait: 50 * time.Millisecond, NoCache: true}
	o.setDefaults()
	s, err := newSession(o)
	require.NoError(t, err)
	t.Cleanup(s.close)
	_, err = s.getRegistration(context.Background(), uniqueUID(), false)
	require.ErrorIs(t, err, ErrNoReply)
	require.NotErrorIs(t, err, ErrUIDUnknown)
	require.NotContains(t, err.Error(), "%!")
}

// All lookups silent on a full-length retry: a wrapped timeout, readable.
func TestAllSilentRetryKeepsCause(t *testing.T) {
	silent := newEndpoint(t).serve(nil)
	o := &Options{LookupHosts: []string{silent.addr.String()}, ReplyTimeout: 200 * time.Millisecond,
		ResendWait: 50 * time.Millisecond, NoCache: true}
	o.setDefaults()
	s, err := newSession(o)
	require.NoError(t, err)
	t.Cleanup(s.close)
	_, err = s.getRegistration(context.Background(), uniqueUID(), false)
	require.ErrorIs(t, err, ErrNoReply)
	require.ErrorIs(t, err, ErrNoLookupReply)
	require.NotContains(t, err.Error(), "%!")
}

// A lookup answer with addresses but a non-zero rsp is not a success.
func TestLookupAddressesNeedRspZero(t *testing.T) {
	var n atomic.Int32
	ep := newEndpoint(t).serve(func(e *endpoint, d *Discovery, from netip.AddrPort) {
		if _, ok := d.XML.(*C2mQ); ok {
			rsp := int32(-1)
			if n.Add(1) > 2 {
				rsp = 0
			}
			e.reply(from, d.TID, &M2cQr{Reg: &IpPort{IP: "10.0.0.1", Port: 58200}, Relay: &IpPort{IP: "10.0.0.1", Port: 58100}, Rsp: rsp})
		}
	})
	o := &Options{ReplyTimeout: time.Second, ResendWait: 30 * time.Millisecond}
	o.setDefaults()
	s, err := newSession(o)
	require.NoError(t, err)
	t.Cleanup(s.close)
	lk, err := s.lookup(context.Background(), uniqueUID(), ep.addr)
	require.NoError(t, err)
	require.GreaterOrEqual(t, n.Load(), int32(3), "took an answer with rsp -1")
	require.Equal(t, netip.MustParseAddrPort("10.0.0.1:58200"), lk.reg)
}
