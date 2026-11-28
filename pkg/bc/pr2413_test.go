package bc

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// --- audio that stops while video goes on

// audioRun runs a producer of source on a fake camera and pushes video only,
// or video and audio while withAudio returns true. It returns the error of
// Start, or nil if it is still running after d.
func audioRun(t *testing.T, source string, d time.Duration, withAudio func() bool) error {
	var video, adpcm *Media
	for _, m := range swanFrames(t) {
		if m.Kind == KindIframe && video == nil {
			video = m
		}
		if m.Kind == KindADPCM && adpcm == nil {
			adpcm = m
		}
	}
	vframe, aframe := frameBytes(t, video), frameBytes(t, adpcm)

	f := newFakeCamera(t)
	f.stream = swan(t)
	p := newSourceProducer(t, f, source)
	require.NotNil(t, p.audio, "the swan stream has audio")

	errc := make(chan error, 1)
	go func() { errc <- p.Start() }()
	stop := make(chan struct{})
	feederDone := make(chan struct{})
	defer func() {
		close(stop)
		<-feederDone
	}()
	go func() {
		defer close(feederDone)
		for {
			select {
			case <-stop:
				return
			case <-time.After(30 * time.Millisecond):
				f.push(vframe)
				if withAudio() {
					f.push(aframe)
				}
			}
		}
	}()
	select {
	case err := <-errc:
		return err
	case <-time.After(d):
		// Join Start before the test restores its timeout variables.
		_ = p.Stop()
		<-errc
		return nil
	}
}

func never() bool { return false }

func TestAudioStallReconnectsOnce(t *testing.T) {
	setVar(t, &audioStallTimeout, 300*time.Millisecond)
	setVar(t, &idleTimeout, 5*time.Second)

	src := "bc://" + uniq("audiostall")
	err := audioRun(t, src, 1500*time.Millisecond, never)
	require.ErrorContains(t, err, "no audio", "stalled audio must reconnect")

	// the replacement stalls too: no second reconnect within the rearm time
	require.NoError(t, audioRun(t, src, 1500*time.Millisecond, never), "stalled audio reconnected again")
}

// A suppressed stall does not end the watch: audio that comes back and stops
// again after the rearm time reconnects again.
func TestAudioStallRearms(t *testing.T) {
	setVar(t, &audioStallTimeout, 200*time.Millisecond)
	setVar(t, &audioStallRearm, 900*time.Millisecond)
	setVar(t, &idleTimeout, 5*time.Second)
	src := "bc://" + uniq("audiorearm")

	require.ErrorContains(t, audioRun(t, src, time.Second, never), "no audio") // spell 1

	// spell 2 within the rearm time: suppressed; then audio comes back for a
	// while and stops again (spell 3) after the rearm time: reconnect
	start := time.Now()
	withAudio := func() bool {
		e := time.Since(start)
		return e > 400*time.Millisecond && e < 1200*time.Millisecond
	}
	err := audioRun(t, src, 3*time.Second, withAudio)
	require.ErrorContains(t, err, "no audio")
	require.Greater(t, time.Since(start), 1200*time.Millisecond)
}

// Two producers of one source stalling together reconnect once.
func TestAudioStallClaimIsAtomic(t *testing.T) {
	s := sourceOf("bc://" + uniq("claim"))
	var wins int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.claimAudioStall() {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 1, wins)
}

// --- refused logins are not retried every second

func TestLoginCooldown(t *testing.T) {
	setVar(t, &loginBackoff, []time.Duration{400 * time.Millisecond, time.Second})
	setVar(t, &probeVideoTimeout, 100*time.Millisecond)
	f := newMultiFake(t)
	wrong := uniq("wrong")

	bad := "bc://admin:" + wrong + "@" + f.addr() + "?stream=main"
	_, err := Dial(bad)
	require.ErrorIs(t, err, ErrLoginFailed)
	require.Equal(t, 1, f.count(&f.accepts))

	// within the cooldown the camera is not contacted at all
	_, err = Dial(bad)
	require.ErrorIs(t, err, ErrLoginCooldown)
	var cd *LoginCooldownError
	require.True(t, errors.As(err, &cd))
	require.Equal(t, 1, cd.Fails)
	require.Equal(t, 1, f.count(&f.accepts))

	// other credentials of the same camera are tried at once (a fixed config)
	_, err = Dial("bc://admin:" + uniq("other") + "@" + f.addr() + "?stream=main")
	require.ErrorIs(t, err, ErrLoginFailed)
	require.Eventually(t, func() bool { return f.count(&f.accepts) == 2 }, time.Second, 5*time.Millisecond)

	// after the wait it is tried again, and a second refusal waits longer
	time.Sleep(450 * time.Millisecond)
	_, err = Dial(bad)
	require.ErrorIs(t, err, ErrLoginFailed)
	_, err = Dial(bad)
	require.True(t, errors.As(err, &cd))
	require.Equal(t, 2, cd.Fails)
	require.Greater(t, cd.Wait, 500*time.Millisecond)

	// a success clears it (the same key as the refusals: host and port)
	u, _ := url.Parse(bad)
	cfg := Config{Name: u.Hostname(), camera: hostKey(u), Username: "admin", Password: wrong}
	require.ErrorIs(t, loginWait(cfg), ErrLoginCooldown)
	loginResult(cfg, nil)
	require.NoError(t, loginWait(cfg))

	// errors that are not refusals leave the credentials alone
	cfg.Password = uniq("timeout")
	loginResult(cfg, errors.New("bc: login: timeout"))
	require.NoError(t, loginWait(cfg))
}

// Streams starting together with wrong credentials send one wrong password,
// not one each.
func TestLoginBurstIsOneAttempt(t *testing.T) {
	setVar(t, &loginBackoff, []time.Duration{time.Minute})
	f := newMultiFake(t)
	f.loginDelay = 200 * time.Millisecond
	bad := "bc://admin:" + uniq("wrong") + "@" + f.addr()

	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i, s := range []string{"main", "sub", "extern"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = Dial(bad + "?stream=" + s)
		}()
	}
	wg.Wait()

	var refused, cooling int
	for _, err := range errs {
		switch {
		case errors.Is(err, ErrLoginFailed):
			refused++
		case errors.Is(err, ErrLoginCooldown):
			cooling++
		default:
			t.Fatalf("unexpected %v", err)
		}
	}
	require.Equal(t, 1, refused)
	require.Equal(t, 2, cooling)
	require.Equal(t, 1, f.count(&f.refused))
	require.Equal(t, 1, f.count(&f.accepts))
}

// Credentials that logged in are not serialized: streams start in parallel.
func TestVerifiedLoginsAreParallel(t *testing.T) {
	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	cfg := Config{Name: "127.0.0.1", Username: "admin", Password: uniq("pw")}
	done1, err := loginAdmit(cfg)
	require.NoError(t, err)

	// unverified: the second waits for the first
	admitted := make(chan struct{})
	go func() {
		done, err := loginAdmit(cfg)
		require.NoError(t, err)
		done()
		close(admitted)
	}()
	select {
	case <-admitted:
		t.Fatal("a second unverified attempt was admitted at once")
	case <-time.After(100 * time.Millisecond):
	}
	loginResult(cfg, nil)
	done1()
	<-admitted

	// verified: admitted together
	d1, err := loginAdmit(cfg)
	require.NoError(t, err)
	d2, err := loginAdmit(cfg)
	require.NoError(t, err)
	d1()
	d2()
}

// Cameras on different ports of one host are different cameras; the default
// port is the same as none.
func TestKeysIncludePort(t *testing.T) {
	setVar(t, &loginBackoff, []time.Duration{time.Minute})
	a, b := newMultiFake(t), newMultiFake(t)
	wrong := uniq("wrong")
	_, err := Dial("bc://admin:" + wrong + "@" + a.addr())
	require.ErrorIs(t, err, ErrLoginFailed)
	_, err = Dial("bc://admin:" + wrong + "@" + b.addr())
	require.ErrorIs(t, err, ErrLoginFailed, "the other port was not tried")
	require.Equal(t, 1, b.count(&b.accepts))

	v6a, _ := CameraKey("bc://u:p@[2001:db8::1]:9001")
	v6b, _ := CameraKey("bc://u:p@[2001:db8::1:9001]")
	require.NotEqual(t, v6a, v6b)
	v6c, _ := CameraKey("bc://u:p@[2001:db8::1]:9000")
	v6d, _ := CameraKey("bc://u:p@[2001:db8::1]")
	require.Equal(t, v6c, v6d)
	k1, _ := CameraKey("bc://u:p@192.168.1.50:9001")
	k2, _ := CameraKey("bc://u:p@192.168.1.50:9002")
	k3, _ := CameraKey("bc://u:p@192.168.1.50:9000")
	k4, _ := CameraKey("bc://u:p@192.168.1.50")
	require.NotEqual(t, k1, k2)
	require.Equal(t, k3, k4)
}

// --- local_ip and broadcast

func TestParseLocalNet(t *testing.T) {
	q, _ := url.ParseQuery("local_ip=192.168.1.10&broadcast=192.168.1.255, 10.0.0.255")
	ip, bc, err := parseLocalNet(q)
	require.NoError(t, err)
	require.Equal(t, netip.MustParseAddr("192.168.1.10"), ip)
	require.Equal(t, []netip.AddrPort{
		netip.MustParseAddrPort("192.168.1.255:2015"), netip.MustParseAddrPort("192.168.1.255:2018"),
		netip.MustParseAddrPort("10.0.0.255:2015"), netip.MustParseAddrPort("10.0.0.255:2018"),
	}, bc)

	ip, bc, err = parseLocalNet(url.Values{})
	require.NoError(t, err)
	require.False(t, ip.IsValid())
	require.Nil(t, bc)

	for _, s := range []string{"local_ip=::1", "local_ip=nope", "broadcast=192.168.1.255,x", "broadcast=fe80::1"} {
		q, _ := url.ParseQuery(s)
		_, _, err = parseLocalNet(q)
		require.Error(t, err, s)
	}

	_, err = Dial("bc://a:b@95270000ABCDEFGH?local_ip=bad")
	require.ErrorContains(t, err, "local_ip")
}

// --- model and firmware

func TestVersionInfo(t *testing.T) {
	src := "bc://" + uniq("versioncam")
	f := newFakeCamera(t)
	f.stream = swan(t)
	p := newSourceProducer(t, f, src)
	require.Equal(t, 1, f.count(&f.versions))
	require.NotNil(t, p.Device)
	require.Equal(t, "RLC-TEST", p.Device.Model)
	require.Equal(t, "v3.0.0.1_23010100", p.Device.FirmwareVersion)

	b, err := json.Marshal(p)
	require.NoError(t, err)
	require.Contains(t, string(b), `"device":{"name":"Fake","model":"RLC-TEST"`)
	require.Contains(t, string(b), `"format_name":"bc"`)
	require.NotContains(t, string(b), "serial")

	// asked once per camera
	f2 := newFakeCamera(t)
	f2.stream = swan(t)
	p2 := newSourceProducer(t, f2, src+"?stream=sub")
	require.Equal(t, "RLC-TEST", p2.Device.Model)
	require.Equal(t, 0, f2.count(&f2.versions))
}

// Main and sub starting together ask once; a slow answer is shared.
func TestVersionInfoConcurrentStarts(t *testing.T) {
	src := "bc://" + uniq("versionpar")
	f1, f2 := newFakeCamera(t), newFakeCamera(t)
	f1.stream, f2.stream = swan(t), swan(t)
	f1.versionDelay, f2.versionDelay = 300*time.Millisecond, 300*time.Millisecond
	f2.version = versionReject // must never be asked, else it would spoil the cache

	setVar(t, &probeAudioTimeout, 100*time.Millisecond)
	var wg sync.WaitGroup
	ps := make([]*Producer, 2)
	errs := make([]error, 2)
	for i, f := range []*fakeCamera{f1, f2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i == 1 {
				time.Sleep(50 * time.Millisecond) // f1 is first to ask
			}
			conn, err := DialTCP(f.addr())
			if err != nil {
				errs[i] = err
				return
			}
			ps[i], errs[i] = NewProducer(conn, fastConfig(), StreamMain, src+"?stream="+[]string{"main", "sub"}[i])
		}()
	}
	wg.Wait()
	for i := range ps {
		require.NoError(t, errs[i])
		t.Cleanup(func() { ps[i].Stop() })
	}
	require.Equal(t, 1, f1.count(&f1.versions)+f2.count(&f2.versions))
	require.Equal(t, 1, f1.count(&f1.versions))
	require.Equal(t, "RLC-TEST", ps[0].Device.Model)
	require.Equal(t, "RLC-TEST", ps[1].Device.Model)
}

func TestVersionInfoUnsupported(t *testing.T) {
	setVar(t, &versionTimeout, 200*time.Millisecond)
	for name, mode := range map[string]versionMode{"reject": versionReject, "ignore": versionIgnore} {
		t.Run(name, func(t *testing.T) {
			src := "bc://" + uniq("versionless-"+name)
			f := newFakeCamera(t)
			f.version = mode
			f.stream = swan(t)
			start := time.Now()
			p := newSourceProducer(t, f, src)
			require.Nil(t, p.Device)
			require.Less(t, time.Since(start), 2*time.Second)
			require.Equal(t, 1, f.count(&f.versions))

			// not asked again
			f2 := newFakeCamera(t)
			f2.stream = swan(t)
			p2 := newSourceProducer(t, f2, src)
			require.Nil(t, p2.Device)
			require.Equal(t, 0, f2.count(&f2.versions))
		})
	}
}

// The request as neolink sends it: msg 80, the configured channel in the
// header, class 0x6414, no body.
func TestVersionRequestWire(t *testing.T) {
	f := newFakeCamera(t)
	cfg := fastConfig()
	cfg.Channel = 2
	c := dialFake(t, f, cfg)
	_, err := c.Login()
	require.NoError(t, err)
	v, err := c.GetVersion()
	require.NoError(t, err)
	require.Equal(t, "RLC-TEST", v.Model)

	f.mu.Lock()
	req := f.versionReqs[0]
	f.mu.Unlock()
	require.Equal(t, uint32(MsgVersion), req.MsgID)
	require.Equal(t, uint8(2), req.ChannelID)
	require.Equal(t, uint16(ClassModern24), req.Class)
	require.Nil(t, req.Body)
}

// Replies as cameras write them, independent of the Go struct.
func TestVersionReplyXML(t *testing.T) {
	for name, tc := range map[string]struct{ xml, model string }{
		"camera": {`<?xml version="1.0" encoding="UTF-8" ?>
<body>
<VersionInfo version="1.1">
<name>Front</name>
<type>RLC-810A</type>
<serialNumber>00000000000000</serialNumber>
<buildDay>build 23062000</buildDay>
<hardwareVersion>IPC_523128M8MP</hardwareVersion>
<cfgVersion>v3.0.0.0</cfgVersion>
<firmwareVersion>v3.0.0.2356_23062000</firmwareVersion>
<detail>IPC_523128M8MP0000000000000</detail>
</VersionInfo>
</body>`, "RLC-810A"},
		"itemNo": {`<body><VersionInfo version="1.1"><name>NVR</name><itemNo>RLN8-410</itemNo>` +
			`<firmwareVersion>v3.3.0.282_23101100</firmwareVersion></VersionInfo></body>`, "RLN8-410"},
	} {
		t.Run(name, func(t *testing.T) {
			var b Body
			require.NoError(t, xml.Unmarshal([]byte(tc.xml), &b))
			require.NotNil(t, b.VersionInfo)
			v := b.VersionInfo.normalize()
			require.Equal(t, tc.model, v.Model)
			require.NotEmpty(t, v.FirmwareVersion)
			j, err := json.Marshal(v)
			require.NoError(t, err)
			require.NotContains(t, string(j), "0000000000")
		})
	}
}

// Waiters queued behind an attempt go on as soon as its login succeeded, not
// when its stream has started (a silent main stream must not hold the sub).
func TestLoginWaitersWakeAtLogin(t *testing.T) {
	setVar(t, &probeVideoTimeout, 3*time.Second)
	f := newMultiFake(t) // never sends media: the probe of the first waits
	f.loginDelay = 100 * time.Millisecond
	src := "bc://" + fakeUser + ":" + fakePass + "@" + f.addr()
	// fresh credentials: unverified, so attempts are serialized
	loginMu.Lock()
	delete(loginState, loginKey(Config{camera: "127.0.0.1:" + portOf(f.addr()), Username: fakeUser, Password: fakePass}))
	loginMu.Unlock()

	go func() { _, _ = Dial(src + "?stream=main") }()
	time.Sleep(30 * time.Millisecond) // the first holds the trial

	u, _ := url.Parse(src)
	cfg := Config{Name: u.Hostname(), camera: hostKey(u), Username: fakeUser, Password: fakePass}
	start := time.Now()
	done, err := loginAdmit(cfg)
	require.NoError(t, err)
	done()
	require.Less(t, time.Since(start), time.Second, "the waiter waited for the stream probe")
}

func portOf(addr string) string {
	_, p, _ := net.SplitHostPort(addr)
	return p
}
