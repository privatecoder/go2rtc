// Package bc is a client for the Reolink Baichuan protocol.
package bc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/bc/udp"
	"github.com/AlexxIT/go2rtc/pkg/core"
)

var reUID = regexp.MustCompile(`^[0-9A-Z]{10,}$`)

// discoveryTimeout bounds finding a camera by UID.
const discoveryTimeout = 30 * time.Second

// Dial opens a bc:// source:
//
//	bc://user:pass@192.168.1.20[:9000]?channel=0&stream=main|sub|extern&encryption=aes|bc|none
//	bc://user:pass@95270000ABCDEFGH?stream=sub&discovery=local|remote|map|relay&addr=192.168.1.20
//	  &local_ip=192.168.1.10&broadcast=192.168.1.255,192.168.2.255
//
// backchannel=0 (also false, no, off) on a source turns two-way audio off for
// it: no talk query, no microphone media. It is not part of the shared
// connection key, so with sharedtcp=1 one stream can opt out while another
// of the same camera offers talk (they share the camera's one talk slot).
//
// local_ip is the address reported to Reolink's register server (default: the
// local IPv4 the system routes towards it), broadcast replaces the interface
// broadcast addresses the LAN discovery asks (ports 2015 and 2018).
//
// A host that is a bare UID (10 or more capital letters and digits, no port)
// is a camera reached over Reolink's P2P service instead of a TCP address.
func Dial(rawURL string) (core.Producer, error) {
	return dial(rawURL, nil)
}

// dial is Dial with a hook to change the discovery options, for tests.
func dial(rawURL string, tune func(*udp.Options)) (core.Producer, error) {
	if u, err := url.Parse(rawURL); err == nil && queryFlag(rawURL, "sharedtcp") && isTCPSource(u) {
		u, cfg, kind, err := parseSource(rawURL)
		if err != nil {
			return nil, err
		}
		withRefetch(rawURL, &cfg)
		prod, err := dialShared(rawURL, u, kind, cfg)
		if err != nil {
			giveBack(rawURL, cfg)
			return nil, err
		}
		prod.Protocol = "tcp"
		return prod, nil
	}

	conn, cfg, kind, protocol, done, err := connect(rawURL, tune)
	if err != nil {
		return nil, err
	}
	withRefetch(rawURL, &cfg)

	prod, err := NewProducer(conn, cfg, kind, rawURL)
	done() // NewProducer recorded the login result
	if err != nil {
		giveBack(rawURL, cfg)
		return nil, err
	}
	prod.Protocol = protocol
	return prod, nil
}

// withRefetch sets up the per stream refetch settings of a source with
// refetch=1: remember frames, and resume from the camera's buffer after a
// connection that broke off.
func withRefetch(rawURL string, cfg *Config) {
	if !queryFlag(rawURL, "refetch") {
		return
	}
	cfg.refetch = true
	h := sourceOf(rawURL).handoff.take()
	if n := preRecord(h); n > 0 {
		cfg.PreRecord, cfg.resume = n, h
		cfg.StreamBuffer = refetchBuffer // the buffer bursts in faster than real time
	}
}

// giveBack returns an unused handover after a failed dial.
func giveBack(rawURL string, cfg Config) {
	if cfg.resume != nil && !cfg.resume.tried.Load() {
		sourceOf(rawURL).handoff.restore(cfg.resume)
	}
}

// parseSource reads the stream, encryption, channel and credentials of a
// bc:// source.
func parseSource(rawURL string) (u *url.URL, cfg Config, kind StreamKind, err error) {
	if u, err = url.Parse(rawURL); err != nil {
		return nil, cfg, 0, err
	}
	query := u.Query()

	kind, ok := ParseStreamKind(query.Get("stream"))
	if !ok {
		return nil, cfg, 0, errors.New("bc: unknown stream " + query.Get("stream") + ", use main, sub or extern")
	}
	enc, ok := ParseMaxEncryption(query.Get("encryption"))
	if !ok {
		return nil, cfg, 0, errors.New("bc: unknown encryption " + query.Get("encryption") + ", use aes, bc or none")
	}
	var channel uint8
	if s := query.Get("channel"); s != "" {
		channel = core.ParseByte(s)
	}
	password, _ := u.User.Password()
	cfg = Config{Username: u.User.Username(), Password: password, Channel: channel, Encryption: enc, Name: u.Hostname(), camera: hostKey(u)}
	cfg.noBackchannel = queryOff(query.Get("backchannel"))
	return u, cfg, kind, nil
}

// connect parses a bc:// source and opens the transport to the camera (TCP, or
// P2P discovery for a UID), protocol is "tcp" or "udp". Nothing is sent yet.
// The caller logs in, records the result (loginResult) and then calls done;
// on error done was called already.
func connect(rawURL string, tune func(*udp.Options)) (conn io.ReadWriteCloser, cfg Config, kind StreamKind, protocol string, done func(), err error) {
	done = func() {}
	defer func() {
		if err != nil {
			done()
		}
	}()

	u, cfg, kind, err := parseSource(rawURL)
	if err != nil {
		return nil, cfg, 0, "", done, err
	}
	query := u.Query()

	if done, err = loginAdmit(cfg); err != nil {
		done = func() {}
		return nil, cfg, 0, "", done, err
	}

	if u.Port() == "" && reUID.MatchString(u.Hostname()) {
		method, ok := udp.ParseMethod(query.Get("discovery"))
		if !ok {
			return nil, cfg, 0, "", done, errors.New("bc: unknown discovery " + query.Get("discovery") + ", use local, remote, map or relay")
		}

		opts := udp.Options{
			Method: method,
			Addr:   query.Get("addr"),
			Region: query.Get("region"),
			Log:    Log.Prefix(u.Hostname()),
		}
		if opts.LocalIP, opts.Broadcasts, err = parseLocalNet(query); err != nil {
			return nil, cfg, 0, "", done, err
		}
		if tune != nil {
			tune(&opts)
		}

		ctx, cancel := context.WithTimeout(context.Background(), discoveryTimeout)
		defer cancel()

		conn, err := udp.Discover(ctx, u.Hostname(), opts)
		if err != nil {
			var cd *udp.CooldownError
			if errors.As(err, &cd) {
				return nil, cfg, 0, "", done, fmt.Errorf("bc: waiting for P2P cooldown, retry in %ds", int(cd.Wait.Round(time.Second)/time.Second))
			}
			return nil, cfg, 0, "", done, err
		}
		return conn, cfg, kind, "udp", done, nil
	}

	tcp, err := DialTCP(u.Host)
	if err != nil {
		return nil, cfg, 0, "", done, err
	}
	return tcp, cfg, kind, "tcp", done, nil
}

// parseLocalNet reads the local_ip and broadcast options of a UID source.
func parseLocalNet(query url.Values) (local netip.Addr, bcast []netip.AddrPort, err error) {
	if s := query.Get("local_ip"); s != "" {
		if local, err = netip.ParseAddr(s); err != nil || !local.Is4() {
			return netip.Addr{}, nil, errors.New("bc: local_ip " + s + " is not an IPv4 address")
		}
	}
	if s := query.Get("broadcast"); s != "" {
		for _, f := range strings.Split(s, ",") {
			ip, err := netip.ParseAddr(strings.TrimSpace(f))
			if err != nil || !ip.Is4() {
				return netip.Addr{}, nil, errors.New("bc: broadcast " + f + " is not an IPv4 address")
			}
			bcast = append(bcast, netip.AddrPortFrom(ip, 2015), netip.AddrPortFrom(ip, 2018))
		}
	}
	return local, bcast, nil
}

// queryFlag reports whether the URL option name is 1 or true.
func queryFlag(rawURL, name string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	switch strings.ToLower(u.Query().Get(name)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

// queryOff reports whether an on-by-default option value turns it off.
func queryOff(v string) bool {
	switch strings.ToLower(v) {
	case "0", "false", "no", "off":
		return true
	}
	return false
}
