package livehls

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the `livehls:` block of the go2rtc config.
//
// Scope: a stream served as live HLS must have exactly one configured source
// with the bc:// scheme (Reolink Baichuan) delivering raw 90 kHz H.264/H.265
// access units. Anything else disables the whole module at startup.
type Config struct {
	Listen      string                 `yaml:"listen"` // empty disables the module
	Allow       []string               `yaml:"allow"`  // IP or CIDR literals; empty allows every peer
	Idle        time.Duration          `yaml:"idle"`
	Target      Seconds                `yaml:"target"` // whole seconds, 1..10
	StartupWait time.Duration          `yaml:"startup_wait"`
	OutageGrace time.Duration          `yaml:"outage_grace"`
	Streams     map[string]AliasConfig `yaml:"streams"`
}

// configError is an error text of this module that never contains a
// configured value; only these are logged verbatim.
type configError string

func (e configError) Error() string { return string(e) }

// safeConfigReason returns what may be logged about a failed decode: the text
// of a module error, otherwise a fixed sentence (the YAML decoder echoes the
// offending value, which may be a URL or a credential).
func safeConfigReason(err error) string {
	var ce configError
	if errors.As(err, &ce) {
		return ce.Error()
	}
	return "the livehls block could not be decoded (check the types of its fields)"
}

// Seconds is an integer number of seconds. Only an integer YAML scalar
// decodes: 1.75 is an error, never silently truncated to 1.
type Seconds int

func (s *Seconds) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode || n.Tag != "!!int" {
		return configError("livehls: target must be an integer number of seconds")
	}
	var v int
	if err := n.Decode(&v); err != nil {
		return configError("livehls: target must be an integer number of seconds")
	}
	*s = Seconds(v)
	return nil
}

// UnmarshalYAML decodes the block on top of the values already in c (the
// defaults) and rejects an effective null for target, idle, startup_wait and
// outage_grace: the decoder would otherwise treat it as "keep the default".
// "Effective" means after the decoder resolved aliases and merge keys, so
// `target: *null`, `<<: *base` carrying a null and nested merges are caught,
// while an explicit valid value overriding an inherited null is accepted.
func (c *Config) UnmarshalYAML(n *yaml.Node) error {
	// the probe is pre-seeded with copies of the current values: a field that is
	// absent keeps its pointer, a null of any origin clears it
	target, idle, wait, grace := c.Target, c.Idle, c.StartupWait, c.OutageGrace
	probe := struct {
		Target      *Seconds       `yaml:"target"`
		Idle        *time.Duration `yaml:"idle"`
		StartupWait *time.Duration `yaml:"startup_wait"`
		OutageGrace *time.Duration `yaml:"outage_grace"`
	}{&target, &idle, &wait, &grace}
	if err := n.Decode(&probe); err != nil {
		return err
	}
	switch {
	case probe.Target == nil:
		return configError("livehls: target must not be null")
	case probe.Idle == nil:
		return configError("livehls: idle must not be null")
	case probe.StartupWait == nil:
		return configError("livehls: startup_wait must not be null")
	case probe.OutageGrace == nil:
		return configError("livehls: outage_grace must not be null")
	}

	type plain Config
	return n.Decode((*plain)(c))
}

// AliasConfig maps a public alias to a configured stream.
type AliasConfig struct {
	Stream string `yaml:"stream"`
	Warm   bool   `yaml:"warm"`
}

// defaultConfig returns the configuration with defaults applied; decoding the
// user's YAML on top keeps explicitly invalid values detectable.
func defaultConfig() Config {
	return Config{
		Idle:        30 * time.Second,
		Target:      1,
		StartupWait: 8 * time.Second,
		OutageGrace: 15 * time.Second,
	}
}

var aliasRe = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// maxTarget is the supported target range: 1..10 whole seconds. The
// segmenter could do more, but the product serves a live preview whose
// window (five entries, three target durations at least) must stay short.
const maxTarget = 10

// validated is a validated configuration with its parsed allowlist.
type validated struct {
	Config
	allow []netip.Prefix
}

// validate checks an enabled configuration as a unit (stream eligibility is
// checked by the constructor, which has the registry). Error texts never
// quote configured values: they may contain a URL or credentials.
func (c Config) validate() (*validated, error) {
	v := &validated{Config: c}

	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		return nil, errors.New("livehls: listen must be a host:port address")
	}
	for i, s := range c.Allow {
		p, err := parseAllow(i, s)
		if err != nil {
			return nil, err
		}
		v.allow = append(v.allow, p)
	}
	if c.Idle <= 0 || c.StartupWait <= 0 || c.OutageGrace <= 0 {
		return nil, errors.New("livehls: idle, startup_wait and outage_grace must be positive")
	}
	if c.Target < 1 || c.Target > maxTarget {
		return nil, fmt.Errorf("livehls: target must be a whole number of seconds between 1 and %d", maxTarget)
	}
	if len(c.Streams) == 0 {
		return nil, errors.New("livehls: no streams configured")
	}
	for name, ac := range c.Streams {
		if !aliasRe.MatchString(name) {
			return nil, errors.New("livehls: an alias name is invalid (letters, digits, _ and - only)")
		}
		if ac.Stream == "" {
			return nil, fmt.Errorf("livehls: alias %q has no stream", name)
		}
	}
	return v, nil
}

// parseAllow parses a literal IP or CIDR. IPv4-mapped IPv6 literals are
// rejected: peers are normalized to plain IPv4, so write the IPv4 form.
func parseAllow(i int, s string) (netip.Prefix, error) {
	if p, err := netip.ParsePrefix(s); err == nil {
		if p.Addr().Is4In6() {
			return netip.Prefix{}, fmt.Errorf("livehls: allow entry %d: use the IPv4 form of a mapped address", i)
		}
		return p.Masked(), nil
	}
	a, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("livehls: allow entry %d is not an IP or CIDR", i)
	}
	if a.Is4In6() {
		return netip.Prefix{}, fmt.Errorf("livehls: allow entry %d: use the IPv4 form of a mapped address", i)
	}
	return netip.PrefixFrom(a, a.BitLen()), nil
}

// peerAllowed matches the socket peer (never a forwarded header) against the
// allowlist. An empty allowlist allows everybody; an unparsable peer is denied.
func (v *validated) peerAllowed(remoteAddr string) bool {
	if len(v.allow) == 0 {
		return true
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	addr = addr.Unmap().WithZone("")
	for _, p := range v.allow {
		if p.Addr().Is4() != addr.Is4() {
			continue
		}
		if p.Contains(addr) {
			return true
		}
	}
	return false
}
