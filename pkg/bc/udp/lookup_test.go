package udp

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// earlyRetries counts the attempts that gave up on silent lookup servers
// (by their retry warning) and runs onRetry on each.
func earlyRetries(o *Options, onRetry func()) *atomic.Int32 {
	var n atomic.Int32
	warn := o.Log.Warnf
	o.Log.Warnf = func(format string, args ...any) {
		if strings.Contains(fmt.Sprintf(format, args...), ErrNoLookupReply.Error()) {
			n.Add(1)
			if onRetry != nil {
				onRetry()
			}
		}
		warn(format, args...)
	}
	return &n
}

// When no lookup server answers at all, the attempt ends after
// LookupTimeout instead of the full ReplyTimeout and the retry (on a new
// socket) finds the camera.
func TestSilentLookupRetries(t *testing.T) {
	c := newCloud(t)
	c.lookupSilent.Store(true)
	o := c.opts(t, MethodRelay)
	o.ReplyTimeout = 5 * time.Second
	o.LookupTimeout = 300 * time.Millisecond
	retries := earlyRetries(&o, func() { c.lookupSilent.Store(false) })

	start := time.Now()
	conn, err := discover(t, o, uniqueUID())
	require.NoError(t, err)
	require.NotNil(t, conn)
	require.Less(t, time.Since(start), 3*time.Second, "waited for the full reply timeout")
	require.Equal(t, int32(1), retries.Load())
}

// A lookup server that always answers, but later than LookupTimeout: the
// first attempt gives up early, the retry waits the normal ReplyTimeout and
// finds the camera.
func TestSlowLookupFoundOnRetry(t *testing.T) {
	c := newCloud(t)
	c.lookupDelay.Store(int64(600 * time.Millisecond))
	o := c.opts(t, MethodRelay)
	o.ReplyTimeout = 3 * time.Second
	o.LookupTimeout = 300 * time.Millisecond
	retries := earlyRetries(&o, nil)

	conn, err := discover(t, o, uniqueUID())
	require.NoError(t, err)
	require.NotNil(t, conn)
	require.Equal(t, int32(1), retries.Load(), "one early give-up, then the full wait")
}

func TestSilentLookupError(t *testing.T) {
	c := newCloud(t)
	c.lookupSilent.Store(true)
	o := c.opts(t, MethodRelay)
	o.setDefaults()
	o.ReplyTimeout = 5 * time.Second
	o.LookupTimeout = 200 * time.Millisecond
	s, err := newSession(&o)
	require.NoError(t, err)
	t.Cleanup(s.close)

	start := time.Now()
	_, err = s.getRegistration(context.Background(), uniqueUID(), true)
	require.ErrorIs(t, err, ErrNoLookupReply)
	require.Less(t, time.Since(start), time.Second)
}

// A lookup server that answers, only slowly, or a register server that is
// slow after the lookup answered, is not cut off by LookupTimeout.
func TestSlowButAnsweringLookupIsKept(t *testing.T) {
	for name, set := range map[string]func(c *cloud){
		"slow lookup":   func(c *cloud) { c.lookupDelay.Store(int64(150 * time.Millisecond)) }, // within LookupTimeout
		"slow register": func(c *cloud) { c.regDelay.Store(int64(400 * time.Millisecond)) },
	} {
		t.Run(name, func(t *testing.T) {
			c := newCloud(t)
			set(c)
			o := c.opts(t, MethodRelay)
			o.LookupTimeout = 250 * time.Millisecond
			o.setDefaults()
			s, err := newSession(&o)
			require.NoError(t, err)
			t.Cleanup(s.close)
			_, err = s.getRegistration(context.Background(), uniqueUID(), true)
			require.NoError(t, err)
		})
	}
}

// A lookup host name that resolves to this host is skipped; an address
// given literally (tests, a local relay) is kept.
func TestResolveSkipsLoopbackNames(t *testing.T) {
	require.Empty(t, resolve(context.Background(), "localhost:9999"))
	require.Equal(t, []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:9999")},
		resolve(context.Background(), "127.0.0.1:9999"))
}
