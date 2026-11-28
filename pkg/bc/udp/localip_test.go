package udp

import (
	"net"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLocalIPv4Toward(t *testing.T) {
	// no route lookup possible or only loopback: the old choice
	require.Equal(t, localIPv4(), localIPv4Toward(netip.AddrPort{}))
	require.Equal(t, localIPv4(), localIPv4Toward(netip.MustParseAddrPort("127.0.0.1:9999")))
	require.Equal(t, localIPv4(), localIPv4Toward(netip.MustParseAddrPort("[::1]:9999")))

	// a routed address is one of this host's own
	ip := localIPv4Toward(netip.MustParseAddrPort("192.0.2.1:9999"))
	if ip == localIPv4() {
		return // no route on this machine, nothing more to check
	}
	addrs, err := net.InterfaceAddrs()
	require.NoError(t, err)
	var own bool
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.Equal(ip.AsSlice()) {
			own = true
		}
	}
	require.True(t, own, "%s is not an interface address", ip)
}

// Routing towards one of this host's own non-loopback addresses picks that
// address, which the first-interface fallback would not do for every one.
func TestLocalIPv4TowardOwnAddress(t *testing.T) {
	addrs, err := net.InterfaceAddrs()
	require.NoError(t, err)
	var checked int
	for _, a := range addrs {
		n, ok := a.(*net.IPNet)
		if !ok || n.IP.IsLoopback() || n.IP.To4() == nil || n.IP.IsLinkLocalUnicast() {
			continue
		}
		ip, _ := netip.AddrFromSlice(n.IP.To4())
		require.Equal(t, ip, localIPv4Toward(netip.AddrPortFrom(ip, 9999)), "route to %s", ip)
		checked++
	}
	if checked == 0 {
		t.Skip("no non-loopback IPv4 on this host")
	}
}
