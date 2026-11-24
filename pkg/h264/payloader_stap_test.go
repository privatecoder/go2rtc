package h264

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func avccOf(nals ...[]byte) []byte {
	var b []byte
	for _, n := range nals {
		b = binary.BigEndian.AppendUint32(b, uint32(len(n)))
		b = append(b, n...)
	}
	return b
}

// Parameter sets that do not fit one STAP-A packet are sent one by one, in
// order, instead of being dropped.
func TestPayloaderOversizedSTAPA(t *testing.T) {
	sps := append([]byte{0x67, 0x42, 0xC0, 0x1E}, make([]byte, 20)...)
	var nals [][]byte
	nals = append(nals, sps)
	for i := 0; i < 8; i++ {
		pps := append([]byte{0x68, byte(i)}, make([]byte, 30)...)
		nals = append(nals, pps)
	}
	idr := append([]byte{0x65}, make([]byte, 100)...)
	nals = append(nals, idr)

	const mtu = 200 // the sets need about 300 bytes together
	p := &Payloader{IsAVC: true}
	out := p.Payload(mtu, avccOf(nals...))
	require.Len(t, out, len(nals))
	for i, n := range nals {
		require.Equal(t, n, out[i], "packet %d", i)
	}

	// they still go in one STAP-A when they fit
	p = &Payloader{IsAVC: true}
	out = p.Payload(1200, avccOf(nals...))
	require.Len(t, out, 2)
	require.Equal(t, byte(24), out[0][0]&0x1F)
}

func TestPayloaderFragmentsLargeParameterSet(t *testing.T) {
	const mtu = 120
	for _, header := range []byte{0x67, 0x68} {
		for _, size := range []int{mtu + 1, 66000} {
			t.Run(fmt.Sprintf("%x/%d", header, size), func(t *testing.T) {
				large := append([]byte{header}, bytes.Repeat([]byte{0x55}, size-1)...)
				small, idr := []byte{0x68, 0x80}, []byte{0x65, 0x80}
				p := Payloader{IsAVC: true}
				pkts := p.Payload(mtu, avccOf(small, large, small, idr))
				require.GreaterOrEqual(t, len(pkts), 5)
				require.Equal(t, small, pkts[0])
				require.Equal(t, [][]byte{small, idr}, pkts[len(pkts)-2:])
				fragments := pkts[1 : len(pkts)-2]
				rebuilt := []byte{header}
				for i, pkt := range fragments {
					require.LessOrEqual(t, len(pkt), mtu)
					require.Greater(t, len(pkt), 2)
					require.Equal(t, header&0x60|28, pkt[0])
					require.Equal(t, header&31, pkt[1]&31)
					require.Equal(t, i == 0, pkt[1]&0x80 != 0)
					require.Equal(t, i == len(fragments)-1, pkt[1]&0x40 != 0)
					rebuilt = append(rebuilt, pkt[2:]...)
				}
				require.Equal(t, large, rebuilt)
			})
		}
	}
}
