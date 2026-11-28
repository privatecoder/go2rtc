package core

import (
	"strconv"
	"testing"
)

// The input is an existing packet, as it is on a producer's read path.
// Children inspect its payload synchronously, without channels or I/O.
func BenchmarkReceiverInput(b *testing.B) {
	for _, count := range []int{0, 1, 4} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			r := NewReceiver(nil, &Codec{Name: CodecH264})
			seen := make([]int, count)
			for i := range count {
				r.AppendChild(&Node{Input: func(p *Packet) { seen[i] += len(p.Payload) }})
			}
			p := &Packet{Payload: make([]byte, 1200)}
			b.ReportAllocs()
			for b.Loop() {
				r.Input(p)
			}
			for _, total := range seen {
				if total != b.N*len(p.Payload) {
					b.Fatalf("child received %d bytes, want %d", total, b.N*len(p.Payload))
				}
			}
		})
	}
}
