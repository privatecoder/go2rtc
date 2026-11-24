package livehls

import (
	"encoding/binary"
	"math"
)

// box assembles an ISO BMFF box: size, type, payload parts.
// Callers keep payloads far below 4 GiB (BuildInit caps the config record,
// BuildFragment preflights sizes); exceeding it is a programming error.
func box(typ string, parts ...[]byte) []byte {
	n := 8
	for _, p := range parts {
		n += len(p)
	}
	if uint64(n) > math.MaxUint32 {
		panic("livehls: box exceeds 32-bit size")
	}
	b := make([]byte, 8, n)
	binary.BigEndian.PutUint32(b, uint32(n))
	copy(b[4:], typ)
	for _, p := range parts {
		b = append(b, p...)
	}
	return b
}

func u16(v uint16) []byte { return binary.BigEndian.AppendUint16(nil, v) }
func u32(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }
func u64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

func zeros(n int) []byte { return make([]byte, n) }

func cat(parts ...[]byte) []byte {
	var b []byte
	for _, p := range parts {
		b = append(b, p...)
	}
	return b
}

var unityMatrix = cat(u32(0x00010000), zeros(12), u32(0x00010000), zeros(12), u32(0x40000000))
