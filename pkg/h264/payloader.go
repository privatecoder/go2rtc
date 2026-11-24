package h264

import (
	"bytes"
	"encoding/binary"
)

// Payloader payloads H264 packets
type Payloader struct {
	IsAVC       bool
	pendingSets [][]byte
}

const (
	stapaNALUType  = 24
	fuaNALUType    = 28
	fubNALUType    = 29
	spsNALUType    = 7
	ppsNALUType    = 8
	audNALUType    = 9
	fillerNALUType = 12

	fuaHeaderSize = 2
	//stapaHeaderSize     = 1
	//stapaNALULengthSize = 2

	naluTypeBitmask   = 0x1F
	naluRefIdcBitmask = 0x60
	//fuStartBitmask    = 0x80
	//fuEndBitmask      = 0x40

	outputStapAHeader = 0x78
)

//func annexbNALUStartCode() []byte { return []byte{0x00, 0x00, 0x00, 0x01} }

func EmitNalus(nals []byte, isAVC bool, emit func([]byte)) {
	if !isAVC {
		nextInd := func(nalu []byte, start int) (indStart int, indLen int) {
			zeroCount := 0

			for i, b := range nalu[start:] {
				if b == 0 {
					zeroCount++
					continue
				} else if b == 1 {
					if zeroCount >= 2 {
						return start + i - zeroCount, zeroCount + 1
					}
				}
				zeroCount = 0
			}
			return -1, -1
		}

		nextIndStart, nextIndLen := nextInd(nals, 0)
		if nextIndStart == -1 {
			emit(nals)
		} else {
			for nextIndStart != -1 {
				prevStart := nextIndStart + nextIndLen
				nextIndStart, nextIndLen = nextInd(nals, prevStart)
				if nextIndStart != -1 {
					emit(nals[prevStart:nextIndStart])
				} else {
					// Emit until end of stream, no end indicator found
					emit(nals[prevStart:])
				}
			}
		}
	} else {
		for {
			n := uint32(len(nals))
			if n < 4 {
				break
			}
			end := 4 + binary.BigEndian.Uint32(nals)
			if n < end {
				break
			}
			emit(nals[4:end])
			nals = nals[end:]
		}
	}
}

// Payload fragments a H264 packet across one or more byte arrays
func (p *Payloader) Payload(mtu uint16, payload []byte) [][]byte {
	var payloads [][]byte
	if len(payload) == 0 {
		return payloads
	}

	EmitNalus(payload, p.IsAVC, func(nalu []byte) {
		if len(nalu) == 0 {
			return
		}

		switch nalu[0] & naluTypeBitmask {
		case audNALUType, fillerNALUType:
			return
		case spsNALUType, ppsNALUType:
			// Parameter sets may arrive in an earlier Payload call. Own their bytes.
			p.pendingSets = append(p.pendingSets, bytes.Clone(nalu))
			return
		}

		if len(p.pendingSets) != 0 {
			payloads = p.flushSets(payloads, int(mtu))
		}
		payloads = appendNALPayload(payloads, int(mtu), nalu)
	})
	return payloads
}

// Aggregate when all lengths and data fit a single STAP-A packet. Otherwise
// each set goes through the same single-NAL / FU-A path as the following slice.
func (p *Payloader) flushSets(out [][]byte, mtu int) [][]byte {
	size := 1
	for _, set := range p.pendingSets {
		if len(set) > mtu-size-2 {
			size = mtu + 1
			break
		}
		size += 2 + len(set)
	}
	if size <= mtu {
		stap := make([]byte, 1, size)
		stap[0] = outputStapAHeader
		for _, set := range p.pendingSets {
			stap = binary.BigEndian.AppendUint16(stap, uint16(len(set)))
			stap = append(stap, set...)
		}
		out = append(out, stap)
	} else {
		for _, set := range p.pendingSets {
			out = appendNALPayload(out, mtu, set)
		}
	}
	clear(p.pendingSets)
	p.pendingSets = p.pendingSets[:0]
	return out
}

func appendNALPayload(out [][]byte, mtu int, nal []byte) [][]byte {
	if len(nal) <= mtu {
		return append(out, bytes.Clone(nal))
	}
	capacity := mtu - fuaHeaderSize
	if capacity <= 0 {
		return out
	}
	for start := 1; start < len(nal); {
		end := start + min(capacity, len(nal)-start)
		frag := make([]byte, fuaHeaderSize+end-start)
		frag[0] = nal[0]&naluRefIdcBitmask | fuaNALUType
		frag[1] = nal[0] & naluTypeBitmask
		if start == 1 {
			frag[1] |= 0x80
		}
		if end == len(nal) {
			frag[1] |= 0x40
		}
		copy(frag[fuaHeaderSize:], nal[start:end])
		out = append(out, frag)
		start = end
	}
	return out
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
