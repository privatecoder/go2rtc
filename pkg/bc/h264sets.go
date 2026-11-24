package bc

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/AlexxIT/go2rtc/pkg/bits"
	"github.com/AlexxIT/go2rtc/pkg/h264"
)

// The probe advertises the first slice's SPS/PPS pair out of band. Each
// keyframe carries that active SPS followed by all of its currently valid PPS
// definitions in ID order, including alternatives unused for several GOPs.
// A rejected PPS redefinition removes the previous bytes from use until the
// camera reannounces that ID. A P picture can use only definitions that were
// delivered on the last keyframe. A changed advertised pair or a resolvable
// keyframe using a different SPS requires a new producer.

const (
	maxSPSID = 31
	maxPPSID = 255
	idBytes  = 32 // the ids are at the start, no need to unescape more
)

// rbspHead is the start of the NAL payload after its 1 byte header, with the
// emulation prevention bytes (00 00 03) removed.
func rbspHead(nal []byte) []byte {
	return rbspBytes(nal, idBytes)
}

func rbspBytes(nal []byte, limit int) []byte {
	out := make([]byte, 0, min(limit, len(nal)-1))
	zeros := 0
	for _, b := range nal[1:] {
		if len(out) == limit {
			break
		}
		if zeros >= 2 && b == 3 {
			zeros = 0
			continue
		}
		if b == 0 {
			zeros++
		} else {
			zeros = 0
		}
		out = append(out, b)
	}
	return out
}

// h264SPSID reads seq_parameter_set_id after profile, constraints and level.
func h264SPSID(sps []byte) (uint32, bool) {
	r := bits.NewReader(rbspHead(sps))
	r.ReadBytes(3)
	id := r.ReadUEGolomb()
	return id, !r.EOF && id <= maxSPSID
}

// h264SlicePPS reads the pic_parameter_set_id of a slice header.
func h264SlicePPS(slice []byte) (uint32, bool) {
	r := bits.NewReader(rbspHead(slice))
	r.ReadUEGolomb() // first_mb_in_slice
	if typ := r.ReadUEGolomb(); typ > 9 {
		return 0, false
	}
	id := r.ReadUEGolomb()
	return id, !r.EOF && id <= maxPPSID
}

// h264Sets are the parameter sets of an H.264 stream by id.
type h264Sets struct {
	sps map[uint32][]byte
	pps map[uint32][]byte
	ref map[uint32]uint32 // PPS id to its SPS id
}

func newH264Sets() *h264Sets {
	return &h264Sets{sps: map[uint32][]byte{}, pps: map[uint32][]byte{}, ref: map[uint32]uint32{}}
}

// learn applies parameter-set announcements in wire order, including
// invalidations. A definition with an unreadable ID makes the AU unusable.
func (s *h264Sets) learn(nals []nalUnit) bool {
	clean := true
	for _, n := range nals {
		switch n.typ {
		case h264.NALUTypeSPS:
			id, ok := h264SPSID(n.data)
			if !ok {
				clean = false
				continue
			}
			if bytes.Equal(s.sps[id], n.data) {
				continue
			}
			s.sps[id] = bytes.Clone(n.data)
			// PPSs can precede their SPS. Its chroma format determines the layout
			// of optional PPS scaling matrices.
			for ppsID, ref := range s.ref {
				if ref == id && !completePPS(s.pps[ppsID], n.data) {
					s.forgetPPS(ppsID)
				}
			}
		case h264.NALUTypePPS:
			r := bits.NewReader(rbspHead(n.data))
			id := r.ReadUEGolomb()
			if r.EOF || id > maxPPSID {
				clean = false
				continue
			}
			if bytes.Equal(s.pps[id], n.data) {
				continue // already validated against the current SPS
			}
			ref := r.ReadUEGolomb()
			if r.EOF || ref > maxSPSID || !completePPS(n.data, s.sps[ref]) {
				s.forgetPPS(id)
				continue
			}
			s.pps[id] = bytes.Clone(n.data)
			s.ref[id] = ref
		}
	}
	return clean
}

// An absent entry represents an unknown or uncertain definition. The separately
// advertised bytes are retained only for the producer's format-change check.
func (s *h264Sets) forgetPPS(id uint32) {
	delete(s.pps, id)
	delete(s.ref, id)
}

// slicePPS are the PPS ids the slices of the access unit use, ok false if a
// slice header cannot be read.
func slicePPS(nals []nalUnit) (ids []uint32, ok bool) {
	for _, n := range nals {
		if n.typ >= 1 && n.typ <= 5 {
			id, ok := h264SlicePPS(n.data)
			if !ok {
				return nil, false
			}
			if !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	return ids, len(ids) > 0
}

// resolve checks that every PPS the slices use is known, and its SPS too, and
// that they all sit on one SPS, which it returns.
func (s *h264Sets) resolve(refs []uint32) (spsID uint32, ok bool) {
	for i, id := range refs {
		if _, ok := s.pps[id]; !ok {
			return 0, false
		}
		ref := s.ref[id]
		if _, ok := s.sps[ref]; !ok {
			return 0, false
		}
		if i == 0 {
			spsID = ref
		} else if ref != spsID {
			return 0, false // slices of one picture on different SPS: damaged
		}
	}
	return spsID, len(refs) > 0
}

// ppsFor are the known PPS ids that refer to the SPS spsID, in order.
func (s *h264Sets) ppsFor(spsID uint32) []uint32 {
	var ids []uint32
	for id, ref := range s.ref {
		if ref == spsID {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// appendNAL appends one NAL unit with its AVCC length prefix.
func appendNAL(out, nal []byte) []byte {
	out = binary.BigEndian.AppendUint32(out, uint32(len(nal)))
	return append(out, nal...)
}
