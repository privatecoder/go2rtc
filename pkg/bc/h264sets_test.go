package bc

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/livehls"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// bitWriter writes the exp-Golomb fields of synthetic NAL units.
type bitWriter struct {
	b    []byte
	nbit int
}

func (w *bitWriter) bit(v uint32) {
	if w.nbit%8 == 0 {
		w.b = append(w.b, 0)
	}
	if v != 0 {
		w.b[len(w.b)-1] |= 0x80 >> (w.nbit % 8)
	}
	w.nbit++
}

func (w *bitWriter) ue(v uint32) {
	v++
	n := 0
	for x := v; x > 1; x >>= 1 {
		n++
	}
	for i := 0; i < n; i++ {
		w.bit(0)
	}
	for i := n; i >= 0; i-- {
		w.bit(v >> i & 1)
	}
}

// done adds the stop bit and some payload so the unit is not tiny.
func (w *bitWriter) done() []byte {
	w.bit(1)
	return append(w.b, 0xAA, 0x55, 0xAA, 0x55)
}

func testSPS(id uint32, level byte) []byte {
	w := &bitWriter{b: []byte{0x67, 0x42, 0xC0, level}, nbit: 32}
	w.ue(id)
	return w.done()
}

// testPPS is a complete, plain PPS (CAVLC, one slice group, defaults).
func testPPS(id, spsID uint32) []byte {
	return makeTestPPS(id, spsID, false, nil)
}

func makeTestPPS(id, spsID uint32, constrained bool, groups func(*bitWriter)) []byte {
	w := testPPSBody(id, spsID, constrained, groups)
	w.bit(1) // rbsp_stop_one_bit
	return w.b
}

func testPPSBody(id, spsID uint32, constrained bool, groups func(*bitWriter)) *bitWriter {
	w := &bitWriter{b: []byte{0x68}, nbit: 8}
	w.ue(id)
	w.ue(spsID)
	w.bit(0) // entropy_coding_mode_flag
	w.bit(0) // bottom_field_pic_order_in_frame_present_flag
	if groups == nil {
		w.ue(0) // num_slice_groups_minus1
	} else {
		groups(w)
	}
	w.ue(0)  // num_ref_idx_l0_default_active_minus1
	w.ue(0)  // num_ref_idx_l1_default_active_minus1
	w.bit(0) // weighted_pred_flag
	w.bit(0) // weighted_bipred_idc
	w.bit(0)
	w.ue(0)  // pic_init_qp_minus26 (se 0)
	w.ue(0)  // pic_init_qs_minus26
	w.ue(0)  // chroma_qp_index_offset
	w.bit(1) // deblocking_filter_control_present_flag
	if constrained {
		w.bit(1)
	} else {
		w.bit(0)
	} // constrained_intra_pred_flag
	w.bit(0) // redundant_pic_cnt_present_flag
	return w
}

func testSlice(idr bool, ppsID uint32) []byte {
	hdr, typ := byte(0x41), uint32(5) // P
	if idr {
		hdr, typ = 0x65, 7 // I
	}
	w := &bitWriter{b: []byte{hdr}, nbit: 8}
	w.ue(0) // first_mb_in_slice
	w.ue(typ)
	w.ue(ppsID)
	return w.done()
}

func h264Frame(kind MediaKind, nals ...[]byte) *Media {
	return &Media{Kind: kind, Codec: "H264", Data: annexB(nals...)}
}

func TestH264IDs(t *testing.T) {
	id, ok := h264SPSID(testSPS(3, 0x1E))
	require.True(t, ok)
	require.Equal(t, uint32(3), id)

	sets := newH264Sets()
	require.True(t, sets.learn([]nalUnit{{h264.NALUTypePPS, testPPS(17, 3)}}))
	require.Equal(t, map[uint32]uint32{17: 3}, sets.ref)

	id, ok = h264SlicePPS(testSlice(true, 17))
	require.True(t, ok)
	require.Equal(t, uint32(17), id)

	_, ok = h264SPSID([]byte{0x67, 0x42, 0xC0, 0x1E}) // ends before the id
	require.False(t, ok)

	// emulation prevention bytes are not part of the payload
	require.Equal(t, []byte{0, 0, 1, 0, 0}, rbspHead([]byte{0x68, 0, 0, 3, 1, 0, 0}))
}

var testSeq uint64

// uniq makes keys (sources, passwords) unique per test invocation, so -count=N
// does not inherit the process wide state of an earlier run.
func uniq(prefix string) string {
	testSeq++
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), testSeq)
}

func newSetsProducer(t *testing.T) *Producer {
	return &Producer{src: sourceOf(uniq("h264sets/" + t.Name()))}
}

func capture(p *Producer) *[]*rtp.Packet {
	var out []*rtp.Packet
	p.video.Input = func(pkt *rtp.Packet) { out = append(out, pkt) }
	return &out
}

func unitsOf(t *testing.T, pkt *rtp.Packet) [][]byte {
	units, ok := splitAVCC(pkt.Payload, false)
	require.True(t, ok)
	var out [][]byte
	for _, u := range units {
		out = append(out, u.data)
	}
	return out
}

// started is a producer probed on key, with key forwarded like Start does.
func started(t *testing.T, key *Media) (*Producer, *[]*rtp.Packet) {
	p := newSetsProducer(t)
	require.True(t, p.probeVideo(key))
	out := capture(p)
	useful, err := p.handle(key)
	require.NoError(t, err)
	require.True(t, useful)
	return p, out
}

func handleOK(t *testing.T, p *Producer, m *Media, want bool) {
	t.Helper()
	useful, err := p.handle(m)
	require.NoError(t, err)
	require.Equal(t, want, useful)
}

var (
	sps0, sps1 = testSPS(0, 0x1E), testSPS(1, 0x28)
	pps0, pps1 = testPPS(0, 0), testPPS(1, 1)
	pps2       = testPPS(2, 0) // a second PPS of SPS 0
)

// The codec is built from the SPS and PPS the keyframe's first slice uses,
// only that pair (the MP4 and FLV muxers keep one PPS).
func TestH264ProbeUsesReferencedSets(t *testing.T) {
	p := newSetsProducer(t)
	require.True(t, p.probeVideo(h264Frame(KindIframe, sps0, sps1, pps0, pps1, testSlice(true, 1))))
	fmtp := p.video.Codec.FmtpLine
	require.Contains(t, fmtp, "profile-level-id=42c028")
	require.Contains(t, fmtp, "sprop-parameter-sets="+b64(sps1)+","+b64(pps1))
	require.NotContains(t, fmtp, b64(sps0))
	require.NotContains(t, fmtp, b64(pps0))

	q := newSetsProducer(t)
	require.True(t, q.probeVideo(h264Frame(KindIframe, sps0, pps0, pps2, testSlice(true, 2))))
	require.True(t, strings.HasSuffix(q.video.Codec.FmtpLine, b64(sps0)+","+b64(pps2)))

	// a keyframe whose slice uses a PPS it does not carry cannot start
	q = newSetsProducer(t)
	require.False(t, q.probeVideo(h264Frame(KindIframe, sps0, pps0, testSlice(true, 4))))
	require.Nil(t, q.video)

	// nor one whose slices sit on different SPS, or whose PPS names a missing SPS
	q = newSetsProducer(t)
	require.False(t, q.probeVideo(h264Frame(KindIframe, sps0, sps1, pps0, pps1, testSlice(true, 0), testSlice(true, 1))))
	require.False(t, q.probeVideo(h264Frame(KindIframe, sps0, testPPS(3, 2), testSlice(true, 3))))
}

// The MP4 init gets the pair the first picture uses, even when it is not the
// first PPS of the stream.
func TestH264MP4InitHasUsedPPS(t *testing.T) {
	key := swanFrames(t)[0]
	sets := nalsOf(t, key, false)
	realSPS, realPPS := sets[0], sets[1]
	pps1 := testPPS(1, 0)
	idr1 := testSlice(true, 1)

	p := newSetsProducer(t)
	require.True(t, p.probeVideo(h264Frame(KindIframe, realSPS, realPPS, pps1, idr1)))

	var mx mp4.Muxer
	mx.AddTrack(p.video.Codec)
	init, err := mx.GetInit()
	require.NoError(t, err)
	require.True(t, bytes.Contains(init, pps1), "the used PPS is not in the avcC")
	require.True(t, bytes.Contains(init, realSPS))

	// FLV builds its sequence header from the same single SDP pair
	sps, pps := h264.GetParameterSet(p.video.Codec.FmtpLine)
	require.Equal(t, realSPS, sps)
	require.Equal(t, pps1, pps)
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// Keyframes carry the active SPS followed by its validated PPS in ID order.
func TestH264KeyframeRewrite(t *testing.T) {
	p, out := started(t, h264Frame(KindIframe, sps0, sps1, pps0, pps1, pps2, testSlice(true, 0)))
	// pps2 came with the keyframe itself
	require.Equal(t, [][]byte{sps0, pps0, pps2, testSlice(true, 0)}, unitsOf(t, (*out)[0]))

	// A keyframe with only its SPS still gets both known PPSs after the SPS.
	handleOK(t, p, h264Frame(KindIframe, sps0, testSlice(true, 0)), true)
	require.Equal(t, [][]byte{sps0, pps0, pps2, testSlice(true, 0)}, unitsOf(t, (*out)[1]))

	// a bare keyframe on pps2
	sei := []byte{0x06, 0x05, 0x01, 0x80}
	handleOK(t, p, h264Frame(KindIframe, sei, testSlice(true, 2)), true)
	require.Equal(t, [][]byte{sps0, pps0, pps2, sei, testSlice(true, 2)}, unitsOf(t, (*out)[2]))
}

func TestH264UnknownSetHoldsBack(t *testing.T) {
	p, out := started(t, h264Frame(KindIframe, sps0, pps0, testSlice(true, 0)))
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 0)), true)

	// a P frame with a PPS never seen: dropped, and so is everything until a keyframe
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 9)), false)
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 0)), false)
	require.Len(t, *out, 2)

	// a later slice of the picture counts too
	handleOK(t, p, h264Frame(KindIframe, testSlice(true, 0)), true)
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 0), testSlice(false, 7)), false)

	// a P frame that brings a new PPS of SPS 0 in-band and uses it: a viewer
	// that started at the last keyframe could not configure it, held back
	pps9 := testPPS(9, 0)
	handleOK(t, p, h264Frame(KindIframe, testSlice(true, 0)), true)
	handleOK(t, p, h264Frame(KindPframe, pps9, testSlice(false, 9)), false)
	// the next keyframe carries it (it was used), from there on it is fine
	handleOK(t, p, h264Frame(KindIframe, testSlice(true, 0)), true)
	require.Equal(t, [][]byte{sps0, pps0, pps9, testSlice(true, 0)}, unitsOf(t, (*out)[len(*out)-1]))
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 9)), true)

	// sets repeated inside a P frame are dropped from it
	handleOK(t, p, h264Frame(KindPframe, pps9, testSlice(false, 9)), true)
	require.Equal(t, [][]byte{testSlice(false, 9)}, unitsOf(t, (*out)[len(*out)-1]))

	// a P frame on a PPS of another SPS is damaged
	handleOK(t, p, h264Frame(KindIframe, sps1, pps1, testSlice(true, 0)), true)
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 1)), false)
}

// Pictures that cannot be resolved are dropped, not taken for a format change.
func TestH264UnresolvedIsNotFormatChange(t *testing.T) {
	p, _ := started(t, h264Frame(KindIframe, sps0, sps1, pps0, pps1, testSlice(true, 0)))

	// a PPS that names an SPS never received
	handleOK(t, p, h264Frame(KindIframe, testPPS(3, 2), testSlice(true, 3)), false)
	// slices of one keyframe on different known SPS
	handleOK(t, p, h264Frame(KindIframe, testSlice(true, 0), testSlice(true, 1)), false)
	// recovers on the next good keyframe
	handleOK(t, p, h264Frame(KindIframe, testSlice(true, 0)), true)

	// a consistent keyframe on another known SPS is one
	_, err := p.handle(h264Frame(KindIframe, testSlice(true, 1)))
	require.ErrorIs(t, err, ErrFormatChanged)
}

// A viewer that joins at a bare keyframe gets every PPS the following P
// frames use: checked with the HLS segmenter, whose init must hold them.
func TestH264LateViewerThroughSegmenter(t *testing.T) {
	key := swanFrames(t)[0]
	sets := nalsOf(t, key, false) // SPS, PPS, IDR of a real stream (ids 0)
	realSPS, realPPS, idr := sets[0], sets[1], sets[2]
	ppsB := testPPS(1, 0)

	p, out := started(t, h264Frame(KindIframe, realSPS, realPPS, ppsB, idr))
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 1)), true) // PPS 1 in use
	// a viewer attaches here: a keyframe without any sets
	n := len(*out)
	handleOK(t, p, h264Frame(KindIframe, idr), true)
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 1)), true)
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 0)), true)

	drops, inits := segment(t, (*out)[n:])
	require.Empty(t, drops)
	require.Len(t, inits, 1)
	require.True(t, bytes.Contains(inits[0], ppsB), "PPS 1 missing from the init")
	require.True(t, bytes.Contains(inits[0], realPPS))

	// an unused SPS of another size in a keyframe is not passed on, the
	// segmenter would refuse the whole keyframe
	otherSPS := append(testSPS(1, 0x28), 0x11, 0x22, 0x33)
	handleOK(t, p, h264Frame(KindIframe, realSPS, otherSPS, realPPS, idr), true)
	_, err := livehls.PrepareSampleInfo(livehls.CodecH264, (*out)[len(*out)-1].Payload)
	require.NoError(t, err)
	for _, u := range unitsOf(t, (*out)[len(*out)-1]) {
		require.NotEqual(t, otherSPS, u)
	}
}

// A stray incomplete PPS announced in a P frame is neither kept nor put on
// later keyframes: the clean keyframes after it still open HLS generations.
func TestH264StrayPPSDoesNotSpoilKeyframes(t *testing.T) {
	key := swanFrames(t)[0]
	sets := nalsOf(t, key, false)
	realSPS, realPPS, idr := sets[0], sets[1], sets[2]
	broken := []byte{0x68, 0x4A, 0x80} // PPS 1 of SPS 0, body cut off

	p, out := started(t, h264Frame(KindIframe, realSPS, realPPS, idr))
	handleOK(t, p, h264Frame(KindPframe, broken, testSlice(false, 0)), true)
	require.Equal(t, [][]byte{testSlice(false, 0)}, unitsOf(t, (*out)[1]))
	_, known := p.sets.pps[1]
	require.False(t, known)

	n := len(*out)
	handleOK(t, p, h264Frame(KindIframe, realSPS, realPPS, idr), true)
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 0)), true)
	handleOK(t, p, h264Frame(KindIframe, realSPS, realPPS, idr), true)
	drops, inits := segment(t, (*out)[n:])
	require.Empty(t, drops)
	require.Len(t, inits, 1)

	// a slice that needs it does not find it
	handleOK(t, p, h264Frame(KindPframe, testSlice(false, 1)), false)
}

// segment pushes forwarded access units through a fresh HLS segmenter.
func segment(t *testing.T, pkts []*rtp.Packet) (drops []string, inits [][]byte) {
	seg, err := livehls.NewSegmenter(livehls.SegmenterConfig{Codec: livehls.CodecH264, Target: time.Second})
	require.NoError(t, err)
	for i, pkt := range pkts {
		outs, err := seg.Push(pkt.Payload, uint32(i*6000))
		require.NoError(t, err)
		for _, o := range outs {
			switch o := o.(type) {
			case livehls.Dropped:
				drops = append(drops, o.Reason)
			case livehls.NewGeneration:
				inits = append(inits, o.Init)
			}
		}
	}
	return drops, inits
}

func TestH264FormatChange(t *testing.T) {
	start := func(t *testing.T) *Producer {
		// advertised: SPS 0 and PPS 0
		p, _ := started(t, h264Frame(KindIframe, sps0, sps1, pps0, testPPS(1, 0), testSlice(true, 0)))
		return p
	}

	t.Run("SPS in use changes", func(t *testing.T) {
		p := start(t)
		_, err := p.handle(h264Frame(KindIframe, testSPS(0, 0x33), pps0, testSlice(true, 0)))
		require.ErrorIs(t, err, ErrFormatChanged)
	})
	t.Run("advertised PPS changes, used or not", func(t *testing.T) {
		p := start(t)
		changed := makeTestPPS(0, 0, true, nil)
		_, err := p.handle(h264Frame(KindIframe, sps0, changed, testPPS(1, 0), testSlice(true, 1)))
		require.ErrorIs(t, err, ErrFormatChanged)
	})
	t.Run("unused SPS changes", func(t *testing.T) {
		p := start(t)
		handleOK(t, p, h264Frame(KindIframe, sps0, pps0, testSPS(1, 0x33), testSlice(true, 0)), true)
	})
	t.Run("keyframe switches to another SPS", func(t *testing.T) {
		p := start(t)
		_, err := p.handle(h264Frame(KindIframe, sps1, testPPS(5, 1), testSlice(true, 5)))
		require.ErrorIs(t, err, ErrFormatChanged)
	})
	t.Run("PPS that is not advertised changes", func(t *testing.T) {
		// in-band only, so a change is fine, but P frames that use it wait for
		// the keyframe that carries the new content
		p := start(t)
		pps9 := testPPS(9, 0)
		handleOK(t, p, h264Frame(KindIframe, pps9, testSlice(true, 9)), true)
		handleOK(t, p, h264Frame(KindPframe, testSlice(false, 9)), true)
		changed := makeTestPPS(9, 0, true, nil)
		handleOK(t, p, h264Frame(KindPframe, changed, testSlice(false, 9)), false)
		handleOK(t, p, h264Frame(KindIframe, testSlice(true, 9)), true)
		handleOK(t, p, h264Frame(KindPframe, testSlice(false, 9)), true)
	})
}

func TestH264SetsAreOwned(t *testing.T) {
	frame := h264Frame(KindIframe, sps0, pps0, testSlice(true, 0))
	p := newSetsProducer(t)
	require.True(t, p.probeVideo(frame))
	for i := range frame.Data {
		frame.Data[i] = 0
	}
	require.Equal(t, sps0, p.sets.sps[0])
	require.Equal(t, pps0, p.sets.pps[0])
}

// The 96x64 CAVLC fixture has six five-frame GOPs. Its first IDR announces two
// equivalent PPSs. Only P pictures 11 and 21 reference PPS 1.
func TestH264IntermittentPPS(t *testing.T) {
	b, err := os.ReadFile("testdata/intermittent_pps.h264")
	require.NoError(t, err)
	frames := bytes.Split(b, []byte{0, 0, 0, 1, 9, 0xf0})
	require.Len(t, frames, 31)
	p := newSetsProducer(t)
	var packets *[]*rtp.Packet
	var alternate []byte
	var missing []int
	for i, data := range frames[1:] {
		m := &Media{Codec: "H264", Kind: KindPframe, Data: data, PTS: uint64(i) * 100000}
		if i%5 == 0 {
			m.Kind = KindIframe
		}
		if i == 0 {
			require.True(t, p.probeVideo(m))
			alternate = p.sets.pps[1]
			require.NotEmpty(t, alternate)
			packets = capture(p)
		}
		ok, err := p.handle(m)
		require.NoError(t, err)
		if !ok {
			missing = append(missing, i)
		}
	}
	require.Empty(t, missing)
	require.Len(t, *packets, 30)
	// Inspect the init produced from IDR 10 before the segmenter sees picture 11.
	seg, err := livehls.NewSegmenter(livehls.SegmenterConfig{Codec: livehls.CodecH264, Target: time.Second})
	require.NoError(t, err)
	join := (*packets)[10]
	out, err := seg.Push(join.Payload, join.Timestamp)
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.IsType(t, livehls.NewGeneration{}, out[0])
	init := out[0].(livehls.NewGeneration).Init
	// This baseline fixture's avcC contains one SPS followed by two PPSs.
	sps, firstPPS := h264.GetParameterSet(p.video.Codec.FmtpLine)
	record := h264.EncodeConfig(sps, firstPPS)
	record[8+len(sps)] = 2
	record = binary.BigEndian.AppendUint16(record, uint16(len(alternate)))
	record = append(record, alternate...)
	box := binary.BigEndian.AppendUint32(nil, uint32(len(record)+8))
	box = append(box, "avcC"...)
	require.True(t, bytes.Contains(init, append(box, record...)), "expected both PPSs in the IDR's avcC")
	for _, pkt := range (*packets)[11:] {
		out, err = seg.Push(pkt.Payload, pkt.Timestamp)
		require.NoError(t, err)
		for _, event := range out {
			require.IsType(t, livehls.Segment{}, event)
		}
	}
}

func TestH264UnreadablePPSReplacement(t *testing.T) {
	for _, id := range []uint32{0, 2} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			p, out := started(t, h264Frame(KindIframe, sps0, pps0, pps2, testSlice(true, 0)))
			valid := testPPS(id, 0)
			handleOK(t, p, h264Frame(KindPframe, valid[:2], testSlice(false, id)), false)
			handleOK(t, p, h264Frame(KindIframe, testSlice(true, id)), false)
			// A clean IDR on the other PPS may recover, without repeating the stale set.
			other := uint32(2) - id
			handleOK(t, p, h264Frame(KindIframe, testSlice(true, other)), true)
			require.NotContains(t, unitsOf(t, (*out)[len(*out)-1]), valid)
			handleOK(t, p, h264Frame(KindPframe, testSlice(false, id)), false)
			handleOK(t, p, h264Frame(KindPframe, valid, testSlice(false, id)), false)
			handleOK(t, p, h264Frame(KindIframe, testSlice(true, id)), true)
			handleOK(t, p, h264Frame(KindPframe, testSlice(false, id)), true)
		})
	}
	t.Run("truncated SPS reference without a picture", func(t *testing.T) {
		p, _ := started(t, h264Frame(KindIframe, sps0, pps0, testSlice(true, 0)))
		// PPS ID 0 followed by an unterminated SPS ID.
		handleOK(t, p, h264Frame(KindPframe, []byte{0x68, 0x80}), false)
		handleOK(t, p, h264Frame(KindIframe, testSlice(true, 0)), false)
		handleOK(t, p, h264Frame(KindIframe, pps0, testSlice(true, 0)), true)
	})
}

func TestH264PPSScalingExtension(t *testing.T) {
	for _, lists := range []int{8, 12} {
		t.Run(fmt.Sprint(lists), func(t *testing.T) {
			w := testPPSBody(2, 0, false, nil)
			w.bit(1) // transform_8x8_mode_flag
			w.bit(1) // pic_scaling_matrix_present_flag
			for i := range lists {
				if i == 0 {
					w.bit(1)
					w.ue(16) // delta_scale = -8 selects the default list
				} else {
					w.bit(0)
				}
			}
			w.ue(0)  // second_chroma_qp_index_offset
			w.bit(1) // rbsp_stop_one_bit
			sets := newH264Sets()
			require.True(t, sets.learn([]nalUnit{{h264.NALUTypePPS, w.b}}))
			require.Equal(t, w.b, sets.pps[2])
			sps := &bitWriter{b: []byte{0x67, 100, 0, 30}, nbit: 32}
			sps.ue(0)
			sps.ue(3) // 4:4:4 requires 12 scaling-list flags
			require.True(t, sets.learn([]nalUnit{{h264.NALUTypeSPS, sps.done()}}))
			if lists == 8 {
				require.NotContains(t, sets.pps, uint32(2))
			} else {
				require.Equal(t, w.b, sets.pps[2])
				require.True(t, sets.learn([]nalUnit{{h264.NALUTypePPS, w.b[:len(w.b)-1]}}))
				require.NotContains(t, sets.pps, uint32(2))
			}
		})
	}
}

func TestH264FMOPPS(t *testing.T) {
	for mapType := uint32(0); mapType <= 6; mapType++ {
		t.Run(fmt.Sprint(mapType), func(t *testing.T) {
			pps := makeTestPPS(1, 0, false, func(w *bitWriter) {
				w.ue(1) // two groups
				w.ue(mapType)
				switch mapType {
				case 0, 2:
					w.ue(0)
					w.ue(0)
				case 3, 4, 5:
					w.bit(0)
					w.ue(0)
				case 6:
					w.ue(3)
					for _, g := range []uint32{0, 1, 0, 1} {
						w.bit(g)
					}
				}
			})
			p, out := started(t, h264Frame(KindIframe, sps0, pps0, pps, testSlice(true, 1)))
			handleOK(t, p, h264Frame(KindPframe, testSlice(false, 0), testSlice(false, 1)), true)
			require.Contains(t, unitsOf(t, (*out)[0]), pps)
		})
	}
}
