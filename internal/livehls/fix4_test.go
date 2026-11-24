package livehls

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// A BC reconnect delivers a stream with changed in-band parameter sets (same
// parameter set ids): the new source epoch gets a new generation and an init
// built from the new in-band sets, never the old init. No SDP is involved.
func TestReplacementWithChangedInBandSPSGetsNewGenerationAndInit(t *testing.T) {
	fx := loadFixture(t, "h264_high.h264", false)
	var spsA []byte
	for _, n := range fx.nals[0] {
		if n[0]&0x1f == 7 {
			spsA = n
		}
	}
	require.NotNil(t, spsA)
	spsB := append([]byte(nil), spsA...)
	spsB[3]++ // another level: a different, valid SPS with the same ids

	withSPS := func(au [][]byte, sps []byte) []byte {
		var out [][]byte
		for _, n := range au {
			if n[0]&0x1f == 7 {
				n = sps
			}
			out = append(out, n)
		}
		return avccOf(out...)
	}

	cfg := testConfig()
	cfg.Streams["frontdoor"] = AliasConfig{Stream: "frontdoor/main", Warm: true}
	e := newFakeEnv(t, cfg, nil)
	e.hook = func(f *fakeSource) error { f.set(srcReady, h264Codec()); return nil }
	require.NoError(t, e.svc.Start())
	f := e.feeder(fx)

	ts := uint32(90000)
	push := func(i int, sps []byte) {
		f.src.push(f.epoch, withSPS(fx.nals[i%20], sps), ts)
		ts += 4500
	}
	for i := 0; i < 45; i++ {
		push(i, spsA)
	}
	e.waitFor("generation 1", func() bool { return e.snap().Generation == 1 && e.snap().Segments >= 2 })
	init1 := e.get("/frontdoor/tok-1/init.mp4")
	require.Equal(t, 200, init1.code)
	require.True(t, bytes.Contains(init1.body, spsA))

	// the camera reconnects with a changed SPS
	f.epoch = f.src.set(srcReady, h264Codec())
	for i := 50; i < 95; i++ {
		push(i, spsB)
	}
	e.waitFor("generation 2", func() bool { return e.snap().Generation == 2 && e.snap().Segments >= 3 })
	init2 := e.get("/frontdoor/tok-2/init.mp4")
	require.Equal(t, 200, init2.code)
	require.NotEqual(t, init1.body, init2.body)
	require.True(t, bytes.Contains(init2.body, spsB), "the init is built from the new in-band sets")
	require.False(t, bytes.Contains(init2.body, spsA))
	require.Contains(t, string(e.get("/frontdoor.m3u8").body), "#EXT-X-DISCONTINUITY")
}
