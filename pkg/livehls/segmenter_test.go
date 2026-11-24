package livehls

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type frame struct {
	au []byte
	ts uint32
}

// keyNon returns a key AU (with parameter sets) and a non-key AU of a fixture.
func keyNon(t *testing.T, f fixture) (key, non []byte) {
	t.Helper()
	aus := loadAUs(t, f.codec, f.name)
	return aus[0], aus[1]
}

// gopFrames builds n frames with a key frame every gop frames; timestamps wrap at 2^32.
func gopFrames(key, non []byte, gop, n int, start, step uint32) []frame {
	var out []frame
	for i := 0; i < n; i++ {
		au := non
		if i%gop == 0 {
			au = key
		}
		out = append(out, frame{au, start + uint32(i)*step})
	}
	return out
}

// mustSegmenter builds a Segmenter for fixed, valid test configurations.
func mustSegmenter(cfg SegmenterConfig) *Segmenter {
	s, err := NewSegmenter(cfg)
	if err != nil {
		panic(err)
	}
	return s
}

func newSeg(codec Codec) *Segmenter {
	return mustSegmenter(SegmenterConfig{Codec: codec, Target: time.Second, Timescale: 90000})
}

// feed pushes healthy frames and returns all outputs; an unexpected Push error
// fails the test (damaged-input cases push and assert errors themselves).
func feed(t *testing.T, s *Segmenter, frames []frame) []Output {
	t.Helper()
	var all []Output
	for i, f := range frames {
		outs, err := s.Push(f.au, f.ts)
		if err != nil {
			t.Fatalf("unexpected Push error at frame %d: %v", i, err)
		}
		all = append(all, outs...)
	}
	return all
}

func segments(outs []Output) (segs []Segment) {
	for _, o := range outs {
		if s, ok := o.(Segment); ok {
			segs = append(segs, s)
		}
	}
	return
}

func count[T Output](outs []Output) (n int) {
	for _, o := range outs {
		if _, ok := o.(T); ok {
			n++
		}
	}
	return
}

// parseFrag reads mfhd sequence, tfdt and trun sample durations of a fragment.
func parseFrag(t *testing.T, data []byte) (seq uint32, dts uint64, durs []uint32) {
	t.Helper()
	top := childBoxes(t, data, 0, len(data))
	moof := top[0]
	mfhd := findBox(t, data, moof, "mfhd")
	seq = binary.BigEndian.Uint32(data[mfhd.start+12:])
	traf := findBox(t, data, moof, "traf")
	tfdt := findBox(t, data, traf, "tfdt")
	dts = binary.BigEndian.Uint64(data[tfdt.start+12:])
	trun := findBox(t, data, traf, "trun")
	n := int(binary.BigEndian.Uint32(data[trun.start+12:]))
	for i := 0; i < n; i++ {
		durs = append(durs, binary.BigEndian.Uint32(data[trun.start+20+12*i:]))
	}
	return
}

func TestSegmenterCuts(t *testing.T) {
	for _, f := range []fixture{fixtures[0], fixtures[2]} {
		key, non := keyNon(t, f)
		for _, tc := range []struct {
			name  string
			gop   int
			start uint32
		}{
			{"gop10", 10, 1000},
			{"gop20", 20, 777},
			{"gop10 wrap", 10, 0xFFFFFFFF - 4500*25},
			{"gop20 wrap", 20, 0xFFFFFFFF - 4500*35},
		} {
			t.Run(f.name+"/"+tc.name, func(t *testing.T) {
				s := newSeg(f.codec)
				outs := feed(t, s, gopFrames(key, non, tc.gop, 61, tc.start, 4500))
				if n := count[NewGeneration](outs); n != 1 {
					t.Fatalf("generations %d", n)
				}
				ng := outs[0].(NewGeneration)
				if ng.Gen != 1 || len(ng.Init) == 0 || ng.Width != 322 || ng.Height != 242 {
					t.Errorf("%+v", ng)
				}
				segs := segments(outs)
				if len(segs) != 3 || count[Dropped](outs) != 0 {
					t.Fatalf("segments %d dropped %d", len(segs), count[Dropped](outs))
				}
				for i, sg := range segs {
					if sg.Gen != 1 || sg.Seq != uint32(i+1) || sg.Samples != 20 || sg.DurationTicks != 90000 || sg.Duration != time.Second {
						t.Errorf("segment %d: %+v", i, sg)
					}
					seq, dts, durs := parseFrag(t, sg.Data)
					if seq != sg.Seq || dts != uint64(i)*90000 || len(durs) != 20 {
						t.Errorf("segment %d: seq %d dts %d n %d", i, seq, dts, len(durs))
					}
					for _, d := range durs {
						if d != 4500 {
							t.Fatalf("segment %d: stretched sample %d", i, d)
						}
					}
				}
			})
		}
	}
}

func TestSegmenterJitterSumsToSampleDurations(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	frames := gopFrames(key, non, 10, 61, 5000, 4500)
	for i := range frames {
		if i > 0 {
			frames[i].ts += uint32(int32(i*7%21 - 10)) // ±10 ticks of jitter
		}
	}
	s := newSeg(CodecHEVC)
	outs := feed(t, s, frames)
	segs := segments(outs)
	if len(segs) == 0 {
		t.Fatal("no segments")
	}
	w := mustWindow(WindowConfig{Alias: "a", Token: "t", Target: 1, Entries: 10})
	var total uint64
	n := 0
	for _, sg := range segs {
		total += sg.DurationTicks
		n += sg.Samples
		_, _, durs := parseFrag(t, sg.Data)
		var sum uint64
		for _, d := range durs {
			sum += uint64(d)
		}
		if sum != sg.DurationTicks {
			t.Errorf("seq %d: samples sum %d != duration %d", sg.Seq, sum, sg.DurationTicks)
		}
	}
	// all closed segments cover first AU .. start of the pending keyframe
	last := n // index of the first AU of the open segment
	if want := uint64(frames[last].ts - frames[0].ts); total != want {
		t.Errorf("total %d, want %d", total, want)
	}
	now := time.Unix(100, 0)
	for _, o := range outs {
		w.Apply(o, now)
	}
	pl, ok := w.Playlist(now)
	if !ok {
		t.Fatal("no playlist")
	}
	var extinf float64
	for _, l := range strings.Split(string(pl), "\n") {
		if strings.HasPrefix(l, "#EXTINF:") {
			var v float64
			fmt.Sscanf(strings.TrimSuffix(strings.TrimPrefix(l, "#EXTINF:"), ","), "%f", &v)
			extinf += v
		}
	}
	if d := extinf - float64(total)/90000; d > 1e-5 || d < -1e-5 {
		t.Errorf("EXTINF sum %f vs %f", extinf, float64(total)/90000)
	}
}

func TestSegmenterGOPEnvelope(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	// 2.5 s and 1.5 s GOPs exceed Target=1s (rounded 3 / 2): dropped, nothing published
	for _, gop := range []int{50, 30} {
		s := newSeg(CodecHEVC)
		outs := feed(t, s, gopFrames(key, non, gop, gop*2+1, 0, 4500))
		if len(segments(outs)) != 0 {
			t.Errorf("gop %d: segment published", gop)
		}
		// each over-target GOP ends its generation: the keyframe that exposes it starts a new one
		if count[Dropped](outs) != 2 || count[NewGeneration](outs) != 3 {
			t.Errorf("gop %d: outs %v", gop, outs)
		}
		for _, o := range outs {
			if d, ok := o.(Dropped); ok && d.Reason != "gop exceeds target" {
				t.Errorf("gop %d: reason %q", gop, d.Reason)
			}
		}
		w := mustWindow(WindowConfig{Alias: "a", Token: "t", Target: 1})
		for _, o := range outs {
			w.Apply(o, time.Unix(0, 0))
		}
		if _, ok := w.Playlist(time.Unix(0, 0)); ok {
			t.Errorf("gop %d: playlist published", gop)
		}
	}
	// 1.25 s rounds to 1 -> allowed
	s := newSeg(CodecHEVC)
	outs := feed(t, s, gopFrames(key, non, 25, 51, 0, 4500))
	segs := segments(outs)
	if len(segs) != 2 || segs[0].DurationTicks != 112500 {
		t.Errorf("gop 25: %+v", segs)
	}
}

// dupAt repeats the previous timestamp at frame `at` and shifts the following
// frames back by one step, so only that one frame is faulty.
func dupAt(f []frame, at int) {
	f[at].ts = f[at-1].ts
	for i := at + 1; i < len(f); i++ {
		f[i].ts -= 4500
	}
}

func TestSegmenterTimingFaults(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	for _, tc := range []struct {
		name   string
		at     int // frame index with the fault
		mutate func(frames []frame, at int)
		isKey  bool
	}{
		{"duplicate", 25, dupAt, false},
		{"backwards", 25, func(f []frame, at int) {
			for i := at; i < len(f); i++ {
				f[i].ts -= 4500 * 5
			}
		}, false},
		{"gap", 25, func(f []frame, at int) {
			for i := at; i < len(f); i++ {
				f[i].ts += 90000 * 10
			}
		}, false},
		{"duplicate on key", 30, dupAt, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frames := gopFrames(key, non, 10, 90, 100, 4500)
			tc.mutate(frames, tc.at)
			s := newSeg(CodecHEVC)
			var all []Output
			var atFault []Output
			for i, f := range frames {
				outs, _ := s.Push(f.au, f.ts)
				if i == tc.at {
					atFault = outs
				}
				all = append(all, outs...)
			}
			if len(atFault) == 0 || atFault[0].(Dropped).Reason == "" {
				t.Fatalf("no Dropped at fault: %v", atFault)
			}
			if tc.isKey {
				// a key frame with the fault starts the new generation immediately
				if len(atFault) != 2 || atFault[1].(NewGeneration).Gen != 2 {
					t.Errorf("at fault: %v", atFault)
				}
			}
			if n := count[NewGeneration](all); n < 2 {
				t.Fatalf("generations %d", n)
			}
			gen := uint64(0)
			first := map[uint64]bool{}
			for _, o := range all {
				switch v := o.(type) {
				case NewGeneration:
					gen = v.Gen
				case Segment:
					_, dts, durs := parseFrag(t, v.Data)
					if !first[v.Gen] {
						first[v.Gen] = true
						if dts != 0 {
							t.Errorf("gen %d first dts %d", v.Gen, dts)
						}
					}
					for _, d := range durs {
						if d != 4500 {
							t.Fatalf("stretched sample %d in gen %d", d, v.Gen)
						}
					}
				}
			}
			if gen < 2 || !first[2] {
				t.Errorf("no segment in second generation (gen=%d)", gen)
			}
		})
	}
}

func TestSegmenterWaitsForKeyAndIgnoresCRA(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	s := newSeg(CodecHEVC)
	if outs, err := s.Push(non, 1); len(outs) != 0 || err != nil {
		t.Errorf("non-key before key: %v %v", outs, err)
	}
	cra := avcc(mkHEVCSlice(21, 0, true))
	if outs, err := s.Push(cra, 2); len(outs) != 0 || err != nil {
		t.Errorf("CRA started something: %v %v", outs, err)
	}
	outs, err := s.Push(key, 3)
	if err != nil || len(outs) != 1 || outs[0].(NewGeneration).Gen != 1 {
		t.Errorf("key: %v %v", outs, err)
	}
	// CRA inside a generation is not a cut point
	for i := 0; i < 40; i++ {
		au := non
		if i == 25 {
			au = cra
		}
		o, _ := s.Push(au, 3+uint32(i+1)*4500)
		if len(o) != 0 {
			t.Fatalf("CRA/non-key produced %v at %d", o, i)
		}
	}
}

func TestSegmenterParamChangeNewGeneration(t *testing.T) {
	keyA, nonA := keyNon(t, fixtures[0])
	keyB, nonB := keyNon(t, fixtures[1]) // Main 10: different parameter sets
	var frames []frame
	for i := 0; i < 101; i++ {
		fr := frame{ts: 1000 + uint32(i)*4500}
		switch {
		case i < 40 && i%20 == 0:
			fr.au = keyA
		case i < 40:
			fr.au = nonA
		case i%20 == 0:
			fr.au = keyB
		default:
			fr.au = nonB
		}
		frames = append(frames, fr)
	}
	s := newSeg(CodecHEVC)
	w := mustWindow(WindowConfig{Alias: "frontdoor", Token: "tok", Target: 1})
	clock := time.Unix(1000, 0)
	var outs []Output
	for _, fr := range frames {
		o, _ := s.Push(fr.au, fr.ts)
		for _, x := range o {
			clock = clock.Add(time.Second)
			w.Apply(x, clock)
		}
		outs = append(outs, o...)
	}
	if count[NewGeneration](outs) != 2 || count[Dropped](outs) != 1 {
		t.Fatalf("generations %d dropped %d", count[NewGeneration](outs), count[Dropped](outs))
	}
	var inits [][]byte
	for _, o := range outs {
		if g, ok := o.(NewGeneration); ok {
			inits = append(inits, g.Init)
		}
	}
	if bytes.Equal(inits[0], inits[1]) {
		t.Error("init did not change")
	}
	segs := segments(outs)
	if len(segs) != 4 || segs[0].Gen != 1 || segs[1].Gen != 2 {
		t.Fatalf("segments: %+v", segs)
	}
	if segs[1].Seq != 2 || segs[2].Seq != 3 { // mfhd sequence keeps increasing across generations
		t.Errorf("seq %d %d", segs[1].Seq, segs[2].Seq)
	}
	_, dts, _ := parseFrag(t, segs[1].Data)
	if dts != 0 {
		t.Errorf("gen 2 starts at dts %d", dts)
	}
	pl, _ := w.Playlist(clock)
	want := "#EXT-X-DISCONTINUITY\n#EXT-X-MAP:URI=\"frontdoor/tok-2/init.mp4\"\n"
	if !strings.Contains(string(pl), want) || !strings.Contains(string(pl), "#EXT-X-MAP:URI=\"frontdoor/tok-1/init.mp4\"\n") {
		t.Errorf("playlist:\n%s", pl)
	}
	if !strings.Contains(string(pl), "#EXT-X-MEDIA-SEQUENCE:0\n") {
		t.Errorf("playlist:\n%s", pl)
	}
}

func TestSegmenterKeyframeWithoutParamsReusesLastConfig(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	stripped, err := PrepareSampleInfo(CodecHEVC, key)
	if err != nil {
		t.Fatal(err)
	}
	s := newSeg(CodecHEVC)
	if _, err := s.Push(stripped.Data, 1); !errors.Is(err, ErrMissingParams) {
		t.Errorf("first key without params: %v", err)
	}
	feed(t, s, gopFrames(key, non, 10, 5, 100, 4500))
	s.Reset("source replaced")
	outs, err := s.Push(non, 100+5*4500)
	if err != nil || len(outs) != 1 || outs[0].(Dropped).Reason != "source replaced" {
		t.Fatalf("after reset: %v %v", outs, err)
	}
	// the cached configuration belonged to the replaced source: a bare key is not enough
	if _, err = s.Push(stripped.Data, 100+6*4500); !errors.Is(err, ErrMissingParams) {
		t.Fatalf("bare key after reset: %v", err)
	}
	outs, err = s.Push(key, 100+7*4500)
	if err != nil || len(outs) != 1 {
		t.Fatalf("complete key: %v %v", outs, err)
	}
	if g := outs[0].(NewGeneration); g.Gen != 2 || len(g.Init) == 0 {
		t.Errorf("%+v", g)
	}

	// within an unchanged source a bare key restarts after a timing fault
	s3 := newSeg(CodecHEVC)
	feed(t, s3, gopFrames(key, non, 10, 5, 100, 4500))
	outs, err = s3.Push(non, 100+4*4500) // duplicate timestamp: Dropped, source unchanged
	if err != nil || len(outs) != 1 {
		t.Fatalf("duplicate: %v %v", outs, err)
	}
	outs, err = s3.Push(stripped.Data, 100+9*4500)
	if err != nil || len(outs) != 1 || outs[0].(NewGeneration).Gen != 2 {
		t.Fatalf("bare key on the unchanged source: %v %v", outs, err)
	}
	// a Reset without anything open reports nothing
	s2 := newSeg(CodecHEVC)
	s2.Reset("x")
	if o, _ := s2.Push(non, 1); len(o) != 0 {
		t.Errorf("%v", o)
	}
}

func TestSegmenterDamagedAndBudgets(t *testing.T) {
	key, non := keyNon(t, fixtures[0])
	s := newSeg(CodecHEVC)
	feed(t, s, gopFrames(key, non, 10, 5, 0, 4500))
	outs, err := s.Push([]byte{0, 0, 0, 9, 1}, 5*4500)
	if err == nil || len(outs) != 1 || !strings.HasPrefix(outs[0].(Dropped).Reason, "damaged access unit") {
		t.Errorf("damaged: %v %v", outs, err)
	}
	if o, _ := s.Push(non, 6*4500); len(o) != 0 {
		t.Errorf("non-key after drop: %v", o)
	}
	if o, _ := s.Push(key, 7*4500); len(o) != 1 || o[0].(NewGeneration).Gen != 2 {
		t.Errorf("key after drop: %v", o)
	}

	// AU budget
	s = mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxAUBytes: len(non) + 1})
	if len(key) <= len(non)+1 {
		t.Fatal("fixture key AU not larger than non-key AU")
	}
	if o, err := s.Push(key, 0); len(o) != 1 || err != nil || o[0].(Dropped).Reason != "access unit exceeds byte budget" {
		t.Errorf("oversized AU must be rejected visibly: %v %v", o, err)
	}
	if o, _ := s.Push(non, 4500); len(o) != 0 {
		t.Errorf("%v", o)
	}
	// GOP budget: open GOP larger than MaxGOPBytes
	s = mustSegmenter(SegmenterConfig{Codec: CodecHEVC, Target: time.Second, MaxGOPBytes: len(key) + 2*len(non)})
	var all []Output
	for _, fr := range gopFrames(key, non, 10, 12, 0, 4500) {
		o, _ := s.Push(fr.au, fr.ts)
		all = append(all, o...)
	}
	found := false
	for _, o := range all {
		if d, ok := o.(Dropped); ok && d.Reason == "gop exceeds byte budget" {
			found = true
		}
	}
	if !found {
		t.Errorf("no budget drop: %v", all)
	}
}

// ---- end-to-end with ffmpeg ----

func TestEndToEndPlaylist(t *testing.T) {
	ffprobe, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe not on PATH")
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not on PATH")
	}
	for _, f := range []fixture{fixtures[0], fixtures[2], fixtures[3], fixtures[4]} {
		t.Run(f.name, func(t *testing.T) {
			aus := loadAUs(t, f.codec, f.name)
			s := newSeg(f.codec)
			w := mustWindow(WindowConfig{Alias: "frontdoor", Token: "tok", Target: 1})
			now := time.Unix(5000, 0)
			var frames []frame
			for i := 0; i < 61; i++ { // 3 loops, plus a key frame that closes the last segment
				frames = append(frames, frame{aus[i%20], 90000 + uint32(i)*4500})
			}
			for _, fr := range frames {
				outs, err := s.Push(fr.au, fr.ts)
				if err != nil {
					t.Fatal(err)
				}
				for _, o := range outs {
					w.Apply(o, now)
				}
			}
			pl, ok := w.Playlist(now)
			if !ok {
				t.Fatal("no playlist")
			}
			dir := t.TempDir()
			// VOD copy of the live playlist so ffmpeg does not wait for updates
			if err := os.WriteFile(filepath.Join(dir, "frontdoor.m3u8"), append(append([]byte(nil), pl...), "#EXT-X-ENDLIST\n"...), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, l := range strings.Split(string(pl), "\n") {
				uri := ""
				switch {
				case strings.HasPrefix(l, "#EXT-X-MAP:URI=\""):
					uri = strings.TrimSuffix(strings.TrimPrefix(l, "#EXT-X-MAP:URI=\""), "\"")
				case l != "" && !strings.HasPrefix(l, "#"):
					uri = l
				}
				if uri == "" {
					continue
				}
				data, ok := w.Object(strings.TrimPrefix(uri, "frontdoor/"), now)
				if !ok {
					t.Fatalf("object %s missing", uri)
				}
				p := filepath.Join(dir, filepath.FromSlash(uri))
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			playlist := filepath.Join(dir, "frontdoor.m3u8")

			out, err := exec.Command(ffprobe, "-v", "error", "-count_frames", "-show_entries",
				"stream=codec_type,codec_tag_string,width,height,nb_read_frames", "-of", "json", playlist).CombinedOutput()
			if err != nil {
				t.Fatalf("ffprobe: %v\n%s\n%s", err, out, pl)
			}
			var res struct {
				Streams []struct {
					CodecType  string `json:"codec_type"`
					Tag        string `json:"codec_tag_string"`
					Width      int    `json:"width"`
					Height     int    `json:"height"`
					ReadFrames string `json:"nb_read_frames"`
				} `json:"streams"`
			}
			if err := json.Unmarshal(out, &res); err != nil {
				t.Fatal(err)
			}
			wantTag := "hvc1"
			if f.codec == CodecH264 {
				wantTag = "avc1"
			}
			if len(res.Streams) != 1 || res.Streams[0].CodecType != "video" || res.Streams[0].Tag != wantTag ||
				res.Streams[0].Width != 322 || res.Streams[0].Height != 242 || res.Streams[0].ReadFrames != "60" {
				t.Errorf("streams: %s\n%s", out, pl)
			}
			out, err = exec.Command(ffmpeg, "-v", "error", "-i", playlist, "-f", "null", "-").CombinedOutput()
			if err != nil || len(bytes.TrimSpace(out)) != 0 {
				t.Errorf("ffmpeg decode: %v\n%s", err, out)
			}
		})
	}
}
