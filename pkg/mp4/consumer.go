package mp4

import (
	"errors"
	"io"
	"slices"
	"sync"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h265"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	"github.com/pion/rtp"
)

type Consumer struct {
	core.Connection
	wr         *core.WriteBuffer
	muxer      *Muxer
	mu         sync.Mutex
	audioReady bool
	slots      []*trackSlot // slots[i] fences Senders[i]

	// What is written before a writer is attached (the buffer WriteTo flushes
	// first), per track: a rollback removes the fragments of the withdrawn track
	// only (guarded by mu).
	attached bool
	written  []writeRec

	Rotate int `json:"-"`
	ScaleX int `json:"-"`
	ScaleY int `json:"-"`
}

func NewConsumer(medias []*core.Media) *Consumer {
	if medias == nil {
		// default local medias
		medias = []*core.Media{
			{
				Kind:      core.KindVideo,
				Direction: core.DirectionSendonly,
				Codecs: []*core.Codec{
					{Name: core.CodecH264},
					{Name: core.CodecH265},
				},
			},
			{
				Kind:      core.KindAudio,
				Direction: core.DirectionSendonly,
				Codecs: []*core.Codec{
					{Name: core.CodecAAC},
				},
			},
		}
	}

	wr := core.NewWriteBuffer(nil)
	return &Consumer{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "mp4",
			Medias:     medias,
			Transport:  wr,
		},
		muxer: &Muxer{},
		wr:    wr,
	}
}

func (c *Consumer) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	trackID := byte(len(c.Senders))

	codec := track.Codec.Clone()
	handler := core.NewSender(media, codec)

	// slot.dead (guarded by c.mu) fences a sender whose binding was rolled back:
	// a packet that is still queued in it never reaches the muxer, whose track slot
	// may be reused by the next binding
	slot := &trackSlot{}

	switch track.Codec.Name {
	case core.CodecH264:
		handler.Handler = func(packet *rtp.Packet) {
			// important to use Mutex because right fragment order
			c.mu.Lock()
			defer c.mu.Unlock()
			if slot.dead {
				return
			}
			if !slot.started {
				if !h264.IsKeyframe(packet.Payload) {
					return
				}
				slot.started = true
				c.audioReady = true
			}

			b := c.muxer.GetPayload(trackID, packet)
			c.write(slot, b)
		}

		if track.Codec.IsRTP() {
			handler.Handler = h264.RTPDepay(track.Codec, handler.Handler)
		} else {
			handler.Handler = h264.RepairAVCC(track.Codec, handler.Handler)
		}

	case core.CodecH265:
		handler.Handler = func(packet *rtp.Packet) {
			// important to use Mutex because right fragment order
			c.mu.Lock()
			defer c.mu.Unlock()
			if slot.dead {
				return
			}
			if !slot.started {
				if !h265.IsKeyframe(packet.Payload) {
					return
				}
				slot.started = true
				c.audioReady = true
			}

			b := c.muxer.GetPayload(trackID, packet)
			c.write(slot, b)
		}

		if track.Codec.IsRTP() {
			handler.Handler = h265.RTPDepay(track.Codec, handler.Handler)
		} else {
			handler.Handler = h265.RepairAVCC(track.Codec, handler.Handler)
		}

	default:
		handler.Handler = func(packet *rtp.Packet) {
			// important to use Mutex because right fragment order
			c.mu.Lock()
			defer c.mu.Unlock()
			if slot.dead || !c.audioReady {
				return
			}

			b := c.muxer.GetPayload(trackID, packet)
			c.write(slot, b)
		}

		switch track.Codec.Name {
		case core.CodecAAC:
			if track.Codec.IsRTP() {
				handler.Handler = aac.RTPDepay(handler.Handler)
			}
		case core.CodecOpus, core.CodecMP3: // no changes
		case core.CodecPCMA, core.CodecPCMU, core.CodecPCM, core.CodecPCML:
			codec.Name = core.CodecFLAC
			if codec.Channels == 2 {
				// hacky way for support two channels audio
				codec.Channels = 1
				codec.ClockRate *= 2
			}
			handler.Handler = pcm.FLACEncoder(track.Codec.Name, codec.ClockRate, handler.Handler)

		default:
			handler.Handler = nil
		}
	}

	if handler.Handler == nil {
		s := "mp4: unsupported codec: " + track.Codec.String()
		println(s)
		return errors.New(s)
	}

	// the muxer is shared with the senders of the tracks that already deliver
	c.mu.Lock()
	c.muxer.AddTrack(codec)
	c.Senders = append(c.Senders, handler)
	c.slots = append(c.slots, slot)
	c.mu.Unlock()

	handler.HandleRTP(track)

	return nil
}

// trackSlot is the rollback fence of one binding.
type trackSlot struct {
	dead    bool
	started bool // a video track delivered its key frame (guarded by Consumer.mu)
}

type writeRec struct {
	slot *trackSlot
	n    int
}

// write hands a fragment to the output (mu held).
func (c *Consumer) write(slot *trackSlot, b []byte) {
	if n, err := c.wr.Write(b); err == nil {
		c.Send += n
		if !c.attached {
			c.written = append(c.written, writeRec{slot, n})
		}
	}
}

// RollbackTrack undoes the AddTrack that was just made for track: the binding
// turned out dead (the receiver was closed for good meanwhile), so its sender
// and its muxer track must not stay (the init would advertise a track that never
// delivers). Only the latest track can be rolled back. What the consumer generated
// during the provisional admission is discarded (a fragment of the withdrawn
// track must not precede the init of the track that replaces it), and the sender
// is quiesced before its slot can be reused: nothing it had queued reaches the
// muxer.
func (c *Consumer) RollbackTrack(track *core.Receiver) {
	n := len(c.Senders)
	if n == 0 {
		return
	}
	snd, slot := c.Senders[n-1], c.slots[n-1]

	c.mu.Lock()
	slot.dead = true // from here its handler writes nothing
	c.mu.Unlock()
	snd.Close()
	snd.Wait() // its goroutine finished (it takes c.mu: waited for outside it)

	c.mu.Lock()
	c.Senders, c.slots = c.Senders[:n-1], c.slots[:n-1]
	c.muxer.RemoveLastTrack()
	c.dropWritten(slot)
	if slot.started {
		// Audio can continue if another remaining video track has delivered a key frame.
		c.audioReady = slices.ContainsFunc(c.slots, func(s *trackSlot) bool { return s.started })
	}
	c.mu.Unlock()
}

// dropWritten removes what the withdrawn track produced from the output that is
// still buffered (mu held). A fragment of the other tracks stays where it is. If the
// bookkeeping does not match the buffer, or a writer is attached already, nothing
// that is not the withdrawn track's can be told apart: the buffered output is
// discarded as a whole (a fragment of the withdrawn track must never reach the
// reader).
func (c *Consumer) dropWritten(slot *trackSlot) {
	if c.attached {
		return
	}
	recs := c.written
	c.written = nil
	ok := true
	c.wr.Rewrite(func(data []byte) []byte {
		total := 0
		for _, rec := range recs {
			total += rec.n
		}
		if total != len(data) {
			ok = false
			return nil
		}
		out := make([]byte, 0, len(data))
		off := 0
		for _, rec := range recs {
			if rec.slot != slot {
				out = append(out, data[off:off+rec.n]...)
			}
			off += rec.n
		}
		return out
	})
	if !ok {
		return
	}
	for _, rec := range recs {
		if rec.slot != slot {
			c.written = append(c.written, rec)
		}
	}
}

func (c *Consumer) WriteTo(wr io.Writer) (int64, error) {
	c.mu.Lock()
	if len(c.Senders) == 1 && c.Senders[0].Codec.IsAudio() {
		c.audioReady = true
	}
	c.attached = true
	c.written = nil
	init, err := c.muxer.GetInit()
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}

	if c.Rotate != 0 {
		PatchVideoRotate(init, c.Rotate)
	}
	if c.ScaleX != 0 && c.ScaleY != 0 {
		PatchVideoScale(init, c.ScaleX, c.ScaleY)
	}

	return c.wr.WriteToWithPrefix(wr, init)
}
