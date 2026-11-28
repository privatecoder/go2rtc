package y4m

import (
	"fmt"
	"io"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
)

type Consumer struct {
	core.Connection
	wr *core.WriteBuffer
}

func NewConsumer() *Consumer {
	wr := core.NewWriteBuffer(nil)
	return &Consumer{
		core.Connection{
			ID:         core.NewID(),
			Transport:  wr,
			FormatName: "yuv4mpegpipe",
			Medias: []*core.Media{
				{
					Kind:      core.KindVideo,
					Direction: core.DirectionSendonly,
					Codecs: []*core.Codec{
						{Name: core.CodecRAW},
					},
				},
			},
		},
		wr,
	}
}

func (c *Consumer) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	sender := core.NewSender(media, track.Codec)
	sender.Handler = func(packet *rtp.Packet) {
		if n, err := c.wr.Write([]byte(frameHdr)); err == nil {
			c.Send += n
		}
		if n, err := c.wr.Write(packet.Payload); err == nil {
			c.Send += n
		}
	}

	sender.HandleRTP(track)
	c.Senders = append(c.Senders, sender)
	return nil
}

func (c *Consumer) WriteTo(wr io.Writer) (int64, error) {
	if len(c.Senders) == 0 {
		return 0, core.ErrCantGetTrack
	}
	codec := c.Senders[0].Codec
	hdr := fmt.Sprintf(
		"YUV4MPEG2 W%s H%s C%s\n",
		core.Between(codec.FmtpLine, "width=", ";"),
		core.Between(codec.FmtpLine, "height=", ";"),
		core.Between(codec.FmtpLine, "colorspace=", ";"),
	)
	return c.wr.WriteToWithPrefix(wr, []byte(hdr))
}

func (c *Consumer) RollbackStagedTrack() bool {
	c.RollbackLastSender()
	return true
}
