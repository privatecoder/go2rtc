package ffmpeg

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all round 5, on the production `#audio=auto` wrapper (NewProducer) over
// synthetic pooled backends. Master outcomes are in
// .orch/implementer-claude-sonnet-fixall-r5.md.

// The wrapper's backend borrows the receiver that an independent stream feeds.
// The reconnect completes (past the dial): after the commit the independent reader
// receives the shared receiver's packets exclusively and the FFmpeg reader the
// successor's exclusively.
func TestSharedReceiverAfterTheFFmpegHandoffServesEachReaderItsOwnSource(t *testing.T) {
	m := r4Media()
	predecessor := newR4Backend(m, core.NewReceiver(m, m.Codecs[0]))
	m2 := r4Media()
	successor := newR4Backend(m2, core.NewReceiver(m2, m2.Codecs[0]))

	var outer, inner atomic.Int32
	redial, release := make(chan struct{}), make(chan struct{})
	streams.HandleFunc("r5handoff", func(u string) (core.Producer, error) {
		if strings.HasSuffix(u, "#audio=auto") {
			switch outer.Add(1) {
			case 1:
			case 2:
				close(redial)
				<-release
			default:
				return nil, errors.New("exhausted")
			}
			return NewProducer(u)
		}
		if inner.Add(1) == 1 {
			return predecessor, nil
		}
		return successor, nil
	})
	s := streams.NewStream("r5handoff:cam#audio=auto")
	ffReader := &r4Reader{}
	require.NoError(t, s.AddConsumer(ffReader))
	<-predecessor.start

	pub := streams.NewStream(nil)
	pub.AddProducer(newR4Backend(m, predecessor.r))
	independent := &r4Reader{}
	require.NoError(t, pub.AddConsumer(independent))

	predecessor.r.Input(r4Packet(6))
	require.Eventually(t, func() bool { return len(ffReader.payloads()) == 1 && len(independent.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	close(predecessor.disconnect)
	<-redial
	predecessor.r.Input(r4Packet(7)) // while the dial is held
	require.Eventually(t, func() bool { return len(ffReader.payloads()) == 2 && len(independent.payloads()) == 2 }, 2*time.Second, time.Millisecond)
	close(release)
	<-successor.start // the replacement started: the commit is over

	predecessor.r.Input(r4Packet(8)) // the independent stream's own packet
	successor.r.Input(r4Packet(42))  // the successor's packet
	require.Eventually(t, func() bool { return len(independent.payloads()) == 3 && len(ffReader.payloads()) == 3 }, 2*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, []byte{6, 7, 8}, independent.payloads(), "the independent reader received the FFmpeg stream's packet")
	require.Equal(t, []byte{6, 7, 42}, ffReader.payloads(), "the FFmpeg reader still received the shared receiver's packet")

	pub.RemoveConsumer(independent)
	s.RemoveConsumer(ffReader)
	close(successor.disconnect)
}
