package streams

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix 7 row 2: a Play that is already in flight cannot be protected against
// (it could still dial after Protect returned): Protect refuses, and once the
// Play is over the protection holds and a new Play dials nothing.
func TestProtectRefusesWhileAPlayIsInFlight(t *testing.T) {
	isolate(t)
	cam := &protCam{}
	HandleFunc(protScheme, func(u string) (core.Producer, error) {
		p, err := cam.handler(u)
		return &playDst{protConn: p.(*protConn)}, err // a camera that also accepts audio, as Play needs
	})
	gate, entered := make(chan struct{}), make(chan struct{})
	HandleFunc("protslow", func(string) (core.Producer, error) {
		close(entered)
		<-gate // source discovery in progress
		return &protConn{done: make(chan struct{})}, nil
	})
	t.Cleanup(func() { delete(handlers, "protslow") })

	stream, err := New("front", protScheme+"://a")
	require.NoError(t, err)

	playDone := make(chan error, 1)
	go func() { playDone <- stream.Play("protslow://x") }()
	<-entered

	_, err = Protect("front")
	require.ErrorIs(t, err, ErrBusy)
	require.False(t, stream.Protected(), "a refused Protect leaves no hold")
	dialsBefore := cam.dialCount()

	close(gate)
	<-playDone // its outcome does not matter here
	require.Equal(t, dialsBefore, cam.dialCount(), "nothing was dialed after Protect was refused")

	_, err = Protect("front")
	require.NoError(t, err)
	before := cam.dialCount()
	require.ErrorIs(t, stream.Play("protslow://y"), ErrProtected)
	require.Equal(t, before, cam.dialCount(), "a Play after the protection dials nothing")
}

// Fix 7 row 5: Protect must not hold the registry lock while it waits for a
// stream that is stopping its producer.
func TestProtectDoesNotStallTheRegistryWhileTheStreamIsStopping(t *testing.T) {
	isolate(t)
	cam := &protCam{}
	HandleFunc(protScheme, cam.handler)
	healthy := &protCam{}
	HandleFunc("prothealthy", healthy.handler)
	t.Cleanup(func() { delete(handlers, "prothealthy") })

	stopping, err := New("front", protScheme+"://a")
	require.NoError(t, err)
	_, err = New("healthy", "prothealthy://a")
	require.NoError(t, err)

	reader := &protReader{}
	require.NoError(t, stopping.AddConsumer(reader))
	gate := make(chan struct{})
	cam.last().stopGate = gate

	removed := make(chan struct{})
	go func() { stopping.RemoveConsumer(reader); close(removed) }() // the last reader: a held physical Stop
	eventually(t, "Stop entered", func() bool { return cam.last().stops.Load() == 1 })

	protected := make(chan error, 1)
	go func() { _, err := Protect("front"); protected <- err }()

	within(t, "lookup of an unrelated name", func() { _ = Get("healthy") })
	within(t, "unrelated PUT", func() { _, err := New("other", "prothealthy://b"); require.NoError(t, err) })
	within(t, "unrelated attach", func() { require.NoError(t, Get("healthy").AddConsumer(&protReader{})) })

	close(gate)
	<-removed
	require.NoError(t, <-protected)
	require.True(t, stopping.Protected())
}

// playDst is a producer that is also a consumer (a camera with a talk track).
type playDst struct{ *protConn }

func (playDst) AddTrack(*core.Media, *core.Codec, *core.Receiver) error { return nil }
func (playDst) GetMedias() []*core.Media {
	return []*core.Media{{Kind: core.KindVideo, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecH265, ClockRate: 90000}}}}
}
