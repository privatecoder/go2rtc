package core

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type bindReader struct {
	mu  sync.Mutex
	got []byte
	snd *Sender
}

func newBindReader(t *testing.T, r *Receiver) *bindReader {
	b := &bindReader{}
	b.snd = NewSender(nil, r.Codec)
	b.snd.Output = func(p *Packet) {
		b.mu.Lock()
		b.got = append(b.got, p.Payload[0])
		b.mu.Unlock()
	}
	b.snd.Bind(r)
	b.snd.Start()
	t.Cleanup(func() {
		b.snd.Close()
		b.snd.Wait()
	})
	return b
}

func (b *bindReader) payloads() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.got...)
}

func newSrc() *Receiver {
	m := &Media{Kind: KindVideo, Direction: DirectionRecvonly, Codecs: []*Codec{{Name: CodecH264, ClockRate: 90000}}}
	return NewReceiver(m, m.Codecs[0])
}

func feedByte(r *Receiver, b byte) { r.Input(&Packet{Payload: []byte{b}}) }

// Rebind moves the binding's readers to another source without touching a reader
// that is bound to the old source directly.
func TestRebindMovesOnlyTheBindingsReaders(t *testing.T) {
	a, b := newSrc(), newSrc()
	bind := NewBinding(a, false)
	mine := newBindReader(t, bind)
	foreign := newBindReader(t, a)

	feedByte(a, 1)
	require.Eventually(t, func() bool { return len(mine.payloads()) == 1 && len(foreign.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	bind.Rebind(b)
	feedByte(a, 2)
	feedByte(b, 3)
	require.Eventually(t, func() bool { return len(foreign.payloads()) == 2 && len(mine.payloads()) == 2 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{1, 2}, foreign.payloads())
	require.Equal(t, []byte{1, 3}, mine.payloads())
}

// The end of the source ends the binding (its readers end), unless it is held.
func TestBindingEndsWithItsSourceUnlessHeld(t *testing.T) {
	a, b := newSrc(), newSrc()
	bind := NewBinding(a, false)
	mine := newBindReader(t, bind)

	bind.HoldEnd()
	a.Close()
	require.False(t, bind.Terminal(), "a held binding survives the close of its source")
	bind.Rebind(b)
	feedByte(b, 9)
	require.Eventually(t, func() bool { return len(mine.payloads()) == 1 }, 2*time.Second, time.Millisecond)

	b.Close()
	require.True(t, bind.Terminal(), "without the hold the binding ends with its source")
	feedByte(b, 10)
	require.Never(t, func() bool { return len(mine.payloads()) > 1 }, 50*time.Millisecond, time.Millisecond)
}

// Observers are told that the binding moved (successor: the binding itself) and
// that it ended (nil).
func TestBindingObserversSeeMoveAndEnd(t *testing.T) {
	a, b := newSrc(), newSrc()
	bind := NewBinding(a, false)
	var moved, ended atomic.Int32
	var observe func()
	observe = func() {
		bind.Observe(nil, func(next *Receiver) {
			if next == nil {
				ended.Add(1)
				return
			}
			require.Same(t, bind, next)
			moved.Add(1)
			observe()
		})
	}
	observe()
	bind.Rebind(b)
	bind.Rebind(a)
	require.Equal(t, int32(2), moved.Load())
	bind.End()
	require.Equal(t, int32(1), ended.Load())
	require.True(t, bind.Terminal())
}

// A source that its connection replaced (the FFmpeg placeholder) carries the
// binding to its successor and the binding keeps following.
func TestBindingFollowsAReplacedSource(t *testing.T) {
	placeholder, backend := newSrc(), newSrc()
	bind := NewBinding(placeholder, false)
	mine := newBindReader(t, bind)
	placeholder.Replace(backend)
	feedByte(backend, 5)
	require.Eventually(t, func() bool { return len(mine.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	backend.Close()
	require.True(t, bind.Terminal())
}

// A parked binding keeps its readers and receives nothing until it is rebound.
func TestParkedBindingKeepsItsReaders(t *testing.T) {
	a, b := newSrc(), newSrc()
	bind := NewBinding(a, false)
	mine := newBindReader(t, bind)
	bind.Park()
	feedByte(a, 1)
	a.Close()
	require.False(t, bind.Terminal())
	bind.Rebind(b)
	feedByte(b, 2)
	require.Eventually(t, func() bool { return len(mine.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	require.Equal(t, []byte{2}, mine.payloads())
}

// A fan-out of the old source that had already loaded its child list when the
// binding moved must not reach a reader that subscribed after the move.
func TestOldAttachmentDeliveryIsFencedAfterRebind(t *testing.T) {
	a, b := newSrc(), newSrc()
	in, release := make(chan struct{}), make(chan struct{})
	blocker := &Node{}
	blocker.Input = func(p *Packet) {
		if p.Payload[0] == 7 {
			close(in)
			<-release
		}
	}
	a.AppendChild(blocker)
	bind := NewBinding(a, true)
	stalled := make(chan struct{})
	go func() { feedByte(a, 7); close(stalled) }()
	<-in // the fan-out holds [blocker, attachment]

	bind.Rebind(b)
	late := newBindReader(t, bind)
	feedByte(b, 42)
	require.Eventually(t, func() bool { return len(late.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	close(release)
	<-stalled
	require.Never(t, func() bool { return len(late.payloads()) > 1 }, 50*time.Millisecond, time.Millisecond)
	require.Equal(t, []byte{42}, late.payloads())
}

// Old and new sources feed the binding concurrently across rebinds: the counters
// have one writer at a time (the race detector checks it).
func TestBindingCountersAreRaceFreeAcrossRebinds(t *testing.T) {
	a, b := newSrc(), newSrc()
	bind := NewBinding(a, true)
	_ = newBindReader(t, bind)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, src := range []*Receiver{a, b} {
		wg.Add(1)
		go func(src *Receiver) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					feedByte(src, 1)
				}
			}
		}(src)
	}
	for i := 0; i < 200; i++ {
		if i%2 == 0 {
			bind.Rebind(b)
		} else {
			bind.Rebind(a)
		}
	}
	close(stop)
	wg.Wait()
}

// A source that closes does not end a binding that was created to survive it.
func TestKeptBindingSurvivesTheCloseOfItsSource(t *testing.T) {
	a, b := newSrc(), newSrc()
	bind := NewBinding(a, true)
	mine := newBindReader(t, bind)
	a.Close()
	require.False(t, bind.Terminal())
	require.True(t, bind.Rebind(b))
	feedByte(b, 5)
	require.Eventually(t, func() bool { return len(mine.payloads()) == 1 }, 2*time.Second, time.Millisecond)
	bind.End()
	require.False(t, bind.Rebind(a), "an ended binding reports that nothing was attached")
}

func TestBindingParkDuringSourceRetirement(t *testing.T) {
	src, dst := newSrc(), newSrc()
	bind := NewBinding(src, true)
	reader := newBindReader(t, bind)
	// Stop the retirement after it removed the children from src and before
	// it attached them to dst. Parking must retire its attachment in flight.
	children := publishEdge(&dst.Node, &src.Node)
	bind.Park()
	deliver(&dst.Node, children)
	require.Empty(t, dst.children())
	require.True(t, bind.Rebind(dst))
	feedByte(dst, 42)
	reader.snd.Close()
	reader.snd.Wait()
	require.Equal(t, []byte{42}, reader.payloads())
	bind.End()
	require.Empty(t, dst.children())
}

func TestBindingRejectsAClosedPhysicalSuccessor(t *testing.T) {
	old, closed, live := newSrc(), newSrc(), newSrc()
	bind := NewBinding(old, true)
	defer bind.End()
	reader := newBindReader(t, bind)
	closed.Close()
	require.True(t, NewBinding(closed, true).Terminal())
	require.False(t, bind.Rebind(closed))
	require.True(t, bind.Rebind(live))
	feedByte(live, 42)
	reader.snd.Close()
	reader.snd.Wait()
	require.Equal(t, []byte{42}, reader.payloads())
}

func TestBindingRejectsSnapshotFromPhysicallyReplacedSource(t *testing.T) {
	src, dst := newSrc(), newSrc()
	bind := NewBinding(src, true)
	defer bind.End()
	stale := src.children()
	src.Replace(dst)
	reader := newBindReader(t, bind)
	feedByte(dst, 42)
	for _, child := range stale {
		child.Input(&Packet{Payload: []byte{7}})
	}
	reader.snd.Close()
	reader.snd.Wait()
	require.Equal(t, []byte{42}, reader.payloads())
}

func TestTrackDiagnosticsDuringBindingDelivery(t *testing.T) {
	src := newSrc()
	bind := NewBinding(src, true)
	defer bind.End()
	reader := newBindReader(t, bind)
	start := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-start
		for i := 0; i < 100; i++ {
			feedByte(src, 42)
		}
	}()
	close(start)
	for i := 0; i < 100; i++ {
		for _, track := range []json.Marshaler{src, bind, reader.snd} {
			_, err := track.MarshalJSON()
			require.NoError(t, err)
		}
	}
	<-done
	reader.snd.Close()
	reader.snd.Wait()
	require.NotEmpty(t, reader.payloads())
	for _, track := range []json.Marshaler{src, bind} {
		data, err := track.MarshalJSON()
		require.NoError(t, err)
		var counters struct{ Bytes, Packets int }
		require.NoError(t, json.Unmarshal(data, &counters))
		require.Equal(t, 100, counters.Bytes)
		require.Equal(t, 100, counters.Packets)
	}
}

func TestTrackDiagnosticsShowCurrentPhysicalSourceAndReaders(t *testing.T) {
	src, dst := newSrc(), newSrc()
	bind := NewBinding(src, true)
	nested := NewBinding(bind, true)
	defer bind.End()
	defer nested.End()
	first := newBindReader(t, bind)
	second := newBindReader(t, nested)
	independent := newBindReader(t, src)
	type graphNode struct {
		ID     uint32
		Parent uint32
		Childs []uint32
	}
	node := func(track json.Marshaler) graphNode {
		t.Helper()
		raw, err := track.MarshalJSON()
		require.NoError(t, err)
		var n graphNode
		require.NoError(t, json.Unmarshal(raw, &n))
		return n
	}

	require.ElementsMatch(t, []uint32{first.snd.id, second.snd.id, independent.snd.id}, node(src).Childs)
	require.Equal(t, src.id, node(first.snd).Parent)
	require.Equal(t, src.id, node(second.snd).Parent)
	require.True(t, bind.Rebind(dst))
	feedByte(src, 11)
	feedByte(dst, 42)
	require.Equal(t, []uint32{independent.snd.id}, node(src).Childs)
	require.ElementsMatch(t, []uint32{first.snd.id, second.snd.id}, node(dst).Childs)
	require.Equal(t, dst.id, node(first.snd).Parent)
	require.Equal(t, dst.id, node(second.snd).Parent)
	require.Equal(t, src.id, node(independent.snd).Parent)
	bind.Park()
	require.Empty(t, node(dst).Childs)
	require.Zero(t, node(second.snd).Parent)
	for _, reader := range []*bindReader{first, second, independent} {
		reader.snd.Close()
		reader.snd.Wait()
	}
	require.Equal(t, []byte{42}, first.payloads())
	require.Equal(t, []byte{42}, second.payloads())
	require.Equal(t, []byte{11}, independent.payloads())
}
