package streams

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all item 12: URL and membership metadata are read and written under
// short leaf locks.

func TestSourcesSetSourceAndMembershipRace(t *testing.T) {
	isolateRegistry(t, "meta")
	s := NewStream([]string{"meta://a", "meta://b"})

	stop := make(chan struct{})
	var wg sync.WaitGroup
	run := func(f func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					f()
				}
			}
		}()
	}
	pub := &reconConn{}
	run(func() { _ = s.Sources() })
	run(func() { _ = s.SetSource("meta://c") })
	run(func() { _ = s.AddProducer(pub); s.RemoveProducer(pub) })
	run(func() { _, _ = s.MarshalJSON() })
	run(func() { _ = AppendDOT(nil, s) })
	run(func() { _ = s.producerList() })
	// connection dial/disposal against the removal of a publisher (RemoveProducer
	// reads every producer's connection under its state lock)
	run(func() {
		for _, prod := range s.producerList() {
			if prod.URL() != "external" {
				_ = prod.Dial()
				prod.stop()
			}
		}
	})
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	for _, src := range s.Sources() {
		require.Contains(t, []string{"meta://a", "meta://b", "meta://c", "external"}, src)
	}
}

// PATCH waits for the stream's lock while a PUT replaces the name: the change
// is applied to the stream the name resolves to at the moment of the change, not
// to the replaced one (still reachable through another name), and the returned
// stream is the current one.
func TestPatchRevalidatesTheNameAtTheMutation(t *testing.T) {
	isolateRegistry(t, "meta")
	old, err := New("x", "meta://a")
	require.NoError(t, err)
	streamsMu.Lock()
	streams["alias"] = old // another name for the old stream
	streamsMu.Unlock()

	old.mu.Lock() // the stream is busy: the PATCH waits for it
	released := false
	t.Cleanup(func() {
		if !released {
			old.mu.Unlock()
		}
	})
	type result struct {
		stream *Stream
		err    error
	}
	res := make(chan result, 1)
	go func() {
		s, err := Patch("x", "meta://z")
		res <- result{s, err}
	}()
	time.Sleep(50 * time.Millisecond)

	replacement, err := New("x", "meta://new") // PUT replaces the name meanwhile
	require.NoError(t, err)

	old.mu.Unlock()
	released = true
	r := <-res
	require.NoError(t, r.err)
	require.Same(t, replacement, r.stream, "PATCH returns the stream the name resolves to now")
	require.Equal(t, []string{"meta://a"}, old.Sources(), "the replaced stream is not changed")
	require.Equal(t, []string{"meta://z"}, replacement.Sources())
	require.Same(t, old, Get("alias"))
}

// The next dial uses the expanded URL set by SetSource (one snapshot per dial).
func TestSetSourceExpandsTheTemplateForTheNextDial(t *testing.T) {
	isolateRegistry(t, "ffmpeg")
	var mu sync.Mutex
	var dialed []string
	handlers["ffmpeg"] = func(url string) (core.Producer, error) {
		mu.Lock()
		dialed = append(dialed, url)
		mu.Unlock()
		return newReconConn(), nil
	}
	s := NewStream("ffmpeg:{input}#video=copy")
	require.NoError(t, s.SetSource("rtsp://example.com"))
	require.NoError(t, s.producers[0].Dial())
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"ffmpeg:rtsp://example.com#video=copy"}, dialed)
}

// A stream's own lock held by someone else (a producer teardown) never stalls
// the registry: lookups, listing and PATCH of other names complete meanwhile.
func TestRegistryDoesNotWaitForAStreamLock(t *testing.T) {
	isolateRegistry(t, "meta")
	busy, err := New("busy", "meta://a")
	require.NoError(t, err)
	_, err = New("other", "meta://b")
	require.NoError(t, err)

	busy.mu.Lock() // as stopProducers holds it while it disposes a producer
	released := false
	t.Cleanup(func() {
		if !released {
			busy.mu.Unlock()
		}
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		require.NotNil(t, Get("other"))
		_ = GetAllNames()
		_ = GetAllSources() // asks the busy stream last, outside the registry lock
		// a PATCH of the busy name waits for the stream only, not for the registry
	}()
	patched := make(chan struct{})
	go func() {
		defer close(patched)
		_, _ = Patch("busy", "meta://z")
	}()

	select {
	case <-done:
	case <-time.After(300 * time.Millisecond):
		// GetAllSources asks the busy stream (its own lock), that is allowed to
		// wait; what must not wait is the registry: check that directly
	}
	lookup := make(chan struct{})
	go func() { _ = Get("other"); close(lookup) }()
	select {
	case <-lookup:
	case <-time.After(time.Second):
		t.Fatal("a registry lookup waited for a stream lock")
	}
	other := make(chan struct{})
	go func() { _, _ = Patch("other", "meta://y"); close(other) }()
	select {
	case <-other:
	case <-time.After(time.Second):
		t.Fatal("a PATCH of another name waited for a stream lock")
	}

	busy.mu.Unlock()
	released = true
	select {
	case <-patched:
	case <-time.After(3 * time.Second):
		t.Fatal("the PATCH of the busy name did not finish after the lock was released")
	}
	<-done
	require.Equal(t, []string{"meta://z"}, busy.Sources())
}

// Round 3, item 12: the mapping check and the URL commit are ONE operation. A PUT
// that starts right after the PATCH validated the name waits for the commit (the
// registry lock is held across the two leaf URL writes only), so the retired stream
// is never written after it lost the name, and the order is consistent.
func TestPatchValidationAndURLCommitAreOneOperation(t *testing.T) {
	isolateRegistry(t, "meta")
	old, err := New("x", "meta://a")
	require.NoError(t, err)
	streamsMu.Lock()
	streams["alias"] = old
	streamsMu.Unlock()

	putDone := make(chan *Stream, 1)
	var duringCommit atomic.Bool
	testHookBeforeURLCommit = func() {
		go func() {
			s, _ := New("x", "meta://new") // a PUT replaces the name right now
			putDone <- s
		}()
		select {
		case <-putDone:
			duringCommit.Store(true) // it got in between validation and commit
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Cleanup(func() { testHookBeforeURLCommit = nil })

	patched, err := Patch("x", "meta://z")
	require.NoError(t, err)
	require.False(t, duringCommit.Load(), "a PUT replaced the name between the validation and the commit")
	require.Same(t, old, patched, "the PATCH was applied to the stream the name had at the validation")
	require.Equal(t, []string{"meta://z"}, old.Sources())

	replacement := <-putDone // the PUT completes after the commit
	require.Equal(t, []string{"meta://new"}, replacement.Sources())
	require.Same(t, replacement, Get("x"))
	require.Equal(t, []string{"meta://z"}, Get("alias").Sources(), "the alias still shows what the PATCH wrote, never a torn state")
}
