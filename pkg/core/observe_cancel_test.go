package core

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fix-all item 6: cancel either suppresses an end that was not claimed yet or
// waits for the end callback that was.

func TestCancelFirstSuppressesTheEnd(t *testing.T) {
	r := newTestReceiver()
	var ends atomic.Int32
	cancel := r.Observe(nil, func(*Receiver) { ends.Add(1) })
	cancel()
	cancel() // idempotent
	r.Close()
	r.Replace(newTestReceiver())
	require.Zero(t, ends.Load())
}

func TestCancelWaitsForAClaimedEnd(t *testing.T) {
	r, next := newTestReceiver(), newTestReceiver()
	entered, release := make(chan struct{}), make(chan struct{})
	var finished atomic.Bool
	cancel := r.Observe(nil, func(*Receiver) {
		close(entered)
		<-release
		finished.Store(true)
	})

	go r.Replace(next)
	<-entered // the end has claimed the observer and is paused inside the callback

	// several cancelers all wait for it
	var wg sync.WaitGroup
	var early atomic.Int32
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cancel()
			if !finished.Load() {
				early.Add(1)
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	require.Zero(t, early.Load())
	close(release)
	wg.Wait()
	require.Zero(t, early.Load(), "cancel returned before the end callback finished")
}

func TestCancelAfterTheEndReturnsImmediatelyAndAlreadyEndedReportsOnce(t *testing.T) {
	r := newTestReceiver()
	r.Close()
	var ends atomic.Int32
	cancel := r.Observe(nil, func(next *Receiver) {
		require.Nil(t, next)
		ends.Add(1)
	})
	require.Equal(t, int32(1), ends.Load(), "an already ended receiver reports synchronously")
	cancel()
	require.Equal(t, int32(1), ends.Load())
}

func TestEndCallbackPanicStillReleasesWaiters(t *testing.T) {
	r := newTestReceiver()
	entered, release := make(chan struct{}), make(chan struct{})
	cancel := r.Observe(nil, func(*Receiver) {
		close(entered)
		<-release
		panic("boom")
	})
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover(); close(done) }()
		r.Close()
	}()
	<-entered
	waited := make(chan struct{})
	go func() { cancel(); close(waited) }()
	close(release)
	<-done
	select {
	case <-waited:
	case <-time.After(2 * time.Second):
		t.Fatal("a waiter was not released by the panicking callback")
	}
}

func TestReplaceRacingCancelAlwaysCompletes(t *testing.T) {
	for i := 0; i < 500; i++ {
		r, next := newTestReceiver(), newTestReceiver()
		var inEnd atomic.Bool
		cancel := r.Observe(nil, func(*Receiver) {
			inEnd.Store(true)
			time.Sleep(time.Microsecond)
			inEnd.Store(false)
		})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); r.Replace(next) }()
		go func() {
			defer wg.Done()
			cancel()
			if inEnd.Load() {
				t.Error("cancel returned while the end callback was running")
			}
		}()
		wg.Wait()
	}
}
