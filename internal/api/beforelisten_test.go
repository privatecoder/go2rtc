package api

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func resetBeforeListen(t *testing.T) {
	t.Helper()
	beforeListenMu.Lock()
	saved, savedReady := beforeListen, listenReady
	beforeListen, listenReady = nil, false
	beforeListenMu.Unlock()
	t.Cleanup(func() {
		beforeListenMu.Lock()
		beforeListen, listenReady = saved, savedReady
		beforeListenMu.Unlock()
	})
}

// Fix-all item 4: hooks registered before Init run once, in order, when the API
// reaches the point right before its listeners start; a hook registered later
// runs at once.
func TestBeforeListenRunsHooksOnceInOrderThenImmediately(t *testing.T) {
	resetBeforeListen(t)

	var order []string
	BeforeListen(func() { order = append(order, "a") })
	BeforeListen(func() { order = append(order, "b") })
	require.Empty(t, order, "nothing runs before the API is ready to listen")

	runBeforeListen()
	require.Equal(t, []string{"a", "b"}, order)

	runBeforeListen() // a second run has nothing left to run
	require.Equal(t, []string{"a", "b"}, order)

	BeforeListen(func() { order = append(order, "late") })
	require.Equal(t, []string{"a", "b", "late"}, order)
}
