package livehls

import (
	"sync"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all items 6 and 9 in the module: a connection replacement racing the
// shutdown of the alias's source completes (the end callback never waits for
// its own cancel) and leaves no reader behind on the old or the new receiver.
func TestReplaceRacingShutdownCompletesAndLeavesNoReader(t *testing.T) {
	for i := 0; i < 300; i++ {
		e := &tapEnv{}
		in, _ := newTestIngress(defaultLimits())
		tap := newTapSource(e.deps(), in).(*tapSource)
		require.NoError(t, tap.Attach(nil))

		r1 := e.recv(0)
		r2 := core.NewReceiver(nil, rawH265())

		var wg sync.WaitGroup
		wg.Add(2)
		start := make(chan struct{})
		go func() { defer wg.Done(); <-start; r1.Replace(r2) }()
		go func() { defer wg.Done(); <-start; tap.Detach(nil) }()
		close(start)
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		eventually(t, "replace and shutdown complete", func() bool {
			select {
			case <-done:
				return true
			default:
				return false
			}
		})
		tap.Close()

		require.Empty(t, r1.Senders(), "round %d: the retired receiver keeps no reader", i)
		require.Empty(t, r2.Senders(), "round %d: the successor keeps no reader after the shutdown", i)
	}
}
