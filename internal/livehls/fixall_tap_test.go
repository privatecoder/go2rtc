package livehls

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// Fix-all item 6 in the module: the winning end callback rebinds to the
// successor without waiting for its own cancel (Observe's cancel waits for a
// claimed end). The shutdown-racing-a-replacement variant needs the graph fix
// of batch A2 (Close vs. migration) and lives in fixall_retire_test.go.
func TestEndCallbackRebindsWithoutCancellingItself(t *testing.T) {
	e := &tapEnv{}
	tap, in := newTap(t, e)
	r1 := e.recv(0)
	st1, _ := tap.State()

	r2 := core.NewReceiver(nil, rawH265())
	r1.Replace(r2)
	st2, _ := tap.State()
	require.Equal(t, srcReady, st2.Kind)
	require.Greater(t, st2.Epoch, st1.Epoch)

	r2.Input(&core.Packet{Payload: []byte{1}})
	n, _ := in.queued()
	require.Equal(t, 1, n)
	require.Len(t, r2.Senders(), 1)
	require.Empty(t, r1.Senders())
}
