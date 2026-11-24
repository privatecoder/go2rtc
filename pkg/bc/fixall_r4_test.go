package bc

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Round 4 (flaky TestTalkSessionOrdering): finish() sets the session's state to
// closed BEFORE it clears the client's slot. A StartTalk that looked in between saw
// a session that was neither active nor "closing" and failed with ErrTalkBusy
// although the slot was about to be free. The call now waits for it, and only an
// ACTIVE session makes it busy.
func TestStartTalkWaitsForAClosedSessionThatStillHoldsTheSlot(t *testing.T) {
	f := newFakeCamera(t)
	f.talkAbility = adpcmAbility(8000, 400)
	f.talkExclusive = true
	c, cfg := startTalkClient(t, f)

	stale := &Talk{c: c, ended: make(chan struct{}), rejected: make(chan struct{}), state: talkClosed}
	c.mu.Lock()
	c.talk = stale
	c.mu.Unlock()
	go func() { // finish(): the slot is cleared right after the state changed
		time.Sleep(50 * time.Millisecond)
		c.mu.Lock()
		c.talk = nil
		c.mu.Unlock()
		close(stale.ended)
	}()

	start := time.Now()
	t2, err := c.StartTalk(cfg)
	require.NoError(t, err, "a finished session still in the slot is waited for, not reported as busy")
	require.GreaterOrEqual(t, time.Since(start), 40*time.Millisecond)
	require.NoError(t, t2.Stop())
}
