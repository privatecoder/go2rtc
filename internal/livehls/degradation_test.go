package livehls

import (
	"bytes"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Take snapshots while the alias and its worker are still running.
type aliasLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *aliasLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *aliasLog) levels(t *testing.T, message, from, to string) []string {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var levels []string
	for _, line := range bytes.Split(l.buf.Bytes(), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var entry struct{ Message, From, To, Level string }
		require.NoError(t, json.Unmarshal(line, &entry))
		if entry.Message == message && entry.From == from && entry.To == to {
			levels = append(levels, entry.Level)
		}
	}
	return levels
}

func publishingAlias(t *testing.T) (*testEnv, *feeder, *aliasLog) {
	t.Helper()
	log := &aliasLog{}
	e, f := warmEnv(t, func(d *Deps) { d.Logger = zerolog.New(log) })
	f.push(21)
	e.waitSegments(1)
	return e, f, log
}

func TestJitteredPublicationStaysLive(t *testing.T) {
	e, f, log := publishingAlias(t)
	for i, ms := range []int{900, 1130, 1300, 970, 1250, 1000, 1290} {
		e.clock.Advance(time.Duration(ms) * time.Millisecond)
		require.Equal(t, stateLive, e.snap().State)
		f.push(20)
		e.waitSegments(uint64(i + 2))
	}
	require.Empty(t, log.levels(t, "[livehls] state", "live", "degraded"))
}

func TestPublicationGapLogLevels(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		name := "timer"
		if delayed {
			name = "late timer"
		}
		t.Run(name, func(t *testing.T) {
			e, f, log := publishingAlias(t)
			advance := e.clock.Advance
			if delayed {
				advance = e.clock.Skip
			}
			// A short miss recovers before the two-target diagnostic deadline.
			advance(1600 * time.Millisecond)
			require.Equal(t, 200, e.get("/frontdoor.m3u8").code)
			require.Equal(t, stateDegraded, e.snap().State)
			f.push(20)
			e.waitSegments(2)
			require.Equal(t, []string{"debug"}, log.levels(t, "[livehls] state", "degraded", "live"))

			// A usable inter frame keeps the independent silence timer away
			// from the publication-gap boundaries for this spell.
			advance(time.Second)
			f.push(1)
			f.drained()
			advance(time.Second)
			require.Equal(t, 200, e.get("/frontdoor.m3u8").code)
			require.Equal(t, stateDegraded, e.snap().State)
			require.Empty(t, log.levels(t, "[livehls] still degraded", "", ""))
			advance(time.Nanosecond)
			if delayed {
				require.Equal(t, 200, e.get("/frontdoor.m3u8").code)
			}
			require.Equal(t, []string{"info"}, log.levels(t, "[livehls] still degraded", "", ""))
			for range 3 {
				require.Equal(t, 200, e.get("/frontdoor.m3u8").code)
			}
			f.push(19)
			e.waitSegments(3)
			require.Equal(t, []string{"debug", "debug"}, log.levels(t, "[livehls] state", "live", "degraded"))
			require.Equal(t, []string{"info"}, log.levels(t, "[livehls] still degraded", "", ""))
			require.Equal(t, []string{"debug", "info"}, log.levels(t, "[livehls] state", "degraded", "live"))
		})
	}
}

// The worker can publish before the timer gets any CPU. It must account for the
// elapsed publication gap before refreshing lastPublish, even without a request.
func TestLatePublicationLogsGapBeforeRecovery(t *testing.T) {
	e, f, log := publishingAlias(t)
	e.clock.Skip(time.Second)
	f.push(1) // keep usable input inside the independent silence threshold
	f.drained()
	e.clock.Skip(1100 * time.Millisecond)
	f.push(19)
	e.waitSegments(2)
	require.Equal(t, stateLive, e.snap().State)
	require.Equal(t, []string{"debug"}, log.levels(t, "[livehls] state", "live", "degraded"))
	require.Equal(t, []string{"info"}, log.levels(t, "[livehls] still degraded", "", ""))
	require.Equal(t, []string{"info"}, log.levels(t, "[livehls] state", "degraded", "live"))
	e.clock.Advance(0) // now run any overdue callbacks
	require.Equal(t, []string{"info"}, log.levels(t, "[livehls] still degraded", "", ""))
}
