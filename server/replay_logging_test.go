package server

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	lift "github.com/liftbridge-io/go-liftbridge/v2"
	"github.com/stretchr/testify/require"
)

// syncBuffer is a bytes.Buffer safe for concurrent writes and reads.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Ensure warnings from opening commit logs while replaying the Raft log at
// startup are logged with logging.recovery off (debug and info output during
// replay is still suppressed), and replayed ISR changes aren't logged as
// warnings.
func TestReplayLogsWarnings(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	// No snapshot: the stream is created by an entry replayed at restart.
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo"))
	client.Close()
	require.NoError(t, s1.Stop())

	// An old-format leader epoch checkpoint is discarded (with a warning)
	// when the log opens.
	epochFile := filepath.Join(config.DataDir, "streams", "foo", "0", "leader-epoch-checkpoint")
	require.NoError(t, os.WriteFile(epochFile, []byte("0\n0\n"), 0o644))

	config.LogSilent = false
	config.LogRecovery = false
	s1 = New(config)
	out := &syncBuffer{}
	s1.logger.(interface{ SetOutput(io.Writer) }).SetOutput(out)
	require.NoError(t, s1.Start())
	defer s1.Stop()

	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(out.String(), "fsm: Finished replaying Raft log") {
		require.True(t, time.Now().Before(deadline), "replay never finished (or debug output not restored)")
		time.Sleep(20 * time.Millisecond)
	}
	logged := out.String()
	require.Contains(t, logged, "Discarding version 0 leader epoch file", "warning dropped during replay")
	require.NotContains(t, logged, "fsm: Created stream", "debug output logged during replay")
}

// Ensure ISR changes and skipped entries replayed at startup are logged at
// debug level, not as warnings (they were logged when first applied), while
// new ones are still warnings.
func TestReplayedEntryWarningsAreDebug(t *testing.T) {
	s, _ := newCommitSafetyServer(t)
	out := &syncBuffer{}
	s.logger.(interface{ SetOutput(io.Writer) }).SetOutput(out)

	p := s.metadata.GetPartition("foo", 0)
	p.mu.Lock()
	p.minISR = 3 // The replayed shrink takes it below the minimum
	p.recovered = true
	p.mu.Unlock()
	_, err := s.apply(shrinkOp("c", "a", 5, true), 10, true)
	require.NoError(t, err)
	_, err = s.apply(shrinkOp("x", "z", 1, true), 11, true) // Skipped: not the leader
	require.NoError(t, err)
	_, err = s.apply(changeLeaderOp("b", "z", 1), 12, true) // Skipped: stale
	require.NoError(t, err)
	logged := out.String()
	require.Contains(t, logged, "Removed replica c")
	require.Contains(t, logged, "Skipping ISR change")
	require.Contains(t, logged, "Skipping leader change")
	require.Contains(t, logged, "shrunk below minimum size")
	require.NotContains(t, logged, "level=warning")
	require.NotContains(t, logged, "level=error")
	p.mu.Lock()
	p.recovered = false
	p.mu.Unlock()

	_, err = s.apply(shrinkOp("b", "a", 5, true), 13, false)
	require.NoError(t, err)
	require.Contains(t, out.String(), "level=warning")
}
