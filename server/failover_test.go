package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
)

type testFailover struct {
	quorum    int
	failovers int32
	expired   int32
}

func (f *testFailover) Quorum() int            { return f.quorum }
func (f *testFailover) Timeout() time.Duration { return time.Hour }
func (f *testFailover) OnExpired()             { atomic.AddInt32(&f.expired, 1) }
func (f *testFailover) Failover(context.Context) *status.Status {
	atomic.AddInt32(&f.failovers, 1)
	return nil
}

// Ensure a failover needs a fresh quorum of witnesses each time. Witnesses that
// triggered a failover reported the previous leader; they must not count
// toward failing over its successor.
func TestFailoverStatusQuorumResetsAfterFailover(t *testing.T) {
	f := &testFailover{quorum: 1}
	status := newFailoverStatus(f)
	ctx := context.Background()

	require.Nil(t, status.report(ctx, "a"))
	require.Equal(t, int32(0), atomic.LoadInt32(&f.failovers))
	require.Nil(t, status.report(ctx, "b"))
	require.Equal(t, int32(1), atomic.LoadInt32(&f.failovers))

	// A single report about the next leader isn't a quorum.
	require.Nil(t, status.report(ctx, "a"))
	require.Equal(t, int32(1), atomic.LoadInt32(&f.failovers),
		"failed over again on a single report")
	require.Nil(t, status.report(ctx, "c"))
	require.Equal(t, int32(2), atomic.LoadInt32(&f.failovers))
	status.cancel()
}
