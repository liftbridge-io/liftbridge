package server

import (
	"context"
	"sync"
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

// lockingFailover takes a lock to compute its quorum, as the partition
// failover takes the metadata store's lock to read the ISR size.
type lockingFailover struct {
	testFailover
	mu *sync.RWMutex
}

func (f *lockingFailover) Quorum() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.quorum
}

// Ensure report doesn't hold the failover's lock while computing the quorum:
// code holding the lock the quorum needs (the metadata store's) cancels
// failovers, which takes the failover's lock.
func TestFailoverStatusReportDoesNotDeadlockWithCancel(t *testing.T) {
	var mu sync.RWMutex
	f := &lockingFailover{testFailover: testFailover{quorum: 5}, mu: &mu}
	fs := newFailoverStatus(f)

	mu.Lock() // Held like LostLeadership holds the metadata lock.
	reported := make(chan struct{})
	go func() {
		fs.report(context.Background(), "a")
		close(reported)
	}()
	time.Sleep(50 * time.Millisecond) // Let report block on the quorum.

	cancelled := make(chan struct{})
	go func() {
		fs.cancel()
		close(cancelled)
	}()
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("cancel blocked behind a report waiting for the quorum lock")
	}
	mu.Unlock()
	<-reported
	fs.cancel()
}
