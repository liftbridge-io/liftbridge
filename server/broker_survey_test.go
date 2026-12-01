package server

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
)

func apiClient(t *testing.T, port int, opts ...grpc.DialOption) proto.APIClient {
	opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	conn, err := grpc.NewClient(fmt.Sprintf("passthrough:///localhost:%d", port), opts...)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return proto.NewAPIClient(conn)
}

func brokerIDs(resp *proto.FetchMetadataResponse) []string {
	ids := make([]string, 0, len(resp.Brokers))
	for _, b := range resp.Brokers {
		ids = append(ids, b.Id)
	}
	sort.Strings(ids)
	return ids
}

// fetchMetadata calls FetchMetadata with the given deadline and returns the
// response and how long it took.
func fetchMetadata(t *testing.T, c proto.APIClient, deadline time.Duration, streams ...string) (
	*proto.FetchMetadataResponse, time.Duration) {

	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	start := time.Now()
	resp, err := c.FetchMetadata(ctx, &proto.FetchMetadataRequest{Streams: streams})
	require.NoError(t, err)
	return resp, time.Since(start)
}

func runSurveyCluster(t *testing.T) (*Server, *Server, *Server) {
	s1 := runServerWithConfig(t, getTestConfig("a", true, 5050))
	s2 := runServerWithConfig(t, getTestConfig("b", false, 5051))
	s3 := runServerWithConfig(t, getTestConfig("c", false, 5052))
	getMetadataLeader(t, 10*time.Second, s1, s2, s3)
	waitForRoutes(t, 10*time.Second, s1, "b", "c")
	return s1, s2, s3
}

// A member that is down isn't waited for (its route dropped) and isn't
// listed, and partition ISRs only name listed brokers.
func TestFetchMetadataMemberDown(t *testing.T) {
	defer cleanupStorage(t)
	s1, s2, s3 := runSurveyCluster(t)
	defer s1.Stop()
	defer s2.Stop()

	c := apiClient(t, 5050)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := c.CreateStream(ctx, &proto.CreateStreamRequest{Name: "foo", ReplicationFactor: 3, Partitions: 1})
	require.NoError(t, err)
	waitForPartition(t, 10*time.Second, "foo", 0, s1, s2, s3)

	resp, _ := fetchMetadata(t, c, 30*time.Second, "foo")
	require.Equal(t, []string{"a", "b", "c"}, brokerIDs(resp))

	s3.Stop()
	require.Eventually(t, func() bool {
		members, routed, ok := s1.meshState()
		return ok && members["c"] && !routed["c"]
	}, 10*time.Second, 50*time.Millisecond)
	time.Sleep(2 * clusterViewMaxAge)

	resp, took := fetchMetadata(t, c, 30*time.Second, "foo")
	require.Less(t, took, time.Second, "waited for a member that's down")
	require.Equal(t, []string{"a", "b"}, brokerIDs(resp))
	for _, id := range resp.StreamMetadata[0].Partitions[0].Isr {
		require.NotEqual(t, "c", id, "ISR names a broker that isn't listed")
	}
}

// A member that is reachable but doesn't answer delays a caller only until
// shortly before its deadline (the caller gets the brokers that answered),
// and at most defaultFetchBrokerInfoTimeout without a deadline. The result is
// reused only briefly, so the member is listed soon after it answers again.
func TestFetchMetadataSilentMember(t *testing.T) {
	defer cleanupStorage(t)
	s1, s2, s3 := runSurveyCluster(t)
	defer s1.Stop()
	defer s2.Stop()
	defer s3.Stop()

	s3.ignoreServerInfoRequests.Store(true)
	c := apiClient(t, 5050)

	resp, took := fetchMetadata(t, c, time.Second)
	require.Less(t, took, time.Second, "answered after the caller's deadline")
	require.Equal(t, []string{"a", "b"}, brokerIDs(resp))

	// Without a deadline (gRPC sends none), the survey's own timeout applies.
	start := time.Now()
	resp2, err := c.FetchMetadata(context.Background(), &proto.FetchMetadataRequest{})
	require.NoError(t, err)
	require.Less(t, time.Since(start), defaultFetchBrokerInfoTimeout+time.Second)
	require.Equal(t, []string{"a", "b"}, brokerIDs(resp2))

	s3.ignoreServerInfoRequests.Store(false)
	require.Eventually(t, func() bool {
		resp, _ := fetchMetadata(t, c, 10*time.Second)
		return len(resp.Brokers) == 3
	}, partialBrokerCacheMaxAge+2*defaultFetchBrokerInfoTimeout, 200*time.Millisecond)
}

// Concurrent FetchMetadata calls share one survey.
func TestFetchMetadataSharesSurvey(t *testing.T) {
	defer cleanupStorage(t)
	s1, s2, s3 := runSurveyCluster(t)
	defer s1.Stop()
	defer s2.Stop()
	defer s3.Stop()

	// A silent member keeps the survey running while the calls arrive.
	s3.ignoreServerInfoRequests.Store(true)
	c := apiClient(t, 5050)
	before := s1.metadata.surveysStarted.Load()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fetchMetadata(t, c, 10*time.Second)
		}()
	}
	wg.Wait()
	require.Equal(t, int64(1), s1.metadata.surveysStarted.Load()-before)
}

// Clients may ping as often as every clientKeepaliveMinTime without being
// disconnected. gRPC clients can't ping more often than every 10s, and a
// server with gRPC's default policy (5 min) answers the third such ping with
// GOAWAY, so this takes about 45s.
func TestClientKeepalivePermitted(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 45s")
	}
	defer cleanupStorage(t)

	s := runServerWithConfig(t, getTestConfig("a", true, 5050))
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)

	c := apiClient(t, 5050, grpc.WithKeepaliveParams(keepalive.ClientParameters{
		Time:                10 * time.Second,
		Timeout:             5 * time.Second,
		PermitWithoutStream: true,
	}))
	stream, err := c.PublishAsync(context.Background())
	require.NoError(t, err)
	errs := make(chan error, 1)
	go func() {
		_, err := stream.Recv()
		errs <- err
	}()
	select {
	case err := <-errs:
		t.Fatalf("stream ended while pinging: %v", err)
	case <-time.After(45 * time.Second):
	}
}
