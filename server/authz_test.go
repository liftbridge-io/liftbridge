package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"os"
	"testing"
	"time"

	lift "github.com/liftbridge-io/go-liftbridge/v2"
	proto "github.com/liftbridge-io/liftbridge-api/v2/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// The authz tests use server/configs/authz/policy.csv: client1 may use stream
// foo and group g1; client2 may read foo and use plain cursors on it, but has
// no group permission.

func authzTestConfig(t *testing.T) *Config {
	fileConfig, err := NewConfig("./configs/tls-authz.yaml")
	require.NoError(t, err)
	config := getTestConfig("a", true, 5050)
	config.TLSCert = fileConfig.TLSCert
	config.TLSKey = fileConfig.TLSKey
	config.TLSClientAuth = fileConfig.TLSClientAuth
	config.TLSClientAuthCA = fileConfig.TLSClientAuthCA
	config.TLSClientAuthz = fileConfig.TLSClientAuthz
	config.TLSClientAuthzModel = fileConfig.TLSClientAuthzModel
	config.TLSClientAuthzPolicy = fileConfig.TLSClientAuthzPolicy
	config.CursorsStream.Partitions = 1
	return config
}

func authzTLSConfig(t *testing.T, name string) *tls.Config {
	ca, err := os.ReadFile("./configs/certs/ca-cert.pem")
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(ca))
	dir := "./configs/certs/client/client"
	if name == "client2" {
		dir = "./configs/certs/client2/client2"
	}
	cert, err := tls.LoadX509KeyPair(dir+"-cert.pem", dir+"-key.pem")
	require.NoError(t, err)
	return &tls.Config{ServerName: "localhost", Certificates: []tls.Certificate{cert}, RootCAs: pool}
}

// authzRawClient returns a raw gRPC API client authenticated as name.
func authzRawClient(t *testing.T, name string) proto.APIClient {
	conn, err := grpc.Dial("localhost:5050",
		grpc.WithTransportCredentials(credentials.NewTLS(authzTLSConfig(t, name))))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return proto.NewAPIClient(conn)
}

func requireCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, code, status.Code(err), err.Error())
}

func startAuthzServer(t *testing.T, config *Config) *Server {
	s := runServerWithConfig(t, config)
	t.Cleanup(func() { s.Stop() })
	getMetadataLeader(t, 10*time.Second, s)
	return s
}

func createAuthzStream(t *testing.T, name string) {
	c, err := lift.Connect([]string{"localhost:5050"}, lift.TLSConfig(authzTLSConfig(t, "client1")))
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.CreateStream(context.Background(), name, name))
}

// A denied group subscription must not replace the partition's current group
// member (issue #470): authorization runs before the subscription.
func TestAuthzDeniedGroupSubscribeKeepsMember(t *testing.T) {
	defer cleanupStorage(t)
	s := startAuthzServer(t, authzTestConfig(t))
	createAuthzStream(t, "foo")
	waitForPartition(t, 10*time.Second, "foo", 0, s)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// client1 subscribes as member c1 of g1.
	member, err := authzRawClient(t, "client1").Subscribe(ctx, &proto.SubscribeRequest{
		Stream:   "foo",
		Consumer: &proto.Consumer{GroupId: "g1", ConsumerId: "c1", GroupEpoch: 1},
	})
	require.NoError(t, err)
	_, err = member.Recv() // Empty message: subscription created.
	require.NoError(t, err)

	// client2 may read foo but isn't in g1: a higher epoch must not take over.
	intruder, err := authzRawClient(t, "client2").Subscribe(ctx, &proto.SubscribeRequest{
		Stream:   "foo",
		Consumer: &proto.Consumer{GroupId: "g1", ConsumerId: "c2", GroupEpoch: 100},
	})
	require.NoError(t, err)
	_, err = intruder.Recv()
	requireCode(t, err, codes.PermissionDenied)

	partition := s.metadata.GetPartition("foo", 0)
	require.NotNil(t, partition)
	consumer := partition.GetGroupConsumer("g1")
	require.NotNil(t, consumer)
	require.Equal(t, "c1", consumer.consumerID)

	// The member still receives messages.
	c1, err := lift.Connect([]string{"localhost:5050"}, lift.TLSConfig(authzTLSConfig(t, "client1")))
	require.NoError(t, err)
	defer c1.Close()
	_, err = c1.Publish(context.Background(), "foo", []byte("hello"))
	require.NoError(t, err)
	msg, err := member.Recv()
	require.NoError(t, err)
	require.Equal(t, []byte("hello"), msg.Value)
}

// A denied Subscribe with Resume must not resume a paused stream.
func TestAuthzDeniedSubscribeDoesNotResume(t *testing.T) {
	defer cleanupStorage(t)
	s := startAuthzServer(t, authzTestConfig(t))
	createAuthzStream(t, "foo")
	waitForPartition(t, 10*time.Second, "foo", 0, s)

	_, err := authzRawClient(t, "client1").PauseStream(context.Background(),
		&proto.PauseStreamRequest{Name: "foo"})
	require.NoError(t, err)

	sub, err := authzRawClient(t, "client2").Subscribe(context.Background(), &proto.SubscribeRequest{
		Stream:   "foo",
		Resume:   true,
		Consumer: &proto.Consumer{GroupId: "g1", ConsumerId: "c2", GroupEpoch: 1},
	})
	require.NoError(t, err)
	_, err = sub.Recv()
	requireCode(t, err, codes.PermissionDenied)

	time.Sleep(200 * time.Millisecond)
	partition := s.metadata.GetPartition("foo", 0)
	require.NotNil(t, partition)
	require.True(t, partition.IsPaused())
}

// Every consumer-group RPC needs ConsumerGroup on group:<id>; joining also
// needs Subscribe on every listed stream.
func TestAuthzConsumerGroupRPCs(t *testing.T) {
	defer cleanupStorage(t)
	s := startAuthzServer(t, authzTestConfig(t))
	createAuthzStream(t, "foo")
	waitForPartition(t, 10*time.Second, "foo", 0, s)
	ctx := context.Background()

	intruder := authzRawClient(t, "client2")
	_, err := intruder.JoinConsumerGroup(ctx, &proto.JoinConsumerGroupRequest{
		GroupId: "g1", ConsumerId: "c2", Streams: []string{"foo"}})
	requireCode(t, err, codes.PermissionDenied)
	_, err = intruder.LeaveConsumerGroup(ctx, &proto.LeaveConsumerGroupRequest{
		GroupId: "g1", ConsumerId: "c1"})
	requireCode(t, err, codes.PermissionDenied)
	_, err = intruder.FetchConsumerGroupAssignments(ctx, &proto.FetchConsumerGroupAssignmentsRequest{
		GroupId: "g1", ConsumerId: "c1"})
	requireCode(t, err, codes.PermissionDenied)
	_, err = intruder.ReportConsumerGroupCoordinator(ctx, &proto.ReportConsumerGroupCoordinatorRequest{
		GroupId: "g1", ConsumerId: "c1", Coordinator: "a"})
	requireCode(t, err, codes.PermissionDenied)

	member := authzRawClient(t, "client1")
	// client1 can't read bar, so it can't join with it.
	_, err = member.JoinConsumerGroup(ctx, &proto.JoinConsumerGroupRequest{
		GroupId: "g1", ConsumerId: "c1", Streams: []string{"foo", "bar"}})
	requireCode(t, err, codes.PermissionDenied)

	join, err := member.JoinConsumerGroup(ctx, &proto.JoinConsumerGroupRequest{
		GroupId: "g1", ConsumerId: "c1", Streams: []string{"foo"}})
	require.NoError(t, err)
	_, err = member.FetchConsumerGroupAssignments(ctx, &proto.FetchConsumerGroupAssignmentsRequest{
		GroupId: "g1", ConsumerId: "c1", Epoch: join.Epoch})
	require.NoError(t, err)
	_, err = member.ReportConsumerGroupCoordinator(ctx, &proto.ReportConsumerGroupCoordinatorRequest{
		GroupId: "g1", ConsumerId: "c1", Coordinator: join.Coordinator, Epoch: join.Epoch})
	if err != nil {
		require.NotEqual(t, codes.PermissionDenied, status.Code(err), err.Error())
	}
	_, err = member.LeaveConsumerGroup(ctx, &proto.LeaveConsumerGroupRequest{
		GroupId: "g1", ConsumerId: "c1"})
	require.NoError(t, err)
}

// A group's cursors (cursor id __group:<id>) need the group permission;
// plain cursors work without any __cursors policy line.
func TestAuthzGroupCursors(t *testing.T) {
	defer cleanupStorage(t)
	s := startAuthzServer(t, authzTestConfig(t))
	createAuthzStream(t, "foo")
	waitForPartition(t, 10*time.Second, "foo", 0, s)
	ctx := context.Background()

	intruder := authzRawClient(t, "client2")
	_, err := intruder.SetCursor(ctx, &proto.SetCursorRequest{
		Stream: "foo", CursorId: "__group:g1", Offset: 42})
	requireCode(t, err, codes.PermissionDenied)
	_, err = intruder.FetchCursor(ctx, &proto.FetchCursorRequest{
		Stream: "foo", CursorId: "__group:g1"})
	requireCode(t, err, codes.PermissionDenied)

	_, err = intruder.SetCursor(ctx, &proto.SetCursorRequest{
		Stream: "foo", CursorId: "plain", Offset: 3})
	require.NoError(t, err)
	resp, err := intruder.FetchCursor(ctx, &proto.FetchCursorRequest{
		Stream: "foo", CursorId: "plain"})
	require.NoError(t, err)
	require.Equal(t, int64(3), resp.Offset)

	member := authzRawClient(t, "client1")
	_, err = member.SetCursor(ctx, &proto.SetCursorRequest{
		Stream: "foo", CursorId: "__group:g1", Offset: 7})
	require.NoError(t, err)
	resp, err = member.FetchCursor(ctx, &proto.FetchCursorRequest{
		Stream: "foo", CursorId: "__group:g1"})
	require.NoError(t, err)
	require.Equal(t, int64(7), resp.Offset)
}

// Publish authorizes before looking the stream up, so a denied client can't
// tell existing streams from missing ones; denials are PermissionDenied, and
// PublishAsync error text has no gRPC prefix.
func TestAuthzPublishDenials(t *testing.T) {
	defer cleanupStorage(t)
	s := startAuthzServer(t, authzTestConfig(t))
	createAuthzStream(t, "foo")
	waitForPartition(t, 10*time.Second, "foo", 0, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	intruder := authzRawClient(t, "client2")
	_, err := intruder.Publish(ctx, &proto.PublishRequest{Stream: "missing", Value: []byte("x")})
	requireCode(t, err, codes.PermissionDenied)
	_, err = intruder.Publish(ctx, &proto.PublishRequest{Stream: "foo", Value: []byte("x")})
	requireCode(t, err, codes.PermissionDenied)

	stream, err := intruder.PublishAsync(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&proto.PublishRequest{
		Stream: "foo", Value: []byte("x"), CorrelationId: "1", AckPolicy: proto.AckPolicy_LEADER}))
	resp, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, resp.AsyncError)
	require.Equal(t, proto.PublishAsyncError_PERMISSION_DENIED, resp.AsyncError.Code)
	require.Equal(t, "The client is not authorized to call Publish on resource foo", resp.AsyncError.Message)
}

// With authz on, the server's own writes (activity events) don't go through
// client authorization.
func TestAuthzActivityStreamPublishes(t *testing.T) {
	defer cleanupStorage(t)
	config := authzTestConfig(t)
	config.ActivityStream.Enabled = true
	config.ActivityStream.PublishTimeout = time.Second
	s := startAuthzServer(t, config)
	waitForPartition(t, 10*time.Second, activityStream, 0, s)
	createAuthzStream(t, "foo")

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if p := s.metadata.GetPartition(activityStream, 0); p != nil && p.log.NewestOffset() >= 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no activity event was published with authorization enabled")
}

// Clients can't publish to reserved streams; the server writes them itself.
func TestPublishToReservedStreamRejected(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	config.CursorsStream.Partitions = 1
	s := runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)
	waitForPartition(t, 10*time.Second, cursorsStream, 0, s)

	conn, err := grpc.Dial("localhost:5050", grpc.WithInsecure())
	require.NoError(t, err)
	defer conn.Close()
	api := proto.NewAPIClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = api.Publish(ctx, &proto.PublishRequest{Stream: cursorsStream, Value: []byte("forged")})
	requireCode(t, err, codes.InvalidArgument)

	stream, err := api.PublishAsync(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&proto.PublishRequest{
		Stream: cursorsStream, Value: []byte("forged"), CorrelationId: "1", AckPolicy: proto.AckPolicy_LEADER}))
	resp, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, resp.AsyncError)
	require.Equal(t, proto.PublishAsyncError_BAD_REQUEST, resp.AsyncError.Code)

	// Cursors still work: the server writes __cursors internally.
	_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Subject: "foo", Name: "foo"})
	require.NoError(t, err)
	waitForPartition(t, 10*time.Second, "foo", 0, s)
	_, err = api.SetCursor(ctx, &proto.SetCursorRequest{Stream: "foo", CursorId: "c", Offset: 1})
	require.NoError(t, err)
}

func TestEnsureAuthorizationPermissionCodes(t *testing.T) {
	config := NewDefaultConfig()
	config.TLSClientAuthz = true
	a := &apiServer{Server: New(config)}
	// No client identity in the context.
	requireCode(t, a.ensureAuthorizationPermission(context.Background(), "foo", "Publish"),
		codes.Unauthenticated)

	config.TLSClientAuthz = false
	require.NoError(t, a.ensureAuthorizationPermission(context.Background(), "foo", "Publish"))
}

// Client-chosen NATS subjects can't reach the cluster's internal subjects
// (forging cursors, reading Raft/replication traffic), and reserved streams
// can't be paused or made readonly by clients.
func TestClientSubjectsCantReachInternalSubjects(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	config.CursorsStream.Partitions = 1
	s := runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)
	waitForPartition(t, 10*time.Second, cursorsStream, 0, s)

	conn, err := grpc.Dial("localhost:5050", grpc.WithInsecure())
	require.NoError(t, err)
	defer conn.Close()
	api := proto.NewAPIClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ns := config.Clustering.Namespace

	for _, subject := range []string{ns + ".cursors", ns + ".activity", ns + ".>", ">", "*.cursors", ns} {
		_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "mine", Subject: subject})
		requireCode(t, err, codes.InvalidArgument)
	}
	// "*" itself is fine, but its partition subjects ("*.1") would reach them.
	_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "mine", Subject: "*", Partitions: 2})
	requireCode(t, err, codes.InvalidArgument)

	_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "foo", Subject: "foo"})
	require.NoError(t, err)
	waitForPartition(t, 10*time.Second, "foo", 0, s)
	_, err = api.Publish(ctx, &proto.PublishRequest{Stream: "foo", Value: []byte("x"),
		AckInbox: ns + ".cursors", AckPolicy: proto.AckPolicy_LEADER})
	requireCode(t, err, codes.InvalidArgument)
	_, err = api.PublishToSubject(ctx, &proto.PublishToSubjectRequest{Subject: ns + ".activity", Value: []byte("x")})
	requireCode(t, err, codes.InvalidArgument)
	_, err = api.PublishToSubject(ctx, &proto.PublishToSubjectRequest{Subject: "foo", Value: []byte("x"),
		AckInbox: ns + ".cursors"})
	requireCode(t, err, codes.InvalidArgument)

	_, err = api.PauseStream(ctx, &proto.PauseStreamRequest{Name: cursorsStream})
	requireCode(t, err, codes.InvalidArgument)
	_, err = api.SetStreamReadonly(ctx, &proto.SetStreamReadonlyRequest{Name: cursorsStream, Readonly: true})
	requireCode(t, err, codes.InvalidArgument)
}

// With authorization enabled, a stream can't take another stream's subjects
// or use wildcards (permissions are per stream name), and an ack inbox can't
// point at another stream. Re-creating a stream still returns AlreadyExists.
func TestAuthzStreamSubjects(t *testing.T) {
	defer cleanupStorage(t)
	s := startAuthzServer(t, authzTestConfig(t))
	createAuthzStream(t, "foo")
	waitForPartition(t, 10*time.Second, "foo", 0, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	api := authzRawClient(t, "client1")

	// client1 may create "bar", but not on foo's subject or a wildcard.
	_, err := api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "bar", Subject: "foo"})
	requireCode(t, err, codes.InvalidArgument)
	_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "bar", Subject: "baz.*"})
	requireCode(t, err, codes.InvalidArgument)
	_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "bar", Subject: "*"})
	requireCode(t, err, codes.InvalidArgument)
	_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "foo", Subject: "foo"})
	requireCode(t, err, codes.AlreadyExists)
	_, err = api.CreateStream(ctx, &proto.CreateStreamRequest{Name: "bar", Subject: "bar"})
	require.NoError(t, err)

	_, err = api.Publish(ctx, &proto.PublishRequest{Stream: "foo", Value: []byte("x"),
		AckInbox: "bar", AckPolicy: proto.AckPolicy_LEADER})
	requireCode(t, err, codes.InvalidArgument)
}
