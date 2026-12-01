package liftbridge

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestConnectNoAddrs(t *testing.T) {
	_, err := Connect(nil)
	require.Error(t, err)
}

func TestCreateStream(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockCreateStreamError(status.Error(codes.AlreadyExists, "stream already exists"))

	err = client.CreateStream(context.Background(), "bar", ReplicationFactor(2))
	require.Equal(t, ErrStreamExists, err)
	req := server.GetCreateStreamRequests()[0]
	require.Equal(t, "bar", req.Name)
	require.Equal(t, int32(2), req.ReplicationFactor)
	require.Equal(t, int32(0), req.Partitions)

	server.SetupMockCreateStreamError(nil)
	server.SetupMockCreateStreamResponse(new(proto.CreateStreamResponse))

	require.NoError(t, client.CreateStream(context.Background(), "bar",
		MaxReplication(), Partitions(3)))
	req = server.GetCreateStreamRequests()[1]
	require.Equal(t, "bar", req.Name)
	require.Equal(t, int32(-1), req.ReplicationFactor)
	require.Equal(t, int32(3), req.Partitions)

	err = client.CreateStream(context.Background(), "bar", Partitions(-1))
	require.Error(t, err)
}

func TestDeleteStream(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockDeleteStreamError(status.Error(codes.NotFound, "stream not found"))

	err = client.DeleteStream(context.Background(), "foo")
	require.Equal(t, ErrNoSuchStream, err)
	require.Equal(t, "foo", server.GetDeleteStreamRequests()[0].Name)

	server.SetupMockDeleteStreamError(nil)
	server.SetupMockDeleteStreamResponse(new(proto.DeleteStreamResponse))

	require.NoError(t, client.DeleteStream(context.Background(), "foo"))
	require.Equal(t, "foo", server.GetDeleteStreamRequests()[1].Name)
}

func TestPauseStream(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockPauseStreamError(status.Error(codes.NotFound, "stream not found"))

	err = client.PauseStream(context.Background(), "foo")
	require.Equal(t, ErrNoSuchPartition, err)
	req := server.GetPauseStreamRequests()[0]
	require.Equal(t, "foo", req.Name)
	require.Equal(t, []int32(nil), req.Partitions)
	require.False(t, req.ResumeAll)

	server.SetupMockPauseStreamError(nil)
	server.SetupMockPausetreamResponse(new(proto.PauseStreamResponse))

	require.NoError(t, client.PauseStream(context.Background(), "foo",
		PausePartitions(0, 1), ResumeAll()))
	req = server.GetPauseStreamRequests()[1]
	require.Equal(t, "foo", req.Name)
	require.Equal(t, []int32{0, 1}, req.Partitions)
	require.True(t, req.ResumeAll)
}

func TestSetStreamReadonly(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockSetStreamReadonlyError(status.Error(codes.NotFound, "stream not found"))

	err = client.SetStreamReadonly(context.Background(), "foo")
	require.Equal(t, ErrNoSuchPartition, err)
	req := server.GetSetStreamReadonlyRequests()[0]
	require.Equal(t, "foo", req.Name)
	require.Equal(t, []int32(nil), req.Partitions)
	require.True(t, req.Readonly)

	server.SetupMockSetStreamReadonlyError(nil)
	server.SetupMockSetStreamReadonlyResponse(new(proto.SetStreamReadonlyResponse))

	require.NoError(t, client.SetStreamReadonly(context.Background(), "foo",
		ReadonlyPartitions(0, 1), Readonly(false)))
	req = server.GetSetStreamReadonlyRequests()[1]
	require.Equal(t, "foo", req.Name)
	require.Equal(t, []int32{0, 1}, req.Partitions)
	require.False(t, req.Readonly)
}

func TestSubscribe(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)
	timestamp := time.Now().UnixNano()
	messages := []*proto.Message{
		{
			Offset:    0,
			Key:       []byte("key"),
			Value:     []byte("value"),
			Timestamp: timestamp,
			Stream:    "foo",
			Partition: 0,
			Headers:   map[string][]byte{"foo": []byte("bar")},
		},
	}
	server.SetupMockSubscribeMessages(messages)

	ch := make(chan *Message)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		require.NoError(t, err)
		ch <- msg
	})
	require.NoError(t, err)

	select {
	case msg := <-ch:
		require.Equal(t, int64(0), msg.Offset())
		require.Equal(t, []byte("key"), msg.Key())
		require.Equal(t, []byte("value"), msg.Value())
		require.Equal(t, time.Unix(0, timestamp), msg.Timestamp())
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, msg.Headers())
	case <-time.After(2 * time.Second):
		t.Fatal("Did not receive expected message")
	}

	req := server.GetSubscribeRequests()[0]
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, proto.StartPosition_NEW_ONLY, req.StartPosition)
	require.False(t, req.ReadISRReplica)
}

func TestSubscribeNoKnownPartition(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {}, Partition(1))
	require.Error(t, err)
	require.Equal(t, "no known partition", err.Error())

	require.Len(t, server.GetSubscribeRequests(), 0)
}

func TestSubscribeNoPartition(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)
	server.SetupMockSubscribeError(status.Error(codes.NotFound, "No such partition"))

	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {},
		StartAtOffset(3), ReadISRReplica())
	require.Equal(t, ErrNoSuchPartition, err)

	req := server.GetSubscribeRequests()[0]
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, proto.StartPosition_OFFSET, req.StartPosition)
	require.Equal(t, int64(3), req.StartOffset)
	require.True(t, req.ReadISRReplica)
}

func TestSubscribeNoKnownStream(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {})
	require.Error(t, err)
	require.Equal(t, "no known stream", err.Error())

	require.Len(t, server.GetSubscribeRequests(), 0)
}

func TestSubscribeNoLeader(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Replicas: []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {})
	require.Error(t, err)
	require.Equal(t, "no known leader for partition", err.Error())

	require.Len(t, server.GetSubscribeRequests(), 0)
}

func TestSubscribeNotLeaderRetry(t *testing.T) {
	server := newMockServer()
	server.SetAutoClearError()

	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)
	timestamp := time.Now().UnixNano()
	messages := []*proto.Message{
		{
			Offset:    0,
			Key:       []byte("key"),
			Value:     []byte("value"),
			Timestamp: timestamp,
			Stream:    "foo",
			Partition: 0,
			Headers:   map[string][]byte{"foo": []byte("bar")},
		},
	}

	server.SetupMockSubscribeError(status.Error(codes.FailedPrecondition, "not leader"))
	server.SetupMockSubscribeMessages(messages)

	ch := make(chan *Message)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		require.NoError(t, err)
		ch <- msg
	}, StartAtEarliestReceived())
	require.NoError(t, err)

	select {
	case msg := <-ch:
		require.Equal(t, int64(0), msg.Offset())
		require.Equal(t, []byte("key"), msg.Key())
		require.Equal(t, []byte("value"), msg.Value())
		require.Equal(t, time.Unix(0, timestamp), msg.Timestamp())
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, msg.Headers())
	case <-time.After(2 * time.Second):
		t.Fatal("Did not receive expected message")
	}

	req := server.GetSubscribeRequests()[0]
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, proto.StartPosition_EARLIEST, req.StartPosition)
	require.False(t, req.ReadISRReplica)
}

func TestSubscribeResubscribe(t *testing.T) {
	server := newMockServer()

	server.SetAutoClearError()

	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)
	timestamp := time.Now().UnixNano()
	messages := []*proto.Message{
		{
			Offset:    0,
			Key:       []byte("key"),
			Value:     []byte("value"),
			Timestamp: timestamp,
			Stream:    "foo",
			Partition: 0,
			Headers:   map[string][]byte{"foo": []byte("bar")},
		},
	}

	server.SetupMockSubscribeAsyncError(status.Error(codes.Unavailable, "temporarily unavailable"))
	server.SetupMockSubscribeMessages(messages)

	ch := make(chan *Message)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		require.NoError(t, err)
		ch <- msg
	}, StartAtTimeDelta(time.Minute))
	require.NoError(t, err)

	select {
	case msg := <-ch:
		require.Equal(t, int64(0), msg.Offset())
		require.Equal(t, []byte("key"), msg.Key())
		require.Equal(t, []byte("value"), msg.Value())
		require.Equal(t, time.Unix(0, timestamp), msg.Timestamp())
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, msg.Headers())
	case <-time.After(2 * time.Second):
		t.Fatal("Did not receive expected message")
	}

	req := server.GetSubscribeRequests()[0]
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, proto.StartPosition_TIMESTAMP, req.StartPosition)
	require.False(t, req.ReadISRReplica)
}

func TestSubscribeStreamDeleted(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockSubscribeAsyncError(status.Error(codes.NotFound, "stream deleted"))

	timestamp := time.Now()
	ch := make(chan error)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		ch <- err
	}, StartAtTime(timestamp))
	require.NoError(t, err)

	select {
	case err := <-ch:
		require.Equal(t, ErrStreamDeleted, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Did not receive expected message")
	}

	req := server.GetSubscribeRequests()[0]
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, proto.StartPosition_TIMESTAMP, req.StartPosition)
	require.Equal(t, timestamp.UnixNano(), req.StartTimestamp)
	require.False(t, req.ReadISRReplica)
}

func TestSubscribePartitionPaused(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockSubscribeAsyncError(status.Error(codes.FailedPrecondition, "partition paused"))

	ch := make(chan error)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		ch <- err
	})
	require.NoError(t, err)

	select {
	case err := <-ch:
		require.Equal(t, ErrPartitionPaused, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Did not receive expected message")
	}

	req := server.GetSubscribeRequests()[0]
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, proto.StartPosition_NEW_ONLY, req.StartPosition)
	require.False(t, req.ReadISRReplica)
}

func TestSubscribeServerUnavailableRetry(t *testing.T) {
	server := newMockServer()
	server.SetAutoClearError()

	defer server.Stop(t)
	port := server.Start(t)

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	// Stop the server.
	server.Stop(t)
	server = newMockServer()
	server.SetAutoClearError()
	defer server.Stop(t)

	server.SetupMockFetchMetadataResponse(metadataResp)
	timestamp := time.Now().UnixNano()
	messages := []*proto.Message{
		{
			Offset:    0,
			Key:       []byte("key"),
			Value:     []byte("value"),
			Timestamp: timestamp,
			Stream:    "foo",
			Partition: 0,
			Headers:   map[string][]byte{"foo": []byte("bar")},
		},
	}

	server.SetupMockSubscribeAsyncError(status.Error(codes.Unavailable, "temporarily unavailable"))
	server.SetupMockSubscribeMessages(messages)

	// Delay the start until after the subscribe call to force a retry.
	go func() {
		time.Sleep(50 * time.Millisecond)
		server.StartOnPort(t, port)
	}()

	ch := make(chan *Message)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		require.NoError(t, err)
		ch <- msg
	}, StartAtLatestReceived())
	require.NoError(t, err)

	select {
	case msg := <-ch:
		require.Equal(t, int64(0), msg.Offset())
		require.Equal(t, []byte("key"), msg.Key())
		require.Equal(t, []byte("value"), msg.Value())
		require.Equal(t, time.Unix(0, timestamp), msg.Timestamp())
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, msg.Headers())
	case <-time.After(2 * time.Second):
		t.Fatal("Did not receive expected message")
	}

	req := server.GetSubscribeRequests()[0]
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, proto.StartPosition_LATEST, req.StartPosition)
	require.False(t, req.ReadISRReplica)
}

func TestSubscribeInvalidPartition(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {}, Partition(-1))
	require.Error(t, err)

	require.Len(t, server.GetSubscribeRequests(), 0)
}

func TestPublish(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	expectedAck := &proto.Ack{
		Stream:    "foo",
		Offset:    0,
		AckPolicy: proto.AckPolicy_LEADER,
	}

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: expectedAck})

	ack, err := client.Publish(context.Background(), "foo", []byte("hello"))
	require.NoError(t, err)
	require.Equal(t, expectedAck.Stream, ack.Stream())
	require.Equal(t, expectedAck.Offset, ack.Offset())
	require.Equal(t, server.GetPublishAsyncRequests()[0].CorrelationId, ack.CorrelationID())
	require.Equal(t, AckPolicy(expectedAck.AckPolicy), ack.AckPolicy())

	req := server.GetPublishAsyncRequests()[0]
	require.Equal(t, []byte(nil), req.Key)
	require.Equal(t, []byte("hello"), req.Value)
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, map[string][]byte(nil), req.Headers)
	require.NotEqual(t, "", req.CorrelationId)
	require.Equal(t, proto.AckPolicy_LEADER, req.AckPolicy)
}

func TestPublishAckPolicyNone(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	_, err = client.Publish(context.Background(), "foo", []byte("hello"), AckPolicyNone())
	require.NoError(t, err)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if len(server.GetPublishAsyncRequests()) == 0 {
			continue
		}
		break
	}

	req := server.GetPublishAsyncRequests()[0]
	require.Equal(t, []byte(nil), req.Key)
	require.Equal(t, []byte("hello"), req.Value)
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, map[string][]byte(nil), req.Headers)
	require.NotEqual(t, "", req.CorrelationId)
	require.Equal(t, proto.AckPolicy_NONE, req.AckPolicy)
}

func TestPublishAckTimeout(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)},
		AckWaitTime(time.Nanosecond))
	require.NoError(t, err)
	defer client.Close()

	_, err = client.Publish(context.Background(), "foo", []byte("hello"))
	require.Equal(t, ErrAckTimeout, err)
}

func TestPublishAsync(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	expectedAck := &proto.Ack{
		Stream:    "foo",
		Offset:    0,
		AckPolicy: proto.AckPolicy_LEADER,
	}

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: expectedAck})

	ackC := make(chan *Ack)
	err = client.PublishAsync(context.Background(), "foo", []byte("hello"),
		func(ack *Ack, err error) {
			require.NoError(t, err)
			ackC <- ack
		},
	)
	require.NoError(t, err)

	select {
	case ack := <-ackC:
		require.Equal(t, expectedAck.Stream, ack.Stream())
		require.Equal(t, expectedAck.Offset, ack.Offset())
		require.Equal(t, server.GetPublishAsyncRequests()[0].CorrelationId, ack.CorrelationID())
		require.Equal(t, AckPolicy(expectedAck.AckPolicy), ack.AckPolicy())
	case <-time.After(time.Second):
		t.Fatal("Did not receive expected ack")
	}

	req := server.GetPublishAsyncRequests()[0]
	require.Equal(t, []byte(nil), req.Key)
	require.Equal(t, []byte("hello"), req.Value)
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, map[string][]byte(nil), req.Headers)
	require.NotEqual(t, "", req.CorrelationId)
	require.Equal(t, proto.AckPolicy_LEADER, req.AckPolicy)
}

// Ensure concurrent PublishAsync calls on one client (sharing the broker's
// PublishAsync stream) all complete: gRPC streams don't allow concurrent sends.
func TestPublishAsyncConcurrent(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	const (
		publishers = 32
		each       = 20
	)
	value := make([]byte, 4096)
	var wg sync.WaitGroup
	acks := make(chan error, publishers*each)
	for i := 0; i < publishers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				err := client.PublishAsync(context.Background(), "foo", value, func(ack *Ack, err error) {
					acks <- err
				})
				if err != nil {
					acks <- err
				}
			}
		}()
	}
	sent := make(chan struct{})
	go func() {
		wg.Wait()
		close(sent)
	}()
	select {
	case <-sent:
	case <-time.After(10 * time.Second):
		t.Fatal("publishes blocked")
	}
	for i := 0; i < publishers*each; i++ {
		select {
		case err := <-acks:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatalf("received %d of %d acks", i, publishers*each)
		}
	}
}

func TestPublishAsyncAckTimeout(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	errorC := make(chan error)
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	err = client.PublishAsync(ctx, "foo", []byte("hello"),
		func(ack *Ack, err error) {
			errorC <- err
		},
	)
	require.NoError(t, err)

	select {
	case err := <-errorC:
		require.Equal(t, ErrAckTimeout, err)
	case <-time.After(time.Second):
		t.Fatal("Did not receive expected error")
	}
}

func TestPublishAsyncPartitionNotFound(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{
		// The server also sends an empty Ack, for old clients.
		Ack: &proto.Ack{},
		AsyncError: &proto.PublishAsyncError{
			Code:    proto.PublishAsyncError_NOT_FOUND,
			Message: "partition not found",
		},
	})

	errorC := make(chan error)
	err = client.PublishAsync(context.Background(), "foo", []byte("hello"),
		func(ack *Ack, err error) {
			if ack != nil {
				err = fmt.Errorf("unexpected ack %+v with error %v", ack, err)
			}
			errorC <- err
		})
	require.NoError(t, err)

	select {
	case err := <-errorC:
		require.Equal(t, ErrNoSuchPartition, err)
	case <-time.After(time.Second):
		t.Fatal("Did not receive expected error")
	}
}

func TestPublishAsyncReadonlyPartition(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{
		AsyncError: &proto.PublishAsyncError{
			Code:    proto.PublishAsyncError_READONLY,
			Message: "partition is readonly",
		},
	})

	errorC := make(chan error)
	err = client.PublishAsync(context.Background(), "foo", []byte("hello"),
		func(ack *Ack, err error) {
			errorC <- err
		})
	require.NoError(t, err)

	select {
	case err := <-errorC:
		require.Equal(t, ErrReadonlyPartition, err)
	case <-time.After(time.Second):
		t.Fatal("Did not receive expected error")
	}
}

func TestPublishAsyncInternalError(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{
		AsyncError: &proto.PublishAsyncError{
			Code:    proto.PublishAsyncError_UNKNOWN,
			Message: "internal error",
		},
	})

	errorC := make(chan error)
	err = client.PublishAsync(context.Background(), "foo", []byte("hello"),
		func(ack *Ack, err error) {
			errorC <- err
		})
	require.NoError(t, err)

	select {
	case err := <-errorC:
		require.Error(t, err)
		require.Equal(t, "internal error", err.Error())
	case <-time.After(time.Second):
		t.Fatal("Did not receive expected error")
	}
}

func TestPublishAsyncReconnect(t *testing.T) {
	server := newMockServer()
	server.SetAutoClearError()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))
	server.SetupMockPublishAsyncError(status.Error(codes.Unavailable, "disconnected"))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	expectedAck := &proto.Ack{
		Stream:    "foo",
		Offset:    0,
		AckPolicy: proto.AckPolicy_LEADER,
	}

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: expectedAck})

	ackC := make(chan *Ack)
	err = client.PublishAsync(context.Background(), "foo", []byte("hello"),
		func(ack *Ack, err error) {
			require.NoError(t, err)
			ackC <- ack
		},
	)
	require.NoError(t, err)

	select {
	case ack := <-ackC:
		require.Equal(t, expectedAck.Stream, ack.Stream())
		require.Equal(t, expectedAck.Offset, ack.Offset())
		require.Equal(t, server.GetPublishAsyncRequests()[0].CorrelationId, ack.CorrelationID())
		require.Equal(t, AckPolicy(expectedAck.AckPolicy), ack.AckPolicy())
	case <-time.After(time.Second):
		t.Fatal("Did not receive expected ack")
	}

	req := server.GetPublishAsyncRequests()[0]
	require.Equal(t, []byte(nil), req.Key)
	require.Equal(t, []byte("hello"), req.Value)
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(0), req.Partition)
	require.Equal(t, map[string][]byte(nil), req.Headers)
	require.NotEqual(t, "", req.CorrelationId)
	require.Equal(t, proto.AckPolicy_LEADER, req.AckPolicy)
}

func TestPublishToPartition(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	expectedAck := &proto.Ack{
		Stream:        "foo",
		Offset:        0,
		CorrelationId: "123",
		AckPolicy:     proto.AckPolicy_ALL,
	}

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: expectedAck})

	ack, err := client.Publish(context.Background(), "foo", []byte("hello"),
		ToPartition(1), Key([]byte("key")), AckPolicyAll(), Header("foo", []byte("bar")))

	require.NoError(t, err)
	require.Equal(t, expectedAck.Stream, ack.Stream())
	require.Equal(t, expectedAck.Offset, ack.Offset())
	require.Equal(t, server.GetPublishAsyncRequests()[0].CorrelationId, ack.CorrelationID())
	require.Equal(t, AckPolicy(expectedAck.AckPolicy), ack.AckPolicy())

	req := server.GetPublishAsyncRequests()[0]
	require.Equal(t, []byte("key"), req.Key)
	require.Equal(t, []byte("hello"), req.Value)
	require.Equal(t, "foo", req.Stream)
	require.Equal(t, int32(1), req.Partition)
	require.Equal(t, map[string][]byte{"foo": []byte("bar")}, req.Headers)
	require.NotEqual(t, "", req.CorrelationId)
	require.Equal(t, proto.AckPolicy_ALL, req.AckPolicy)
}

func TestPublishRoundRobin(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
				1: {
					Id:       1,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{
		Ack: &proto.Ack{},
	})
	_, err = client.Publish(context.Background(), "foo", []byte("hello"),
		PartitionByRoundRobin())
	require.NoError(t, err)

	_, err = client.Publish(context.Background(), "foo", []byte("hello"),
		PartitionByRoundRobin())
	require.NoError(t, err)

	for i := 0; i < 2; i++ {
		req := server.GetPublishAsyncRequests()[i]
		require.Equal(t, []byte(nil), req.Key)
		require.Equal(t, []byte("hello"), req.Value)
		require.Equal(t, "foo", req.Stream)
		require.Equal(t, int32(i), req.Partition)
		require.Equal(t, map[string][]byte(nil), req.Headers)
		require.NotEqual(t, "", req.CorrelationId)
		require.Equal(t, proto.AckPolicy_LEADER, req.AckPolicy)
	}
}

func TestFetchMetadata(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:             "a",
			Host:           "localhost",
			Port:           int32(port),
			LeaderCount:    1,
			PartitionCount: 1,
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadata, err := client.FetchMetadata(context.Background())
	require.NoError(t, err)
	require.Len(t, metadata.Brokers(), 1)
	broker := metadata.Brokers()[0]
	require.Equal(t, "a", broker.ID())
	require.Equal(t, "localhost", broker.Host())
	require.Equal(t, int32(port), broker.Port())
	require.Equal(t, fmt.Sprintf("localhost:%d", port), broker.Addr())

	stream := metadata.GetStream("foo")
	require.NotNil(t, stream)
	require.Equal(t, "foo", stream.Name())
	require.Len(t, stream.Partitions(), 1)
	partition := stream.GetPartition(0)
	require.NotNil(t, partition)
	require.Equal(t, int32(0), partition.ID())
	require.Equal(t, []*BrokerInfo{broker}, partition.Replicas())
	require.Equal(t, []*BrokerInfo{broker}, partition.ISR())
	require.Equal(t, broker, partition.Leader())
	require.Equal(t, false, partition.Paused())

	req := server.GetFetchMetadataRequests()[0]
	require.Equal(t, []string(nil), req.Streams)
}

func TestSubscribeDisconnectError(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)}, ResubscribeWaitTime(0))
	require.NoError(t, err)

	ch := make(chan error)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		ch <- err
	})

	server.Stop(t)

	select {
	case err := <-ch:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Did not receive expected error")
	}
}

func TestResubscribeFail(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)},
		ResubscribeWaitTime(time.Millisecond))

	ch := make(chan error)
	err = client.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		ch <- err
	})
	require.NoError(t, err)

	server.Stop(t)

	select {
	case err := <-ch:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Did not receive expected error")
	}
}

func TestConnectionContextDeadlineExceeded(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	// Use a context with an already exceeded deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()

	_, err := ConnectCtx(ctx, []string{fmt.Sprintf("localhost:%d", port)})
	require.Equal(t, context.DeadlineExceeded, err)
}

func TestStreamOptionsNewRequest(t *testing.T) {
	var (
		retentionMaxBytes             = int64(1024)
		retentionMaxMessages          = int64(10)
		retentionMaxAge               = time.Hour
		cleanerInterval               = time.Minute
		segmentMaxBytes               = int64(512)
		segmentMaxAge                 = time.Minute
		compactMaxGoroutines          = int32(5)
		compactEnabled                = true
		autoPauseTime                 = time.Minute
		autoPauseDisableIfSubscribers = true
		minISR                        = 2
	)
	options := []StreamOption{
		ReplicationFactor(2),
		Partitions(3),
		RetentionMaxBytes(retentionMaxBytes),
		RetentionMaxMessages(retentionMaxMessages),
		RetentionMaxAge(retentionMaxAge),
		CleanerInterval(cleanerInterval),
		SegmentMaxBytes(segmentMaxBytes),
		SegmentMaxAge(segmentMaxAge),
		CompactMaxGoroutines(compactMaxGoroutines),
		CompactEnabled(compactEnabled),
		AutoPauseTime(autoPauseTime),
		AutoPauseDisableIfSubscribers(autoPauseDisableIfSubscribers),
		MinISR(minISR),
	}

	opts := &StreamOptions{}
	for _, opt := range options {
		require.NoError(t, opt(opts))
	}

	req := opts.newRequest("bar")

	require.Equal(t, "bar", req.Name)
	require.Equal(t, int32(2), req.ReplicationFactor)
	require.Equal(t, int32(3), req.Partitions)
	require.Equal(t, retentionMaxBytes, req.RetentionMaxBytes.Value)
	require.Equal(t, retentionMaxMessages, req.RetentionMaxMessages.Value)
	require.Equal(t, retentionMaxAge.Milliseconds(), req.RetentionMaxAge.Value)
	require.Equal(t, cleanerInterval.Milliseconds(), req.CleanerInterval.Value)
	require.Equal(t, segmentMaxBytes, req.SegmentMaxBytes.Value)
	require.Equal(t, segmentMaxAge.Milliseconds(), req.SegmentMaxAge.Value)
	require.Equal(t, compactMaxGoroutines, req.CompactMaxGoroutines.Value)
	require.Equal(t, compactEnabled, req.CompactEnabled.Value)
	require.Equal(t, autoPauseTime.Milliseconds(), req.AutoPauseTime.Value)
	require.Equal(t, autoPauseDisableIfSubscribers, req.AutoPauseDisableIfSubscribers.Value)
	require.Equal(t, int32(minISR), req.MinIsr.Value)
}

func TestSetCursor(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "__cursors",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)
	server.SetupMockSetCursorResponse(new(proto.SetCursorResponse))

	err = client.SetCursor(context.Background(), "foo", "bar", 1, 5)
	require.NoError(t, err)

	reqs := server.GetSetCursorRequests()
	require.Len(t, reqs, 1)
	req := reqs[0]
	require.Equal(t, "foo", req.CursorId)
	require.Equal(t, "bar", req.Stream)
	require.Equal(t, int32(1), req.Partition)
	require.Equal(t, int64(5), req.Offset)
}

func TestSetCursorNotLeader(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "__cursors",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}

	server.SetupMockFetchMetadataResponse(metadataResp)
	server.SetupMockSetCursorError(status.Error(codes.FailedPrecondition, "server is not partition leader"))

	err = client.SetCursor(context.Background(), "foo", "bar", 2, 5)
	require.Error(t, err)
}

func TestFetchCursor(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "__cursors",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}

	resp := &proto.FetchCursorResponse{Offset: 11}
	server.SetupMockFetchMetadataResponse(metadataResp)
	server.SetupMockFetchCursorRequestsResponse(resp)

	offset, err := client.FetchCursor(context.Background(), "foo", "bar", 1)
	require.NoError(t, err)
	require.Equal(t, int64(11), offset)

	reqs := server.GetFetchCursorRequests()
	require.Len(t, reqs, 1)
	req := reqs[0]
	require.Equal(t, "foo", req.CursorId)
	require.Equal(t, "bar", req.Stream)
	require.Equal(t, int32(1), req.Partition)
}

func TestFetchCursorNotLeader(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "__cursors",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}

	server.SetupMockFetchMetadataResponse(metadataResp)
	server.SetupMockFetchCursorError(status.Error(codes.FailedPrecondition, "server is not partition leader"))

	_, err = client.FetchCursor(context.Background(), "foo", "bar", 2)
	require.Error(t, err)
}

func TestFetchPartitionMetadata(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}
	server.SetupMockFetchMetadataResponse(metadataResp)

	partitionMetadataResp := &proto.FetchPartitionMetadataResponse{
		Metadata: &proto.PartitionMetadata{
			Id:            0,
			Leader:        "a",
			Replicas:      []string{"a"},
			Isr:           []string{"a"},
			HighWatermark: 100,
			NewestOffset:  105,
			MessagesReceivedTimestamps: &proto.PartitionEventTimestamps{
				FirstTimestamp:  110,
				LatestTimestamp: 115,
			},
			PauseTimestamps: &proto.PartitionEventTimestamps{
				FirstTimestamp:  120,
				LatestTimestamp: 125,
			},
			ReadonlyTimestamps: &proto.PartitionEventTimestamps{
				FirstTimestamp:  130,
				LatestTimestamp: 135,
			},
		},
	}
	server.SetupMockFetchPartitionMetadataResponse(partitionMetadataResp)

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	resp, err := client.FetchPartitionMetadata(context.Background(), "foo", 0)
	require.NoError(t, err)
	require.Equal(t, int64(100), resp.HighWatermark())
	require.Equal(t, int64(105), resp.NewestOffset())
	require.Equal(t, time.Unix(0, 110), resp.MessagesReceivedTimestamps().FirstTime())
	require.Equal(t, time.Unix(0, 115), resp.MessagesReceivedTimestamps().LatestTime())
	require.Equal(t, time.Unix(0, 120), resp.PauseTimestamps().FirstTime())
	require.Equal(t, time.Unix(0, 125), resp.PauseTimestamps().LatestTime())
	require.Equal(t, time.Unix(0, 130), resp.ReadonlyTimestamps().FirstTime())
	require.Equal(t, time.Unix(0, 135), resp.ReadonlyTimestamps().LatestTime())

	// Expect broker info exists for leader, isr and replicas
	broker := &BrokerInfo{id: "a",
		host: "localhost",
		port: int32(port)}

	expectedISR := []*BrokerInfo{broker}
	expectedReplicas := []*BrokerInfo{broker}
	require.Equal(t, broker, resp.Leader())
	require.Equal(t, expectedISR, resp.ISR())
	require.Equal(t, expectedReplicas, resp.Replicas())
}

func TestFetchPartitionMetadataNotLeader(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(new(proto.FetchMetadataResponse))

	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer client.Close()

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: []*proto.StreamMetadata{{
			Name: "foo",
			Partitions: map[int32]*proto.PartitionMetadata{
				0: {
					Id:       0,
					Leader:   "a",
					Replicas: []string{"a"},
					Isr:      []string{"a"},
				},
			},
		}},
	}

	server.SetupMockFetchMetadataResponse(metadataResp)
	server.SetupMockFetchPartitionMetadataError(status.Error(codes.FailedPrecondition, "server is not partition leader"))
	_, err = client.FetchPartitionMetadata(context.Background(), "foo", 0)
	require.Error(t, err)
}

func TestConnectToServerBasedOnLatency(t *testing.T) {
	// First server
	server1 := newMockServer()
	// Simulate a heavily loaded server
	server1.SetDelayMetadataResponse()
	defer server1.Stop(t)
	port1 := server1.Start(t)

	// Second server
	server2 := newMockServer()
	defer server2.Stop(t)
	port2 := server2.Start(t)

	// Given that server 1 has corrupted meta data,
	// in which contains information on only one broker
	metadataResp1 := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port1),
		}},
	}

	// Given that server 2 has corrupted meta data,
	// in which contains information on only 2 brokers
	metadataResp2 := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port1),
		}, {
			Id:   "b",
			Host: "localhost",
			Port: int32(port2),
		}},
	}

	server1.SetupMockFetchMetadataResponse(metadataResp1)
	server2.SetupMockFetchMetadataResponse(metadataResp2)

	// Perform a connection based on latency criteria
	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port1), fmt.Sprintf("localhost:%d", port2)}, SetConnectToLowLatencyServer())
	require.NoError(t, err)
	defer client.Close()
	// Fetch metadata
	metadata, err := client.FetchMetadata(context.Background())
	require.NoError(t, err)
	// Require that the metadata is fetched from server 2 (lowest latency)
	// instead of from server 1
	require.Len(t, metadata.Brokers(), 2)
}

func TestConnectToServerBasedOnWorkLoad(t *testing.T) {
	// First server
	server1 := newMockServer()
	defer server1.Stop(t)
	port1 := server1.Start(t)

	// Second server
	server2 := newMockServer()
	defer server2.Stop(t)
	port2 := server2.Start(t)

	// Given that server 1 that hosts 1 leader and 3 partitions
	// and server 2 that host 2 leaders and 3 partitions
	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:             "a",
			Host:           "localhost",
			Port:           int32(port1),
			PartitionCount: 3,
			LeaderCount:    1,
		}, {
			Id:             "b",
			Host:           "localhost",
			Port:           int32(port2),
			PartitionCount: 3,
			LeaderCount:    2,
		}},
	}

	server1.SetupMockFetchMetadataResponse(metadataResp)
	server2.SetupMockFetchMetadataResponse(metadataResp)

	// Perform a connection based on latency criteria
	client, err := Connect([]string{fmt.Sprintf("localhost:%d", port1), fmt.Sprintf("localhost:%d", port2)}, SetConnectToLowWorkloadServer())
	require.NoError(t, err)
	defer client.Close()
	// Fetch metadata
	metadata, err := client.FetchMetadata(context.Background())
	require.NoError(t, err)
	// Require that the metadata is fetched from server 1 (lowest workload)
	require.Len(t, metadata.Brokers(), 2)
}

func ExampleConnect() {
	addr := "localhost:9292"
	client, err := Connect([]string{addr})
	if err != nil {
		panic(err)
	}
	defer client.Close()
}

func ExampleClient_createStream() {
	// Connect to Liftbridge.
	addr := "localhost:9292"
	client, err := Connect([]string{addr})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	// Create stream with a single partition.
	if err := client.CreateStream(context.Background(), "foo-stream"); err != nil {
		panic(err)
	}

	// Create stream with three partitions.
	if err := client.CreateStream(context.Background(), "bar-stream", Partitions(3)); err != nil {
		panic(err)
	}
}

func ExampleClient_subscribe() {
	// Connect to Liftbridge.
	addr := "localhost:9292"
	client, err := Connect([]string{addr})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	// Subscribe to base stream partition.
	if err := client.Subscribe(context.Background(), "foo-stream", func(msg *Message, err error) {
		if err != nil {
			panic(err)
		}
		fmt.Println(msg.Offset(), string(msg.Value()))
	}); err != nil {
		panic(err)
	}

	// Subscribe to a specific stream partition.
	ctx := context.Background()
	if err := client.Subscribe(ctx, "bar-stream", func(msg *Message, err error) {
		if err != nil {
			panic(err)
		}
		fmt.Println(msg.Offset(), string(msg.Value()))
	}, Partition(1)); err != nil {
		panic(err)
	}

	<-ctx.Done()
}

func ExampleClient_publish() {
	// Connect to Liftbridge.
	addr := "localhost:9292"
	client, err := Connect([]string{addr})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	// Publish message to base stream partition.
	if _, err := client.Publish(context.Background(), "foo-stream", []byte("hello")); err != nil {
		panic(err)
	}

	// Publish message to stream partition based on key.
	if _, err := client.Publish(context.Background(), "bar-stream", []byte("hello"),
		Key([]byte("key")), PartitionByKey(),
	); err != nil {
		panic(err)
	}
}
