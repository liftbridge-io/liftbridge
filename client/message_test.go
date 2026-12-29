package liftbridge

import (
	"math"
	"testing"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/stretchr/testify/require"
)

// Ensure that if the stream doesn't exist, keyPartitioner's Partition returns
// 0.
func TestKeyPartitionerNoPartitions(t *testing.T) {
	partitioner := new(keyPartitioner)

	partition := partitioner.Partition("foo", []byte("bar"), []byte("baz"), new(Metadata))

	require.Equal(t, int32(0), partition)
}

// Ensure keyPartitioner's Partition always returns the same partition for the
// same key.
func TestKeyPartitioner(t *testing.T) {
	partitioner := new(keyPartitioner)
	streams := map[string]*StreamInfo{
		"foo": {
			partitions: map[int32]*PartitionInfo{
				0: new(PartitionInfo),
				1: new(PartitionInfo),
			},
		},
	}
	metadata := &Metadata{streams: streams}

	partition := partitioner.Partition("foo", []byte("foobarbazqux"), []byte("1"), metadata)
	require.Equal(t, int32(1), partition)

	partition = partitioner.Partition("foo", []byte("foobarbazqux"), []byte("2"), metadata)
	require.Equal(t, int32(1), partition)

	partition = partitioner.Partition("foo", []byte("blah"), []byte("3"), metadata)
	require.Equal(t, int32(0), partition)

	partition = partitioner.Partition("foo", []byte("blah"), []byte("4"), metadata)
	require.Equal(t, int32(0), partition)
}

// Ensure roundRobinPartitioner's Partition cycles through the stream's
// partitions in order.
func TestRoundRobinPartitioner(t *testing.T) {
	partitioner := newRoundRobinPartitioner()
	streams := map[string]*StreamInfo{
		"foo": {
			partitions: map[int32]*PartitionInfo{
				0: new(PartitionInfo),
				1: new(PartitionInfo),
				2: new(PartitionInfo),
			},
		},
	}
	metadata := &Metadata{streams: streams}

	for i := 0; i < 7; i++ {
		partition := partitioner.Partition("foo", nil, []byte("v"), metadata)
		require.Equal(t, int32(i%3), partition)
	}

	// A stream with no partitions gets 0.
	require.Equal(t, int32(0), partitioner.Partition("bar", nil, []byte("v"), metadata))
}

// Ensure roundRobinPartitioner's Partition keeps returning a valid partition
// after more than math.MaxInt32 messages have been published to a stream.
func TestRoundRobinPartitionerCounterWrap(t *testing.T) {
	for _, numPartitions := range []int32{1, 2, 3, 7} {
		partitions := make(map[int32]*PartitionInfo, numPartitions)
		for i := int32(0); i < numPartitions; i++ {
			partitions[i] = new(PartitionInfo)
		}
		metadata := &Metadata{streams: map[string]*StreamInfo{
			"foo": {partitions: partitions},
		}}

		partitioner := newRoundRobinPartitioner().(*roundRobinPartitioner)
		partitioner.streamCounterMap["foo"] = &streamCounter{count: math.MaxInt32}

		expected := int32(math.MaxInt32 % int64(numPartitions))
		for i := 0; i < 2*int(numPartitions)+1; i++ {
			partition := partitioner.Partition("foo", nil, []byte("v"), metadata)
			require.Equal(t, expected, partition, "partitions=%d call=%d", numPartitions, i)
			expected = (expected + 1) % numPartitions
		}
	}
}

func TestAckFromProtoPartition(t *testing.T) {
	ack := ackFromProto(&proto.Ack{Stream: "foo", Partition: 2, Offset: 7, CorrelationId: "c"})
	require.Equal(t, "foo", ack.Stream())
	require.Equal(t, int32(2), ack.Partition())
	require.Equal(t, int64(7), ack.Offset())
	require.Equal(t, "c", ack.CorrelationID())
}

func TestNewIDUnique(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 10000; i++ {
		id := newID()
		require.False(t, seen[id], id)
		seen[id] = true
	}
}
