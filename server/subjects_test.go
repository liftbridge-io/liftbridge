package server

import (
	"strings"
	"testing"

	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// Stream subjects are derived from the namespace and the stream name: one NATS
// token per name, whatever characters it has, distinct for distinct names and
// partitions.
func TestDerivedSubjects(t *testing.T) {
	config := NewDefaultConfig()
	config.Clustering.Namespace = "ns"
	s := New(config)

	names := []string{"foo", "Foo", "orders.eu", "with space", "*", ">", "naïve", "cafe\u0301",
		"a", "a.1", strings.Repeat("x", maxStreamNameLen)}
	seen := make(map[string]string)
	for _, name := range names {
		tok := streamToken(name)
		require.NotEmpty(t, tok, name)
		require.False(t, strings.ContainsAny(tok, ".*> \t"), "%q -> %q", name, tok)
		require.Equal(t, strings.ToLower(tok), tok)
		for partition := int32(0); partition < 3; partition++ {
			for _, subject := range []string{
				s.partitionSubject(name, partition),
				s.replicationRequestSubject(name, partition),
				s.leaderOffsetRequestSubject(name, partition),
			} {
				require.True(t, strings.HasPrefix(subject, "ns."), subject)
				prev, dup := seen[subject]
				require.False(t, dup, "%q collides between %q and %q", subject, prev, name)
				seen[subject] = name
			}
		}
	}

	require.Equal(t, "ns.stream.mzxw6", s.partitionSubject("foo", 0))
	require.Equal(t, "ns.stream.mzxw6.2", s.partitionSubject("foo", 2))
	require.Equal(t, "ns.repl.mzxw6.0", s.replicationRequestSubject("foo", 0))
	require.Equal(t, "ns.offset.mzxw6.1", s.leaderOffsetRequestSubject("foo", 1))
	// A long name stays well under NATS's limits.
	require.Less(t, len(s.partitionSubject(strings.Repeat("x", maxStreamNameLen), 999)), 512)
}

func TestValidateStreamName(t *testing.T) {
	for _, name := range []string{"foo", "orders.eu", "with space", "naïve", "__x", "a-b_c",
		"con2", "connect", "a.con", strings.Repeat("x", maxStreamNameLen)} {
		require.NoError(t, validateStreamName(name), name)
	}
	for _, name := range []string{"", ".", "..", "a/b", "../raft", `a\b`, "a,b", "a\x00b",
		"a\tb", "a\nb", "*", ">x", "a<b", "a:b", `a"b`, "a|b", "a?b", " a", "a ", "a.",
		"CON", "con", "Nul.txt", "COM1", "lpt9.log", "a\u202eb", "a\u200bb", "a\ufffdb",
		strings.Repeat("x", maxStreamNameLen+1)} {
		require.Error(t, validateStreamName(name), "%q", name)
	}
}

func TestFoldStreamName(t *testing.T) {
	same := [][2]string{{"foo", "FOO"}, {"café", "cafe\u0301"}, {"Straße", "STRASSE"},
		{"__activity", "__ACTIVITY"}}
	for _, pair := range same {
		require.Equal(t, foldStreamName(pair[0]), foldStreamName(pair[1]), pair)
	}
	require.NotEqual(t, foldStreamName("foo"), foldStreamName("fo"))
	require.True(t, isReservedStream("__Cursors"))
	require.False(t, isReservedStream("__cursors2"))
}

// A new stream's stored subject is never one a v3 node publishes or
// subscribes on, so a pre-v3 node subscribing to it stays isolated.
func TestStoredSubjectUnused(t *testing.T) {
	config := NewDefaultConfig()
	s := New(config)
	stored := s.storedSubject("foo")
	for partition := int32(0); partition < 3; partition++ {
		require.NotEqual(t, s.partitionSubject("foo", partition), stored)
		require.NotContains(t, s.partitionSubject("foo", partition), ".unused.")
	}
}

// A partition only stores Liftbridge publish envelopes addressed to it:
// anything else arriving on its subject is dropped.
func TestPartitionDropsForeignMessages(t *testing.T) {
	config := NewDefaultConfig()
	config.LogSilent = true
	p := &partition{
		Partition: &proto.Partition{Stream: "foo", Id: 1},
		srv:       New(config),
	}
	envelope := func(stream string, partition int32) []byte {
		data, err := proto.MarshalPublish(&proto.PublishedMessage{
			Stream: stream, Partition: partition, Value: []byte("v"),
			AckInbox: "inbox", CorrelationId: "c", AckPolicy: int32(client.AckPolicy_ALL),
			ExpectedOffset: 7, Headers: map[string][]byte{"h": []byte("x")},
		})
		require.NoError(t, err)
		return data
	}

	require.Nil(t, p.toCommitLogMessage(&nats.Msg{Data: []byte("raw NATS message")}, 1))
	require.Nil(t, p.toCommitLogMessage(&nats.Msg{Data: envelope("bar", 1)}, 1))
	require.Nil(t, p.toCommitLogMessage(&nats.Msg{Data: envelope("foo", 0)}, 1))

	m := p.toCommitLogMessage(&nats.Msg{Data: envelope("foo", 1)}, 3)
	require.NotNil(t, m)
	require.Equal(t, []byte("v"), m.Value)
	require.Equal(t, "inbox", m.AckInbox)
	require.Equal(t, "c", m.CorrelationID)
	require.Equal(t, client.AckPolicy_ALL, m.AckPolicy)
	require.Equal(t, int64(7), m.Offset)
	require.Equal(t, uint64(3), m.LeaderEpoch)
	// No per-message subject/reply headers any more.
	require.Equal(t, map[string][]byte{"h": []byte("x")}, m.Headers)

	ack := p.newAck(m, 12, client.Ack_OK)
	require.Equal(t, "foo", ack.Stream)
	require.Equal(t, int32(1), ack.Partition)
	require.Equal(t, int64(12), ack.Offset)
	require.Equal(t, "c", ack.CorrelationId)
}
