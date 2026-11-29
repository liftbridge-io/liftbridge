package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/liftbridge-io/liftbridge/server/commitlog"
)

// testLogMessage is a message read back from a test log.
type testLogMessage struct {
	offset int64
	epoch  uint64
	key    string
	value  string
	raw    []byte // Message set bytes (header and message), as replicated
}

// openTestLog opens a commit log in a temp dir, closed and removed when the
// test ends.
func openTestLog(t *testing.T) commitlog.CommitLog {
	return openTestLogWith(t, commitlog.Options{MaxSegmentBytes: 512})
}

func openTestLogWith(t *testing.T, opts commitlog.Options) commitlog.CommitLog {
	dir, err := os.MkdirTemp("", "reconcile_")
	require.NoError(t, err)
	opts.Path = dir
	l, err := commitlog.New(opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		l.Close()
		os.RemoveAll(dir)
	})
	return l
}

// appendTestMessages appends one message per epoch given, with a value naming
// its offset, epoch and the replica that wrote it.
func appendTestMessages(t *testing.T, l commitlog.CommitLog, writer string, epochs ...uint64) {
	for _, epoch := range epochs {
		offset := l.NewestOffset() + 1
		_, err := l.Append([]*commitlog.Message{{
			Key:         []byte(fmt.Sprintf("k%d", offset%7)),
			Value:       []byte(fmt.Sprintf("%s-e%d-o%d", writer, epoch, offset)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: epoch,
		}})
		require.NoError(t, err)
	}
}

// newTestLog creates a log whose message i has leader epoch epochs[i].
func newTestLog(t *testing.T, writer string, epochs ...uint64) commitlog.CommitLog {
	l := openTestLog(t)
	appendTestMessages(t, l, writer, epochs...)
	return l
}

// readTestLog returns the messages of a log at offsets [from, to]. Offsets
// removed by compaction are skipped. to must be at most the newest offset.
func readTestLog(t *testing.T, l commitlog.CommitLog, from, to int64) []testLogMessage {
	var msgs []testLogMessage
	if from > to {
		return msgs
	}
	r, err := l.NewReader(from, true)
	require.NoError(t, err)
	headers := make([]byte, 28)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		m, off, _, epoch, err := r.ReadMessage(ctx, headers)
		cancel()
		require.NoError(t, err)
		if off > to {
			return msgs
		}
		raw := append(append([]byte{}, headers...), m...)
		msgs = append(msgs, testLogMessage{
			offset: off, epoch: epoch, key: string(m.Key()), value: string(m.Value()), raw: raw,
		})
		if off == to {
			return msgs
		}
	}
}

// byOffset indexes messages by offset.
func byOffset(msgs []testLogMessage) map[int64]testLogMessage {
	m := make(map[int64]testLogMessage, len(msgs))
	for _, msg := range msgs {
		m[msg.offset] = msg
	}
	return m
}

// copyTestMessages appends the leader's messages at offsets [from, to] to the
// follower as replication does: the message set bytes, keeping offsets.
func copyTestMessages(t *testing.T, leader, follower commitlog.CommitLog, from, to int64) {
	for _, m := range readTestLog(t, leader, from, to) {
		require.Greater(t, m.offset, follower.NewestOffset())
		_, err := follower.AppendMessageSet(m.raw)
		require.NoError(t, err)
	}
}

func askTestLeader(leader epochLog) leaderEpochAsker {
	return func(epoch uint64) (uint64, int64, error) {
		leaderEpoch, end := leader.LastOffsetForLeaderEpoch(epoch)
		return leaderEpoch, end, nil
	}
}

func reconcileTestLogs(t *testing.T, follower, leader commitlog.CommitLog) {
	require.NoError(t, reconcileWithLeader(follower, askTestLeader(leader), follower.Truncate))
}

// requirePrefix asserts the follower's log is a prefix of the leader's: it
// doesn't go past the leader's end, and every offset both logs have (neither
// compacted it away) holds the same message.
func requirePrefix(t *testing.T, follower, leader commitlog.CommitLog, msgAndArgs ...interface{}) {
	t.Helper()
	require.LessOrEqual(t, follower.NewestOffset(), leader.NewestOffset(), msgAndArgs...)
	if follower.NewestOffset() < 0 || leader.NewestOffset() < 0 {
		return
	}
	leaderMsgs := byOffset(readTestLog(t, leader, 0, follower.NewestOffset()))
	for _, m := range readTestLog(t, follower, 0, follower.NewestOffset()) {
		lm, ok := leaderMsgs[m.offset]
		if !ok {
			continue
		}
		require.Equal(t, lm.epoch, m.epoch, msgAndArgs...)
		require.Equal(t, lm.value, m.value, msgAndArgs...)
	}
}

// A follower that missed an epoch whose start the leader learned through
// replication keeps no entry of the old epoch at that epoch's first offset.
func TestReconcileReplicatedEpochBoundary(t *testing.T) {
	// A led epoch 1 and wrote 0..10 (10 uncommitted). B led epoch 2 from
	// offset 10; C replicated it and now leads.
	a := newTestLog(t, "a", 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1)
	c := newTestLog(t, "a", 1, 1, 1, 1, 1, 1, 1, 1, 1, 1)
	appendTestMessages(t, c, "b", 2, 2, 2, 2, 2)

	reconcileTestLogs(t, a, c)
	require.Equal(t, int64(9), a.NewestOffset())
	requirePrefix(t, a, c)
}

// A follower whose latest epoch the leader never saw truncates to the end of
// the latest epoch they share.
func TestReconcileUnknownFollowerEpoch(t *testing.T) {
	// N led epoch 10 and wrote 0..9 (8 and 9 uncommitted). F had 0..7, led
	// epoch 20 writing 8..12, and is back after N took over again.
	n := newTestLog(t, "n", 10, 10, 10, 10, 10, 10, 10, 10, 10, 10)
	f := newTestLog(t, "n", 10, 10, 10, 10, 10, 10, 10, 10)
	appendTestMessages(t, f, "f", 20, 20, 20, 20, 20)

	reconcileTestLogs(t, f, n)
	require.Equal(t, int64(7), f.NewestOffset())
	requirePrefix(t, f, n)
}

// A follower that lacks the leader's epoch L needs more than one round: one
// round would keep entries of an older epoch where the leader has epoch L.
func TestReconcileFollowerLacksLeaderEpoch(t *testing.T) {
	// A led epoch 1 writing 0..7: B has 0..7, C has 0..4. C led epoch 3
	// writing 5..9. B, never reaching C, led epoch 5 with its tail, writing
	// 8..12. C leads again and B follows it.
	c := newTestLog(t, "a", 1, 1, 1, 1, 1)
	appendTestMessages(t, c, "c", 3, 3, 3, 3, 3)
	b := newTestLog(t, "a", 1, 1, 1, 1, 1, 1, 1, 1)
	appendTestMessages(t, b, "b", 5, 5, 5, 5, 5)

	rounds := 0
	ask := askTestLeader(c)
	require.NoError(t, reconcileWithLeader(b, func(epoch uint64) (uint64, int64, error) {
		rounds++
		return ask(epoch)
	}, b.Truncate))
	require.Equal(t, 2, rounds)
	require.Equal(t, int64(4), b.NewestOffset())
	requirePrefix(t, b, c)
}

// A replica elected without having reconciled with the previous leader (it
// couldn't reach it) leads with its tail; the previous leader, back as a
// follower, reconciles to it.
func TestReconcileSkippedLeader(t *testing.T) {
	// X follows A's epoch 1 (0..9). B had 0..6 and led epoch 2 writing 7..9;
	// X never reached B and was elected.
	x := newTestLog(t, "a", 1, 1, 1, 1, 1, 1, 1, 1, 1, 1)
	b := newTestLog(t, "a", 1, 1, 1, 1, 1, 1, 1)
	appendTestMessages(t, b, "b", 2, 2, 2)

	reconcileTestLogs(t, b, x)
	require.Equal(t, int64(6), b.NewestOffset())
	requirePrefix(t, b, x)
}

// Edge cases: empty logs, identical logs, follower ahead within the same
// epoch, follower with only older data, and earlier leaders not reporting an
// epoch.
func TestReconcileEdgeCases(t *testing.T) {
	t.Run("EmptyFollower", func(t *testing.T) {
		leader := newTestLog(t, "l", 1, 1, 2)
		follower := openTestLog(t)
		reconcileTestLogs(t, follower, leader)
		require.Equal(t, int64(-1), follower.NewestOffset())
	})
	t.Run("EmptyLeader", func(t *testing.T) {
		leader := openTestLog(t)
		follower := newTestLog(t, "f", 1, 1)
		reconcileTestLogs(t, follower, leader)
		require.Equal(t, int64(-1), follower.NewestOffset())
	})
	t.Run("Identical", func(t *testing.T) {
		leader := newTestLog(t, "l", 1, 1, 3, 3)
		follower := newTestLog(t, "l", 1, 1, 3, 3)
		reconcileTestLogs(t, follower, leader)
		require.Equal(t, int64(3), follower.NewestOffset())
	})
	t.Run("FollowerBehind", func(t *testing.T) {
		leader := newTestLog(t, "l", 1, 1, 3, 3, 3)
		follower := newTestLog(t, "l", 1, 1, 3)
		reconcileTestLogs(t, follower, leader)
		require.Equal(t, int64(2), follower.NewestOffset())
	})
	t.Run("FollowerAheadSameEpoch", func(t *testing.T) {
		leader := newTestLog(t, "l", 1, 1, 3)
		follower := newTestLog(t, "l", 1, 1, 3, 3, 3)
		reconcileTestLogs(t, follower, leader)
		require.Equal(t, int64(2), follower.NewestOffset())
	})
	// The leader has no epoch at or below the asked one, its first epoch
	// starting at 2: the follower keeps what its HW covers, up to 1.
	t.Run("LeaderWithoutEpochAboveHW", func(t *testing.T) {
		follower := newTestLog(t, "f", 1, 1, 1, 1)
		follower.SetHighWatermark(3)
		require.NoError(t, reconcileWithLeader(follower, func(uint64) (uint64, int64, error) {
			return 0, 1, nil
		}, follower.Truncate))
		require.Equal(t, int64(1), follower.NewestOffset())
	})
	t.Run("LeaderWithoutEpochBelowHW", func(t *testing.T) {
		follower := newTestLog(t, "f", 1, 1, 1, 1)
		follower.SetHighWatermark(0)
		require.NoError(t, reconcileWithLeader(follower, func(uint64) (uint64, int64, error) {
			return 0, 1, nil
		}, follower.Truncate))
		require.Equal(t, int64(0), follower.NewestOffset())
	})
	// A leader answering with an epoch above the asked one is an error, not
	// a loop.
	t.Run("LeaderEpochAboveAsked", func(t *testing.T) {
		follower := newTestLog(t, "f", 3, 3)
		err := reconcileWithLeader(follower, func(uint64) (uint64, int64, error) {
			return 9, 5, nil
		}, follower.Truncate)
		require.True(t, errors.Is(err, errLeaderEpochAboveAsked))
	})
	// The follower has no epoch at or below the leader's: all its epochs are
	// ones the leader doesn't have.
	t.Run("FollowerEpochsAllNewer", func(t *testing.T) {
		leader := newTestLog(t, "l", 2, 2, 2)
		follower := openTestLog(t)
		copyTestMessages(t, leader, follower, 0, 0)
		require.NoError(t, follower.Truncate(0))
		appendTestMessages(t, follower, "f", 5, 5)
		rounds := 0
		ask := askTestLeader(leader)
		require.NoError(t, reconcileWithLeader(follower, func(epoch uint64) (uint64, int64, error) {
			rounds++
			return ask(epoch)
		}, follower.Truncate))
		require.Equal(t, int64(-1), follower.NewestOffset())
		require.Equal(t, 1, rounds)
	})
}

// A new leader records its epoch before answering, so a follower asking while
// the leader writes its first message of the epoch gets the end of the
// earlier epoch, not an end that includes that message.
func TestReconcileNewLeaderBeforeFirstWrite(t *testing.T) {
	// A led epoch 1 and wrote 0..6 (5, 6 uncommitted); C has 0..4 and is
	// elected in epoch 2.
	a := newTestLog(t, "a", 1, 1, 1, 1, 1, 1, 1)
	c := newTestLog(t, "a", 1, 1, 1, 1, 1)
	require.NoError(t, c.NewLeaderEpoch(2))

	// The answer about epoch 1 doesn't depend on C having written yet.
	epoch, end := c.LastOffsetForLeaderEpoch(1)
	require.Equal(t, uint64(1), epoch)
	require.Equal(t, int64(4), end)
	appendTestMessages(t, c, "c", 2)
	epoch, end = c.LastOffsetForLeaderEpoch(1)
	require.Equal(t, uint64(1), epoch)
	require.Equal(t, int64(4), end)

	reconcileTestLogs(t, a, c)
	require.Equal(t, int64(4), a.NewestOffset())
	copyTestMessages(t, c, a, 5, 5)
	requirePrefix(t, a, c)
}

// A replica that fetched a range after the leader compacted it agrees with
// the leader on where the epoch starts, so a diverged follower reconciling
// with it doesn't keep its entries at the compacted offsets.
func TestReconcileAfterCompactedFetch(t *testing.T) {
	// B led epoch 1 (0..4) and epoch 2 (5..9); keys of 5 and 6 are rewritten
	// later in the epoch, and compaction removes them.
	b := openTestLogWith(t, commitlog.Options{MaxSegmentBytes: 1 << 20})
	for i, key := range []string{"a", "b", "c", "d", "e", "p", "q", "p", "q", "r"} {
		epoch := uint64(1)
		if i >= 5 {
			epoch = 2
		}
		_, err := b.Append([]*commitlog.Message{{
			Key: []byte(key), Value: []byte(fmt.Sprintf("b-e%d-o%d", epoch, i)),
			Timestamp: time.Now().UnixNano(), LeaderEpoch: epoch,
		}})
		require.NoError(t, err)
	}
	// C replicates 0..4, then the rest without 5 and 6 (compacted on B).
	c := openTestLog(t)
	copyTestMessages(t, b, c, 0, 4)
	for _, m := range readTestLog(t, b, 7, 9) {
		_, err := c.AppendMessageSet(m.raw)
		require.NoError(t, err)
	}
	epoch, end := c.LastOffsetForLeaderEpoch(1)
	require.Equal(t, uint64(1), epoch)
	require.Equal(t, int64(4), end, "epoch 2 must start at the gap, as on B")

	// A, the old epoch-1 leader, has never-committed entries at 5 and 6.
	a := openTestLog(t)
	copyTestMessages(t, b, a, 0, 4)
	appendTestMessages(t, a, "a", 1, 1)
	reconcileTestLogs(t, a, c)
	require.Equal(t, int64(4), a.NewestOffset())
}

// A leader whose oldest epochs retention deleted can't vouch for a
// follower's entries before its log start: the follower keeps only what its
// HW covers.
func TestReconcileLeaderLogStartTrimmed(t *testing.T) {
	leader := openTestLogWith(t, commitlog.Options{MaxSegmentBytes: 1, MaxLogMessages: 3})
	appendTestMessages(t, leader, "l", 5, 5, 5, 5, 5, 7, 7, 7, 7, 7, 7, 7)
	require.NoError(t, leader.Clean())
	require.Greater(t, leader.OldestOffset(), int64(6))
	epoch, _ := leader.LastOffsetForLeaderEpoch(5)
	require.Equal(t, uint64(0), epoch)

	// The follower has epoch 5 at 0..6; 5 and 6 diverge (the leader wrote
	// epoch 7 there). Its HW is 4.
	follower := newTestLog(t, "l", 5, 5, 5, 5, 5)
	appendTestMessages(t, follower, "f", 5, 5)
	follower.SetHighWatermark(4)
	reconcileTestLogs(t, follower, leader)
	require.Equal(t, int64(4), follower.NewestOffset())
}

// simulation drives three replicas' real commit logs through random appends,
// partial replication, ISR changes, crashes and elections (only from the ISR,
// whose members have every committed message), reconciling followers with
// each new leader. It checks that reconciled followers are prefixes of the
// leader and that committed messages are never lost.
type simulation struct {
	t          *testing.T
	rng        *rand.Rand
	dirs       []string
	logs       []commitlog.CommitLog
	leader     int
	epoch      uint64
	inISR      []bool
	reconciled []bool
	committed  []testLogMessage
	stats      *simulationStats
	storm      bool  // Elect often, so replicas lead without having reconciled
	retention  int64 // MaxLogMessages, 0 for none
	// history holds, per replica, every message written to its log and not
	// truncated since, including those compaction or retention removed: what
	// the replica's log logically holds at each offset.
	history []map[int64]testLogMessage
}

// simulationStats counts what the simulations exercised, so the test fails
// if they stop covering the cases that matter.
type simulationStats struct {
	multiRound   int // reconciliations that needed more than one round
	truncated    int // reconciliations that removed messages
	compactedOut int // messages compaction and retention removed from replicas
	elections    int
	cantVouch    int // leader answers with no epoch at or below the asked one
	trimmed      int // simulations where a log's start moved (retention or compaction)
}

func newSimulation(t *testing.T, seed int64, stats *simulationStats) *simulation {
	s := &simulation{t: t, rng: rand.New(rand.NewSource(seed)), stats: stats}
	if s.rng.Intn(2) == 0 {
		s.retention = int64(40 + s.rng.Intn(40))
	}
	for i := 0; i < 3; i++ {
		dir, err := os.MkdirTemp("", "reconcile_sim_")
		require.NoError(t, err)
		s.dirs = append(s.dirs, dir)
		s.logs = append(s.logs, s.open(dir))
		s.inISR = append(s.inISR, true)
		s.reconciled = append(s.reconciled, true)
		s.history = append(s.history, make(map[int64]testLogMessage))
	}
	t.Cleanup(func() {
		for i, l := range s.logs {
			l.Close()
			os.RemoveAll(s.dirs[i])
		}
	})
	s.epoch = 1
	s.storm = s.rng.Intn(2) == 0
	return s
}

func (s *simulation) open(dir string) commitlog.CommitLog {
	l, err := commitlog.New(commitlog.Options{
		Path: dir, MaxSegmentBytes: 256, Compact: true, MaxLogMessages: s.retention,
	})
	require.NoError(s.t, err)
	return l
}

func (s *simulation) step(i int) {
	t := s.t
	if s.storm && s.rng.Intn(5) == 0 {
		s.elect()
		s.checkCommitted(i)
		return
	}
	leader := s.logs[s.leader]
	switch op := s.rng.Intn(100); {
	case op < 35: // Leader appends.
		n := 1 + s.rng.Intn(3)
		epochs := make([]uint64, n)
		for j := range epochs {
			epochs[j] = s.epoch
		}
		from := leader.NewestOffset() + 1
		appendTestMessages(t, leader, "r"+strconv.Itoa(s.leader), epochs...)
		for _, m := range readTestLog(t, leader, from, leader.NewestOffset()) {
			s.history[s.leader][m.offset] = m
		}

	case op < 65: // A follower reconciles if needed, then replicates.
		f := s.randomFollower()
		if !s.reconciled[f] {
			s.reconcile(f)
			s.requireReconciled(i, f)
			s.reconciled[f] = true
		}
		from := s.logs[f].NewestOffset() + 1
		if missing := leader.NewestOffset() - from + 1; missing > 0 {
			to := from + s.rng.Int63n(missing)
			if oldest := leader.OldestOffset(); from < oldest && to < oldest {
				to = oldest // A fetch below the log start reads from it.
			}
			s.copy(f, from, to)
		}
		// The leader's HW comes with the fetch (it can be past the
		// follower's end).
		s.logs[f].SetHighWatermark(s.committedEnd())

	case op < 75: // Commit what every ISR member has.
		s.commit()

	case op < 82: // A follower falls out of the ISR (and may miss epochs).
		if f := s.randomFollower(); s.inISR[f] {
			s.inISR[f] = false
		}

	case op < 88: // A caught-up follower rejoins the ISR.
		f := s.randomFollower()
		if s.reconciled[f] && s.logs[f].NewestOffset() >= s.committedEnd() {
			s.inISR[f] = true
		}

	case op < 91: // A replica compacts what it knows is committed.
		r := s.rng.Intn(len(s.logs))
		if s.reconciled[r] {
			hw := s.committedEnd()
			if n := s.logs[r].NewestOffset(); n < hw {
				hw = n
			}
			s.logs[r].SetHighWatermark(hw)
		}
		before := len(readTestLog(t, s.logs[r], 0, s.logs[r].NewestOffset()))
		require.NoError(t, s.logs[r].Clean())
		s.stats.compactedOut += before - len(readTestLog(t, s.logs[r], 0, s.logs[r].NewestOffset()))

	case op < 96:
		s.elect()

	case op < 98: // A follower crashes and restarts.
		f := s.randomFollower()
		require.NoError(t, s.logs[f].Close())
		s.logs[f] = s.open(s.dirs[f])
		s.reconciled[f] = false

	default: // The leader restarts and continues its epoch.
		require.NoError(t, s.logs[s.leader].Close())
		s.logs[s.leader] = s.open(s.dirs[s.leader])
		require.NoError(t, s.logs[s.leader].NewLeaderEpoch(s.epoch))
	}
	s.checkCommitted(i)
}

// elect elects a leader among ISR members, in a new (non-contiguous) epoch.
func (s *simulation) elect() {
	var candidates []int
	for r := range s.logs {
		if s.inISR[r] && s.logs[r].NewestOffset() >= s.committedEnd() {
			candidates = append(candidates, r)
		}
	}
	s.leader = candidates[s.rng.Intn(len(candidates))]
	s.stats.elections++
	s.epoch += uint64(1 + s.rng.Intn(5))
	require.NoError(s.t, s.logs[s.leader].NewLeaderEpoch(s.epoch))
	for r := range s.reconciled {
		s.reconciled[r] = r == s.leader
	}
}

// reconcile reconciles a follower with the leader, counting rounds.
func (s *simulation) reconcile(f int) {
	rounds := 0
	ask := askTestLeader(s.logs[s.leader])
	before := s.logs[f].NewestOffset()
	require.NoError(s.t, reconcileWithLeader(s.logs[f], func(epoch uint64) (uint64, int64, error) {
		rounds++
		leaderEpoch, end, err := ask(epoch)
		if leaderEpoch == 0 && epoch > 0 {
			s.stats.cantVouch++
		}
		return leaderEpoch, end, err
	}, func(offset int64) error {
		for o := range s.history[f] {
			if o >= offset {
				delete(s.history[f], o)
			}
		}
		return s.logs[f].Truncate(offset)
	}))
	if rounds > 1 {
		s.stats.multiRound++
	}
	if s.logs[f].NewestOffset() < before {
		s.stats.truncated++
	}
}

// copy replicates the leader's messages at offsets [from, to] to a follower.
func (s *simulation) copy(f int, from, to int64) {
	for _, m := range readTestLog(s.t, s.logs[s.leader], from, to) {
		require.Greater(s.t, m.offset, s.logs[f].NewestOffset())
		_, err := s.logs[f].AppendMessageSet(m.raw)
		require.NoError(s.t, err)
		s.history[f][m.offset] = m
	}
}

func (s *simulation) randomFollower() int {
	f := s.rng.Intn(len(s.logs) - 1)
	if f >= s.leader {
		f++
	}
	return f
}

func (s *simulation) committedEnd() int64 {
	return int64(len(s.committed)) - 1
}

// commit advances the committed offset to what every ISR member has, if they
// are all reconciled with the current leader.
func (s *simulation) commit() {
	end := s.logs[s.leader].NewestOffset()
	for r, l := range s.logs {
		if !s.inISR[r] {
			continue
		}
		if !s.reconciled[r] {
			return
		}
		if n := l.NewestOffset(); n < end {
			end = n
		}
	}
	if end > s.committedEnd() {
		// Not compacted yet (it's above every replica's HW), but retention
		// may have deleted some: those are recorded as unknown.
		msgs := byOffset(readTestLog(s.t, s.logs[s.leader], s.committedEnd()+1, end))
		for offset := s.committedEnd() + 1; offset <= end; offset++ {
			m, ok := msgs[offset]
			if !ok {
				m = testLogMessage{offset: offset}
			}
			s.committed = append(s.committed, m)
		}
		s.logs[s.leader].SetHighWatermark(end)
	}
}

// requireReconciled asserts a follower that just reconciled is a prefix of
// the leader's log as the leader logically holds it: no offset past the
// leader's end, and every message it has is the one the leader holds at that
// offset, whether still in its log or removed by compaction or retention.
// Offsets the leader never had (it fetched them after another replica
// removed them) must hold the committed message, if known.
func (s *simulation) requireReconciled(i, f int) {
	t, leader, follower := s.t, s.logs[s.leader], s.logs[f]
	require.LessOrEqual(t, follower.NewestOffset(), leader.NewestOffset(),
		"step %d: follower %d past the leader's end", i, f)
	if follower.NewestOffset() < 0 {
		return
	}
	for _, m := range readTestLog(t, follower, 0, follower.NewestOffset()) {
		if lm, ok := s.history[s.leader][m.offset]; ok {
			require.Equal(t, lm.value, m.value, "step %d: follower %d diverged at %d", i, f, m.offset)
			require.Equal(t, lm.epoch, m.epoch, "step %d: follower %d epoch differs at %d", i, f, m.offset)
			continue
		}
		if m.offset <= s.committedEnd() {
			if c := s.committed[m.offset]; c.raw != nil {
				require.Equal(t, c.value, m.value,
					"step %d: follower %d kept %q at committed offset %d", i, f, m.value, m.offset)
			}
		}
	}
}

// checkCommitted asserts the leader lost no committed message: every
// committed offset it has holds the committed message, and the latest
// committed message for each key (which compaction keeps) is there.
func (s *simulation) checkCommitted(i int) {
	if len(s.committed) == 0 {
		return
	}
	leader := byOffset(readTestLog(s.t, s.logs[s.leader], 0, s.committedEnd()))
	oldest := s.logs[s.leader].OldestOffset()
	latest := make(map[string]int64)
	for _, m := range s.committed {
		if m.raw == nil {
			continue // Deleted by retention before it was committed
		}
		latest[m.key] = m.offset
		if lm, ok := leader[m.offset]; ok {
			require.Equal(s.t, m.value, lm.value, "step %d: leader %d diverged from committed at %d", i, s.leader, m.offset)
		}
	}
	for key, offset := range latest {
		if offset < oldest {
			continue // Deleted by retention
		}
		_, ok := leader[offset]
		require.True(s.t, ok, "step %d: leader %d lost the latest committed message for %s (offset %d)",
			i, s.leader, key, offset)
	}
}

// Run many seeded simulations of replication, leader changes, missed epochs
// and crashes, checking that epoch reconciliation never leaves a follower
// diverged from its leader or loses committed messages.
func TestReconcileSimulation(t *testing.T) {
	seeds, steps := 60, 150
	if testing.Short() {
		seeds = 10
	}
	if v := os.Getenv("LIFTBRIDGE_RECONCILE_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(t, err)
		seeds = n
	}
	stats := &simulationStats{}
	for seed := int64(1); seed <= int64(seeds); seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			s := newSimulation(t, seed, stats)
			for i := 0; i < steps; i++ {
				s.step(i)
			}
			for _, l := range s.logs {
				if l.OldestOffset() > 0 {
					stats.trimmed++
					break
				}
			}
			// Finally every follower reconciles and catches up.
			leader := s.logs[s.leader]
			for r, l := range s.logs {
				if r == s.leader {
					continue
				}
				s.reconcile(r)
				s.requireReconciled(steps, r)
				s.copy(r, l.NewestOffset()+1, leader.NewestOffset())
				requirePrefix(t, l, leader)
			}
		})
	}
	t.Logf("simulation coverage: %+v", *stats)
	require.Greater(t, stats.multiRound, 0, "no multi-round reconciliation exercised")
	require.Greater(t, stats.truncated, 0, "no truncating reconciliation exercised")
	require.Greater(t, stats.compactedOut, 0, "no compaction exercised")
	require.Greater(t, stats.elections, 0, "no election exercised")
	require.Greater(t, stats.cantVouch, 0, "no leader without the asked epoch exercised")
	require.Greater(t, stats.trimmed, 0, "no log start moved")
}
