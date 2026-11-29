package server

import (
	"context"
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
	dir, err := os.MkdirTemp("", "reconcile_")
	require.NoError(t, err)
	l, err := commitlog.New(commitlog.Options{Path: dir, MaxSegmentBytes: 512})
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
	t.Run("LeaderWithoutEpoch", func(t *testing.T) {
		follower := newTestLog(t, "f", 1, 1, 1, 1)
		require.NoError(t, reconcileWithLeader(follower, func(uint64) (uint64, int64, error) {
			return 0, 1, nil
		}, follower.Truncate))
		require.Equal(t, int64(1), follower.NewestOffset())
	})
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
	storm      bool // Elect often, so replicas lead without having reconciled
}

// simulationStats counts what the simulations exercised, so the test fails
// if they stop covering the cases that matter.
type simulationStats struct {
	multiRound   int // reconciliations that needed more than one round
	truncated    int // reconciliations that removed messages
	compactedOut int // messages compaction removed from replicas
	elections    int
}

func newSimulation(t *testing.T, seed int64, stats *simulationStats) *simulation {
	s := &simulation{t: t, rng: rand.New(rand.NewSource(seed)), stats: stats}
	for i := 0; i < 3; i++ {
		dir, err := os.MkdirTemp("", "reconcile_sim_")
		require.NoError(t, err)
		s.dirs = append(s.dirs, dir)
		s.logs = append(s.logs, s.open(dir))
		s.inISR = append(s.inISR, true)
		s.reconciled = append(s.reconciled, true)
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
	l, err := commitlog.New(commitlog.Options{Path: dir, MaxSegmentBytes: 256, Compact: true})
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
		appendTestMessages(t, leader, "r"+strconv.Itoa(s.leader), epochs...)

	case op < 65: // A follower reconciles if needed, then replicates.
		f := s.randomFollower()
		if !s.reconciled[f] {
			s.reconcile(f)
			requirePrefix(t, s.logs[f], leader, "step %d: follower %d not a prefix after reconciling", i, f)
			s.reconciled[f] = true
		}
		from := s.logs[f].NewestOffset() + 1
		if missing := leader.NewestOffset() - from + 1; missing > 0 {
			copyTestMessages(t, leader, s.logs[f], from, from+s.rng.Int63n(missing))
		}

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

	default: // A follower crashes and restarts.
		f := s.randomFollower()
		require.NoError(t, s.logs[f].Close())
		s.logs[f] = s.open(s.dirs[f])
		s.reconciled[f] = false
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
		return ask(epoch)
	}, s.logs[f].Truncate))
	if rounds > 1 {
		s.stats.multiRound++
	}
	if s.logs[f].NewestOffset() < before {
		s.stats.truncated++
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
		msgs := readTestLog(s.t, s.logs[s.leader], s.committedEnd()+1, end)
		// Not compacted yet: it's above every replica's HW.
		require.Len(s.t, msgs, int(end-s.committedEnd()))
		s.committed = append(s.committed, msgs...)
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
	latest := make(map[string]int64)
	for _, m := range s.committed {
		latest[m.key] = m.offset
		if lm, ok := leader[m.offset]; ok {
			require.Equal(s.t, m.value, lm.value, "step %d: leader %d diverged from committed at %d", i, s.leader, m.offset)
		}
	}
	for key, offset := range latest {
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
			// Finally every follower reconciles and catches up.
			leader := s.logs[s.leader]
			for r, l := range s.logs {
				if r == s.leader {
					continue
				}
				s.reconcile(r)
				requirePrefix(t, l, leader, "follower %d not a prefix at the end", r)
				copyTestMessages(t, leader, l, l.NewestOffset()+1, leader.NewestOffset())
				requirePrefix(t, l, leader)
			}
		})
	}
	t.Logf("simulation coverage: %+v", *stats)
	require.Greater(t, stats.multiRound, 0, "no multi-round reconciliation exercised")
	require.Greater(t, stats.truncated, 0, "no truncating reconciliation exercised")
	require.Greater(t, stats.compactedOut, 0, "no compaction exercised")
	require.Greater(t, stats.elections, 0, "no election exercised")
}
