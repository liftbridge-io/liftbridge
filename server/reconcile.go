package server

import "errors"

// epochLog is the part of a commit log reconciliation needs.
type epochLog interface {
	LastLeaderEpoch() uint64
	LastOffsetForLeaderEpoch(epoch uint64) (uint64, int64)
}

// leaderEpochAsker asks the partition leader for the largest leader epoch in
// its log that is at most the given one, and that epoch's last offset. A
// returned epoch of 0 means the leader didn't report one (earlier versions).
type leaderEpochAsker func(epoch uint64) (leaderEpoch uint64, endOffset int64, err error)

// errReconcileStopped is returned by a leaderEpochAsker when the follower is
// stopped before the leader answered.
var errReconcileStopped = errors.New("stopped before reconciling with the leader")

// reconcileWithLeader truncates a follower's log so that it is a prefix of
// the leader's, using leader epochs (as in Kafka's KIP-101 and KIP-279).
//
// It asks the leader about the follower's latest epoch. The leader answers
// with the largest epoch in its log that is at most that one, L, and L's last
// offset. If the follower also has epoch L, entries up to the smaller of the
// two logs' ends of L were written by L's leader on both sides and match, so
// the follower truncates after that and is done. If it doesn't, the follower
// has epochs the leader never saw after its own largest epoch below L, F: it
// truncates after F's end and asks again about F. The asked epoch strictly
// decreases, so this ends.
func reconcileWithLeader(log epochLog, ask leaderEpochAsker, truncate func(offset int64) error) error {
	asked := log.LastLeaderEpoch()
	for {
		leaderEpoch, leaderEnd, err := ask(asked)
		if err != nil {
			return err
		}
		truncateAt, next, done := reconcileStep(log, leaderEpoch, leaderEnd)
		if err := truncate(truncateAt); err != nil {
			return err
		}
		if done {
			return nil
		}
		asked = next
	}
}

// reconcileStep decides one round of reconcileWithLeader given the leader's
// answer: the offset to truncate the follower's log at, and whether it's done
// or must ask the leader again about the returned epoch.
func reconcileStep(log epochLog, leaderEpoch uint64, leaderEnd int64) (int64, uint64, bool) {
	if leaderEpoch == 0 {
		// The leader didn't say which epoch its end offset is for (earlier
		// versions answer for the epoch asked).
		return leaderEnd + 1, 0, true
	}
	ownEpoch, ownEnd := log.LastOffsetForLeaderEpoch(leaderEpoch)
	if ownEpoch == leaderEpoch {
		// Both logs have epoch leaderEpoch (or the follower has no epoch at
		// or below it, in which case ownEnd is before its first epoch).
		if ownEnd < leaderEnd {
			return ownEnd + 1, 0, true
		}
		return leaderEnd + 1, 0, true
	}
	// The follower's largest epoch at or below leaderEpoch is older: its
	// entries after ownEnd are from epochs the leader doesn't have.
	return ownEnd + 1, ownEpoch, false
}
