package server

import (
	"errors"
	"fmt"
)

// epochLog is the part of a commit log reconciliation needs.
type epochLog interface {
	LastLeaderEpoch() uint64
	LastOffsetForLeaderEpoch(epoch uint64) (uint64, int64)
	HighWatermark() int64
}

// leaderEpochAsker asks the partition leader for the largest leader epoch in
// its log that is at most the given one, and that epoch's last offset. A
// returned epoch of 0 (never a real epoch: epochs are Raft indices) means the
// leader has no epoch at or below the given one, and the offset is the one
// before its first epoch (earlier versions also return 0, with the old
// meaning).
type leaderEpochAsker func(epoch uint64) (leaderEpoch uint64, endOffset int64, err error)

// errReconcileStopped is returned by a leaderEpochAsker when the follower is
// stopped before the leader answered.
var errReconcileStopped = errors.New("stopped before reconciling with the leader")

// errLeaderEpochAboveAsked is returned when the leader answers with an epoch
// larger than the one asked, which a correct leader never does (and which
// would keep reconciliation from ending).
var errLeaderEpochAboveAsked = errors.New("leader answered with a leader epoch larger than the one asked")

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
// decreases, so this ends. If the follower has no epoch at or below L, all its
// epochs are ones the leader doesn't have.
//
// If the leader has no epoch at or below the asked one (retention or
// compaction removed the start of its log), it can't vouch for the follower's
// entries before its first epoch. The follower keeps only those its high
// watermark covers, which are committed: entries above it and below the
// leader's log start may have diverged, and the leader no longer has those
// offsets anyway. This relies on entries a replica's high watermark covers
// being on every replica that can be elected, and on no replica recording an
// epoch as starting later than the leader that wrote it did (see
// commitLog.append).
func reconcileWithLeader(log epochLog, ask leaderEpochAsker, truncate func(offset int64) error) error {
	asked := log.LastLeaderEpoch()
	for {
		leaderEpoch, leaderEnd, err := ask(asked)
		if err != nil {
			return err
		}
		if leaderEpoch > asked {
			return fmt.Errorf("%w: asked %d, got %d", errLeaderEpochAboveAsked, asked, leaderEpoch)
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
		// The leader has no epoch at or below the one asked (or it's an
		// earlier version, which doesn't report epochs: this then falls back
		// to truncating to the high watermark).
		truncateAt := leaderEnd + 1
		if hw := log.HighWatermark(); hw+1 < truncateAt {
			truncateAt = hw + 1
		}
		return truncateAt, 0, true
	}
	ownEpoch, ownEnd := log.LastOffsetForLeaderEpoch(leaderEpoch)
	if ownEpoch == leaderEpoch {
		// Both logs have epoch leaderEpoch.
		if ownEnd < leaderEnd {
			return ownEnd + 1, 0, true
		}
		return leaderEnd + 1, 0, true
	}
	if ownEpoch == 0 {
		// The follower has no epoch at or below leaderEpoch: every epoch it
		// has is one the leader doesn't. ownEnd is before its first epoch.
		return ownEnd + 1, 0, true
	}
	// The follower's largest epoch at or below leaderEpoch is older: its
	// entries after ownEnd are from epochs the leader doesn't have.
	return ownEnd + 1, ownEpoch, false
}
