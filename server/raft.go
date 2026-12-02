package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/nats-io/nats.go"

	natslog "github.com/liftbridge-io/nats-on-a-log"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

const (
	defaultJoinRaftGroupTimeout       = time.Second
	defaultRaftJoinAttempts           = 30
	defaultBootstrapMisconfigInterval = 10 * time.Second
	defaultRaftApplyTimeout           = 5 * time.Second
)

var (
	raftJoinAttempts           = defaultRaftJoinAttempts
	bootstrapMisconfigInterval = defaultBootstrapMisconfigInterval
)

// timeoutFuture wraps a raft.Future with a timeout on the call to Error().
// This is used as a workaround to an issue in the Hashicorp Raft library in
// which Raft operations can deadlock if a quorum cannot be reached (which can
// be indefinitely, e.g. in the case of shutting down the cluster). See this
// issue: https://github.com/hashicorp/raft/issues/498.
type timeoutFuture struct {
	deadline  time.Time
	wrapped   raft.Future
	mu        sync.RWMutex
	responded bool
	err       error
}

// newTimeoutFuture returns a raft.ApplyFuture wrapping the provided
// raft.Future whose call to Error() will timeout at the given deadline.
func newTimeoutFuture(deadline time.Time, wrapped raft.Future) raft.ApplyFuture {
	return &timeoutFuture{
		deadline: deadline,
		wrapped:  wrapped,
	}
}

func (t *timeoutFuture) Error() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.responded {
		return t.err
	}

	errC := make(chan error, 1)
	go func() {
		errC <- t.wrapped.Error()
	}()

	var err error
	select {
	case e := <-errC:
		err = e
	case <-time.After(time.Until(t.deadline)):
		err = errors.New("raft operation timed out")
	}

	t.responded = true
	t.err = err
	return err
}

func (t *timeoutFuture) Response() interface{} {
	if applyFuture, ok := t.wrapped.(raft.ApplyFuture); ok {
		return applyFuture.Response()
	}
	return nil
}

func (t *timeoutFuture) Index() uint64 {
	if applyFuture, ok := t.wrapped.(raft.ApplyFuture); ok {
		return applyFuture.Index()
	}
	return 0
}

// raftNode is a handle to a member in a Raft consensus group.
type raftNode struct {
	leader       int64
	sync.Mutex   // Serializes applyOperation
	shutdownOnce sync.Once
	shutdownErr  error
	*raft.Raft
	store     *raftboltdb.BoltStore
	transport *raft.NetworkTransport
	logInput  io.WriteCloser
	notifyCh  <-chan bool

	joinMu   sync.Mutex
	joinSub  *nats.Subscription // Guarded by joinMu
	shutDown bool               // Guarded by joinMu: no join subscription is kept after
}

// setJoinSub keeps the join request subscription, unless the node already
// shut down (Stop ran meanwhile): it's unsubscribed then, and this returns
// false.
func (r *raftNode) setJoinSub(sub *nats.Subscription) bool {
	r.joinMu.Lock()
	defer r.joinMu.Unlock()
	if r.shutDown {
		sub.Unsubscribe() // nolint: errcheck
		return false
	}
	r.joinSub = sub
	return true
}

// isLeader indicates if the Raft node is currently the leader.
func (r *raftNode) isLeader() bool {
	return atomic.LoadInt64(&(r.leader)) == 1
}

// setLeader sets the Raft node as the current leader or as a follower.
func (r *raftNode) setLeader(leader bool) {
	var flag int64
	if leader {
		flag = 1
	}
	atomic.StoreInt64(&(r.leader), flag)
}

// applyOperation proposes the given operation to the Raft cluster. This should
// only be called when the server is metadata leader. However, if the server
// has lost leadership, the returned future will yield an error. This will use
// the deadline provided on the context and check for preconditions using the
// supplied function, if provided. This will only return an error if
// preconditions have failed, indicating the operation was not proposed to the
// Raft cluster.
func (r *raftNode) applyOperation(ctx context.Context, op *proto.RaftLog,
	checkPreconditions func(*proto.RaftLog) error) (raft.ApplyFuture, error) {

	data, err := op.Marshal()
	if err != nil {
		panic(err)
	}

	// We will acquire the mutex to prevent Raft operations from interleaving
	// such that preconditions can be validated.
	r.Lock()
	defer r.Unlock()

	// Waiting for the lock may have used up the caller's time: don't queue
	// an operation it has given up on (Raft would still apply it).
	if err := ctx.Err(); err != nil {
		return failedFuture{err}, nil
	}
	deadline := computeDeadline(ctx)

	if checkPreconditions != nil {
		// Ensure the FSM is up to date by issuing a barrier.
		barrierFuture := newTimeoutFuture(deadline, r.Barrier(time.Until(deadline)))
		if err := barrierFuture.Error(); err != nil {
			return barrierFuture, nil
		}

		// Check that the FSM preconditions are valid before performing the
		// Raft operation.
		if err := checkPreconditions(op); err != nil {
			return nil, err
		}
	}

	// Apply the Raft Operation.
	return newTimeoutFuture(deadline, r.Apply(data, time.Until(deadline))), nil
}

// getCommitIndex returns the latest committed Raft index.
func (r *raftNode) getCommitIndex() uint64 {
	idx, err := strconv.ParseUint(r.Stats()["commit_index"], 10, 64)
	if err != nil {
		panic(err)
	}
	return idx
}

// shutdown attempts to stop the Raft node.
func (r *raftNode) shutdown() error {
	// Concurrent callers wait for the first one to finish. This doesn't take
	// the node's mutex, which applyOperation holds while waiting on futures.
	r.shutdownOnce.Do(func() { r.shutdownErr = r.doShutdown() })
	return r.shutdownErr
}

func (r *raftNode) doShutdown() error {
	// Keep going past individual errors so everything gets closed.
	var (
		errs     []error
		shutdown raft.Future
	)
	if r.Raft != nil {
		shutdown = r.Raft.Shutdown()
	}
	// Close the transport before waiting for Raft: a follower installing a
	// snapshot reads it on Raft's main loop with no deadline, and only closing
	// the transport unblocks that read. Closing it again later (Raft's
	// shutdown future does) is a no-op.
	if r.transport != nil {
		if err := r.transport.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if shutdown != nil {
		// Wait for Raft to stop, including the FSM goroutine, before closing
		// the store it reads from. Only the future's Error waits.
		if err := shutdown.Error(); err != nil {
			errs = append(errs, err)
		}
	}
	if r.store != nil {
		if err := r.store.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	r.joinMu.Lock()
	r.shutDown = true
	joinSub := r.joinSub
	r.joinMu.Unlock()
	if joinSub != nil {
		if err := joinSub.Unsubscribe(); err != nil {
			errs = append(errs, err)
		}
	}
	if r.logInput != nil {
		if err := r.logInput.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// raftLogger implements io.WriteCloser by piping data to the Server logger.
type raftLogger struct {
	*Server
}

// Write pipes the given data to the Server logger.
func (r *raftLogger) Write(b []byte) (int, error) {
	if !r.config.LogRaft {
		return len(b), nil
	}
	levelStart := bytes.IndexByte(b, '[')
	if levelStart != -1 {
		switch b[levelStart+1] {
		case 'D': // [DEBUG]
			r.logger.Debugf("%s", b[levelStart+8:])
		case 'I': // [INFO]
			r.logger.Infof("%s", b[levelStart+7:])
		case 'W': // [WARN]
			r.logger.Warnf("%s", b[levelStart+7:])
		case 'E': // [ERR]
			r.logger.Errorf("%s", b[levelStart+6:])
		default:
			r.logger.Infof("%s", b)
		}
	}
	return len(b), nil
}

// Close is a no-op to implement io.WriteCloser.
func (r *raftLogger) Close() error { return nil }

// setupMetadataRaft creates and starts an embedded Raft node for replicating
// cluster metadata. The node will load configuration from previous state, if
// there is any. If there isn't previous state, depending on server
// configuration, this will attempt to join an existing cluster, bootstrap as a
// seed node, or bootstrap using a predefined cluster configuration (see
// joinDecision). A server joining for the first time without bootstrap flags
// attempts to join for up to 30 seconds before giving up and returning an
// error; other joins continue in the background, the partitions held until
// they're done.
func (s *Server) setupMetadataRaft() (*raftNode, error) {
	node, _, err := s.createRaftNode()
	if err != nil {
		return nil, err
	}

	// Bootstrap if createRaftNode decided to (a new cluster, or peers mode
	// without state, see joinDecision).
	if s.raftBootstrap {
		if err := s.bootstrapCluster(node.Raft); err != nil {
			node.shutdown()
			return nil, err
		}
		s.logger.Debug("Successfully bootstrapped metadata Raft group")
	}
	switch {
	case s.joiningWithoutData && s.joinFirstTime:
		// A server joining for the first time (no bootstrap flags, no
		// earlier join): give up if the cluster can't be reached, so a
		// misconfiguration is reported (it joins again when restarted, see
		// joiningMarker).
		if err := s.joinCluster(false, false, s.joinNonce); err != nil {
			node.shutdown()
			return nil, err
		}
	case s.joiningWithoutData:
		// Otherwise join in the background, as long as it takes: the
		// partitions are held until it's done (see joinHold). Blocking
		// startup here would leave Raft's leadership notifications
		// unread, and it waits for them.
		s.startGoroutine(func() {
			if err := s.joinCluster(true, false, s.joinNonce); err != nil {
				s.logger.Errorf("Failed to join metadata Raft group: %v", err)
			}
		})
	default:
		// A server with its state that isn't admitted (one that
		// bootstrapped the cluster, or a member from before admissions)
		// asks to be, so that it's reset if it ever rejoins without it.
		s.startGoroutine(s.ensureAdmitted)
	}
	if s.config.Clustering.RaftBootstrapSeed {
		// If node is started with bootstrap, regardless if state exists or
		// not, try to detect (and report) other nodes in same cluster started
		// with bootstrap=true.
		s.startGoroutine(s.detectBootstrapMisconfig)
	}

	return node, nil
}

// admitJoin records a join on the metadata leader (see AdmitServerOp and
// ResetServerOp) and returns the index the joining server must apply:
//
//   - A server that isn't admitted is admitted: it had no data to lose.
//   - A join with the nonce the server's admission was recorded with is a
//     retry (its answer was lost): it gets the same index.
//   - An admit-only join (a server with its state) of an admitted server does
//     nothing.
//   - Otherwise the server was admitted and joins again without its state: it
//     lost its data (and its partition data, kept in the same directory), so
//     it's removed from every ISR before it rejoins, or a failover could
//     elect it with none of the committed messages (#563).
//
// It also reports whether the join admitted the server for the first time (it
// had no data to lose, so it may vote, see voteFenceTransport).
func (s *Server) admitJoin(req *proto.RaftJoinRequest) (uint64, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultRaftApplyTimeout)
	defer cancel()
	adm, admitted := s.metadata.Admission(req.NodeID)
	switch {
	case !admitted:
		index, err := s.metadata.AdmitServer(ctx, req.NodeID, req.Nonce)
		return index, err == nil, err
	case req.Nonce != "" && adm.nonce == req.Nonce:
		return adm.index, !adm.reset, nil
	case req.AdmitOnly:
		return adm.index, false, nil
	default:
		s.logger.Warnf("Server %s rejoined the metadata Raft group without state: it lost its data. "+
			"Removing it from every ISR; it rejoins them once it has caught up", req.NodeID)
		index, err := s.metadata.ResetServer(ctx, req.NodeID, req.Nonce, adm.nonce)
		return index, false, err
	}
}

// ensureAdmitted asks the metadata leader to admit this server (see
// AdmitServerOp) unless it is, once its metadata is replayed, retrying until
// it is or the server stops.
func (s *Server) ensureAdmitted() {
	nonce := newJoinNonce()
	for {
		select {
		case <-s.shutdownCh:
			return
		case <-time.After(time.Second):
		}
		s.fsmMu.Lock()
		replaying := s.recovery.active
		s.fsmMu.Unlock()
		if replaying {
			continue
		}
		if s.metadata.IsAdmitted(s.config.Clustering.ServerID) {
			return
		}
		if err := s.joinCluster(true, true, nonce); err == nil {
			return
		}
	}
}

// establishedServerExists asks the other servers for stateProbeLoneWindow
// whether any is an established member (with Raft state, not joining itself),
// for a peers-mode server starting without state: if one is, the cluster
// exists and this server lost its data.
func (s *Server) establishedServerExists() (bool, error) {
	inbox := nats.NewInbox()
	sub, err := s.ncRaft.SubscribeSync(inbox)
	if err != nil {
		return false, err
	}
	defer sub.Unsubscribe()
	started := time.Now()
	for time.Since(started) < stateProbeLoneWindow {
		select {
		case <-s.shutdownCh:
			return false, errors.New("server is stopping")
		default:
		}
		if err := s.ncRaft.PublishRequest(s.stateProbeSubject(), inbox, nil); err != nil {
			return false, err
		}
		deadline := time.Now().Add(stateProbeInterval)
		for {
			msg, err := sub.NextMsg(time.Until(deadline))
			if err != nil {
				break
			}
			a, ok := parseStateAnswer(msg.Data)
			if !ok || a.id == s.config.Clustering.ServerID {
				continue
			}
			if a.established() {
				s.logger.Warnf("Server %s is an established member: the cluster exists and this peer "+
					"lost its data. Joining it instead of bootstrapping", a.id)
				return true, nil
			}
		}
	}
	return false, nil
}

// stateAnswer is a server's answer to a state probe (see serveStateProbe).
type stateAnswer struct {
	hasState bool
	id       string
	port     string
	ips      []string
	holding  bool
}

// established reports whether the answering server is an established member:
// it has Raft state and isn't joining without its data.
func (a stateAnswer) established() bool {
	return a.hasState && !a.holding
}

// parseStateAnswer parses "<state> <id> <port> <ips|-> <holding>".
func parseStateAnswer(data []byte) (stateAnswer, bool) {
	f := strings.Fields(string(data))
	if len(f) < 2 {
		return stateAnswer{}, false
	}
	a := stateAnswer{hasState: f[0] == "1", id: f[1]}
	if len(f) > 2 {
		a.port = f[2]
	}
	if len(f) > 3 && f[3] != "-" {
		a.ips = strings.Split(f[3], ",")
	}
	if len(f) > 4 {
		a.holding = f[4] == "1"
	}
	return a, true
}

// releaseFenceForNewPeers lets a peers-mode server that joins without state
// vote once a majority of the peers (counting itself) answered the state probe
// as joining too, and no server answered as an established member (one with
// state that isn't joining itself) in the same round: the peers are forming a
// new cluster, and the first election needs their votes. (If a majority of the
// peers lost their data at once, they're taken for a new cluster: Raft can't
// recover from that.) Otherwise the server stays fenced until it's past its
// join.
func (s *Server) releaseFenceForNewPeers() {
	var others []string
	for _, id := range s.config.Clustering.RaftBootstrapPeers {
		if id != s.config.Clustering.ServerID {
			others = append(others, id)
		}
	}
	inbox := nats.NewInbox()
	sub, err := s.ncRaft.SubscribeSync(inbox)
	if err != nil {
		s.logger.Errorf("Failed to probe the other peers: %v", err)
		return
	}
	defer sub.Unsubscribe()
	isPeer := map[string]bool{}
	for _, id := range others {
		isPeer[id] = true
	}
	// A majority of the peers, counting this one.
	quorum := (len(others)+1)/2 + 1
	for s.voteFenced.Load() {
		select {
		case <-s.shutdownCh:
			return
		default:
		}
		if err := s.ncRaft.PublishRequest(s.stateProbeSubject(), inbox, nil); err != nil {
			s.logger.Warnf("Failed to probe the other peers: %v", err)
		}
		var (
			joining     = map[string]bool{}
			established = false
			deadline    = time.Now().Add(stateProbeInterval)
		)
		for {
			msg, err := sub.NextMsg(time.Until(deadline))
			if err != nil {
				break
			}
			a, ok := parseStateAnswer(msg.Data)
			if !ok || a.id == s.config.Clustering.ServerID {
				continue
			}
			if a.established() {
				established = true
			} else if isPeer[a.id] {
				joining[a.id] = true
			}
		}
		if !established && len(joining)+1 >= quorum {
			s.logger.Infof("A majority of the peers is joining too (a new cluster): this server may vote")
			s.voteFenced.Store(false)
			return
		}
		select {
		case <-s.shutdownCh:
			return
		case <-time.After(time.Second):
		}
	}
}

// joinCluster asks the metadata leader to admit this server, and records the
// index it answers with (see recoveryState.joinHold). It gives up after
// raftJoinAttempts unless unlimited.
func (s *Server) joinCluster(unlimited, admitOnly bool, nonce string) error {
	req, err := proto.MarshalRaftJoinRequest(&proto.RaftJoinRequest{
		NodeID:    s.config.Clustering.ServerID,
		NodeAddr:  s.config.Clustering.ServerID, // NATS transport uses ID for addr.
		Nonce:     nonce,
		AdmitOnly: admitOnly,
	})
	if err != nil {
		panic(err)
	}
	lastLog := time.Now()
	for i := 0; unlimited || i < raftJoinAttempts; i++ {
		select {
		case <-s.shutdownCh:
			return errors.New("server is stopping")
		default:
		}
		if i > 0 {
			time.Sleep(time.Second)
		}
		if unlimited && i > 0 && time.Since(lastLog) > 30*time.Second {
			s.logger.Warnf("Still waiting for the metadata leader to admit this server; its " +
				"partitions don't start until it does")
			lastLog = time.Now()
		}
		s.logger.Debug("Attempting to join metadata Raft group...")
		r, err := s.ncRaft.Request(fmt.Sprintf("%s.join", s.baseMetadataRaftSubject()),
			req, defaultJoinRaftGroupTimeout)
		if err != nil {
			continue
		}
		resp, err := proto.UnmarshalRaftJoinResponse(r.Data)
		if err != nil || resp.Error != "" {
			continue
		}
		if resp.Index == 0 {
			// No index: the server can't tell when it's past its reset
			// (see recoveryState.joinHold). Ask again.
			continue
		}
		if admitOnly {
			s.logger.Debug("Admitted to metadata Raft group")
			return nil
		}
		if resp.Fresh && !s.markFresh() {
			continue
		}
		if f := testAfterJoin.get(); f != nil {
			f(s, resp.Index)
		}
		s.setJoinIndex(resp.Index)
		s.logger.Debug("Successfully joined metadata Raft group")
		return nil
	}
	routes := 0
	if s.embeddedNATS != nil {
		routes = s.embeddedNATS.NumRoutes()
	}
	return fmt.Errorf("failed to join metadata Raft group (routes to other nodes: %d): "+
		"check that clustering.seeds lists reachable nodes and that clustering.secret "+
		"and clustering.tls match theirs", routes)
}

// bootstrapCluster bootstraps the node for the provided Raft group either as a
// seed node or with the given peer configuration, depending on configuration
// and with the latter taking precedence.
func (s *Server) bootstrapCluster(node *raft.Raft) error {
	// Include ourself in the cluster.
	servers := []raft.Server{{
		ID:      raft.ServerID(s.config.Clustering.ServerID),
		Address: raft.ServerAddress(s.config.Clustering.ServerID),
	}}
	if len(s.config.Clustering.RaftBootstrapPeers) > 0 {
		// Bootstrap using provided cluster configuration.
		s.logger.Debug("Bootstrapping metadata Raft group using provided configuration")
		for _, peer := range s.config.Clustering.RaftBootstrapPeers {
			if peer == s.config.Clustering.ServerID {
				// Don't add ourselves twice.
				continue
			}
			servers = append(servers, raft.Server{
				ID:      raft.ServerID(peer),
				Address: raft.ServerAddress(peer), // NATS transport uses ID as addr.
			})
		}
	} else {
		// Bootstrap as a seed node.
		s.logger.Debug("Bootstrapping metadata Raft group as seed node")
	}

	// Enforce quorum size limit. Any servers beyond the limit are non-voters.
	// However, the local server must always be a voter to bootstrap successfully
	// (required by raft v1.7.3+).
	maxQuorum := s.config.Clustering.RaftMaxQuorumSize
	if maxQuorum == 0 || maxQuorum > uint(len(servers)) {
		maxQuorum = uint(len(servers))
	}
	localID := raft.ServerID(s.config.Clustering.ServerID)

	// Sort servers but ensure local server is placed in the voter range.
	// First, sort all servers by ID.
	sort.SliceStable(servers, func(i, j int) bool { return servers[i].ID < servers[j].ID })

	// Find where local server is in the sorted list.
	localIdx := -1
	for i, server := range servers {
		if server.ID == localID {
			localIdx = i
			break
		}
	}

	// If local server would be a non-voter (beyond maxQuorum), swap it with the
	// last voter to ensure it can bootstrap.
	if localIdx >= int(maxQuorum) && maxQuorum > 0 {
		lastVoterIdx := int(maxQuorum) - 1
		servers[localIdx], servers[lastVoterIdx] = servers[lastVoterIdx], servers[localIdx]
	}

	// Mark servers beyond maxQuorum as non-voters.
	for i := int(maxQuorum); i < len(servers); i++ {
		servers[i] = raft.Server{
			ID:       servers[i].ID,
			Address:  servers[i].Address,
			Suffrage: raft.Nonvoter,
		}
	}

	config := raft.Configuration{Servers: servers}
	return node.BootstrapCluster(config).Error()
}

// detectBootstrapMisconfig attempts to detect if any other servers were
// started in bootstrap seed mode. If any are detected, the server will panic
// since this is a fatal state.
func (s *Server) detectBootstrapMisconfig() {
	srvID := []byte(s.config.Clustering.ServerID)
	subj := fmt.Sprintf("%s.bootstrap", s.baseMetadataRaftSubject())
	s.ncRaft.Subscribe(subj, func(m *nats.Msg) {
		if m.Data != nil {
			// Ignore message to ourself
			if string(m.Data) != s.config.Clustering.ServerID {
				m.Respond(srvID)
				s.logger.Fatalf("Server %s was also started with raft.bootstrap.seed", string(m.Data))
			}
		}
	})
	inbox := fmt.Sprintf("%s.bootstrap.reply", s.baseMetadataRaftSubject())
	s.ncRaft.Subscribe(inbox, func(m *nats.Msg) {
		s.logger.Fatalf("Server %s was also started with raft.bootstrap.seed", string(m.Data))
	})
	if err := s.ncRaft.Flush(); err != nil {
		s.logger.Errorf("Error setting up bootstrap misconfiguration detection: %v", err)
		return
	}
	ticker := time.NewTicker(bootstrapMisconfigInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.shutdownCh:
			return
		case <-ticker.C:
			if err := s.ncRaft.PublishRequest(subj, inbox, srvID); err != nil {
				s.logger.Errorf("Error publishing bootstrap misconfiguration detection message: %v", err)
			}
		}
	}
}

// testBeforeSetRaft, if set, is called right before the Raft node is
// published (tests).
var testBeforeSetRaft func(*Server)

// testRaftTrailingLogs, if set, is the number of Raft log entries kept after
// a snapshot (tests use it to make lagging servers install snapshots).
var testRaftTrailingLogs uint64

// createRaftNode creates and starts an embedded Raft node for replicating
// cluster metadata. It returns a bool indicating if the Raft node had existing
// state that was loaded.
func (s *Server) createRaftNode() (*raftNode, bool, error) {
	path := filepath.Join(s.config.DataDir, "raft")

	// Configure Raft.
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(s.config.Clustering.ServerID)
	logWriter := &raftLogger{s}
	config.LogOutput = logWriter
	if s.config.Clustering.RaftSnapshotThreshold != 0 {
		config.SnapshotThreshold = s.config.Clustering.RaftSnapshotThreshold
	}
	if testRaftTrailingLogs != 0 {
		config.TrailingLogs = testRaftTrailingLogs
	}
	// The server restores the latest snapshot itself before starting Raft
	// (see prepareRecovery), so every FSM restore is a snapshot installed at
	// runtime.
	config.NoSnapshotRestoreOnStart = true

	// Setup a channel for reliable leader notifications.
	raftNotifyCh := make(chan bool, 1)
	config.NotifyCh = raftNotifyCh

	// Setup Raft communication.
	tr, err := natslog.NewNATSTransport(s.config.Clustering.ServerID, s.baseMetadataRaftSubject()+".",
		s.ncRaft, 2*time.Second, logWriter)
	if err != nil {
		return nil, false, err
	}

	// Create the snapshot store. This allows Raft to truncate the log.
	snapshots, err := raft.NewFileSnapshotStore(path, s.config.Clustering.RaftSnapshots, logWriter)
	if err != nil {
		tr.Close()
		return nil, false, fmt.Errorf("file snapshot store: %s", err)
	}

	// Create the log store and cache.
	logStore, err := raftboltdb.NewBoltStore(filepath.Join(path, "raft.db"))
	if err != nil {
		tr.Close()
		return nil, false, fmt.Errorf("new bolt store: %s", err)
	}
	cacheStore, err := raft.NewLogCache(s.config.Clustering.RaftCacheSize, logStore)
	if err != nil {
		tr.Close()
		logStore.Close()
		return nil, false, err
	}

	// Check if there is existing state. Done before starting Raft so a
	// failure here doesn't have to shut it down.
	existingState, err := raft.HasExistingState(cacheStore, logStore, snapshots)
	if err != nil {
		tr.Close()
		logStore.Close()
		return nil, false, err
	}

	// Leader epochs are Raft indices: any epoch up to here may have been led
	// by this server before it started (see partition.mustFence).
	// The log store may end below an installed snapshot's index (log
	// compaction keeps its own last index), so take the larger.
	lastIndex, err := logStore.LastIndex()
	if err != nil {
		tr.Close()
		logStore.Close()
		return nil, false, err
	}
	if metas, err := snapshots.List(); err == nil && len(metas) > 0 && metas[0].Index > lastIndex {
		lastIndex = metas[0].Index
	}
	atomic.StoreUint64(&s.startupRaftIndex, lastIndex)

	if existingState {
		if err := s.prepareRecovery(snapshots, logStore); err != nil {
			tr.Close()
			logStore.Close()
			return nil, false, fmt.Errorf("failed to recover metadata: %w", err)
		}
	} else {
		s.fsmMu.Lock()
		s.recovery.firstApply = true
		s.fsmMu.Unlock()
	}
	// Decide whether this server bootstraps a new cluster and whether it
	// joins without its data (see joinDecision). Joining holds its partitions
	// until it's past its join, recorded durably first: Raft persists state
	// (a term, entries) as soon as the metadata leader reaches it, so after a
	// restart before the join finished it would otherwise start as a member
	// in good standing.
	bootstrap, joining, writeMarker, err := s.joinDecision(existingState)
	if err != nil {
		tr.Close()
		logStore.Close()
		return nil, false, err
	}
	if writeMarker {
		if err := s.writeJoiningMarker(newJoinNonce()); err != nil {
			tr.Close()
			logStore.Close()
			return nil, false, err
		}
	}
	if joining {
		nonce, fresh, err := s.readJoiningMarker()
		if err != nil {
			tr.Close()
			logStore.Close()
			return nil, false, err
		}
		s.joinNonce = nonce
		// A server that joins without its data doesn't vote until it's past
		// its join, unless it was admitted for the first time (see
		// voteFenceTransport).
		s.voteFenced.Store(!fresh)
		if !fresh && len(s.config.Clustering.RaftBootstrapPeers) > 0 {
			s.startGoroutine(s.releaseFenceForNewPeers)
		}
	}
	s.raftBootstrap = bootstrap
	s.joiningWithoutData = joining
	s.fsmMu.Lock()
	s.recovery.joinHold = joining
	s.fsmMu.Unlock()

	// Instantiate the Raft node.
	fenced := newVoteFenceTransport(tr, s.voteFenced.Load, s.shutdownCh)
	node, err := raft.NewRaft(config, s, cacheStore, logStore, snapshots, fenced)
	if err != nil {
		tr.Close()
		logStore.Close()
		return nil, false, fmt.Errorf("new raft: %s", err)
	}

	if existingState {
		s.logger.Debug("Loaded existing state for metadata Raft group")
	}

	// Publish the node before anything else can fail: the FSM's first apply
	// waits for it (getRaft), so shutting Raft down before setRaft could wait
	// on that apply forever.
	raftNode := &raftNode{
		Raft:      node,
		store:     logStore,
		transport: tr,
		logInput:  logWriter,
		notifyCh:  raftNotifyCh,
	}
	if testBeforeSetRaft != nil {
		testBeforeSetRaft(s)
	}
	if !s.setRaft(raftNode) {
		// The server stopped while Raft was starting.
		raftNode.shutdown()
		return nil, false, errors.New("server is stopping")
	}

	// Finish replaying the metadata the server started with if no applied
	// entry does (see recoveryState.caughtUp).
	s.fsmMu.Lock()
	if s.recovery.active && s.recovery.recorded {
		s.watchRecovery()
	}
	s.fsmMu.Unlock()

	// Handle requests to join the cluster.
	subj := fmt.Sprintf("%s.join", s.baseMetadataRaftSubject())
	sub, err := s.ncRaft.Subscribe(subj, s.newClusterJoinRequestHandler(node))
	if err != nil {
		raftNode.shutdown()
		return nil, false, err
	}
	if !raftNode.setJoinSub(sub) {
		return nil, false, errors.New("server is stopping")
	}

	return raftNode, existingState, nil
}

// newClusterJoinRequestHandler creates a NATS handler for handling requests
// to join the Raft cluster.
func (s *Server) newClusterJoinRequestHandler(node *raft.Raft) func(*nats.Msg) {
	return func(msg *nats.Msg) {
		// Drop the request if we're not the leader. There's no race condition
		// after this check because even if we proceed with the cluster add, it
		// will fail if the node is not the leader as cluster changes go
		// through the Raft log.
		if node.State() != raft.Leader {
			return
		}
		if f := testDropJoin.get(); f != nil && f(s) {
			return
		}
		req, err := proto.UnmarshalRaftJoinRequest(msg.Data)
		if err != nil {
			s.logger.Warn("Invalid join request for metadata Raft group")
			return
		}

		resp := &proto.RaftJoinResponse{}
		index, fresh, err := s.admitJoin(req)
		resp.Fresh = fresh
		if err != nil {
			resp.Error = fmt.Sprintf("failed to admit server %s: %v", req.NodeID, err)
		} else if req.AdmitOnly || req.NodeID == s.config.Clustering.ServerID {
			// A member with its state, or this server (it became the
			// metadata leader while joining): nothing to add.
			resp.Index = index
		} else {
			// Add the node to the cluster with appropriate suffrage. This is
			// idempotent.
			isVoter, err := s.addAsVoter(node)
			if err != nil {
				resp.Error = err.Error()
			} else {
				var future raft.IndexFuture
				if isVoter {
					s.logger.Debugf("Adding server %s to metadata Raft group as voter", req.NodeID)
					future = node.AddVoter(
						raft.ServerID(req.NodeID),
						raft.ServerAddress(req.NodeAddr), 0, 0)
				} else {
					s.logger.Debugf("Adding server %s to metadata Raft group as non-voter", req.NodeID)
					future = node.AddNonvoter(
						raft.ServerID(req.NodeID),
						raft.ServerAddress(req.NodeAddr), 0, 0)
				}
				// Raft may never answer a future it accepted before
				// shutting down: don't wait forever.
				if err := newTimeoutFuture(time.Now().Add(defaultRaftApplyTimeout), future).Error(); err != nil {
					resp.Error = err.Error()
				} else {
					// The joining server starts its partitions once it has
					// applied up to here (see recoveryState.joinHold).
					resp.Index = future.Index()
					if index > resp.Index {
						resp.Index = index
					}
				}
			}
		}

		if resp.Error != "" {
			s.logger.Errorf("Failed to add server %s to metadata Raft group: %s", req.NodeID, resp.Error)
		}

		// Send the response.
		r, err := proto.MarshalRaftJoinResponse(resp)
		if err != nil {
			panic(err)
		}
		if f := testDropJoinAnswer.get(); f != nil && f(req) {
			return
		}
		msg.Respond(r)
	}
}

// addAsVoter returns a bool indicating if a new node to be added to the
// cluster should be added as a voter or not based on current configuration. If
// we are below the max quorum size or there is no quorum limit, the new node
// will be added as a voter.  Otherwise, it's added as a non-voter.
func (s *Server) addAsVoter(node *raft.Raft) (bool, error) {
	maxQuorum := s.config.Clustering.RaftMaxQuorumSize
	if maxQuorum == 0 {
		return true, nil
	}
	// If there is a quorum limit, count the number of voting members.
	future := node.GetConfiguration()
	if err := future.Error(); err != nil {
		return false, err
	}
	voters := uint(0)
	for _, server := range future.Configuration().Servers {
		if server.Suffrage == raft.Voter || server.Suffrage == raft.Staging {
			voters++
		}
	}

	return voters < maxQuorum, nil
}

// baseMetadataRaftSubject returns the base NATS subject used for Raft-related
// operations.
func (s *Server) baseMetadataRaftSubject() string {
	return fmt.Sprintf("%s.raft.metadata", s.config.Clustering.Namespace)
}

// failedFuture is an ApplyFuture for an operation that wasn't applied.
type failedFuture struct{ err error }

func (f failedFuture) Error() error          { return f.err }
func (f failedFuture) Response() interface{} { return nil }
func (f failedFuture) Index() uint64         { return 0 }

func computeDeadline(ctx context.Context) time.Time {
	deadline, ok := ctx.Deadline()
	if ok {
		return deadline
	}
	return time.Now().Add(defaultRaftApplyTimeout)
}

// testDropJoin, if set and true for a server, makes it drop join requests
// (for unit tests).
var testDropJoin testHook[func(*Server) bool]

// testDropJoinAnswer, if set and true for a join request, makes the metadata
// leader handle it but not answer (for unit tests).
var testDropJoinAnswer testHook[func(*proto.RaftJoinRequest) bool]

// testAfterJoin, if set, is called when a join is answered, before the server
// records the answer (for unit tests).
var testAfterJoin testHook[func(*Server, uint64)]

// joinDecision decides how a starting server enters the metadata Raft group:
// whether it bootstraps a new cluster, whether it joins without its data (so
// it's reset and holds its partitions until past its join, see
// recoveryState.joinHold), and whether to write the joining marker for that.
//
//   - With Raft state: neither, unless the joining marker says an earlier join
//     didn't finish.
//   - With the joining marker but no state: join; never bootstrap a seed.
//   - Peers mode without state: bootstrap the peers configuration (the same as
//     the cluster's, and needed for a new cluster's first election) and join.
//     On a new cluster the reset changes nothing; a peer that lost its data
//     is reset. There's no timing involved.
//   - Seed mode without state: a seed that can't have routes (no secret)
//     bootstraps. Otherwise it asks the other servers first (see
//     clusterExists): if one has state, this seed lost its data and joins;
//     it bootstraps only once another server answered it has none.
//   - Otherwise (no bootstrap flags, no state): join.
func (s *Server) joinDecision(existingState bool) (bootstrap, joining, writeMarker bool, err error) {
	var (
		seed  = s.config.Clustering.RaftBootstrapSeed
		peers = len(s.config.Clustering.RaftBootstrapPeers) > 0
	)
	marker := false
	if _, err := os.Stat(s.joiningMarkerPath()); err == nil {
		marker = true
	} else if !os.IsNotExist(err) {
		return false, false, false, fmt.Errorf("failed to check the joining marker: %w", err)
	}
	switch {
	case existingState:
		return false, marker, false, nil
	case peers:
		// Bootstrapping a server that lost its data (its configuration may
		// be only the initial peers, a minority of the cluster since) could
		// let it elect itself or the other wiped peers: if an established
		// server answers, join instead (see establishedServerExists).
		if !skipSeedProbe {
			established, err := s.establishedServerExists()
			if err != nil {
				return false, false, false, err
			}
			if established {
				return false, true, !marker, nil
			}
		}
		return true, true, !marker, nil
	case marker:
		return false, true, false, nil
	case seed:
		if s.config.Clustering.Secret == "" || skipSeedProbe {
			return true, false, false, nil
		}
		exists, err := s.clusterExists()
		if err != nil {
			return false, false, false, err
		}
		if exists {
			return false, true, true, nil
		}
		return true, false, false, nil
	default:
		s.joinFirstTime = true
		return false, true, true, nil
	}
}

// hasRaftState reports whether this server has metadata Raft state on disk,
// before the Raft node is created (see serveStateProbe).
func (s *Server) hasRaftState() (bool, error) {
	path := filepath.Join(s.config.DataDir, "raft")
	if _, err := os.Stat(filepath.Join(path, "raft.db")); os.IsNotExist(err) {
		return false, nil
	}
	store, err := raftboltdb.NewBoltStore(filepath.Join(path, "raft.db"))
	if err != nil {
		return false, err
	}
	defer store.Close()
	snapshots, err := raft.NewFileSnapshotStore(path, s.config.Clustering.RaftSnapshots, io.Discard)
	if err != nil {
		return false, err
	}
	return raft.HasExistingState(store, store, snapshots)
}

// skipSeedProbe makes a seed without state bootstrap without asking the other
// servers first (for unit tests, which start a seed before its peers).
var skipSeedProbe bool

// stateProbeSubject is the subject servers answer whether they have Raft
// state on (see clusterExists).
func (s *Server) stateProbeSubject() string {
	return s.baseMetadataRaftSubject() + ".state"
}

// serveStateProbe answers state probes from servers starting without state:
// "1 <id>" if this server has Raft state (on disk when it started, or since),
// "0 <id>" otherwise. It's subscribed right after the NATS connections exist,
// before the (possibly slow) metadata recovery, so a starting cluster answers.
func (s *Server) serveStateProbe() error {
	_, err := s.ncRaft.Subscribe(s.stateProbeSubject(), func(m *nats.Msg) {
		state := "0"
		if s.raftHadState.Load() {
			state = "1"
		} else if v := s.raft.Load(); v != nil && v.(*raftNode).LastIndex() > 0 {
			state = "1"
		}
		// Holding: joining without its data (the joining marker exists), read
		// from disk so it's right before this server's Raft starts.
		holding := "0"
		if _, err := os.Stat(s.joiningMarkerPath()); err == nil {
			holding = "1"
		}
		port, ips := s.routeEndpoints()
		ipList := strings.Join(ips, ",")
		if ipList == "" {
			ipList = "-"
		}
		m.Respond([]byte(state + " " + s.config.Clustering.ServerID + " " + port + " " +
			ipList + " " + holding))
	})
	return err
}

// routeEndpoints returns the port and IPs other servers may dial to reach this
// one's routes: the advertised address's, or the listen host's, or (listening
// on every interface) every interface address.
func (s *Server) routeEndpoints() (string, []string) {
	host, port := s.config.Clustering.Listen.Host, strconv.Itoa(s.config.Clustering.Listen.Port)
	if adv := s.config.Clustering.Advertise; adv != "" {
		if h, p, err := net.SplitHostPort(adv); err == nil {
			host, port = h, p
		}
	}
	var ips []string
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() || host == "" {
		if addrs, err := net.InterfaceAddrs(); err == nil {
			for _, a := range addrs {
				if n, ok := a.(*net.IPNet); ok {
					ips = append(ips, n.IP.String())
				}
			}
		}
	} else if resolved, err := net.LookupIP(host); err == nil {
		for _, ip := range resolved {
			ips = append(ips, ip.String())
		}
	}
	return port, ips
}

// clusterExists asks the other servers whether any has Raft state, for a seed
// starting without state: if one does, the cluster exists and this seed lost
// its data. Otherwise:
//
//   - With other servers in clustering.seeds, it returns false only once each
//     of them answered it has no state (a new cluster, or one that lost every
//     server's data). An answer counts for a seed only if it comes from that
//     seed's address. While some haven't answered (routes not up yet, servers
//     still starting, a misconfigured secret), it keeps asking, rather than
//     bootstrap a second cluster.
//   - With none (the others dial this seed, or it runs alone), it asks for
//     stateProbeLoneWindow: a cluster that lists this seed answers within it,
//     unless its servers are all still starting.
func (s *Server) clusterExists() (bool, error) {
	inbox := nats.NewInbox()
	sub, err := s.ncRaft.SubscribeSync(inbox)
	if err != nil {
		return false, err
	}
	defer sub.Unsubscribe()
	var (
		self     = s.config.Clustering.ServerID
		seeds    = s.otherSeeds()
		answered = make([]bool, len(seeds))
		started  = time.Now()
		lastLog  = time.Now()
	)
	for {
		select {
		case <-s.shutdownCh:
			return false, errors.New("server is stopping")
		default:
		}
		if err := s.ncRaft.PublishRequest(s.stateProbeSubject(), inbox, nil); err != nil {
			return false, err
		}
		deadline := time.Now().Add(stateProbeInterval)
		for {
			msg, err := sub.NextMsg(time.Until(deadline))
			if err != nil {
				break // Interval over
			}
			ans, ok := parseStateAnswer(msg.Data)
			if !ok || ans.id == self {
				continue
			}
			id := ans.id
			if ans.hasState {
				s.logger.Warnf("Server %s has metadata Raft state: the cluster exists and this seed "+
					"lost its data. Joining it instead of bootstrapping a new one", id)
				return true, nil
			}
			for i, seed := range seeds {
				if !answered[i] && seedIs(seed, ans.port, ans.ips) {
					answered[i] = true
				}
			}
		}
		if len(seeds) == 0 {
			if time.Since(started) >= stateProbeLoneWindow {
				s.logger.Infof("No other server has metadata Raft state: bootstrapping a new cluster")
				return false, nil
			}
			continue
		}
		var missing []string
		for i, seed := range seeds {
			if !answered[i] {
				missing = append(missing, seed)
			}
		}
		if len(missing) == 0 {
			s.logger.Infof("None of the %d other servers in clustering.seeds has metadata Raft state: "+
				"bootstrapping a new cluster", len(seeds))
			return false, nil
		}
		if time.Since(lastLog) > 10*time.Second {
			s.logger.Warnf("Waiting for %v in clustering.seeds to answer before bootstrapping: this seed "+
				"has no Raft state, and bootstrapping while the cluster exists would split it. Check "+
				"that the servers run, and that clustering.seeds, clustering.secret and clustering.tls "+
				"let them connect", missing)
			lastLog = time.Now()
		}
	}
}

// seedIs reports whether the seed address ("host:port") is a server's whose
// routes listen on the given port and IPs: the same port, and a host that is
// one of the IPs or resolves to one.
func seedIs(seed, port string, ips []string) bool {
	host, seedPort, err := net.SplitHostPort(seed)
	if err != nil || seedPort != port {
		return false
	}
	seedIPs, err := net.LookupIP(host)
	if err != nil {
		return false
	}
	for _, a := range seedIPs {
		for _, b := range ips {
			if ip := net.ParseIP(b); ip != nil && a.Equal(ip) {
				return true
			}
		}
	}
	return false
}

// otherSeeds returns the addresses in clustering.seeds that aren't this
// server's own route address.
func (s *Server) otherSeeds() []string {
	var out []string
	seen := map[string]bool{}
	for _, seed := range s.config.Clustering.Seeds {
		if seen[seed] || s.isOwnRouteAddress(seed) {
			continue
		}
		seen[seed] = true
		out = append(out, seed)
	}
	return out
}

// isOwnRouteAddress reports whether addr is this server's route address: its
// advertised address, or its listen port on a host that resolves to an
// address of this machine's interfaces.
func (s *Server) isOwnRouteAddress(addr string) bool {
	if addr == s.config.Clustering.Advertise {
		return true
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port != strconv.Itoa(s.config.Clustering.Listen.Port) {
		return false
	}
	if host == s.config.Clustering.Listen.Host {
		return true
	}
	ips, err := net.LookupIP(host)
	if err != nil {
		return false
	}
	locals, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, ip := range ips {
		for _, l := range locals {
			if n, ok := l.(*net.IPNet); ok && n.IP.Equal(ip) {
				return true
			}
		}
	}
	return false
}

const (
	// stateProbeInterval is how often a seed starting without state asks
	// again (a request sent before the other servers' subscriptions reach it
	// is lost).
	stateProbeInterval = 200 * time.Millisecond
	// stateProbeLoneWindow is how long a seed starting without state and
	// without other seeds asks (see clusterExists).
	stateProbeLoneWindow = 5 * time.Second
)
