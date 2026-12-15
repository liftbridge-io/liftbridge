package server

import (
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	gnatsd "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
	"github.com/pkg/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"github.com/liftbridge-io/liftbridge/server/health"
	"github.com/liftbridge-io/liftbridge/server/logger"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
	"github.com/liftbridge-io/liftbridge/server/telemetry"
)

const stateFile = "liftbridge"

const (
	streamsConnName     = "streams"
	raftConnName        = "raft"
	replicationConnName = "replication"
	acksConnName        = "acks"
	publishesConnName   = "publishes"
	activityStream      = "__activity"
	cursorsStream       = "__cursors"
)

// reservedStreams contains reserved internal stream names.
var reservedStreams = []string{activityStream, cursorsStream}

// RaftLog represents an entry into the Raft log.
type RaftLog struct {
	*raft.Log
}

// RaftLogListener is a listener for Raft logs.
type RaftLogListener interface {
	Receive(*RaftLog)
}

// getAuthzEnforcer returns the authorization enforcer, or nil if authorization
// is not enabled or the API server has not set it up yet. Signal handling
// starts before the API server, so the SIGHUP handler must use this. It has its
// own lock because Stop holds mu while shutting down, and the signal loop must
// not block behind that.
func (s *Server) getAuthzEnforcer() *authzEnforcer {
	s.authzEnforcerMu.RLock()
	defer s.authzEnforcerMu.RUnlock()
	return s.authzEnforcer
}

// Server is the main Liftbridge object. Create it by calling New or
// RunServerWithConfig.
type Server struct {
	started            int32       // Atomic: Start completed
	startupRaftIndex   uint64      // Atomic: leader epochs this server may have led with state it no longer has (Raft log end at startup, raised by snapshot installs)
	joiningWithoutData bool        // Set at startup if this server joins the cluster without its data (see joiningMarker)
	joinFirstTime      bool        // Set at startup if this server joins the cluster for the first time (see joinDecision)
	joinNonce          string      // Identifies this server's join in progress (see RaftJoinRequest)
	raftBootstrap      bool        // Set at startup if this server bootstraps the metadata Raft group (see joinDecision)
	voteFenced         atomic.Bool // Set while this server must not vote (see voteFenceTransport)
	raftHadState       atomic.Bool // Set at startup if this server had metadata Raft state on disk (see serveStateProbe)
	fencesMu           sync.Mutex
	fences             map[fenceKey]struct{} // Leader epochs being fenced (see fenceRestartedLeader)
	fenceSlots         chan struct{}         // Limits concurrent fence attempts
	handoffOnce        sync.Once             // Hands off partition leadership on the first Stop
	config             *Config
	listener           net.Listener
	port               int
	embeddedNATS       *gnatsd.Server
	natsToken          string          // Authenticates this process's connections to embeddedNATS.
	natsAccount        *gnatsd.Account // embeddedNATS's global account, for interest lookups.
	nc                 *nats.Conn
	ncRaft             *nats.Conn
	ncRepl             *nats.Conn
	ncAcks             *nats.Conn
	ncPublishes        *nats.Conn
	logger             logger.Logger
	grpcServer         *grpc.Server
	api                *apiServer
	metadata           *metadataAPI
	shutdownCh         chan struct{}
	raftInitialized    chan struct{}
	raftInitOnce       sync.Once // Closes raftInitialized
	raft               atomic.Value
	leaderSub          *nats.Subscription
	fsmMu              sync.Mutex    // Serializes FSM applies, restores and recovery
	recovery           recoveryState // Guarded by fsmMu
	mu                 sync.RWMutex
	shutdown           bool
	running            bool
	goroutineWait      sync.WaitGroup
	activity           *activityManager
	cursors            *cursorManager
	raftLogListenersMu sync.RWMutex
	raftLogListeners   []RaftLogListener
	authzEnforcerMu    sync.RWMutex
	authzEnforcer      *authzEnforcer // Guarded by authzEnforcerMu
	telemetry          *telemetry.Collector
	// ignoreServerInfoRequests makes the server stop answering broker
	// surveys (tests: a member that is reachable but doesn't answer).
	ignoreServerInfoRequests atomic.Bool
}

// RunServerWithConfig creates and starts a new Server with the given
// configuration. It returns an error if the Server failed to start.
func RunServerWithConfig(config *Config) (*Server, error) {
	server := New(config)
	err := server.Start()
	return server, err
}

// New creates a new Server with the given configuration. Call Start to run the
// Server.
func New(config *Config) *Server {
	// Default data path to /tmp/liftbridge/<namespace> if not set.
	if config.DataDir == "" {
		config.DataDir = filepath.Join("/tmp", "liftbridge", config.Clustering.Namespace)
	}
	logger := logger.NewLogger(config.LogLevel)
	if config.LogSilent {
		logger.Silent(true)
	}
	s := &Server{
		config:          config,
		logger:          logger,
		shutdownCh:      make(chan struct{}),
		raftInitialized: make(chan struct{}),
	}
	// Set before Raft starts: starting partitions (e.g. when recovery
	// finishes) uses it.
	s.api = &apiServer{Server: s}
	s.metadata = newMetadataAPI(s)
	s.activity = newActivityManager(s)
	s.cursors = newCursorManager(s)
	return s
}

// Start the Server. This is not a blocking call. It will return an error if
// the Server cannot start properly.
func (s *Server) Start() (err error) {
	defer func() {
		if err != nil {
			s.Stop()
		}
	}()

	if err := s.config.validateAuthz(); err != nil {
		return errors.Wrap(err, "invalid authorization configuration")
	}
	if err := s.config.validateClustering(); err != nil {
		return errors.Wrap(err, "invalid clustering configuration")
	}

	// Create the data directory if it doesn't exist.
	if err := os.MkdirAll(s.config.DataDir, os.ModePerm); err != nil {
		return errors.Wrap(err, "failed to create data path directories")
	}

	// Recover and persist metadata state.
	if err := s.recoverAndPersistState(); err != nil {
		return errors.Wrap(err, "failed to recover or persist metadata state")
	}

	// Initialize telemetry collector.
	if s.config.Telemetry.Enabled {
		telemetryCfg := &telemetry.Config{
			Enabled:  true,
			Interval: time.Duration(s.config.Telemetry.IntervalSeconds) * time.Second,
			DataDir:  s.config.DataDir,
		}
		var telemetryErr error
		s.telemetry, telemetryErr = telemetry.New(telemetryCfg, Version, s.logger)
		if telemetryErr != nil {
			s.logger.Warnf("Failed to initialize telemetry: %v", telemetryErr)
		}
	}

	s.logger.Infof("Liftbridge Version:        %s", Version)
	s.logger.Infof("Server ID:                 %s", s.config.Clustering.ServerID)
	s.logger.Infof("Namespace:                 %s", s.config.Clustering.Namespace)
	s.logger.Infof("Default Retention Policy:  %s", s.config.Streams.RetentionString())
	s.logger.Infof("Default Partition Pausing: %s", s.config.Streams.AutoPauseString())
	if s.config.deprecatedEmbeddedNATS {
		s.logger.Warn("nats.embedded / --embedded-nats is deprecated and has no effect: " +
			"NATS always runs inside Liftbridge. Remove it; it will be rejected in a future release.")
	}

	// Every node runs NATS internally; nodes mesh through its routes.
	if err := s.startEmbeddedNATS(); err != nil {
		return errors.Wrap(err, "failed to start embedded NATS server")
	}

	if err := s.createNATSConns(); err != nil {
		return errors.Wrap(err, "failed to connect to NATS")
	}

	// Answer servers starting without state whether this one has some, before
	// the metadata recovery (see clusterExists).
	hadState, err := s.hasRaftState()
	if err != nil {
		return errors.Wrap(err, "failed to check metadata Raft state")
	}
	s.raftHadState.Store(hadState)
	if err := s.serveStateProbe(); err != nil {
		return errors.Wrap(err, "failed to subscribe to state probes")
	}

	listenAddress := s.config.GetListenAddress()
	hp := net.JoinHostPort(listenAddress.Host, strconv.Itoa(listenAddress.Port))
	l, err := net.Listen("tcp", hp)
	if err != nil {
		return errors.Wrap(err, "failed starting listener")
	}
	s.listener = l
	s.port = l.Addr().(*net.TCPAddr).Port

	s.logger.Infof("Starting Liftbridge server on %s...",
		net.JoinHostPort(listenAddress.Host, strconv.Itoa(s.port)))

	// Set a lower bound of one second for SegmentMaxAge to avoid frequent log
	// rolls which will cause performance problems. This is mainly here because
	// SegmentMaxAge defaults to RetentionMaxAge if it's not set explicitly,
	// so users could otherwise unknowingly cause frequent log rolls.
	if logRollTime := s.config.Streams.SegmentMaxAge; logRollTime != 0 && logRollTime < time.Second {
		s.logger.Infof("Defaulting %s to 1 second to avoid frequent log rolls", configStreamsSegmentMaxAge)
		s.config.Streams.SegmentMaxAge = time.Second
	}

	raftNode, err := s.setupMetadataRaft()
	if err != nil {
		return errors.Wrap(err, "failed to start Raft node")
	}

	if _, err := s.ncRaft.Subscribe(s.getServerInfoInbox(), s.handleServerInfoRequest); err != nil {
		return errors.Wrap(err, "failed to subscribe to server info subject")
	}

	inbox := s.getPartitionStatusInbox(s.config.Clustering.ServerID)
	if _, err := s.ncRaft.Subscribe(inbox, s.handlePartitionStatusRequest); err != nil {
		return errors.Wrap(err, "failed to subscribe to partition status subject")
	}

	inbox = s.getPartitionNotificationInbox(s.config.Clustering.ServerID)
	if _, err := s.ncRepl.Subscribe(inbox, s.handlePartitionNotification); err != nil {
		return errors.Wrap(err, "failed to subscribe to partition notification subject")
	}

	if !s.config.DisableSignalHandling {
		s.handleSignals()
	}

	if err := s.startAPIServer(); err != nil {
		return errors.Wrap(err, "failed to start API server")
	}

	s.startRaftLeadershipLoop(raftNode)
	s.startMeshCheck()

	// Start telemetry collector.
	if s.telemetry != nil {
		s.telemetry.Start()
	}

	atomic.StoreInt32(&s.started, 1)
	return nil
}

// Stop will attempt to gracefully shut the Server down by signaling the stop
// and waiting for all goroutines to return.
func (s *Server) Stop() error {
	// Hand off partition leadership first, while Raft, NATS and the
	// partitions still run. Only once, and only if Start completed.
	health.SetNotServing()

	if atomic.LoadInt32(&s.started) == 1 {
		s.handoffOnce.Do(s.handOffLeadership)
	}

	// Stop telemetry collector.
	if s.telemetry != nil {
		s.telemetry.Stop()
	}

	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		return nil
	}

	s.logger.Info("Shutting down...")

	// Close the raftInitialized channel in case the Raft node was never
	// initialized to prevent a deadlock (setRaft won't publish one now).
	s.raftInitOnce.Do(func() { close(s.raftInitialized) })

	close(s.shutdownCh)
	if s.grpcServer != nil {
		s.grpcServer.Stop()
	}

	if s.listener != nil {
		s.listener.Close()
	}

	// Every step runs even if an earlier one fails, so a failure doesn't
	// leave partitions running or logs open.
	var errs []error

	// Shut Raft down first and wait for it, so no FSM apply runs while (or
	// after) partitions are closed below. Applies racing shutdown used to
	// recreate partitions after they were closed, or close logs under them.
	// Partitions keep their last metadata view until closed. gRPC is stopped
	// (though handlers already running may still publish), so mostly
	// publishes arriving directly over NATS reach them meanwhile.
	// Recovery starts nothing from here on (applies racing shutdown still
	// run, as Raft waits for them).
	s.fsmMu.Lock()
	s.recovery.stopped = true
	s.fsmMu.Unlock()
	if raft := s.getRaft(); raft != nil {
		if err := raft.shutdown(); err != nil {
			errs = append(errs, errors.Wrap(err, "failed to shut down Raft"))
		}
	}

	if s.metadata != nil {
		if err := s.metadata.Reset(); err != nil {
			errs = append(errs, errors.Wrap(err, "failed to close streams"))
		}
	}

	s.closeNATSConns()
	if s.embeddedNATS != nil {
		s.embeddedNATS.Shutdown()
	}

	s.running = false
	s.shutdown = true
	s.mu.Unlock()

	// Wait for goroutines to stop.
	s.goroutineWait.Wait()

	return stderrors.Join(errs...)
}

// IsLeader indicates if the server is currently the metadata leader or not. If
// consistency is required for an operation, it should be threaded through the
// Raft cluster since that is the single source of truth. If a server thinks
// it's leader when it's not, the operation it proposes to the Raft cluster
// will fail.
func (s *Server) IsLeader() bool {
	raft := s.getRaft()
	if raft == nil {
		panic("Attempted to access Raft node but it was not initialized")
	}
	return raft.isLeader()
}

// IsRunning indicates if the server is currently running or has been stopped.
func (s *Server) IsRunning() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.running
}

// GetListenPort returns the port the server is listening to. Returns 0 if the
// server is not listening.
func (s *Server) GetListenPort() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.port
}

// AddRaftLogListener adds a Raft log listener.
func (s *Server) AddRaftLogListener(listener RaftLogListener) {
	s.raftLogListenersMu.Lock()
	defer s.raftLogListenersMu.Unlock()
	s.raftLogListeners = append(s.raftLogListeners, listener)
}

// getConnectionAddress returns the connection address that should be used by
// the server. It uses the port the server is currently listening to if the
// connection port is 0, so that an OS-assigned port can be used as a connection
// port.
func (s *Server) getConnectionAddress() HostPort {
	s.mu.RLock()
	defer s.mu.RUnlock()

	address := s.config.GetConnectionAddress()
	if address.Port == 0 {
		address.Port = s.port
	}

	return address
}

// recoverAndPersistState recovers the server id from disk when a previous
// state file has one. Otherwise it persists the configured id atomically.
// A recovered id is left on disk as-is so a restart does not rewrite it.
func (s *Server) recoverAndPersistState() error {
	// Attempt to recover state.
	file := filepath.Join(s.config.DataDir, stateFile)
	data, err := os.ReadFile(file)
	if err == nil && len(data) > 0 {
		// Recovered previous state.
		state := &proto.ServerState{}
		if err := state.Unmarshal(data); err == nil && state.ServerID != "" {
			s.config.Clustering.ServerID = state.ServerID
			return nil
		}
	}

	// Persist server state atomically.
	state := &proto.ServerState{ServerID: s.config.Clustering.ServerID}
	data, err = state.Marshal()
	if err != nil {
		panic(err)
	}
	return writeFileAtomic(file, data, 0600)
}

// writeFileAtomic writes data to path by creating a temp file in the same
// directory, syncing it, and renaming it into place. The directory is synced
// so the rename itself survives a power cut.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	renamed = true
	// Directory handles cannot be flushed on Windows. The rename is the
	// durability point there (see syncDirectory for the Unix path).
	if runtime.GOOS == "windows" {
		return nil
	}
	return syncDirectory(dir)
}

// startEmbeddedNATS starts the NATS server embedded in this process, which is
// the cluster's internal network. Its client listener is on loopback with a
// random port and a per-process token, so only this process's connections use
// it. Nodes mesh through NATS routes (clustering.listen, clustering.seeds),
// authenticated by clustering.secret and optionally TLS. It returns once the
// server is ready.
func (s *Server) startEmbeddedNATS() error {
	cl := s.config.Clustering
	routeTLS, err := s.config.routeTLSConfig()
	if err != nil {
		return err
	}
	routePort := cl.Listen.Port
	if routePort == 0 {
		routePort = gnatsd.RANDOM_PORT
	} else {
		// nats-server reports a route listener that can't bind only through
		// its logger; check first so the error is returned.
		l, err := net.Listen("tcp", net.JoinHostPort(cl.Listen.Host, strconv.Itoa(routePort)))
		if err != nil {
			return errors.Wrap(err, "failed to listen for routes")
		}
		l.Close()
	}

	if s.natsToken, err = randomSecret(); err != nil {
		return err
	}
	// Without a configured secret, routes require a random per-process one:
	// a node that isn't configured to join others accepts no routes, so no
	// local process can join it through the loopback route port.
	routeSecret := cl.Secret
	if routeSecret == "" {
		if routeSecret, err = randomSecret(); err != nil {
			return err
		}
	}
	opts := &gnatsd.Options{
		ServerName: cl.ServerID,
		// Client listener: loopback, random port, token. Needed because
		// nats-server only starts routing after its client accept loop.
		Host:          "127.0.0.1",
		Port:          gnatsd.RANDOM_PORT,
		Authorization: s.natsToken,
		// Liftbridge handles signals (see issue #373).
		NoSigs: true,
		// Replication responses carry up to replication.max.bytes of
		// messages, and publishes carry whole messages; leave room for the
		// envelope.
		MaxPayload: natsMaxPayload(s.config.Clustering.ReplicationMaxBytes),
		// Report repeated route connection failures (a peer that's down)
		// once a minute or so rather than on every attempt.
		ConnectErrorReports:   30,
		ReconnectErrorReports: 30,
		// The system account would expose server requests (connection lists,
		// KICK, reload) across routes.
		NoSystemAccount: true,
		Cluster: gnatsd.ClusterOpts{
			Name:      cl.Namespace,
			Host:      cl.Listen.Host,
			Port:      routePort,
			Advertise: cl.Advertise,
			// Never gossip the loopback client URL.
			NoAdvertise: true,
			// Re-dial routes learned through the mesh after they break,
			// backing off (up to 30s between attempts) for about half an
			// hour; routes to seeds are retried forever. A peer that comes
			// back is learned again through the mesh.
			ConnectRetries: 60,
			ConnectBackoff: true,
			PingInterval:   2 * time.Second,
			TLSConfig:      routeTLS,
		},
	}
	if routeTLS != nil {
		opts.Cluster.TLSTimeout = 5
	}
	opts.Cluster.Username = routeUser
	opts.Cluster.Password = routeSecret
	for _, seed := range cl.Seeds {
		opts.Routes = append(opts.Routes, &url.URL{
			Scheme: "nats-route",
			Host:   seed,
			User:   url.UserPassword(routeUser, routeSecret),
		})
	}

	s.embeddedNATS, err = gnatsd.NewServer(opts)
	if err != nil {
		return err
	}
	s.embeddedNATS.SetLogger(routeTLSLogger{logger.NewNATSLogger(s.logger, s.config.LogNATS)}, false, false)
	s.startGoroutine(s.embeddedNATS.Start)
	if !s.embeddedNATS.ReadyForConnections(10 * time.Second) {
		return errors.New("unable to start embedded NATS server (see the nats: errors above)")
	}
	s.natsAccount = s.embeddedNATS.GlobalAccount()
	routeAddr := "none"
	if addr := s.embeddedNATS.ClusterAddr(); addr != nil {
		routeAddr = addr.String()
	}
	s.logger.Infof("Cluster routes:            listening on %s, seeds %v, tls %v",
		routeAddr, cl.Seeds, routeTLS != nil)
	if cl.Secret != "" && routeTLS == nil && !isLoopbackHost(cl.Listen.Host) {
		s.logger.Warnf("Cluster routes use clustering.secret without clustering.tls: route " +
			"traffic, including the secret, is unencrypted, and a node sends the secret to " +
			"whatever answers at a seed address. Use route TLS on networks you don't control.")
	}
	return nil
}

// natsMaxPayload returns the NATS maximum payload for the given
// replication.max.bytes: at least NATS's 1MB default, plus room for the
// replication or publish envelope.
func natsMaxPayload(replicationMaxBytes int64) int32 {
	const envelope = 64 * 1024
	maxPayload := int64(gnatsd.MAX_PAYLOAD_SIZE)
	if replicationMaxBytes+envelope > maxPayload {
		maxPayload = replicationMaxBytes + envelope
	}
	return int32(maxPayload)
}

// randomSecret returns 32 random bytes from crypto/rand, hex-encoded.
func randomSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", errors.Wrap(err, "failed to generate a random secret")
	}
	return hex.EncodeToString(b), nil
}

// routeTLSLogger drops nats-server's warning that route TLS isn't verified:
// Liftbridge sets InsecureSkipVerify only to skip the hostname check and
// verifies the peer's certificate chain itself (see Config.routeTLSConfig).
type routeTLSLogger struct {
	gnatsd.Logger
}

func (l routeTLSLogger) Warnf(format string, v ...interface{}) {
	if strings.Contains(format, "will not be verified") {
		l.Logger.Debugf(format, v...)
		return
	}
	l.Logger.Warnf(format, v...)
}

// routeUser is the user name routes authenticate with; the password is
// clustering.secret.
const routeUser = "liftbridge"

// createNATSConns creates various NATS connections used by the server,
// including connections for stream data, Raft, replication, acks, and
// publishes.
func (s *Server) createNATSConns() error {
	// NATS connection used for stream data.
	nc, err := s.createNATSConn(streamsConnName)
	if err != nil {
		return err
	}
	s.nc = nc

	// NATS connection used for Raft metadata replication.
	ncr, err := s.createNATSConn(raftConnName)
	if err != nil {
		return err
	}
	s.ncRaft = ncr

	// NATS connection used for stream replication.
	ncRepl, err := s.createNATSConn(replicationConnName)
	if err != nil {
		return err
	}
	s.ncRepl = ncRepl

	// NATS connection used for sending acks.
	ncAcks, err := s.createNATSConn(acksConnName)
	if err != nil {
		return err
	}
	s.ncAcks = ncAcks

	// NATS connection used for publishing messages.
	ncPublishes, err := s.createNATSConn(publishesConnName)
	if err != nil {
		return err
	}
	s.ncPublishes = ncPublishes

	return nil
}

// closeNATSConns closes the various NATS connections used by the server,
// including connections for stream data, Raft, replication, acks, and
// publishes.
func (s *Server) closeNATSConns() {
	if s.nc != nil {
		s.nc.Close()
	}
	if s.ncRaft != nil {
		s.ncRaft.Close()
	}
	if s.ncRepl != nil {
		s.ncRepl.Close()
	}
	if s.ncAcks != nil {
		s.ncAcks.Close()
	}
	if s.ncPublishes != nil {
		s.ncPublishes.Close()
	}
}

// Keepalive settings of the client API (gRPC) server.
var (
	// clientKeepaliveMinTime is the shortest ping interval allowed to clients.
	clientKeepaliveMinTime = 5 * time.Second
	// serverKeepaliveTime and serverKeepaliveTimeout: the server pings a
	// connection idle this long and closes it if the ping isn't answered.
	serverKeepaliveTime    = time.Minute
	serverKeepaliveTimeout = 20 * time.Second
)

// startAPIServer configures and starts the gRPC API server.
func (s *Server) startAPIServer() error {
	opts := []grpc.ServerOption{
		// Let clients ping to detect a broker that stopped answering (gRPC
		// otherwise answers pings more frequent than every 5 minutes with
		// GOAWAY), and ping idle clients to close sessions to dead ones.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             clientKeepaliveMinTime,
			PermitWithoutStream: true,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    serverKeepaliveTime,
			Timeout: serverKeepaliveTimeout,
		}),
	}

	// Setup TLS if key/cert is set.
	if s.config.TLSKey != "" && s.config.TLSCert != "" {
		var (
			config tls.Config
		)

		certificate, err := tls.LoadX509KeyPair(s.config.TLSCert, s.config.TLSKey)
		if err != nil {
			return errors.Wrap(err, "failed to load TLS key pair")
		}

		config.Certificates = []tls.Certificate{certificate}

		// Configure Authentication
		if s.config.TLSClientAuth {
			config.ClientAuth = tls.RequireAndVerifyClientCert

			if s.config.TLSClientAuthCA != "" {
				certPool := x509.NewCertPool()
				ca, err := os.ReadFile(s.config.TLSClientAuthCA)
				if err != nil {
					return errors.Wrap(err, "failed to load TLS client ca certificate")
				}

				if ok := certPool.AppendCertsFromPEM(ca); !ok {
					return errors.New("failed to append TLS client CA certificate: no certificates found")
				}

				config.ClientCAs = certPool
			}
		}
		// Configure authorization
		if s.config.TLSClientAuthz && s.config.TLSClientAuthzModel != "" && s.config.TLSClientAuthzPolicy != "" {
			opts = append(opts, grpc.UnaryInterceptor(AuthzUnaryInterceptor), grpc.StreamInterceptor(AuthzStreamInterceptor))
			enforcer, err := newAuthzEnforcer(s.config.TLSClientAuthzModel, s.config.TLSClientAuthzPolicy)
			if err != nil {
				return err
			}
			s.authzEnforcerMu.Lock()
			s.authzEnforcer = enforcer
			s.authzEnforcerMu.Unlock()
		}

		creds := credentials.NewTLS(&config)
		opts = append(opts, grpc.Creds(creds))
	}

	grpcServer := grpc.NewServer(opts...)
	s.grpcServer = grpcServer
	client.RegisterAPIServer(grpcServer, s.api)

	health.Register(grpcServer)

	s.mu.Lock()
	s.running = true
	s.mu.Unlock()
	s.startGoroutine(func() {
		health.SetServing()
		err := grpcServer.Serve(s.listener)
		s.mu.Lock()
		s.running = false
		s.mu.Unlock()
		if err != nil {
			select {
			case <-s.shutdownCh:
				return
			default:
				s.logger.Fatal(err)
			}
		}
	})

	return nil
}

// createNATSConn creates a new NATS connection with the given name.
func (s *Server) createNATSConn(name string) (*nats.Conn, error) {
	var err error
	opts := nats.GetDefaultOptions()
	opts.Name = fmt.Sprintf("LIFT.%s.%s.%s", s.config.Clustering.Namespace, s.config.Clustering.ServerID, name)
	// In-process connection to this node's embedded NATS server.
	opts.InProcessServer = s.embeddedNATS
	opts.Token = s.natsToken

	// Shorten the time we wait to reconnect. Don't make it too short because
	// it may exhaust the number of available FDs.
	opts.ReconnectWait = 250 * time.Millisecond

	// Try to reconnect indefinitely.
	opts.MaxReconnect = -1

	// Disable buffering in the NATS client to avoid possible duplicate
	// deliveries.
	opts.ReconnectBufSize = -1

	// Set connection handlers.
	if err = nats.ErrorHandler(s.natsErrorHandler)(&opts); err != nil {
		return nil, err
	}
	if err = nats.ReconnectHandler(s.natsReconnectedHandler)(&opts); err != nil {
		return nil, err
	}
	if err = nats.ClosedHandler(s.natsClosedHandler)(&opts); err != nil {
		return nil, err
	}
	if err = nats.DisconnectHandler(s.natsDisconnectedHandler)(&opts); err != nil {
		return nil, err
	}

	var conn *nats.Conn
	for i := 0; i < 5; i++ {
		conn, err = opts.Connect()
		if err == nil {
			return conn, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil, err
}

// startRaftLeadershipLoop start a goroutine for automatically responding to
// Raft leadership changes.
func (s *Server) startRaftLeadershipLoop(node *raftNode) {
	s.startGoroutine(func() {
		for {
			select {
			case isLeader := <-node.notifyCh:
				if isLeader {
					if err := s.leadershipAcquired(node); err != nil {
						s.logger.Errorf("Error on metadata leadership acquired: %v", err)
						switch {
						case errors.Is(err, raft.ErrRaftShutdown) || s.isStopping():
							// Node shutdown, just return. Errors from
							// leadership actions racing shutdown (e.g. creating
							// internal streams) wrap ErrRaftShutdown or
							// something else entirely; stepping down on a
							// stopped Raft would fail and panic.
							return
						case err == raft.ErrLeadershipLost:
							// Node lost leadership, continue loop.
							continue
						default:
							// Step down as leader.
							s.logger.Warn("Stepping down as metadata leader")
							if err := s.waitRaftFuture(node.LeadershipTransfer()); err != nil {
								if errors.Is(err, raft.ErrRaftShutdown) || s.isStopping() {
									return
								}
								panic(errors.Wrap(err, "error on metadata leadership step down"))
							}
							continue
						}
					}
				} else {
					if err := s.leadershipLost(node); err != nil {
						s.logger.Errorf("Error on metadata leadership lost: %v", err)
					}
				}
			case <-s.shutdownCh:
				return
			}
		}
	})
}

// setRaft sets the Raft node for the server. This should only be called once
// on server start.
// setRaft publishes the Raft node. It returns false, publishing nothing, if
// the server stopped meanwhile (Stop holds s.mu while stopping, and closed
// raftInitialized): the caller shuts the node down.
func (s *Server) setRaft(r *raftNode) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shutdown {
		return false
	}
	s.raft.Store(r)
	s.raftInitOnce.Do(func() { close(s.raftInitialized) })
	s.logger.Debug("Raft node initialized")
	return true
}

// getRaft returns the Raft node for the server.
func (s *Server) getRaft() *raftNode {
	<-s.raftInitialized
	r := s.raft.Load()
	if r == nil {
		s.logger.Warn("Attempted to access Raft node but it was not initialized")
		return nil
	}
	return r.(*raftNode)
}

// leadershipAcquired should be called when this node is elected leader.
func (s *Server) leadershipAcquired(raft *raftNode) error {
	s.logger.Infof("Server became metadata leader, performing leader promotion actions")

	// Use a barrier to ensure all preceding operations are applied to the FSM.
	// It can take long (e.g. replaying a large log), so it has no timeout,
	// but stop waiting on shutdown: a barrier queued as Raft stops is never
	// answered, and Stop waits for this goroutine.
	if err := s.waitRaftFuture(raft.Barrier(0)); err != nil {
		return err
	}

	// Subscribe to leader NATS subject for propagated requests.
	sub, err := s.nc.Subscribe(s.getPropagateInbox(), s.handlePropagatedRequest)
	if err != nil {
		return err
	}
	s.leaderSub = sub

	if err := s.activity.BecomeLeader(); err != nil {
		return err
	}

	if err := s.cursors.Initialize(); err != nil {
		return err
	}

	raft.setLeader(true)
	return nil
}

// leadershipLost should be called when this node loses leadership.
func (s *Server) leadershipLost(raft *raftNode) error {
	s.logger.Warn("Server lost metadata leadership, performing leader stepdown actions")

	// Unsubscribe from leader NATS subject for propagated requests.
	if s.leaderSub != nil {
		if err := s.leaderSub.Unsubscribe(); err != nil {
			return err
		}
		s.leaderSub = nil
	}

	s.metadata.LostLeadership()

	if err := s.activity.BecomeFollower(); err != nil {
		return err
	}

	raft.setLeader(false)
	return nil
}

// waitRaftFuture waits for the given Raft future, or returns
// raft.ErrRaftShutdown once the server is shutting down. Raft doesn't answer
// some futures queued as it shuts down, so waiting on them alone could block
// shutdown forever. The goroutine waiting on an unanswered future is left
// behind, which only happens on shutdown.
func (s *Server) waitRaftFuture(future raft.Future) error {
	errC := make(chan error, 1)
	go func() { errC <- future.Error() }()
	select {
	case err := <-errC:
		return err
	case <-s.shutdownCh:
		return raft.ErrRaftShutdown
	}
}

// isStopping reports whether Stop has begun. Unlike isShutdown it doesn't
// take the server mutex, so it's safe from the Raft FSM and NATS callbacks,
// which Stop waits on or runs alongside while holding that mutex.
func (s *Server) isStopping() bool {
	select {
	case <-s.shutdownCh:
		return true
	default:
		return false
	}
}

// natsDisconnectedHandler fires when the given NATS connection has been
// disconnected. This may indicate a temporary disconnect, in which case the
// client will automatically attempt to reconnect.
func (s *Server) natsDisconnectedHandler(nc *nats.Conn) {
	// If the server is shutting down, do nothing since this is an expected
	// disconnect.
	if s.isStopping() {
		return
	}
	if nc.LastError() != nil {
		s.logger.Errorf("Connection %q has been disconnected from NATS: %v",
			nc.Opts.Name, nc.LastError())
	} else {
		s.logger.Errorf("Connection %q has been disconnected from NATS", nc.Opts.Name)
	}
}

// natsReconnectedHandler fires when the given NATS connection has successfully
// reconnected.
func (s *Server) natsReconnectedHandler(nc *nats.Conn) {
	s.logger.Infof("Connection %q reconnected to NATS at %q",
		nc.Opts.Name, nc.ConnectedUrl())
}

// natsClosedHandler fires when the given NATS connection has been closed, i.e.
// permanently disconnected. At this point, the client will not attempt to
// reconnect to NATS.
func (s *Server) natsClosedHandler(nc *nats.Conn) {
	// If the server is shutting down, do nothing since this is an expected
	// close.
	if s.isStopping() {
		return
	}
	s.logger.Debugf("Connection %q has been closed", nc.Opts.Name)
}

// natsErrorHandler fires when there is an asynchronous error on the NATS
// connection.
func (s *Server) natsErrorHandler(nc *nats.Conn, sub *nats.Subscription, err error) {
	var (
		msg    = "Asynchronous error on NATS connection"
		prefix = " "
	)
	if nc != nil {
		msg += fmt.Sprintf(" %s", nc.Opts.Name)
		prefix = ", "
	}
	if sub != nil {
		msg += fmt.Sprintf("%ssubject %s", prefix, sub.Subject)
	}
	msg += fmt.Sprintf(": %s", err)
	s.logger.Errorf(msg)
}

// handleServerInfoRequest is a NATS handler used to process requests for
// server information used in the metadata API.
func (s *Server) handleServerInfoRequest(m *nats.Msg) {
	req, err := proto.UnmarshalServerInfoRequest(m.Data)
	if err != nil {
		s.logger.Warnf("Dropping invalid server info request: %v", err)
		return
	}

	// Ignore requests from ourself.
	if req.Id == s.config.Clustering.ServerID {
		return
	}
	if s.ignoreServerInfoRequests.Load() {
		return
	}

	connectionAddress := s.getConnectionAddress()
	data, err := proto.MarshalServerInfoResponse(&proto.ServerInfoResponse{
		Id:   s.config.Clustering.ServerID,
		Host: connectionAddress.Host,
		Port: int32(connectionAddress.Port),
	})
	if err != nil {
		panic(err)
	}

	if err := m.Respond(data); err != nil {
		s.logger.Errorf("Failed to respond to server info request: %v", err)
	}
}

// handlePartitionStatusRequest is a NATS handler used to process requests
// querying the status of a partition. This is used as a readiness check to
// determine if a created partition has actually started.
func (s *Server) handlePartitionStatusRequest(m *nats.Msg) {
	req, err := proto.UnmarshalPartitionStatusRequest(m.Data)
	if err != nil {
		s.logger.Warnf("Dropping invalid partition status request: %v", err)
		return
	}

	partition := s.metadata.GetPartition(req.Stream, req.Partition)

	resp := &proto.PartitionStatusResponse{Exists: partition != nil}
	if partition != nil {
		resp.IsLeader = partition.IsLeader()
		if req.LeaderEpoch != 0 {
			if epoch, end, ok := partition.epochEnd(req.LeaderEpoch); ok {
				resp.HasEpochEnd, resp.Epoch, resp.EpochEnd = true, epoch, end
			}
		}
	}

	data, err := proto.MarshalPartitionStatusResponse(resp)
	if err != nil {
		panic(err)
	}

	if err := m.Respond(data); err != nil {
		s.logger.Errorf("Failed to respond to partition status request: %v", err)
	}
}

// handlePartitionNotification is a NATS handler used to process notifications
// from a leader that new data is available on a partition for the follower to
// replicate, or that its HW advanced, if the follower is idle.
//
// When a follower reaches the end of the log, it starts to sleep in between
// replication requests to avoid overloading the leader. However, this causes
// added commit latency when new messages are published to the log since the
// follower is idle. As a result, the leader will note when a follower is
// caught up and send a notification in order to wake an idle follower back up
// when new data is written to the log or the HW advances.
func (s *Server) handlePartitionNotification(m *nats.Msg) {
	req, err := proto.UnmarshalPartitionNotification(m.Data)
	if err != nil {
		s.logger.Warnf("Dropping invalid partition notification: %v", err)
		return
	}

	partition := s.metadata.GetPartition(req.Stream, req.Partition)
	if partition == nil {
		s.logger.Warnf("Dropping invalid partition notification: no partition %d for stream %s",
			req.Partition, req.Stream)
		return
	}

	// Wake the follower up.
	partition.Notify()
}

// getServerInfoInbox returns the NATS subject used for handling server
// information requests.
func (s *Server) getServerInfoInbox() string {
	return fmt.Sprintf("%s.info", s.baseMetadataRaftSubject())
}

// getPartitionStatusInbox returns the NATS subject used for handling stream
// status requests.
func (s *Server) getPartitionStatusInbox(id string) string {
	return fmt.Sprintf("%s.status.%s", s.baseMetadataRaftSubject(), id)
}

// getMetadataReplyInbox returns a random NATS subject to use for metadata
// responses scoped to the cluster namespace.
func (s *Server) getMetadataReplyInbox() string {
	return fmt.Sprintf("%s.fetch.%s", s.baseMetadataRaftSubject(), nuid.Next())
}

// getPartitionNotificationInbox returns the NATS subject used for leaders to
// indicate new data is available on a partition for a follower to replicate if
// the follower is idle.
func (s *Server) getPartitionNotificationInbox(id string) string {
	return fmt.Sprintf("%s.notify.%s", s.config.Clustering.Namespace, id)
}

// getAckInbox returns a random NATS subject to use for publish acks scoped to
// the cluster namespace.
func (s *Server) getAckInbox() string {
	return fmt.Sprintf("%s.ack.%s", s.config.Clustering.Namespace, nuid.Next())
}

// startGoroutine starts a goroutine which is managed by the server. This adds
// the goroutine to a WaitGroup so that the server can wait for all running
// goroutines to stop on shutdown. This should be used instead of a "naked"
// goroutine.
func (s *Server) startGoroutine(f func()) {
	select {
	case <-s.shutdownCh:
		return
	default:
	}
	s.goroutineWait.Add(1)
	go func() {
		f()
		s.goroutineWait.Done()
	}()
}

// startGoroutineWG starts a goroutine which is managed by the server and calls
// Done() on the provided WaitGroup upon completion. This adds the goroutine to
// a WaitGroup so that the server can wait for all running goroutines to stop
// on shutdown. This should be used instead of a "naked" goroutine.
func (s *Server) startGoroutineWG(f func(), wg *sync.WaitGroup) {
	select {
	case <-s.shutdownCh:
		return
	default:
	}
	s.goroutineWait.Add(1)
	wg.Add(1)
	go func() {
		f()
		wg.Done()
		s.goroutineWait.Done()
	}()
}

// startGoroutineWithArgs starts a goroutine which is managed by the server and
// is passed the provided arguments. This adds the goroutine to a WaitGroup so
// that the server can wait for all running goroutines to stop on shutdown.
// This should be used instead of a "naked" goroutine.
func (s *Server) startGoroutineWithArgs(f func(...interface{}), args ...interface{}) {
	select {
	case <-s.shutdownCh:
		return
	default:
	}
	s.goroutineWait.Add(1)
	go func() {
		f(args...)
		s.goroutineWait.Done()
	}()
}

// startGoroutineWithArgsWG starts a goroutine which is managed by the server
// and is passed the provided arguments and calls Done() on the provided
// WaitGroup upon completion. This adds the goroutine to a WaitGroup so that
// the server can wait for all running goroutines to stop on shutdown. This
// should be used instead of a "naked" goroutine.
func (s *Server) startGoroutineWithArgsWG(f func(...interface{}), wg *sync.WaitGroup, args ...interface{}) {
	select {
	case <-s.shutdownCh:
		return
	default:
	}
	s.goroutineWait.Add(1)
	wg.Add(1)
	go func() {
		f(args...)
		wg.Done()
		s.goroutineWait.Done()
	}()
}
