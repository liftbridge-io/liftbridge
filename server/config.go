package server

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/hako/durafmt"
	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/nats-io/nuid"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cast"
	"github.com/spf13/viper"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

const (
	// DefaultNamespace is the default cluster namespace to use if one is not
	// specified.
	DefaultNamespace = "liftbridge-default"

	// DefaultPort is the port to bind to if one is not specified.
	DefaultPort = 9292

	// DefaultClusterPort is the port the route listener (connections between
	// Liftbridge nodes) binds to if one is not specified.
	DefaultClusterPort = 9393
)

// Config setting defaults.
const (
	defaultListenAddress                  = "0.0.0.0"
	defaultConnectionAddress              = "localhost"
	defaultReplicaMaxLagTime              = 15 * time.Second
	defaultReplicaMaxLeaderTimeout        = 15 * time.Second
	defaultShutdownHandoffTimeout         = 5 * time.Second
	defaultReplicaMaxIdleWait             = 10 * time.Second
	defaultReplicationMaxBytes            = 1024 * 1024 // 1MB
	defaultRaftSnapshots                  = 2
	defaultRaftCacheSize                  = 512
	defaultMetadataCacheMaxAge            = 2 * time.Minute
	defaultBatchMaxMessages               = 1024
	defaultBatchMaxTime                   = 0 // Disabled by default; set to enable waiting for batches
	defaultReplicaFetchTimeout            = 3 * time.Second
	defaultMinInsyncReplicas              = 1
	defaultRetentionMaxAge                = 7 * 24 * time.Hour
	defaultCleanerInterval                = 5 * time.Minute
	defaultMaxSegmentBytes                = 1024 * 1024 * 256 // 256MB
	defaultMaxSegmentAge                  = defaultRetentionMaxAge
	defaultActivityStreamPublishTimeout   = 5 * time.Second
	defaultActivityStreamPublishAckPolicy = client.AckPolicy_ALL
	defaultCursorsStreamReplicationFactor = maxReplicationFactor
	defaultCursorsStreamAutoPauseTime     = time.Minute
	defaultConcurrencyControl             = false
	defaultEncryption                     = false
	defaultGroupsConsumerTimeout          = 15 * time.Second
	defaultGroupsCoordinatorTimeout       = 15 * time.Second
	defaultTelemetryEnabled               = true
	defaultTelemetryIntervalSeconds       = 86400 // 24 hours
)

// Config setting key names.
const (
	configListen              = "listen"
	configHost                = "host"
	configPort                = "port"
	configDataDir             = "data.dir"
	configMetadataCacheMaxAge = "metadata.cache.max.age"

	configLoggingLevel    = "logging.level"
	configLoggingRecovery = "logging.recovery"
	configLoggingRaft     = "logging.raft"
	configLoggingNATS     = "logging.nats"

	configBatchMaxMessages = "batch.max.messages"
	configBatchMaxTime     = "batch.max.time"

	configTLSKey                = "tls.key"
	configTLSCert               = "tls.cert"
	configTLSClientAuthEnabled  = "tls.client.auth.enabled"
	configTLSClientAuthCA       = "tls.client.auth.ca"
	configTLSClientAuthzEnabled = "tls.client.authz.enabled"
	configTLSClientAuthzModel   = "tls.client.authz.model"
	configTLSClientAuthzPolicy  = "tls.client.authz.policy"

	configNATSServers        = "nats.servers"
	configNATSUser           = "nats.user"
	configNATSPassword       = "nats.password"
	configNATSCert           = "nats.tls.cert"
	configNATSKey            = "nats.tls.key"
	configNATSCA             = "nats.tls.ca"
	configNATSEmbedded       = "nats.embedded"
	configNATSEmbeddedConfig = "nats.embedded.config"

	configStreamsRetentionMaxBytes             = "streams.retention.max.bytes"
	configStreamsRetentionMaxMessages          = "streams.retention.max.messages"
	configStreamsRetentionMaxAge               = "streams.retention.max.age"
	configStreamsCleanerInterval               = "streams.cleaner.interval"
	configStreamsFlushInterval                 = "streams.flush.interval"
	configStreamsSegmentMaxBytes               = "streams.segment.max.bytes"
	configStreamsSegmentMaxAge                 = "streams.segment.max.age"
	configStreamsCompactEnabled                = "streams.compact.enabled"
	configStreamsCompactMaxGoroutines          = "streams.compact.max.goroutines"
	configStreamsAutoPauseTime                 = "streams.auto.pause.time"
	configStreamsAutoPauseDisableIfSubscribers = "streams.auto.pause.disable.if.subscribers"
	configStreamsConcurrencyControl            = "streams.concurrency.control"
	configStreamsEncryption                    = "streams.encryption"

	configClusteringServerID                = "clustering.server.id"
	configClusteringNamespace               = "clustering.namespace"
	configClusteringRaftSnapshotRetain      = "clustering.raft.snapshot.retain"
	configClusteringRaftSnapshotThreshold   = "clustering.raft.snapshot.threshold"
	configClusteringRaftCacheSize           = "clustering.raft.cache.size"
	configClusteringRaftBootstrapSeed       = "clustering.raft.bootstrap.seed"
	configClusteringRaftBootstrapPeers      = "clustering.raft.bootstrap.peers"
	configClusteringRaftMaxQuorumSize       = "clustering.raft.max.quorum.size"
	configClusteringReplicaMaxLagTime       = "clustering.replica.max.lag.time"
	configClusteringReplicaMaxLeaderTimeout = "clustering.replica.max.leader.timeout"
	configClusteringShutdownHandoffTimeout  = "clustering.shutdown.handoff.timeout"
	configClusteringReplicaMaxIdleWait      = "clustering.replica.max.idle.wait"
	configClusteringReplicaFetchTimeout     = "clustering.replica.fetch.timeout"
	configClusteringMinInsyncReplicas       = "clustering.min.insync.replicas"
	configClusteringReplicationMaxBytes     = "clustering.replication.max.bytes"
	configClusteringListen                  = "clustering.listen"
	configClusteringAdvertise               = "clustering.advertise"
	configClusteringSeeds                   = "clustering.seeds"
	configClusteringSecret                  = "clustering.secret"
	configClusteringTLSCert                 = "clustering.tls.cert"
	configClusteringTLSKey                  = "clustering.tls.key"
	configClusteringTLSCA                   = "clustering.tls.ca"

	configActivityStreamEnabled          = "activity.stream.enabled"
	configActivityStreamPublishTimeout   = "activity.stream.publish.timeout"
	configActivityStreamPublishAckPolicy = "activity.stream.publish.ack.policy"

	configCursorsStreamPartitions        = "cursors.stream.partitions"
	configCursorsStreamReplicationFactor = "cursors.stream.replication.factor"
	configCursorsStreamAutoPauseTime     = "cursors.stream.auto.pause.time"

	configGroupsConsumerTimeout    = "groups.consumer.timeout"
	configGroupsCoordinatorTimeout = "groups.coordinator.timeout"

	configTelemetryEnabled         = "telemetry.enabled"
	configTelemetryIntervalSeconds = "telemetry.interval.seconds"
)

var configKeys = map[string]struct{}{
	configListen:                               {},
	configHost:                                 {},
	configPort:                                 {},
	configDataDir:                              {},
	configMetadataCacheMaxAge:                  {},
	configLoggingLevel:                         {},
	configLoggingRecovery:                      {},
	configLoggingRaft:                          {},
	configLoggingNATS:                          {},
	configBatchMaxMessages:                     {},
	configBatchMaxTime:                         {},
	configTLSKey:                               {},
	configTLSCert:                              {},
	configTLSClientAuthEnabled:                 {},
	configTLSClientAuthCA:                      {},
	configTLSClientAuthzEnabled:                {},
	configTLSClientAuthzModel:                  {},
	configTLSClientAuthzPolicy:                 {},
	configNATSServers:                          {},
	configNATSUser:                             {},
	configNATSPassword:                         {},
	configNATSCert:                             {},
	configNATSKey:                              {},
	configNATSCA:                               {},
	configNATSEmbedded:                         {},
	configNATSEmbeddedConfig:                   {},
	configStreamsRetentionMaxBytes:             {},
	configStreamsRetentionMaxMessages:          {},
	configStreamsRetentionMaxAge:               {},
	configStreamsCleanerInterval:               {},
	configStreamsFlushInterval:                 {},
	configStreamsSegmentMaxBytes:               {},
	configStreamsSegmentMaxAge:                 {},
	configStreamsCompactEnabled:                {},
	configStreamsConcurrencyControl:            {},
	configStreamsEncryption:                    {},
	configStreamsCompactMaxGoroutines:          {},
	configStreamsAutoPauseTime:                 {},
	configStreamsAutoPauseDisableIfSubscribers: {},
	configClusteringServerID:                   {},
	configClusteringNamespace:                  {},
	configClusteringRaftSnapshotRetain:         {},
	configClusteringRaftSnapshotThreshold:      {},
	configClusteringRaftCacheSize:              {},
	configClusteringRaftBootstrapSeed:          {},
	configClusteringRaftBootstrapPeers:         {},
	configClusteringRaftMaxQuorumSize:          {},
	configClusteringReplicaMaxLagTime:          {},
	configClusteringReplicaMaxLeaderTimeout:    {},
	configClusteringShutdownHandoffTimeout:     {},
	configClusteringReplicaMaxIdleWait:         {},
	configClusteringReplicaFetchTimeout:        {},
	configClusteringMinInsyncReplicas:          {},
	configClusteringReplicationMaxBytes:        {},
	configClusteringListen:                     {},
	configClusteringAdvertise:                  {},
	configClusteringSeeds:                      {},
	configClusteringSecret:                     {},
	configClusteringTLSCert:                    {},
	configClusteringTLSKey:                     {},
	configClusteringTLSCA:                      {},
	configActivityStreamEnabled:                {},
	configActivityStreamPublishTimeout:         {},
	configActivityStreamPublishAckPolicy:       {},
	configCursorsStreamPartitions:              {},
	configCursorsStreamReplicationFactor:       {},
	configCursorsStreamAutoPauseTime:           {},
	configGroupsConsumerTimeout:                {},
	configGroupsCoordinatorTimeout:             {},
	configTelemetryEnabled:                     {},
	configTelemetryIntervalSeconds:             {},
}

// StreamsConfig contains settings for controlling the message log for streams.
type StreamsConfig struct {
	RetentionMaxBytes             int64
	RetentionMaxMessages          int64
	RetentionMaxAge               time.Duration
	CleanerInterval               time.Duration
	FlushInterval                 time.Duration // Server-level only: how often logs are fsynced (0: with the HW checkpoint, every 5s)
	SegmentMaxBytes               int64
	SegmentMaxAge                 time.Duration
	Compact                       bool
	CompactMaxGoroutines          int
	AutoPauseTime                 time.Duration
	AutoPauseDisableIfSubscribers bool
	MinISR                        int
	ConcurrencyControl            bool
	Encryption                    bool
}

// RetentionString returns a human-readable string representation of the
// retention policy.
func (l StreamsConfig) RetentionString() string {
	str := "["
	prefix := ""
	if l.RetentionMaxMessages != 0 {
		str += fmt.Sprintf("Messages: %s", humanize.Comma(l.RetentionMaxMessages))
		prefix = ", "
	}
	if l.RetentionMaxBytes != 0 {
		str += fmt.Sprintf("%sSize: %s", prefix, humanize.IBytes(uint64(l.RetentionMaxBytes)))
		prefix = ", "
	}
	if l.RetentionMaxAge > 0 {
		str += fmt.Sprintf("%sAge: %s", prefix, durafmt.Parse(l.RetentionMaxAge))
		prefix = ", "
	}
	if prefix == "" {
		str += "no limits"
	}
	str += fmt.Sprintf(", Compact: %t", l.Compact)
	str += "]"
	return str
}

// AutoPauseString returns a human-readable string representation of the auto
// pause setting.
func (l StreamsConfig) AutoPauseString() string {
	str := "disabled"
	if l.AutoPauseTime > 0 {
		str = durafmt.Parse(l.AutoPauseTime).String()
	}
	return str
}

// ApplyOverrides applies the values from the StreamConfig protobuf to the
// StreamsConfig struct. If the value is present in the request's config
// section, it will be set in StreamsConfig.
func (l *StreamsConfig) ApplyOverrides(c *proto.StreamConfig) {
	if c == nil {
		return
	}

	// By default, duration configuration is considered as milliseconds.
	if retentionMaxAge := c.RetentionMaxAge; retentionMaxAge != nil {
		l.RetentionMaxAge = time.Duration(retentionMaxAge.Value) * time.Millisecond
	}

	if cleanerInterval := c.CleanerInterval; cleanerInterval != nil {
		l.CleanerInterval = time.Duration(cleanerInterval.Value) * time.Millisecond
	}

	if segmentMaxAge := c.SegmentMaxAge; segmentMaxAge != nil {
		l.SegmentMaxAge = time.Duration(segmentMaxAge.Value) * time.Millisecond
	}

	if maxBytes := c.RetentionMaxBytes; maxBytes != nil {
		l.RetentionMaxBytes = maxBytes.Value
	}

	if maxMessages := c.RetentionMaxMessages; maxMessages != nil {
		l.RetentionMaxMessages = maxMessages.Value
	}

	if segmentMaxBytes := c.SegmentMaxBytes; segmentMaxBytes != nil {
		l.SegmentMaxBytes = segmentMaxBytes.Value
	}

	if compactEnabled := c.CompactEnabled; compactEnabled != nil {
		l.Compact = compactEnabled.Value
	}

	if maxGoroutines := c.CompactMaxGoroutines; maxGoroutines != nil {
		l.CompactMaxGoroutines = int(maxGoroutines.Value)
	}

	if autoPauseTime := c.AutoPauseTime; autoPauseTime != nil {
		l.AutoPauseTime = time.Duration(autoPauseTime.Value) * time.Millisecond
	}

	if autoPauseDisableIfSubscribers := c.AutoPauseDisableIfSubscribers; autoPauseDisableIfSubscribers != nil {
		l.AutoPauseDisableIfSubscribers = autoPauseDisableIfSubscribers.Value
	}

	if minISR := c.MinIsr; minISR != nil {
		l.MinISR = int(minISR.Value)
	}

	if optimisticConcurrencyControl := c.OptimisticConcurrencyControl; optimisticConcurrencyControl != nil {
		l.ConcurrencyControl = optimisticConcurrencyControl.Value
	}

	if encryption := c.Encryption; encryption != nil {
		l.Encryption = encryption.Value
	}
}

// ClusteringConfig contains settings for controlling cluster behavior.
type ClusteringConfig struct {
	ServerID                string
	Namespace               string
	RaftSnapshots           int
	RaftSnapshotThreshold   uint64
	RaftCacheSize           int
	RaftBootstrapSeed       bool
	RaftBootstrapPeers      []string
	RaftMaxQuorumSize       uint
	ReplicaMaxLagTime       time.Duration
	ReplicaMaxLeaderTimeout time.Duration
	ReplicaFetchTimeout     time.Duration
	// ShutdownHandoffTimeout bounds how long a graceful stop starts handing
	// off the leadership of partitions this server leads (and leaving the ISR
	// of those it follows) before shutting down; a handoff that started
	// finishes past it. 0 disables it.
	ShutdownHandoffTimeout time.Duration
	ReplicaMaxIdleWait     time.Duration
	MinISR                 int
	ReplicationMaxBytes    int64

	// Listen is the route listener: the address other Liftbridge nodes
	// connect to. Every node runs NATS internally and the nodes mesh through
	// these routes. Port 0 picks a free port.
	Listen HostPort
	// Advertise is the route address peers should dial, if it differs from
	// Listen (NAT, containers).
	Advertise string
	// Seeds are route addresses (host:port) of other nodes. Every node should
	// get the full list; a node's own address is ignored.
	Seeds []string
	// Secret authenticates routes between nodes. Required when Listen isn't
	// on loopback.
	Secret string
	// TLSCert, TLSKey and TLSCA enable TLS on routes: encryption and a
	// certificate chain check against TLSCA on both sides.
	TLSCert string
	TLSKey  string
	TLSCA   string
}

// ActivityStreamConfig contains settings for controlling activity stream
// behavior.
type ActivityStreamConfig struct {
	Enabled          bool
	PublishTimeout   time.Duration
	PublishAckPolicy client.AckPolicy
}

// CursorsStreamConfig contains settings for controlling cursors stream
// behavior.
type CursorsStreamConfig struct {
	Partitions        int32
	ReplicationFactor int32
	AutoPauseTime     time.Duration
}

// GroupsConfig contains settings for controlling consumer group behavior.
type GroupsConfig struct {
	ConsumerTimeout    time.Duration
	CoordinatorTimeout time.Duration
}

// TelemetryConfig contains settings for controlling telemetry behavior.
type TelemetryConfig struct {
	Enabled         bool
	IntervalSeconds int
}

// Config contains all settings for a Liftbridge Server.
type Config struct {
	Listen               HostPort
	Host                 string
	Port                 int
	LogLevel             uint32
	LogRecovery          bool
	LogRaft              bool
	LogNATS              bool
	LogSilent            bool
	DataDir              string
	BatchMaxMessages     int
	BatchMaxTime         time.Duration
	MetadataCacheMaxAge  time.Duration
	TLSKey               string
	TLSCert              string
	TLSClientAuth        bool
	TLSClientAuthCA      string
	TLSClientAuthz       bool
	TLSClientAuthzModel  string
	TLSClientAuthzPolicy string
	// deprecatedEmbeddedNATS records that the removed nats.embedded setting
	// was given; NATS always runs embedded, so it only causes a warning.
	deprecatedEmbeddedNATS bool
	Streams                StreamsConfig
	Clustering             ClusteringConfig
	ActivityStream         ActivityStreamConfig
	CursorsStream          CursorsStreamConfig
	Groups                 GroupsConfig
	Telemetry              TelemetryConfig

	// DisableSignalHandling stops the server from installing its process-wide
	// signal handlers (SIGINT/SIGTERM: graceful shutdown then exit, SIGHUP:
	// reload authorization permissions). Applications embedding the server
	// that handle signals themselves should set it and call Stop. Not
	// settable from the configuration file.
	DisableSignalHandling bool
}

// NewDefaultConfig creates a new Config with default settings.
func NewDefaultConfig() *Config {
	config := &Config{
		Port: DefaultPort,
	}
	config.LogLevel = uint32(log.InfoLevel)
	config.BatchMaxMessages = defaultBatchMaxMessages
	// BatchMaxTime defaults to 0 (no wait)
	config.MetadataCacheMaxAge = defaultMetadataCacheMaxAge
	config.Clustering.Listen = HostPort{Host: "127.0.0.1", Port: DefaultClusterPort}
	config.Clustering.ServerID = nuid.Next()
	config.Clustering.Namespace = DefaultNamespace
	config.Clustering.ReplicaMaxLagTime = defaultReplicaMaxLagTime
	config.Clustering.ReplicaMaxLeaderTimeout = defaultReplicaMaxLeaderTimeout
	config.Clustering.ShutdownHandoffTimeout = defaultShutdownHandoffTimeout
	config.Clustering.ReplicaMaxIdleWait = defaultReplicaMaxIdleWait
	config.Clustering.ReplicaFetchTimeout = defaultReplicaFetchTimeout
	config.Clustering.RaftSnapshots = defaultRaftSnapshots
	config.Clustering.RaftCacheSize = defaultRaftCacheSize
	config.Clustering.MinISR = defaultMinInsyncReplicas
	config.Clustering.ReplicationMaxBytes = defaultReplicationMaxBytes
	config.Streams.SegmentMaxBytes = defaultMaxSegmentBytes
	config.Streams.SegmentMaxAge = defaultMaxSegmentAge
	config.Streams.RetentionMaxAge = defaultRetentionMaxAge
	config.Streams.CleanerInterval = defaultCleanerInterval
	config.Streams.ConcurrencyControl = defaultConcurrencyControl
	config.Streams.Encryption = defaultEncryption
	config.ActivityStream.PublishTimeout = defaultActivityStreamPublishTimeout
	config.ActivityStream.PublishAckPolicy = defaultActivityStreamPublishAckPolicy
	config.CursorsStream.ReplicationFactor = defaultCursorsStreamReplicationFactor
	config.CursorsStream.AutoPauseTime = defaultCursorsStreamAutoPauseTime
	config.Groups.ConsumerTimeout = defaultGroupsConsumerTimeout
	config.Groups.CoordinatorTimeout = defaultGroupsCoordinatorTimeout
	config.Telemetry.Enabled = defaultTelemetryEnabled
	config.Telemetry.IntervalSeconds = defaultTelemetryIntervalSeconds
	return config
}

// validateAuthz checks that client authorization has everything it needs:
// TLS, client certificates verified against a configured CA (the client
// identity) and a policy. Without them
// every call would be denied, or authorization would silently not apply.
func (c *Config) validateAuthz() error {
	if !c.TLSClientAuthz {
		return nil
	}
	var missing []string
	if c.TLSKey == "" || c.TLSCert == "" {
		missing = append(missing, "tls.key and tls.cert")
	}
	if !c.TLSClientAuth {
		missing = append(missing, "tls.client.auth.enabled")
	}
	// The client identity is the certificate's common name: without a CA,
	// certificates are verified against the system roots, so any publicly
	// trusted CA could issue one with a name in the policy.
	if c.TLSClientAuthCA == "" {
		missing = append(missing, "tls.client.auth.ca")
	}
	if c.TLSClientAuthzModel == "" {
		missing = append(missing, "tls.client.authz.model")
	}
	if c.TLSClientAuthzPolicy == "" {
		missing = append(missing, "tls.client.authz.policy")
	}
	if len(missing) > 0 {
		return fmt.Errorf("tls.client.authz.enabled requires %s", strings.Join(missing, ", "))
	}
	return nil
}

// GetListenAddress returns the address and port to listen to.
func (c Config) GetListenAddress() HostPort {
	if len(c.Listen.Host) > 0 {
		return c.Listen
	}

	if len(c.Host) > 0 {
		return HostPort{
			Host: c.Host,
			Port: c.Port,
		}
	}

	return HostPort{
		Host: defaultListenAddress,
		Port: c.Port,
	}
}

// GetConnectionAddress returns the host if specified and listen otherwise.
func (c Config) GetConnectionAddress() HostPort {
	if len(c.Host) > 0 {
		return HostPort{
			Host: c.Host,
			Port: c.Port,
		}
	}

	if len(c.Listen.Host) > 0 {
		return c.Listen
	}

	return HostPort{
		Host: defaultConnectionAddress,
		Port: c.Port,
	}
}

// GetLogLevel converts the level string to its corresponding int value. It
// returns an error if the level is invalid.
func GetLogLevel(level string) (uint32, error) {
	var l uint32
	switch strings.ToLower(level) {
	case "debug":
		l = uint32(log.DebugLevel)
	case "info":
		l = uint32(log.InfoLevel)
	case "warn":
		l = uint32(log.WarnLevel)
	case "error":
		l = uint32(log.ErrorLevel)
	default:
		return 0, fmt.Errorf("Invalid %s setting %q", configLoggingLevel, level)
	}
	return l, nil
}

// NewConfig creates a new Config with default settings and applies any
// settings from the given configuration file.
func NewConfig(configFile string) (*Config, error) { // nolint: gocyclo
	var (
		config = NewDefaultConfig()
		v      = viper.New()
	)

	// Return default config if config file is not given.
	if configFile == "" {
		return config, nil
	}

	// Expect a yaml config file.
	v.SetConfigFile(configFile)
	v.SetConfigType("yaml")

	// Allow overriding config with environment variables
	v.SetEnvPrefix("LIFTBRIDGE")
	v.AutomaticEnv()

	// Parse the config file.
	if err := v.ReadInConfig(); err != nil {
		return nil, errors.Wrap(err, "Failed to load configuration file")
	}

	// Validate config settings.
	for _, setting := range v.AllKeys() {
		if _, ok := configKeys[setting]; !ok {
			return nil, fmt.Errorf("Unknown configuration setting %q", setting)
		}
	}

	// Reset SegmentMaxAge since this will get overwritten later.
	config.Streams.SegmentMaxAge = 0

	// Process parsed config file here with v.
	if v.IsSet(configListen) {
		hp, err := parseListen(v)
		if err != nil {
			return nil, err
		}

		config.Listen = *hp
	}

	if v.IsSet(configPort) {
		config.Port = v.GetInt(configPort)
	}

	if v.IsSet(configHost) {
		config.Host = v.GetString(configHost)
	}

	if v.IsSet(configLoggingLevel) {
		level := v.GetString(configLoggingLevel)
		levelInt, err := GetLogLevel(level)
		if err != nil {
			return nil, err
		}

		config.LogLevel = levelInt
	}

	if v.IsSet(configLoggingRecovery) {
		config.LogRecovery = v.GetBool(configLoggingRecovery)
	}

	if v.IsSet(configLoggingRaft) {
		config.LogRaft = v.GetBool(configLoggingRaft)
	}

	if v.IsSet(configLoggingNATS) {
		config.LogNATS = v.GetBool(configLoggingNATS)
	}

	if v.IsSet(configDataDir) {
		config.DataDir = v.GetString(configDataDir)
	}

	if v.IsSet(configBatchMaxMessages) {
		config.BatchMaxMessages = v.GetInt(configBatchMaxMessages)
	}

	if v.IsSet(configBatchMaxTime) {
		config.BatchMaxTime = v.GetDuration(configBatchMaxTime)
	}

	if v.IsSet(configMetadataCacheMaxAge) {
		config.MetadataCacheMaxAge = v.GetDuration(configMetadataCacheMaxAge)
	}

	if v.IsSet(configTLSKey) {
		config.TLSKey = v.GetString(configTLSKey)
	}

	if v.IsSet(configTLSCert) {
		config.TLSCert = v.GetString(configTLSCert)
	}

	if v.IsSet(configTLSClientAuthEnabled) {
		// Strict: an unrecognized value (e.g. "yes") would otherwise read as
		// false and silently turn client authentication off.
		b, err := cast.ToBoolE(v.Get(configTLSClientAuthEnabled))
		if err != nil {
			return nil, fmt.Errorf("invalid %s: %v", configTLSClientAuthEnabled, err)
		}
		config.TLSClientAuth = b
	}

	if v.IsSet(configTLSClientAuthCA) {
		config.TLSClientAuthCA = v.GetString(configTLSClientAuthCA)
	}

	if v.IsSet(configTLSClientAuthzEnabled) {
		b, err := cast.ToBoolE(v.Get(configTLSClientAuthzEnabled))
		if err != nil {
			return nil, fmt.Errorf("invalid %s: %v", configTLSClientAuthzEnabled, err)
		}
		config.TLSClientAuthz = b
	}

	if v.IsSet(configTLSClientAuthzModel) {
		config.TLSClientAuthzModel = v.GetString(configTLSClientAuthzModel)
	}

	if v.IsSet(configTLSClientAuthzPolicy) {
		config.TLSClientAuthzPolicy = v.GetString(configTLSClientAuthzPolicy)
	}

	// Earlier versions read tls.client.authz.enabled from
	// tls.client.auth.enabled, so this combination enforced authorization.
	// Refuse it rather than silently stop enforcing on upgrade.
	if v.IsSet(configTLSClientAuthzEnabled) && !config.TLSClientAuthz && config.TLSClientAuth &&
		config.TLSClientAuthzModel != "" && config.TLSClientAuthzPolicy != "" {
		return nil, fmt.Errorf("%s is false but %s, %s and %s are set: earlier versions "+
			"enforced authorization with this configuration. Set %s to true to keep enforcing it, "+
			"or remove the model and policy settings to run without it",
			configTLSClientAuthzEnabled, configTLSClientAuthEnabled, configTLSClientAuthzModel,
			configTLSClientAuthzPolicy, configTLSClientAuthzEnabled)
	}
	if err := parseNATSConfig(config, v); err != nil {
		return nil, err
	}
	if err := parseStreamsConfig(config, v); err != nil {
		return nil, err
	}
	if err := parseClusteringConfig(config, v); err != nil {
		return nil, err
	}
	if err := parseActivityStreamConfig(config, v); err != nil {
		return nil, err
	}
	if err := parseCursorsStreamConfig(config, v); err != nil {
		return nil, err
	}
	if err := parseGroupsConfig(config, v); err != nil {
		return nil, err
	}
	parseTelemetryConfig(config, v)

	// If SegmentMaxAge is not set, default it to the retention time.
	if config.Streams.SegmentMaxAge == 0 {
		config.Streams.SegmentMaxAge = config.Streams.RetentionMaxAge
	}

	return config, nil
}

// removedNATSSettings were removed when NATS became internal: every node runs
// it embedded and nodes connect through clustering.listen and
// clustering.seeds. Setting one fails startup rather than being ignored, since
// it would otherwise change silently what a node connects to.
var removedNATSSettings = []string{
	configNATSServers, configNATSUser, configNATSPassword,
	configNATSCert, configNATSKey, configNATSCA, configNATSEmbeddedConfig,
}

// errRemovedNATSSetting explains a removed NATS setting.
func errRemovedNATSSetting(setting string) error {
	return fmt.Errorf("%s was removed: Liftbridge runs NATS internally on every node. "+
		"Connect nodes with %s and %s (and %s off loopback)",
		setting, configClusteringListen, configClusteringSeeds, configClusteringSecret)
}

// parseNATSConfig rejects the removed NATS settings and records the deprecated
// nats.embedded one.
func parseNATSConfig(config *Config, v *viper.Viper) error {
	for _, setting := range removedNATSSettings {
		if v.IsSet(setting) {
			return errRemovedNATSSetting(setting)
		}
	}
	if v.IsSet(configNATSEmbedded) {
		config.deprecatedEmbeddedNATS = true
	}
	return nil
}

// parseStreamConfig parses the `streams` section of a config file and
// populates the given Config.
func parseStreamsConfig(config *Config, v *viper.Viper) error {
	if v.IsSet(configStreamsRetentionMaxBytes) {
		config.Streams.RetentionMaxBytes = v.GetInt64(configStreamsRetentionMaxBytes)
	}

	if v.IsSet(configStreamsRetentionMaxMessages) {
		config.Streams.RetentionMaxMessages = v.GetInt64(configStreamsRetentionMaxMessages)
	}

	if v.IsSet(configStreamsRetentionMaxAge) {
		config.Streams.RetentionMaxAge = v.GetDuration(configStreamsRetentionMaxAge)
	}

	if v.IsSet(configStreamsCleanerInterval) {
		config.Streams.CleanerInterval = v.GetDuration(configStreamsCleanerInterval)
	}

	if v.IsSet(configStreamsFlushInterval) {
		config.Streams.FlushInterval = v.GetDuration(configStreamsFlushInterval)
	}

	if v.IsSet(configStreamsSegmentMaxBytes) {
		config.Streams.SegmentMaxBytes = v.GetInt64(configStreamsSegmentMaxBytes)
	}

	if v.IsSet(configStreamsSegmentMaxAge) {
		config.Streams.SegmentMaxAge = v.GetDuration(configStreamsSegmentMaxAge)
	}

	if v.IsSet(configStreamsCompactEnabled) {
		config.Streams.Compact = v.GetBool(configStreamsCompactEnabled)
	}

	if v.IsSet(configStreamsCompactMaxGoroutines) {
		config.Streams.CompactMaxGoroutines = v.GetInt(configStreamsCompactMaxGoroutines)
	}

	if v.IsSet(configStreamsAutoPauseTime) {
		config.Streams.AutoPauseTime = v.GetDuration(configStreamsAutoPauseTime)
	}

	if v.IsSet(configStreamsAutoPauseDisableIfSubscribers) {
		config.Streams.AutoPauseDisableIfSubscribers = v.GetBool(configStreamsAutoPauseDisableIfSubscribers)
	}
	if v.IsSet(configStreamsConcurrencyControl) {
		config.Streams.ConcurrencyControl = v.GetBool(configStreamsConcurrencyControl)
	}
	if v.IsSet(configStreamsEncryption) {
		config.Streams.Encryption = v.GetBool(configStreamsEncryption)
	}
	return nil
}

// parseClusteringConfig parses the `clustering` section of a config file and
// populates the given Config.
func parseClusteringConfig(config *Config, v *viper.Viper) error { // nolint: gocyclo
	if v.IsSet(configClusteringServerID) {
		config.Clustering.ServerID = v.GetString(configClusteringServerID)
	}

	if v.IsSet(configClusteringNamespace) {
		config.Clustering.Namespace = v.GetString(configClusteringNamespace)
	}

	if v.IsSet(configClusteringRaftSnapshotRetain) {
		config.Clustering.RaftSnapshots = v.GetInt(configClusteringRaftSnapshotRetain)
	}

	if v.IsSet(configClusteringRaftSnapshotThreshold) {
		config.Clustering.RaftSnapshotThreshold = uint64(v.GetInt64(configClusteringRaftSnapshotThreshold))
	}

	if v.IsSet(configClusteringRaftCacheSize) {
		config.Clustering.RaftCacheSize = v.GetInt(configClusteringRaftCacheSize)
	}

	if v.IsSet(configClusteringRaftBootstrapSeed) {
		config.Clustering.RaftBootstrapSeed = v.GetBool(configClusteringRaftBootstrapSeed)
	}

	if v.IsSet(configClusteringRaftBootstrapPeers) {
		config.Clustering.RaftBootstrapPeers = v.GetStringSlice(configClusteringRaftBootstrapPeers)
	}

	if v.IsSet(configClusteringRaftMaxQuorumSize) {
		config.Clustering.RaftMaxQuorumSize = v.GetUint(configClusteringRaftMaxQuorumSize)
	}

	if v.IsSet(configClusteringReplicaMaxLagTime) {
		config.Clustering.ReplicaMaxLagTime = v.GetDuration(configClusteringReplicaMaxLagTime)
	}

	if v.IsSet(configClusteringReplicaMaxLeaderTimeout) {
		config.Clustering.ReplicaMaxLeaderTimeout = v.GetDuration(configClusteringReplicaMaxLeaderTimeout)
	}
	if v.IsSet(configClusteringShutdownHandoffTimeout) {
		config.Clustering.ShutdownHandoffTimeout = v.GetDuration(configClusteringShutdownHandoffTimeout)
	}

	if v.IsSet(configClusteringReplicaMaxIdleWait) {
		config.Clustering.ReplicaMaxIdleWait = v.GetDuration(configClusteringReplicaMaxIdleWait)
	}

	if v.IsSet(configClusteringReplicaFetchTimeout) {
		config.Clustering.ReplicaFetchTimeout = v.GetDuration(configClusteringReplicaFetchTimeout)
	}

	if v.IsSet(configClusteringMinInsyncReplicas) {
		config.Clustering.MinISR = v.GetInt(configClusteringMinInsyncReplicas)
	}

	if v.IsSet(configClusteringReplicationMaxBytes) {
		config.Clustering.ReplicationMaxBytes = v.GetInt64(configClusteringReplicationMaxBytes)
	}

	if v.IsSet(configClusteringListen) {
		hp, err := ParseHostPort(v.Get(configClusteringListen), config.Clustering.Listen.Host)
		if err != nil {
			return fmt.Errorf("invalid %s: %v", configClusteringListen, err)
		}
		config.Clustering.Listen = *hp
	}

	if v.IsSet(configClusteringAdvertise) {
		config.Clustering.Advertise = v.GetString(configClusteringAdvertise)
	}

	if v.IsSet(configClusteringSeeds) {
		config.Clustering.Seeds = v.GetStringSlice(configClusteringSeeds)
	}

	if v.IsSet(configClusteringSecret) {
		config.Clustering.Secret = v.GetString(configClusteringSecret)
	}

	if v.IsSet(configClusteringTLSCert) {
		config.Clustering.TLSCert = v.GetString(configClusteringTLSCert)
	}

	if v.IsSet(configClusteringTLSKey) {
		config.Clustering.TLSKey = v.GetString(configClusteringTLSKey)
	}

	if v.IsSet(configClusteringTLSCA) {
		config.Clustering.TLSCA = v.GetString(configClusteringTLSCA)
	}

	return nil
}

// ParseHostPort parses a "host:port" string, or a bare port (number or
// string), using defaultHost when no host is given.
func ParseHostPort(value interface{}, defaultHost string) (*HostPort, error) {
	var str string
	switch value := value.(type) {
	case int:
		str = strconv.Itoa(value)
	case int64:
		str = strconv.FormatInt(value, 10)
	case string:
		str = value
	default:
		return nil, fmt.Errorf("expected host:port, got %v", value)
	}
	host, portStr := defaultHost, str
	if strings.Contains(str, ":") {
		var err error
		if host, portStr, err = net.SplitHostPort(str); err != nil {
			return nil, fmt.Errorf("could not parse address %q", str)
		}
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("invalid port %q", portStr)
	}
	return &HostPort{Host: host, Port: port}, nil
}

// isLoopbackHost reports whether a listen host only accepts local
// connections. An empty host listens on all interfaces.
func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// validNamespace is one or more tokens of ASCII letters, digits, '-' and '_',
// separated by single dots.
var validNamespace = regexp.MustCompile(`^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$`)

// validateClustering checks the route (inter-node) settings and the namespace.
func (c *Config) validateClustering() error {
	cl := c.Clustering
	// The namespace prefixes every internal NATS subject and names the NATS
	// cluster.
	if !validNamespace.MatchString(cl.Namespace) {
		return fmt.Errorf("invalid clustering.namespace %q: use ASCII letters, digits, '-' "+
			"or '_', with single dots between them", cl.Namespace)
	}
	if cl.Listen.Port < 0 || cl.Listen.Port > 65535 {
		return fmt.Errorf("invalid %s port %d", configClusteringListen, cl.Listen.Port)
	}
	if cl.Listen.Port != 0 && cl.Listen.Port == c.GetListenAddress().Port {
		return fmt.Errorf("%s port %d is the client API port", configClusteringListen, cl.Listen.Port)
	}
	for _, seed := range cl.Seeds {
		if err := validateRouteAddress(seed); err != nil {
			return fmt.Errorf("invalid %s entry %q: %v", configClusteringSeeds, seed, err)
		}
	}
	if cl.Advertise != "" {
		if err := validateRouteAddress(cl.Advertise); err != nil {
			return fmt.Errorf("invalid %s %q: %v", configClusteringAdvertise, cl.Advertise, err)
		}
	}
	// A node bootstrapping a cluster on its own needs no seeds; any other node
	// (including one bootstrapping with other peers) must reach the others.
	soloBootstrap := cl.RaftBootstrapSeed ||
		(len(cl.RaftBootstrapPeers) == 1 && cl.RaftBootstrapPeers[0] == cl.ServerID)
	if len(cl.Seeds) == 0 && !soloBootstrap {
		return fmt.Errorf("%s is required unless this node bootstraps the cluster alone "+
			"(clustering.raft.bootstrap.seed)", configClusteringSeeds)
	}
	// Without a secret, routes use a random per-process one, so the node
	// accepts no routes: any node meant to connect to others needs one, even
	// on loopback (other local processes could otherwise join).
	if cl.Secret == "" && (len(cl.Seeds) > 0 || (len(cl.RaftBootstrapPeers) > 0 && !soloBootstrap)) {
		return fmt.Errorf("%s is required for a node that connects to other nodes "+
			"(%s or clustering.raft.bootstrap.peers set)", configClusteringSecret, configClusteringSeeds)
	}
	if cl.Secret == "" && !isLoopbackHost(cl.Listen.Host) {
		return fmt.Errorf("%s is required when %s isn't on loopback (%q): without it any "+
			"server that reaches the route port could join the cluster", configClusteringSecret,
			configClusteringListen, cl.Listen.Host)
	}
	if strings.HasPrefix(cl.Secret, "$2") {
		// nats-server would treat it as a bcrypt hash and never match it.
		return fmt.Errorf("%s can't start with \"$2\"", configClusteringSecret)
	}
	const maxReplicationBytes = 64*1024*1024 - 64*1024
	if cl.ReplicationMaxBytes > maxReplicationBytes {
		return fmt.Errorf("clustering.replication.max.bytes %d is above the maximum, %d",
			cl.ReplicationMaxBytes, maxReplicationBytes)
	}
	tlsSet := 0
	for _, f := range []string{cl.TLSCert, cl.TLSKey, cl.TLSCA} {
		if f != "" {
			tlsSet++
		}
	}
	if tlsSet != 0 && tlsSet != 3 {
		return fmt.Errorf("%s, %s and %s must be set together", configClusteringTLSCert,
			configClusteringTLSKey, configClusteringTLSCA)
	}
	return nil
}

// validateRouteAddress checks a route address is host:port, without user
// info or a path (it's used in a route URL).
func validateRouteAddress(addr string) error {
	if strings.ContainsAny(addr, "@/") {
		return errors.New("expected host:port")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return errors.New("expected host:port")
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return errors.New("invalid port")
	}
	return nil
}

// routeTLSConfig returns the TLS configuration for routes, or nil if route
// TLS is off. Both sides present their certificate and check the peer's chain
// against the CA. Hostnames aren't checked: peers learned through the mesh are
// dialed by IP, and a node's identity comes from the cluster secret.
func (c *Config) routeTLSConfig() (*tls.Config, error) {
	cl := c.Clustering
	if cl.TLSCert == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(cl.TLSCert, cl.TLSKey)
	if err != nil {
		return nil, errors.Wrap(err, "failed to load clustering TLS key pair")
	}
	caPEM, err := os.ReadFile(cl.TLSCA)
	if err != nil {
		return nil, errors.Wrap(err, "failed to read clustering TLS CA")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("failed to load clustering TLS CA: no certificates found")
	}
	verifyPeer := func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return errors.New("route peer presented no certificate")
		}
		opts := x509.VerifyOptions{
			Roots:         pool,
			Intermediates: x509.NewCertPool(),
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
		}
		for _, ic := range cs.PeerCertificates[1:] {
			opts.Intermediates.AddCert(ic)
		}
		_, err := cs.PeerCertificates[0].Verify(opts)
		return err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
		// Both sides verify the peer's chain in verifyPeer, with any key
		// usage (node certificates often carry serverAuth only): the accepting
		// side requires a certificate, the dialing side skips the hostname
		// check.
		ClientAuth:         tls.RequireAnyClientCert,
		RootCAs:            pool,
		InsecureSkipVerify: true, // nolint: gosec
		VerifyConnection:   verifyPeer,
	}, nil
}

// parseActivityStreamConfig parses the `activitystream` section of a config
// file and populates the given Config.
func parseActivityStreamConfig(config *Config, v *viper.Viper) error { // nolint: gocyclo
	if v.IsSet(configActivityStreamEnabled) {
		config.ActivityStream.Enabled = v.GetBool(configActivityStreamEnabled)
	}

	if v.IsSet(configActivityStreamPublishTimeout) {
		config.ActivityStream.PublishTimeout = v.GetDuration(configActivityStreamPublishTimeout)
	}

	if v.IsSet(configActivityStreamPublishAckPolicy) {
		ackPolicy, err := parseAckPolicy(v)
		if err != nil {
			return err
		}

		config.ActivityStream.PublishAckPolicy = ackPolicy
	}

	return nil
}

// parseCursorsStreamConfig parses the `cursors` section of a config file and
// populates the given Config.
func parseCursorsStreamConfig(config *Config, v *viper.Viper) error { // nolint: gocyclo
	if v.IsSet(configCursorsStreamPartitions) {
		config.CursorsStream.Partitions = v.GetInt32(configCursorsStreamPartitions)
	}

	if v.IsSet(configCursorsStreamReplicationFactor) {
		config.CursorsStream.ReplicationFactor = v.GetInt32(configCursorsStreamReplicationFactor)
	}

	if v.IsSet(configCursorsStreamAutoPauseTime) {
		config.CursorsStream.AutoPauseTime = v.GetDuration(configCursorsStreamAutoPauseTime)
	}

	return nil
}

// parseGroupsConfig parses the `groups` section of a config file and populates
// the given Config.
func parseGroupsConfig(config *Config, v *viper.Viper) error { // nolint: gocyclo
	if v.IsSet(configGroupsConsumerTimeout) {
		config.Groups.ConsumerTimeout = v.GetDuration(configGroupsConsumerTimeout)
	}

	if v.IsSet(configGroupsCoordinatorTimeout) {
		config.Groups.CoordinatorTimeout = v.GetDuration(configGroupsCoordinatorTimeout)
	}

	return nil
}

// parseTelemetryConfig parses the `telemetry` section of a config file and
// populates the given Config.
func parseTelemetryConfig(config *Config, v *viper.Viper) {
	if v.IsSet(configTelemetryEnabled) {
		config.Telemetry.Enabled = v.GetBool(configTelemetryEnabled)
	}

	if v.IsSet(configTelemetryIntervalSeconds) {
		config.Telemetry.IntervalSeconds = v.GetInt(configTelemetryIntervalSeconds)
	}
}

// HostPort is simple struct to hold parsed listen/addr strings.
type HostPort struct {
	Host string
	Port int
}

// parseListen will parse the `listen` option containing the host and port.
func parseListen(v *viper.Viper) (*HostPort, error) {
	hp := &HostPort{}
	listenConf := v.Get(configListen)
	switch listenConf := listenConf.(type) {
	// Only a port
	case int64:
		hp.Port = int(listenConf)
	case string:
		host, port, err := net.SplitHostPort(listenConf)
		if err != nil {
			return nil, fmt.Errorf("Could not parse address string %q", listenConf)
		}
		hp.Port, err = strconv.Atoi(port)
		if err != nil {
			return nil, fmt.Errorf("Could not parse port %q", port)
		}
		hp.Host = host
	}
	return hp, nil
}

// parseAckPolicy will parse the activity stream's `ack.policy` option
// containing the ack policy to use when publishing activity events.
func parseAckPolicy(v *viper.Viper) (client.AckPolicy, error) {
	ackPolicy := v.GetString(configActivityStreamPublishAckPolicy)
	switch ackPolicy {
	case "none":
		return client.AckPolicy_NONE, nil
	case "leader":
		return client.AckPolicy_LEADER, nil
	case "all":
		return client.AckPolicy_ALL, nil
	default:
		return defaultActivityStreamPublishAckPolicy, fmt.Errorf("Unknown activity stream publish ack policy %q", ackPolicy)
	}
}
