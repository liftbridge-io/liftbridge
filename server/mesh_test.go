package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	gnatsd "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// waitForRoutes waits until s has a route to each of the given server IDs.
func waitForRoutes(t *testing.T, timeout time.Duration, s *Server, ids ...string) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		routez, err := s.embeddedNATS.Routez(&gnatsd.RoutezOptions{})
		require.NoError(t, err)
		routed := make(map[string]bool)
		for _, r := range routez.Routes {
			routed[r.RemoteName] = true
		}
		all := true
		for _, id := range ids {
			all = all && routed[id]
		}
		if all {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	stackFatalf(t, "Server %s has no route to all of %v", s.config.Clustering.ServerID, ids)
}

// publishUntilAcked publishes through the given server's API with ack=all,
// retrying until it succeeds or the timeout expires.
func publishUntilAcked(t *testing.T, timeout time.Duration, port int, stream string) {
	conn, err := grpc.Dial(fmt.Sprintf("localhost:%d", port), grpc.WithInsecure())
	require.NoError(t, err)
	defer conn.Close()
	api := client.NewAPIClient(conn)
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, lastErr = api.Publish(ctx, &client.PublishRequest{
			Stream: stream, Value: []byte("hello"), AckPolicy: client.AckPolicy_ALL})
		cancel()
		if lastErr == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	stackFatalf(t, "Publish through port %d never acked: %v", port, lastErr)
}

func meshTestConfig(id string, bootstrap bool, port int) *Config {
	config := getTestConfig(id, bootstrap, port)
	config.Clustering.ReplicaMaxLeaderTimeout = time.Second
	config.Clustering.ReplicaMaxIdleWait = 500 * time.Millisecond
	config.Clustering.ReplicaFetchTimeout = 500 * time.Millisecond
	config.Clustering.ReplicaMaxLagTime = 2 * time.Second
	return config
}

// The bootstrap seed is no longer special: every node runs NATS, so stopping
// it leaves the others able to elect a metadata leader, fail over partitions
// and acknowledge publishes. (When NATS ran on the seed, this took the whole
// cluster's network down.)
func TestMeshSurvivesSeedFailure(t *testing.T) {
	defer cleanupStorage(t)

	s1 := runServerWithConfig(t, meshTestConfig("a", true, 5050))
	defer s1.Stop()
	s2 := runServerWithConfig(t, meshTestConfig("b", false, 5051))
	defer s2.Stop()
	s3 := runServerWithConfig(t, meshTestConfig("c", false, 5052))
	defer s3.Stop()
	getMetadataLeader(t, 10*time.Second, s1, s2, s3)
	waitForRoutes(t, 10*time.Second, s1, "b", "c")
	waitForRoutes(t, 10*time.Second, s2, "a", "c")

	c, err := lift.Connect([]string{"localhost:5050", "localhost:5051", "localhost:5052"})
	require.NoError(t, err)
	require.NoError(t, c.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	c.Close()
	getPartitionLeader(t, 10*time.Second, "foo", 0, s1, s2, s3)
	publishUntilAcked(t, 10*time.Second, 5051, "foo")

	// Stop the bootstrap seed.
	require.NoError(t, s1.Stop())

	getMetadataLeader(t, 20*time.Second, s2, s3)
	getPartitionLeader(t, 20*time.Second, "foo", 0, s2, s3)
	publishUntilAcked(t, 30*time.Second, 5051, "foo")
	publishUntilAcked(t, 30*time.Second, 5052, "foo")
}

// A node restarting while the bootstrap seed is down rejoins through the
// other nodes in its seed list.
func TestMeshRejoinWhileSeedDown(t *testing.T) {
	defer cleanupStorage(t)

	s1 := runServerWithConfig(t, meshTestConfig("a", true, 5050))
	defer s1.Stop()
	s2 := runServerWithConfig(t, meshTestConfig("b", false, 5051))
	defer s2.Stop()
	s3Config := meshTestConfig("c", false, 5052)
	s3 := runServerWithConfig(t, s3Config)
	getMetadataLeader(t, 10*time.Second, s1, s2, s3)

	require.NoError(t, s3.Stop())
	require.NoError(t, s1.Stop())

	s3 = runServerWithConfig(t, s3Config)
	defer s3.Stop()
	waitForRoutes(t, 10*time.Second, s3, "b")
	getMetadataLeader(t, 30*time.Second, s2, s3)
}

// The embedded NATS server only serves this process: its client listener is on
// loopback and requires the process's token, and it has no system account
// (whose requests would otherwise be reachable over routes).
func TestEmbeddedNATSClientListenerLocked(t *testing.T) {
	defer cleanupStorage(t)
	s := runServerWithConfig(t, getTestConfig("a", true, 0))
	defer s.Stop()

	clientURL, err := url.Parse(s.embeddedNATS.ClientURL())
	require.NoError(t, err)
	require.True(t, net.ParseIP(clientURL.Hostname()).IsLoopback(), clientURL.Host)

	_, err = nats.Connect(s.embeddedNATS.ClientURL(), nats.MaxReconnects(0))
	require.Error(t, err)
	_, err = nats.Connect(s.embeddedNATS.ClientURL(), nats.Token("wrong"), nats.MaxReconnects(0))
	require.Error(t, err)

	require.Nil(t, s.embeddedNATS.SystemAccount())
}

// rogueRouteServer starts a nats-server that tries to route into the given
// route address with the same cluster name.
func rogueRouteServer(t *testing.T, target string, routeUser *url.Userinfo, tlsConfig *tls.Config) *gnatsd.Server {
	opts := &gnatsd.Options{
		Host:            "127.0.0.1",
		Port:            -1,
		NoSigs:          true,
		NoSystemAccount: true,
		Cluster: gnatsd.ClusterOpts{
			Name:      DefaultNamespace,
			Host:      "127.0.0.1",
			Port:      -1,
			TLSConfig: tlsConfig,
		},
		Routes: []*url.URL{{Scheme: "nats-route", Host: target, User: routeUser}},
	}
	if tlsConfig != nil {
		opts.Cluster.TLSTimeout = 2
	}
	rogue, err := gnatsd.NewServer(opts)
	require.NoError(t, err)
	go rogue.Start()
	require.True(t, rogue.ReadyForConnections(5*time.Second))
	return rogue
}

// requireRouteRejected checks, for a second, that a rogue server's route into
// s is never accepted: s keeps its routes (wantRoutes) at every sample. The
// rogue's own count isn't checked at every sample: a server that dials a route
// registers it when the other side greets it, before that side checks its
// credentials, and drops it right after the refusal; the rogue retries about
// once a second, so its count can read 1 for a few milliseconds.
func requireRouteRejected(t *testing.T, s *Server, rogue *gnatsd.Server, wantRoutes int) {
	t.Helper()
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); {
		require.Equal(t, wantRoutes, s.embeddedNATS.NumRoutes())
		time.Sleep(10 * time.Millisecond)
	}
	require.Eventually(t, func() bool { return rogue.NumRoutes() == 0 }, time.Second, 10*time.Millisecond)
}

// Routes need clustering.secret: a server without it (or with the wrong one)
// can't join the mesh.
func TestRouteSecretRejectsRogueServer(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 0)
	config.Clustering.Secret = "s3cret"
	s := runServerWithConfig(t, config)
	defer s.Stop()
	target := s.embeddedNATS.ClusterAddr().String()

	for _, user := range []*url.Userinfo{nil, url.UserPassword(routeUser, "wrong")} {
		rogue := rogueRouteServer(t, target, user, nil)
		requireRouteRejected(t, s, rogue, 0)
		rogue.Shutdown()
	}

	// The right secret is accepted (the control case).
	rogue := rogueRouteServer(t, target, url.UserPassword(routeUser, "s3cret"), nil)
	defer rogue.Shutdown()
	deadline := time.Now().Add(5 * time.Second)
	for s.embeddedNATS.NumRoutes() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.NotZero(t, s.embeddedNATS.NumRoutes())
}

// writeTestCA writes a fresh CA and a certificate it signs to dir.
func writeTestCA(t *testing.T, dir string) (certFile, keyFile string, cert tls.Certificate) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "other-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "rogue"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600))
	cert, err = tls.LoadX509KeyPair(certFile, keyFile)
	require.NoError(t, err)
	return certFile, keyFile, cert
}

// With route TLS, nodes with certificates from the cluster CA mesh; a server
// with a certificate from another CA can't route in, even with the secret.
func TestRouteTLS(t *testing.T) {
	defer cleanupStorage(t)
	withTLS := func(c *Config) *Config {
		c.Clustering.Secret = "s3cret"
		c.Clustering.TLSCert = "./configs/certs/server/server-cert.pem"
		c.Clustering.TLSKey = "./configs/certs/server/server-key.pem"
		c.Clustering.TLSCA = "./configs/certs/ca-cert.pem"
		return c
	}
	s1 := runServerWithConfig(t, withTLS(getTestConfig("a", true, 0)))
	defer s1.Stop()
	s2 := runServerWithConfig(t, withTLS(getTestConfig("b", false, 0)))
	defer s2.Stop()
	waitForRoutes(t, 10*time.Second, s1, "b")
	getMetadataLeader(t, 10*time.Second, s1, s2)

	_, _, otherCert := writeTestCA(t, t.TempDir())
	rogueTLS := &tls.Config{
		Certificates:       []tls.Certificate{otherCert},
		InsecureSkipVerify: true, // nolint: gosec
		ClientAuth:         tls.RequireAnyClientCert,
	}
	routes := s1.embeddedNATS.NumRoutes()
	rogue := rogueRouteServer(t, s1.embeddedNATS.ClusterAddr().String(),
		url.UserPassword(routeUser, "s3cret"), rogueTLS)
	defer rogue.Shutdown()
	time.Sleep(time.Second)
	requireRouteRejected(t, s1, rogue, routes)
}

// A route listener that can't bind fails startup with an error instead of
// exiting the process.
func TestRouteListenerBindFailure(t *testing.T) {
	defer cleanupStorage(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()

	config := getTestConfig("a", true, 0)
	config.Clustering.Listen.Port = l.Addr().(*net.TCPAddr).Port
	_, err = RunServerWithConfig(config)
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to listen for routes")
}

func TestValidateClustering(t *testing.T) {
	valid := func() *Config {
		c := NewDefaultConfig()
		c.Clustering.RaftBootstrapSeed = true
		return c
	}
	require.NoError(t, valid().validateClustering())

	for name, tc := range map[string]struct {
		mutate func(*Config)
		want   string
	}{
		"no seeds without bootstrap": {func(c *Config) { c.Clustering.RaftBootstrapSeed = false }, "clustering.seeds is required"},
		"secret off loopback":        {func(c *Config) { c.Clustering.Listen.Host = "0.0.0.0" }, "clustering.secret is required"},
		"empty host is all addrs":    {func(c *Config) { c.Clustering.Listen.Host = "" }, "clustering.secret is required"},
		"partial tls":                {func(c *Config) { c.Clustering.TLSCert = "cert.pem" }, "must be set together"},
		"same port as api":           {func(c *Config) { c.Clustering.Listen.Port = c.Port }, "client API port"},
		"bad seed":                   {func(c *Config) { c.Clustering.Seeds = []string{"nohost"} }, "expected host:port"},
		"bad seed port":              {func(c *Config) { c.Clustering.Seeds = []string{"a:0"} }, "invalid port"},
		"seed with userinfo":         {func(c *Config) { c.Clustering.Seeds = []string{"u@a:9393"}; c.Clustering.Secret = "s" }, "expected host:port"},
		"seeds need a secret":        {func(c *Config) { c.Clustering.Seeds = []string{"127.0.0.1:9394"} }, "clustering.secret is required"},
		"peers need seeds": {func(c *Config) {
			c.Clustering.RaftBootstrapSeed = false
			c.Clustering.RaftBootstrapPeers = []string{"a", "b"}
		}, "clustering.seeds is required"},
		"bad advertise":       {func(c *Config) { c.Clustering.Advertise = "host:abc" }, "invalid clustering.advertise"},
		"bcrypt-like secret":  {func(c *Config) { c.Clustering.Secret = "$2a$10$abc" }, "can't start with"},
		"replication too big": {func(c *Config) { c.Clustering.ReplicationMaxBytes = 128 * 1024 * 1024 }, "above the maximum"},
		"namespace wildcard":  {func(c *Config) { c.Clustering.Namespace = "a.*" }, "invalid clustering.namespace"},
		"namespace space":     {func(c *Config) { c.Clustering.Namespace = "a b" }, "invalid clustering.namespace"},
		"namespace empty tok": {func(c *Config) { c.Clustering.Namespace = "a..b" }, "invalid clustering.namespace"},
		"namespace system":    {func(c *Config) { c.Clustering.Namespace = "$SYS" }, "invalid clustering.namespace"},
		"namespace slash":     {func(c *Config) { c.Clustering.Namespace = "a/b" }, "invalid clustering.namespace"},
		"namespace unicode":   {func(c *Config) { c.Clustering.Namespace = "ü" }, "invalid clustering.namespace"},
	} {
		c := valid()
		tc.mutate(c)
		err := c.validateClustering()
		require.Error(t, err, name)
		require.Contains(t, err.Error(), tc.want, name)
	}

	// Bootstrapping alone through bootstrap.peers needs no seeds.
	c := valid()
	c.Clustering.RaftBootstrapSeed = false
	c.Clustering.ServerID = "a"
	c.Clustering.RaftBootstrapPeers = []string{"a"}
	require.NoError(t, c.validateClustering())

	c = valid()
	c.Clustering.RaftBootstrapSeed = false
	c.Clustering.Seeds = []string{"10.0.0.2:9393", "node-c:9393"}
	c.Clustering.Listen.Host = "0.0.0.0"
	c.Clustering.Secret = "s"
	require.NoError(t, c.validateClustering())
}

// Without a configured secret, a node's routes require a random per-process
// secret: nothing (no local process either) can route into it.
func TestDefaultRoutePortAcceptsNoRoutes(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 0)
	config.Clustering.Seeds = nil
	config.Clustering.Secret = ""
	s := runServerWithConfig(t, config)
	defer s.Stop()

	for _, user := range []*url.Userinfo{nil, url.User(routeUser), url.UserPassword(routeUser, "")} {
		rogue := rogueRouteServer(t, s.embeddedNATS.ClusterAddr().String(), user, nil)
		requireRouteRejected(t, s, rogue, 0)
		rogue.Shutdown()
	}
}

// A publish waits for a partition leader's subscription only right after a
// leader change, at most once per leader epoch, and within its deadline.
func TestWaitForLeaderInterest(t *testing.T) {
	defer cleanupStorage(t)
	s := runServerWithConfig(t, getTestConfig("a", true, 5050))
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)
	c, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, c.CreateStream(context.Background(), "foo"))
	c.Close()
	waitForPartition(t, 10*time.Second, "foo", 0, s)
	p := s.metadata.GetPartition("foo", 0)
	require.NotNil(t, p)

	timed := func(ctx context.Context, subject string) time.Duration {
		start := time.Now()
		s.api.waitForLeaderInterest(ctx, "foo", 0, subject)
		return time.Since(start)
	}
	ctx := context.Background()

	// The leader's own subscription is local: no wait.
	require.Less(t, timed(ctx, s.partitionSubject("foo", 0)), 20*time.Millisecond)

	// A subject nobody subscribes to stands in for a leader whose
	// subscription hasn't arrived. Right after a leader change: wait, once.
	p.leaderChangedAt.Store(time.Now().UnixNano())
	p.interestWaitFailed.Store(0)
	require.GreaterOrEqual(t, timed(ctx, "foo.none"), 200*time.Millisecond)
	require.Less(t, timed(ctx, "foo.none"), 20*time.Millisecond)

	// Bounded by the context's deadline.
	p.interestWaitFailed.Store(0)
	dctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	require.Less(t, timed(dctx, "foo.none"), 150*time.Millisecond)

	// Long after the leader change: no wait.
	p.leaderChangedAt.Store(time.Now().Add(-time.Minute).UnixNano())
	p.interestWaitFailed.Store(0)
	require.Less(t, timed(ctx, "foo.none"), 20*time.Millisecond)

	// Unknown streams never wait.
	start := time.Now()
	s.api.waitForLeaderInterest(ctx, "nothing", 0, s.partitionSubject("nothing", 0))
	require.Less(t, time.Since(start), 20*time.Millisecond)
}

func TestNATSMaxPayload(t *testing.T) {
	require.Equal(t, int32(gnatsd.MAX_PAYLOAD_SIZE), natsMaxPayload(1024*1024-64*1024))
	require.Equal(t, int32(gnatsd.MAX_PAYLOAD_SIZE), natsMaxPayload(0))
	require.Equal(t, int32(8*1024*1024+64*1024), natsMaxPayload(8*1024*1024))
}
