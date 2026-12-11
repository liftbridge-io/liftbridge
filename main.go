//go:generate protoc -I=. -I=$GOPATH/src --gofast_out=. ./server/protocol/internal.proto

package main

import (
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/urfave/cli"

	"github.com/liftbridge-io/liftbridge/server"
)

func main() {
	app := cli.NewApp()
	app.Name = "liftbridge"
	app.Usage = "Lightweight, fault-tolerant message streams"
	app.Version = server.Version
	app.Flags = getFlags()
	app.Action = start
	if err := app.Run(os.Args); err != nil {
		panic(err)
	}
}

func start(c *cli.Context) error {
	// Read config from file if present.
	config, err := server.NewConfig(c.String("config"))
	if err != nil {
		return err
	}
	if err := overrideFromFlags(c, config); err != nil {
		return err
	}
	server := server.New(config)
	if err := server.Start(); err != nil {
		return err
	}
	runtime.Goexit()
	return nil
}

func overrideFromFlags(c *cli.Context, config *server.Config) error {
	// Override with flags.
	if c.IsSet("id") {
		config.Clustering.ServerID = c.String("id")
	}
	if c.IsSet("namespace") {
		config.Clustering.Namespace = c.String("namespace")
	}
	if c.IsSet("port") {
		config.Port = c.Int("port")
	}
	if c.IsSet("level") {
		level, err := server.GetLogLevel(c.String("level"))
		if err != nil {
			return err
		}
		config.LogLevel = level
	}
	if c.IsSet("raft-bootstrap-seed") {
		config.Clustering.RaftBootstrapSeed = c.Bool("raft-bootstrap-seed")
	}
	if c.IsSet("raft-bootstrap-peers") {
		config.Clustering.RaftBootstrapPeers = splitList(c.StringSlice("raft-bootstrap-peers"))
	}
	if c.IsSet("data-dir") {
		config.DataDir = c.String("data-dir")
	}
	if c.IsSet("tls-cert") {
		config.TLSCert = c.String("tls-cert")
	}
	if c.IsSet("tls-key") {
		config.TLSKey = c.String("tls-key")
	}
	if c.IsSet("clustering-listen") {
		hp, err := server.ParseHostPort(c.String("clustering-listen"), config.Clustering.Listen.Host)
		if err != nil {
			return fmt.Errorf("invalid --clustering-listen: %v", err)
		}
		config.Clustering.Listen = *hp
	}
	if c.IsSet("clustering-advertise") {
		config.Clustering.Advertise = c.String("clustering-advertise")
	}
	if c.IsSet("clustering-seeds") {
		config.Clustering.Seeds = splitList(c.StringSlice("clustering-seeds"))
	}
	if c.IsSet("clustering-secret") {
		config.Clustering.Secret = c.String("clustering-secret")
	}
	// NATS runs inside every node now.
	for _, removed := range []string{"nats-servers", "embedded-nats-config"} {
		if c.IsSet(removed) {
			return fmt.Errorf("--%s was removed: Liftbridge runs NATS internally on every node. "+
				"Connect nodes with --clustering-listen and --clustering-seeds "+
				"(and --clustering-secret off loopback)", removed)
		}
	}
	if c.IsSet("embedded-nats") {
		fmt.Fprintln(os.Stderr, "warning: --embedded-nats is deprecated and has no effect: "+
			"NATS always runs inside Liftbridge. Remove it; it will be rejected in a future release.")
	}
	return nil
}

func getFlags() []cli.Flag {
	prefix := os.Getenv("PREFIX")
	if prefix == "" {
		prefix = "/"
	}
	return []cli.Flag{
		cli.StringFlag{
			Name:  "config, c",
			Usage: "load configuration from `FILE`",
		},
		cli.StringFlag{
			Name:  "server-id, id",
			Usage: "ID of the server in the cluster if there is no stored ID (default: random ID)",
		},
		cli.StringFlag{
			Name:  "namespace, ns",
			Usage: "cluster namespace",
			Value: server.DefaultNamespace,
		},
		cli.StringFlag{
			Name:  "clustering-listen",
			Usage: fmt.Sprintf("listen for other Liftbridge nodes on `HOST:PORT` (default: 127.0.0.1:%d)", server.DefaultClusterPort),
		},
		cli.StringFlag{
			Name:  "clustering-advertise",
			Usage: "address other nodes should use to reach this one, `HOST:PORT` (default: the listen address)",
		},
		cli.StringSliceFlag{
			Name:  "clustering-seeds",
			Usage: "other nodes to connect to, `HOST:PORT[,HOST:PORT]`",
		},
		cli.StringFlag{
			Name:  "clustering-secret",
			Usage: "shared secret authenticating nodes (required when --clustering-listen isn't loopback; prefer the config file)",
		},
		// Removed: kept defined so using them prints guidance instead of
		// "flag provided but not defined".
		cli.StringSliceFlag{Name: "nats-servers, n", Hidden: true},
		cli.BoolFlag{Name: "embedded-nats, e", Hidden: true},
		cli.StringFlag{Name: "embedded-nats-config, nc", Hidden: true},
		cli.StringFlag{
			Name:  "data-dir, d",
			Usage: fmt.Sprintf("store data in `DIR` (default: \"%stmp/liftbridge/<namespace>\")", prefix),
		},
		cli.IntFlag{
			Name:  "port, p",
			Usage: "port to bind to",
			Value: server.DefaultPort,
		},
		cli.StringFlag{
			Name:  "tls-cert",
			Usage: "server certificate file",
		},
		cli.StringFlag{
			Name:  "tls-key",
			Usage: "private key for server certificate",
		},
		cli.StringFlag{
			Name:  "level, l",
			Usage: "logging level [debug|info|warn|error]",
			Value: "info",
		},
		cli.BoolFlag{
			Name:  "raft-bootstrap-seed",
			Usage: "bootstrap the Raft cluster by electing self as leader if there is no existing state",
		},
		cli.StringSliceFlag{
			Name:  "raft-bootstrap-peers",
			Usage: "bootstrap the Raft cluster with the provided list of peer IDs if there is no existing state",
		},
	}
}

// splitList flattens comma-separated values from a repeatable slice flag.
// urfave/cli doesn't split command-line entries the way it splits environment
// variables (https://github.com/urfave/cli/pull/605), and the flag may be
// given more than once.
func splitList(values []string) []string {
	var out []string
	for _, value := range values {
		for _, item := range strings.Split(value, ",") {
			if item = strings.TrimSpace(item); item != "" {
				out = append(out, item)
			}
		}
	}
	return out
}
