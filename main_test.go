package main

import (
	"flag"
	"reflect"
	"strings"
	"testing"

	"github.com/urfave/cli"

	"github.com/liftbridge-io/liftbridge/server"
)

func TestSplitList(t *testing.T) {
	testCases := []struct {
		testCase string
		values   []string
		want     []string
	}{
		{"None", nil, nil},
		{"Single, no spaces", []string{"a:9393"}, []string{"a:9393"}},
		{"Single with spaces", []string{" a:9393  "}, []string{"a:9393"}},
		{"Two flags", []string{"a:9393", "b:9393"}, []string{"a:9393", "b:9393"}},
		{"Comma-separated with spaces", []string{"  a:1,    b:2  ,c:3"}, []string{"a:1", "b:2", "c:3"}},
		{"Mixed", []string{"a:1", " b:2  ,   c:3 ", "  d:4 "}, []string{"a:1", "b:2", "c:3", "d:4"}},
		{"Empty items", []string{",a:1,,"}, []string{"a:1"}},
	}
	for _, tc := range testCases {
		t.Run(tc.testCase, func(t *testing.T) {
			if got := splitList(tc.values); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("\n  wanted: %#v\n     got: %#v", tc.want, got)
			}
		})
	}
}

func contextWithArgs(t *testing.T, args ...string) *cli.Context {
	set := flag.NewFlagSet("test", flag.ContinueOnError)
	for _, f := range getFlags() {
		f.Apply(set)
	}
	if err := set.Parse(args); err != nil {
		t.Fatal(err)
	}
	return cli.NewContext(cli.NewApp(), set, nil)
}

func TestClusteringFlags(t *testing.T) {
	config := server.NewDefaultConfig()
	c := contextWithArgs(t, "--clustering-listen", "0.0.0.0:7000",
		"--clustering-seeds", "a:7000,b:7000", "--clustering-secret", "s",
		"--clustering-advertise", "pub:7000")
	if err := overrideFromFlags(c, config); err != nil {
		t.Fatal(err)
	}
	if config.Clustering.Listen != (server.HostPort{Host: "0.0.0.0", Port: 7000}) {
		t.Fatalf("listen: %+v", config.Clustering.Listen)
	}
	if !reflect.DeepEqual(config.Clustering.Seeds, []string{"a:7000", "b:7000"}) {
		t.Fatalf("seeds: %v", config.Clustering.Seeds)
	}
	if config.Clustering.Secret != "s" || config.Clustering.Advertise != "pub:7000" {
		t.Fatalf("secret/advertise: %+v", config.Clustering)
	}
}

// The removed NATS flags fail with guidance; --embedded-nats only warns.
func TestRemovedNATSFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--nats-servers", "nats://localhost:4222"},
		{"--embedded-nats-config", "nats.conf"},
	} {
		err := overrideFromFlags(contextWithArgs(t, args...), server.NewDefaultConfig())
		if err == nil || !strings.Contains(err.Error(), "--clustering-seeds") {
			t.Fatalf("%v: expected guidance, got %v", args, err)
		}
	}
	if err := overrideFromFlags(contextWithArgs(t, "--embedded-nats"), server.NewDefaultConfig()); err != nil {
		t.Fatalf("--embedded-nats should be accepted: %v", err)
	}
}
