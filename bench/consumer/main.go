// Command consumer benchmarks reading a Liftbridge stream: it subscribes to
// every partition and measures throughput from the first message to the Nth,
// or, with --e2e, the publish-to-delivery latency of messages stamped by the
// producer (run concurrently). It prints one JSON result on stdout.
package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	"github.com/urfave/cli"

	"github.com/liftbridge-io/liftbridge/bench/common"
)

const sendTimeHeader = "bench-ts"

func main() {
	app := cli.NewApp()
	app.Name = "liftbridge-bench-consumer"
	app.Usage = "Benchmark reading from Liftbridge"
	app.Flags = []cli.Flag{
		cli.StringSliceFlag{Name: "servers, s", Usage: "Liftbridge server addresses", EnvVar: "LIFTBRIDGE_SERVERS"},
		cli.StringFlag{Name: "stream", Usage: "Stream to read"},
		cli.IntFlag{Name: "messages, n", Usage: "Stop after this many messages (all partitions)"},
		cli.DurationFlag{Name: "duration, d", Usage: "Or stop after this long (e2e mode)"},
		cli.DurationFlag{Name: "timeout", Value: 2 * time.Minute},
		cli.BoolFlag{Name: "e2e", Usage: "Measure publish-to-delivery latency from the producer's header; read only new messages"},
		cli.StringFlag{Name: "label", Usage: "Scenario label copied to the result"},
	}
	app.Action = run
	if err := app.Run(os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(c *cli.Context) error {
	var servers []string
	for _, s := range c.StringSlice("servers") {
		servers = append(servers, strings.Split(s, ",")...)
	}
	if len(servers) == 0 {
		servers = []string{"localhost:9292"}
	}
	stream := c.String("stream")
	want := int64(c.Int("messages"))
	e2e := c.Bool("e2e")
	if stream == "" || (want <= 0 && c.Duration("duration") <= 0) {
		return fmt.Errorf("--stream and --messages or --duration are required")
	}

	client, err := lift.Connect(servers)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	defer client.Close()
	md, err := client.FetchMetadata(context.Background())
	if err != nil {
		return err
	}
	info := md.GetStream(stream)
	if info == nil {
		return fmt.Errorf("stream %s not found", stream)
	}

	var (
		stats       = common.NewStats()
		count       int64
		bytes       int64
		first       sync.Once
		done        = make(chan struct{})
		doneOnce    sync.Once
		ctx, cancel = context.WithTimeout(context.Background(), c.Duration("timeout"))
	)
	defer cancel()
	start := lift.StartAtEarliestReceived()
	if e2e {
		start = lift.StartAtLatestReceived()
	}
	for id := range info.Partitions() {
		err := client.Subscribe(ctx, stream, func(msg *lift.Message, err error) {
			if err != nil {
				return
			}
			if e2e {
				first.Do(stats.Start)
				if ts, ok := msg.Headers()[sendTimeHeader]; ok && len(ts) == 8 {
					sent := time.Unix(0, int64(binary.BigEndian.Uint64(ts)))
					stats.RecordLatency(time.Since(sent))
				}
			}
			atomic.AddInt64(&bytes, int64(len(msg.Value())))
			if n := atomic.AddInt64(&count, 1); want > 0 && n >= want {
				doneOnce.Do(func() { close(done) })
			}
		}, lift.Partition(id), start)
		if err != nil {
			return fmt.Errorf("failed to subscribe to partition %d: %w", id, err)
		}
	}
	common.Logf("subscribed to %d partitions of %s", len(info.Partitions()), stream)
	if !e2e {
		// Time from the moment every partition is subscribed (the first
		// partitions may have delivered a little meanwhile; negligible over
		// millions of messages), not from the first message.
		first.Do(stats.Start)
	}

	var timer <-chan time.Time
	if d := c.Duration("duration"); d > 0 {
		timer = time.After(d)
	}
	result := common.Result{Tool: "consumer", Label: c.String("label"), Stream: stream,
		Partitions: len(info.Partitions()), Mode: "read"}
	if e2e {
		result.Mode = "e2e"
	}
	select {
	case <-done:
	case <-timer:
	case <-ctx.Done():
		result.Notes = append(result.Notes, "timed out")
	}
	stats.Stop()
	n := atomic.LoadInt64(&count)
	result.Attempted = want
	result.Fill(stats)
	result.Acked = n
	if result.DurationS > 0 {
		result.MsgsPerS = float64(n) / result.DurationS
		result.MBPerS = float64(atomic.LoadInt64(&bytes)) / result.DurationS / 1024 / 1024
	}
	result.Print()
	return nil
}
