// Command producer benchmarks publishing to a Liftbridge stream. It creates a
// fresh stream per run (unless --use-stream is given), publishes for a fixed
// duration (or message count) either closed-loop (each publisher waits for its
// ack) or open-loop at a fixed rate (latency measured from the intended send
// time, so a slow server can't hide queueing), and prints one JSON result on
// stdout. Progress goes to stderr.
package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lift "github.com/liftbridge-io/go-liftbridge/v2"
	"github.com/urfave/cli"

	"github.com/liftbridge-io/liftbridge/bench/common"
)

// sendTimeHeader carries the publish time (Unix nanoseconds) for end-to-end
// latency measured by the consumer.
const sendTimeHeader = "bench-ts"

func main() {
	app := cli.NewApp()
	app.Name = "liftbridge-bench-producer"
	app.Usage = "Benchmark publishing to Liftbridge"
	app.Flags = []cli.Flag{
		cli.StringSliceFlag{Name: "servers, s", Usage: "Liftbridge server addresses", EnvVar: "LIFTBRIDGE_SERVERS"},
		cli.StringFlag{Name: "stream-prefix", Value: "bench", Usage: "Prefix of the stream created for the run"},
		cli.StringFlag{Name: "use-stream", Usage: "Publish to this existing stream instead of creating one"},
		cli.BoolFlag{Name: "create-only", Usage: "Create the stream, print its name and exit"},
		cli.IntFlag{Name: "partitions, p", Value: 1},
		cli.IntFlag{Name: "replication-factor, rf", Value: 1},
		cli.StringFlag{Name: "routing", Value: "any", Usage: "any, local or remote: retry stream creation until partition 0's leader is (or isn't) the broker the client routes to"},
		cli.IntFlag{Name: "message-size, ms", Value: 256},
		cli.StringFlag{Name: "ack-policy", Value: "leader", Usage: "leader or all"},
		cli.IntFlag{Name: "concurrent, c", Value: 1, Usage: "Publisher goroutines (closed loop) or in-flight limit (open loop)"},
		cli.DurationFlag{Name: "duration, d", Value: 20 * time.Second},
		cli.IntFlag{Name: "messages, n", Usage: "Publish this many messages instead of running for --duration"},
		cli.Float64Flag{Name: "rate", Usage: "Open loop: messages per second (0: closed loop)"},
		cli.StringFlag{Name: "partitioner", Value: "roundrobin", Usage: "roundrobin, key or fixed:N"},
		cli.DurationFlag{Name: "warmup", Value: time.Second},
		cli.BoolFlag{Name: "e2e", Usage: "Stamp the send time in a header for end-to-end latency"},
		cli.StringFlag{Name: "label", Usage: "Scenario label copied to the result"},
	}
	app.Action = run
	if err := app.Run(os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

type config struct {
	servers     []string
	partitions  int
	rf          int
	size        int
	ackPolicy   string
	concurrency int
	duration    time.Duration
	messages    int
	rate        float64
	partitioner string
	e2e         bool
}

func run(c *cli.Context) error {
	cfg := config{
		servers:     normalizeServers(c.StringSlice("servers")),
		partitions:  c.Int("partitions"),
		rf:          c.Int("replication-factor"),
		size:        c.Int("message-size"),
		ackPolicy:   strings.ToLower(c.String("ack-policy")),
		concurrency: c.Int("concurrent"),
		duration:    c.Duration("duration"),
		messages:    c.Int("messages"),
		rate:        c.Float64("rate"),
		partitioner: c.String("partitioner"),
		e2e:         c.Bool("e2e"),
	}
	if cfg.ackPolicy != "leader" && cfg.ackPolicy != "all" {
		return fmt.Errorf("ack-policy must be leader or all")
	}
	if cfg.concurrency < 1 {
		cfg.concurrency = 1
	}
	client, err := lift.Connect(cfg.servers)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	defer client.Close()
	ctx := context.Background()

	stream := c.String("use-stream")
	var routing []common.RoutingEntry
	if stream == "" {
		stream, routing, err = createStream(ctx, client, cfg, c.String("stream-prefix"), c.String("routing"))
		if err != nil {
			return err
		}
	} else if routing, err = common.Routing(ctx, client, cfg.servers, stream); err != nil {
		return err
	}
	if c.Bool("create-only") {
		fmt.Println(stream)
		return nil
	}

	partOpt, err := partitionerOption(cfg.partitioner)
	if err != nil {
		return err
	}
	ackOpt := lift.AckPolicyLeader()
	if cfg.ackPolicy == "all" {
		ackOpt = lift.AckPolicyAll()
	}
	pool := common.PayloadPool(1024, cfg.size)
	// go-liftbridge v2.4.0 sends every publish on one shared gRPC stream
	// without serializing Send, which isn't safe for concurrent use (it
	// deadlocks once flow control kicks in). Serialize the send (PublishAsync
	// returns once the request is sent) and wait for each ack separately, so
	// publishes still pipeline.
	var sendMu sync.Mutex
	publish := func(i int64) error {
		opts := []lift.MessageOption{ackOpt, partOpt, lift.Key([]byte(strconv.FormatInt(i%1024, 10)))}
		if cfg.e2e {
			ts := make([]byte, 8)
			binary.BigEndian.PutUint64(ts, uint64(time.Now().UnixNano()))
			opts = append(opts, lift.Header(sendTimeHeader, ts))
		}
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		acked := make(chan error, 1)
		sendMu.Lock()
		err := client.PublishAsync(pctx, stream, pool[i%int64(len(pool))], func(_ *lift.Ack, err error) {
			acked <- err
		}, opts...)
		sendMu.Unlock()
		if err != nil {
			return err
		}
		return <-acked
	}

	// Warm up connections and the stream (not measured).
	warmupEnd := time.Now().Add(c.Duration("warmup"))
	for i := int64(0); time.Now().Before(warmupEnd); i++ {
		if err := publish(i); err != nil {
			return fmt.Errorf("warmup publish failed: %w", err)
		}
	}

	stats := common.NewStats()
	result := common.Result{
		Tool: "producer", Label: c.String("label"), Stream: stream, Partitions: cfg.partitions,
		RF: cfg.rf, Size: cfg.size, AckPolicy: cfg.ackPolicy, Concurrency: cfg.concurrency,
		RateTarget: cfg.rate, Routing: routing,
	}
	var attempted int64
	if cfg.rate > 0 {
		result.Mode = "open"
		attempted = openLoop(cfg, stats, publish)
	} else {
		result.Mode = "closed"
		attempted = closedLoop(cfg, stats, publish)
	}
	result.Attempted = attempted
	result.Fill(stats)
	if cfg.rate > 0 && result.DurationS > 0 {
		achieved := float64(attempted) / result.DurationS
		if achieved < cfg.rate*0.98 {
			result.Notes = append(result.Notes, fmt.Sprintf("achieved rate %.0f/s below target", achieved))
		}
	}
	result.Print()
	return nil
}

// createStream creates a uniquely named stream and waits until it's fully
// replicated. With routing local or remote it retries until partition 0's
// leader is (or isn't) the broker the client routes to.
func createStream(ctx context.Context, client lift.Client, cfg config, prefix, routing string) (string, []common.RoutingEntry, error) {
	for attempt := 0; attempt < 30; attempt++ {
		name := fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), attempt)
		err := client.CreateStream(ctx, name, name,
			lift.Partitions(int32(cfg.partitions)), lift.ReplicationFactor(int32(cfg.rf)))
		if err != nil {
			return "", nil, fmt.Errorf("failed to create stream: %w", err)
		}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = common.WaitForStream(wctx, client, name, cfg.partitions, cfg.rf)
		cancel()
		if err != nil {
			return "", nil, err
		}
		entries, err := common.Routing(ctx, client, cfg.servers, name)
		if err != nil {
			return "", nil, err
		}
		local := false
		for _, e := range entries {
			if e.Partition == 0 {
				local = e.Local
			}
		}
		if routing == "any" || (routing == "local") == local {
			common.Logf("stream %s ready (routing %+v)", name, entries)
			return name, entries, nil
		}
		if err := client.DeleteStream(ctx, name); err != nil {
			common.Logf("failed to delete stream %s: %v", name, err)
		}
	}
	return "", nil, fmt.Errorf("no stream with %s routing after 30 attempts", routing)
}

// closedLoop runs cfg.concurrency publishers, each publishing and waiting for
// its ack, until the duration or message count is reached.
func closedLoop(cfg config, stats *common.Stats, publish func(int64) error) int64 {
	var (
		next     int64 = -1
		wg       sync.WaitGroup
		deadline = time.Now().Add(cfg.duration)
	)
	stats.Start()
	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := atomic.AddInt64(&next, 1)
				if (cfg.messages > 0 && i >= int64(cfg.messages)) || (cfg.messages == 0 && time.Now().After(deadline)) {
					return
				}
				start := time.Now()
				if err := publish(i); err != nil {
					stats.RecordError()
					continue
				}
				stats.RecordLatency(time.Since(start))
				stats.RecordSent(cfg.size)
			}
		}()
	}
	wg.Wait()
	stats.Stop()
	attempted := atomic.LoadInt64(&next)
	if cfg.messages > 0 && attempted > int64(cfg.messages) {
		attempted = int64(cfg.messages)
	}
	return attempted
}

// openLoop schedules publishes at cfg.rate per second and measures each one's
// latency from its intended send time, with at most cfg.concurrency in flight
// (a schedule that falls behind shows up as latency, not as a lower rate).
func openLoop(cfg config, stats *common.Stats, publish func(int64) error) int64 {
	var (
		interval = time.Duration(float64(time.Second) / cfg.rate)
		work     = make(chan time.Time, cfg.concurrency*4)
		wg       sync.WaitGroup
		seq      int64
	)
	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for intended := range work {
				i := atomic.AddInt64(&seq, 1)
				if err := publish(i); err != nil {
					stats.RecordError()
					continue
				}
				stats.RecordLatency(time.Since(intended))
				stats.RecordSent(cfg.size)
			}
		}()
	}
	start := time.Now()
	stats.Start()
	var attempted int64
	for {
		intended := start.Add(time.Duration(attempted) * interval)
		if cfg.messages > 0 && attempted >= int64(cfg.messages) {
			break
		}
		if cfg.messages == 0 && intended.Sub(start) >= cfg.duration {
			break
		}
		if d := time.Until(intended); d > 0 {
			time.Sleep(d)
		}
		work <- intended
		attempted++
	}
	close(work)
	wg.Wait()
	stats.Stop()
	return attempted
}

func partitionerOption(s string) (lift.MessageOption, error) {
	switch {
	case s == "roundrobin":
		return lift.PartitionByRoundRobin(), nil
	case s == "key":
		return lift.PartitionByKey(), nil
	case strings.HasPrefix(s, "fixed:"):
		n, err := strconv.Atoi(strings.TrimPrefix(s, "fixed:"))
		if err != nil {
			return nil, fmt.Errorf("invalid partitioner %q", s)
		}
		return lift.ToPartition(int32(n)), nil
	}
	return nil, fmt.Errorf("invalid partitioner %q", s)
}

func normalizeServers(servers []string) []string {
	var result []string
	for _, s := range servers {
		for _, p := range strings.Split(s, ",") {
			if p = strings.TrimSpace(p); p != "" {
				result = append(result, p)
			}
		}
	}
	if len(result) == 0 {
		result = []string{"localhost:9292"}
	}
	return result
}
