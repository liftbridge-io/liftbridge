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

// sendTimeHeader carries the intended send time (Unix nanoseconds) for
// end-to-end latency measured by the consumer.
const sendTimeHeader = "bench-ts"

func main() {
	app := cli.NewApp()
	app.Name = "liftbridge-bench-producer"
	app.Usage = "Benchmark publishing to Liftbridge"
	app.Flags = []cli.Flag{
		cli.StringSliceFlag{Name: "servers, s", Usage: "Liftbridge server addresses (use the address servers advertise, e.g. localhost:9292, so routing is labelled correctly)", EnvVar: "LIFTBRIDGE_SERVERS"},
		cli.StringFlag{Name: "stream-prefix", Value: "bench", Usage: "Prefix of the stream created for the run"},
		cli.StringFlag{Name: "use-stream", Usage: "Publish to this existing stream instead of creating one"},
		cli.BoolFlag{Name: "create-only", Usage: "Create the stream, print its name and exit"},
		cli.BoolFlag{Name: "delete-after", Usage: "Delete the stream after the run"},
		cli.IntFlag{Name: "expect-brokers", Usage: "Fail unless the metadata lists at least this many brokers"},
		cli.IntFlag{Name: "partitions, p", Value: 1},
		cli.IntFlag{Name: "replication-factor, rf", Value: 1},
		cli.StringFlag{Name: "routing", Value: "any", Usage: "any, local or remote: retry stream creation until partition 0's leader is (or isn't) the broker the client routes to"},
		cli.StringFlag{Name: "leader-node", Usage: "Retry stream creation until partition 0's leader is this server ID"},
		cli.IntFlag{Name: "message-size, ms", Value: 256},
		cli.StringFlag{Name: "ack-policy", Value: "leader", Usage: "leader or all"},
		cli.IntFlag{Name: "concurrent, c", Value: 1, Usage: "Publisher goroutines (closed loop) or in-flight limit (open loop)"},
		cli.DurationFlag{Name: "duration, d", Value: 20 * time.Second},
		cli.IntFlag{Name: "messages, n", Usage: "Publish this many messages instead of running for --duration"},
		cli.Float64Flag{Name: "rate", Usage: "Open loop: messages per second (0: closed loop)"},
		cli.DurationFlag{Name: "warmup", Value: time.Second},
		cli.BoolFlag{Name: "e2e", Usage: "Stamp the intended send time in a header for end-to-end latency"},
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
	e2e         bool
}

// publishFunc publishes message i; intended is when it was meant to be sent
// (stamped for end-to-end latency when stamp is set).
type publishFunc func(i int64, intended time.Time, stamp bool) error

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

	if n := c.Int("expect-brokers"); n > 0 {
		md, err := client.FetchMetadata(ctx)
		if err != nil {
			return err
		}
		if len(md.Brokers()) < n {
			return fmt.Errorf("metadata lists %d brokers, want %d", len(md.Brokers()), n)
		}
	}

	stream := c.String("use-stream")
	var routing []common.RoutingEntry
	if stream == "" {
		stream, routing, err = createStream(ctx, client, cfg, c.String("stream-prefix"),
			c.String("routing"), c.String("leader-node"))
		if err != nil {
			return err
		}
	} else if routing, err = common.Routing(ctx, client, cfg.servers, stream); err != nil {
		return err
	}
	cfg.partitions = len(routing)
	if c.Bool("delete-after") {
		defer func() {
			if err := client.DeleteStream(ctx, stream); err != nil {
				common.Logf("failed to delete stream %s: %v", stream, err)
			}
		}()
	}
	if c.Bool("create-only") {
		fmt.Println(stream)
		return nil
	}

	ackOpt := lift.AckPolicyLeader()
	if cfg.ackPolicy == "all" {
		ackOpt = lift.AckPolicyAll()
	}
	// go-liftbridge v2.4.0 sends every publish to a broker on one shared gRPC
	// stream without serializing Send, which isn't safe for concurrent use
	// (it deadlocks once flow control kicks in; liftbridge-io/go-liftbridge#129).
	// Serialize sends per target broker (PublishAsync returns once the request
	// is sent) and wait for each ack separately, so publishes pipeline. The
	// bench picks partitions round-robin itself to know each one's broker.
	sendMu := make(map[string]*sync.Mutex)
	partMu := make([]*sync.Mutex, cfg.partitions)
	for _, e := range routing {
		if sendMu[e.Target] == nil {
			sendMu[e.Target] = new(sync.Mutex)
		}
		partMu[e.Partition] = sendMu[e.Target]
	}
	pool := common.PayloadPool(1024, cfg.size)
	publish := func(i int64, intended time.Time, stamp bool) error {
		partition := int32(i % int64(cfg.partitions))
		opts := []lift.MessageOption{ackOpt, lift.ToPartition(partition),
			lift.Key([]byte(strconv.FormatInt(i%1024, 10)))}
		if stamp {
			ts := make([]byte, 8)
			binary.BigEndian.PutUint64(ts, uint64(intended.UnixNano()))
			opts = append(opts, lift.Header(sendTimeHeader, ts))
		}
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		acked := make(chan error, 1)
		mu := partMu[partition]
		mu.Lock()
		err := client.PublishAsync(pctx, stream, pool[i%int64(len(pool))], func(_ *lift.Ack, err error) {
			acked <- err
		}, opts...)
		mu.Unlock()
		if err != nil {
			return err
		}
		return <-acked
	}

	// Warm up connections and the stream (not measured, not stamped).
	warmupEnd := time.Now().Add(c.Duration("warmup"))
	for i := int64(0); time.Now().Before(warmupEnd); i++ {
		if err := publish(i, time.Now(), false); err != nil {
			return fmt.Errorf("warmup publish failed: %w", err)
		}
	}

	stats := common.NewStats()
	result := common.Result{
		Tool: "producer", Label: c.String("label"), Stream: stream, Partitions: cfg.partitions,
		RF: cfg.rf, Size: cfg.size, AckPolicy: cfg.ackPolicy, Concurrency: cfg.concurrency,
		RateTarget: cfg.rate, Routing: routing,
	}
	cpuBefore := common.ProcessCPUSeconds()
	var attempted int64
	if cfg.rate > 0 {
		result.Mode = "open"
		var lag time.Duration
		attempted, lag = openLoop(cfg, stats, publish)
		result.Notes = append(result.Notes, fmt.Sprintf("max dispatch lag %s", lag.Round(time.Microsecond)))
	} else {
		result.Mode = "closed"
		attempted = closedLoop(cfg, stats, publish)
	}
	result.Attempted = attempted
	result.Fill(stats)
	result.ClientCPUS = common.ProcessCPUSeconds() - cpuBefore
	if cfg.rate > 0 && result.DurationS > 0 {
		if achieved := float64(attempted) / result.DurationS; achieved < cfg.rate*0.98 {
			result.Notes = append(result.Notes, fmt.Sprintf("achieved rate %.0f/s below target", achieved))
		}
	}
	result.Print()
	return nil
}

// createStream creates a uniquely named stream and waits until it's fully
// replicated. With routing local or remote, or a leader node, it retries until
// partition 0 matches.
func createStream(ctx context.Context, client lift.Client, cfg config, prefix, routing, leaderNode string) (string, []common.RoutingEntry, error) {
	// Leaders are placed by load, so rejected streams are kept until one
	// matches (deleting them right away would place every attempt alike).
	var rejected []string
	defer func() {
		for _, name := range rejected {
			if err := client.DeleteStream(ctx, name); err != nil {
				common.Logf("failed to delete stream %s: %v", name, err)
			}
		}
	}()
	for attempt := 0; attempt < 60; attempt++ {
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
		var p0 common.RoutingEntry
		for _, e := range entries {
			if e.Partition == 0 {
				p0 = e
			}
		}
		if (routing == "any" || (routing == "local") == p0.Local) && (leaderNode == "" || p0.Leader == leaderNode) {
			common.Logf("stream %s ready (routing %+v)", name, entries)
			return name, entries, nil
		}
		common.Logf("stream %s rejected (partition 0 leader %s, client routes to %s)", name, p0.Leader, p0.Target)
		rejected = append(rejected, name)
	}
	return "", nil, fmt.Errorf("no stream with routing %s and leader %q after 60 attempts", routing, leaderNode)
}

// closedLoop runs cfg.concurrency publishers, each publishing and waiting for
// its ack, until the duration or message count is reached. Failed publishes
// count as errors and their latency is recorded too.
func closedLoop(cfg config, stats *common.Stats, publish publishFunc) int64 {
	var (
		next      int64 = -1
		attempted int64
		wg        sync.WaitGroup
		deadline  = time.Now().Add(cfg.duration)
	)
	stats.Start()
	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if cfg.messages == 0 && time.Now().After(deadline) {
					return
				}
				i := atomic.AddInt64(&next, 1)
				if cfg.messages > 0 && i >= int64(cfg.messages) {
					return
				}
				atomic.AddInt64(&attempted, 1)
				start := time.Now()
				err := publish(i, start, cfg.e2e)
				stats.RecordLatency(time.Since(start))
				if err != nil {
					stats.RecordError()
					continue
				}
				stats.RecordSent(cfg.size)
			}
		}()
	}
	wg.Wait()
	stats.Stop()
	return atomic.LoadInt64(&attempted)
}

// openLoop schedules publishes at cfg.rate per second and measures each one's
// latency from its intended send time, with at most cfg.concurrency in flight
// (a schedule that falls behind shows up as latency, not as a lower rate). It
// returns the number of publishes and the largest dispatch lag (how late the
// scheduler handed a publish to a worker), which is client-side delay.
func openLoop(cfg config, stats *common.Stats, publish publishFunc) (int64, time.Duration) {
	var (
		interval = time.Duration(float64(time.Second) / cfg.rate)
		work     = make(chan time.Time, cfg.concurrency*4)
		wg       sync.WaitGroup
		seq      int64
		maxLag   time.Duration
	)
	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for intended := range work {
				i := atomic.AddInt64(&seq, 1)
				err := publish(i, intended, cfg.e2e)
				stats.RecordLatency(time.Since(intended))
				if err != nil {
					stats.RecordError()
					continue
				}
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
		if lag := time.Since(intended); lag > maxLag {
			maxLag = lag
		}
		attempted++
	}
	close(work)
	wg.Wait()
	stats.Stop()
	return attempted, maxLag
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
