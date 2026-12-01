// Command failover publishes to a Liftbridge stream at a fixed rate and logs
// every attempt, to measure how publishers ride through broker failures. It
// runs alongside bench/failover/run.sh, which drives the cluster.
//
// Modes:
//
//	create   create the stream (-rf, default 3) and wait for a partition leader
//	leader   print the partition leader's server ID
//	client   publish with the Go client (client/), one Connect for the run
//	raw      publish with raw gRPC, trying each server in turn on failure
//	report   read the attempt logs and print recovery times after an event
//
// Attempt logs are CSV: unix-nanos,ok|error kind,latency-ms.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	api "github.com/liftbridge-io/liftbridge/client/v3/api"
)

func main() {
	var (
		mode     = flag.String("mode", "", "create|leader|client|raw|report")
		servers  = flag.String("servers", "localhost:9292,localhost:9293,localhost:9294", "comma-separated server addresses")
		stream   = flag.String("stream", "failover", "stream name")
		rate     = flag.Int("rate", 20, "publishes per second")
		duration = flag.Duration("duration", 60*time.Second, "how long to publish")
		timeout  = flag.Duration("timeout", 3*time.Second, "per-publish timeout")
		out      = flag.String("out", "", "attempt log (CSV) to write")
		event    = flag.Int64("event", 0, "report: event time (unix nanos)")
		logs     = flag.String("logs", "", "report: comma-separated label=path attempt logs")
		rf       = flag.Int("rf", 3, "create: replication factor")
	)
	flag.Parse()
	addrs := strings.Split(*servers, ",")
	var err error
	switch *mode {
	case "create":
		err = create(addrs, *stream, int32(*rf))
	case "leader":
		err = leader(addrs, *stream)
	case "client":
		err = runPublisher(*out, *rate, *duration, newClientPublisher(addrs, *stream, *timeout))
	case "raw":
		err = runPublisher(*out, *rate, *duration, newRawPublisher(addrs, *stream, *timeout))
	case "report":
		err = report(*event, *logs)
	default:
		err = fmt.Errorf("unknown -mode %q", *mode)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func dial(addr string) (api.APIClient, *grpc.ClientConn, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return api.NewAPIClient(conn), conn, nil
}

// metadata asks each server in turn until one answers.
func metadata(addrs []string, stream string) (*api.FetchMetadataResponse, error) {
	var lastErr error
	for _, addr := range addrs {
		c, conn, err := dial(addr)
		if err != nil {
			lastErr = err
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := c.FetchMetadata(ctx, &api.FetchMetadataRequest{Streams: []string{stream}})
		cancel()
		conn.Close()
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

func partitionLeader(resp *api.FetchMetadataResponse) string {
	for _, sm := range resp.StreamMetadata {
		if p := sm.Partitions[0]; p != nil {
			return p.Leader
		}
	}
	return ""
}

func create(addrs []string, stream string, rf int32) error {
	c, conn, err := dial(addrs[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.CreateStream(ctx, &api.CreateStreamRequest{Name: stream, ReplicationFactor: rf, Partitions: 1}); err != nil {
		return err
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if resp, err := metadata(addrs, stream); err == nil && partitionLeader(resp) != "" {
			return nil
		}
	}
	return errors.New("no partition leader after 20s")
}

func leader(addrs []string, stream string) error {
	resp, err := metadata(addrs, stream)
	if err != nil {
		return err
	}
	l := partitionLeader(resp)
	if l == "" {
		return errors.New("no leader")
	}
	fmt.Println(l)
	return nil
}

// publishFunc publishes one message and returns nil once it's acked by all
// replicas, or the error.
type publishFunc func(seq int) error

func newClientPublisher(addrs []string, stream string, timeout time.Duration) publishFunc {
	var client lift.Client
	return func(seq int) error {
		if client == nil {
			c, err := lift.Connect(addrs)
			if err != nil {
				return fmt.Errorf("connect: %w", err)
			}
			client = c
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := client.Publish(ctx, stream, []byte(strconv.Itoa(seq)), lift.AckPolicyAll())
		return err
	}
}

func newRawPublisher(addrs []string, stream string, timeout time.Duration) publishFunc {
	clients := make([]api.APIClient, len(addrs))
	for i, addr := range addrs {
		clients[i], _, _ = dial(addr)
	}
	next := 0
	return func(seq int) error {
		var lastErr error
		// One attempt per server, all within the timeout.
		deadline := time.Now().Add(timeout)
		for i := 0; i < len(clients) && time.Now().Before(deadline); i++ {
			c := clients[(next+i)%len(clients)]
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			_, err := c.Publish(ctx, &api.PublishRequest{Stream: stream, Value: []byte(strconv.Itoa(seq)), AckPolicy: api.AckPolicy_ALL})
			cancel()
			if err == nil {
				next = (next + i) % len(clients)
				return nil
			}
			lastErr = err
		}
		next = (next + 1) % len(clients)
		return lastErr
	}
}

// errKind turns an error into a short, stable label for the logs.
func errKind(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, io.EOF):
		return "EOF"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, lift.ErrAckTimeout):
		return "ack-timeout"
	}
	if st, ok := status.FromError(err); ok {
		return st.Code().String()
	}
	s := err.Error()
	if len(s) > 40 {
		s = s[:40]
	}
	return strings.NewReplacer(",", ";", "\n", " ").Replace(s)
}

// runPublisher publishes at a fixed rate, one at a time (a slow publish delays
// the next), and logs every attempt.
func runPublisher(out string, rate int, duration time.Duration, publish publishFunc) error {
	f, err := os.Create(out)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	defer w.Flush()
	interval := time.Second / time.Duration(rate)
	end := time.Now().Add(duration)
	for seq := 0; time.Now().Before(end); seq++ {
		start := time.Now()
		err := publish(seq)
		fmt.Fprintf(w, "%d,%s,%d\n", start.UnixNano(), errKind(err), time.Since(start).Milliseconds())
		w.Flush()
		if d := interval - time.Since(start); d > 0 {
			time.Sleep(d)
		}
	}
	return nil
}

type attempt struct {
	at   time.Time
	kind string
}

func readLog(path string) ([]attempt, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var attempts []attempt
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		parts := strings.SplitN(sc.Text(), ",", 3)
		if len(parts) < 2 {
			continue
		}
		ns, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			continue
		}
		attempts = append(attempts, attempt{time.Unix(0, ns), parts[1]})
	}
	return attempts, sc.Err()
}

// report prints, for each log: attempts and errors after the event, the time
// from the event to the first ok after the first failure ("recovery"; 0 if
// nothing failed), and the error kinds seen.
func report(event int64, logs string) error {
	ev := time.Unix(0, event)
	for _, spec := range strings.Split(logs, ",") {
		label, path, ok := strings.Cut(spec, "=")
		if !ok {
			return fmt.Errorf("bad -logs entry %q", spec)
		}
		attempts, err := readLog(path)
		if err != nil {
			return err
		}
		var (
			after, failed    int
			firstFail        time.Time
			recovered        time.Time
			kinds            = map[string]int{}
			lastOK, longestG time.Duration
			prevOK           = ev
		)
		for _, a := range attempts {
			if a.at.Before(ev) {
				continue
			}
			after++
			if a.kind != "ok" {
				failed++
				kinds[a.kind]++
				if firstFail.IsZero() {
					firstFail = a.at
				}
				continue
			}
			if g := a.at.Sub(prevOK); g > longestG {
				longestG = g
			}
			prevOK = a.at
			lastOK = a.at.Sub(ev)
			if !firstFail.IsZero() && recovered.IsZero() {
				recovered = a.at
			}
		}
		rec := "no failures"
		switch {
		case !firstFail.IsZero() && recovered.IsZero():
			rec = "NOT RECOVERED"
		case !firstFail.IsZero():
			rec = recovered.Sub(ev).Round(100 * time.Millisecond).String()
		}
		var ks []string
		for k, n := range kinds {
			ks = append(ks, fmt.Sprintf("%s:%d", k, n))
		}
		sort.Strings(ks)
		fmt.Printf("%-7s recovery=%-14s attempts=%d failed=%d longest-gap=%s last-ok=+%s errors=[%s]\n",
			label, rec, after, failed, longestG.Round(100*time.Millisecond), lastOK.Round(100*time.Millisecond), strings.Join(ks, " "))
	}
	return nil
}
