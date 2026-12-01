package common

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"syscall"
	"time"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	"github.com/serialx/hashring"
)

// Result is the machine-readable outcome of one benchmark run, printed as a
// single JSON object on stdout.
type Result struct {
	Tool        string         `json:"tool"`
	Label       string         `json:"label,omitempty"`
	Mode        string         `json:"mode"`
	Stream      string         `json:"stream"`
	Partitions  int            `json:"partitions"`
	RF          int            `json:"replication_factor"`
	Size        int            `json:"message_size"`
	AckPolicy   string         `json:"ack_policy,omitempty"`
	Concurrency int            `json:"concurrency,omitempty"`
	RateTarget  float64        `json:"rate_target,omitempty"`
	DurationS   float64        `json:"duration_s"`
	Attempted   int64          `json:"attempted"`
	Acked       int64          `json:"acked"`
	Errors      int64          `json:"errors"`
	MsgsPerS    float64        `json:"msgs_per_s"`
	MBPerS      float64        `json:"mb_per_s"`
	LatP50Us    int64          `json:"lat_p50_us"`
	LatP99Us    int64          `json:"lat_p99_us"`
	LatP999Us   int64          `json:"lat_p999_us"`
	LatMaxUs    int64          `json:"lat_max_us"`
	ClientCPUS  float64        `json:"client_cpu_s"`
	Routing     []RoutingEntry `json:"routing,omitempty"`
	Notes       []string       `json:"notes,omitempty"`
}

// RoutingEntry records where the client sends a partition's publishes (the
// broker its hashring picks) and which broker leads the partition.
type RoutingEntry struct {
	Partition int32  `json:"partition"`
	Leader    string `json:"leader"`
	Target    string `json:"target"`
	Local     bool   `json:"local"`
}

// Fill sets the throughput and latency fields from stats.
func (r *Result) Fill(stats *Stats) {
	r.DurationS = stats.Duration().Seconds()
	r.Acked = stats.MessagesSent() + stats.MessagesReceived()
	r.Errors = stats.Errors()
	if r.DurationS > 0 {
		r.MsgsPerS = float64(r.Acked) / r.DurationS
		r.MBPerS = float64(stats.TotalBytes()) / r.DurationS / 1024 / 1024
	}
	r.LatP50Us = stats.LatencyPercentile(50).Microseconds()
	r.LatP99Us = stats.LatencyPercentile(99).Microseconds()
	r.LatP999Us = stats.LatencyPercentile(99.9).Microseconds()
	r.LatMaxUs = stats.LatencyMax().Microseconds()
	r.ClientCPUS = ProcessCPUSeconds()
}

// Print writes the result as one JSON line on stdout.
func (r *Result) Print() {
	b, err := json.Marshal(r)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to encode result: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(b))
}

// Logf logs progress to stderr (stdout carries only the JSON result).
func Logf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
}

// ProcessCPUSeconds returns the user+system CPU time this process used.
func ProcessCPUSeconds() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano()).Seconds()
}

// Routing computes, for each partition of the stream, the broker the Go client
// routes publishes to and the partition leader. It reproduces the Go client's
// choice (client/brokers.go): a hashring over the metadata's broker addresses
// plus the bootstrap addresses, 64 points each, keyed by "stream:partition",
// assuming every broker is up (the client skips down ones).
func Routing(ctx context.Context, client lift.Client, bootstrap []string, stream string) ([]RoutingEntry, error) {
	var (
		md  *lift.Metadata
		s   *lift.StreamInfo
		err error
	)
	// A broker that hasn't applied the stream yet may answer: retry briefly.
	for attempt := 0; attempt < 50 && s == nil; attempt++ {
		if attempt > 0 {
			time.Sleep(100 * time.Millisecond)
		}
		if md, err = client.FetchMetadata(ctx); err != nil {
			return nil, err
		}
		s = md.GetStream(stream)
	}
	if s == nil {
		return nil, fmt.Errorf("stream %s not in metadata", stream)
	}
	var (
		addrs  []string
		byAddr = make(map[string]string)
	)
	for _, b := range md.Brokers() {
		addrs = append(addrs, b.Addr())
		byAddr[b.Addr()] = b.ID()
	}
	addrs = append(addrs, bootstrap...)
	// The client gives each broker 64 points on its ring (client/brokers.go
	// ringPoints), counting duplicate addresses once.
	weights := make(map[string]int, len(addrs))
	for _, addr := range addrs {
		weights[addr] = 64
	}
	ring := hashring.NewWithWeights(weights)
	var entries []RoutingEntry
	for id, p := range s.Partitions() {
		target, _ := ring.GetNode(fmt.Sprintf("%s:%d", stream, id))
		targetID, ok := byAddr[target]
		if !ok {
			targetID = target // A bootstrap address no broker advertises
		}
		leader := ""
		if p.Leader() != nil {
			leader = p.Leader().ID()
		}
		entries = append(entries, RoutingEntry{
			Partition: id, Leader: leader, Target: targetID, Local: leader == targetID,
		})
	}
	return entries, nil
}

// WaitForStream waits until every partition of the stream has a leader and an
// ISR of rf members.
func WaitForStream(ctx context.Context, client lift.Client, stream string, partitions, rf int) error {
	for {
		md, err := client.FetchMetadata(ctx)
		if err == nil {
			if s := md.GetStream(stream); s != nil && len(s.Partitions()) == partitions {
				ready := true
				for _, p := range s.Partitions() {
					if p.Leader() == nil || len(p.ISR()) < rf {
						ready = false
					}
				}
				if ready {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("stream %s not ready: %w", stream, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// PayloadPool returns n payloads of the given size with varied content, reused
// by publishers so large sizes don't need memory per message.
func PayloadPool(n, size int) [][]byte {
	pool := make([][]byte, n)
	for i := range pool {
		p := make([]byte, size)
		for j := range p {
			p[j] = byte('a' + (i+j)%26)
		}
		pool[i] = p
	}
	return pool
}
