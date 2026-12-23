//go:build loadtest

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/enyonee/tapline/internal/api"
)

// ingestTarget is one connection the API accepts events for, at its revision.
type ingestTarget struct {
	id  string
	rev int64
}

// ingestResult is one rate step of signed event batches sent straight to the API's intake.
type ingestResult struct {
	TargetEventsPerSec float64        `json:"targetEventsPerSecond"`
	Batch              int            `json:"batch"`
	Seconds            float64        `json:"seconds"`
	Requests           int            `json:"requests"`
	Skipped            int            `json:"skippedAllWorkersBusy"`
	StoredPerSec       float64        `json:"storedEventsPerSecond"`
	Stored             int            `json:"stored"`
	Duplicate          int            `json:"duplicate"`
	Errors             map[string]int `json:"errors"`
	P50ms              float64        `json:"p50ms"`
	P95ms              float64        `json:"p95ms"`
	P99ms              float64        `json:"p99ms"`
	MaxMs              float64        `json:"maxMs"`
}

// runIngest sends signed batches to the API intake at a fixed rate; the secret is read from
// TAPLINE_SECRET and never printed.
func runIngest(args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	apiURL := fs.String("api", "", "API base URL")
	connsFile := fs.String("conns", "", "file of 'id rev' lines")
	rate := fs.Float64("rate", 100, "events per second")
	batch := fs.Int("batch", 1, "events per request")
	workers := fs.Int("workers", 64, "requests in flight at most")
	seconds := fs.Int("seconds", 30, "step length")
	prefix := fs.String("prefix", "load", "event id prefix, unique per step")
	if err := fs.Parse(args); err != nil {
		return err
	}
	secret := []byte(os.Getenv("TAPLINE_SECRET"))
	client, err := api.NewClient(*apiURL, secret)
	if err != nil {
		return err
	}
	targets, err := readTargets(*connsFile)
	if err != nil {
		return err
	}
	res := ingest(client, targets, *rate, *batch, *workers, time.Duration(*seconds)*time.Second, *prefix)
	raw, _ := json.Marshal(res)
	fmt.Println(string(raw))
	return nil
}

func readTargets(path string) ([]ingestTarget, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []ingestTarget
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) != 2 {
			continue
		}
		rev, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return nil, err
		}
		out = append(out, ingestTarget{id: fields[0], rev: rev})
	}
	if len(out) == 0 {
		return nil, errors.New("no connections")
	}
	return out, nil
}

func ingest(client *api.Client, targets []ingestTarget, rate float64, batch, workers int, length time.Duration, prefix string) ingestResult {
	res := ingestResult{TargetEventsPerSec: rate, Batch: batch, Errors: map[string]int{}}
	var mu sync.Mutex
	var latencies []float64
	slots := make(chan struct{}, workers)
	var wg sync.WaitGroup
	var seq atomic.Int64
	interval := time.Duration(float64(time.Second) * float64(batch) / rate)
	start := time.Now()
	for next := start; time.Since(start) < length; next = next.Add(interval) {
		time.Sleep(time.Until(next))
		select {
		case slots <- struct{}{}:
		default:
			res.Skipped++
			continue
		}
		n := seq.Add(1)
		target := targets[int(n)%len(targets)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			req := api.EventsRequest{Connection: target.id, Rev: target.rev, Events: batchOf(prefix, n, batch), StateAfter: map[string]any{"n": n}}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			began := time.Now()
			answer, err := client.Events(ctx, req)
			took := float64(time.Since(began).Microseconds()) / 1000
			mu.Lock()
			defer mu.Unlock()
			res.Requests++
			latencies = append(latencies, took)
			if err != nil {
				res.Errors[errCode(err)]++
				return
			}
			res.Stored += answer.Stored
			res.Duplicate += answer.Duplicate
		}()
	}
	wg.Wait()
	res.Seconds = time.Since(start).Seconds()
	res.StoredPerSec = float64(res.Stored) / length.Seconds()
	sort.Float64s(latencies)
	res.P50ms, res.P95ms, res.P99ms = pct(latencies, 50), pct(latencies, 95), pct(latencies, 99)
	if len(latencies) > 0 {
		res.MaxMs = latencies[len(latencies)-1]
	}
	return res
}

func batchOf(prefix string, n int64, size int) []api.Event {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	out := make([]api.Event, size)
	for i := range out {
		out[i] = api.Event{
			SpecVersion: "1.0", ID: fmt.Sprintf("%s-%d-%d", prefix, n, i), Source: "listener/load", Type: "load", Time: now,
			DataContentType: "application/json", Data: map[string]any{"n": n, "i": i, "text": filler},
		}
	}
	return out
}

func errCode(err error) string {
	var he *api.HTTPError
	if errors.As(err, &he) {
		return fmt.Sprintf("%d %s", he.Status, he.Code)
	}
	if errors.Is(err, api.ErrStaleRev) {
		return "stale_rev"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	return "transport"
}
