// Package testkit builds connections for transport tests: a description, a guard that may reach loopback stubs and
// a sink that records what the API would store.
package testkit

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"golang.org/x/time/rate"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/netguard"
)

// Sink records stored batches; Hold makes Store wait until Release, like an API that is down.
type Sink struct {
	mu       sync.Mutex
	ids      map[string]bool
	Events   []api.Event
	batches  []int
	States   []map[string]any
	Dups     int
	held     chan struct{}
	attempts int
}

// NewSink starts available.
func NewSink() *Sink { return &Sink{ids: map[string]bool{}} }

// Hold makes the API unavailable until Release.
func (s *Sink) Hold() {
	s.mu.Lock()
	s.held = make(chan struct{})
	s.mu.Unlock()
}

// Release makes the API available again.
func (s *Sink) Release() {
	s.mu.Lock()
	if s.held != nil {
		close(s.held)
		s.held = nil
	}
	s.mu.Unlock()
}

// Store implements conn.Sink with deduplication by event id, as the receiver's unique key does.
func (s *Sink) Store(ctx context.Context, events []api.Event, stateAfter map[string]any) (api.EventsAnswer, error) {
	s.mu.Lock()
	held := s.held
	s.attempts++
	s.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-ctx.Done():
			return api.EventsAnswer{}, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var answer api.EventsAnswer
	s.batches = append(s.batches, len(events))
	for _, e := range events {
		if s.ids[e.ID] {
			answer.Duplicate++
			s.Dups++
			continue
		}
		s.ids[e.ID] = true
		s.Events = append(s.Events, e)
		answer.Stored++
	}
	s.States = append(s.States, stateAfter)
	return answer, nil
}

// SaveState implements conn.Sink.
func (s *Sink) SaveState(_ context.Context, state map[string]any) error {
	s.mu.Lock()
	s.States = append(s.States, state)
	s.mu.Unlock()
	return nil
}

// IDs lists the stored event ids in order.
func (s *Sink) IDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.Events))
	for i, e := range s.Events {
		out[i] = e.ID
	}
	return out
}

// LastState is the latest state the API received.
func (s *Sink) LastState() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.States) == 0 {
		return nil
	}
	return s.States[len(s.States)-1]
}

// Env parses the description and builds a connection that may reach loopback stubs.
func Env(t *testing.T, description string, secrets map[string]string, stored map[string]any, sink conn.Sink) *conn.Env {
	t.Helper()
	names := make([]string, 0, len(secrets))
	for name := range secrets {
		names = append(names, name)
	}
	d, issues := desc.Parse(context.Background(), json.RawMessage(description), names, desc.Checker{})
	if len(issues) > 0 {
		t.Fatalf("description issues: %+v", issues)
	}
	env := &conn.Env{
		ID: "c1", TenantID: "t1", Rev: 1, Desc: d, Secrets: secrets, Sink: sink,
		Guard:   netguard.New(netguard.AllowPrivateForTests()),
		Status:  conn.NewTracker("c1", nil),
		Log:     slog.New(slog.DiscardHandler),
		Limiter: rate.NewLimiter(rate.Inf, 1),
	}
	if err := env.Init(stored); err != nil {
		t.Fatal(err)
	}
	return env
}

// Eventually polls cond until it holds or the time is up.
func Eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// BatchSizes lists the size of each Store call.
func (s *Sink) BatchSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.batches...)
}
