package supervisor

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
)

const (
	sampleLimit = 3
	sampleBytes = 2048
)

// DryRun is `test_connection`: it connects for at most desc.TestSeconds, keeps up to three events cut to 2 KiB,
// stores nothing and moves no cursor.
func (s *Supervisor) DryRun(ctx context.Context, req api.TestRequest) api.TestAnswer {
	names := make([]string, 0, len(req.Secrets))
	for name := range req.Secrets {
		names = append(names, name)
	}
	sort.Strings(names)
	d, issues := desc.Parse(ctx, req.Description, names, desc.Checker{Guard: s.guard, Resolve: true})
	if len(issues) > 0 {
		return api.TestAnswer{Steps: []api.TestStep{{Step: "validate", Detail: fmt.Sprintf("%s: %s", issues[0].Field, issues[0].Code)}}, Sample: []api.Event{}}
	}
	answer := api.TestAnswer{Steps: []api.TestStep{{Step: "validate", OK: true, Detail: "the description passes"}}, Sample: []api.Event{}}
	ctx, cancel := context.WithTimeout(ctx, desc.TestSeconds*time.Second)
	defer cancel()
	sink := &sampleSink{full: cancel}
	tracker := conn.NewTracker("test", nil)
	env := &conn.Env{ID: "test", Desc: d, Secrets: req.Secrets, Guard: s.guard, Sink: sink, Status: tracker, Log: s.log.With("connection", "test"), DryRun: true}
	if err := env.Init(nil); err != nil {
		return failed(answer, "state", conn.AsFailure(err))
	}
	err := Transports[d.Transport](ctx, env)
	status, _ := tracker.Snapshot(false)
	reached := status.Status == conn.StatusConnected || status.ReconnectsLastHour > 0 || len(sink.events) > 0
	if err != nil && !reached {
		return failed(answer, "connect", conn.AsFailure(err))
	}
	answer.Steps = append(answer.Steps, api.TestStep{Step: "connect", OK: reached, Detail: "connected to the source"})
	if status.LastError != nil {
		answer.Steps = append(answer.Steps, api.TestStep{Step: "rules", OK: false, Detail: status.LastError.Code + ": " + env.Redact(status.LastError.Message)})
	}
	if err != nil {
		f := conn.AsFailure(err)
		if status.LastError == nil || status.LastError.Message != f.Message {
			answer.Steps = append(answer.Steps, api.TestStep{Step: "session", OK: false, Detail: f.Code + ": " + env.Redact(f.Message)})
		}
	}
	answer.Sample = sink.sample()
	answer.Steps = append(answer.Steps, api.TestStep{Step: "events", OK: true, Detail: fmt.Sprintf("%d sample events", len(answer.Sample))})
	if raw := env.RawMessage(); len(answer.Sample) == 0 && raw != "" {
		answer.Steps = append(answer.Steps, api.TestStep{Step: "message", OK: true, Detail: "the first message as the rules see it (msg): " + env.Redact(raw)})
	}
	answer.OK = reached && err == nil && status.LastError == nil
	return answer
}

func failed(answer api.TestAnswer, step string, f *conn.Failure) api.TestAnswer {
	answer.Steps = append(answer.Steps, api.TestStep{Step: step, Detail: f.Code + ": " + f.Message})
	return answer
}

// sampleSink keeps the first events and ends the dry run when it has enough.
type sampleSink struct {
	mu     sync.Mutex
	events []api.Event
	full   context.CancelFunc
}

func (s *sampleSink) Store(_ context.Context, events []api.Event, _ map[string]any) (api.EventsAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range events {
		if len(s.events) < sampleLimit {
			s.events = append(s.events, cut(e))
		}
	}
	if len(s.events) >= sampleLimit {
		s.full()
	}
	return api.EventsAnswer{Stored: len(events)}, nil
}

func (s *sampleSink) SaveState(context.Context, map[string]any) error { return nil }

func (s *sampleSink) sample() []api.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]api.Event{}, s.events...)
}

func cut(e api.Event) api.Event {
	raw, _ := json.Marshal(e.Data)
	if len(raw) > sampleBytes {
		e.Data = map[string]any{"truncated": true, "preview": string(raw[:sampleBytes])}
	}
	return e
}
