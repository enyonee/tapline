package conn

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/cenkalti/backoff/v5"

	"github.com/enyonee/tapline/internal/api"
)

// Sink stores events with the state after them; it returns only when the API took them, the context ended or the
// revision is stale.
type Sink interface {
	Store(ctx context.Context, events []api.Event, stateAfter map[string]any) (api.EventsAnswer, error)
	SaveState(ctx context.Context, state map[string]any) error
}

// EventsAPI is the part of the API client a sink uses.
type EventsAPI interface {
	Events(ctx context.Context, req api.EventsRequest) (api.EventsAnswer, error)
	State(ctx context.Context, req api.StateRequest) error
}

// APISink posts batches of at most 100 events and 1 MiB; a batch carries the state after its last event only when
// it is the last batch, so a cursor never moves past an event the API has not stored.
type APISink struct {
	API        EventsAPI
	Connection string
	Rev        int64
	stored     map[string]any
	// OnRetry sees each failed attempt (for the status and the log).
	OnRetry func(err error)
	// OnDrop sees each event dropped because it is larger than the API accepts.
	OnDrop func(f *Failure)
}

// NewAPISink starts from the state the API holds.
func NewAPISink(client EventsAPI, connection string, rev int64, state map[string]any) *APISink {
	return &APISink{API: client, Connection: connection, Rev: rev, stored: state}
}

// Store implements Sink.
func (s *APISink) Store(ctx context.Context, events []api.Event, stateAfter map[string]any) (api.EventsAnswer, error) {
	var total api.EventsAnswer
	events = s.withinLimit(events)
	batches := split(events)
	if len(batches) == 0 {
		batches = [][]api.Event{{}}
	}
	for i, batch := range batches {
		state := s.stored
		if i == len(batches)-1 {
			state = stateAfter
		}
		req := api.EventsRequest{Connection: s.Connection, Rev: s.Rev, Events: batch, StateAfter: state}
		answer, err := retry(ctx, s.OnRetry, func() (api.EventsAnswer, error) { return s.API.Events(ctx, req) })
		if err != nil {
			return total, err
		}
		total.Stored += answer.Stored
		total.Duplicate += answer.Duplicate
		total.Deferred += answer.Deferred
		s.stored = state
	}
	return total, nil
}

// SaveState implements Sink.
func (s *APISink) SaveState(ctx context.Context, state map[string]any) error {
	req := api.StateRequest{Connection: s.Connection, Rev: s.Rev, State: state}
	_, err := retry(ctx, s.OnRetry, func() (struct{}, error) { return struct{}{}, s.API.State(ctx, req) })
	if err == nil {
		s.stored = state
	}
	return err
}

func retry[T any](ctx context.Context, onRetry func(error), call func() (T, error)) (T, error) {
	policy := backoff.NewExponentialBackOff()
	policy.InitialInterval = 500 * time.Millisecond
	policy.MaxInterval = 30 * time.Second
	return backoff.Retry(ctx, func() (T, error) {
		out, err := call()
		if err == nil {
			return out, nil
		}
		if !api.Retryable(err) || errors.Is(err, context.Canceled) {
			return out, backoff.Permanent(err)
		}
		if onRetry != nil {
			onRetry(err)
		}
		return out, err
	}, backoff.WithBackOff(policy), backoff.WithMaxElapsedTime(0))
}

func split(events []api.Event) [][]api.Event {
	var out [][]api.Event
	var current []api.Event
	size := 0
	for _, e := range events {
		raw, _ := json.Marshal(e)
		if len(current) > 0 && (len(current) == api.EventsBatchLimit || size+len(raw) > api.EventsBatchBytes-64*1024) {
			out = append(out, current)
			current, size = nil, 0
		}
		current = append(current, e)
		size += len(raw)
	}
	if len(current) > 0 {
		out = append(out, current)
	}
	return out
}

// withinLimit drops the events the API would refuse as too large: a retry could never get them through.
func (s *APISink) withinLimit(events []api.Event) []api.Event {
	out := events[:0:0]
	for _, e := range events {
		raw, _ := json.Marshal(e)
		if len(raw) > api.EventMaxBytes {
			if s.OnDrop != nil {
				s.OnDrop(Fail(CodeMessageTooLarge, "an event of %d bytes is larger than the %d the API accepts and was dropped", len(raw), api.EventMaxBytes))
			}
			continue
		}
		out = append(out, e)
	}
	return out
}
