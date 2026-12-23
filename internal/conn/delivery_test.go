package conn

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/enyonee/tapline/internal/api"
)

// slowAPI takes a call (the API has it) and answers only when released or when the caller gives up.
type slowAPI struct {
	mu       sync.Mutex
	calls    [][]api.Event
	received chan struct{}
	release  chan struct{}
}

func newSlowAPI() *slowAPI {
	return &slowAPI{received: make(chan struct{}, 100), release: make(chan struct{})}
}

func (s *slowAPI) Events(ctx context.Context, req api.EventsRequest) (api.EventsAnswer, error) {
	s.mu.Lock()
	s.calls = append(s.calls, req.Events)
	s.mu.Unlock()
	s.received <- struct{}{}
	select {
	case <-s.release:
		return api.EventsAnswer{Stored: len(req.Events)}, nil
	case <-ctx.Done():
		return api.EventsAnswer{}, ctx.Err()
	}
}

func (s *slowAPI) State(context.Context, api.StateRequest) error { return nil }

func (s *slowAPI) sent() [][]api.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]api.Event(nil), s.calls...)
}

func deliveryEnv(client EventsAPI) *Env {
	return &Env{ID: "c1", Sink: NewAPISink(client, "c1", 1, nil), Status: NewTracker("c1", nil), Log: slog.Default()}
}

func events(from, n int) []api.Event {
	out := make([]api.Event, n)
	for i := range out {
		out[i] = api.Event{ID: fmt.Sprintf("e%d", from+i)}
	}
	return out
}

// Load test: a call in flight when the connection ends is finished, not cancelled and sent again. Cancelling
// it left the API's answer unknown and the drain repeated the batch (3 154 duplicates at websocket 4 000 × 10/s).
func TestDeliveryFinishesTheCallInFlightWhenTheConnectionEnds(t *testing.T) {
	client := newSlowAPI()
	d := NewDelivery[struct{}](deliveryEnv(client))
	ctx, cancel := context.WithCancel(context.Background())
	go d.Run(ctx)
	d.Push(Item[struct{}]{Events: events(1, 1), State: map[string]any{"n": 1}})
	<-client.received
	cancel()
	time.AfterFunc(50*time.Millisecond, func() { close(client.release) })
	d.Wait()
	if calls := client.sent(); len(calls) != 1 {
		t.Fatalf("the batch went to the API %d times: %v", len(calls), calls)
	}
	if d.Pending() != 0 {
		t.Fatalf("%d items left", d.Pending())
	}
}

// Items queued while a call is in flight go in one next call, in order, and their Stored hooks run after it.
func TestDeliveryMergesItemsQueuedDuringACall(t *testing.T) {
	client := newSlowAPI()
	d := NewDelivery[int](deliveryEnv(client))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go d.Run(ctx)
	var mu sync.Mutex
	var storedHooks []int
	push := func(i int, n int) {
		d.Push(Item[int]{Events: events(i, n), State: map[string]any{"n": i}, Acks: []int{i},
			Stored: func() { mu.Lock(); storedHooks = append(storedHooks, i); mu.Unlock() }})
	}
	push(1, 1)
	<-client.received
	for i := 2; i <= 10; i++ {
		push(i, 1)
	}
	d.Push(Item[int]{StateOnly: true, State: map[string]any{"n": 11}})
	close(client.release)
	var acks []int
	for len(acks) < 10 {
		acks = append(acks, <-d.Acked...)
	}
	cancel()
	d.Wait()
	calls := client.sent()
	if len(calls) != 2 || len(calls[0]) != 1 || len(calls[1]) != 9 || calls[1][0].ID != "e2" || calls[1][8].ID != "e10" {
		t.Fatalf("calls %v", calls)
	}
	if fmt.Sprint(acks) != "[1 2 3 4 5 6 7 8 9 10]" || fmt.Sprint(storedHooks) != "[1 2 3 4 5 6 7 8 9 10]" {
		t.Fatalf("acks %v stored %v", acks, storedHooks)
	}
}

// A merged call holds at most one API batch of events.
func TestDeliveryMergesUpToOneAPIBatch(t *testing.T) {
	client := newSlowAPI()
	close(client.release)
	d := NewDelivery[struct{}](deliveryEnv(client))
	for i := 0; i < 3; i++ {
		d.Push(Item[struct{}]{Events: events(i*40, 40), State: map[string]any{"n": i}})
	}
	ctx, cancel := context.WithCancel(context.Background())
	go d.Run(ctx)
	for range 2 {
		<-client.received
	}
	cancel()
	d.Wait()
	calls := client.sent()
	if len(calls) != 2 || len(calls[0]) != 80 || len(calls[1]) != 40 {
		t.Fatalf("batches of %v", lens(calls))
	}
}

func lens(calls [][]api.Event) []int {
	out := make([]int, len(calls))
	for i, c := range calls {
		out[i] = len(c)
	}
	return out
}
