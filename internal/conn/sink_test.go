package conn

import (
	"context"
	"strings"
	"testing"

	"github.com/enyonee/tapline/internal/api"
)

type recordingAPI struct{ batches [][]api.Event }

func (r *recordingAPI) Events(_ context.Context, req api.EventsRequest) (api.EventsAnswer, error) {
	r.batches = append(r.batches, req.Events)
	return api.EventsAnswer{Stored: len(req.Events)}, nil
}
func (r *recordingAPI) State(context.Context, api.StateRequest) error { return nil }

// An event above the API limit is never sent (the API would refuse it and the batch would loop).
func TestAPISinkDropsEventAboveAPILimit(t *testing.T) {
	client := &recordingAPI{}
	sink := NewAPISink(client, "c1", 1, nil)
	var dropped []*Failure
	sink.OnDrop = func(f *Failure) { dropped = append(dropped, f) }
	big := api.Event{ID: "big", Data: map[string]any{"x": strings.Repeat("a", api.EventMaxBytes)}}
	small := api.Event{ID: "small", Data: map[string]any{"x": "a"}}
	answer, err := sink.Store(context.Background(), []api.Event{big, small}, map[string]any{"cursor": 2})
	if err != nil {
		t.Fatal(err)
	}
	if answer.Stored != 1 || len(client.batches) != 1 || len(client.batches[0]) != 1 || client.batches[0][0].ID != "small" {
		t.Fatalf("answer %+v batches %+v", answer, client.batches)
	}
	if len(dropped) != 1 || dropped[0].Code != CodeMessageTooLarge {
		t.Fatalf("dropped %+v", dropped)
	}
}
