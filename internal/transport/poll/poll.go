// Package poll polls a JSON API or a feed; the cursor is state set from the answer and stored with the events in one
// API call, and recently seen ids are kept so a feed does not resend its entries.
package poll

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/mmcdole/gofeed"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/expr"
	"github.com/enyonee/tapline/internal/transport/fetch"
)

// SeenKey keeps the ids of recent items; seenLimit bounds it.
const (
	SeenKey   = "$seen"
	seenLimit = 500
)

// Run polls until ctx ends or a failure ends it; the first poll is immediate.
func Run(ctx context.Context, env *conn.Env) error {
	spec := env.Desc.HTTPPoll
	for {
		started := time.Now()
		got, err := once(ctx, env, spec)
		if err != nil {
			return err
		}
		env.Status.Set(conn.StatusConnected)
		if env.DryRun {
			return nil
		}
		wait := spec.Every
		if spec.LongPoll > 0 && (got > 0 || time.Since(started) >= time.Second) {
			wait = 0
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// once makes one request, stores its new items with the state after them and returns how many it stored.
func once(ctx context.Context, env *conn.Env, spec *desc.HTTPPollSpec) (int, error) {
	timeout := 30*time.Second + spec.LongPoll
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	raw, err := get(reqCtx, env, spec)
	if err != nil {
		return 0, err
	}
	resp, items, err := itemsOf(env, spec, raw)
	if err != nil {
		return 0, err
	}
	state := env.State()
	seen := seenOf(state)
	events, ids := make([]api.Event, 0, len(items)), make([]string, 0, len(items))
	for _, item := range items {
		event, err := eventOf(env, spec, item)
		if errors.Is(err, conn.ErrDropped) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if seen[event.ID] {
			continue
		}
		ids = append(ids, event.ID)
		pass, err := env.Pass(item)
		if err != nil && !errors.Is(err, conn.ErrDropped) {
			return 0, err
		}
		if pass {
			events = append(events, event)
		}
	}
	next, err := nextState(env, spec, state, resp, items)
	if err != nil {
		return 0, err
	}
	next[SeenKey] = remember(state[SeenKey], ids)
	if len(ids) == 0 && sameState(state, next) {
		return 0, nil
	}
	if err := env.Limiter.WaitN(ctx, min(len(events), env.Limiter.Burst())); err != nil {
		return 0, nil
	}
	answer, err := env.Sink.Store(ctx, events, env.Persisted(next))
	if err != nil {
		return 0, err
	}
	env.SetState(next)
	env.Status.Stored(answer.Stored + answer.Deferred)
	return len(events), nil
}

func get(ctx context.Context, env *conn.Env, spec *desc.HTTPPollSpec) ([]byte, error) {
	req, err := fetch.BuildRequest(ctx, env, spec.Request, env.Vars(nil))
	if err != nil {
		return nil, err
	}
	resp, err := env.Guard.HTTPClient(30*time.Second + spec.LongPoll).Do(req)
	if err != nil {
		return nil, fetch.DialFailure(env, err, conn.CodeClosedBySource)
	}
	defer resp.Body.Close()
	if f := fetch.StatusFailure(resp); f != nil {
		return nil, f
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, desc.MessageLimitBytes+1))
	if err != nil {
		return nil, conn.Fail(conn.CodeClosedBySource, "reading the answer: %s", env.Redact(err.Error()))
	}
	if len(raw) > desc.MessageLimitBytes {
		return nil, conn.Fail(conn.CodeMessageTooLarge, "the answer is larger than %d bytes", desc.MessageLimitBytes)
	}
	return raw, nil
}

func itemsOf(env *conn.Env, spec *desc.HTTPPollSpec, raw []byte) (any, []any, error) {
	if spec.Format == "feed" {
		feed, err := gofeed.NewParser().Parse(bytes.NewReader(raw))
		if err != nil {
			return nil, nil, conn.Fail(conn.CodeClosedBySource, "the answer is not an RSS, Atom or JSON feed")
		}
		items := make([]any, 0, len(feed.Items))
		for _, item := range feed.Items {
			items = append(items, feedItem(item))
		}
		return map[string]any{"title": feed.Title, "link": feed.Link}, items, nil
	}
	resp, err := expr.DecodeJSON(raw)
	if err != nil {
		return nil, nil, conn.Fail(conn.CodeClosedBySource, "the answer is not JSON")
	}
	if spec.Items == nil {
		list, ok := resp.([]any)
		if !ok {
			return nil, nil, conn.Fatal(conn.CodeCELRuntime, "the answer is not a list; set items, e.g. resp.result")
		}
		return resp, list, nil
	}
	vars := env.Vars(nil)
	vars.Resp = resp
	value, err := spec.Items.Eval(vars)
	if err != nil {
		return nil, nil, conn.Fail(conn.CodeCELRuntime, "items: %s", env.Redact(err.Error()))
	}
	list, ok := value.([]any)
	if !ok && value != nil {
		return nil, nil, conn.Fail(conn.CodeCELRuntime, "items is not a list")
	}
	return resp, list, nil
}

func feedItem(item *gofeed.Item) map[string]any {
	out := map[string]any{
		"guid": item.GUID, "title": item.Title, "link": item.Link, "description": item.Description,
		"content": item.Content, "published": item.Published, "updated": item.Updated, "categories": item.Categories,
	}
	if len(item.Authors) > 0 {
		out["author"] = item.Authors[0].Name
	}
	return out
}

func eventOf(env *conn.Env, spec *desc.HTTPPollSpec, item any) (api.Event, error) {
	if spec.Emit != nil {
		return env.Emit(spec.Emit, item, "item")
	}
	if spec.Format == "feed" {
		m, _ := item.(map[string]any)
		id, _ := m["guid"].(string)
		if id == "" {
			id, _ = m["link"].(string)
		}
		if id != "" {
			return env.Event(id, "feed.item", item), nil
		}
	}
	return env.Emit(nil, item, "item")
}

func nextState(env *conn.Env, spec *desc.HTTPPollSpec, state map[string]any, resp any, items []any) (map[string]any, error) {
	next := make(map[string]any, len(state)+len(spec.Set))
	for k, v := range state {
		next[k] = v
	}
	for _, assign := range spec.Set {
		vars := env.Vars(nil)
		vars.State, vars.Resp, vars.Items = next, resp, items
		value, err := assign.Expr.Eval(vars)
		if err != nil {
			return nil, conn.Fail(conn.CodeCELRuntime, "set.%s: %s", assign.Name, env.Redact(err.Error()))
		}
		next[assign.Name] = value
	}
	return next, nil
}

func seenOf(state map[string]any) map[string]bool {
	out := map[string]bool{}
	list, _ := state[SeenKey].([]any)
	for _, id := range list {
		out[fmt.Sprint(id)] = true
	}
	return out
}

func remember(previous any, ids []string) []any {
	list, _ := previous.([]any)
	out := append([]any{}, list...)
	for _, id := range ids {
		out = append(out, id)
	}
	if len(out) > seenLimit {
		out = out[len(out)-seenLimit:]
	}
	return out
}

func sameState(a, b map[string]any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return bytes.Equal(x, y)
}
