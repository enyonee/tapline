// Package sse reads server-sent events and reconnects with the `Last-Event-ID` of the last event the API stored.
package sse

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	gosse "github.com/tmaxmax/go-sse"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/expr"
	"github.com/enyonee/tapline/internal/transport/fetch"
)

// idleTimeout is how long an open stream may stay silent. Sources send keep-alive comments every 15-30 s (Mastodon
// 15 s), so two minutes is several missed beats; a silent stream is a retryable failure and the supervisor reconnects.
var idleTimeout = 2 * time.Minute

// LastEventIDKey is the state cursor.
const LastEventIDKey = "$last_event_id"

// Run reads the stream until it ends; an ended stream is a retryable failure, so the supervisor reconnects. Events go
// to the API from a delivery queue while reading goes on; Last-Event-ID moves only after the API stored the event.
func Run(ctx context.Context, env *conn.Env) error {
	readCtx, stopReading := context.WithCancel(ctx)
	defer stopReading()
	spec := env.Desc.SSE
	req, err := request(readCtx, env, spec)
	if err != nil {
		return err
	}
	env.Status.Set(conn.StatusConnecting)
	resp, err := env.Guard.WebsocketClient().Do(req)
	if err != nil {
		return fetch.DialFailure(env, err, conn.CodeClosedBySource)
	}
	defer resp.Body.Close()
	body := newIdleReader(resp.Body, idleTimeout)
	defer body.stop()
	if f := fetch.StatusFailure(resp); f != nil {
		return f
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		return conn.Fatal(conn.CodeClosedBySource, "the source answered %q, not text/event-stream", resp.Header.Get("Content-Type"))
	}
	env.Status.Set(conn.StatusConnected)
	r := &reader{env: env, spec: spec, state: env.State()}
	if env.DryRun {
		return r.read(ctx, body)
	}
	r.d = conn.NewDelivery[struct{}](env)
	deliveryCtx, stopDelivery := context.WithCancel(ctx)
	go r.d.Run(deliveryCtx)
	defer func() {
		stopDelivery()
		r.d.Wait()
	}()
	go r.stopOnFailure(readCtx, stopReading)
	err = r.read(readCtx, body)
	if failed := r.failed.Load(); failed != nil {
		return *failed
	}
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// reader turns the stream into delivery items; without a delivery (dry run) it stores each event at once.
type reader struct {
	env    *conn.Env
	spec   *desc.SSESpec
	d      *conn.Delivery[struct{}]
	state  map[string]any
	failed atomic.Pointer[error]
}

func (r *reader) read(ctx context.Context, body io.Reader) error {
	for event, err := range gosse.Read(body, &gosse.ReadConfig{MaxEventSize: desc.MessageLimitBytes}) {
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return readFailure(r.env, err)
		}
		if err := r.handle(ctx, event); err != nil {
			return err
		}
		if r.env.DryRun {
			return nil
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return conn.Fail(conn.CodeClosedBySource, "the stream ended")
}

// stopOnFailure ends reading when the delivery cannot go on (stale revision, refused batch).
func (r *reader) stopOnFailure(ctx context.Context, stopReading context.CancelFunc) {
	select {
	case err := <-r.d.Failed:
		r.failed.Store(&err)
		stopReading()
	case <-ctx.Done():
	}
}

func request(ctx context.Context, env *conn.Env, spec *desc.SSESpec) (*http.Request, error) {
	r := desc.Request{Method: http.MethodGet, URL: spec.URL, Headers: spec.Headers}
	req, err := fetch.BuildRequest(ctx, env, r, env.Vars(nil))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	if last, ok := env.State()[LastEventIDKey].(string); ok && last != "" {
		req.Header.Set("Last-Event-ID", last)
	}
	return req, nil
}

func (r *reader) handle(ctx context.Context, event gosse.Event) error {
	var data any = event.Data
	if parsed, err := expr.DecodeJSON([]byte(event.Data)); err == nil {
		data = parsed
	}
	typ := event.Type
	if typ == "" {
		typ = "message"
	}
	msg := map[string]any{"id": event.LastEventID, "event": typ, "data": data}
	events, err := r.emit(msg, typ)
	if err != nil {
		return err
	}
	if err := r.env.Limiter.WaitN(ctx, len(events)); err != nil {
		return nil
	}
	r.state[LastEventIDKey] = event.LastEventID
	state := maps.Clone(r.state)
	if r.d == nil {
		return r.storeNow(ctx, events, state)
	}
	if err := r.waitRoom(ctx); err != nil {
		return nil
	}
	r.d.Push(conn.Item[struct{}]{
		Events: events, State: r.env.Persisted(state), StateOnly: len(events) == 0,
		Stored: func() { r.env.SetState(state) },
	})
	return nil
}

func (r *reader) emit(msg map[string]any, typ string) ([]api.Event, error) {
	pass, err := r.env.Pass(msg)
	if err != nil && !errors.Is(err, conn.ErrDropped) {
		return nil, err
	}
	if !pass {
		return nil, nil
	}
	e, err := r.env.Emit(&r.spec.Emit, msg, typ)
	switch {
	case err == nil:
		return []api.Event{e}, nil
	case errors.Is(err, conn.ErrDropped):
		return nil, nil
	default:
		return nil, err
	}
}

// waitRoom pauses reading while the API has not taken conn.QueueLimit events (`buffer_full`).
func (r *reader) waitRoom(ctx context.Context) error {
	for r.d.Full() {
		r.env.Status.Warn(conn.Fail(conn.CodeBufferFull, "the API has not taken %d events yet; reading paused", conn.QueueLimit))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

func (r *reader) storeNow(ctx context.Context, events []api.Event, state map[string]any) error {
	answer, err := r.env.Sink.Store(ctx, events, r.env.Persisted(state))
	if err != nil {
		return err
	}
	r.env.SetState(state)
	r.env.Status.Stored(answer.Stored + answer.Deferred)
	return nil
}

// idleReader closes the body when nothing was read for the timeout, which turns a dead stream into a read error.
type idleReader struct {
	r     io.ReadCloser
	timer *time.Timer
	d     time.Duration
	idle  atomic.Bool
}

func newIdleReader(r io.ReadCloser, d time.Duration) *idleReader {
	ir := &idleReader{r: r, d: d}
	ir.timer = time.AfterFunc(d, func() {
		ir.idle.Store(true)
		_ = r.Close()
	})
	return ir
}

func (i *idleReader) Read(p []byte) (int, error) {
	n, err := i.r.Read(p)
	if n > 0 {
		i.timer.Reset(i.d)
	}
	if err != nil && i.idle.Load() {
		return n, errIdle
	}
	return n, err
}

func (i *idleReader) stop() { i.timer.Stop() }

var errIdle = errors.New("no data from the source for the idle timeout")

func readFailure(env *conn.Env, err error) error {
	text := env.Redact(err.Error())
	if strings.Contains(text, "too large") || strings.Contains(text, "token too long") {
		return conn.Fail(conn.CodeMessageTooLarge, "an event is larger than %d bytes", desc.MessageLimitBytes)
	}
	return conn.Fail(conn.CodeClosedBySource, "%s", text)
}
