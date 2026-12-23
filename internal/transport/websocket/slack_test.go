package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/testkit"
)

// socketMode is a Slack-like Socket Mode: apps.connections.open gives a one-time url; an envelope is redelivered
// every 300 ms until its envelope_id is acked; `disconnect` asks for a new connection.
type socketMode struct {
	srv      *httptest.Server
	mu       sync.Mutex
	opens    int
	acks     []string
	frames   []string
	tickets  map[string]bool
	ackedAll chan struct{}
}

func newSocketMode(t *testing.T) *socketMode {
	s := &socketMode{tickets: map[string]bool{}, ackedAll: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/apps.connections.open", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer xapp-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		s.mu.Lock()
		s.opens++
		ticket := fmt.Sprintf("t%d", s.opens)
		s.tickets[ticket] = true
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(s.srv.URL, "http") + "/link?ticket=" + ticket})
	})
	mux.HandleFunc("/link", s.link)
	s.srv = httptest.NewServer(mux)
	t.Cleanup(s.srv.Close)
	return s
}

func (s *socketMode) link(w http.ResponseWriter, r *http.Request) {
	ticket := r.URL.Query().Get("ticket")
	s.mu.Lock()
	valid := s.tickets[ticket]
	delete(s.tickets, ticket)
	opens := s.opens
	s.mu.Unlock()
	if !valid {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()
	ctx := r.Context()
	_ = c.Write(ctx, websocket.MessageText, []byte(`{"type":"hello"}`))
	if opens > 1 {
		s.readFrames(ctx, c)
		return
	}
	acked := make(chan struct{})
	go func() {
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			var msg map[string]any
			_ = json.Unmarshal(data, &msg)
			s.mu.Lock()
			if id, ok := msg["envelope_id"].(string); ok {
				s.acks = append(s.acks, id)
				if len(s.acks) == 1 {
					close(acked)
				}
			}
			s.mu.Unlock()
		}
	}()
	envelope := `{"type":"events_api","envelope_id":"env-1","payload":{"event_id":"Ev1","event":{"type":"message","text":"hi"}}}`
	for {
		_ = c.Write(ctx, websocket.MessageText, []byte(envelope))
		select {
		case <-acked:
			_ = c.Write(ctx, websocket.MessageText, []byte(`{"type":"disconnect","reason":"refresh_requested"}`))
			<-ctx.Done()
			return
		case <-time.After(300 * time.Millisecond):
		case <-ctx.Done():
			return
		}
	}
}

func (s *socketMode) readFrames(ctx context.Context, c *websocket.Conn) {
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.frames = append(s.frames, string(data))
		s.mu.Unlock()
	}
}

func slackDescription(base string) string {
	return `{
  "transport": "websocket",
  "connect": {"url": "${resp.url}"},
  "bootstrap": {"request": {"method": "POST", "url": "` + base + `/api/apps.connections.open", "headers": {"Authorization": "Bearer ${secret.app_token}"}}, "extract": {"url": "resp.url"}},
  "rules": [
    {"when": "msg.type == 'events_api'", "do": [
      {"emit": {"eventId": "msg.payload.event_id", "type": "msg.payload.event.type"}},
      {"ack": {"send": {"json": {"envelope_id": "${msg.envelope_id}"}}, "after": "stored"}}
    ]},
    {"when": "msg.type == 'disconnect'", "do": [{"reconnect": {"mode": "fresh"}}]}
  ]
}`
}

// No ack while the API has not stored the event (the source redelivers), the ack by envelope_id after it,
// and a new bootstrap and connection on `disconnect`.
func TestSlackSocketModeAckAfterStoredAndDisconnect(t *testing.T) {
	s := newSocketMode(t)
	sink := testkit.NewSink()
	sink.Hold()
	env := testkit.Env(t, slackDescription(s.srv.URL), map[string]string{"app_token": "xapp-secret"}, nil, sink)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, env) }()

	time.Sleep(1200 * time.Millisecond)
	s.mu.Lock()
	early := len(s.acks)
	s.mu.Unlock()
	if early != 0 {
		t.Fatalf("acked %d times while the API was down", early)
	}
	sink.Release()
	testkit.Eventually(t, 5*time.Second, "the ack and a second session", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.acks) >= 1 && s.opens == 2 && env.Sender() != nil
	})
	answer := env.Sender()(ctx, api.Send{JSON: map[string]any{"type": "ping"}})
	testkit.Eventually(t, 5*time.Second, "the sent frame at the source", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.frames) > 0
	})
	cancel()
	<-done

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.acks[0] != "env-1" {
		t.Fatalf("acks %v", s.acks)
	}
	if ids := sink.IDs(); len(ids) != 1 || ids[0] != "Ev1" {
		t.Fatalf("stored %v", ids)
	}
	if sink.Dups == 0 {
		t.Fatal("the redelivered envelope must reach the API as a duplicate, not as a new event")
	}
	if answer.Outcome != "sent" || len(s.frames) != 1 || s.frames[0] != `{"type":"ping"}` {
		t.Fatalf("connection_send %+v frames %v", answer, s.frames)
	}
}

// Slack answers a refused app token with 200 and {"ok": false, "error": "invalid_auth"}; the bootstrap must stop
// reconnecting with `auth_rejected` and say what the source answered, without the token.
func TestSlackBootstrapInvalidAuthIsFatal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid_auth"})
	}))
	defer srv.Close()
	env := testkit.Env(t, slackDescription(srv.URL), map[string]string{"app_token": "xapp-wrong-999"}, nil, testkit.NewSink())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := conn.AsFailure(Run(ctx, env))
	if !f.Fatal || f.Code != conn.CodeAuthRejected || !strings.Contains(f.Message, "invalid_auth") || strings.Contains(f.Message, "xapp-wrong-999") {
		t.Fatalf("failure %+v", f)
	}
}

// A bootstrap answer without an address and with a non-auth error is retryable and names the source's error.
func TestBootstrapSourceErrorIsNamed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "internal_error"})
	}))
	defer srv.Close()
	env := testkit.Env(t, slackDescription(srv.URL), map[string]string{"app_token": "xapp-secret"}, nil, testkit.NewSink())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := conn.AsFailure(Run(ctx, env))
	if f.Fatal || f.Code != conn.CodeBootstrapFailed || !strings.Contains(f.Message, "internal_error") {
		t.Fatalf("failure %+v", f)
	}
}
