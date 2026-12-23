package websocket

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/testkit"
)

// gateway is a Discord-like Gateway: Hello, heartbeat ACK, Identify → READY, events with s, op7 → Resume.
type gateway struct {
	t          *testing.T
	srv        *httptest.Server
	mu         sync.Mutex
	heartbeats []any
	identifies int
	resumes    []map[string]any
	paths      []string
	token      string
}

func newGateway(t *testing.T) *gateway {
	g := &gateway{t: t, token: "bot-token-123"}
	g.srv = httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(g.srv.Close)
	return g
}

func (g *gateway) url() string { return "ws" + strings.TrimPrefix(g.srv.URL, "http") }

func (g *gateway) serve(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()
	g.mu.Lock()
	g.paths = append(g.paths, r.URL.Path)
	g.mu.Unlock()
	ctx := r.Context()
	send := func(v any) { raw, _ := json.Marshal(v); _ = c.Write(ctx, websocket.MessageText, raw) }
	send(map[string]any{"op": 10, "d": map[string]any{"heartbeat_interval": 1000}})
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return
		}
		var msg map[string]any
		_ = json.Unmarshal(data, &msg)
		switch msg["op"] {
		case 1.0:
			g.mu.Lock()
			g.heartbeats = append(g.heartbeats, msg["d"])
			first := len(g.heartbeats) == 1
			g.mu.Unlock()
			send(map[string]any{"op": 11})
			if first {
				send(map[string]any{"op": 7, "d": nil})
			}
		case 2.0:
			d := msg["d"].(map[string]any)
			if d["token"] != g.token {
				_ = c.Close(4004, "Authentication failed.")
				return
			}
			g.mu.Lock()
			g.identifies++
			g.mu.Unlock()
			send(map[string]any{"op": 0, "t": "READY", "s": 1, "d": map[string]any{"session_id": "sess-1", "resume_gateway_url": g.url() + "/resume"}})
			send(map[string]any{"op": 0, "t": "MESSAGE_CREATE", "s": 2, "d": map[string]any{"id": "m1", "content": "hi"}})
			send(map[string]any{"op": 0, "t": "MESSAGE_CREATE", "s": 3, "d": map[string]any{"id": "m2", "content": "there"}})
		case 6.0:
			g.mu.Lock()
			g.resumes = append(g.resumes, msg["d"].(map[string]any))
			g.mu.Unlock()
			send(map[string]any{"op": 0, "t": "RESUMED", "s": 4, "d": map[string]any{}})
			send(map[string]any{"op": 0, "t": "MESSAGE_CREATE", "s": 5, "d": map[string]any{"id": "m3", "content": "again"}})
		}
	}
}

func discordDescription(url string) string {
	return `{
  "transport": "websocket",
  "connect": {"url": "` + url + `/gateway"},
  "state": {"persist": ["seq", "session_id", "resume_url"], "init": {"seq": null}},
  "rules": [
    {"when": "has(msg.s) && msg.s != null", "do": [{"set": {"seq": "msg.s"}}]},
    {"when": "msg.op == 10", "do": [
      {"timer": {"name": "hb", "everyMs": "msg.d.heartbeat_interval", "send": {"json": {"op": 1, "d": "${state.seq}"}}, "expectWhen": "msg.op == 11", "missLimit": 1}},
      {"send": {"json": "${has(state.session_id) && state.session_id != null ? {'op': 6, 'd': {'token': secret.token, 'session_id': state.session_id, 'seq': state.seq}} : {'op': 2, 'd': {'token': secret.token, 'intents': 33281}}}"}}
    ]},
    {"when": "msg.op == 0 && msg.t == 'READY'", "do": [{"set": {"session_id": "msg.d.session_id", "resume_url": "msg.d.resume_gateway_url"}}]},
    {"when": "msg.op == 0 && msg.t in ['MESSAGE_CREATE']", "do": [{"emit": {"eventId": "msg.t + ':' + msg.d.id", "type": "msg.t"}}]},
    {"when": "msg.op == 7", "do": [{"reconnect": {"mode": "resume", "url": "state.resume_url"}}]},
    {"when": "msg.op == 9", "do": [{"reconnect": {"mode": "fresh"}}]}
  ]
}`
}

// Heartbeat at the Hello interval with the last seq, Identify, then Resume after op7 with the same session
// and seq; every event is stored once.
func TestDiscordGatewayHeartbeatIdentifyResume(t *testing.T) {
	g := newGateway(t)
	sink := testkit.NewSink()
	env := testkit.Env(t, discordDescription(g.url()), map[string]string{"token": g.token}, nil, sink)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, env) }()
	testkit.Eventually(t, 6*time.Second, "three events", func() bool { return len(sink.IDs()) == 3 })
	cancel()
	<-done

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.identifies != 1 {
		t.Fatalf("identifies %d, want 1", g.identifies)
	}
	if len(g.heartbeats) == 0 || g.heartbeats[0] != 3.0 {
		t.Fatalf("heartbeats %v, want the first with seq 3", g.heartbeats)
	}
	if len(g.resumes) != 1 || g.resumes[0]["session_id"] != "sess-1" || g.resumes[0]["seq"] != 3.0 || g.resumes[0]["token"] != g.token {
		t.Fatalf("resume %v", g.resumes)
	}
	if len(g.paths) != 2 || g.paths[1] != "/resume" {
		t.Fatalf("paths %v, want the resume to go to resume_gateway_url", g.paths)
	}
	want := []string{"MESSAGE_CREATE:m1", "MESSAGE_CREATE:m2", "MESSAGE_CREATE:m3"}
	if got := sink.IDs(); strings.Join(got, ",") != strings.Join(want, ",") || sink.Dups != 0 {
		t.Fatalf("events %v dups %d", got, sink.Dups)
	}
	if env.State()["seq"] != int64(5) {
		t.Fatalf("state %v", env.State())
	}
	for _, e := range sink.Events {
		if strings.Contains(string(mustJSON(e)), g.token) {
			t.Fatal("the token reached an event")
		}
	}
}

// Close code 4004 is `auth_rejected` and stops reconnecting; the status text has no token.
func TestDiscordAuthRejectedIsFatal(t *testing.T) {
	g := newGateway(t)
	env := testkit.Env(t, discordDescription(g.url()), map[string]string{"token": "wrong-token-999"}, nil, testkit.NewSink())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := Run(ctx, env)
	f := conn.AsFailure(err)
	if !f.Fatal || f.Code != conn.CodeAuthRejected || strings.Contains(f.Message, "wrong-token-999") {
		t.Fatalf("failure %+v", f)
	}
}

// A heartbeat without ACK ends the session with `heartbeat_missed`.
func TestHeartbeatMissedReconnects(t *testing.T) {
	var mu sync.Mutex
	connects := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		mu.Lock()
		connects++
		mu.Unlock()
		_ = c.Write(r.Context(), websocket.MessageText, []byte(`{"op":10,"d":{"heartbeat_interval":1000}}`))
		for {
			if _, _, err := c.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	env := testkit.Env(t, discordDescription("ws"+strings.TrimPrefix(srv.URL, "http")), map[string]string{"token": "t0k3n"}, nil, testkit.NewSink())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, env) }()
	testkit.Eventually(t, 6*time.Second, "a reconnect after a missed heartbeat", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return connects >= 2
	})
	cancel()
	<-done
	s, _ := env.Status.Snapshot(false)
	if s.LastError == nil || s.LastError.Code != conn.CodeHeartbeatMissed || s.ReconnectsLastHour < 1 {
		t.Fatalf("status %+v", s)
	}
}

func mustJSON(v any) []byte {
	raw, _ := json.Marshal(v)
	return raw
}

// A condition that fails on a missing key (`msg.d.author.bot` of a person's message) drops the message visibly: the
// status names it in lastError, as a failing emit does, instead of a silent zero of events.
func TestFailingConditionIsInLastError(t *testing.T) {
	human := "msg.op == 0 && msg.t in ['MESSAGE_CREATE'] && msg.d.author.bot == false"
	cases := map[string]string{
		"filter":        strings.Replace(discordDescription("URL"), `"rules": [`, `"filter": "msg.d.author.bot == false", "rules": [`, 1),
		"rules[3].when": strings.Replace(discordDescription("URL"), "msg.op == 0 && msg.t in ['MESSAGE_CREATE']", human, 1),
	}
	for rule, description := range cases {
		t.Run(rule, func(t *testing.T) {
			g := newGateway(t)
			sink := testkit.NewSink()
			env := testkit.Env(t, strings.Replace(description, "URL", g.url(), 1), map[string]string{"token": g.token}, nil, sink)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- Run(ctx, env) }()
			testkit.Eventually(t, 5*time.Second, "the failing condition in lastError", func() bool {
				s, _ := env.Status.Snapshot(false)
				return s.LastError != nil && s.LastError.Code == conn.CodeCELRuntime && strings.Contains(s.LastError.Message, rule) &&
					strings.Contains(s.LastError.Message, "no such key")
			})
			cancel()
			<-done
			if ids := sink.IDs(); len(ids) != 0 {
				t.Fatalf("stored %v", ids)
			}
		})
	}
}
