package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/netguard"
)

var secret = []byte("0123456789abcdef0123456789abcdef")

type runner struct{ ready bool }

func (runner) DryRun(context.Context, api.TestRequest) api.TestAnswer {
	return api.TestAnswer{OK: true, Steps: []api.TestStep{}, Sample: []api.Event{}}
}

func (runner) Send(_ context.Context, req api.SendRequest) (api.SendAnswer, error) {
	if req.Rev != 2 {
		return api.SendAnswer{}, api.ErrStaleRev
	}
	return api.SendAnswer{Outcome: "sent"}, nil
}

func (r runner) Ready() bool { return r.ready }

func call(t *testing.T, h http.Handler, path, body string, sign bool) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
	if sign {
		api.Sign(secret, api.CommandDomain, req, []byte(body), time.Now())
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestCommandsAreSignedAndAnswerByContract(t *testing.T) {
	h := (&Commands{Secret: secret, Guard: netguard.New(), Runner: runner{}, Log: slog.New(slog.DiscardHandler)}).Handler()
	valid := `{"description": {"transport": "http_poll", "request": {"method": "GET", "url": "https://93.184.216.34/x"}, "format": "feed", "everySeconds": 900}, "secretNames": []}`
	if code, _ := call(t, h, api.ValidatePath, valid, false); code != http.StatusUnauthorized {
		t.Fatalf("unsigned validate answered %d", code)
	}
	code, out := call(t, h, api.ValidatePath, valid, true)
	if code != http.StatusOK || out["ok"] != true {
		t.Fatalf("validate %d %v", code, out)
	}
	private := `{"description": {"transport": "http_poll", "request": {"method": "GET", "url": "https://10.0.0.1/x"}, "format": "feed", "everySeconds": 900}, "secretNames": []}`
	code, out = call(t, h, api.ValidatePath, private, true)
	issues, _ := out["issues"].([]any)
	if code != http.StatusOK || out["ok"] != false || len(issues) != 1 || issues[0].(map[string]any)["code"] != "url_not_public" {
		t.Fatalf("private validate %d %v", code, out)
	}
	if code, out = call(t, h, api.SendPath, `{"connection": "c1", "rev": 1, "requestId": "r1", "payload": {"text": "hi"}}`, true); code != http.StatusConflict || out["code"] != "stale_rev" {
		t.Fatalf("stale send %d %v", code, out)
	}
	if code, out = call(t, h, api.SendPath, `{"connection": "c1", "rev": 2, "requestId": "r1", "payload": {"text": "hi"}}`, true); code != http.StatusOK || out["outcome"] != "sent" {
		t.Fatalf("send %d %v", code, out)
	}
	if code, out = call(t, h, api.TestPath, `{"description": {"transport": "mqtt"}, "secrets": {}}`, true); code != http.StatusOK || out["ok"] != true {
		t.Fatalf("test %d %v", code, out)
	}
}

func TestHealthReadyMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	for _, c := range []struct {
		path  string
		ready bool
		want  int
	}{{"/healthz", false, 200}, {"/readyz", false, 503}, {"/readyz", true, 200}, {"/metrics", true, 200}} {
		rec := httptest.NewRecorder()
		Health(runner{ready: c.ready}, registry).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, c.path, nil))
		if rec.Code != c.want {
			t.Fatalf("%s ready=%v answered %d", c.path, c.ready, rec.Code)
		}
	}
}

// A captured signed command cannot be played again inside the clock window.
func TestReplayedSignedCommandRefused(t *testing.T) {
	h := (&Commands{Secret: secret, Guard: netguard.New(), Runner: runner{}, Log: slog.New(slog.DiscardHandler)}).Handler()
	body := `{"connection": "c1", "rev": 2, "requestId": "r1", "payload": {"text": "hi"}}`
	req := httptest.NewRequest(http.MethodPost, api.SendPath, bytes.NewBufferString(body))
	api.Sign(secret, api.CommandDomain, req, []byte(body), time.Now())
	play := func() int {
		again := req.Clone(context.Background())
		again.Body = io.NopCloser(bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, again)
		return rec.Code
	}
	if first, second := play(), play(); first != http.StatusOK || second != http.StatusUnauthorized {
		t.Fatalf("first %d, replay %d", first, second)
	}
}
