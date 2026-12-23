// Package server answers the API's commands (`/v1/validate`, `/v1/test`, `/v1/send`, signed with the command domain)
// and serves health, readiness and metrics on a separate port.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/netguard"
)

const bodyLimit = 2 << 20

// Runner is the supervisor as the command server sees it.
type Runner interface {
	DryRun(ctx context.Context, req api.TestRequest) api.TestAnswer
	Send(ctx context.Context, req api.SendRequest) (api.SendAnswer, error)
	Ready() bool
}

// Commands is the signed command handler.
type Commands struct {
	Secret []byte
	Guard  *netguard.Guard
	Runner Runner
	Log    *slog.Logger
	Now    func() time.Time

	replays *api.Replays
}

// Handler routes the three commands.
func (c *Commands) Handler() http.Handler {
	c.replays = api.NewReplays()
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.ValidatePath, c.signed(c.validate))
	mux.HandleFunc("POST "+api.TestPath, c.signed(c.test))
	mux.HandleFunc("POST "+api.SendPath, c.signed(c.send))
	return mux
}

type command func(w http.ResponseWriter, r *http.Request, body []byte)

func (c *Commands) signed(next command) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, bodyLimit+1))
		if err != nil || len(body) > bodyLimit {
			reply(w, http.StatusRequestEntityTooLarge, map[string]string{"code": "body_too_large"})
			return
		}
		now := time.Now
		if c.Now != nil {
			now = c.Now
		}
		if !api.Valid(c.Secret, api.CommandDomain, r, body, now()) || !c.replays.Fresh(r, now()) {
			c.Log.Warn("unsigned command refused", "event", "tapline_command_unauthorized", "path", r.URL.Path)
			reply(w, http.StatusUnauthorized, map[string]string{"code": "unauthorized"})
			return
		}
		next(w, r, body)
	}
}

func (c *Commands) validate(w http.ResponseWriter, r *http.Request, body []byte) {
	var req api.ValidateRequest
	if err := json.Unmarshal(body, &req); err != nil || len(req.Description) == 0 {
		reply(w, http.StatusBadRequest, map[string]string{"code": "bad_request"})
		return
	}
	_, issues := desc.Parse(r.Context(), req.Description, req.SecretNames, desc.Checker{Guard: c.Guard, Resolve: true})
	if issues == nil {
		issues = []desc.Issue{}
	}
	reply(w, http.StatusOK, map[string]any{"ok": len(issues) == 0, "issues": issues})
}

func (c *Commands) test(w http.ResponseWriter, r *http.Request, body []byte) {
	var req api.TestRequest
	if err := json.Unmarshal(body, &req); err != nil || len(req.Description) == 0 {
		reply(w, http.StatusBadRequest, map[string]string{"code": "bad_request"})
		return
	}
	reply(w, http.StatusOK, c.Runner.DryRun(r.Context(), req))
}

func (c *Commands) send(w http.ResponseWriter, r *http.Request, body []byte) {
	var req api.SendRequest
	if err := json.Unmarshal(body, &req); err != nil || req.Connection == "" || req.RequestID == "" {
		reply(w, http.StatusBadRequest, map[string]string{"code": "bad_request"})
		return
	}
	answer, err := c.Runner.Send(r.Context(), req)
	if errors.Is(err, api.ErrStaleRev) {
		reply(w, http.StatusConflict, map[string]string{"code": "stale_rev"})
		return
	}
	reply(w, http.StatusOK, answer)
}

// Health serves /healthz, /readyz and /metrics.
func Health(runner Runner, registry *prometheus.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !runner.Ready() {
			reply(w, http.StatusServiceUnavailable, map[string]string{"status": "desired state not read"})
			return
		}
		reply(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	return mux
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
