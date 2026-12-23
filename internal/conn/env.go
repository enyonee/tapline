package conn

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/expr"
	"github.com/enyonee/tapline/internal/netguard"
)

// SendFunc sends a frame through a held session (`connection_send`).
type SendFunc func(ctx context.Context, payload api.Send) api.SendAnswer

// Env is one live connection as a transport sees it.
type Env struct {
	ID       string
	TenantID string
	Rev      int64
	Desc     *desc.Description
	Secrets  map[string]string
	Guard    *netguard.Guard
	Sink     Sink
	Status   *Tracker
	Log      *slog.Logger
	Limiter  *rate.Limiter
	// CreatedAt is when the owner created the connection; zero from an API that does not send it.
	CreatedAt time.Time
	// DryRun is a `test_connection`: no state is saved and the transport stops after the first events.
	DryRun bool

	mu     sync.Mutex
	state  map[string]any
	sender SendFunc
	rules  rules
}

// Init sets the initial state: the stored one or the description's `init`.
func (e *Env) Init(stored map[string]any) error {
	if e.Limiter == nil {
		e.Limiter = rate.NewLimiter(rate.Limit(float64(desc.EventsPerMinute)/60), desc.EventsPerMinute)
	}
	if e.Log == nil {
		e.Log = slog.Default()
	}
	if len(stored) > 0 {
		e.SetState(stored)
		return nil
	}
	init, err := e.InitialState()
	e.SetState(init)
	return err
}

// InitialState renders `state.init`.
func (e *Env) InitialState() (map[string]any, error) {
	out := map[string]any{}
	if e.Desc.State.Init == nil {
		return out, nil
	}
	rendered, err := e.Desc.State.Init.Render(expr.Vars{Secret: e.Secrets})
	if err != nil {
		return out, Fail(CodeCELRuntime, "state.init: %s", e.Redact(err.Error()))
	}
	if m, ok := rendered.(map[string]any); ok {
		out = m
	}
	return out, nil
}

// State is a copy of the current state.
func (e *Env) State() map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	return clone(e.state)
}

// SetState replaces the state.
func (e *Env) SetState(state map[string]any) {
	e.mu.Lock()
	e.state = clone(state)
	e.mu.Unlock()
}

// Persisted keeps the names the description persists and the listener's own `$` cursors.
func (e *Env) Persisted(state map[string]any) map[string]any {
	out := map[string]any{}
	for name, value := range state {
		if strings.HasPrefix(name, "$") || contains(e.Desc.State.Persist, name) {
			out[name] = value
		}
	}
	return out
}

// Vars are the expression variables for a message.
func (e *Env) Vars(msg any) expr.Vars {
	return expr.Vars{Msg: msg, State: e.State(), Secret: e.Secrets, Now: time.Now().UTC()}
}

// Event builds a CloudEvent of this connection; a non-object message is wrapped as {"value": ...}.
func (e *Env) Event(id, typ string, msg any) api.Event {
	data, ok := msg.(map[string]any)
	if !ok {
		data = map[string]any{"value": msg}
	}
	return api.Event{
		SpecVersion: "1.0", ID: id, Source: "listener/" + e.ID, Type: typ,
		Time: time.Now().UTC().Format(time.RFC3339Nano), DataContentType: "application/json", Data: data,
	}
}

// Emit evaluates the id and type of a message; without an emit rule the id is the SHA-256 of the message. A failing
// rule returns ErrDropped, or a fatal failure after RuleFailureLimit messages in a row, as Pass does.
func (e *Env) Emit(emit *desc.Emit, msg any, defaultType string) (api.Event, error) {
	if emit == nil {
		return e.Event(Digest(msg), defaultType, msg), nil
	}
	vars := e.Vars(msg)
	id, err := emit.EventID.Eval(vars)
	if err != nil {
		return api.Event{}, e.ruleFailed("emit.eventId", err, msg)
	}
	typ, err := emit.Type.Eval(vars)
	if err != nil {
		return api.Event{}, e.ruleFailed("emit.type", err, msg)
	}
	if id == nil || fmt.Sprint(id) == "" {
		return api.Event{}, e.ruleFailed("emit.eventId", fmt.Errorf("the id is empty"), msg)
	}
	e.ruleOK("emit.eventId")
	e.ruleOK("emit.type")
	return e.Event(fmt.Sprint(id), fmt.Sprint(typ), msg), nil
}

// Digest is the SHA-256 of a value's canonical JSON.
func Digest(v any) string {
	raw, _ := json.Marshal(v)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// SetSender registers the session's send; nil removes it.
func (e *Env) SetSender(send SendFunc) {
	e.mu.Lock()
	e.sender = send
	e.mu.Unlock()
}

// Sender is the current send, nil when no session is up.
func (e *Env) Sender() SendFunc {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sender
}

var urlPattern = regexp.MustCompile(`[a-z][a-z0-9+.-]*://[^\s"']+`)

// Redact removes secret values and the query and credentials of addresses from a text meant for logs and statuses.
func (e *Env) Redact(text string) string {
	values := make([]string, 0, len(e.Secrets))
	for _, v := range e.Secrets {
		if len(v) >= 4 {
			values = append(values, v)
		}
	}
	sort.Slice(values, func(i, j int) bool { return len(values[i]) > len(values[j]) })
	for _, v := range values {
		text = strings.ReplaceAll(text, v, "[secret]")
		text = strings.ReplaceAll(text, url.QueryEscape(v), "[secret]")
	}
	return urlPattern.ReplaceAllStringFunc(text, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil {
			return "[address]"
		}
		return u.Scheme + "://" + u.Host + "/…"
	})
}

func clone(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}
