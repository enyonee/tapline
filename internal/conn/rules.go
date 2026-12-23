package conn

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/enyonee/tapline/internal/expr"
)

const (
	// RuleFailureLimit is how many messages in a row a filter, condition or emit rule may fail on before the connection stops
	// with `error` `cel_runtime_error` until the description changes; a dry run stops on the first failure.
	RuleFailureLimit = 20
	// ruleReportEvery spaces the log line and the status warning of a failing rule.
	ruleReportEvery = time.Minute
	// rawPreviewBytes cuts the message shown with a rule failure.
	rawPreviewBytes = 1024
)

// ErrDropped is a message a failing rule dropped; the connection goes on with the next message.
var ErrDropped = errors.New("the message was dropped by a failing rule")

// rules counts the failures of the filter and emit rules of one connection.
type rules struct {
	streak     map[string]int
	reportedAt time.Time
	dropped    int
	firstRaw   string
}

// Pass applies the description's filter. A failing filter drops the message (false, nil) and is reported at most once
// a minute; after RuleFailureLimit failures in a row (one in a dry run) it returns a fatal failure that stops the
// connection with the error and the message it failed on.
func (e *Env) Pass(msg any) (bool, error) {
	e.rememberRaw(msg)
	if e.Desc.Filter == nil {
		return true, nil
	}
	return e.Condition("filter", e.Desc.Filter, msg)
}

// Condition evaluates a CEL condition of the description; its failure is counted and reported like a failing filter.
func (e *Env) Condition(rule string, p *expr.Program, msg any) (bool, error) {
	ok, err := p.Bool(e.Vars(msg))
	if err != nil {
		return false, e.ruleFailed(rule, err, msg)
	}
	e.ruleOK(rule)
	return ok, nil
}

// RawMessage is the first message a dry run saw, as rules see it (`msg`), cut to 1 KiB; empty outside a dry run.
func (e *Env) RawMessage() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.rules.firstRaw
}

func (e *Env) rememberRaw(msg any) {
	if !e.DryRun {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.rules.firstRaw == "" {
		e.rules.firstRaw = Preview(msg)
	}
}

func (e *Env) ruleOK(rule string) {
	e.mu.Lock()
	if e.rules.streak != nil {
		e.rules.streak[rule] = 0
	}
	e.mu.Unlock()
}

// ruleFailed counts a failure of a rule: ErrDropped below the limit, a fatal failure at it.
func (e *Env) ruleFailed(rule string, err error, msg any) error {
	text := e.Redact(err.Error())
	e.mu.Lock()
	if e.rules.streak == nil {
		e.rules.streak = map[string]int{}
	}
	e.rules.streak[rule]++
	streak := e.rules.streak[rule]
	e.rules.dropped++
	now := time.Now()
	report := e.rules.reportedAt.IsZero() || now.Sub(e.rules.reportedAt) >= ruleReportEvery
	dropped := e.rules.dropped
	if report {
		e.rules.reportedAt, e.rules.dropped = now, 0
	}
	e.mu.Unlock()
	if e.DryRun || streak >= RuleFailureLimit {
		e.Log.Warn("rule failed, connection stopped", "event", "tapline_rule_stopped", "rule", rule, "in_a_row", streak, "error", text)
		f := Fatal(CodeCELRuntime, "%s failed on %d messages in a row, the connection is stopped until the description changes: %s; msg: %s",
			rule, streak, text, e.Redact(Preview(msg)))
		if e.DryRun {
			f = Fatal(CodeCELRuntime, "%s failed: %s; msg: %s", rule, text, e.Redact(Preview(msg)))
		}
		e.Status.Warn(f)
		return f
	}
	if report {
		e.Log.Warn("rule failed", "event", "tapline_rule_failed", "rule", rule, "dropped", dropped, "error", text)
		e.Status.Warn(Fail(CodeCELRuntime, "%s failed, the message is dropped (%d in a row; the connection stops at %d): %s",
			rule, streak, RuleFailureLimit, text))
	}
	return ErrDropped
}

// Preview is the JSON of a value cut to 1 KiB.
func Preview(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	if len(raw) > rawPreviewBytes {
		return string(raw[:rawPreviewBytes]) + "…"
	}
	return string(raw)
}
