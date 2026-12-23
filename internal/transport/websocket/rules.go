package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/expr"
)

// effects collects what the rules of one message produced.
type effects struct {
	events       []api.Event
	acks         []ack
	reconnect    *reconnectTo
	stateChanged bool
}

type timer struct {
	spec    *desc.Timer
	every   time.Duration
	stop    chan struct{}
	pending bool
	misses  int
}

func (l *loop) actions(index int, rule desc.Rule, msg any, out *effects) error {
	for j, a := range rule.Do {
		if err := l.action(a, msg, out); err != nil {
			return fmt.Errorf("rules[%d].do[%d]: %w", index, j, err)
		}
		if out.reconnect != nil {
			return nil
		}
	}
	return nil
}

func (l *loop) action(a desc.Action, msg any, out *effects) error {
	switch {
	case a.Send != nil:
		frame, err := render(l.env, a.Send, msg)
		if err != nil {
			return err
		}
		return l.writeRaw(context.Background(), frame)
	case a.Set != nil:
		return l.set(a.Set, msg, out)
	case a.Timer != nil:
		return l.startTimer(a.Timer, msg)
	case a.StopTimer != "":
		l.stopTimer(a.StopTimer)
	case a.Emit != nil:
		return l.emit(a.Emit, msg, out)
	case a.Ack != nil:
		frame, err := render(l.env, a.Ack, msg)
		if err != nil {
			return err
		}
		out.acks = append(out.acks, ack{generation: l.generation, frame: frame})
	case a.Reconnect != nil:
		return l.reconnect(a.Reconnect, msg, out)
	}
	return nil
}

func (l *loop) set(assigns []desc.Assign, msg any, out *effects) error {
	state := l.env.State()
	for _, assign := range assigns {
		vars := l.env.Vars(msg)
		vars.State = state
		value, err := assign.Expr.Eval(vars)
		if err != nil {
			return conn.Fail(conn.CodeCELRuntime, "set.%s: %s", assign.Name, l.env.Redact(err.Error()))
		}
		state[assign.Name] = value
	}
	l.env.SetState(state)
	out.stateChanged = true
	return nil
}

func (l *loop) emit(e *desc.Emit, msg any, out *effects) error {
	pass, err := l.env.Pass(msg)
	if !pass {
		return dropped(err)
	}
	event, err := l.env.Emit(e, msg, "message")
	if err != nil {
		return dropped(err)
	}
	out.events = append(out.events, event)
	return nil
}

func (l *loop) reconnect(r *desc.Reconnect, msg any, out *effects) error {
	next := &reconnectTo{fresh: r.Mode == "fresh"}
	if r.URL != nil {
		value, err := r.URL.Eval(l.env.Vars(msg))
		text, ok := value.(string)
		if err != nil || !ok || text == "" {
			return conn.Fail(conn.CodeCELRuntime, "reconnect.url gave no address")
		}
		next.url = text
	}
	out.reconnect = next
	return nil
}

func render(env *conn.Env, s *desc.Send, msg any) ([]byte, error) {
	vars := env.Vars(msg)
	if s.Text != nil {
		text, err := s.Text.String(vars)
		if err != nil {
			return nil, conn.Fail(conn.CodeCELRuntime, "send.text: %s", env.Redact(err.Error()))
		}
		return []byte(text), nil
	}
	value, err := s.JSON.Render(vars)
	if err != nil {
		return nil, conn.Fail(conn.CodeCELRuntime, "send.json: %s", env.Redact(err.Error()))
	}
	return json.Marshal(value)
}

func (l *loop) startTimer(spec *desc.Timer, msg any) error {
	value, err := spec.EveryMs.Eval(l.env.Vars(msg))
	if err != nil {
		return conn.Fail(conn.CodeCELRuntime, "timer.everyMs: %s", l.env.Redact(err.Error()))
	}
	ms, ok := expr.AsInt(value)
	if !ok {
		return conn.Fail(conn.CodeCELRuntime, "timer.everyMs is not an integer")
	}
	if ms < desc.TimerMinMs {
		ms = desc.TimerMinMs
	}
	l.stopTimer(spec.Name)
	t := &timer{spec: spec, every: time.Duration(ms) * time.Millisecond, stop: make(chan struct{})}
	l.timers[spec.Name] = t
	go func(name string) {
		ticker := time.NewTicker(t.every)
		defer ticker.Stop()
		for {
			select {
			case <-t.stop:
				return
			case <-ticker.C:
				select {
				case l.ticks <- name:
				case <-t.stop:
					return
				}
			}
		}
	}(spec.Name)
	return nil
}

func (l *loop) stopTimer(name string) {
	if t, ok := l.timers[name]; ok {
		close(t.stop)
		delete(l.timers, name)
	}
}

func (l *loop) stopTimers() {
	for name := range l.timers {
		l.stopTimer(name)
	}
}

// expectations clears the pending reply of every timer whose expectWhen matches (heartbeat ACK).
func (l *loop) expectations(msg any) {
	for _, t := range l.timers {
		if t.spec.ExpectWhen == nil || !t.pending {
			continue
		}
		if ok, err := t.spec.ExpectWhen.Bool(l.env.Vars(msg)); err == nil && ok {
			t.pending, t.misses = false, 0
		}
	}
}

// tick sends the timer's frame; an unanswered previous send counts as a miss, and missLimit misses end the session.
func (l *loop) tick(ctx context.Context, name string) error {
	t, ok := l.timers[name]
	if !ok {
		return nil
	}
	if t.spec.ExpectWhen != nil && t.pending {
		t.misses++
		if t.misses >= t.spec.MissLimit {
			f := conn.Fail(conn.CodeHeartbeatMissed, "timer %s: %d sends without a reply", name, t.misses)
			l.env.Status.Warn(f)
			return f
		}
	}
	frame, err := render(l.env, &t.spec.Send, nil)
	if err != nil {
		l.env.Status.Warn(conn.AsFailure(err))
		return nil
	}
	if err := l.writeRaw(ctx, frame); err != nil {
		return err
	}
	t.pending = t.spec.ExpectWhen != nil
	return nil
}

// dropped ends rule handling of a message a failing rule dropped without ending the connection.
func dropped(err error) error {
	if errors.Is(err, conn.ErrDropped) {
		return nil
	}
	return err
}
