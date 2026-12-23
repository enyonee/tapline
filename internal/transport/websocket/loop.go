package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/expr"
)

const (
	writeTimeout  = 10 * time.Second
	stateInterval = 5 * time.Second
)

type incoming struct {
	data []byte
	err  error
}

// ack is a frame to send once the API stored the events of the message it acknowledges, in the session that read it.
type ack struct {
	generation int
	frame      []byte
}

type sendRequest struct {
	payload api.Send
	reply   chan api.SendAnswer
}

// loop is one connected session: every read, timer tick, ack and send is handled in this goroutine, so rules see a
// consistent state and frames never interleave.
type loop struct {
	env        *conn.Env
	c          *websocket.Conn
	d          *conn.Delivery[ack]
	generation int
	timers     map[string]*timer
	ticks      chan string
	sends      chan sendRequest
	readAfter  time.Time
	stateDirty bool
}

func newLoop(env *conn.Env, c *websocket.Conn, d *conn.Delivery[ack], generation int) *loop {
	return &loop{
		env: env, c: c, d: d, generation: generation, timers: map[string]*timer{},
		ticks: make(chan string, 16), sends: make(chan sendRequest),
	}
}

func (l *loop) run(ctx context.Context) (*reconnectTo, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer l.stopTimers()
	reads := make(chan incoming)
	go l.read(ctx, reads)
	flush := time.NewTicker(stateInterval)
	defer flush.Stop()
	for {
		var readable chan incoming
		var wait <-chan time.Time
		if l.d.Full() {
			l.env.Status.Warn(conn.Fail(conn.CodeBufferFull, "the API has not taken %d events yet; reading paused", conn.QueueLimit))
			wait = time.After(time.Second)
		} else if delay := time.Until(l.readAfter); delay > 0 {
			wait = time.After(delay)
		} else {
			readable = reads
		}
		select {
		case <-ctx.Done():
			return nil, nil
		case <-wait:
		case in := <-readable:
			if in.err != nil {
				return nil, closeFailure(l.env, in.err)
			}
			if next, err := l.message(in.data); next != nil || err != nil {
				return next, err
			}
		case name := <-l.ticks:
			if err := l.tick(ctx, name); err != nil {
				return &reconnectTo{}, nil
			}
		case acks := <-l.d.Acked:
			if err := l.writeAcks(ctx, acks); err != nil {
				return nil, closeFailure(l.env, err)
			}
		case req := <-l.sends:
			req.reply <- sendResult(l.write(ctx, req.payload))
		case err := <-l.d.Failed:
			return nil, err
		case <-flush.C:
			l.flushState()
		}
	}
}

func (l *loop) read(ctx context.Context, out chan<- incoming) {
	for {
		_, data, err := l.c.Read(ctx)
		select {
		case out <- incoming{data: data, err: err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

// message runs the rules for one incoming frame and queues what it produced.
func (l *loop) message(data []byte) (*reconnectTo, error) {
	msg, err := expr.DecodeJSON(data)
	if err != nil {
		msg = string(data)
	}
	l.expectations(msg)
	out := &effects{}
	for i, rule := range l.env.Desc.Websocket.Rules {
		match, err := l.env.Condition(fmt.Sprintf("rules[%d].when", i), rule.When, msg)
		if err := dropped(err); err != nil {
			return nil, conn.AsFailure(err)
		}
		if !match {
			continue
		}
		if err := l.actions(i, rule, msg, out); err != nil {
			if f := conn.AsFailure(err); f.Fatal {
				return nil, f
			}
			l.env.Status.Warn(conn.AsFailure(err))
			l.env.Log.Warn("rule failed", "event", "tapline_rule_failed", "rule", i, "error", l.env.Redact(err.Error()))
		}
		if out.reconnect != nil {
			break
		}
	}
	l.queue(out)
	if out.reconnect != nil {
		if out.reconnect.fresh {
			l.d.Push(conn.Item[ack]{StateOnly: true, State: l.env.Persisted(l.initialOrEmpty())})
		}
		return out.reconnect, nil
	}
	return nil, nil
}

func (l *loop) initialOrEmpty() map[string]any {
	init, err := l.env.InitialState()
	if err != nil {
		return map[string]any{}
	}
	return init
}

func (l *loop) queue(out *effects) {
	if len(out.events) == 0 && len(out.acks) == 0 {
		if out.stateChanged {
			l.stateDirty = true
		}
		return
	}
	l.d.Push(conn.Item[ack]{Events: out.events, State: l.env.Persisted(l.env.State()), Acks: out.acks})
	l.stateDirty = false
	if n := len(out.events); n > 0 {
		if r := l.env.Limiter.ReserveN(time.Now(), n); r.OK() {
			l.readAfter = time.Now().Add(r.Delay())
		}
	}
}

func (l *loop) flushState() {
	if l.stateDirty && !l.env.DryRun {
		l.d.Push(conn.Item[ack]{StateOnly: true, State: l.env.Persisted(l.env.State())})
		l.stateDirty = false
	}
}

func (l *loop) writeAcks(ctx context.Context, acks []ack) error {
	for _, a := range acks {
		if a.generation != l.generation {
			continue
		}
		if err := l.writeRaw(ctx, a.frame); err != nil {
			return err
		}
	}
	return nil
}

func (l *loop) write(ctx context.Context, payload api.Send) error {
	if payload.JSON != nil {
		raw, err := json.Marshal(payload.JSON)
		if err != nil {
			return err
		}
		return l.writeRaw(ctx, raw)
	}
	return l.writeRaw(ctx, []byte(payload.Text))
}

func (l *loop) writeRaw(ctx context.Context, frame []byte) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return l.c.Write(ctx, websocket.MessageText, frame)
}

// sendFromAPI is `connection_send` for this session; it runs inside the loop.
func (l *loop) sendFromAPI(ctx context.Context, payload api.Send) api.SendAnswer {
	reply := make(chan api.SendAnswer, 1)
	select {
	case l.sends <- sendRequest{payload: payload, reply: reply}:
	case <-ctx.Done():
		return api.SendAnswer{Outcome: "not_sent", Detail: "the session is busy or closed"}
	case <-time.After(writeTimeout):
		return api.SendAnswer{Outcome: "not_sent", Detail: "the session is busy or closed"}
	}
	select {
	case answer := <-reply:
		return answer
	case <-time.After(2 * writeTimeout):
		return api.SendAnswer{Outcome: "uncertain", Detail: "no answer from the session"}
	}
}

// authCloseCodes stop reconnecting: policy violation and the common "authentication failed" codes (Discord 4004).
var authCloseCodes = map[websocket.StatusCode]bool{1008: true, 4001: true, 4003: true, 4004: true}

func closeFailure(env *conn.Env, err error) error {
	if errors.Is(err, context.Canceled) {
		return nil
	}
	code := websocket.CloseStatus(err)
	if authCloseCodes[code] {
		return conn.Fatal(conn.CodeAuthRejected, "the source closed the connection with code %d", code)
	}
	text := env.Redact(err.Error())
	if strings.Contains(text, "read limited") {
		return conn.Fail(conn.CodeMessageTooLarge, "a message is larger than %d bytes", desc.MessageLimitBytes)
	}
	if code != -1 {
		return conn.Fail(conn.CodeClosedBySource, "the source closed the connection with code %d", code)
	}
	return conn.Fail(conn.CodeClosedBySource, "%s", text)
}
