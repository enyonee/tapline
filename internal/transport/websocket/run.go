// Package websocket runs a websocket session from the description's rules: open, heartbeat, sequence, resume,
// bootstrap and ack after the API stored the event (Discord Gateway, Slack Socket Mode, Bluesky Jetstream).
package websocket

import (
	"context"
	"net/http"
	"net/url"

	"github.com/coder/websocket"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/transport/fetch"
)

// reconnectTo is a `reconnect` action: resume keeps the state and may go to another address.
type reconnectTo struct {
	fresh bool
	url   string
}

// Run holds the connection until ctx ends or a failure ends it; `reconnect` actions reconnect at once.
func Run(ctx context.Context, env *conn.Env) error {
	d := conn.NewDelivery[ack](env)
	deliveryCtx, stopDelivery := context.WithCancel(ctx)
	go d.Run(deliveryCtx)
	defer func() {
		stopDelivery()
		d.Wait()
	}()
	target := ""
	for generation := 1; ; generation++ {
		next, err := session(ctx, env, d, target, generation)
		if err != nil || next == nil {
			return err
		}
		env.Status.Reconnected()
		target = next.url
		if next.fresh {
			init, err := env.InitialState()
			if err != nil {
				return err
			}
			env.SetState(init)
			target = ""
		}
	}
}

func session(ctx context.Context, env *conn.Env, d *conn.Delivery[ack], target string, generation int) (*reconnectTo, error) {
	env.Status.Set(conn.StatusConnecting)
	spec := env.Desc.Websocket
	address, err := addressOf(ctx, env, spec, target)
	if err != nil {
		return nil, err
	}
	c, err := dial(ctx, env, spec, address)
	if err != nil {
		return nil, err
	}
	defer c.CloseNow()
	c.SetReadLimit(desc.MessageLimitBytes)
	env.Status.Set(conn.StatusConnected)
	s := newLoop(env, c, d, generation)
	env.SetSender(s.sendFromAPI)
	defer env.SetSender(nil)
	return s.run(ctx)
}

func addressOf(ctx context.Context, env *conn.Env, spec *desc.WebsocketSpec, target string) (string, error) {
	if target != "" {
		return target, nil
	}
	if spec.Bootstrap != nil {
		return bootstrap(ctx, env, spec.Bootstrap)
	}
	address, err := spec.URL.String(env.Vars(nil))
	if err != nil {
		return "", conn.Fatal(conn.CodeCELRuntime, "connect.url: %s", env.Redact(err.Error()))
	}
	return address, nil
}

func bootstrap(ctx context.Context, env *conn.Env, b *desc.Bootstrap) (string, error) {
	resp, err := fetch.Request(ctx, env, b.Request, env.Vars(nil))
	if err != nil {
		return "", err
	}
	vars := env.Vars(nil)
	vars.Resp = resp
	address, err := b.URL.Eval(vars)
	text, isText := address.(string)
	if err != nil || !isText || text == "" {
		return "", noAddress(env, resp)
	}
	return text, nil
}

// authErrors are answers of APIs that refuse a token with 200 and {"ok": false, "error": ...} (Slack).
var authErrors = map[string]bool{
	"invalid_auth": true, "not_authed": true, "token_revoked": true, "token_expired": true, "account_inactive": true,
	"not_allowed_token_type": true, "invalid_token": true, "unauthorized": true,
}

// noAddress names what the source answered instead of an address; a refused token stops reconnecting.
func noAddress(env *conn.Env, resp any) *conn.Failure {
	answer, _ := resp.(map[string]any)
	reason, _ := answer["error"].(string)
	if reason == "" {
		return conn.Fail(conn.CodeBootstrapFailed, "bootstrap.extract.url gave no address")
	}
	if len(reason) > 200 {
		reason = reason[:200]
	}
	reason = env.Redact(reason)
	if authErrors[reason] {
		return conn.Fatal(conn.CodeAuthRejected, "the bootstrap request was refused: %s; check the token in its headers", reason)
	}
	return conn.Fail(conn.CodeBootstrapFailed, "bootstrap.extract.url gave no address, the source answered error %s", reason)
}

func dial(ctx context.Context, env *conn.Env, spec *desc.WebsocketSpec, address string) (*websocket.Conn, error) {
	if err := checkAddress(env, address); err != nil {
		return nil, err
	}
	header := http.Header{}
	for name, t := range spec.Headers {
		value, err := t.String(env.Vars(nil))
		if err != nil {
			return nil, conn.Fail(conn.CodeCELRuntime, "connect.headers.%s: %s", name, env.Redact(err.Error()))
		}
		header.Set(name, value)
	}
	c, resp, err := websocket.Dial(ctx, address, &websocket.DialOptions{
		HTTPClient: env.Guard.WebsocketClient(), HTTPHeader: header, Subprotocols: spec.Subprotocols,
	})
	if err != nil {
		if resp != nil {
			if f := fetch.StatusFailure(resp); f != nil {
				return nil, f
			}
		}
		return nil, fetch.DialFailure(env, err, conn.CodeClosedBySource)
	}
	return c, nil
}

func checkAddress(env *conn.Env, address string) error {
	u, err := url.Parse(address)
	if err != nil {
		return conn.Fatal(conn.CodeNotPublic, "the websocket address is not an absolute wss address")
	}
	if err := env.Guard.CheckURL(u, "wss"); err != nil {
		return fetch.DialFailure(env, err, conn.CodeClosedBySource)
	}
	return nil
}

// sendResult turns a write outcome into the protocol's send answer.
func sendResult(err error) api.SendAnswer {
	if err == nil {
		return api.SendAnswer{Outcome: "sent"}
	}
	return api.SendAnswer{Outcome: "uncertain", Detail: "the frame may be partly written"}
}
