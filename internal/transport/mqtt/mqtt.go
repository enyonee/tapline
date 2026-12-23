// Package mqtt subscribes to broker topics; a QoS 1 message is acknowledged to the broker only after the API stored
// it, and `connection_send` publishes through the same session.
package mqtt

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"strings"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/expr"
	"github.com/enyonee/tapline/internal/transport/fetch"
)

const (
	waitTimeout = 15 * time.Second
	// dryRunListen is how long a dry run waits for retained or fresh messages after subscribing.
	dryRunListen = 3 * time.Second
)

// Run connects, subscribes and holds the session until ctx ends or the broker drops it.
func Run(ctx context.Context, env *conn.Env) error {
	spec := env.Desc.MQTT
	env.Status.Set(conn.StatusConnecting)
	options, err := clientOptions(ctx, env, spec)
	if err != nil {
		return err
	}
	lost := make(chan error, 1)
	options.SetConnectionLostHandler(func(_ paho.Client, err error) {
		select {
		case lost <- err:
		default:
		}
	})
	client := paho.NewClient(options)
	token := client.Connect()
	if !token.WaitTimeout(waitTimeout) {
		return conn.Fail(conn.CodeClosedBySource, "the broker did not answer CONNECT")
	}
	if err := token.Error(); err != nil {
		return connectFailure(env, err)
	}
	defer client.Disconnect(250)
	for _, topic := range spec.Topics {
		sub := client.Subscribe(topic.Filter, topic.QoS, handler(ctx, env, spec, func(err error) {
			select {
			case lost <- err:
			default:
			}
		}))
		if !sub.WaitTimeout(waitTimeout) || sub.Error() != nil {
			return conn.Fatal(conn.CodeClosedBySource, "the broker refused the subscription to %q", topic.Filter)
		}
	}
	env.Status.Set(conn.StatusConnected)
	env.SetSender(func(ctx context.Context, payload api.Send) api.SendAnswer { return publish(client, payload) })
	defer env.SetSender(nil)
	if env.DryRun {
		select {
		case <-ctx.Done():
		case <-time.After(dryRunListen):
		}
		return nil
	}
	select {
	case <-ctx.Done():
		return nil
	case err := <-lost:
		if f := conn.AsFailure(err); f.Fatal {
			return f
		}
		return conn.Fail(conn.CodeClosedBySource, "%s", env.Redact(err.Error()))
	}
}

func clientOptions(ctx context.Context, env *conn.Env, spec *desc.MQTTSpec) (*paho.ClientOptions, error) {
	vars := env.Vars(nil)
	address, err := spec.URL.String(vars)
	if err != nil {
		return nil, conn.Fatal(conn.CodeCELRuntime, "connect.url: %s", env.Redact(err.Error()))
	}
	u, err := url.Parse(address)
	if err != nil {
		return nil, conn.Fatal(conn.CodeNotPublic, "connect.url is not an address")
	}
	if err := env.Guard.CheckURL(u, "mqtts"); err != nil {
		return nil, fetch.DialFailure(env, err, conn.CodeClosedBySource)
	}
	scheme := "tls"
	if u.Scheme == "mqtt" {
		scheme = "tcp"
	}
	clientID := spec.ClientID
	if clientID == "" {
		clientID = "tapline-" + env.ID
	}
	options := paho.NewClientOptions().AddBroker(scheme + "://" + u.Host).SetClientID(clientID).
		SetCleanSession(false).SetAutoReconnect(false).SetOrderMatters(true).SetAutoAckDisabled(true).
		SetConnectTimeout(waitTimeout).SetKeepAlive(60 * time.Second)
	options.SetCustomOpenConnectionFn(func(uri *url.URL, _ paho.ClientOptions) (net.Conn, error) {
		raw, err := env.Guard.DialContext(ctx, "tcp", uri.Host)
		if err != nil || uri.Scheme != "tls" {
			return raw, err
		}
		tlsConn := tls.Client(raw, env.Guard.TLSConfig(uri.Hostname()))
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, err
		}
		return tlsConn, nil
	})
	if spec.Username != nil {
		username, err := spec.Username.String(vars)
		if err != nil {
			return nil, conn.Fatal(conn.CodeCELRuntime, "connect.username: %s", env.Redact(err.Error()))
		}
		options.SetUsername(username)
	}
	if spec.Password != nil {
		password, err := spec.Password.String(vars)
		if err != nil {
			return nil, conn.Fatal(conn.CodeCELRuntime, "connect.password: %s", env.Redact(err.Error()))
		}
		options.SetPassword(password)
	}
	return options, nil
}

// handler stores one message and acknowledges it afterwards; a failed store leaves it unacknowledged for redelivery.
func handler(ctx context.Context, env *conn.Env, spec *desc.MQTTSpec, stop func(error)) paho.MessageHandler {
	return func(_ paho.Client, m paho.Message) {
		if len(m.Payload()) > desc.MessageLimitBytes {
			// Never stored and never redelivered: an unacknowledged oversized message would loop forever.
			env.Status.Warn(conn.Fail(conn.CodeMessageTooLarge, "a message on %s is larger than %d bytes and was dropped", m.Topic(), desc.MessageLimitBytes))
			m.Ack()
			return
		}
		msg := messageOf(m)
		var events []api.Event
		pass, err := env.Pass(msg)
		if pass {
			var event api.Event
			if event, err = emit(env, spec, msg); err == nil {
				events = append(events, event)
			}
		}
		if err != nil && !errors.Is(err, conn.ErrDropped) {
			stop(err)
			return
		}
		if len(events) > 0 {
			if err := env.Limiter.Wait(ctx); err != nil {
				return
			}
			answer, err := env.Sink.Store(ctx, events, env.Persisted(env.State()))
			if err != nil {
				return
			}
			env.Status.Stored(answer.Stored + answer.Deferred)
		}
		m.Ack()
	}
}

func messageOf(m paho.Message) map[string]any {
	var payload any = string(m.Payload())
	if parsed, err := expr.DecodeJSON(m.Payload()); err == nil {
		payload = parsed
	}
	return map[string]any{
		"topic": m.Topic(), "payload": payload, "qos": int64(m.Qos()), "retained": m.Retained(),
		"messageId": int64(m.MessageID()),
	}
}

// emit without an emit rule gives each delivery its own id: identical readings of a sensor are separate events.
func emit(env *conn.Env, spec *desc.MQTTSpec, msg map[string]any) (api.Event, error) {
	if spec.Emit != nil {
		return env.Emit(spec.Emit, msg, "mqtt.message")
	}
	id := conn.Digest(map[string]any{"msg": msg, "at": time.Now().UnixNano()})
	return env.Event(id, "mqtt.message", msg), nil
}

func publish(client paho.Client, payload api.Send) api.SendAnswer {
	if payload.Topic == "" {
		return api.SendAnswer{Outcome: "not_sent", Detail: "payload.topic is required for mqtt"}
	}
	if !client.IsConnectionOpen() {
		return api.SendAnswer{Outcome: "not_sent", Detail: "the broker session is not connected"}
	}
	body := []byte(payload.Text)
	if payload.JSON != nil {
		body, _ = json.Marshal(payload.JSON)
	}
	token := client.Publish(payload.Topic, 1, false, body)
	if !token.WaitTimeout(waitTimeout) {
		return api.SendAnswer{Outcome: "uncertain", Detail: "the broker did not acknowledge in time"}
	}
	if token.Error() != nil {
		return api.SendAnswer{Outcome: "uncertain", Detail: "the broker connection failed during the publish"}
	}
	return api.SendAnswer{Outcome: "sent"}
}

func connectFailure(env *conn.Env, err error) error {
	text := strings.ToLower(err.Error())
	if strings.Contains(text, "not authorized") || strings.Contains(text, "bad user name or password") {
		return conn.Fatal(conn.CodeAuthRejected, "the broker refused the credentials")
	}
	return fetch.DialFailure(env, err, conn.CodeClosedBySource)
}
