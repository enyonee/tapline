package mqtt

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/testkit"
)

func broker(t *testing.T) (*mochi.Server, int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	srv := mochi.New(&mochi.Options{InlineClient: true})
	ledger := &auth.Ledger{Auth: auth.AuthRules{{Username: "home", Password: "broker-pass-1", Allow: true}}}
	if err := srv.AddHook(new(auth.Hook), &auth.Options{Ledger: ledger}); err != nil {
		t.Fatal(err)
	}
	if err := srv.AddListener(listeners.NewTCP(listeners.Config{ID: "t", Address: fmt.Sprintf("127.0.0.1:%d", port)})); err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() { _ = srv.Close() })
	return srv, port
}

func description(port int) string {
	return fmt.Sprintf(`{"transport": "mqtt", "connect": {"url": "mqtt://127.0.0.1:%d", "username": "${secret.user}", "password": "${secret.password}"},
	  "topics": [{"filter": "home/+/state", "qos": 1}], "filter": "msg.payload.power != 'ignored'"}`, port)
}

func start(env *conn.Env) func() error {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, env) }()
	return func() error { cancel(); return <-done }
}

// A broker message on a subscribed topic is an event; connection_send publishes once.
func TestMQTTSubscribeAndPublish(t *testing.T) {
	srv, port := broker(t)
	var mu sync.Mutex
	var published []string
	if err := srv.Subscribe("agent/out", 1, func(_ *mochi.Client, _ packets.Subscription, pk packets.Packet) {
		mu.Lock()
		published = append(published, string(pk.Payload))
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}
	sink := testkit.NewSink()
	env := testkit.Env(t, description(port), map[string]string{"user": "home", "password": "broker-pass-1"}, nil, sink)
	stop := start(env)
	testkit.Eventually(t, 5*time.Second, "the session", func() bool { return env.Sender() != nil })
	_ = srv.Publish("home/kitchen/state", []byte(`{"power": "on"}`), false, 1)
	_ = srv.Publish("home/hall/state", []byte(`{"power": "ignored"}`), false, 1)
	_ = srv.Publish("other/topic", []byte(`x`), false, 1)
	testkit.Eventually(t, 5*time.Second, "the event", func() bool { return len(sink.IDs()) == 1 })
	answer := env.Sender()(context.Background(), api.Send{Topic: "agent/out", JSON: map[string]any{"light": "off"}})
	testkit.Eventually(t, 5*time.Second, "the publish", func() bool { mu.Lock(); defer mu.Unlock(); return len(published) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	e := sink.Events[0]
	if e.Type != "mqtt.message" || e.Data["topic"] != "home/kitchen/state" || fmt.Sprint(e.Data["payload"]) != "map[power:on]" {
		t.Fatalf("event %+v", e)
	}
	if answer.Outcome != "sent" || published[0] != `{"light":"off"}` {
		t.Fatalf("send %+v published %v", answer, published)
	}
	if missing := env.Sender(); missing != nil {
		t.Fatal("the sender must be gone with the session")
	}
}

// Refused credentials are `auth_rejected` and stop reconnecting.
func TestMQTTAuthRejected(t *testing.T) {
	_, port := broker(t)
	env := testkit.Env(t, description(port), map[string]string{"user": "home", "password": "wrong-pass-2"}, nil, testkit.NewSink())
	f := conn.AsFailure(Run(context.Background(), env))
	if !f.Fatal || f.Code != conn.CodeAuthRejected || strings.Contains(f.Message, "wrong-pass-2") {
		t.Fatalf("failure %+v", f)
	}
}

// A message above the event limit is dropped and acknowledged (never redelivered in a loop), the
// status carries message_too_large and the next message still flows.
func TestMQTTOversizedMessageDroppedWithStatus(t *testing.T) {
	srv, port := broker(t)
	sink := testkit.NewSink()
	env := testkit.Env(t, description(port), map[string]string{"user": "home", "password": "broker-pass-1"}, nil, sink)
	stop := start(env)
	testkit.Eventually(t, 5*time.Second, "the session", func() bool { return env.Sender() != nil })
	big := []byte(`{"power": "` + strings.Repeat("x", desc.MessageLimitBytes+10) + `"}`)
	_ = srv.Publish("home/kitchen/state", big, false, 1)
	_ = srv.Publish("home/hall/state", []byte(`{"power": "on"}`), false, 1)
	testkit.Eventually(t, 5*time.Second, "the small event", func() bool { return len(sink.IDs()) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	status, _ := env.Status.Snapshot(false)
	if status.LastError == nil || status.LastError.Code != conn.CodeMessageTooLarge {
		t.Fatalf("status %+v", status)
	}
	if got := sink.Events[0].Data["topic"]; got != "home/hall/state" {
		t.Fatalf("event %v", got)
	}
}
