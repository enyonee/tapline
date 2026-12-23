package desc

import (
	"context"
	"encoding/json"
	"net/netip"
	"strings"
	"testing"

	"github.com/enyonee/tapline/internal/netguard"
)

const discord = `{
  "transport": "websocket",
  "connect": {"url": "wss://gateway.discord.gg/?v=10&encoding=json"},
  "state": {"persist": ["seq", "session_id", "resume_url"], "init": {"seq": null}},
  "rules": [
    {"when": "has(msg.s) && msg.s != null", "do": [{"set": {"seq": "msg.s"}}]},
    {"when": "msg.op == 10", "do": [
      {"timer": {"name": "hb", "everyMs": "msg.d.heartbeat_interval", "send": {"json": {"op": 1, "d": "${state.seq}"}}, "expectWhen": "msg.op == 11", "missLimit": 1}},
      {"send": {"json": "${has(state.session_id) && state.session_id != null ? {'op': 6, 'd': {'token': secret.token, 'session_id': state.session_id, 'seq': state.seq}} : {'op': 2, 'd': {'token': secret.token, 'intents': 33281}}}"}}
    ]},
    {"when": "msg.op == 0 && msg.t == 'READY'", "do": [{"set": {"session_id": "msg.d.session_id", "resume_url": "msg.d.resume_gateway_url"}}]},
    {"when": "msg.op == 0 && msg.t in ['MESSAGE_CREATE']", "do": [{"emit": {"eventId": "msg.t + ':' + msg.d.id", "type": "msg.t"}}]},
    {"when": "msg.op == 7", "do": [{"reconnect": {"mode": "resume", "url": "state.resume_url + '?v=10&encoding=json'"}}]}
  ]
}`

func checker() Checker {
	return Checker{Guard: netguard.New(netguard.WithLookup(func(_ context.Context, host string) ([]netip.Addr, error) {
		if host == "rebind.example.com" {
			return []netip.Addr{netip.MustParseAddr("192.168.0.10")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("93.184.215.14")}, nil
	})), Resolve: true}
}

func parse(t *testing.T, raw string, secrets ...string) (*Description, []Issue) {
	t.Helper()
	return Parse(context.Background(), json.RawMessage(raw), secrets, checker())
}

func hasIssue(issues []Issue, field, code string) bool {
	for _, i := range issues {
		if i.Field == field && i.Code == code {
			return true
		}
	}
	return false
}

func TestDiscordDescriptionCompiles(t *testing.T) {
	d, issues := parse(t, discord, "token")
	if len(issues) > 0 {
		t.Fatalf("issues: %+v", issues)
	}
	if d.Websocket == nil || len(d.Websocket.Rules) != 5 || d.Websocket.Rules[1].Do[0].Timer.MissLimit != 1 {
		t.Fatalf("compiled form: %+v", d.Websocket)
	}
}

// Each mistake is named by its field, code and expectation.
func TestIssuesNameFieldAndCode(t *testing.T) {
	cases := []struct {
		name, raw, field, code string
		secrets                []string
	}{
		{"unknown field", `{"transport": "sse", "connect": {"url": "https://example.com/s", "headrs": {}}, "emit": {"eventId": "msg.id", "type": "'x'"}}`,
			"listener.connect.headrs", "unknown_field", nil},
		{"cel error", `{"transport": "sse", "connect": {"url": "https://example.com/s"}, "emit": {"eventId": "msg.id +", "type": "'x'"}}`,
			"listener.emit.eventId", "cel_compile_error", nil},
		{"undeclared secret", `{"transport": "sse", "connect": {"url": "https://example.com/s", "headers": {"Authorization": "Bearer ${secret.x}"}}, "emit": {"eventId": "msg.id", "type": "'x'"}}`,
			"listener.connect.headers.Authorization", "unknown_reference", []string{"token"}},
		{"poll too often", `{"transport": "http_poll", "request": {"method": "GET", "url": "https://example.com/api"}, "format": "json", "everySeconds": 30}`,
			"listener.everySeconds", "interval_too_small", nil},
		{"feed too often", `{"transport": "http_poll", "request": {"method": "GET", "url": "https://example.com/rss"}, "format": "feed", "everySeconds": 300}`,
			"listener.everySeconds", "interval_too_small", nil},
		{"timer too often", `{"transport": "websocket", "connect": {"url": "wss://example.com/"}, "rules": [{"when": "true", "do": [{"timer": {"name": "hb", "everyMs": 200, "send": {"text": "ping"}}}]}]}`,
			"listener.rules[0].do[0].timer.everyMs", "interval_too_small", nil},
		{"secret in emit", `{"transport": "sse", "connect": {"url": "https://example.com/s"}, "emit": {"eventId": "secret.token", "type": "'x'"}}`,
			"listener.emit.eventId", "secret_not_allowed", []string{"token"}},
		{"secret in set (poll)", `{"transport": "http_poll", "request": {"method": "GET", "url": "https://example.com/api"}, "format": "json", "everySeconds": 60, "set": {"leak": "secret.token"}}`,
			"listener.set.leak", "secret_not_allowed", []string{"token"}},
		{"secret in set (websocket rule)", `{"transport": "websocket", "connect": {"url": "wss://example.com/"}, "rules": [{"when": "true", "do": [{"set": {"leak": "secret.token"}}]}]}`,
			"listener.rules[0].do[0].set.leak", "secret_not_allowed", []string{"token"}},
		{"two actions in one", `{"transport": "websocket", "connect": {"url": "wss://example.com/"}, "rules": [{"when": "true", "do": [{"send": {"text": "a"}, "stopTimer": "hb"}]}]}`,
			"listener.rules[0].do[0]", "value_not_allowed", nil},
		{"reserved state name", `{"transport": "http_poll", "request": {"method": "GET", "url": "https://example.com/api"}, "format": "json", "everySeconds": 60, "set": {"$last_uid": "1"}}`,
			"listener.set.$last_uid", "value_not_allowed", nil},
		{"unknown transport", `{"transport": "telnet"}`, "listener.transport", "value_not_allowed", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, issues := parse(t, tc.raw, tc.secrets...)
			if !hasIssue(issues, tc.field, tc.code) {
				t.Fatalf("want %s %s, got %+v", tc.field, tc.code, issues)
			}
			for _, i := range issues {
				if i.Expected == "" {
					t.Errorf("issue without expectation: %+v", i)
				}
			}
		})
	}
}

func TestCelErrorCarriesPosition(t *testing.T) {
	_, issues := parse(t, `{"transport": "sse", "connect": {"url": "https://example.com/s"}, "emit": {"eventId": "msg.id", "type": "msg.type ==== 1"}}`)
	if len(issues) != 1 || issues[0].Position < 9 || issues[0].Position > 12 {
		t.Fatalf("issues: %+v", issues)
	}
	_, issues = parse(t, `{"transport": "sse", "connect": {"url": "https://example.com/${msg..x}"}, "emit": {"eventId": "msg.id", "type": "'t'"}}`)
	if len(issues) != 1 || issues[0].Code != "cel_compile_error" || issues[0].Position < 22 {
		t.Fatalf("template issues: %+v", issues)
	}
}

// IMAP port 143 is open only with the mandatory STARTTLS upgrade.
func TestIMAPPort143NeedsStartTLS(t *testing.T) {
	imap := func(tls string) string {
		return `{"transport": "imap", "connect": {"host": "imap.example.com", "port": 143, "tls": "` + tls + `", "username": "u", "password": "p", "mailbox": "INBOX"}}`
	}
	_, issues := parse(t, imap("implicit"))
	if !hasIssue(issues, "listener.connect.port", "value_not_allowed") {
		t.Fatalf("implicit on 143: %+v", issues)
	}
	for _, i := range issues {
		if i.Code == "value_not_allowed" && !strings.Contains(i.Expected, "starttls") {
			t.Errorf("expected must name starttls: %+v", i)
		}
	}
	_, issues = parse(t, imap("starttls"))
	if hasIssue(issues, "listener.connect.port", "value_not_allowed") || hasIssue(issues, "listener.connect.host", "port_not_allowed") {
		t.Fatalf("starttls on 143 must pass the port checks: %+v", issues)
	}
	_, issues = parse(t, strings.Replace(imap("starttls"), "143", "144", 1))
	if !hasIssue(issues, "listener.connect.host", "port_not_allowed") {
		t.Fatalf("144: %+v", issues)
	}
}

// The registration refuses an address that is or resolves to a non-public one.
func TestNonPublicAddressRefusedAtRegistration(t *testing.T) {
	for _, u := range []string{"wss://127.0.0.1/", "wss://169.254.169.254/", "wss://rebind.example.com/", "wss://api.example.svc.cluster.local/"} {
		_, issues := parse(t, `{"transport": "websocket", "connect": {"url": "`+u+`"}, "rules": [{"when": "true", "do": [{"emit": {"eventId": "'1'", "type": "'t'"}}]}]}`)
		if !hasIssue(issues, "listener.connect.url", "url_not_public") {
			t.Errorf("%s: %+v", u, issues)
		}
	}
	_, issues := parse(t, `{"transport": "imap", "connect": {"host": "10.0.0.2", "port": 993, "tls": "implicit", "username": "u", "password": "p", "mailbox": "INBOX"}}`)
	if !hasIssue(issues, "listener.connect.host", "url_not_public") {
		t.Fatalf("imap: %+v", issues)
	}
	_, issues = parse(t, `{"transport": "mqtt", "connect": {"url": "mqtts://broker.example.com:1883"}, "topics": [{"filter": "a/#", "qos": 1}]}`)
	if !hasIssue(issues, "listener.connect.url", "port_not_allowed") {
		t.Fatalf("mqtt: %+v", issues)
	}
}

func TestEveryTransportHasAValidExample(t *testing.T) {
	examples := map[string]string{
		"slack": `{"transport": "websocket", "connect": {"url": "${resp.url}"}, "bootstrap": {"request": {"method": "POST", "url": "https://slack.com/api/apps.connections.open", "headers": {"Authorization": "Bearer ${secret.app_token}"}}, "extract": {"url": "resp.url"}},
		  "rules": [{"when": "msg.type == 'events_api'", "do": [{"emit": {"eventId": "msg.payload.event_id", "type": "msg.payload.event.type"}}, {"ack": {"send": {"json": {"envelope_id": "${msg.envelope_id}"}}, "after": "stored"}}]},
		            {"when": "msg.type == 'disconnect'", "do": [{"reconnect": {"mode": "fresh"}}]}]}`,
		"telegram": `{"transport": "http_poll", "request": {"method": "GET", "url": "https://api.telegram.org/bot${secret.token}/getUpdates?timeout=50&offset=${has(state.offset) ? state.offset : 0}"}, "format": "json", "everySeconds": 60, "longPollSeconds": 50, "items": "resp.result", "emit": {"eventId": "string(msg.update_id)", "type": "'update'"}, "set": {"offset": "items.size() > 0 ? math.greatest(items.map(u, u.update_id)) + 1 : state.offset"}}`,
		"rss":      `{"transport": "http_poll", "request": {"method": "GET", "url": "https://example.com/feed.xml"}, "format": "feed", "everySeconds": 900}`,
		"mastodon": `{"transport": "sse", "connect": {"url": "https://mastodon.social/api/v1/streaming/user", "headers": {"Authorization": "Bearer ${secret.token}"}}, "emit": {"eventId": "msg.data.id", "type": "msg.event"}, "filter": "msg.event == 'update'"}`,
		"imap":     `{"transport": "imap", "connect": {"host": "imap.example.com", "port": 993, "tls": "implicit", "username": "${secret.user}", "password": "${secret.password}", "mailbox": "INBOX"}, "bodyPreviewKb": 8, "refreshMinutes": 25}`,
		"mqtt":     `{"transport": "mqtt", "connect": {"url": "mqtts://broker.example.com:8883", "username": "${secret.user}", "password": "${secret.password}"}, "topics": [{"filter": "home/+/state", "qos": 1}], "emit": {"eventId": "msg.topic + ':' + string(msg.messageId)", "type": "'mqtt.message'"}}`,
	}
	for name, raw := range examples {
		if _, issues := parse(t, raw, "token", "app_token", "user", "password"); len(issues) > 0 {
			t.Errorf("%s: %+v", name, issues)
		}
	}
}

// WhatsApp is not a supported transport.
func TestWhatsAppIsNotAListenerTransport(t *testing.T) {
	if _, issues := parse(t, `{"transport": "whatsapp", "pairing": "qr"}`); !hasIssue(issues, "listener.transport", "value_not_allowed") {
		t.Fatalf("issues %+v", issues)
	}
}
