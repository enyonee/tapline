// Package desc checks a listener description and compiles it.
//
// The same compiled form is what the runtime executes, so an issue at registration is the issue the runtime would
// hit. Issues name the field path, a machine code, what is expected and an example.
package desc

import (
	"time"

	"github.com/enyonee/tapline/internal/expr"
)

// Limits of the description format.
const (
	PollMinSeconds     = 60
	FeedPollMinSeconds = 900
	TimerMinMs         = 1000
	MessageLimitBytes  = 1024 * 1024
	EventsPerMinute    = 120
	TestSeconds        = 15
	LongPollMaxSeconds = 120
)

// Supported transports.
const (
	Websocket = "websocket"
	HTTPPollT = "http_poll"
	SSET      = "sse"
	IMAPT     = "imap"
	MQTTT     = "mqtt"
)

// Description is a checked and compiled listener description.
type Description struct {
	Transport string
	Filter    *expr.Program
	State     State
	Websocket *WebsocketSpec
	HTTPPoll  *HTTPPollSpec
	SSE       *SSESpec
	IMAP      *IMAPSpec
	MQTT      *MQTTSpec
}

// State lists persisted names and the initial values.
type State struct {
	Persist []string
	Init    *expr.JSONTemplate
}

// Request is an HTTP request of a poll or a bootstrap.
type Request struct {
	Method  string
	URL     *expr.Template
	Headers map[string]*expr.Template
	Body    *expr.JSONTemplate
}

// Emit makes the event id and type of a message.
type Emit struct {
	EventID *expr.Program
	Type    *expr.Program
}

// Send is one outgoing frame: JSON or text.
type Send struct {
	JSON *expr.JSONTemplate
	Text *expr.Template
}

// Assign sets one state value.
type Assign struct {
	Name string
	Expr *expr.Program
}

// WebsocketSpec is a websocket session driven by rules.
type WebsocketSpec struct {
	URL          *expr.Template
	Headers      map[string]*expr.Template
	Subprotocols []string
	Bootstrap    *Bootstrap
	Rules        []Rule
}

// Bootstrap is the request before a fresh connection that gives its address.
type Bootstrap struct {
	Request Request
	URL     *expr.Program
}

// Rule runs its actions for a message that matches.
type Rule struct {
	When *expr.Program
	Do   []Action
}

// Action is exactly one of its fields.
type Action struct {
	Send      *Send
	Set       []Assign
	Timer     *Timer
	StopTimer string
	Emit      *Emit
	Ack       *Send
	Reconnect *Reconnect
}

// Timer sends every EveryMs and counts unanswered sends when ExpectWhen is set.
type Timer struct {
	Name       string
	EveryMs    *expr.Program
	Send       Send
	ExpectWhen *expr.Program
	MissLimit  int
}

// Reconnect ends the connection: resume keeps state, fresh resets it.
type Reconnect struct {
	Mode string
	URL  *expr.Program
}

// HTTPPollSpec is a JSON or feed poll.
type HTTPPollSpec struct {
	Request  Request
	Format   string
	Every    time.Duration
	LongPoll time.Duration
	Items    *expr.Program
	Emit     *Emit
	Set      []Assign
}

// SSESpec is a server-sent events stream.
type SSESpec struct {
	URL     *expr.Template
	Headers map[string]*expr.Template
	Emit    Emit
}

// IMAPSpec is a mailbox watched with IDLE.
type IMAPSpec struct {
	Host         string
	Port         int
	TLS          string
	Username     *expr.Template
	Password     *expr.Template
	Mailbox      string
	PreviewBytes int
	Refresh      time.Duration
	FallbackPoll time.Duration
}

// MQTTSpec is a broker subscription.
type MQTTSpec struct {
	URL      *expr.Template
	ClientID string
	Username *expr.Template
	Password *expr.Template
	Topics   []Topic
	Emit     *Emit
}

// Topic is one subscription filter.
type Topic struct {
	Filter string
	QoS    byte
}
