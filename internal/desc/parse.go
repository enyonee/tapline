package desc

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"time"

	"github.com/enyonee/tapline/internal/expr"
	"github.com/enyonee/tapline/internal/netguard"
)

// Root is the field prefix of every issue, as the API shows it to the agent.
const Root = "listener"

var transports = []string{Websocket, HTTPPollT, SSET, IMAPT, MQTTT}

// Checker resolves and checks a literal address at validation time.
type Checker struct {
	Guard *netguard.Guard
	// Resolve also looks the name up; off in a dry check without network.
	Resolve bool
}

// Parse checks the raw description against the declared secret names and compiles it.
func Parse(ctx context.Context, raw json.RawMessage, secretNames []string, checker Checker) (*Description, []Issue) {
	value, err := expr.DecodeJSON(raw)
	if err != nil {
		return nil, []Issue{{Field: Root, Code: "not_object", Expected: "a JSON object"}}
	}
	r := &reader{secrets: map[string]bool{}}
	for _, name := range secretNames {
		r.secrets[name] = true
	}
	p := &parser{reader: r, ctx: ctx, checker: checker}
	d := p.description(value)
	if len(r.issues) > 0 {
		return nil, r.issues
	}
	return d, nil
}

type parser struct {
	*reader
	ctx     context.Context
	checker Checker
}

var commonKeys = []string{"transport", "filter", "state"}

var transportKeys = map[string][]string{
	Websocket: {"connect", "bootstrap", "rules"},
	HTTPPollT: {"request", "format", "everySeconds", "longPollSeconds", "items", "emit", "set"},
	SSET:      {"connect", "emit"},
	IMAPT:     {"connect", "bodyPreviewKb", "refreshMinutes", "fallbackPollSeconds"},
	MQTTT:     {"connect", "topics", "emit"},
}

func (p *parser) description(value any) *Description {
	top, ok := value.(map[string]any)
	if !ok {
		p.add(Root, "not_object", "a JSON object", "")
		return nil
	}
	transport := p.oneOf(Root, top, "transport", transports...)
	if transport == "" {
		return nil
	}
	m := p.object(Root, top, append(append([]string{}, commonKeys...), transportKeys[transport]...)...)
	d := &Description{Transport: transport}
	if v, ok := m["filter"]; ok {
		d.Filter = p.cel(Root+".filter", v, false)
	}
	if v, ok := m["state"]; ok {
		d.State = p.state(Root+".state", v)
	}
	switch transport {
	case Websocket:
		d.Websocket = p.websocket(m)
	case HTTPPollT:
		d.HTTPPoll = p.httpPoll(m)
	case SSET:
		d.SSE = p.sse(m)
	case IMAPT:
		d.IMAP = p.imap(m)
	case MQTTT:
		d.MQTT = p.mqtt(m)
	}
	return d
}

func (p *parser) state(path string, v any) State {
	m := p.object(path, v, "persist", "init")
	if m == nil {
		return State{}
	}
	var st State
	if list, ok := m["persist"].([]any); ok {
		for i, item := range list {
			name, isText := item.(string)
			if !isText || name == "" || strings.HasPrefix(name, "$") {
				p.add(path+".persist["+itoa(i)+"]", "value_not_allowed", "a state name without the leading $", "seq")
				continue
			}
			st.Persist = append(st.Persist, name)
		}
	} else if _, present := m["persist"]; present {
		p.add(path+".persist", "not_list", "a list of state names", `["seq", "session_id"]`)
	}
	if init, ok := m["init"]; ok {
		if _, isObject := init.(map[string]any); !isObject {
			p.add(path+".init", "not_object", "an object of initial state values", `{"seq": null}`)
		} else {
			st.Init = p.jsonTemplate(path+".init", init)
		}
	}
	return st
}

func (p *parser) emit(path string, v any) *Emit {
	m := p.object(path, v, "eventId", "type")
	if m == nil {
		return nil
	}
	e := &Emit{}
	if id, ok := p.required(path, m, "eventId"); ok {
		e.EventID = p.cel(path+".eventId", id, false)
	}
	if typ, ok := p.required(path, m, "type"); ok {
		e.Type = p.cel(path+".type", typ, false)
	}
	return e
}

func (p *parser) request(path string, v any) Request {
	m := p.object(path, v, "method", "url", "headers", "body")
	if m == nil {
		return Request{}
	}
	req := Request{Method: p.oneOf(path, m, "method", "GET", "POST")}
	if u, ok := p.required(path, m, "url"); ok {
		req.URL = p.template(path+".url", u, true)
		p.checkURL(path+".url", req.URL, "https")
	}
	if h, ok := m["headers"]; ok {
		req.Headers = p.headers(path+".headers", h)
	}
	if body, ok := m["body"]; ok {
		req.Body = p.jsonTemplate(path+".body", body)
	}
	return req
}

// checkURL checks a literal address now; an address with insertions is checked on every connect.
func (p *parser) checkURL(path string, t *expr.Template, schemes ...string) {
	if t == nil || t.Dynamic() {
		return
	}
	text, _ := t.String(expr.Vars{})
	u, err := url.Parse(text)
	if err != nil || u.Host == "" {
		p.add(path, "url_scheme_not_allowed", "an absolute "+strings.Join(schemes, " or ")+" address", schemes[0]+"://example.com/")
		return
	}
	p.checkAddress(path, func() error { return p.checker.Guard.CheckURL(u, schemes...) }, u.Hostname())
}

func (p *parser) checkAddress(path string, static func() error, host string) {
	if p.checker.Guard == nil {
		return
	}
	err := static()
	if err == nil && p.checker.Resolve {
		_, err = p.checker.Guard.Resolve(p.ctx, host)
	}
	ge, ok := netguard.AsError(err)
	if !ok || ge.Code == netguard.CodeDNSFailed {
		return
	}
	p.add(path, ge.Code, expectedFor(ge.Code), "")
}

func expectedFor(code string) string {
	switch code {
	case netguard.CodePort:
		return "port 443, 993, 8443 or 8883"
	case netguard.CodeScheme:
		return "scheme https, wss, imaps or mqtts, without credentials in the address"
	}
	return "an address on the public internet (not private, loopback, link-local, cloud metadata or cluster)"
}

func seconds(n int64) time.Duration { return time.Duration(n) * time.Second }

func itoa(i int) string {
	b, _ := json.Marshal(i)
	return string(b)
}
