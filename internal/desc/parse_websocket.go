package desc

import (
	"fmt"
	"strings"

	"github.com/enyonee/tapline/internal/expr"
)

var actionKeys = []string{"send", "set", "timer", "stopTimer", "emit", "ack", "reconnect"}

func (p *parser) websocket(m map[string]any) *WebsocketSpec {
	spec := &WebsocketSpec{}
	if c, ok := p.required(Root, m, "connect"); ok {
		conn := p.object(Root+".connect", c, "url", "headers", "subprotocols")
		if conn != nil {
			if u, ok := p.required(Root+".connect", conn, "url"); ok {
				spec.URL = p.template(Root+".connect.url", u, true)
				p.checkURL(Root+".connect.url", spec.URL, "wss")
			}
			if h, ok := conn["headers"]; ok {
				spec.Headers = p.headers(Root+".connect.headers", h)
			}
			spec.Subprotocols = p.textList(Root+".connect.subprotocols", conn["subprotocols"])
		}
	}
	if b, ok := m["bootstrap"]; ok {
		spec.Bootstrap = p.bootstrap(Root+".bootstrap", b)
	}
	rules, ok := m["rules"].([]any)
	if !ok || len(rules) == 0 {
		p.add(Root+".rules", "not_list", "a non-empty list of rules {when, do}", `[{"when": "msg.op == 10", "do": [...]}]`)
		return spec
	}
	for i, item := range rules {
		spec.Rules = append(spec.Rules, p.rule(fmt.Sprintf("%s.rules[%d]", Root, i), item))
	}
	return spec
}

func (p *parser) textList(path string, v any) []string {
	if v == nil {
		return nil
	}
	list, ok := v.([]any)
	if !ok {
		p.add(path, "not_list", "a list of strings", "")
		return nil
	}
	var out []string
	for i, item := range list {
		s, isText := item.(string)
		if !isText {
			p.add(fmt.Sprintf("%s[%d]", path, i), "not_text", "a string", "")
			continue
		}
		out = append(out, s)
	}
	return out
}

func (p *parser) bootstrap(path string, v any) *Bootstrap {
	m := p.object(path, v, "request", "extract")
	if m == nil {
		return nil
	}
	b := &Bootstrap{}
	if req, ok := p.required(path, m, "request"); ok {
		b.Request = p.request(path+".request", req)
	}
	if ex, ok := p.required(path, m, "extract"); ok {
		extract := p.object(path+".extract", ex, "url")
		if extract != nil {
			if u, ok := p.required(path+".extract", extract, "url"); ok {
				b.URL = p.cel(path+".extract.url", u, false)
			}
		}
	}
	return b
}

func (p *parser) rule(path string, v any) Rule {
	m := p.object(path, v, "when", "do")
	if m == nil {
		return Rule{}
	}
	var rule Rule
	if when, ok := p.required(path, m, "when"); ok {
		rule.When = p.cel(path+".when", when, false)
	}
	actions, ok := m["do"].([]any)
	if !ok || len(actions) == 0 {
		p.add(path+".do", "not_list", "a non-empty list of actions", `[{"send": {"json": {"op": 1}}}]`)
		return rule
	}
	for i, item := range actions {
		rule.Do = append(rule.Do, p.action(fmt.Sprintf("%s.do[%d]", path, i), item))
	}
	return rule
}

func (p *parser) action(path string, v any) Action {
	m := p.object(path, v, actionKeys...)
	if m == nil {
		return Action{}
	}
	if len(m) != 1 {
		p.add(path, "value_not_allowed", "exactly one of: "+strings.Join(actionKeys, ", "), `{"send": {"json": {"op": 1}}}`)
		return Action{}
	}
	var a Action
	for key, value := range m {
		sub := path + "." + key
		switch key {
		case "send":
			a.Send = p.send(sub, value)
		case "set":
			a.Set = p.assigns(sub, value, true)
		case "timer":
			a.Timer = p.timer(sub, value)
		case "stopTimer":
			if name, ok := value.(string); ok && name != "" {
				a.StopTimer = name
			} else {
				p.add(sub, "not_text", "the name of a timer", "hb")
			}
		case "emit":
			a.Emit = p.emit(sub, value)
		case "ack":
			a.Ack = p.ack(sub, value)
		case "reconnect":
			a.Reconnect = p.reconnect(sub, value)
		}
	}
	return a
}

func (p *parser) send(path string, v any) *Send {
	m := p.object(path, v, "json", "text")
	if m == nil {
		return nil
	}
	if len(m) != 1 {
		p.add(path, "value_not_allowed", "exactly one of json, text", `{"json": {"op": 1, "d": "${state.seq}"}}`)
		return nil
	}
	if j, ok := m["json"]; ok {
		return &Send{JSON: p.jsonTemplate(path+".json", j)}
	}
	return &Send{Text: p.template(path+".text", m["text"], true)}
}

func (p *parser) timer(path string, v any) *Timer {
	m := p.object(path, v, "name", "everyMs", "send", "expectWhen", "missLimit")
	if m == nil {
		return nil
	}
	t := &Timer{MissLimit: 1}
	t.Name, _ = p.text(path, m, "name", true)
	if every, ok := p.required(path, m, "everyMs"); ok {
		t.EveryMs = p.interval(path+".everyMs", every)
	}
	if s, ok := p.required(path, m, "send"); ok {
		if send := p.send(path+".send", s); send != nil {
			t.Send = *send
		}
	}
	if w, ok := m["expectWhen"]; ok {
		t.ExpectWhen = p.cel(path+".expectWhen", w, false)
	}
	if n, ok := p.integer(path, m, "missLimit", [2]int64{1, 10}, false); ok {
		t.MissLimit = int(n)
	}
	return t
}

// interval accepts a CEL expression or an integer literal; a constant must be at least TimerMinMs.
func (p *parser) interval(path string, v any) *expr.Program {
	src, isText := v.(string)
	if n, isInt := expr.AsInt(v); isInt {
		src = fmt.Sprint(n)
	} else if !isText {
		p.add(path, "not_integer", "milliseconds: an integer or a CEL expression", "msg.d.heartbeat_interval")
		return nil
	}
	program := p.cel(path, src, false)
	if program == nil {
		return nil
	}
	if out, err := program.Eval(expr.Vars{}); err == nil {
		if n, ok := expr.AsInt(out); !ok {
			p.add(path, "not_integer", "an integer number of milliseconds", "41250")
		} else if n < TimerMinMs {
			p.add(path, "interval_too_small", fmt.Sprintf("at least %d ms", TimerMinMs), "41250")
		}
	}
	return program
}

func (p *parser) ack(path string, v any) *Send {
	m := p.object(path, v, "send", "after")
	if m == nil {
		return nil
	}
	p.oneOf(path, m, "after", "stored")
	if s, ok := p.required(path, m, "send"); ok {
		return p.send(path+".send", s)
	}
	return nil
}

func (p *parser) reconnect(path string, v any) *Reconnect {
	m := p.object(path, v, "mode", "url")
	if m == nil {
		return nil
	}
	rc := &Reconnect{Mode: p.oneOf(path, m, "mode", "resume", "fresh")}
	if u, ok := m["url"]; ok {
		rc.URL = p.cel(path+".url", u, false)
	}
	return rc
}
