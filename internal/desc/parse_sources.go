package desc

import (
	"fmt"
	"strconv"
	"time"

	"github.com/enyonee/tapline/internal/netguard"
)

func (p *parser) httpPoll(m map[string]any) *HTTPPollSpec {
	spec := &HTTPPollSpec{}
	if req, ok := p.required(Root, m, "request"); ok {
		spec.Request = p.request(Root+".request", req)
	}
	spec.Format = p.oneOf(Root, m, "format", "json", "feed")
	minimum := int64(PollMinSeconds)
	if spec.Format == "feed" {
		minimum = FeedPollMinSeconds
	}
	if _, ok := p.required(Root, m, "everySeconds"); ok {
		if n, ok := p.integer(Root, m, "everySeconds", [2]int64{minimum, 86_400}, true); ok {
			spec.Every = seconds(n)
		}
	}
	if n, ok := p.integer(Root, m, "longPollSeconds", [2]int64{1, LongPollMaxSeconds}, false); ok {
		spec.LongPoll = seconds(n)
	}
	if items, ok := m["items"]; ok {
		if spec.Format == "feed" {
			p.add(Root+".items", "value_not_allowed", "no items for format feed: the feed's entries are the items", "")
		}
		spec.Items = p.cel(Root+".items", items, false)
	}
	if e, ok := m["emit"]; ok {
		spec.Emit = p.emit(Root+".emit", e)
	}
	if s, ok := m["set"]; ok {
		spec.Set = p.assigns(Root+".set", s, true)
	}
	return spec
}

func (p *parser) sse(m map[string]any) *SSESpec {
	spec := &SSESpec{}
	if c, ok := p.required(Root, m, "connect"); ok {
		conn := p.object(Root+".connect", c, "url", "headers")
		if conn != nil {
			if u, ok := p.required(Root+".connect", conn, "url"); ok {
				spec.URL = p.template(Root+".connect.url", u, true)
				p.checkURL(Root+".connect.url", spec.URL, "https")
			}
			if h, ok := conn["headers"]; ok {
				spec.Headers = p.headers(Root+".connect.headers", h)
			}
		}
	}
	if e, ok := p.required(Root, m, "emit"); ok {
		if emit := p.emit(Root+".emit", e); emit != nil {
			spec.Emit = *emit
		}
	}
	return spec
}

func (p *parser) imap(m map[string]any) *IMAPSpec {
	spec := &IMAPSpec{PreviewBytes: 8 * 1024, Refresh: 25 * time.Minute, FallbackPoll: 5 * time.Minute}
	c, ok := p.required(Root, m, "connect")
	if !ok {
		return spec
	}
	path := Root + ".connect"
	conn := p.object(path, c, "host", "port", "tls", "username", "password", "mailbox")
	if conn == nil {
		return spec
	}
	spec.Host, _ = p.text(path, conn, "host", true)
	if _, ok := p.required(path, conn, "port"); ok {
		if n, ok := p.integer(path, conn, "port", [2]int64{1, 65535}, false); ok {
			spec.Port = int(n)
		}
	}
	spec.TLS = p.oneOf(path, conn, "tls", "implicit", "starttls")
	if u, ok := p.required(path, conn, "username"); ok {
		spec.Username = p.template(path+".username", u, true)
	}
	if pw, ok := p.required(path, conn, "password"); ok {
		spec.Password = p.template(path+".password", pw, true)
	}
	spec.Mailbox, _ = p.text(path, conn, "mailbox", true)
	if spec.Host != "" && spec.Port != 0 {
		if spec.Port == netguard.IMAPStartTLSPort && spec.TLS != "starttls" {
			p.add(path+".port", "value_not_allowed", "port 143 only with tls: starttls (otherwise port 993, 443, 8443 or 8883)", "")
		}
		p.checkAddress(path+".host", func() error {
			if spec.Port != netguard.IMAPStartTLSPort {
				if err := p.checker.Guard.CheckPort(strconv.Itoa(spec.Port)); err != nil {
					return err
				}
			}
			return p.checker.Guard.CheckHostName(spec.Host)
		}, spec.Host)
	}
	if n, ok := p.integer(Root, m, "bodyPreviewKb", [2]int64{0, 64}, false); ok {
		spec.PreviewBytes = int(n) * 1024
	}
	if n, ok := p.integer(Root, m, "refreshMinutes", [2]int64{1, 29}, false); ok {
		spec.Refresh = time.Duration(n) * time.Minute
	}
	if n, ok := p.integer(Root, m, "fallbackPollSeconds", [2]int64{PollMinSeconds, 3600}, true); ok {
		spec.FallbackPoll = seconds(n)
	}
	return spec
}

func (p *parser) mqtt(m map[string]any) *MQTTSpec {
	spec := &MQTTSpec{}
	if c, ok := p.required(Root, m, "connect"); ok {
		path := Root + ".connect"
		conn := p.object(path, c, "url", "clientId", "username", "password")
		if conn != nil {
			if u, ok := p.required(path, conn, "url"); ok {
				spec.URL = p.template(path+".url", u, true)
				p.checkURL(path+".url", spec.URL, "mqtts")
			}
			spec.ClientID, _ = p.text(path, conn, "clientId", false)
			if u, ok := conn["username"]; ok {
				spec.Username = p.template(path+".username", u, true)
			}
			if pw, ok := conn["password"]; ok {
				spec.Password = p.template(path+".password", pw, true)
			}
		}
	}
	topics, ok := m["topics"].([]any)
	if !ok || len(topics) == 0 {
		p.add(Root+".topics", "not_list", "a non-empty list of {filter, qos}", `[{"filter": "home/+/state", "qos": 1}]`)
	}
	for i, item := range topics {
		path := fmt.Sprintf("%s.topics[%d]", Root, i)
		t := p.object(path, item, "filter", "qos")
		if t == nil {
			continue
		}
		filter, _ := p.text(path, t, "filter", true)
		qos, _ := p.integer(path, t, "qos", [2]int64{0, 1}, false)
		spec.Topics = append(spec.Topics, Topic{Filter: filter, QoS: byte(qos)})
	}
	if e, ok := m["emit"]; ok {
		spec.Emit = p.emit(Root+".emit", e)
	}
	return spec
}
