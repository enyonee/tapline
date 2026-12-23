//go:build loadtest

package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/enyonee/tapline/internal/api"
)

// scenario is parsed from its name: KIND-N-rRATE-pPASS[-noisy][-restart][-mSECONDS], where KIND is mix (40% websocket,
// 40% SSE, 20% poll), ws, sse or poll; RATE is messages per second per connection; one message in PASS passes the
// filter.
type scenario struct {
	name    string
	kind    string
	n       int
	rate    float64
	passMod int64
	noisy   bool
	restart bool
	measure time.Duration
}

func parseScenario(name string) (scenario, error) {
	sc := scenario{name: name, measure: 60 * time.Second, passMod: 1}
	parts := strings.Split(name, "-")
	if len(parts) < 3 {
		return sc, fmt.Errorf("scenario %q: want KIND-N-rRATE[-pPASS][-noisy][-restart][-mSECONDS]", name)
	}
	sc.kind = parts[0]
	if _, ok := mixes[sc.kind]; !ok {
		return sc, fmt.Errorf("scenario %q: unknown kind %q", name, sc.kind)
	}
	var err error
	if sc.n, err = strconv.Atoi(parts[1]); err != nil {
		return sc, err
	}
	for _, p := range parts[2:] {
		switch {
		case p == "noisy":
			sc.noisy = true
		case p == "restart":
			sc.restart = true
		case strings.HasPrefix(p, "r"):
			sc.rate, err = strconv.ParseFloat(p[1:], 64)
		case strings.HasPrefix(p, "p"):
			sc.passMod, err = strconv.ParseInt(p[1:], 10, 64)
		case strings.HasPrefix(p, "m"):
			var s int
			s, err = strconv.Atoi(p[1:])
			sc.measure = time.Duration(s) * time.Second
		default:
			err = fmt.Errorf("unknown part %q", p)
		}
		if err != nil {
			return sc, fmt.Errorf("scenario %q: %w", name, err)
		}
	}
	if sc.rate <= 0 || sc.passMod < 1 {
		return sc, fmt.Errorf("scenario %q: rate and pass must be positive", name)
	}
	return sc, nil
}

// mixes give the transport of each of the ten connections of a tenant.
var mixes = map[string][10]string{
	"mix":  {"ws", "ws", "ws", "ws", "sse", "sse", "sse", "sse", "poll", "poll"},
	"ws":   {"ws", "ws", "ws", "ws", "ws", "ws", "ws", "ws", "ws", "ws"},
	"sse":  {"sse", "sse", "sse", "sse", "sse", "sse", "sse", "sse", "sse", "sse"},
	"poll": {"poll", "poll", "poll", "poll", "poll", "poll", "poll", "poll", "poll", "poll"},
}

// noisyRate is the per-connection limit (120 a minute), all passing a heavy filter.
const noisyRate = 2.0

// build makes the sources and the desired connections: ten per tenant, plus the noisy tenant when asked.
func (sc scenario) build(t0 time.Time, host string) (map[string]*source, []api.DesiredConnection) {
	byID := map[string]*source{}
	var desired []api.DesiredConnection
	add := func(s *source, tenant string) {
		byID[s.id] = s
		desired = append(desired, api.DesiredConnection{
			ID: s.id, TenantID: tenant, Rev: 1, Description: description(s, host), SecretNames: []string{},
			CreatedAt: t0.UTC().Format(time.RFC3339Nano),
		})
	}
	for i := 0; i < sc.n; i++ {
		s := &source{id: fmt.Sprintf("c%05d", i), transport: mixes[sc.kind][i%10], rate: sc.rate, passMod: sc.passMod, t0: t0}
		add(s, fmt.Sprintf("t%04d", i/10))
	}
	if sc.noisy {
		for i := 0; i < 10; i++ {
			add(&source{id: fmt.Sprintf("n%05d", i), transport: "ws", rate: noisyRate, passMod: 1, heavy: true, t0: t0}, "tnoisy")
		}
	}
	return byID, desired
}

const heavyFilter = "msg.kind == 'a' && msg.items.filter(x, x % 7 == 3).map(x, x * 2).exists(y, y > 10) && " +
	"msg.items.all(x, x >= 0) && msg.text.matches('^[a-z ]+$') && msg.items.map(x, string(x)).exists(s, s.startsWith('9'))"

func description(s *source, host string) json.RawMessage {
	var d map[string]any
	switch s.transport {
	case "ws":
		filter := "msg.kind == 'a'"
		if s.heavy {
			filter = heavyFilter
		}
		d = map[string]any{"transport": "websocket", "connect": map[string]any{"url": "ws://" + host + "/ws/" + s.id}, "filter": filter,
			"rules": []any{map[string]any{"when": "true", "do": []any{map[string]any{"emit": map[string]any{"eventId": "msg.id", "type": "'ev'"}}}}}}
	case "sse":
		d = map[string]any{"transport": "sse", "connect": map[string]any{"url": "http://" + host + "/sse/" + s.id},
			"filter": "msg.data.kind == 'a'", "emit": map[string]any{"eventId": "msg.id", "type": "'ev'"}}
	case "poll":
		d = map[string]any{"transport": "http_poll", "format": "json", "everySeconds": 60, "items": "resp.result",
			"request": map[string]any{"method": "GET", "url": "http://" + host + "/poll/" + s.id + "?offset=${has(state.offset) ? state.offset : 0}"},
			"filter":  "msg.kind == 'a'", "emit": map[string]any{"eventId": "msg.id", "type": "'item'"},
			"set":   map[string]any{"offset": "items.size() > 0 ? math.greatest(items.map(u, u.n)) + 1 : (has(state.offset) ? state.offset : 0)"},
			"state": map[string]any{"persist": []string{"offset"}}}
	}
	raw, _ := json.Marshal(d)
	return raw
}
