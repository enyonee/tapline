//go:build loadtest

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// source is one fake upstream of one connection. Message seq is scheduled at t0 + seq/rate; its content is a pure
// function of seq, so nothing is buffered: a websocket session sends from "now", SSE replays after Last-Event-ID,
// a poll answers from its offset.
type source struct {
	id        string
	transport string
	rate      float64
	passMod   int64
	heavy     bool
	t0        time.Time

	mu       sync.Mutex
	connects []time.Time
	spans    []*span
}

// span is a range of seqs one websocket session wrote to the wire.
type span struct{ from, to int64 }

func (s *source) period() time.Duration { return time.Duration(float64(time.Second) / s.rate) }

func (s *source) seqAt(t time.Time) int64 { return int64(t.Sub(s.t0) / s.period()) }

func (s *source) at(seq int64) time.Time { return s.t0.Add(time.Duration(seq) * s.period()) }

func (s *source) passes(seq int64) bool { return seq%s.passMod == 0 }

func (s *source) connected() {
	s.mu.Lock()
	s.connects = append(s.connects, time.Now())
	s.mu.Unlock()
}

func (s *source) open(from int64) *span {
	sp := &span{from: from, to: from - 1}
	s.mu.Lock()
	s.spans = append(s.spans, sp)
	s.mu.Unlock()
	return sp
}

func (s *source) sent(sp *span, seq int64) {
	s.mu.Lock()
	sp.to = seq
	s.mu.Unlock()
}

// offered says whether seq went to the listener: inside a session's span, or any seq for a poll (it pages by offset).
func (s *source) offered(seq int64) bool {
	if s.transport == "poll" {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sp := range s.spans {
		if seq >= sp.from && seq <= sp.to {
			return true
		}
	}
	return false
}

var filler = strings.Repeat("lorem ipsum dolor sit amet ", 6)

func (s *source) message(seq int64) map[string]any {
	kind := "b"
	if s.passes(seq) {
		kind = "a"
	}
	m := map[string]any{"id": fmt.Sprintf("%s:%d", s.id, seq), "n": seq, "ts": s.at(seq).UnixMicro(), "kind": kind, "text": filler}
	if s.heavy {
		items := make([]int64, 300)
		for i := range items {
			items[i] = (seq*31 + int64(i)*17) % 1000
		}
		m["items"] = items
	}
	return m
}

// sources serves every fake upstream on one loopback server.
type sources struct {
	mu   sync.Mutex
	byID map[string]*source
}

func (ss *sources) get(id string) *source {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.byID[id]
}

func (ss *sources) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws/{id}", ss.websocket)
	mux.HandleFunc("GET /sse/{id}", ss.sse)
	mux.HandleFunc("GET /poll/{id}", ss.poll)
	return mux
}

func sleepUntil(t time.Time, done <-chan struct{}) bool {
	d := time.Until(t)
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-done:
		return false
	}
}

func (ss *sources) websocket(w http.ResponseWriter, r *http.Request) {
	s := ss.get(r.PathValue("id"))
	if s == nil {
		http.NotFound(w, r)
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	defer c.CloseNow()
	ctx := c.CloseRead(r.Context())
	s.connected()
	next := s.seqAt(time.Now()) + 1
	sp := s.open(next)
	for sleepUntil(s.at(next), ctx.Done()) {
		raw, _ := json.Marshal(s.message(next))
		if c.Write(ctx, websocket.MessageText, raw) != nil {
			return
		}
		s.sent(sp, next)
		next++
	}
}

func (ss *sources) sse(w http.ResponseWriter, r *http.Request) {
	s := ss.get(r.PathValue("id"))
	if s == nil {
		http.NotFound(w, r)
		return
	}
	flusher, _ := w.(http.Flusher)
	next := s.seqAt(time.Now()) + 1
	if last := r.Header.Get("Last-Event-ID"); last != "" {
		if seq, err := strconv.ParseInt(last[strings.LastIndexByte(last, ':')+1:], 10, 64); err == nil {
			next = seq + 1
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	s.connected()
	sp := s.open(next)
	for sleepUntil(s.at(next), r.Context().Done()) {
		m := s.message(next)
		raw, _ := json.Marshal(m)
		if _, err := fmt.Fprintf(w, "id: %s\ndata: %s\n\n", m["id"], raw); err != nil {
			return
		}
		if !s.at(next + 1).Before(time.Now()) {
			flusher.Flush()
		}
		s.sent(sp, next)
		next++
	}
}

// pollLimit bounds one answer, like getUpdates' limit.
const pollLimit = 1000

func (ss *sources) poll(w http.ResponseWriter, r *http.Request) {
	s := ss.get(r.PathValue("id"))
	if s == nil {
		http.NotFound(w, r)
		return
	}
	s.connected()
	offset, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	last := s.seqAt(time.Now())
	items := []map[string]any{}
	for seq := max(offset, 0); seq <= last && len(items) < pollLimit; seq++ {
		items = append(items, s.message(seq))
	}
	writeJSON(w, map[string]any{"ok": true, "result": items})
}
