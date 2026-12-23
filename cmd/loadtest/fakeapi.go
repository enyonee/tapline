//go:build loadtest

package main

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/enyonee/tapline/internal/api"
)

// fakeAPI answers the listener's internal API: the desired state with the last stored state of each connection,
// empty secrets, and events recorded with their source-to-API latency. Signatures are not checked: the measured
// side is the listener, and checking would only load the driver.
type fakeAPI struct {
	mu      sync.Mutex
	rev     int64
	conns   []api.DesiredConnection
	states  map[string]map[string]any
	changed chan struct{}
	rec     *recorder
}

func newFakeAPI(rec *recorder) *fakeAPI {
	return &fakeAPI{states: map[string]map[string]any{}, changed: make(chan struct{}), rec: rec}
}

func (f *fakeAPI) setDesired(conns []api.DesiredConnection) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rev++
	f.conns = conns
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fakeAPI) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+api.DesiredPath, f.desired)
	mux.HandleFunc("POST "+api.SecretsPath, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, api.SecretsAnswer{Secrets: map[string]string{}})
	})
	mux.HandleFunc("POST "+api.EventsPath, f.events)
	mux.HandleFunc("POST "+api.StatePath, f.state)
	mux.HandleFunc("POST "+api.StatusPath, func(w http.ResponseWriter, r *http.Request) {
		var req api.StatusRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.rec.statuses(req.Statuses)
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func (f *fakeAPI) desired(w http.ResponseWriter, r *http.Request) {
	rev, _ := strconv.ParseInt(r.URL.Query().Get("rev"), 10, 64)
	f.mu.Lock()
	current, changed := f.rev, f.changed
	f.mu.Unlock()
	if rev == current {
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		case <-time.After(api.DesiredWaitSeconds * time.Second):
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	f.mu.Lock()
	out := api.DesiredState{Rev: f.rev, Connections: make([]api.DesiredConnection, len(f.conns))}
	for i, c := range f.conns {
		c.State = f.states[c.ID]
		out.Connections[i] = c
	}
	f.mu.Unlock()
	writeJSON(w, out)
}

func (f *fakeAPI) events(w http.ResponseWriter, r *http.Request) {
	var req api.EventsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	answer := f.rec.store(req.Connection, req.Events, time.Now())
	if req.StateAfter != nil {
		f.mu.Lock()
		f.states[req.Connection] = req.StateAfter
		f.mu.Unlock()
	}
	writeJSON(w, answer)
}

func (f *fakeAPI) state(w http.ResponseWriter, r *http.Request) {
	var req api.StateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.states[req.Connection] = req.State
	f.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// recorder keeps which sequence numbers of each connection reached the API, once, and when.
type recorder struct {
	mu      sync.Mutex
	stored  map[string]*bitset
	samples []sample
	dups    map[string]int
	// dupsAfterStop are the duplicates that arrived after the listener was sent SIGTERM.
	dupsAfterStop int
	stopping      bool
	batches       int
	statusOf      map[string]api.Status
}

// sample is one stored event: its connection, scheduled source time and arrival time (unix microseconds).
type sample struct {
	conn    string
	sched   int64
	arrived int64
}

func newRecorder() *recorder {
	return &recorder{stored: map[string]*bitset{}, dups: map[string]int{}, statusOf: map[string]api.Status{}}
}

func (r *recorder) store(connection string, events []api.Event, now time.Time) api.EventsAnswer {
	arrived := now.UnixMicro()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches++
	var answer api.EventsAnswer
	for _, e := range events {
		cut := strings.LastIndexByte(e.ID, ':')
		seq, err := strconv.ParseInt(e.ID[cut+1:], 10, 64)
		if cut < 0 || err != nil {
			continue
		}
		bits := r.stored[connection]
		if bits == nil {
			bits = &bitset{}
			r.stored[connection] = bits
		}
		if bits.has(seq) {
			r.dups[connection]++
			if r.stopping {
				r.dupsAfterStop++
			}
			answer.Duplicate++
			continue
		}
		bits.set(seq)
		answer.Stored++
		r.samples = append(r.samples, sample{conn: connection, sched: scheduledOf(e.Data), arrived: arrived})
	}
	return answer
}

// markStop notes that the listener is being stopped: later duplicates are counted apart.
func (r *recorder) markStop() {
	r.mu.Lock()
	r.stopping = true
	r.mu.Unlock()
}

func (r *recorder) statuses(list []api.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range list {
		r.statusOf[s.Connection] = s
	}
}

// scheduledOf finds the source's scheduled time: msg.ts (websocket, poll) or msg.data.ts (SSE).
func scheduledOf(data map[string]any) int64 {
	if ts, ok := data["ts"].(float64); ok {
		return int64(ts)
	}
	if inner, ok := data["data"].(map[string]any); ok {
		if ts, ok := inner["ts"].(float64); ok {
			return int64(ts)
		}
	}
	return 0
}

type bitset struct{ words []uint64 }

func (b *bitset) has(i int64) bool {
	w := int(i / 64)
	return w < len(b.words) && b.words[w]&(1<<(uint(i)%64)) != 0
}

func (b *bitset) set(i int64) {
	w := int(i / 64)
	for len(b.words) <= w {
		b.words = append(b.words, 0)
	}
	b.words[w] |= 1 << (uint(i) % 64)
}
