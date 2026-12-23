package sse

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/testkit"
)

// stream sends events 1..n from Last-Event-ID+1 and closes after two of them, as a dropping connection would.
type stream struct {
	mu        sync.Mutex
	lastIDs   []string
	available int
}

func (s *stream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer tok-123456" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	s.mu.Lock()
	s.lastIDs = append(s.lastIDs, r.Header.Get("Last-Event-ID"))
	available := s.available
	s.mu.Unlock()
	from := 1
	if last := r.Header.Get("Last-Event-ID"); last != "" {
		fmt.Sscanf(last, "%d", &from)
		from++
	}
	w.Header().Set("Content-Type", "text/event-stream")
	for id, sent := from, 0; id <= available && sent < 2; id, sent = id+1, sent+1 {
		fmt.Fprintf(w, "id: %d\nevent: update\ndata: {\"id\": \"s%d\", \"content\": \"post %d\"}\n\n", id, id, id)
	}
}

const mastodon = `{"transport": "sse", "connect": {"url": "%s/api/v1/streaming/user", "headers": {"Authorization": "Bearer ${secret.token}"}},
  "emit": {"eventId": "msg.data.id", "type": "msg.event"}, "filter": "msg.event == 'update'"}`

// After a drop the stream resumes with Last-Event-ID of the last stored event; nothing is lost or repeated.
func TestSSEResumesWithLastEventID(t *testing.T) {
	src := &stream{available: 3}
	srv := httptest.NewServer(src)
	defer srv.Close()
	sink := testkit.NewSink()
	env := testkit.Env(t, fmt.Sprintf(mastodon, srv.URL), map[string]string{"token": "tok-123456"}, nil, sink)
	for i := 0; i < 2; i++ {
		f := conn.AsFailure(Run(context.Background(), env))
		if f.Code != conn.CodeClosedBySource || f.Fatal {
			t.Fatalf("drop %d: %+v", i, f)
		}
	}
	if ids := strings.Join(sink.IDs(), ","); ids != "s1,s2,s3" || sink.Dups != 0 {
		t.Fatalf("events %s dups %d", ids, sink.Dups)
	}
	if got := strings.Join(src.lastIDs, ","); got != ",2" {
		t.Fatalf("Last-Event-ID headers %q", got)
	}
	if sink.LastState()[LastEventIDKey] != "3" {
		t.Fatalf("cursor %v", sink.LastState())
	}
}

func TestSSEAuthRejected(t *testing.T) {
	srv := httptest.NewServer(&stream{})
	defer srv.Close()
	env := testkit.Env(t, fmt.Sprintf(mastodon, srv.URL), map[string]string{"token": "bad-token-1"}, nil, testkit.NewSink())
	if f := conn.AsFailure(Run(context.Background(), env)); !f.Fatal || f.Code != conn.CodeAuthRejected {
		t.Fatalf("failure %+v", f)
	}
}

// burst sends ten events at once and holds the stream open.
type burst struct{ written chan struct{} }

func (b *burst) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	for id := 1; id <= 10; id++ {
		fmt.Fprintf(w, "id: %d\nevent: update\ndata: {\"id\": \"s%d\"}\n\n", id, id)
	}
	w.(http.Flusher).Flush()
	close(b.written)
	<-r.Context().Done()
}

// Load test: SSE reads on while the API is slow and sends what it read in batches, not one call per event;
// Last-Event-ID moves only after the API stored the event.
func TestSSEBatchesEventsWhileTheAPIIsSlow(t *testing.T) {
	src := &burst{written: make(chan struct{})}
	srv := httptest.NewServer(src)
	defer srv.Close()
	sink := testkit.NewSink()
	sink.Hold()
	env := testkit.Env(t, fmt.Sprintf(mastodon, srv.URL), map[string]string{"token": "tok-123456"}, nil, sink)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, env) }()
	<-src.written
	time.Sleep(200 * time.Millisecond)
	if cursor, ok := env.State()[LastEventIDKey]; ok {
		t.Fatalf("cursor moved to %v before the API stored anything", cursor)
	}
	sink.Release()
	testkit.Eventually(t, 5*time.Second, "ten events stored", func() bool { return len(sink.IDs()) == 10 })
	testkit.Eventually(t, time.Second, "cursor at 10", func() bool { return env.State()[LastEventIDKey] == "10" })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	if sizes := sink.BatchSizes(); len(sizes) > 2 || sink.Dups != 0 {
		t.Fatalf("store calls %v dups %d", sizes, sink.Dups)
	}
	if strings.Join(sink.IDs(), ",") != "s1,s2,s3,s4,s5,s6,s7,s8,s9,s10" {
		t.Fatalf("order %v", sink.IDs())
	}
}

// silent sends headers and then nothing, as a dead source behind a live TCP connection would.
type silent struct{}

func (silent) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

// A stream that stays silent past the idle timeout is a retryable failure, so the supervisor reconnects.
func TestSSEIdleStreamIsRetryableFailure(t *testing.T) {
	old := idleTimeout
	idleTimeout = 200 * time.Millisecond
	defer func() { idleTimeout = old }()
	srv := httptest.NewServer(silent{})
	defer srv.Close()
	env := testkit.Env(t, fmt.Sprintf(mastodon, srv.URL), map[string]string{"token": "tok-123456"}, nil, testkit.NewSink())
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), env) }()
	select {
	case err := <-done:
		f := conn.AsFailure(err)
		if f.Code != conn.CodeClosedBySource || f.Fatal {
			t.Fatalf("failure %+v", f)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a silent stream held the connection past the idle timeout")
	}
}
