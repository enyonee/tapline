package api

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Concurrent batches reuse a bounded set of connections to the API: at ~1 400 events a second the default client
// (two idle connections per host) opened a socket per call and left tens of thousands in TIME_WAIT.
func TestClientReusesConnectionsUnderConcurrentCalls(t *testing.T) {
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"stored":1,"padding":"` + strings.Repeat("x", 4096) + `"}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	c, err := NewClient(srv.URL, testSecret)
	if err != nil {
		t.Fatal(err)
	}
	const workers, calls = 32, 40
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range calls {
				if _, err := c.Events(context.Background(), EventsRequest{Connection: "c1", Rev: 1, Events: []Event{{ID: "e"}}}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if n := opened.Load(); n > 2*workers {
		t.Fatalf("%d calls opened %d connections, want at most %d", workers*calls, n, 2*workers)
	}
}

// Calls beyond the pool wait for a connection instead of opening more than apiConnections.
func TestClientBoundsConnectionsToTheAPI(t *testing.T) {
	var opened atomic.Int64
	release := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		_, _ = w.Write([]byte(`{}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	c, err := NewClient(srv.URL, testSecret)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range apiConnections + 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.State(context.Background(), StateRequest{Connection: "c1", Rev: 1})
		}()
	}
	time.Sleep(300 * time.Millisecond)
	close(release)
	wg.Wait()
	if n := opened.Load(); n > apiConnections {
		t.Fatalf("opened %d connections, want at most %d", n, apiConnections)
	}
}

// A write answered 204 is taken: SSE saves a cursor without events after every filtered message, and a 204 taken as
// "no change" made the sink retry it forever (load test: SSE stored nothing).
func TestClientTakesNoContentForWrites(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	c, err := NewClient(srv.URL, testSecret)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.State(context.Background(), StateRequest{Connection: "c1", Rev: 1}); err != nil {
		t.Fatalf("state: %v", err)
	}
	if err := c.Status(context.Background(), StatusRequest{}); err != nil {
		t.Fatalf("status: %v", err)
	}
}
