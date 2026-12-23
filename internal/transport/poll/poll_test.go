package poll

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/testkit"
)

// updates is a getUpdates-like API: it returns updates after offset-1 and records the offsets asked.
type updates struct {
	mu      sync.Mutex
	offsets []int
	last    int
}

func (u *updates) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/botTOKEN-42/getUpdates") {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	u.mu.Lock()
	u.offsets = append(u.offsets, offset)
	last := u.last
	u.mu.Unlock()
	var result []map[string]any
	for id := max(offset, 1); id <= last; id++ {
		result = append(result, map[string]any{"update_id": id, "message": map[string]any{"text": fmt.Sprint("m", id)}})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result})
}

func telegramDescription(base string) string {
	return `{"transport": "http_poll", "request": {"method": "GET", "url": "` + base + `/bot${secret.token}/getUpdates?timeout=0&offset=${has(state.offset) ? state.offset : 0}"},
	  "format": "json", "everySeconds": 60, "items": "resp.result",
	  "emit": {"eventId": "string(msg.update_id)", "type": "'update'"},
	  "set": {"offset": "items.size() > 0 ? math.greatest(items.map(u, u.update_id)) + 1 : (has(state.offset) ? state.offset : 0)"},
	  "state": {"persist": ["offset"]}}`
}

func runOnce(t *testing.T, env *conn.Env, sink *testkit.Sink, want int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, env) }()
	testkit.Eventually(t, 3*time.Second, "a stored poll", func() bool { return len(sink.IDs()) >= want && len(sink.States) > 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// New items are events, the cursor goes with them, and after a restart the poll goes on from the cursor.
func TestJSONPollCursorSurvivesRestart(t *testing.T) {
	src := &updates{last: 2}
	srv := httptest.NewServer(src)
	defer srv.Close()
	sink := testkit.NewSink()
	secrets := map[string]string{"token": "TOKEN-42"}
	runOnce(t, testkit.Env(t, telegramDescription(srv.URL), secrets, nil, sink), sink, 2)
	if got := sink.LastState()["offset"]; got != int64(3) {
		t.Fatalf("stored cursor %v", sink.LastState())
	}

	src.mu.Lock()
	src.last = 3
	src.mu.Unlock()
	restarted := testkit.Env(t, telegramDescription(srv.URL), secrets, sink.LastState(), sink)
	runOnce(t, restarted, sink, 3)

	if ids := strings.Join(sink.IDs(), ","); ids != "1,2,3" || sink.Dups != 0 {
		t.Fatalf("events %s dups %d", ids, sink.Dups)
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	if src.offsets[0] != 0 || src.offsets[len(src.offsets)-1] != 3 {
		t.Fatalf("offsets %v", src.offsets)
	}
	for _, e := range sink.Events {
		if strings.Contains(fmt.Sprint(e.Data), "TOKEN-42") {
			t.Fatal("token in an event")
		}
	}
}

const rss = `<?xml version="1.0"?><rss version="2.0"><channel><title>Blog</title>%s</channel></rss>`

func item(n int) string {
	return fmt.Sprintf(`<item><title>Post %d</title><link>https://blog.example.com/%d</link><guid>post-%d</guid></item>`, n, n, n)
}

// Feed entries become events once; after a restart the seen entries are not sent again.
func TestFeedPollDeduplicatesAcrossRestart(t *testing.T) {
	var mu sync.Mutex
	body := fmt.Sprintf(rss, item(1)+item(2))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	description := `{"transport": "http_poll", "request": {"method": "GET", "url": "` + srv.URL + `/feed.xml"}, "format": "feed", "everySeconds": 900}`
	sink := testkit.NewSink()
	runOnce(t, testkit.Env(t, description, nil, nil, sink), sink, 2)

	mu.Lock()
	body = fmt.Sprintf(rss, item(2)+item(3))
	mu.Unlock()
	statesBefore := len(sink.States)
	runOnce(t, testkit.Env(t, description, nil, sink.LastState(), sink), sink, 3)
	if ids := strings.Join(sink.IDs(), ","); ids != "post-1,post-2,post-3" || sink.Dups != 0 {
		t.Fatalf("events %s dups %d", ids, sink.Dups)
	}
	if len(sink.States) != statesBefore+1 {
		t.Fatalf("one store per poll, got %d", len(sink.States)-statesBefore)
	}
	if sink.Events[0].Type != "feed.item" || sink.Events[0].Data["title"] != "Post 1" {
		t.Fatalf("event %+v", sink.Events[0])
	}
}

// A 401 is auth_rejected and stops reconnecting; the token is not in the message.
func TestPollAuthRejected(t *testing.T) {
	srv := httptest.NewServer(&updates{})
	defer srv.Close()
	env := testkit.Env(t, telegramDescription(srv.URL), map[string]string{"token": "WRONG-777"}, nil, testkit.NewSink())
	f := conn.AsFailure(Run(context.Background(), env))
	if !f.Fatal || f.Code != conn.CodeAuthRejected || strings.Contains(f.Message, "WRONG-777") {
		t.Fatalf("failure %+v", f)
	}
}
