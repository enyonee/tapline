package supervisor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/netguard"
	"github.com/enyonee/tapline/internal/testkit"
)

// fakeAPI is the internal API: desired states are pushed by the test, everything posted is recorded.
type fakeAPI struct {
	desired chan api.DesiredState
	stale   atomic.Bool

	mu       sync.Mutex
	events   []api.EventsRequest
	secrets  []int64
	statuses []api.Status
}

func newFakeAPI() *fakeAPI { return &fakeAPI{desired: make(chan api.DesiredState, 4)} }

func (f *fakeAPI) Desired(ctx context.Context, _ int64) (api.DesiredState, bool, error) {
	select {
	case <-ctx.Done():
		return api.DesiredState{}, false, ctx.Err()
	case state := <-f.desired:
		return state, true, nil
	}
}

func (f *fakeAPI) Secrets(_ context.Context, _ string, rev int64) (api.SecretsAnswer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.secrets = append(f.secrets, rev)
	return api.SecretsAnswer{Secrets: map[string]string{"token": "TOKEN-42"}}, nil
}

func (f *fakeAPI) Events(_ context.Context, req api.EventsRequest) (api.EventsAnswer, error) {
	if f.stale.Load() {
		return api.EventsAnswer{}, api.ErrStaleRev
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, req)
	return api.EventsAnswer{Stored: len(req.Events)}, nil
}

func (f *fakeAPI) State(context.Context, api.StateRequest) error { return nil }

func (f *fakeAPI) Status(_ context.Context, req api.StatusRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses = append(f.statuses, req.Statuses...)
	return nil
}

func (f *fakeAPI) secretCalls() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64{}, f.secrets...)
}

func (f *fakeAPI) eventRevs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var revs []int64
	for _, req := range f.events {
		revs = append(revs, req.Rev)
	}
	return revs
}

// feed answers every poll with `items` JSON items; a wrong token gets 401.
type feed struct {
	items int
	calls atomic.Int32
}

func (s *feed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.calls.Add(1)
	if r.Header.Get("Authorization") != "Bearer TOKEN-42" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var items []map[string]any
	for i := 1; i <= s.items; i++ {
		items = append(items, map[string]any{"id": i, "text": strings.Repeat("x", 10)})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
}

func pollDescription(url, auth string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"transport": "http_poll", "request": {"method": "GET", "url": %q, "headers": {"Authorization": %q}},
	  "format": "json", "everySeconds": 60, "items": "resp.items", "emit": {"eventId": "string(msg.id)", "type": "'item'"}}`, url, auth))
}

func connection(id string, rev int64, url, auth string) api.DesiredConnection {
	return api.DesiredConnection{ID: id, TenantID: "t1", Rev: rev, Description: pollDescription(url, auth), SecretNames: []string{"token"}}
}

func start(t *testing.T, client API, guard *netguard.Guard) *Supervisor {
	t.Helper()
	s := New(client, guard, slog.New(slog.DiscardHandler), Limits{ConnectionsPerTenant: 10, Connections: 100})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return s
}

func testGuard() *netguard.Guard { return netguard.New(netguard.AllowPrivateForTests()) }

// The held connections follow the desired state: a new revision restarts the connection, a removed one stops.
func TestReconcileFollowsDesiredState(t *testing.T) {
	source := &feed{items: 2}
	srv := httptest.NewServer(source)
	defer srv.Close()
	fake := newFakeAPI()
	s := start(t, fake, testGuard())

	fake.desired <- api.DesiredState{Rev: 1, Connections: []api.DesiredConnection{connection("c1", 1, srv.URL, "Bearer ${secret.token}")}}
	testkit.Eventually(t, 3*time.Second, "events of rev 1", func() bool { return len(fake.eventRevs()) == 1 })
	fake.desired <- api.DesiredState{Rev: 2, Connections: []api.DesiredConnection{connection("c1", 2, srv.URL, "Bearer ${secret.token}")}}
	testkit.Eventually(t, 3*time.Second, "events of rev 2", func() bool { return len(fake.eventRevs()) == 2 })
	if revs := fake.eventRevs(); revs[0] != 1 || revs[1] != 2 {
		t.Fatalf("event revisions %v", revs)
	}
	fake.desired <- api.DesiredState{Rev: 3}
	testkit.Eventually(t, 3*time.Second, "the connection stopped", func() bool { return len(s.Statuses()) == 0 })
	if got := fake.secretCalls(); len(got) != 2 || got[1] != 2 {
		t.Fatalf("secrets asked for %v", got)
	}
}

// On 409 `stale_rev` the listener closes the connection and does not reconnect it.
func TestStaleRevClosesConnection(t *testing.T) {
	source := &feed{items: 1}
	srv := httptest.NewServer(source)
	defer srv.Close()
	fake := newFakeAPI()
	fake.stale.Store(true)
	s := start(t, fake, testGuard())
	fake.desired <- api.DesiredState{Rev: 1, Connections: []api.DesiredConnection{connection("c1", 1, srv.URL, "Bearer ${secret.token}")}}
	testkit.Eventually(t, 3*time.Second, "the stale connection closed", func() bool {
		r, ok := s.lookup("c1")
		return ok && r.stale.Load()
	})
	time.Sleep(1500 * time.Millisecond)
	if calls := source.calls.Load(); calls != 1 || len(fake.secretCalls()) != 1 {
		t.Fatalf("source polled %d times, secrets asked %d times after stale_rev", calls, len(fake.secretCalls()))
	}
	s.reportOnce(context.Background())
	if len(fake.statuses) != 0 {
		t.Fatalf("a stale connection must not report its status: %+v", fake.statuses)
	}
}

// A rejected credential is status `error` `auth_rejected` without the secret, and no reconnects follow.
func TestFatalFailureIsReportedOnce(t *testing.T) {
	source := &feed{items: 1}
	srv := httptest.NewServer(source)
	defer srv.Close()
	fake := newFakeAPI()
	s := start(t, fake, testGuard())
	fake.desired <- api.DesiredState{Rev: 1, Connections: []api.DesiredConnection{connection("c1", 1, srv.URL, "Token ${secret.token}")}}
	testkit.Eventually(t, 3*time.Second, "status error", func() bool { return s.Statuses()["c1"].Status == conn.StatusError })
	time.Sleep(1500 * time.Millisecond)
	s.reportOnce(context.Background())
	if len(fake.statuses) != 1 {
		t.Fatalf("statuses %+v", fake.statuses)
	}
	got := fake.statuses[0]
	if got.LastError == nil || got.LastError.Code != conn.CodeAuthRejected || strings.Contains(got.LastError.Message, "TOKEN-42") {
		t.Fatalf("status %+v", got.LastError)
	}
	if calls := source.calls.Load(); calls != 1 {
		t.Fatalf("a fatal failure was retried: %d polls", calls)
	}
}

// A stored description with an unsupported transport (whatsapp) is not held: status error,
// no secrets are read and nothing is dialed.
func TestStoredWhatsAppListenerIsAnErrorNotHeld(t *testing.T) {
	fake := newFakeAPI()
	s := start(t, fake, testGuard())
	stored := api.DesiredConnection{ID: "wa", TenantID: "t1", Rev: 1, Description: json.RawMessage(`{"transport": "whatsapp", "pairing": "qr"}`)}
	fake.desired <- api.DesiredState{Rev: 1, Connections: []api.DesiredConnection{stored}}
	testkit.Eventually(t, 3*time.Second, "status error", func() bool { return s.Statuses()["wa"].Status == conn.StatusError })
	if e := s.Statuses()["wa"].LastError; e == nil || !strings.Contains(e.Message, "listener.transport") {
		t.Fatalf("last error %+v", e)
	}
	if calls := fake.secretCalls(); len(calls) != 0 {
		t.Fatalf("secrets read for a refused description: %v", calls)
	}
}

// A name that resolves into a private network after registration is refused at connect.
func TestPrivateAddressRefusedAtConnect(t *testing.T) {
	guard := netguard.New(netguard.WithPorts(443), netguard.WithLookup(func(context.Context, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("10.1.2.3")}, nil
	}))
	fake := newFakeAPI()
	s := start(t, fake, guard)
	fake.desired <- api.DesiredState{Rev: 1, Connections: []api.DesiredConnection{connection("c1", 1, "https://rebind.example.com/items", "Bearer ${secret.token}")}}
	testkit.Eventually(t, 3*time.Second, "status error", func() bool { return s.Statuses()["c1"].Status == conn.StatusError })
	if e := s.Statuses()["c1"].LastError; e == nil || e.Code != conn.CodeNotPublic {
		t.Fatalf("last error %+v", e)
	}
}

// A repeated requestId does not send twice; another revision is `stale_rev`.
func TestSendOncePerRequestID(t *testing.T) {
	s := New(newFakeAPI(), testGuard(), slog.New(slog.DiscardHandler), Limits{ConnectionsPerTenant: 1, Connections: 1})
	var sent atomic.Int32
	env := &conn.Env{}
	env.SetSender(func(context.Context, api.Send) api.SendAnswer {
		sent.Add(1)
		time.Sleep(50 * time.Millisecond)
		return api.SendAnswer{Outcome: "sent"}
	})
	s.running["c1"] = &running{rev: 2, env: env, done: make(chan struct{})}
	var wg sync.WaitGroup
	answers := make([]api.SendAnswer, 3)
	for i := range answers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			answers[i], _ = s.Send(context.Background(), api.SendRequest{Connection: "c1", Rev: 2, RequestID: "r1", Payload: api.Send{Text: "hi"}})
		}(i)
	}
	wg.Wait()
	if sent.Load() != 1 || answers[0].Outcome != "sent" || answers[2].Outcome != "sent" {
		t.Fatalf("sent %d times, answers %+v", sent.Load(), answers)
	}
	if _, err := s.Send(context.Background(), api.SendRequest{Connection: "c1", Rev: 1, RequestID: "r2"}); err != ErrStale {
		t.Fatalf("old revision: %v", err)
	}
	env.SetSender(nil)
	answer, _ := s.Send(context.Background(), api.SendRequest{Connection: "c1", Rev: 2, RequestID: "r3"})
	if answer.Outcome != "not_sent" {
		t.Fatalf("no session: %+v", answer)
	}
}

// A dry run gives steps and at most three sample events, and posts nothing to the API.
func TestDryRunSamplesWithoutStoring(t *testing.T) {
	source := &feed{items: 5}
	srv := httptest.NewServer(source)
	defer srv.Close()
	fake := newFakeAPI()
	s := New(fake, testGuard(), slog.New(slog.DiscardHandler), Limits{})
	answer := s.DryRun(context.Background(), api.TestRequest{Description: pollDescription(srv.URL, "Bearer ${secret.token}"), Secrets: map[string]string{"token": "TOKEN-42"}})
	if !answer.OK || len(answer.Sample) != 3 || len(answer.Steps) < 3 {
		t.Fatalf("answer %+v", answer)
	}
	if len(fake.eventRevs()) != 0 || len(fake.secretCalls()) != 0 {
		t.Fatal("a dry run must not reach the API")
	}
	bad := s.DryRun(context.Background(), api.TestRequest{Description: pollDescription(srv.URL, "Token ${secret.token}"), Secrets: map[string]string{"token": "TOKEN-42"}})
	if bad.OK || !strings.Contains(bad.Steps[len(bad.Steps)-1].Detail, conn.CodeAuthRejected) || strings.Contains(fmt.Sprint(bad), "TOKEN-42") {
		t.Fatalf("rejected dry run %+v", bad)
	}
}

// The tenant's limit comes from the desired state; a connection over it is `error`
// `connection_limit` (not held, not silent), the env is only the fallback and `Connections` the ceiling.
func TestTenantLimitFromDesiredState(t *testing.T) {
	three := 3
	fake := newFakeAPI()
	s := New(fake, testGuard(), slog.New(slog.DiscardHandler), Limits{ConnectionsPerTenant: 10, Connections: 100})
	var list []api.DesiredConnection
	for i := 1; i <= 4; i++ {
		c := connection(fmt.Sprintf("c%d", i), 1, "https://example.com/items", "Bearer ${secret.token}")
		c.TenantListenerLimit = &three
		list = append(list, c)
	}
	s.reconcile(context.Background(), list)
	t.Cleanup(s.stopAll)
	st := s.Statuses()
	if st["c4"].Status != conn.StatusError || st["c4"].LastError == nil || st["c4"].LastError.Code != conn.CodeConnectionLimit {
		t.Fatalf("c4 %+v", st["c4"])
	}
	for _, id := range []string{"c1", "c2", "c3"} {
		if st[id].Status == conn.StatusError {
			t.Fatalf("%s must be held: %+v", id, st[id])
		}
	}
	// A raised limit (new revision) lets it in; without the field the env fallback (10) applies.
	for i := range list {
		list[i].TenantListenerLimit, list[i].Rev = nil, 2
	}
	s.reconcile(context.Background(), list)
	if got := s.Statuses()["c4"]; got.Status == conn.StatusError {
		t.Fatalf("c4 under the fallback limit: %+v", got)
	}
}

func TestTotalCeilingIsReportedNotSilent(t *testing.T) {
	s := New(newFakeAPI(), testGuard(), slog.New(slog.DiscardHandler), Limits{ConnectionsPerTenant: 10, Connections: 1})
	s.reconcile(context.Background(), []api.DesiredConnection{
		connection("c1", 1, "https://example.com/items", "Bearer ${secret.token}"),
		connection("c2", 1, "https://example.com/items", "Bearer ${secret.token}"),
	})
	t.Cleanup(s.stopAll)
	if e := s.Statuses()["c2"].LastError; e == nil || e.Code != conn.CodeConnectionLimit {
		t.Fatalf("c2 %+v", s.Statuses()["c2"])
	}
}

// A connection the owner paused or removed leaves the desired state; the held request to the source is
// cancelled at once and in any case within 5 s, even while the source keeps the answer back.
func TestRemovedConnectionClosesWithinFiveSeconds(t *testing.T) {
	started := make(chan struct{}, 1)
	closed := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-r.Context().Done()
		closed <- struct{}{}
	}))
	defer srv.Close()
	fake := newFakeAPI()
	s := start(t, fake, testGuard())

	fake.desired <- api.DesiredState{Rev: 1, Connections: []api.DesiredConnection{connection("c1", 1, srv.URL, "Bearer ${secret.token}")}}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("the connection never reached the source")
	}
	removed := time.Now()
	fake.desired <- api.DesiredState{Rev: 2}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the held request was not closed within 5 s of the removal")
	}
	if took := time.Since(removed); took > 5*time.Second {
		t.Fatalf("closed after %v", took)
	}
	testkit.Eventually(t, 5*time.Second, "the connection left the statuses", func() bool { return len(s.Statuses()) == 0 })
}

// The creation time of the desired state reaches the transport: the IMAP first start reads the mail since then.
func TestCreationTimeReachesTheConnection(t *testing.T) {
	s := New(newFakeAPI(), testGuard(), slog.New(slog.DiscardHandler), Limits{ConnectionsPerTenant: 10, Connections: 100})
	dc := connection("c1", 1, "https://example.org/feed", "Bearer ${secret.token}")
	dc.CreatedAt = "2026-12-18T10:20:30.456Z"
	r := &running{rev: 1, tenant: "t1", cancel: func() {}, done: make(chan struct{}), tracker: conn.NewTracker("c1", func() {})}
	if !s.prepare(context.Background(), r, dc) {
		t.Fatal("the connection was not prepared")
	}
	if want := time.Date(2026, 12, 18, 10, 20, 30, 456_000_000, time.UTC); !r.env.CreatedAt.Equal(want) {
		t.Fatalf("created at %v", r.env.CreatedAt)
	}
}
