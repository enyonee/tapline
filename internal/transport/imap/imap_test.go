package imap

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	goimap "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/emersion/go-imap/v2/imapserver/imapmemserver"

	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/netguard"
	"github.com/enyonee/tapline/internal/testkit"
)

type literal struct{ *bytes.Reader }

func (l literal) Size() int64 { return int64(l.Len()) }

type mailServer struct {
	user  *imapmemserver.User
	port  int
	roots *x509.CertPool
}

// mutedIdle is a session whose IDLE never sends EXISTS, like a Dovecot IDLE session moved to imap-hibernate that
// misses the wake-up: the new mail shows only on the next command.
type mutedIdle struct{ imapserver.Session }

func (mutedIdle) Idle(_ *imapserver.UpdateWriter, stop <-chan struct{}) error {
	<-stop
	return nil
}

// newMailServer is a go-imap server with IDLE over implicit TLS and a certificate the guard trusts.
func newMailServer(t *testing.T) *mailServer {
	t.Helper()
	return newMailServerIdle(t, false)
}

func newMailServerIdle(t *testing.T, muted bool) *mailServer {
	t.Helper()
	certSource := httptest.NewUnstartedServer(http.NotFoundHandler())
	certSource.StartTLS()
	cert := certSource.TLS.Certificates[0]
	roots := certSource.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	certSource.Close()

	mem := imapmemserver.New()
	user := imapmemserver.NewUser("agent@example.com", "app-password-1")
	if err := user.Create("INBOX", nil); err != nil {
		t.Fatal(err)
	}
	mem.AddUser(user)
	srv := imapserver.New(&imapserver.Options{
		NewSession: func(*imapserver.Conn) (imapserver.Session, *imapserver.GreetingData, error) {
			if muted {
				return mutedIdle{mem.NewSession()}, nil, nil
			}
			return mem.NewSession(), nil, nil
		},
		Caps:         goimap.CapSet{goimap.CapIMAP4rev1: {}, goimap.CapIdle: {}},
		InsecureAuth: true,
		Logger:       log.New(&bytes.Buffer{}, "", 0),
	})
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	n, _ := strconv.Atoi(port)
	return &mailServer{user: user, port: n, roots: roots}
}

func (m *mailServer) deliver(t *testing.T, subject string) {
	t.Helper()
	raw := "From: Alice <alice@example.org>\r\nTo: agent@example.com\r\nSubject: " + subject +
		"\r\nMessage-ID: <" + subject + "@example.org>\r\n\r\nHello, " + subject + "\r\n"
	if _, err := m.user.Append("INBOX", literal{bytes.NewReader([]byte(raw))}, &goimap.AppendOptions{}); err != nil {
		t.Fatal(err)
	}
}

func (m *mailServer) deliverAt(t *testing.T, subject string, received time.Time) {
	t.Helper()
	raw := "From: Alice <alice@example.org>\r\nTo: agent@example.com\r\nSubject: " + subject +
		"\r\nMessage-ID: <" + subject + "@example.org>\r\n\r\nHello, " + subject + "\r\n"
	if _, err := m.user.Append("INBOX", literal{bytes.NewReader([]byte(raw))}, &goimap.AppendOptions{Time: received}); err != nil {
		t.Fatal(err)
	}
}

func (m *mailServer) description() string {
	return fmt.Sprintf(`{"transport": "imap", "connect": {"host": "127.0.0.1", "port": %d, "tls": "implicit",
	  "username": "${secret.user}", "password": "${secret.password}", "mailbox": "INBOX"}, "bodyPreviewKb": 1}`, m.port)
}

func (m *mailServer) env(t *testing.T, password string, stored map[string]any, sink *testkit.Sink) *conn.Env {
	env := testkit.Env(t, m.description(), map[string]string{"user": "agent@example.com", "password": password}, stored, sink)
	env.Guard = netguard.New(netguard.AllowPrivateForTests(), netguard.WithRootsForTests(m.roots))
	return env
}

func start(env *conn.Env) (cancel func() error) {
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, env) }()
	return func() error { stop(); return <-done }
}

// A new letter is an event `uidvalidity:uid` with a preview; after a restart nothing repeats; a changed
// UIDVALIDITY warns `uidvalidity_changed` and resyncs.
func TestIMAPIdleCursorRestartAndUIDValidity(t *testing.T) {
	m := newMailServer(t)
	m.deliver(t, "old")
	sink := testkit.NewSink()
	env := m.env(t, "app-password-1", nil, sink)
	stop := start(env)
	testkit.Eventually(t, 3*time.Second, "the starting cursor", func() bool { return sink.LastState() != nil })
	m.deliver(t, "first")
	testkit.Eventually(t, 3*time.Second, "the first letter", func() bool { return len(sink.IDs()) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	e := sink.Events[0]
	if e.ID != "1:2" || e.Type != "email.received" || e.Data["subject"] != "first" || !strings.Contains(fmt.Sprint(e.Data["preview"]), "Hello, first") {
		t.Fatalf("event %+v", e)
	}
	if from := fmt.Sprint(e.Data["from"]); !strings.Contains(from, "alice@example.org") {
		t.Fatalf("from %s", from)
	}

	m.deliver(t, "while-down")
	stop = start(m.env(t, "app-password-1", sink.LastState(), sink))
	testkit.Eventually(t, 3*time.Second, "the letter that came while down", func() bool { return len(sink.IDs()) == 2 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	if err := m.user.Delete("INBOX"); err != nil {
		t.Fatal(err)
	}
	if err := m.user.Create("INBOX", nil); err != nil {
		t.Fatal(err)
	}
	m.deliver(t, "after-reset")
	restarted := m.env(t, "app-password-1", sink.LastState(), sink)
	stop = start(restarted)
	testkit.Eventually(t, 3*time.Second, "the resynced letter", func() bool { return len(sink.IDs()) == 3 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if ids := strings.Join(sink.IDs(), ","); ids != "1:2,1:3,2:1" || sink.Dups != 0 {
		t.Fatalf("events %s dups %d", ids, sink.Dups)
	}
	status, _ := restarted.Status.Snapshot(false)
	if status.LastError == nil || status.LastError.Code != conn.CodeUIDValidity {
		t.Fatalf("status %+v", status)
	}
}

// A letter that comes between the connection's creation and its first SELECT is not lost: the first start takes
// the letters received since the creation, not the ones before it.
func TestIMAPFirstStartTakesLettersSinceCreation(t *testing.T) {
	m := newMailServer(t)
	m.deliverAt(t, "before", time.Now().Add(-2*time.Hour))
	created := time.Now().Add(-time.Minute)
	m.deliverAt(t, "between", time.Now())
	sink := testkit.NewSink()
	env := m.env(t, "app-password-1", nil, sink)
	env.CreatedAt = created
	stop := start(env)
	testkit.Eventually(t, 3*time.Second, "the letter since the creation", func() bool { return len(sink.IDs()) == 1 })
	m.deliver(t, "after")
	testkit.Eventually(t, 3*time.Second, "the next letter", func() bool { return len(sink.IDs()) == 2 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if ids := strings.Join(sink.IDs(), ","); ids != "1:2,1:3" || sink.Events[0].Data["subject"] != "between" {
		t.Fatalf("events %s %+v", ids, sink.Events[0].Data["subject"])
	}
}

// A server that misses the EXISTS of an IDLE session (Dovecot imap-hibernate) delays the letter at most IdleCheck,
// not the owner's refreshMinutes: the listener leaves IDLE and looks for new UIDs itself.
func TestIMAPIdleWithoutExistsChecksTheMailbox(t *testing.T) {
	saved := IdleCheck
	IdleCheck = 300 * time.Millisecond
	t.Cleanup(func() { IdleCheck = saved })
	m := newMailServerIdle(t, true)
	sink := testkit.NewSink()
	env := m.env(t, "app-password-1", nil, sink)
	env.CreatedAt = time.Now()
	stop := start(env)
	testkit.Eventually(t, 3*time.Second, "the starting cursor", func() bool { return sink.LastState() != nil })
	time.Sleep(100 * time.Millisecond)
	m.deliver(t, "silent")
	testkit.Eventually(t, 3*time.Second, "the letter without EXISTS", func() bool { return len(sink.IDs()) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if ids := strings.Join(sink.IDs(), ","); ids != "1:1" || sink.Dups != 0 {
		t.Fatalf("events %s dups %d", ids, sink.Dups)
	}
}

// IMAP NO on login is `auth_rejected` and the password is not in the message.
func TestIMAPAuthRejected(t *testing.T) {
	m := newMailServer(t)
	f := conn.AsFailure(Run(context.Background(), m.env(t, "wrong-password-9", nil, testkit.NewSink())))
	if !f.Fatal || f.Code != conn.CodeAuthRejected || strings.Contains(f.Message, "wrong-password-9") {
		t.Fatalf("failure %+v", f)
	}
}

// A large backlog is fetched and stored in batches of at most 100 UIDs, not collected whole.
func TestIMAPBacklogFetchedInBatches(t *testing.T) {
	m := newMailServer(t)
	for i := 0; i < 250; i++ {
		m.deliver(t, fmt.Sprintf("m%d", i))
	}
	sink := testkit.NewSink()
	stop := start(m.env(t, "app-password-1", map[string]any{UIDValidityKey: int64(1), LastUIDKey: int64(0)}, sink))
	testkit.Eventually(t, 10*time.Second, "the whole backlog", func() bool { return len(sink.IDs()) == 250 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	batches := sink.BatchSizes()
	if len(batches) < 3 {
		t.Fatalf("batches %v", batches)
	}
	for _, n := range batches {
		if n > 100 {
			t.Fatalf("a batch of %d, batches %v", n, batches)
		}
	}
	if state := sink.LastState(); state[LastUIDKey] != int64(250) {
		t.Fatalf("state %+v", state)
	}
}
