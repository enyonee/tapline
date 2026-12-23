// Package imap watches a mailbox with IDLE (RFC 2177) or a fallback poll; the cursor is UIDVALIDITY and the last
// UID, the event id `uidvalidity:uid`.
package imap

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sort"
	"strconv"
	"time"

	goimap "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"

	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/transport/fetch"
)

// State keys the transport keeps in the API.
const (
	UIDValidityKey = "$uidvalidity"
	LastUIDKey     = "$last_uid"
	LastDateKey    = "$last_date"
)

// The first start of a connection takes at most FirstStartLimit letters received since its creation, looking at the
// newest FirstStartScan candidates of the day-precise SEARCH.
const (
	FirstStartLimit = 100
	FirstStartScan  = 1000
)

// IdleCheck bounds how long the listener trusts IDLE alone: a server may miss the EXISTS of an idle session (Dovecot
// moves it to imap-hibernate and can lose the wake-up), so IDLE is left and the mailbox is searched for new UIDs at
// least this often, whatever refreshMinutes says.
var IdleCheck = time.Minute

type session struct {
	env     *conn.Env
	spec    *desc.IMAPSpec
	client  *imapclient.Client
	changed chan struct{}
}

// Run logs in, catches up from the cursor and then waits for new mail until ctx ends or the connection fails.
func Run(ctx context.Context, env *conn.Env) error {
	s := &session{env: env, spec: env.Desc.IMAP, changed: make(chan struct{}, 1)}
	env.Status.Set(conn.StatusConnecting)
	if err := s.connect(ctx); err != nil {
		return err
	}
	defer s.client.Close()
	stop := context.AfterFunc(ctx, func() { _ = s.client.Close() })
	defer stop()
	selected, err := s.client.Select(s.spec.Mailbox, nil).Wait()
	if err != nil {
		return conn.Fatal(conn.CodeClosedBySource, "mailbox %q: %s", s.spec.Mailbox, env.Redact(err.Error()))
	}
	if err := s.start(ctx, selected); err != nil {
		return s.ended(ctx, err)
	}
	env.Status.Set(conn.StatusConnected)
	if env.DryRun {
		return nil
	}
	return s.ended(ctx, s.watch(ctx))
}

func (s *session) connect(ctx context.Context) error {
	address := net.JoinHostPort(s.spec.Host, strconv.Itoa(s.spec.Port))
	raw, err := s.env.Guard.DialIMAP(ctx, address, s.spec.TLS == "starttls")
	if err != nil {
		return fetch.DialFailure(s.env, err, conn.CodeClosedBySource)
	}
	options := &imapclient.Options{
		TLSConfig: s.env.Guard.TLSConfig(s.spec.Host),
		UnilateralDataHandler: &imapclient.UnilateralDataHandler{
			Mailbox: func(data *imapclient.UnilateralDataMailbox) {
				if data.NumMessages != nil {
					s.signal()
				}
			},
		},
	}
	if s.spec.TLS == "starttls" {
		s.client, err = imapclient.NewStartTLS(raw, options)
	} else {
		tlsConn := tls.Client(raw, options.TLSConfig)
		if err = tlsConn.HandshakeContext(ctx); err == nil {
			s.client = imapclient.New(tlsConn, options)
		}
	}
	if err != nil {
		_ = raw.Close()
		return conn.Fail(conn.CodeTLSFailed, "%s", s.env.Redact(err.Error()))
	}
	return s.login()
}

func (s *session) login() error {
	vars := s.env.Vars(nil)
	username, err := s.spec.Username.String(vars)
	if err != nil {
		return conn.Fatal(conn.CodeCELRuntime, "connect.username: %s", s.env.Redact(err.Error()))
	}
	password, err := s.spec.Password.String(vars)
	if err != nil {
		return conn.Fatal(conn.CodeCELRuntime, "connect.password: %s", s.env.Redact(err.Error()))
	}
	if err := s.client.Login(username, password).Wait(); err != nil {
		_ = s.client.Close()
		var imapErr *goimap.Error
		if errors.As(err, &imapErr) && imapErr.Type == goimap.StatusResponseTypeNo {
			return conn.Fatal(conn.CodeAuthRejected, "the server refused the login: %s", s.env.Redact(imapErr.Text))
		}
		return conn.Fail(conn.CodeClosedBySource, "login: %s", s.env.Redact(err.Error()))
	}
	return nil
}

func (s *session) signal() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

// start sets the cursor: a new connection starts at the mail received since the owner created it (the newest mail
// when the API does not say when), a changed UIDVALIDITY resyncs by date.
func (s *session) start(ctx context.Context, selected *goimap.SelectData) error {
	state := s.env.State()
	validity, known := cursorInt(state[UIDValidityKey])
	if !known {
		state[UIDValidityKey] = int64(selected.UIDValidity)
		state[LastUIDKey] = int64(selected.UIDNext) - 1
		state[LastDateKey] = time.Now().UTC().Format(time.RFC3339)
		since, err := s.sinceCreation()
		if err != nil {
			return err
		}
		if len(since) == 0 {
			return s.save(ctx, state)
		}
		first := since[0] - 1
		state[LastUIDKey] = int64(first)
		s.env.SetState(state)
		return s.deliverAll(ctx, since, first)
	}
	if validity != int64(selected.UIDValidity) {
		s.env.Status.Warn(conn.Fail(conn.CodeUIDValidity, "UIDVALIDITY changed from %d to %d; resyncing by date", validity, selected.UIDValidity))
		return s.resync(ctx, state, selected.UIDValidity)
	}
	return s.fetchNew(ctx)
}

// sinceCreation is the UIDs of the newest letters (at most FirstStartLimit) received at or after the connection's
// creation: a letter that came before the first SELECT is not lost. SEARCH SINCE has a day's precision, so the
// INTERNALDATE of the candidates decides.
func (s *session) sinceCreation() ([]goimap.UID, error) {
	created := s.env.CreatedAt.Truncate(time.Second)
	if created.IsZero() {
		return nil, nil
	}
	found, err := s.client.UIDSearch(&goimap.SearchCriteria{Since: created.Add(-24 * time.Hour)}, nil).Wait()
	if err != nil {
		return nil, conn.Fail(conn.CodeClosedBySource, "first search: %s", s.env.Redact(err.Error()))
	}
	candidates := found.AllUIDs()
	sort.Slice(candidates, func(i, j int) bool { return candidates[i] < candidates[j] })
	if len(candidates) > FirstStartScan {
		candidates = candidates[len(candidates)-FirstStartScan:]
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	dated, err := s.client.Fetch(goimap.UIDSetNum(candidates...), &goimap.FetchOptions{UID: true, InternalDate: true}).Collect()
	if err != nil {
		return nil, conn.Fail(conn.CodeClosedBySource, "first fetch: %s", s.env.Redact(err.Error()))
	}
	var uids []goimap.UID
	for _, m := range dated {
		if !m.InternalDate.Before(created) {
			uids = append(uids, m.UID)
		}
	}
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	if len(uids) > FirstStartLimit {
		uids = uids[len(uids)-FirstStartLimit:]
	}
	return uids, nil
}

func (s *session) save(ctx context.Context, state map[string]any) error {
	if s.env.DryRun {
		s.env.SetState(state)
		return nil
	}
	if err := s.env.Sink.SaveState(ctx, s.env.Persisted(state)); err != nil {
		return err
	}
	s.env.SetState(state)
	return nil
}

func (s *session) resync(ctx context.Context, state map[string]any, validity uint32) error {
	since := time.Now().Add(-24 * time.Hour)
	if text, ok := state[LastDateKey].(string); ok {
		if parsed, err := time.Parse(time.RFC3339, text); err == nil {
			since = parsed
		}
	}
	found, err := s.client.UIDSearch(&goimap.SearchCriteria{Since: since}, nil).Wait()
	if err != nil {
		return conn.Fail(conn.CodeClosedBySource, "resync search: %s", s.env.Redact(err.Error()))
	}
	state[UIDValidityKey] = int64(validity)
	state[LastUIDKey] = int64(0)
	uids := found.AllUIDs()
	if len(uids) == 0 {
		return s.save(ctx, state)
	}
	s.env.SetState(state)
	return s.deliverAll(ctx, uids, 0)
}

func (s *session) fetchNew(ctx context.Context) error {
	last, _ := cursorInt(s.env.State()[LastUIDKey])
	var set goimap.UIDSet
	set.AddRange(goimap.UID(last+1), 0)
	found, err := s.client.UIDSearch(&goimap.SearchCriteria{UID: []goimap.UIDSet{set}}, nil).Wait()
	if err != nil {
		return conn.Fail(conn.CodeClosedBySource, "search: %s", s.env.Redact(err.Error()))
	}
	return s.deliverAll(ctx, found.AllUIDs(), goimap.UID(last))
}

// watch waits with IDLE, restarting it every refresh or IdleCheck, whichever is sooner, and searching for new UIDs
// after each IDLE; it polls when the server has no IDLE.
func (s *session) watch(ctx context.Context) error {
	if !s.client.Caps().Has(goimap.CapIdle) {
		return s.poll(ctx)
	}
	wait := min(s.spec.Refresh, IdleCheck)
	for {
		idle, err := s.client.Idle()
		if err != nil {
			return conn.Fail(conn.CodeClosedBySource, "idle: %s", s.env.Redact(err.Error()))
		}
		select {
		case <-ctx.Done():
			_ = idle.Close()
			return nil
		case <-s.changed:
		case <-time.After(wait):
		case <-s.client.Closed():
			return conn.Fail(conn.CodeClosedBySource, "the server closed the connection")
		}
		if err := idle.Close(); err != nil {
			return conn.Fail(conn.CodeClosedBySource, "idle: %s", s.env.Redact(err.Error()))
		}
		if err := idle.Wait(); err != nil {
			return conn.Fail(conn.CodeClosedBySource, "idle: %s", s.env.Redact(err.Error()))
		}
		if err := s.fetchNew(ctx); err != nil {
			return err
		}
	}
}

func (s *session) poll(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(s.spec.FallbackPoll):
		}
		if err := s.client.Noop().Wait(); err != nil {
			return conn.Fail(conn.CodeClosedBySource, "noop: %s", s.env.Redact(err.Error()))
		}
		if err := s.fetchNew(ctx); err != nil {
			return err
		}
	}
}

func (s *session) ended(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func cursorInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case int:
		return int64(n), true
	}
	return 0, false
}
