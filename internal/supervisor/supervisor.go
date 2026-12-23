// Package supervisor keeps the held connections equal to the API's desired state: it long-polls the revision,
// starts, restarts and stops connections, reports their statuses and routes `connection_send` to the session.
package supervisor

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/netguard"
)

// stopWait bounds how long a removed connection may take to close (at most 5 s).
const stopWait = 4 * time.Second

// API is what the supervisor calls.
type API interface {
	conn.EventsAPI
	Desired(ctx context.Context, rev int64) (api.DesiredState, bool, error)
	Secrets(ctx context.Context, connection string, rev int64) (api.SecretsAnswer, error)
	Status(ctx context.Context, req api.StatusRequest) error
}

// Limits protect the listener from one tenant.
type Limits struct {
	ConnectionsPerTenant int
	Connections          int
}

// Supervisor owns every held connection of the process.
type Supervisor struct {
	api    API
	guard  *netguard.Guard
	log    *slog.Logger
	limits Limits

	mu       sync.Mutex
	running  map[string]*running
	sends    *sendCache
	lastSync atomic.Int64
	wake     chan struct{}
}

// New builds a supervisor.
func New(client API, guard *netguard.Guard, log *slog.Logger, limits Limits) *Supervisor {
	return &Supervisor{
		api: client, guard: guard, log: log, limits: limits,
		running: map[string]*running{}, sends: newSendCache(), wake: make(chan struct{}, 1),
	}
}

// Ready is true while the desired state was read within the last two waits.
func (s *Supervisor) Ready() bool {
	last := s.lastSync.Load()
	return last != 0 && time.Since(time.Unix(0, last)) < 2*(api.DesiredWaitSeconds+30)*time.Second
}

// Run follows the desired state until ctx ends, then stops every connection.
func (s *Supervisor) Run(ctx context.Context) {
	go s.reportStatuses(ctx)
	defer s.stopAll()
	var rev int64
	failures := 0
	for ctx.Err() == nil {
		state, changed, err := s.api.Desired(ctx, rev)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			s.log.Warn("desired state unavailable", "event", "tapline_desired_failed", "error", err.Error())
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(min(failures, 30)) * time.Second):
			}
			continue
		}
		failures = 0
		s.lastSync.Store(time.Now().UnixNano())
		if changed {
			rev = state.Rev
			s.reconcile(ctx, state.Connections)
		}
	}
}

func (s *Supervisor) reconcile(ctx context.Context, desired []api.DesiredConnection) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keep := map[string]bool{}
	perTenant := map[string]int{}
	held := 0
	for _, dc := range desired {
		limit := s.limits.ConnectionsPerTenant
		if dc.TenantListenerLimit != nil {
			limit = *dc.TenantListenerLimit
		}
		limited := perTenant[dc.TenantID] >= limit || held >= s.limits.Connections
		keep[dc.ID] = true
		if limited {
			s.log.Warn("connection over the limit", "event", "tapline_limit", "connection", dc.ID, "tenant", dc.TenantID)
		} else {
			perTenant[dc.TenantID]++
			held++
		}
		if r, ok := s.running[dc.ID]; ok && r.rev == dc.Rev && r.limited == limited {
			continue
		}
		s.stopLocked(dc.ID)
		if limited {
			s.limitLocked(dc, limit)
			continue
		}
		s.startLocked(ctx, dc)
	}
	for id := range s.running {
		if !keep[id] {
			s.stopLocked(id)
		}
	}
}

// limitLocked registers a connection the listener does not hold, so its refusal reaches the API as a status.
func (s *Supervisor) limitLocked(dc api.DesiredConnection, limit int) {
	r := &running{rev: dc.Rev, tenant: dc.TenantID, cancel: func() {}, done: make(chan struct{}), tracker: conn.NewTracker(dc.ID, s.poke), limited: true}
	close(r.done)
	r.tracker.Failed(conn.StatusError, conn.Fatal(conn.CodeConnectionLimit, "the tenant may hold %d listener connections, or the listener is full", limit))
	s.running[dc.ID] = r
}

func (s *Supervisor) startLocked(ctx context.Context, dc api.DesiredConnection) {
	connCtx, cancel := context.WithCancel(ctx)
	r := &running{rev: dc.Rev, tenant: dc.TenantID, cancel: cancel, done: make(chan struct{}), tracker: conn.NewTracker(dc.ID, s.poke)}
	s.running[dc.ID] = r
	if !s.prepare(connCtx, r, dc) {
		close(r.done)
		return
	}
	go s.hold(connCtx, r, dc)
}

func (s *Supervisor) stopLocked(id string) {
	r, ok := s.running[id]
	if !ok {
		return
	}
	delete(s.running, id)
	r.cancel()
	select {
	case <-r.done:
	case <-time.After(stopWait):
		s.log.Warn("connection slow to stop", "event", "tapline_stop_slow", "connection", id)
	}
}

func (s *Supervisor) stopAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.running {
		s.stopLocked(id)
	}
}

func (s *Supervisor) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Statuses is a snapshot of every held connection (for tests and the report).
func (s *Supervisor) Statuses() map[string]api.Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]api.Status{}
	for id, r := range s.running {
		out[id], _ = r.tracker.Snapshot(false)
	}
	return out
}

func (s *Supervisor) lookup(id string) (*running, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.running[id]
	return r, ok
}
