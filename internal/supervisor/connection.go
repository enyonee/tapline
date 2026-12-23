package supervisor

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v5"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/metrics"
)

// stableAfter resets the backoff: a connection that held this long failed for a new reason.
const stableAfter = time.Minute

// running is one held connection of the current revision.
type running struct {
	rev     int64
	tenant  string
	env     *conn.Env
	tracker *conn.Tracker
	cancel  context.CancelFunc
	done    chan struct{}
	stale   atomic.Bool
	// limited: not held, over the tenant's limit or the process ceiling; reported as `error` `connection_limit`.
	limited bool
}

// closeStale ends a connection the API no longer knows at this revision (409 `stale_rev`).
func (r *running) closeStale() {
	r.stale.Store(true)
	r.cancel()
}

// prepare builds the connection's environment; a description that no longer passes is an error status.
func (s *Supervisor) prepare(ctx context.Context, r *running, dc api.DesiredConnection) bool {
	log := s.log.With("connection", dc.ID, "tenant", dc.TenantID, "rev", dc.Rev)
	d, issues := desc.Parse(ctx, dc.Description, dc.SecretNames, desc.Checker{Guard: s.guard})
	if len(issues) > 0 {
		r.tracker.Failed(conn.StatusError, conn.Fatal(conn.CodeCELRuntime, "the description no longer passes: %s %s", issues[0].Field, issues[0].Code))
		return false
	}
	sink := conn.NewAPISink(s.api, dc.ID, dc.Rev, dc.State)
	sink.OnRetry = func(err error) {
		metrics.APIErrors.WithLabelValues("events").Inc()
		log.Warn("api store retry", "event", "tapline_store_retry", "error", err.Error())
	}
	sink.OnDrop = func(f *conn.Failure) {
		log.Warn("event above the API limit dropped", "event", "tapline_event_too_large", "code", f.Code)
		r.tracker.Warn(f)
	}
	r.env = &conn.Env{
		ID: dc.ID, TenantID: dc.TenantID, Rev: dc.Rev, Desc: d, Guard: s.guard,
		Sink: countingSink{Sink: sink, transport: d.Transport, stale: r.closeStale}, Status: r.tracker, Log: log,
	}
	if created, err := time.Parse(time.RFC3339Nano, dc.CreatedAt); err == nil {
		r.env.CreatedAt = created
	}
	if err := r.env.Init(dc.State); err != nil {
		r.tracker.Failed(conn.StatusError, conn.AsFailure(err))
		return false
	}
	return true
}

// hold runs one connection: secrets on every attempt, backoff between attempts, no reconnect after a fatal failure.
func (s *Supervisor) hold(ctx context.Context, r *running, dc api.DesiredConnection) {
	defer close(r.done)
	d, log := r.env.Desc, r.env.Log
	policy := backoff.NewExponentialBackOff()
	policy.InitialInterval, policy.MaxInterval = time.Second, 5*time.Minute
	for ctx.Err() == nil {
		started := time.Now()
		err := s.attempt(ctx, r.env, dc)
		if errors.Is(err, api.ErrStaleRev) {
			r.closeStale()
		}
		if ctx.Err() != nil {
			return
		}
		f := conn.AsFailure(err)
		metrics.Failures.WithLabelValues(d.Transport, f.Code).Inc()
		log.Warn("connection ended", "event", "tapline_connection_failed", "code", f.Code, "fatal", f.Fatal, "message", r.env.Redact(f.Message))
		if f.Fatal {
			r.tracker.Failed(conn.StatusError, f)
			<-ctx.Done()
			return
		}
		r.tracker.Failed(conn.StatusBackoff, f)
		if time.Since(started) > stableAfter {
			policy.Reset()
		}
		wait := policy.NextBackOff()
		if retry := time.Duration(f.RetryAfterSeconds) * time.Second; retry > wait {
			wait = retry
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		r.tracker.Reconnected()
	}
}

func (s *Supervisor) attempt(ctx context.Context, env *conn.Env, dc api.DesiredConnection) error {
	secrets, err := s.api.Secrets(ctx, dc.ID, dc.Rev)
	if err != nil {
		if errors.Is(err, api.ErrStaleRev) {
			return err
		}
		metrics.APIErrors.WithLabelValues("secrets").Inc()
		return conn.Fail(conn.CodeClosedBySource, "the API did not give the secrets: %s", err.Error())
	}
	env.Secrets = secrets.Secrets
	return Transports[env.Desc.Transport](ctx, env)
}

// countingSink counts what the API did with posted events.
type countingSink struct {
	conn.Sink
	transport string
	stale     func()
}

func (c countingSink) Store(ctx context.Context, events []api.Event, state map[string]any) (api.EventsAnswer, error) {
	answer, err := c.Sink.Store(ctx, events, state)
	if err == nil {
		metrics.Events.WithLabelValues(c.transport, "stored").Add(float64(answer.Stored))
		metrics.Events.WithLabelValues(c.transport, "duplicate").Add(float64(answer.Duplicate))
		metrics.Events.WithLabelValues(c.transport, "deferred").Add(float64(answer.Deferred))
	}
	c.closeIfStale(err)
	return answer, err
}

func (c countingSink) SaveState(ctx context.Context, state map[string]any) error {
	err := c.Sink.SaveState(ctx, state)
	c.closeIfStale(err)
	return err
}

func (c countingSink) closeIfStale(err error) {
	if errors.Is(err, api.ErrStaleRev) {
		c.stale()
	}
}
