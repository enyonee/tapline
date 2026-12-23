package conn

import (
	"sync"
	"time"

	"github.com/enyonee/tapline/internal/api"
)

// Status names of the receiver protocol.
const (
	StatusPending    = "pending"
	StatusConnecting = "connecting"
	StatusConnected  = "connected"
	StatusBackoff    = "backoff"
	StatusError      = "error"
	StatusStopped    = "stopped"
)

// Tracker keeps one connection's status and hourly counters; Snapshot is what the API receives.
type Tracker struct {
	mu         sync.Mutex
	connection string
	status     string
	since      time.Time
	lastEvent  time.Time
	lastError  *api.LastError
	reconnects []time.Time
	events     []time.Time
	dirty      bool
	now        func() time.Time
	onChange   func()
}

// NewTracker starts a connection in `pending`.
func NewTracker(connection string, onChange func()) *Tracker {
	t := &Tracker{connection: connection, now: time.Now, onChange: onChange}
	t.Set(StatusPending)
	return t
}

// Set moves the connection to a status.
func (t *Tracker) Set(status string) {
	t.mu.Lock()
	if t.status != status {
		t.status, t.since, t.dirty = status, t.now(), true
	}
	t.mu.Unlock()
	t.notify()
}

// Failed records an error; the message must already be free of secrets.
func (t *Tracker) Failed(status string, f *Failure) {
	t.mu.Lock()
	t.lastError = &api.LastError{Code: f.Code, Message: f.Message, At: t.now().UTC().Format(time.RFC3339)}
	if t.status != status {
		t.status, t.since = status, t.now()
	}
	t.dirty = true
	t.mu.Unlock()
	t.notify()
}

// Warn records a problem without leaving the current status (`uidvalidity_changed`).
func (t *Tracker) Warn(f *Failure) { t.Failed(t.Current(), f) }

// Current is the status now.
func (t *Tracker) Current() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.status
}

// Reconnected counts one reconnect.
func (t *Tracker) Reconnected() {
	t.mu.Lock()
	t.reconnects = append(lastHour(t.reconnects, t.now()), t.now())
	t.dirty = true
	t.mu.Unlock()
}

// Stored counts events the API took.
func (t *Tracker) Stored(n int) {
	if n == 0 {
		return
	}
	t.mu.Lock()
	now := t.now()
	t.events = lastHour(t.events, now)
	for i := 0; i < n; i++ {
		t.events = append(t.events, now)
	}
	t.lastEvent, t.dirty = now, true
	t.mu.Unlock()
	t.notify()
}

// Snapshot returns the status and whether it changed since the last snapshot taken with take.
func (t *Tracker) Snapshot(take bool) (api.Status, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.events, t.reconnects = lastHour(t.events, now), lastHour(t.reconnects, now)
	s := api.Status{
		Connection: t.connection, Status: t.status, Since: t.since.UTC().Format(time.RFC3339),
		LastError: t.lastError, ReconnectsLastHour: len(t.reconnects), EventsLastHour: len(t.events),
	}
	if !t.lastEvent.IsZero() {
		at := t.lastEvent.UTC().Format(time.RFC3339)
		s.LastEventAt = &at
	}
	dirty := t.dirty
	if take {
		t.dirty = false
	}
	return s, dirty
}

// MarkDirty asks for the status to be reported again (a report failed).
func (t *Tracker) MarkDirty() {
	t.mu.Lock()
	t.dirty = true
	t.mu.Unlock()
}

func (t *Tracker) notify() {
	if t.onChange != nil {
		t.onChange()
	}
}

func lastHour(times []time.Time, now time.Time) []time.Time {
	cut := now.Add(-time.Hour)
	i := 0
	for i < len(times) && times[i].Before(cut) {
		i++
	}
	return times[i:]
}
