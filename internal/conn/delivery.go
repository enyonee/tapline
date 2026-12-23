package conn

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/enyonee/tapline/internal/api"
)

// QueueLimit is how many undelivered events a connection holds before it stops reading (`buffer_full`).
const QueueLimit = 1000

// DrainTimeout bounds how long a connection that ended keeps delivering what it read.
const DrainTimeout = 10 * time.Second

// Item is what one message produced: events, the state after it and the acks to send once it is stored.
type Item[A any] struct {
	Events    []api.Event
	State     map[string]any
	Acks      []A
	StateOnly bool
	// Stored runs in the delivery goroutine after the API took the item (SSE moves its cursor there).
	Stored func()
}

// Delivery stores items in order in its own goroutine, so a transport goes on reading while the API is slow or down.
// Items queued while a call is in flight go to the API together in the next call (up to one API batch of events):
// under load the number of calls drops instead of the queue growing.
//
// An in-flight call is never cancelled when the connection ends: it finishes (at most DrainTimeout later) and its
// items leave the queue. Cancelling it would leave the API's answer unknown, and the drain would send the same
// events again.
type Delivery[A any] struct {
	env    *Env
	mu     sync.Mutex
	queue  []Item[A]
	events int
	wake   chan struct{}
	// Acked carries the acks of stored items, in order.
	Acked chan []A
	// Failed carries a delivery failure the connection cannot go on after (stale revision, refused batch).
	Failed chan error
	done   chan struct{}

	store       context.Context
	cancelStore context.CancelFunc
	lastErr     error
}

// NewDelivery makes an idle delivery; Run starts it.
func NewDelivery[A any](env *Env) *Delivery[A] {
	store, cancel := context.WithCancel(context.Background())
	return &Delivery[A]{
		env: env, wake: make(chan struct{}, 1), Acked: make(chan []A, 64),
		Failed: make(chan error, 1), done: make(chan struct{}), store: store, cancelStore: cancel,
	}
}

// Push queues an item; a state-only item replaces a state-only item still waiting at the tail.
func (d *Delivery[A]) Push(it Item[A]) {
	d.mu.Lock()
	if it.StateOnly && len(d.queue) > 0 && d.queue[len(d.queue)-1].StateOnly {
		d.queue[len(d.queue)-1] = it
	} else {
		d.queue = append(d.queue, it)
		d.events += len(it.Events)
	}
	d.mu.Unlock()
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// Full says the queue holds QueueLimit events or more: the transport should stop reading.
func (d *Delivery[A]) Full() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.events >= QueueLimit
}

// Pending is the number of queued items.
func (d *Delivery[A]) Pending() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.queue)
}

// Run delivers until ctx ends and then, for at most DrainTimeout, what is left; Wait waits for it.
func (d *Delivery[A]) Run(ctx context.Context) {
	defer close(d.done)
	defer d.cancelStore()
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(DrainTimeout, d.cancelStore) })
	defer stop()
	for {
		if err := d.deliverAll(ctx); err != nil {
			d.lastErr = err
			if ctx.Err() == nil && !errors.Is(err, context.Canceled) {
				select {
				case d.Failed <- err:
				default:
				}
			}
			return
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
		case <-d.wake:
		}
	}
}

// Wait waits for Run to return after its ctx ended and logs what it could not deliver.
func (d *Delivery[A]) Wait() {
	<-d.done
	if n := d.Pending(); n > 0 {
		reason := "the connection ended"
		if d.lastErr != nil {
			reason = d.env.Redact(d.lastErr.Error())
		}
		d.env.Log.Warn("undelivered events left", "event", "tapline_drain_failed", "items", n, "error", reason)
	}
}

// deliverAll stores the queue; ctx is the connection's, the API calls use the delivery's own context.
func (d *Delivery[A]) deliverAll(ctx context.Context) error {
	for {
		batch, n := d.head()
		if n == 0 {
			return nil
		}
		if err := d.deliver(batch); err != nil {
			return err
		}
		d.mu.Lock()
		d.queue = d.queue[n:]
		d.events -= len(batch.Events)
		d.mu.Unlock()
		if len(batch.Acks) > 0 {
			select {
			case d.Acked <- batch.Acks:
			case <-ctx.Done():
				// The session that wanted the acks is over; a new session has its own generation.
			}
		}
		for _, stored := range batch.storedHooks {
			stored()
		}
	}
}

// merged is a run of queue items delivered in one call.
type merged[A any] struct {
	Item[A]
	stateOnly   bool
	storedHooks []func()
}

// head merges the items at the head of the queue: their events up to one API batch, the state after the last.
func (d *Delivery[A]) head() (merged[A], int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out merged[A]
	n := 0
	for _, it := range d.queue {
		if n > 0 && len(out.Events)+len(it.Events) > api.EventsBatchLimit {
			break
		}
		out.Events = append(out.Events, it.Events...)
		out.Acks = append(out.Acks, it.Acks...)
		out.State = it.State
		out.stateOnly = out.stateOnly || it.StateOnly
		if it.Stored != nil {
			out.storedHooks = append(out.storedHooks, it.Stored)
		}
		n++
	}
	return out, n
}

func (d *Delivery[A]) deliver(m merged[A]) error {
	if len(m.Events) == 0 {
		if m.stateOnly {
			return d.env.Sink.SaveState(d.store, m.State)
		}
		// Only acks (and a state not worth a call of its own): nothing to store.
		return nil
	}
	answer, err := d.env.Sink.Store(d.store, m.Events, m.State)
	if err == nil {
		d.env.Status.Stored(answer.Stored + answer.Deferred)
	}
	return err
}
