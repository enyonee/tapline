package supervisor

import (
	"context"
	"sync"
	"time"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/metrics"
)

const (
	sendKeep  = 24 * time.Hour
	sendLimit = 10_000
)

// ErrStale is a send for another revision of the connection.
var ErrStale = api.ErrStaleRev

// Send passes a frame to the connection's session once per requestId; a repeat gets the first answer.
func (s *Supervisor) Send(ctx context.Context, req api.SendRequest) (api.SendAnswer, error) {
	r, ok := s.lookup(req.Connection)
	if !ok || r.rev != req.Rev {
		return api.SendAnswer{}, ErrStale
	}
	answer := s.sends.once(req.Connection+"\x00"+req.RequestID, func() api.SendAnswer {
		var send func(context.Context, api.Send) api.SendAnswer
		if r.env != nil {
			send = r.env.Sender()
		}
		if send == nil {
			return api.SendAnswer{Outcome: "not_sent", Detail: "the connection has no live session now"}
		}
		return send(ctx, req.Payload)
	})
	metrics.Sends.WithLabelValues(answer.Outcome).Inc()
	return answer, nil
}

// sendCache keeps answers by request id; a concurrent repeat waits for the first call instead of sending again.
type sendCache struct {
	mu      sync.Mutex
	entries map[string]*sendEntry
}

type sendEntry struct {
	done   chan struct{}
	answer api.SendAnswer
	at     time.Time
}

func newSendCache() *sendCache { return &sendCache{entries: map[string]*sendEntry{}} }

func (c *sendCache) once(key string, send func() api.SendAnswer) api.SendAnswer {
	c.mu.Lock()
	if e, ok := c.entries[key]; ok {
		c.mu.Unlock()
		<-e.done
		return e.answer
	}
	c.evictLocked()
	e := &sendEntry{done: make(chan struct{}), at: time.Now()}
	c.entries[key] = e
	c.mu.Unlock()
	e.answer = send()
	close(e.done)
	if e.answer.Outcome == "not_sent" {
		c.mu.Lock()
		delete(c.entries, key)
		c.mu.Unlock()
	}
	return e.answer
}

func (c *sendCache) evictLocked() {
	if len(c.entries) < sendLimit {
		return
	}
	cut := time.Now().Add(-sendKeep)
	for key, e := range c.entries {
		if e.at.Before(cut) || len(c.entries) >= sendLimit {
			select {
			case <-e.done:
				delete(c.entries, key)
			default:
			}
		}
	}
}
