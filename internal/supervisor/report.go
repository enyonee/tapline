package supervisor

import (
	"context"
	"time"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/metrics"
)

// reportStatuses posts changed statuses at most every api.StatusMinSeconds and refreshes the gauges.
func (s *Supervisor) reportStatuses(ctx context.Context) {
	ticker := time.NewTicker(api.StatusMinSeconds * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s.reportOnce(ctx)
	}
}

func (s *Supervisor) reportOnce(ctx context.Context) {
	s.mu.Lock()
	var changed []api.Status
	var trackers []*conn.Tracker
	metrics.Connections.Reset()
	for _, r := range s.running {
		if r.stale.Load() {
			continue
		}
		status, dirty := r.tracker.Snapshot(true)
		transport := "unknown"
		if r.env != nil {
			transport = r.env.Desc.Transport
		}
		metrics.Connections.WithLabelValues(transport, status.Status).Inc()
		if dirty {
			changed = append(changed, status)
			trackers = append(trackers, r.tracker)
		}
	}
	s.mu.Unlock()
	if len(changed) == 0 {
		return
	}
	if err := s.api.Status(ctx, api.StatusRequest{Statuses: changed}); err != nil {
		metrics.APIErrors.WithLabelValues("status").Inc()
		for _, t := range trackers {
			t.MarkDirty()
		}
	}
}
