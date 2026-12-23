//go:build loadtest

package main

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

type result struct {
	Scenario       string                  `json:"scenario"`
	Connections    int                     `json:"connections"`
	StartupSeconds float64                 `json:"startupSeconds"`
	StopSeconds    float64                 `json:"stopSeconds"`
	ListenerCores  float64                 `json:"listenerCores"`
	ListenerRSSMB  float64                 `json:"listenerPeakRssMb"`
	ListenerLastMB float64                 `json:"listenerLastRssMb"`
	Goroutines     int                     `json:"listenerPeakGoroutines"`
	DriverCores    float64                 `json:"driverCores"`
	EventsPerSec   float64                 `json:"storedEventsPerSecond"`
	Batches        int                     `json:"apiBatches"`
	Duplicates     int                     `json:"duplicates"`
	DupsAfterStop  int                     `json:"duplicatesAfterStop"`
	DupsByGroup    map[string]int          `json:"duplicatesByTransport"`
	PeakTimeWait   int                     `json:"peakTimeWaitToApi"`
	Groups         map[string]*groupResult `json:"groups"`
	Statuses       map[string]int          `json:"statusesAtEnd"`
	Restart        *restartResult          `json:"restart,omitempty"`
	PressureCPU    string                  `json:"pressureCpu"`
	PressureIO     string                  `json:"pressureIo"`
	Errors         map[string]int          `json:"lastErrorCodes,omitempty"`
}

// groupResult is one transport (or the noisy tenant) in the measuring window.
type groupResult struct {
	Connections int     `json:"connections"`
	Passing     int     `json:"passingScheduled"`
	NotOffered  int     `json:"notOfferedBySource"`
	Stored      int     `json:"stored"`
	Lost        int     `json:"lostOffered"`
	P50ms       float64 `json:"p50ms"`
	P95ms       float64 `json:"p95ms"`
	P99ms       float64 `json:"p99ms"`
	MaxMs       float64 `json:"maxMs"`
}

type restartResult struct {
	GracefulStopSeconds float64                  `json:"gracefulStopSeconds"`
	ReconnectSeconds    float64                  `json:"reconnectSeconds"`
	Error               string                   `json:"error,omitempty"`
	Gap                 map[string]*restartGroup `json:"gapByTransport"`
	stopAt, startAt     time.Time
}

// restartGroup counts the passing messages scheduled while a connection was down.
type restartGroup struct {
	Passing       int     `json:"passingInGap"`
	CaughtUp      int     `json:"caughtUp"`
	Missed        int     `json:"missed"`
	CatchUpSecond float64 `json:"lastCaughtUpSecondsAfterStart"`
}

func groupOf(s *source) string {
	if s.heavy {
		return "noisy"
	}
	return s.transport
}

func (r *run) analyse(from, to time.Time) {
	res := r.res
	res.ListenerCores, res.ListenerRSSMB, res.ListenerLastMB, res.Goroutines = window(r.sampler.listener, from, to)
	res.DriverCores, _, _, _ = window(r.sampler.driver, from, to)
	r.rec.mu.Lock()
	defer r.rec.mu.Unlock()
	res.Batches = r.rec.batches
	res.PeakTimeWait = peakTimeWait(r.sampler.listener, from, to)
	res.DupsAfterStop, res.DupsByGroup = r.rec.dupsAfterStop, map[string]int{}
	for id, d := range r.rec.dups {
		res.Duplicates += d
		res.DupsByGroup[groupOf(r.sources[id])] += d
	}
	res.Statuses, res.Errors = map[string]int{}, map[string]int{}
	for _, st := range r.rec.statusOf {
		res.Statuses[st.Status]++
		if st.LastError != nil {
			res.Errors[st.LastError.Code]++
		}
	}
	res.Groups = map[string]*groupResult{}
	latencies := map[string][]float64{}
	fromUS, toUS := from.UnixMicro(), to.UnixMicro()
	arrived := 0
	for _, s := range r.rec.samples {
		if s.arrived >= fromUS && s.arrived < toUS {
			arrived++
		}
		if s.sched < fromUS || s.sched >= toUS {
			continue
		}
		g := groupOf(r.sources[s.conn])
		latencies[g] = append(latencies[g], float64(s.arrived-s.sched)/1000)
	}
	res.EventsPerSec = float64(arrived) / to.Sub(from).Seconds()
	for _, s := range r.sources {
		g := res.Groups[groupOf(s)]
		if g == nil {
			g = &groupResult{}
			res.Groups[groupOf(s)] = g
		}
		g.Connections++
		r.countWindow(s, g, from, to)
	}
	for name, g := range res.Groups {
		l := latencies[name]
		sort.Float64s(l)
		g.P50ms, g.P95ms, g.P99ms = pct(l, 50), pct(l, 95), pct(l, 99)
		if len(l) > 0 {
			g.MaxMs = l[len(l)-1]
		}
	}
	if res.Restart != nil && res.Restart.Error == "" {
		r.analyseRestart()
	}
}

func (r *run) countWindow(s *source, g *groupResult, from, to time.Time) {
	bits := r.rec.stored[s.id]
	for seq := max(s.seqAt(from), 0); seq < s.seqAt(to); seq++ {
		if !s.passes(seq) {
			continue
		}
		g.Passing++
		switch {
		case bits != nil && bits.has(seq):
			g.Stored++
		case !s.offered(seq):
			g.NotOffered++
		default:
			g.Lost++
		}
	}
}

func (r *run) analyseRestart() {
	rs := r.res.Restart
	rs.Gap = map[string]*restartGroup{}
	lastArrival := map[string]int64{}
	gapOf := map[string][2]int64{}
	for _, s := range r.sources {
		back, ok := s.connectedAfter(rs.startAt)
		if !ok {
			back = time.Now()
		}
		gapOf[s.id] = [2]int64{s.seqAt(rs.stopAt), s.seqAt(back)}
		g := rs.Gap[groupOf(s)]
		if g == nil {
			g = &restartGroup{}
			rs.Gap[groupOf(s)] = g
		}
		bits := r.rec.stored[s.id]
		for seq := gapOf[s.id][0]; seq <= gapOf[s.id][1]; seq++ {
			if !s.passes(seq) {
				continue
			}
			g.Passing++
			if bits != nil && bits.has(seq) {
				g.CaughtUp++
			} else {
				g.Missed++
			}
		}
	}
	for _, smp := range r.rec.samples {
		s := r.sources[smp.conn]
		gap := gapOf[smp.conn]
		seqTime := smp.sched
		if seqTime >= s.at(gap[0]).UnixMicro() && seqTime <= s.at(gap[1]).UnixMicro() {
			lastArrival[groupOf(s)] = max(lastArrival[groupOf(s)], smp.arrived)
		}
	}
	for name, at := range lastArrival {
		rs.Gap[name].CatchUpSecond = float64(at-rs.startAt.UnixMicro()) / 1e6
	}
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p / 100)
	return sorted[i]
}

func (res *result) line() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s conns=%d startup=%.2fs cpu=%.2f rss=%.0fMiB g=%d ev/s=%.0f dups=%d (afterStop=%d %v) timeWait=%d batches=%d driverCpu=%.2f",
		res.Scenario, res.Connections, res.StartupSeconds, res.ListenerCores, res.ListenerRSSMB, res.Goroutines, res.EventsPerSec,
		res.Duplicates, res.DupsAfterStop, res.DupsByGroup, res.PeakTimeWait, res.Batches, res.DriverCores)
	names := make([]string, 0, len(res.Groups))
	for name := range res.Groups {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		g := res.Groups[name]
		fmt.Fprintf(&b, " | %s p50/95/99=%.0f/%.0f/%.0fms stored=%d/%d lost=%d notOffered=%d", name, g.P50ms, g.P95ms, g.P99ms, g.Stored, g.Passing, g.Lost, g.NotOffered)
	}
	if res.Restart != nil {
		fmt.Fprintf(&b, " | restart stop=%.2fs reconnect=%.2fs", res.Restart.GracefulStopSeconds, res.Restart.ReconnectSeconds)
		for name, g := range res.Restart.Gap {
			fmt.Fprintf(&b, " %s gap=%d caught=%d missed=%d last=%.2fs", name, g.Passing, g.CaughtUp, g.Missed, g.CatchUpSecond)
		}
	}
	fmt.Fprintf(&b, " | statuses=%v errors=%v", res.Statuses, res.Errors)
	return b.String()
}
