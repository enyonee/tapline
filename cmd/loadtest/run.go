//go:build loadtest

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// minMemAvailableMB stops the run before a scenario when the shared machine is short of memory.
const minMemAvailableMB = 4096

func runScenarios(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	out := fs.String("out", ".", "directory for results and listener logs")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	for _, name := range fs.Args() {
		sc, err := parseScenario(name)
		if err != nil {
			return err
		}
		if mem := memAvailableMB(); mem < minMemAvailableMB {
			return fmt.Errorf("MemAvailable %d MiB < %d MiB, stopping before %s", mem, minMemAvailableMB, name)
		}
		res, err := runOne(sc, *out)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		raw, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(filepath.Join(*out, name+".json"), raw, 0o644); err != nil {
			return err
		}
		fmt.Println(res.line())
	}
	return nil
}

func serve(h http.Handler) (string, *http.Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	return ln.Addr().String(), srv, nil
}

// run is one scenario in progress.
type run struct {
	sc      scenario
	sources map[string]*source
	rec     *recorder
	sampler *sampler
	res     *result
}

func runOne(sc scenario, out string) (*result, error) {
	rec := newRecorder()
	fake := newFakeAPI(rec)
	apiAddr, apiSrv, err := serve(fake.handler())
	if err != nil {
		return nil, err
	}
	defer apiSrv.Close()
	ss := &sources{}
	srcAddr, srcSrv, err := serve(ss.handler())
	if err != nil {
		return nil, err
	}
	defer srcSrv.Close()
	t0 := time.Now()
	byID, desired := sc.build(t0, srcAddr)
	ss.byID = byID
	fake.setDesired(desired)
	logFile, err := os.Create(filepath.Join(out, sc.name+"-listener.log"))
	if err != nil {
		return nil, err
	}
	defer logFile.Close()
	proc, err := startListener("http://"+apiAddr, logFile)
	if err != nil {
		return nil, err
	}
	r := &run{sc: sc, sources: byID, rec: rec, sampler: newSampler(proc, apiAddr), res: &result{Scenario: sc.name, Connections: len(byID)}}
	defer close(r.sampler.stop)
	r.res.StartupSeconds = r.waitConnected(proc.started, 3*time.Minute)
	time.Sleep(15 * time.Second)
	winStart := time.Now()
	time.Sleep(sc.measure)
	winEnd := time.Now()
	r.res.PressureCPU, r.res.PressureIO = pressure("cpu"), pressure("io")
	if sc.restart {
		proc = r.restart(proc, logFile, "http://"+apiAddr)
	}
	time.Sleep(r.drain())
	rec.markStop()
	r.res.StopSeconds = proc.stop(30 * time.Second).Seconds()
	r.analyse(winStart, winEnd)
	return r.res, nil
}

// waitConnected returns the seconds from since until every source saw a connection after it (-1 on timeout).
func (r *run) waitConnected(since time.Time, limit time.Duration) float64 {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		latest, all := since, true
		for _, s := range r.sources {
			at, ok := s.connectedAfter(since)
			if !ok {
				all = false
				break
			}
			if at.After(latest) {
				latest = at
			}
		}
		if all {
			return latest.Sub(since).Seconds()
		}
		time.Sleep(200 * time.Millisecond)
	}
	return -1
}

func (s *source) connectedAfter(t time.Time) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, at := range s.connects {
		if !at.Before(t) {
			return at, true
		}
	}
	return time.Time{}, false
}

// restartDowntime is how long no listener runs between the stop and the new process.
const restartDowntime = 10 * time.Second

func (r *run) restart(old *listenerProc, log *os.File, apiURL string) *listenerProc {
	stopAt := time.Now()
	r.rec.markStop()
	r.res.Restart = &restartResult{GracefulStopSeconds: old.stop(30 * time.Second).Seconds()}
	time.Sleep(restartDowntime)
	proc, err := startListener(apiURL, log)
	if err != nil {
		r.res.Restart.Error = err.Error()
		return old
	}
	r.sampler.switchTo(proc)
	r.rec.mu.Lock()
	r.rec.stopping = false
	r.rec.mu.Unlock()
	r.res.Restart.ReconnectSeconds = r.waitConnected(proc.started, 3*time.Minute)
	r.res.Restart.stopAt, r.res.Restart.startAt = stopAt, proc.started
	return proc
}

// drain lets late events arrive: a poll takes up to its 60 s period.
func (r *run) drain() time.Duration {
	for _, s := range r.sources {
		if s.transport == "poll" {
			return 75 * time.Second
		}
	}
	return 20 * time.Second
}
