//go:build loadtest

package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// listenerProc is one run of the measured listener process.
type listenerProc struct {
	cmd     *exec.Cmd
	health  string
	started time.Time
	exited  chan struct{}
}

func freeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

func startListener(apiURL string, log io.Writer) (*listenerProc, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	health, err := freeAddr()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(self, "listener", "-api", apiURL, "-health", health)
	cmd.Stdout, cmd.Stderr = log, log
	p := &listenerProc{cmd: cmd, health: health, started: time.Now(), exited: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	go func() { _ = cmd.Wait(); close(p.exited) }()
	return p, nil
}

// stop sends SIGTERM and waits for the exit, at most limit; it returns how long the graceful stop took.
func (p *listenerProc) stop(limit time.Duration) time.Duration {
	start := time.Now()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.exited:
	case <-time.After(limit):
		_ = p.cmd.Process.Kill()
		<-p.exited
	}
	return time.Since(start)
}

// procSample is one reading of a process.
type procSample struct {
	at         time.Time
	rssKB      int64
	cpuTicks   int64
	goroutines int
	timeWait   int
}

// clockTicks is USER_HZ, 100 on Linux.
const clockTicks = 100

func readProc(pid int) (procSample, error) {
	s := procSample{at: time.Now()}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return s, err
	}
	fields := strings.Fields(string(raw[strings.LastIndexByte(string(raw), ')')+2:]))
	utime, _ := strconv.ParseInt(fields[11], 10, 64)
	stime, _ := strconv.ParseInt(fields[12], 10, 64)
	s.cpuTicks = utime + stime
	f, err := os.Open(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return s, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if line := sc.Text(); strings.HasPrefix(line, "VmRSS:") {
			s.rssKB, _ = strconv.ParseInt(strings.Fields(line)[1], 10, 64)
		}
	}
	return s, nil
}

// sampler reads the listener (and the driver itself) once a second.
type sampler struct {
	mu       sync.Mutex
	proc     *listenerProc
	listener []procSample
	driver   []procSample
	stop     chan struct{}
	apiPort  int
}

func newSampler(p *listenerProc, apiAddr string) *sampler {
	_, port, _ := strings.Cut(apiAddr, ":")
	s := &sampler{proc: p, stop: make(chan struct{})}
	s.apiPort, _ = strconv.Atoi(port)
	go s.loop()
	return s
}

func (s *sampler) switchTo(p *listenerProc) {
	s.mu.Lock()
	s.proc = p
	s.mu.Unlock()
}

func (s *sampler) loop() {
	client := &http.Client{Timeout: 2 * time.Second}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-tick.C:
		}
		s.mu.Lock()
		p := s.proc
		s.mu.Unlock()
		if d, err := readProc(os.Getpid()); err == nil {
			s.mu.Lock()
			s.driver = append(s.driver, d)
			s.mu.Unlock()
		}
		l, err := readProc(p.cmd.Process.Pid)
		if err != nil {
			continue
		}
		if resp, err := client.Get("http://" + p.health + "/goroutines"); err == nil {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			l.goroutines, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
		}
		l.timeWait = timeWaitTo(s.apiPort)
		s.mu.Lock()
		s.listener = append(s.listener, l)
		s.mu.Unlock()
	}
}

// timeWaitTo counts the TIME_WAIT sockets (state 06) with port on either end in /proc/net/tcp: the connections the
// listener's API client closed instead of reusing.
func timeWaitTo(port int) int {
	raw, err := os.ReadFile("/proc/net/tcp")
	if err != nil || port == 0 {
		return -1
	}
	hex := fmt.Sprintf(":%04X", port)
	n := 0
	for _, line := range strings.Split(string(raw), "\n")[1:] {
		f := strings.Fields(line)
		if len(f) > 3 && f[3] == "06" && (strings.HasSuffix(f[1], hex) || strings.HasSuffix(f[2], hex)) {
			n++
		}
	}
	return n
}

// peakTimeWait is the most TIME_WAIT sockets to the API seen in [from, to).
func peakTimeWait(samples []procSample, from, to time.Time) int {
	peak := 0
	for _, s := range samples {
		if !s.at.Before(from) && s.at.Before(to) {
			peak = max(peak, s.timeWait)
		}
	}
	return peak
}

// window summarises readings in [from, to): CPU in cores, peak and last RSS, peak goroutines.
func window(samples []procSample, from, to time.Time) (cores float64, peakRSSMB, lastRSSMB float64, peakG int) {
	var first, last *procSample
	for i := range samples {
		s := &samples[i]
		if s.at.Before(from) || !s.at.Before(to) {
			continue
		}
		if first == nil {
			first = s
		}
		last = s
		peakRSSMB = max(peakRSSMB, float64(s.rssKB)/1024)
		peakG = max(peakG, s.goroutines)
	}
	if first == nil || last == first {
		return 0, peakRSSMB, 0, peakG
	}
	cores = float64(last.cpuTicks-first.cpuTicks) / clockTicks / last.at.Sub(first.at).Seconds()
	return cores, peakRSSMB, float64(last.rssKB) / 1024, peakG
}

func memAvailableMB() int64 {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "MemAvailable:") {
			kb, _ := strconv.ParseInt(strings.Fields(line)[1], 10, 64)
			return kb / 1024
		}
	}
	return -1
}

func pressure(kind string) string {
	raw, err := os.ReadFile("/proc/pressure/" + kind)
	if err != nil {
		return ""
	}
	line, _, _ := strings.Cut(string(raw), "\n")
	return line
}
