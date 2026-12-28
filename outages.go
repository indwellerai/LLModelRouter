package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The outage log keeps every backend outage of the last week in
// data/outages.jsonl, so the advisor can tell a model server that never comes
// back by itself (refused connections for hours: the process is gone and
// nothing restarts it) from a host that froze, and how long restarts take,
// across router restarts. The scraper's in-memory down times only cover 24h
// since the router started.

const outageKeep = 8 * 24 * time.Hour

type Outage struct {
	Backend string    `json:"backend"` // the backend's API URL
	Start   time.Time `json:"start"`
	End     time.Time `json:"end"`
	Cause   string    `json:"cause"` // how it first failed: refused, timeout, http, loading, other
	// RefusedMs is how long the server refused connections during the outage
	// (host up, nothing listening): the server process wasn't running.
	RefusedMs int64 `json:"refused_ms,omitempty"`
	Loading   bool  `json:"loading,omitempty"` // answered "loading model" before it came up: it was restarting
	// LoadingMs is how long it answered "loading model" (first such answer to
	// back up): the restart itself, without the time nothing was running.
	LoadingMs int64 `json:"loading_ms,omitempty"`
	Open      bool  `json:"open,omitempty"` // still down when the router stopped (End = router stop) or now
}

func (o Outage) Duration() time.Duration { return o.End.Sub(o.Start) }

// openOutage is an outage in progress; times come from time.Now() and are
// converted with wallTime when written (the clock may be corrected meanwhile).
type openOutage struct {
	start, firstRefused, lastRefused, firstLoading time.Time
	cause                                          string
	loading                                        bool
}

func outageCause(msg string) string {
	switch {
	case msg == "connection refused":
		return "refused"
	case msg == "loading model":
		return "loading"
	case strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline") || strings.Contains(msg, "no route") || strings.Contains(msg, "unreachable"):
		return "timeout"
	case strings.Contains(msg, "HTTP"):
		return "http"
	}
	return "other"
}

func (o *openOutage) see(msg string, now time.Time) {
	switch msg {
	case "connection refused":
		if o.firstRefused.IsZero() {
			o.firstRefused = now
		}
		o.lastRefused = now
	case "loading model":
		o.loading = true
		if o.firstLoading.IsZero() {
			o.firstLoading = now
		}
	}
}

func (o *openOutage) close(backend string, now time.Time, open bool) Outage {
	out := Outage{Backend: backend, Start: wallTime(o.start), End: wallTime(now), Cause: o.cause, Loading: o.loading, Open: open}
	if !o.firstRefused.IsZero() {
		end := o.lastRefused
		if !open {
			end = now // refused until the moment it answered
		}
		out.RefusedMs = end.Sub(o.firstRefused).Milliseconds()
	}
	if !o.firstLoading.IsZero() {
		out.LoadingMs = now.Sub(o.firstLoading).Milliseconds()
	}
	return out
}

type outageLog struct {
	path string
	mu   sync.Mutex
	list []Outage
	// Writes happen on their own goroutine, in order: a health check that
	// records an outage never waits on the disk (a hung one would otherwise
	// stall checks), and the in-memory list is current at once.
	jobs      chan outageJob
	done      chan struct{}
	closed    bool // under mu
	dropped   atomic.Int64
	writeErrs atomic.Int64 // writes that failed (records not on disk)
}

// outageJob is one write: append data, or replace the file with it; or, with
// sync set, just a marker that everything queued before it is written.
type outageJob struct {
	data    []byte
	rewrite bool
	sync    chan struct{}
}

// outageQueue bounds the writes waiting for the disk; beyond it they're
// dropped (and counted), never waited for.
const outageQueue = 256

func openOutageLog(path string) *outageLog {
	l := &outageLog{path: path, jobs: make(chan outageJob, outageQueue), done: make(chan struct{})}
	go l.writer()
	f, err := os.Open(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			log.Printf("outages: can't read %s: %v; outage history starts empty", path, err)
		}
		return l
	}
	defer f.Close()
	cut := time.Now().Add(-outageKeep)
	dropped := false
	bad := 0
	skipped, err := eachLine(f, 1<<20, func(line []byte) {
		var o Outage
		if json.Unmarshal(line, &o) != nil {
			bad++
			return
		}
		if o.End.Before(cut) {
			dropped = true
			return
		}
		l.list = append(l.list, o)
	})
	if err != nil {
		log.Printf("outages: reading %s stopped: %v; outage history is incomplete", path, err)
	}
	if bad+skipped > 0 {
		log.Printf("outages: %d unreadable lines in %s skipped", bad+skipped, path)
	}
	if dropped {
		l.mu.Lock()
		l.queueLocked(outageJob{data: l.snapshotLocked(), rewrite: true})
		l.mu.Unlock()
	}
	return l
}

func (l *outageLog) writer() {
	defer close(l.done)
	for j := range l.jobs {
		switch {
		case j.sync != nil:
			close(j.sync)
		case j.rewrite:
			if err := atomicWrite(l.path, j.data, 0o600); err != nil {
				l.writeFailed(err)
			}
		default:
			f, repaired, err := openAppendRepaired(l.path)
			if err != nil {
				l.writeFailed(err)
				continue
			}
			if repaired {
				// The file ended in a partial record (a crash or a full disk
				// mid-write): that record is lost, but this one starts on its
				// own line instead of being lost with it.
				l.writeFailed(errors.New("outages.jsonl ended in a partial record (lost); appending on a new line"))
			}
			_, err = f.Write(j.data)
			if cerr := f.Close(); err == nil {
				err = cerr // a failed close can lose what was written
			}
			if err != nil {
				l.writeFailed(err)
			}
		}
	}
}

// writeFailed counts (and logs) a write that didn't reach the disk: storage
// health and the Advisor report it.
func (l *outageLog) writeFailed(err error) {
	l.writeErrs.Add(1)
	log.Printf("outages: %v", err)
}

// snapshotLocked is the whole list as file contents (l.mu held).
func (l *outageLog) snapshotLocked() []byte {
	var b strings.Builder
	for _, o := range l.list {
		data, _ := json.Marshal(o)
		b.Write(data)
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

// queueLocked hands a write to the writer without waiting (l.mu held).
func (l *outageLog) queueLocked(j outageJob) {
	if l.closed {
		return
	}
	select {
	case l.jobs <- j:
	default:
		if l.dropped.Add(1) == 1 {
			log.Printf("outages: the disk isn't keeping up; outage records are being dropped")
		}
	}
}

func (l *outageLog) add(o Outage) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	cut := time.Now().Add(-outageKeep)
	kept := l.list[:0]
	for _, x := range l.list {
		if !x.End.Before(cut) {
			kept = append(kept, x)
		}
	}
	expired := len(kept) < len(l.list)
	l.list = append(kept, o)
	if expired {
		l.queueLocked(outageJob{data: l.snapshotLocked(), rewrite: true})
		return
	}
	data, _ := json.Marshal(o)
	l.queueLocked(outageJob{data: append(data, '\n')})
}

// flush waits until everything queued so far is written.
func (l *outageLog) flush() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	l.jobs <- outageJob{sync: ch} // may wait for room (the writer never takes mu): only tests flush
	l.mu.Unlock()
	<-ch
}

// close writes what is queued and stops the writer (shutdown; the caller
// bounds how long it waits).
func (l *outageLog) close() {
	if l == nil {
		return
	}
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.jobs)
	}
	l.mu.Unlock()
	<-l.done
}

// forBackend returns the logged outages of one backend, oldest first.
func (l *outageLog) forBackend(url string) []Outage {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Outage
	for _, o := range l.list {
		if o.Backend == url {
			out = append(out, o)
		}
	}
	return out
}

// mergeOutages joins an outage that was still open when the router stopped
// with the one that began when it started again (the backend was down the
// whole time), and sorts by start.
func mergeOutages(list []Outage) []Outage {
	sort.Slice(list, func(i, j int) bool { return list[i].Start.Before(list[j].Start) })
	var out []Outage
	for _, o := range list {
		if n := len(out); n > 0 && out[n-1].Open && out[n-1].Backend == o.Backend && o.Start.Sub(out[n-1].End) < 15*time.Minute {
			p := &out[n-1]
			if p.RefusedMs > 0 && o.RefusedMs > 0 {
				p.RefusedMs += o.Start.Sub(p.End).Milliseconds() // the gap, too: it refused before and after
			}
			p.RefusedMs += o.RefusedMs
			p.End, p.Open = o.End, o.Open
			p.Loading = p.Loading || o.Loading
			p.LoadingMs += o.LoadingMs
			continue
		}
		out = append(out, o)
	}
	return out
}
