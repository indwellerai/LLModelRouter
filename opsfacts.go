package main

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Host facts for the advisor's hygiene rules: disk space and how fast the
// data directory grows, whether the clock jumped since the router started
// (a Jetson boots with a stale clock and NTP fixes it minutes later), and
// when the last backup was taken (`gw backup` writes data/last-backup.json).

const (
	sizeSampleEvery = time.Hour
	sizeSamples     = 48
)

type sizeSample struct {
	t     time.Time
	bytes int64
}

type opsState struct {
	mu        sync.Mutex
	sizes     []sizeSample
	lastSize  time.Time
	startWall time.Time // wall clock at start; with the monotonic reading, shows later jumps
}

type opsFacts struct {
	DiskFree, DiskTotal uint64
	DiskOK              bool
	DataBytes           int64
	GrowthPerDay        float64       // data dir bytes/day over the samples (0 = unknown)
	ClockJump           time.Duration // wall clock change since start not explained by elapsed time
	BackupAt            time.Time     // zero = no backup recorded
	BackupFile          string
	Storage             storageHealth // usage records / request logs that didn't reach disk
}

func dirSize(dir string) int64 {
	var n int64
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

// sample records the data dir size at most every sizeSampleEvery.
func (o *opsState) sample(dataDir string, now time.Time) {
	o.mu.Lock()
	if o.startWall.IsZero() {
		o.startWall = now
	}
	due := now.Sub(o.lastSize) >= sizeSampleEvery
	if due {
		o.lastSize = now
	}
	o.mu.Unlock()
	if !due {
		return
	}
	n := dirSize(dataDir)
	o.mu.Lock()
	o.sizes = append(o.sizes, sizeSample{now, n})
	if len(o.sizes) > sizeSamples {
		o.sizes = o.sizes[len(o.sizes)-sizeSamples:]
	}
	o.mu.Unlock()
}

type backupMarker struct {
	Time time.Time `json:"time"`
	File string    `json:"file"`
}

func readBackupMarker(dataDir string) (time.Time, string) {
	p := filepath.Join(dataDir, "last-backup.json")
	data, err := os.ReadFile(p)
	if err != nil {
		return time.Time{}, ""
	}
	var m backupMarker
	if json.Unmarshal(data, &m) == nil && !m.Time.IsZero() {
		return m.Time, m.File
	}
	if fi, err := os.Stat(p); err == nil {
		return fi.ModTime(), ""
	}
	return time.Time{}, ""
}

func (o *opsState) facts(dataDir string) opsFacts {
	o.sample(dataDir, time.Now())
	var f opsFacts
	f.DiskFree, f.DiskTotal, f.DiskOK = diskSpace(dataDir)
	f.BackupAt, f.BackupFile = readBackupMarker(dataDir)
	o.mu.Lock()
	defer o.mu.Unlock()
	if n := len(o.sizes); n > 0 {
		last := o.sizes[n-1]
		f.DataBytes = last.bytes
		if first := o.sizes[0]; last.t.Sub(first.t) >= 6*time.Hour && last.bytes > first.bytes {
			f.GrowthPerDay = float64(last.bytes-first.bytes) / last.t.Sub(first.t).Hours() * 24
		}
	}
	// time.Now() vs start + monotonic elapsed: differs only if the wall clock
	// was set since (Round(0) strips the monotonic reading).
	if !o.startWall.IsZero() {
		f.ClockJump = time.Now().Round(0).Sub(o.startWall.Round(0).Add(time.Since(o.startWall))).Round(time.Second)
	}
	return f
}

// opsFacts is the advisor's view of the host plus the router's own storage health.
func (s *Server) opsFacts(dataDir string) opsFacts {
	f := s.ops.facts(dataDir)
	f.Storage = s.storageHealth()
	return f
}
