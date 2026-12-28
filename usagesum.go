package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// A month's usage file stops changing once the month is over, but replaying
// it at every start costs a JSON decode per request ever made. So a closed
// month gets a summary next to it (usage-YYYY-MM.sum.json): the totals
// replaying it would add, and the file's size and modification time they
// were computed from. A start uses the summary while those still match, and
// replays (and re-summarizes) the file otherwise.
//
// Only totals are summarized. Baselines, the recent list and the Advisor
// window look back days, so a month that ended within baselineDays is still
// replayed record by record.

// monthSumVersion is what a summary must say to be used: one written by an
// older version lacks totals added since (cost_partial and skipped), so its month is replayed and summarized again.
// Fields a newer version stops writing don't need a new version: a summary
// that has them still loads (an earlier build dropped busy_ms from the per-key totals,
// and errors and uncounted_tokens from server_days).
const monthSumVersion = 5 // 4: day totals by end user too; 5: by server, and busy time

type monthSum struct {
	Version int   `json:"version"`
	Size    int64 `json:"size"`
	// Skipped: rows the replay couldn't read (replaySkipped). Kept with the
	// totals, so a month read from its summary still says they're missing
	// from them, until the file is repaired (its size or time changes, and
	// it is replayed again).
	Skipped int64 `json:"skipped,omitempty"`
	Mtime   int64 `json:"mtime"` // unix nanos
	// Zone: the time zone the day buckets were made in (see monthZone). A
	// summary made in another zone has other day boundaries: replayed.
	Zone     string                      `json:"zone"`
	Days     []dayAgg                    `json:"days"`
	LastUsed map[string]time.Time        `json:"last_used"`
	KeyDays  map[string]map[string]int64 `json:"key_days"`
	KeyAggs  map[string]map[string]*Agg  `json:"key_aggs"`
	// ServerDays: day totals per server and model.
	ServerDays []SrvRow `json:"server_days,omitempty"`
}

type dayAgg struct {
	Day     string `json:"day"`
	User    string `json:"user"`
	Model   string `json:"model"`
	EndUser string `json:"end_user,omitempty"`
	Agg     Agg    `json:"agg"`
}

func sumPath(usageFile string) string {
	return strings.TrimSuffix(usageFile, ".jsonl") + ".sum.json"
}

// loadMonth adds one monthly usage file, from its summary when it can.
func (u *Usage) loadMonth(path string, now time.Time) error {
	month := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), "usage-"), ".jsonl")
	start, err := time.Parse("2006-01", month)
	if err != nil {
		return u.loadFile(path)
	}
	end := start.AddDate(0, 1, 0)
	// A summary covers totals only: months that still reach into the
	// baseline/window span are replayed in full.
	if now.Sub(end) < baselineDays*24*time.Hour+time.Hour {
		return u.loadFile(path)
	}
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	zone := monthZone(start)
	if sum, ok := readMonthSum(path, st); ok && sum.Zone == zone {
		u.mergeSum(sum)
		if sum.Skipped > 0 {
			if u.replaySkipped == nil {
				u.replaySkipped = map[string]int64{}
			}
			u.replaySkipped[filepath.Base(path)] += sum.Skipped
		}
		return nil
	}
	// Replay it into totals of its own, then add those and save them.
	t := &Usage{days: map[aggKey]*Agg{}, lastUsed: map[string]time.Time{}, keyDays: map[string]map[string]int64{}}
	if err := t.loadFileWith(path, t.addTotals); err != nil {
		return err
	}
	for f, n := range t.replaySkipped { // replayed into t: reported as u's
		if u.replaySkipped == nil {
			u.replaySkipped = map[string]int64{}
		}
		u.replaySkipped[f] += n
	}
	sum := t.toSum(st)
	sum.Zone = zone
	sum.Skipped = t.replaySkipped[filepath.Base(path)]
	u.mergeSum(sum)
	writeMonthSum(path, sum)
	return nil
}

// monthZone names the local time zone as it applies to a month: its name
// (TZ) and its UTC offsets around both ends of the month (a day either side:
// records near the boundary may fall into the next or previous local day).
func monthZone(start time.Time) string {
	end := start.AddDate(0, 1, 0)
	a, oa := start.Add(-24 * time.Hour).In(time.Local).Zone()
	b, ob := end.Add(24 * time.Hour).In(time.Local).Zone()
	return fmt.Sprintf("%s %s%+d %s%+d", time.Local, a, oa, b, ob)
}

func readMonthSum(path string, st os.FileInfo) (*monthSum, bool) {
	data, err := os.ReadFile(sumPath(path))
	if err != nil {
		return nil, false
	}
	var sum monthSum
	if json.Unmarshal(data, &sum) != nil || sum.Version != monthSumVersion || sum.Size != st.Size() || sum.Mtime != st.ModTime().UnixNano() || !sum.valid() {
		return nil, false
	}
	return &sum, true
}

// valid checks what the summary holds, not just which file it was made from:
// it's only a cache (a restored or edited one can be wrong), so anything odd
// means replaying the month's records instead.
func (sum *monthSum) valid() bool {
	day := func(d string) bool {
		_, err := time.Parse("2006-01-02", d)
		return err == nil
	}
	agg := func(a *Agg) bool {
		return a != nil && a.Requests >= 0 && a.Errors >= 0 && a.PromptTokens >= 0 && a.CompletionTokens >= 0 &&
			a.TotalTokens >= 0 && a.CostPartial >= 0 && a.Cost >= 0 && !math.IsInf(a.Cost, 0) && !math.IsNaN(a.Cost)
	}
	srv := func(a *srvAgg) bool {
		return a.Requests >= 0 && a.PromptTokens >= 0 && a.CompletionTokens >= 0 && a.TotalTokens >= 0 &&
			a.Cost >= 0 && !math.IsInf(a.Cost, 0) && !math.IsNaN(a.Cost) && a.CostPartial >= 0 && a.BusyMs >= 0
	}
	for _, d := range sum.Days {
		if !day(d.Day) || !agg(&d.Agg) {
			return false
		}
	}
	for _, d := range sum.ServerDays {
		if !day(d.Day) || hostOfOrigin(d.Origin) == "" || !srv(&d.srvAgg) {
			return false
		}
	}
	if sum.Skipped < 0 {
		return false
	}
	for _, days := range sum.KeyDays {
		for d, n := range days {
			if !day(d) || n < 0 {
				return false
			}
		}
	}
	for _, days := range sum.KeyAggs {
		for d, a := range days {
			if !day(d) || !agg(a) {
				return false
			}
		}
	}
	return true
}

// writeMonthSum saves a summary; failing to is harmless (the next start
// replays the file again).
func writeMonthSum(path string, sum *monthSum) {
	data, err := json.Marshal(sum)
	if err == nil {
		err = atomicWrite(sumPath(path), data, 0o600)
	}
	if err != nil {
		log.Printf("usage: can't save the summary of %s: %v", filepath.Base(path), err)
	}
}

func (u *Usage) toSum(st os.FileInfo) *monthSum {
	sum := &monthSum{Version: monthSumVersion, Size: st.Size(), Mtime: st.ModTime().UnixNano(), LastUsed: u.lastUsed, KeyDays: u.keyDays, KeyAggs: u.keyAggs}
	for k, a := range u.days {
		sum.Days = append(sum.Days, dayAgg{k.Day, k.User, k.Model, k.EndUser, *a})
	}
	for k, a := range u.srvDays {
		sum.ServerDays = append(sum.ServerDays, SrvRow{k.Day, k.Origin, k.Model, *a})
	}
	return sum
}

func (u *Usage) mergeSum(sum *monthSum) {
	for _, d := range sum.Days {
		k := aggKey{d.Day, d.User, d.Model, d.EndUser}
		if d.EndUser != "" {
			u.endUserBucket(d.Day, d.User, d.EndUser) // known, for the cap
		}
		if u.days[k] == nil {
			u.days[k] = &Agg{}
		}
		a := d.Agg
		u.days[k].merge(&a)
	}
	for _, d := range sum.ServerDays {
		if u.srvDays == nil {
			u.srvDays = map[srvKey]*srvAgg{}
		}
		k := srvKey{d.Day, d.Origin, d.Model}
		if u.srvDays[k] == nil {
			u.srvDays[k] = &srvAgg{}
		}
		a := d.srvAgg
		u.srvDays[k].merge(&a)
	}
	for id, t := range sum.LastUsed {
		if t.After(u.lastUsed[id]) {
			u.lastUsed[id] = t
		}
	}
	for id, days := range sum.KeyDays {
		if u.keyDays[id] == nil {
			u.keyDays[id] = map[string]int64{}
		}
		for d, n := range days {
			u.keyDays[id][d] = satAdd(max(u.keyDays[id][d], 0), max(n, 0))
		}
	}
	for id, days := range sum.KeyAggs {
		if u.keyAggs == nil {
			u.keyAggs = map[string]map[string]*Agg{}
		}
		if u.keyAggs[id] == nil {
			u.keyAggs[id] = map[string]*Agg{}
		}
		for d, a := range days {
			if a == nil {
				continue // valid() refuses these; never panic on one
			}
			if u.keyAggs[id][d] == nil {
				u.keyAggs[id][d] = &Agg{}
			}
			u.keyAggs[id][d].merge(a)
		}
	}
}

// datedFiles lists the files in dir named prefix + a date in layout +
// ".jsonl" ("usage-2026-11.jsonl", "2026-11-30.jsonl"), as paths, sorted by
// name. dir is read as the literal path it is: filepath.Glob read glob
// characters in it ("data[1]") as a pattern, so a start could replay no
// history (or another directory's) and retention could delete another
// directory's files (principal audit, H5). A file whose
// name isn't such a date is never listed, so never pruned.
func datedFiles(dir, prefix, layout string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		stamp, ok := strings.CutPrefix(e.Name(), prefix)
		if stamp, ok2 := strings.CutSuffix(stamp, ".jsonl"); ok && ok2 && !e.IsDir() && len(stamp) == len(layout) {
			if _, err := time.Parse(layout, stamp); err == nil {
				out = append(out, filepath.Join(dir, e.Name()))
			}
		}
	}
	return out, nil
}

// addMonths moves t by n calendar months, keeping its day but no later than
// the target month's last day. time.AddDate normalizes a day the month
// doesn't have into the next month (March 29 less a month is March 1), which
// made retention delete February's file on March 29 with one month kept
// (principal audit, H7).
func addMonths(t time.Time, n int) time.Time {
	y, m, d := t.Date()
	first := time.Date(y, m+time.Month(n), 1, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location())
	last := first.AddDate(0, 1, -1).Day()
	return first.AddDate(0, 0, min(d, last)-1)
}

// pruneFiles deletes the monthly usage files (and their summaries) of
// months that ended more than months ago; 0 keeps everything. The months
// still in memory (usageMemoryMonths) aren't affected until they age out.
//
// keepFrom (zero: none) is the start of the oldest open ledger hold: its
// month's file, and every later one, is kept whatever their age, since
// recovery looks the hold's record up there. A day before
// it, so a record filed by another clock's month boundary is kept too.
func (u *Usage) pruneFiles(months int, now, keepFrom time.Time) (removed int, err error) {
	if months <= 0 {
		return 0, nil
	}
	cut := addMonths(now.UTC(), -months).Format("2006-01")
	if !keepFrom.IsZero() {
		cut = min(cut, keepFrom.UTC().Add(-24*time.Hour).Format("2006-01"))
	}
	files, err := datedFiles(u.dir, "usage-", "2006-01")
	if err != nil {
		return 0, err
	}
	for _, f := range files {
		m := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(f), "usage-"), ".jsonl")
		if len(m) != 7 || m >= cut || m == now.UTC().Format("2006-01") {
			continue
		}
		if e := os.Remove(f); e != nil {
			err = e
			continue
		}
		os.Remove(sumPath(f))
		removed++
	}
	return removed, err
}
