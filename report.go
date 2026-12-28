package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The usage report is the Advisor's long view: where the
// advice reads the last 24 hours from memory, the report reads the usage
// files on disk for the last 1, 7 or 30 days, on demand, and says who uses
// the router, what fails and why, how full each backend's slots were, and
// what to change (findings, some with a one-click fix). It runs in the
// background; the last report of each range is kept in data/reports/.
//
// Memory doesn't grow with the records read: percentiles come from fixed
// histograms, concurrency from one counter per time step and backend, the
// per-key, per-model and per-user tables are bounded, and a retried priced
// record is recognised from the last maxWrittenTx transactions of its file.

// reportRanges are the ranges a report can cover, in days.
var reportRanges = map[int]bool{1: true, 7: true, 30: true}

const (
	reportMaxBackends = 12  // concurrency series kept, and backends not in the config shown, apart; the rest count as "(other)"
	reportMaxModels   = 100 // model rows; the rest count as "(other)"
	reportMaxKeys     = 200
	reportMaxEndUsers = 100
	reportSteps       = 600_000 // time steps per concurrency series at most (1 s up to a week)
)

// ---- histograms: about ±5% for any value from 1 ms to days

const (
	histGrowth = 1.1
	histN      = 200
)

type reportHist struct {
	N int64
	B [histN]int64
}

func histBucket(ms int64) int {
	if ms <= 1 {
		return 0
	}
	return min(histN-1, int(math.Log(float64(ms))/math.Log(histGrowth))+1)
}

func (h *reportHist) add(ms int64) {
	if ms < 0 {
		return
	}
	h.N++
	h.B[histBucket(ms)]++
}

// pct is the p-th percentile (0-100), the geometric middle of its bucket.
func (h *reportHist) pct(p float64) int64 {
	if h.N == 0 {
		return 0
	}
	want := int64(math.Ceil(p / 100 * float64(h.N)))
	want = max(want, 1)
	var acc int64
	for i, n := range h.B {
		acc += n
		if acc >= want {
			if i == 0 {
				return 1
			}
			lo := math.Pow(histGrowth, float64(i-1))
			return int64(math.Round(lo * math.Sqrt(histGrowth)))
		}
	}
	return 0
}

// ---- failure categories

// Report failure categories: why a request didn't get a whole answer. ""
// is a success.
const (
	catCapacity    = "capacity"     // every server's slots full and the wait ran out
	catBackendDown = "backend_down" // the server was down (refused, timed out, loading)
	catCooling     = "cooling"      // the server was cooling down after failures
	catDisabled    = "disabled"     // the model's backends are all disabled
	catClientGone  = "client_gone"  // the client left before the answer
	catLimits      = "limits"       // the key's own limits: rate, quota, concurrency
	catPromptLimit = "prompt_limit" // refused by max_prompt_tokens
	catTimeout     = "timeout"      // the backend stalled, or a time limit ran out
	catUpstream    = "upstream"     // the backend answered with an error or a broken answer
	catRefused     = "refused"      // another client error (bad request, unknown model)
	catOther       = "other"
)

// reportCategories is the order categories are shown in.
var reportCategories = []string{catCapacity, catBackendDown, catCooling, catDisabled, catClientGone, catLimits,
	catPromptLimit, catTimeout, catUpstream, catRefused, catOther}

// failCategory is why r failed, or "" for a success. It reads the failure
// class (Fail) and the router's own messages (call.go), which are stable.
func failCategory(r *Record) string {
	if !r.incomplete() {
		return ""
	}
	e, fail := r.Error, r.failClass() // older records: by their wording
	switch {
	case strings.HasPrefix(e, "all backends busy"):
		return catCapacity
	case strings.Contains(e, " is down since ") || strings.HasPrefix(e, "all ") && strings.Contains(e, " backends are down"):
		return catBackendDown // one server down, or every one (allDown, attempt.go)
	case strings.Contains(e, "cooling down after failures"):
		return catCooling
	case strings.HasPrefix(e, "all backends disabled"):
		return catDisabled
	case r.Status == 499 || fail == failClientGone:
		return catClientGone
	case r.Status == http.StatusTooManyRequests && !backendFailed(r):
		return catLimits
	case fail == failPromptLimit:
		return catPromptLimit
	case fail == failTimeout || fail == failHeaderTimeout || fail == failStalled:
		return catTimeout
	case fail == failUpstream || fail == failTransport || fail == failProtocol || r.Status >= 500:
		return catUpstream
	case r.Status >= 400 && r.Status < 500:
		return catRefused
	}
	return catOther
}

// backendFailed reports a failure that came from the backend: a 429 it
// answered is the provider's limit, not the key's. The key's token quota
// can also end a request after an attempt failed (call.go: "no retry: the
// key's token quota doesn't cover another attempt"): that one is the key's.
func backendFailed(r *Record) bool {
	switch r.failClass() {
	case failUpstream, failTransport, failProtocol:
		return !strings.Contains(r.Error, "token quota doesn't cover another attempt")
	}
	return false
}

var reportDigits = regexp.MustCompile(`[0-9]+(\.[0-9]+)?`)

// reportExample is a failure message with its numbers replaced, so messages
// that differ only in a time or a count read as one.
func reportExample(e string) string {
	if len(e) > 160 {
		e = e[:160] + "…"
	}
	return reportDigits.ReplaceAllString(e, "N")
}

// ---- the report

type reportScan struct {
	Files    int     `json:"files"`
	Rows     int64   `json:"rows"`    // lines read
	Records  int64   `json:"records"` // client requests in the range
	Shadow   int64   `json:"shadow"`  // shadow copies in the range (not counted as requests)
	Skipped  int64   `json:"skipped"` // rows that couldn't be read (too large or not JSON)
	Seconds  float64 `json:"seconds"`
	StepSecs int     `json:"step_seconds"` // the concurrency series' time step
}

type reportSummary struct {
	Requests     int64   `json:"requests"`
	OK           int64   `json:"ok"`
	SuccessRate  float64 `json:"success_rate"`
	PerDay       float64 `json:"per_day"`
	BusiestDay   string  `json:"busiest_day,omitempty"`
	BusiestCount int64   `json:"busiest_requests,omitempty"`
	ActiveDays   int     `json:"active_days"`
	Tokens       int64   `json:"tokens"`
	TokensPerDay float64 `json:"tokens_per_day"`
	Keys         int     `json:"keys"`
	EndUsers     int     `json:"end_users"`
	Cost         float64 `json:"cost,omitempty"`
}

type reportCategory struct {
	Category string  `json:"category"`
	Count    int64   `json:"count"`
	Share    float64 `json:"share"` // of all requests
	TopModel string  `json:"top_model,omitempty"`
	TopKey   string  `json:"top_key,omitempty"`
	Example  string  `json:"example,omitempty"`
}

type reportDay struct {
	Day      string           `json:"day"`
	Requests int64            `json:"requests"`
	OK       int64            `json:"ok"`
	Failed   map[string]int64 `json:"failed,omitempty"`
	Tokens   int64            `json:"tokens"`
}

type reportLimits struct {
	MaxConcurrent int    `json:"max_concurrent,omitempty"`
	DailyTokens   int64  `json:"daily_tokens,omitempty"`
	MonthlyTokens int64  `json:"monthly_tokens,omitempty"`
	RPM           int    `json:"rpm,omitempty"`
	Priority      string `json:"priority,omitempty"`
}

type reportKey struct {
	ID          string        `json:"id"`
	Name        string        `json:"name"`
	Requests    int64         `json:"requests"`
	Share       float64       `json:"share"`
	Tokens      int64         `json:"tokens"`
	TokenShare  float64       `json:"token_share"`
	OK          int64         `json:"ok"`
	SuccessRate float64       `json:"success_rate"`
	ClientGone  int64         `json:"client_gone"`
	LatencyP50  int64         `json:"latency_p50_ms"`
	SlotMs      int64         `json:"slot_ms"` // backend slot time its requests held
	Models      []string      `json:"models,omitempty"`
	Live        bool          `json:"live"` // still a key (not revoked)
	Limits      *reportLimits `json:"limits,omitempty"`
	lat         reportHist
	models      map[string]int64 // requests per model
	failed      map[string]int64 // failures per model
	disabled    map[string]int64 // failures per model because all its backends were disabled
}

type reportEndUser struct {
	Name     string `json:"name"`
	Key      string `json:"key"`
	Requests int64  `json:"requests"`
	Tokens   int64  `json:"tokens"`
}

type reportModel struct {
	Name          string           `json:"name"`
	Requests      int64            `json:"requests"`
	OK            int64            `json:"ok"`
	SuccessRate   float64          `json:"success_rate"`
	Failed        map[string]int64 `json:"failed,omitempty"`
	Tokens        int64            `json:"tokens"`
	LatencyP50    int64            `json:"latency_p50_ms"`
	LatencyP95    int64            `json:"latency_p95_ms"`
	TTFTP50       int64            `json:"ttft_p50_ms"`
	TTFTP95       int64            `json:"ttft_p95_ms"`
	EngineTTFTP95 int64            `json:"engine_ttft_p95_ms"` // the backend's own first token (attempt_ttft_ms)
	QueueP95      int64            `json:"queue_p95_ms"`
	Slots         int              `json:"slots"`        // the slots its enabled backends' pools enforce (current config; 0: one has no limit)
	Configured    bool             `json:"configured"`   // a name in the current config (or under a prefix route)
	AllDisabled   bool             `json:"all_disabled"` // configured, with every backend disabled
	lat, ttft     reportHist
	eng, queue    reportHist
	keySlot       map[string]int64 // slot time per key id
	failDays      map[string]int64 // failures per local day
	lastReq       time.Time
}

type reportConc struct {
	Peak       int     `json:"peak"`
	P95Busy    int     `json:"p95_busy"`     // requests in flight at the 95th percentile of busy time
	AvgBusy    float64 `json:"avg_busy"`     // average in flight while busy
	BusyShare  float64 `json:"busy_share"`   // share of the range anything was in flight
	AtLimit    float64 `json:"at_limit"`     // share of busy time at or over max_concurrent (0 when there is none)
	AtLimitMin int64   `json:"at_limit_min"` // minutes at or over it
}

type reportBackend struct {
	URL           string     `json:"url"`
	Models        []string   `json:"models,omitempty"`
	MaxConcurrent int        `json:"max_concurrent"` // current config
	Disabled      bool       `json:"disabled"`
	Configured    bool       `json:"configured"`
	Requests      int64      `json:"requests"`
	OK            int64      `json:"ok"`
	DownFailures  int64      `json:"down_failures"` // requests refused because it was down or cooling
	LastOK        string     `json:"last_ok,omitempty"`
	Conc          reportConc `json:"concurrency"`
	NoConc        bool       `json:"concurrency_unavailable,omitempty"` // past reportMaxBackends: counts and last success, no concurrency
	lastOK        time.Time
	models        map[string]bool
	series        []int32
}

type usageReport struct {
	Version     int              `json:"version"`
	GeneratedAt time.Time        `json:"generated_at"`
	Days        int              `json:"days"`
	From        time.Time        `json:"from"`
	To          time.Time        `json:"to"`
	Scan        reportScan       `json:"scan"`
	Summary     reportSummary    `json:"summary"`
	Statuses    map[string]int64 `json:"statuses"`
	Categories  []reportCategory `json:"categories"`
	Daily       []reportDay      `json:"daily"`
	Keys        []*reportKey     `json:"keys"`
	EndUsers    []reportEndUser  `json:"end_users,omitempty"`
	Models      []*reportModel   `json:"models"`
	Backends    []*reportBackend `json:"backends"`
	All         reportConc       `json:"concurrency"`
	QueueSecs   int              `json:"queue_seconds"`
	Findings    []Insight        `json:"findings"`
	Notes       []string         `json:"notes"`
}

// reportInput is what a report reads besides the usage files: the config
// and keys as they are now.
type reportInput struct {
	dir      string // the usage directory
	cfg      *Config
	keys     []Key
	days     int
	now      time.Time
	progress *atomic.Int64 // rows read so far (may be nil)
}

// scanUsage calls fn with each record in the usage files that started in
// [from, to]. A priced record written twice (a retried sync) is read once.
// It stops, with ctx's error, as soon as ctx is done.
func scanUsage(ctx context.Context, dir string, from, to time.Time, st *reportScan, progress *atomic.Int64, fn func(*Record)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	files, err := datedFiles(dir, "usage-", "2006-01")
	if err != nil {
		return err
	}
	// Files are by start month; a local evening can sit in the next UTC
	// month's file, so one month more on each side.
	first, last := shiftMonth(from.UTC().Format("2006-01"), -1), shiftMonth(to.UTC().Format("2006-01"), 1)
	for _, f := range files {
		m := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(f), "usage-"), ".jsonl")
		if m < first || m > last {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		fh, err := os.Open(f)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		st.Files++
		// Both copies of a record written twice are in its start's file,
		// minutes apart at most: the last maxWrittenTx transactions are all
		// it takes to remember, as when the router loads the file (usage.go),
		// so memory doesn't grow with the month's priced requests.
		seenTx := newTxWindow(maxWrittenTx)
		var n int64
		var stop error
		long, err := eachLineUntil(fh, maxRecordBytes, func(line []byte) bool {
			n++
			if n%256 == 0 {
				if progress != nil {
					progress.Add(256)
				}
				if stop = ctx.Err(); stop != nil {
					return false
				}
			}
			var r Record
			if json.Unmarshal(line, &r) != nil {
				st.Skipped++
				return true
			}
			if r.Time.Before(from) || r.Time.After(to) {
				return true
			}
			if r.Tx != "" && !seenTx.add(r.Tx) {
				return true
			}
			fn(&r)
			return true
		})
		fh.Close()
		st.Rows += n
		st.Skipped += int64(long)
		if stop != nil {
			return stop
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

// buildReport reads the usage files for the range and builds the report.
func buildReport(ctx context.Context, in reportInput) (*usageReport, error) {
	start := time.Now()
	to := in.now
	from := to.Add(-time.Duration(in.days) * 24 * time.Hour)
	rep := &usageReport{Version: 1, GeneratedAt: in.now, Days: in.days, From: from, To: to, Statuses: map[string]int64{},
		QueueSecs: cmp.Or(in.cfg.QueueSecs, 30)}
	step := max(1, int(math.Ceil(float64(in.days*86400)/reportSteps)))
	rep.Scan.StepSecs = step
	nSteps := int(to.Sub(from)/time.Second)/step + 2

	// The config as it is now: which backends and models exist, and their
	// slots. A server's (or resource group's) slots are shared by every model
	// and alias on it, and the strictest max_concurrent set for it is the one
	// the router enforces (hardLimits): the report counts the same.
	hard := hardLimits(in.cfg)
	type cfgBackend struct {
		maxConc  int
		disabled bool
		models   []string
	}
	cfgB := map[string]*cfgBackend{}
	cfgModels := map[string]*ModelConfig{}
	var prefixes []string
	for i := range in.cfg.Models {
		m := &in.cfg.Models[i]
		cfgModels[m.Name] = m
		if strings.HasSuffix(m.Name, "*") {
			prefixes = append(prefixes, strings.TrimSuffix(m.Name, "*"))
		}
		for _, b := range m.Backends {
			cb := cfgB[b.URL]
			if cb == nil {
				cb = &cfgBackend{disabled: true}
				cfgB[b.URL] = cb
			}
			if !b.Disabled {
				cb.disabled = false
				cb.maxConc = int(hard[poolKey(b)])
			}
			cb.models = append(cb.models, m.Name)
		}
	}
	// Each configured server by the host:port a fast refusal names ("" when
	// two backend URLs share it: which one it meant can't be told).
	cfgHost := map[string]string{}
	for url := range cfgB {
		h := hostOf(url)
		if u, dup := cfgHost[h]; dup && u != url {
			cfgHost[h] = ""
		} else {
			cfgHost[h] = url
		}
	}
	configured := func(name string) bool {
		if cfgModels[name] != nil {
			return true
		}
		for _, p := range prefixes {
			if strings.HasPrefix(name, p) {
				return true
			}
		}
		return false
	}
	liveKeys := map[string]*Key{}
	for i := range in.keys {
		liveKeys[in.keys[i].ID] = &in.keys[i]
	}

	keys := map[string]*reportKey{}
	models := map[string]*reportModel{}
	backends := map[string]*reportBackend{}
	var other *reportBackend
	// A backend's row is cheap, its concurrency series isn't (a counter per
	// time step): every configured backend gets a row, so its successes are
	// never lost to "(other)" (and it reported silent), but only the first
	// reportMaxBackends rows get a series.
	nSeries, unlisted := 0, 0
	newRow := func(url string) *reportBackend {
		b := &reportBackend{URL: url, models: map[string]bool{}}
		if nSeries < reportMaxBackends {
			b.series, nSeries = make([]int32, nSteps), nSeries+1
		} else {
			b.NoConc = true
		}
		backends[url] = b
		return b
	}
	// The enabled configured backends first, in order: which get a series
	// doesn't depend on which records come first.
	for _, url := range slices.Sorted(maps.Keys(cfgB)) {
		if !cfgB[url].disabled {
			newRow(url)
		}
	}
	// row is a backend's row: its own if it's configured or among the first
	// reportMaxBackends others (servers since removed), else "(other)".
	row := func(url string) *reportBackend {
		if b := backends[url]; b != nil {
			return b
		}
		if cfgB[url] != nil {
			return newRow(url)
		}
		if unlisted < reportMaxBackends {
			unlisted++
			return newRow(url)
		}
		if other == nil {
			other = &reportBackend{URL: "(other)", models: map[string]bool{}, series: make([]int32, nSteps)}
		}
		return other
	}
	endUsers := map[string]*reportEndUser{}
	days := map[string]*reportDay{}
	type catAcc struct {
		n        int64
		models   map[string]int64
		keys     map[string]int64
		examples map[string]int64
	}
	cats := map[string]*catAcc{}
	all := make([]int32, nSteps)

	addSpan := func(series []int32, r *Record) {
		if r.LatencyMs <= 0 {
			return
		}
		// Each step is sampled at its middle: a request counts in the steps
		// whose middle it spans, so two short requests one after the other
		// in the same step aren't counted as running at once.
		st := float64(step) * float64(time.Second)
		s := int(math.Ceil(float64(r.Time.Sub(from))/st - 0.5))
		e := int(math.Ceil(float64(r.Time.Add(time.Duration(r.LatencyMs)*time.Millisecond).Sub(from))/st - 0.5))
		s, e = max(s, 0), min(e, nSteps-1)
		if e <= s {
			return
		}
		series[s]++
		series[e]--
	}

	err := scanUsage(ctx, in.dir, from, to, &rep.Scan, in.progress, func(r *Record) {
		if r.Variant == "shadow" {
			rep.Scan.Shadow++
			return
		}
		rep.Scan.Records++
		cat := failCategory(r)
		ok := cat == ""
		s := &rep.Summary
		s.Requests++
		s.Tokens += r.TotalTokens
		s.Cost += r.Cost
		if ok {
			s.OK++
		}
		rep.Statuses[strconv.Itoa(r.Status)]++

		day := dayOf(r.Time)
		d := days[day]
		if d == nil {
			d = &reportDay{Day: day}
			days[day] = d
		}
		d.Requests++
		d.Tokens += r.TotalTokens
		if ok {
			d.OK++
		} else {
			if d.Failed == nil {
				d.Failed = map[string]int64{}
			}
			d.Failed[cat]++
		}

		model := cmp.Or(r.Route, r.Model)
		mr := models[model]
		if mr == nil {
			if len(models) >= reportMaxModels {
				model = "(other)"
				mr = models[model]
			}
			if mr == nil {
				mr = &reportModel{Name: model, keySlot: map[string]int64{}, failDays: map[string]int64{}}
				models[model] = mr
			}
		}
		mr.Requests++
		mr.Tokens += r.TotalTokens
		if r.Time.After(mr.lastReq) {
			mr.lastReq = r.Time
		}
		if ok {
			mr.OK++
			mr.lat.add(r.LatencyMs)
			if r.TTFTMs > 0 {
				mr.ttft.add(r.TTFTMs)
			}
			if r.AttemptTTFTMs > 0 {
				mr.eng.add(r.AttemptTTFTMs)
			}
		} else {
			if mr.Failed == nil {
				mr.Failed = map[string]int64{}
			}
			mr.Failed[cat]++
			mr.failDays[day]++
		}
		if r.QueueMs > 0 {
			mr.queue.add(r.QueueMs)
		}
		slot := r.busyMs()

		kid := cmp.Or(r.KeyID, r.User)
		kr := keys[kid]
		if kr == nil {
			if len(keys) >= reportMaxKeys {
				kid = "(other)"
				kr = keys[kid]
			}
			if kr == nil {
				kr = &reportKey{ID: kid, Name: cmp.Or(r.User, kid), models: map[string]int64{}, failed: map[string]int64{}, disabled: map[string]int64{}}
				keys[kid] = kr
			}
		}
		kr.Requests++
		kr.Tokens += r.TotalTokens
		kr.SlotMs += slot
		kr.models[model]++
		if ok {
			kr.OK++
			kr.lat.add(r.LatencyMs)
		} else {
			kr.failed[model]++
			if cat == catDisabled {
				kr.disabled[model]++
			}
		}
		if cat == catClientGone {
			kr.ClientGone++
		}
		mr.keySlot[kid] += slot

		if r.EndUser != "" {
			ek := kid + "\x00" + r.EndUser
			eu := endUsers[ek]
			if eu == nil && len(endUsers) < reportMaxEndUsers {
				eu = &reportEndUser{Name: r.EndUser, Key: kr.Name}
				endUsers[ek] = eu
			}
			if eu != nil {
				eu.Requests++
				eu.Tokens += r.TotalTokens
			}
		}

		if !ok {
			ca := cats[cat]
			if ca == nil {
				ca = &catAcc{models: map[string]int64{}, keys: map[string]int64{}, examples: map[string]int64{}}
				cats[cat] = ca
			}
			ca.n++
			ca.models[model]++
			ca.keys[kr.Name]++
			if r.Error != "" && len(ca.examples) < 50 {
				ca.examples[reportExample(r.Error)]++
			} else if r.Error != "" {
				if _, seen := ca.examples[reportExample(r.Error)]; seen {
					ca.examples[reportExample(r.Error)]++
				}
			}
		}

		addSpan(all, r)
		if r.Backend != "" {
			b := row(r.Backend)
			b.Requests++
			b.models[cmp.Or(r.ServedBy, model)] = true
			if ok {
				b.OK++
				if r.Time.After(b.lastOK) {
					b.lastOK = r.Time
				}
			}
			if b.series != nil {
				addSpan(b.series, r)
			}
		}
		if cat == catBackendDown || cat == catCooling {
			// A fast refusal names its server ("backend host:port is down
			// since …") without a Backend: count it against that server.
			if url := backendNamed(r, cfgHost, backends); url != "" {
				row(url).DownFailures++
			}
		}
	})
	if err != nil {
		return nil, err
	}
	rep.Scan.Seconds = math.Round(time.Since(start).Seconds()*100) / 100

	// Configured backends (every enabled one has a row, requests or not: a
	// silent server is worth seeing).
	for url, cb := range cfgB {
		b := backends[url]
		if b == nil {
			continue // disabled, and no requests in the range
		}
		b.Configured, b.Disabled, b.MaxConcurrent = true, cb.disabled, cb.maxConc
		for _, m := range cb.models {
			b.models[m] = true
		}
	}
	if other != nil {
		backends["(other)"] = other
	}

	// Summary.
	s := &rep.Summary
	if s.Requests > 0 {
		s.SuccessRate = float64(s.OK) / float64(s.Requests)
	}
	s.PerDay = float64(s.Requests) / float64(in.days)
	s.TokensPerDay = float64(s.Tokens) / float64(in.days)
	s.Keys, s.EndUsers = len(keys), len(endUsers)
	for _, d := range days {
		s.ActiveDays++
		if d.Requests > s.BusiestCount || d.Requests == s.BusiestCount && d.Day > s.BusiestDay {
			s.BusiestDay, s.BusiestCount = d.Day, d.Requests
		}
	}
	// Every day of the range, empty ones too, oldest first.
	for t := from; !t.After(to); t = t.Add(24 * time.Hour) {
		if days[dayOf(t)] == nil {
			days[dayOf(t)] = &reportDay{Day: dayOf(t)}
		}
	}
	if days[dayOf(to)] == nil {
		days[dayOf(to)] = &reportDay{Day: dayOf(to)}
	}
	for _, d := range days {
		rep.Daily = append(rep.Daily, *d)
	}
	sort.Slice(rep.Daily, func(i, j int) bool { return rep.Daily[i].Day < rep.Daily[j].Day })

	// Categories.
	for _, c := range reportCategories {
		ca := cats[c]
		if ca == nil {
			continue
		}
		rc := reportCategory{Category: c, Count: ca.n, TopModel: topOf(ca.models), TopKey: topOf(ca.keys), Example: topOf(ca.examples)}
		if s.Requests > 0 {
			rc.Share = float64(ca.n) / float64(s.Requests)
		}
		rep.Categories = append(rep.Categories, rc)
	}

	// Keys.
	for _, k := range keys {
		if s.Requests > 0 {
			k.Share = float64(k.Requests) / float64(s.Requests)
		}
		if s.Tokens > 0 {
			k.TokenShare = float64(k.Tokens) / float64(s.Tokens)
		}
		if k.Requests > 0 {
			k.SuccessRate = float64(k.OK) / float64(k.Requests)
		}
		k.LatencyP50 = k.lat.pct(50)
		if lk := liveKeys[k.ID]; lk != nil {
			k.Live, k.Name = true, lk.Name
			k.Limits = &reportLimits{MaxConcurrent: lk.MaxConcurrent, DailyTokens: lk.DailyTokens, MonthlyTokens: lk.MonthlyTokens, RPM: lk.RPM, Priority: lk.Priority}
		}
		k.Models = topN(k.models, 5)
		rep.Keys = append(rep.Keys, k)
	}
	sort.Slice(rep.Keys, func(i, j int) bool {
		if rep.Keys[i].Requests != rep.Keys[j].Requests {
			return rep.Keys[i].Requests > rep.Keys[j].Requests
		}
		return rep.Keys[i].Name < rep.Keys[j].Name
	})
	for _, eu := range endUsers {
		rep.EndUsers = append(rep.EndUsers, *eu)
	}
	sort.Slice(rep.EndUsers, func(i, j int) bool { return rep.EndUsers[i].Requests > rep.EndUsers[j].Requests })

	// Models.
	for _, m := range models {
		if m.Requests > 0 {
			m.SuccessRate = float64(m.OK) / float64(m.Requests)
		}
		m.LatencyP50, m.LatencyP95 = m.lat.pct(50), m.lat.pct(95)
		m.TTFTP50, m.TTFTP95 = m.ttft.pct(50), m.ttft.pct(95)
		m.EngineTTFTP95, m.QueueP95 = m.eng.pct(95), m.queue.pct(95)
		m.Configured = configured(m.Name)
		if mc := cfgModels[m.Name]; mc != nil {
			m.AllDisabled = len(mc.Backends) > 0
			pools := map[string]bool{}
			unlimited := false
			for _, b := range mc.Backends {
				if b.Disabled {
					continue
				}
				m.AllDisabled = false
				if p := poolKey(b); !pools[p] {
					pools[p] = true // two backends in one pool share its slots
					unlimited = unlimited || hard[p] == 0
					m.Slots += int(hard[p])
				}
			}
			if unlimited {
				m.Slots = 0 // one of its servers has no limit: no slot count to go by
			}
		}
		rep.Models = append(rep.Models, m)
	}
	sort.Slice(rep.Models, func(i, j int) bool {
		if rep.Models[i].Requests != rep.Models[j].Requests {
			return rep.Models[i].Requests > rep.Models[j].Requests
		}
		return rep.Models[i].Name < rep.Models[j].Name
	})

	// Backends and concurrency.
	stepMs := int64(step) * 1000
	rep.All = concOf(all, 0, stepMs, to.Sub(from))
	for _, b := range backends {
		if !b.lastOK.IsZero() {
			b.LastOK = b.lastOK.Format(time.RFC3339)
		}
		for m := range b.models {
			b.Models = append(b.Models, m)
		}
		sort.Strings(b.Models)
		if b.series != nil {
			b.Conc = concOf(b.series, b.MaxConcurrent, stepMs, to.Sub(from))
			b.series = nil
		}
		rep.Backends = append(rep.Backends, b)
	}
	sort.Slice(rep.Backends, func(i, j int) bool {
		if rep.Backends[i].Requests != rep.Backends[j].Requests {
			return rep.Backends[i].Requests > rep.Backends[j].Requests
		}
		return rep.Backends[i].URL < rep.Backends[j].URL
	})

	rep.Notes = []string{
		fmt.Sprintf("Concurrency counts a request as in flight from its start to its end, waiting included, in %d-second steps.", step),
		"Percentiles are approximate (within about 5%).",
		"Slots (max_concurrent), disabled backends and key limits are as configured now, not as they were during the range.",
	}
	if rep.Scan.Skipped > 0 {
		rep.Notes = append(rep.Notes, fmt.Sprintf("%s unreadable rows were left out.", humanInt(rep.Scan.Skipped)))
	}
	rep.Findings = reportFindings(rep, in)
	return rep, nil
}

// backendNamed is the backend URL a fast refusal ("backend 10.0.0.1:9000 is
// down since …") is about: its Backend, else the one configured server on
// the host:port it names, else the one seen with it. "" when that can't be
// told: no host named (every server down: "all 2 backends are down"), or
// two URLs on it.
func backendNamed(r *Record, cfgHost map[string]string, seen map[string]*reportBackend) string {
	if r.Backend != "" {
		return r.Backend
	}
	host, ok := strings.CutPrefix(r.Error, "backend ")
	if !ok {
		return ""
	}
	if j := strings.IndexByte(host, ' '); j > 0 {
		host = host[:j]
	}
	if url, ok := cfgHost[host]; ok {
		return url
	}
	found := ""
	for url := range seen {
		if hostOf(url) == host {
			if found != "" {
				return ""
			}
			found = url
		}
	}
	return found
}

// concOf reads a concurrency series (start and end counts per step).
func concOf(series []int32, limit int, stepMs int64, span time.Duration) reportConc {
	var c reportConc
	cur := 0
	var busy, atLimit int64
	var sum int64
	dist := map[int]int64{}
	for _, d := range series {
		cur += int(d)
		if cur <= 0 {
			continue
		}
		busy++
		sum += int64(cur)
		dist[cur]++
		c.Peak = max(c.Peak, cur)
		if limit > 0 && cur >= limit {
			atLimit++
		}
	}
	if busy == 0 {
		return c
	}
	c.AvgBusy = math.Round(float64(sum)/float64(busy)*10) / 10
	if span > 0 {
		c.BusyShare = float64(busy*stepMs) / float64(span.Milliseconds())
	}
	if limit > 0 {
		c.AtLimit = float64(atLimit) / float64(busy)
		c.AtLimitMin = atLimit * stepMs / 60000
	}
	levels := make([]int, 0, len(dist))
	for l := range dist {
		levels = append(levels, l)
	}
	sort.Ints(levels)
	var acc int64
	for _, l := range levels {
		acc += dist[l]
		if float64(acc) >= 0.95*float64(busy) {
			c.P95Busy = l
			break
		}
	}
	return c
}

func topOf(m map[string]int64) string {
	best, bn := "", int64(-1)
	for k, n := range m {
		if n > bn || n == bn && k < best {
			best, bn = k, n
		}
	}
	return best
}

func topN(m map[string]int64, n int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if m[out[i]] != m[out[j]] {
			return m[out[i]] > m[out[j]]
		}
		return out[i] < out[j]
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

func pctText(f float64) string {
	switch {
	case f >= 0.1:
		return fmt.Sprintf("%.0f%%", f*100)
	case f > 0:
		return fmt.Sprintf("%.1f%%", f*100)
	}
	return "0%"
}

func durOrDash(ms int64) string {
	if ms <= 0 {
		return "—"
	}
	return durText(ms)
}

func durText(ms int64) string {
	d := time.Duration(ms) * time.Millisecond
	switch {
	case d >= time.Hour:
		return fmt.Sprintf("%.1f h", d.Hours())
	case d >= time.Minute:
		return fmt.Sprintf("%.1f min", d.Minutes())
	case d >= 10*time.Second:
		return fmt.Sprintf("%.0f s", d.Seconds())
	}
	return fmt.Sprintf("%.1f s", d.Seconds())
}

// ---- findings

// reportFindings turns a report into advice. IDs start with "report_", so
// the advice snoozes (insightStore) work for them as for the 24-hour advice.
func reportFindings(rep *usageReport, in reportInput) []Insight {
	var out []Insight
	span := fmt.Sprintf("in the last %d day%s", rep.Days, plural(rep.Days))
	model := map[string]*reportModel{}
	for _, m := range rep.Models {
		model[m.Name] = m
	}
	key := map[string]*reportKey{}
	for _, k := range rep.Keys {
		key[k.ID] = k
	}
	capacityByModel := map[string]int64{}
	for _, m := range rep.Models {
		capacityByModel[m.Name] = m.Failed[catCapacity]
	}

	// 1. A server that stopped answering.
	for _, b := range rep.Backends {
		if !b.Configured || b.Disabled || b.URL == "(other)" {
			continue
		}
		var since time.Time
		if b.lastOK.IsZero() {
			since = rep.From
		} else {
			since = b.lastOK
		}
		if rep.To.Sub(since) < 24*time.Hour {
			continue
		}
		// Silent, not idle: its models were asked for well after its last
		// success, and those requests failed.
		var lastAsked time.Time
		var failedAfter int64
		for _, mn := range b.Models {
			m := model[mn]
			if m == nil {
				continue
			}
			if m.lastReq.After(lastAsked) {
				lastAsked = m.lastReq
			}
			for d, n := range m.failDays {
				if b.lastOK.IsZero() || d > dayOf(b.lastOK) {
					failedAfter += n
				}
			}
		}
		if lastAsked.Sub(since) < time.Hour || failedAfter < 5 {
			continue
		}
		last, lead := "no successful answer "+span, "hasn't answered successfully "+span
		if !b.lastOK.IsZero() {
			when := b.lastOK.Local().Format("Jan 2 15:04")
			last, lead = "last successful answer "+when, "last answered successfully on "+when
		}
		out = append(out, Insight{ID: "report_backend_silent:" + b.URL, Rule: "report_backend_silent", Severity: "crit",
			Model:      strings.Join(b.Models, ", "),
			Title:      "A backend has stopped answering",
			Detail:     fmt.Sprintf("%s (%s) %s, and is still enabled. Requests for its models fail or go elsewhere.", hostOf(b.URL), strings.Join(b.Models, ", "), lead),
			Suggestion: "Check the engine on that server (is it running, and reachable from the router?). Disable the backend if it's gone for good, so its models fail over at once instead of being retried.",
			Evidence:   []string{last, fmt.Sprintf("%s failed request%s for its models since", humanInt(failedAfter), plural(int(failedAfter))), "last asked for " + lastAsked.Local().Format("Jan 2 15:04")},
			Link:       "#/backends"})
	}

	// 2. Full slots.
	for _, m := range rep.Models {
		if m.AllDisabled || m.Slots == 0 || m.Requests < 20 {
			continue // a disabled model shares its server's figures, not its slots
		}
		capN := m.Failed[catCapacity]
		var worst *reportBackend
		for _, b := range rep.Backends {
			if !b.Disabled && b.Conc.AtLimit > 0 && slices.Contains(b.Models, m.Name) && (worst == nil || b.Conc.AtLimit > worst.Conc.AtLimit) {
				worst = b
			}
		}
		share := 0.0
		if m.Requests > 0 {
			share = float64(capN) / float64(m.Requests)
		}
		saturated := worst != nil && worst.Conc.AtLimit >= 0.10
		if !(capN >= 20 && share >= 0.01) && !saturated {
			continue
		}
		sev := "warn"
		if share >= 0.10 {
			sev = "crit"
		}
		ev := []string{fmt.Sprintf("%s refused for full slots (%s of its requests)", humanInt(capN), pctText(share))}
		if worst != nil {
			ev = append(ev, fmt.Sprintf("%s: peak %d in flight on %d slots, at the limit %s of its busy time", hostOf(worst.URL), worst.Conc.Peak, worst.MaxConcurrent, pctText(worst.Conc.AtLimit)))
		}
		if m.QueueP95 > 0 {
			ev = append(ev, "queued requests waited up to "+durText(m.QueueP95)+" (p95)")
		}
		out = append(out, Insight{ID: "report_capacity:" + m.Name, Rule: "report_capacity", Severity: sev, Model: m.Name,
			Title:      "Not enough slots for the traffic",
			Detail:     fmt.Sprintf("%s had all its slots (%d, max_concurrent) taken often enough that %s request%s refused %s.", m.Name, m.Slots, humanInt(capN), map[bool]string{true: " was", false: "s were"}[capN == 1], span),
			Suggestion: "Add a backend for this model or bring a disabled one back, raise max_concurrent if the GPU has memory to spare, or limit the heaviest keys (see below) so others get a turn.",
			Evidence:   ev, Link: "#/models"})
	}

	// 3. One key taking most of a busy model.
	for _, m := range rep.Models {
		if m.AllDisabled || m.Slots == 0 {
			continue
		}
		if m.Failed[catCapacity] < 20 && !modelSaturated(rep, m.Name) {
			continue
		}
		var total int64
		for _, v := range m.keySlot {
			total += v
		}
		if total <= 0 {
			continue
		}
		kid := topOf(m.keySlot)
		share := float64(m.keySlot[kid]) / float64(total)
		k := key[kid]
		if share <= 0.5 || k == nil || !k.Live || k.Limits == nil || k.Limits.MaxConcurrent > 0 {
			continue
		}
		// Half the slots it shares, so the others always have some. With one
		// slot a limit can't leave any: only the priority can help.
		patch := map[string]any{}
		var label, fix string
		if limit := m.Slots / 2; limit >= 1 {
			patch["max_concurrent"] = limit
			label = fmt.Sprintf("Limit %s to %d at a time", k.Name, limit)
			fix = fmt.Sprintf("Give %s a max_concurrent of %d so it can't fill every slot", k.Name, limit)
		}
		if k.Limits.Priority != "batch" {
			patch["priority"] = "batch"
			if label == "" {
				label = fmt.Sprintf("Run %s after interactive work", k.Name)
				fix = fmt.Sprintf("%s has one slot to share, so a max_concurrent can't leave room for others. Give %s priority \"batch\" so people's requests go first when it waits", m.Name, k.Name)
			} else {
				label += ", after interactive work"
				fix += ", and priority \"batch\" so people's requests go first when it waits"
			}
		}
		if patch["max_concurrent"] != nil {
			fix += ". Agents keep working, just with fewer requests at a time"
		}
		var action *InsightAction
		if len(patch) > 0 {
			action = &InsightAction{Kind: "key", Key: kid, Model: m.Name, Patch: patch, Label: label}
		} else {
			fix = fmt.Sprintf("%s has one slot to share and %s already runs as batch: add a slot (another backend, or a higher max_concurrent if the GPU allows)", m.Name, k.Name)
		}
		out = append(out, Insight{ID: "report_key_dominates:" + kid + ":" + m.Name, Rule: "report_key_dominates", Severity: "warn", Model: m.Name, User: k.Name,
			Title:      "One key holds most of a busy model",
			Detail:     fmt.Sprintf("%s held %s of %s's slot time %s, with no limit on how many requests it runs at once, while other requests were refused or queued.", k.Name, pctText(share), m.Name, span),
			Suggestion: fix + ".",
			Evidence:   []string{fmt.Sprintf("%s of %s requests", humanInt(k.Requests), humanInt(rep.Summary.Requests)), fmt.Sprintf("%s refused for full slots on %s", humanInt(m.Failed[catCapacity]), m.Name)},
			Action:     action})
	}

	// 4. Clients calling a model that can't answer: each key by its own
	// failures, on every model it called (not only the ones it shows).
	for _, k := range rep.Keys {
		if k.ID == "(other)" {
			continue
		}
		for _, mn := range slices.Sorted(maps.Keys(k.models)) {
			m := model[mn]
			if m == nil || mn == "(other)" {
				continue
			}
			unknown := !m.Configured && m.OK == 0
			n, why := k.disabled[mn], "all its backends are disabled"
			if unknown {
				n, why = k.failed[mn], "it isn't in the config"
			}
			if n < 20 {
				continue
			}
			out = append(out, Insight{ID: "report_disabled_model:" + k.ID + ":" + mn, Rule: "report_disabled_model", Severity: "warn", Model: mn, User: k.Name,
				Title:      "A client keeps calling a model that can't answer",
				Detail:     fmt.Sprintf("%s sent requests to %s %s, but %s, so %s of them failed.", k.Name, mn, span, why, humanInt(n)),
				Suggestion: "Point the client at a model that is enabled, or give this model a fallback (Models → Fallbacks) so its requests go to one that works.",
				Evidence:   []string{fmt.Sprintf("%s failed requests", humanInt(n))}, Link: "#/models"})
		}
	}

	// 5. A queue wait shorter than the answers it waits for.
	for _, m := range rep.Models {
		if m.Failed[catCapacity] < 20 || m.LatencyP50 <= int64(rep.QueueSecs)*1000 {
			continue
		}
		out = append(out, Insight{ID: "report_queue_short:" + m.Name, Rule: "report_queue_short", Severity: "info", Model: m.Name,
			Title:      "Requests give up waiting before a slot frees",
			Detail:     fmt.Sprintf("%s's answers take %s (median), but a request waits at most %d s (queue_seconds) for a slot. When every slot is taken, waiting requests are refused before one comes free.", m.Name, durText(m.LatencyP50), rep.QueueSecs),
			Suggestion: "For clients that can wait (agents, scripts), raise queue_seconds or send their work through the Batch API, which waits for capacity on its own. Interactive users are better served by more slots.",
			Evidence:   []string{fmt.Sprintf("%s refused for full slots", humanInt(m.Failed[catCapacity]))}, Link: "#/settings"})
	}

	// 6. Clients giving up.
	for _, k := range rep.Keys {
		if k.ClientGone < 20 || float64(k.ClientGone) < 0.05*float64(k.Requests) {
			continue
		}
		out = append(out, Insight{ID: "report_client_gone:" + k.ID, Rule: "report_client_gone", Severity: "info", User: k.Name,
			Title:      "A client often gives up before its answer",
			Detail:     fmt.Sprintf("%s disconnected before the answer on %s of its requests (%s) %s. Its successful answers took %s (median).", k.Name, humanInt(k.ClientGone), pctText(float64(k.ClientGone)/float64(k.Requests)), span, durText(k.LatencyP50)),
			Suggestion: "If answers are slow, the client's timeout may be shorter than they take: raise it, or ask for streaming. If they're quick, the client is cancelling on its own. The work done for a request it abandoned is wasted.",
			Evidence:   []string{fmt.Sprintf("%s of %s requests", humanInt(k.ClientGone), humanInt(k.Requests))}, Link: "#/keys"})
	}

	// 7. No limits on any key while requests compete.
	var contended int64
	for _, c := range rep.Categories {
		if c.Category == catCapacity {
			contended = c.Count
		}
	}
	liveUsed, limited := 0, 0
	for _, k := range rep.Keys {
		if !k.Live || k.Limits == nil {
			continue
		}
		liveUsed++
		if k.Limits.MaxConcurrent > 0 || k.Limits.DailyTokens > 0 || k.Limits.MonthlyTokens > 0 {
			limited++
		}
	}
	if liveUsed >= 2 && limited == 0 && contended > 0 {
		out = append(out, Insight{ID: "report_no_key_limits", Rule: "report_no_key_limits", Severity: "info",
			Title:      "No key has a limit",
			Detail:     fmt.Sprintf("%d keys sent requests %s and none has max_concurrent or a token quota, so any one of them can take every slot.", liveUsed, span),
			Suggestion: "Give agents and scripts a max_concurrent (and priority \"batch\"), and people a daily token quota if usage needs a ceiling. Keys → Edit.",
			Link:       "#/keys"})
	}

	// 8. Slow first tokens from the engine itself.
	for _, m := range rep.Models {
		if m.ttft.N < 50 || m.TTFTP95 < 30_000 || m.EngineTTFTP95 < m.TTFTP95*7/10 {
			continue
		}
		out = append(out, Insight{ID: "report_slow_start:" + m.Name, Rule: "report_slow_start", Severity: "info", Model: m.Name,
			Title:      "The engine is slow to start answers",
			Detail:     fmt.Sprintf("1 in 20 of %s's answers took over %s to start, and most of that was the engine's own time (%s at p95), not the router's queue: long prompts are being processed, and everyone sharing the engine waits behind them.", m.Name, durText(m.TTFTP95), durText(m.EngineTTFTP95)),
			Suggestion: "Set max_prompt_tokens to bound the largest prompts, turn on prefix caching on the engine if it has it, or give the clients with long contexts (agents) a backend of their own.",
			Evidence:   []string{"time to first token p95 " + durText(m.TTFTP95), "engine's own p95 " + durText(m.EngineTTFTP95)}, Link: "#/models"})
	}

	seen := map[string]bool{}
	uniq := out[:0]
	for _, ins := range out {
		if !seen[ins.ID] {
			seen[ins.ID] = true
			uniq = append(uniq, ins)
		}
	}
	out = uniq
	sort.SliceStable(out, func(i, j int) bool {
		if a, b := severityRank[out[i].Severity], severityRank[out[j].Severity]; a != b {
			return a < b
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func modelSaturated(rep *usageReport, name string) bool {
	for _, b := range rep.Backends {
		if !b.Disabled && slices.Contains(b.Models, name) && b.Conc.AtLimit >= 0.10 {
			return true
		}
	}
	return false
}

// ---- running and keeping reports

type reportStore struct {
	mu       sync.Mutex
	dir      string
	running  int // the range being built, in days (0: none)
	started  time.Time
	progress atomic.Int64
	lastErr  map[int]string
}

func newReportStore(dataDir string) *reportStore {
	return &reportStore{dir: filepath.Join(dataDir, "reports"), lastErr: map[int]string{}}
}

func (st *reportStore) path(days int) string {
	return filepath.Join(st.dir, fmt.Sprintf("usage-%dd.json", days))
}

// start claims the one run; false when one is running.
func (st *reportStore) start(days int) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.running != 0 {
		return false
	}
	st.running, st.started = days, time.Now()
	st.progress.Store(0)
	return true
}

func (st *reportStore) finish(days int, rep *usageReport, err error) {
	if err == nil {
		var data []byte
		if data, err = json.Marshal(rep); err == nil {
			if err = os.MkdirAll(st.dir, 0o700); err == nil {
				err = atomicWriteDurable(st.path(days), data, 0o600)
			}
		}
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	st.running = 0
	if err != nil {
		st.lastErr[days] = err.Error()
	} else {
		delete(st.lastErr, days)
	}
}

// load reads the kept report of a range: nil and "" when there is none (it
// never ran), nil and why when the file is there but can't be used, so the
// page says so instead of showing no report. The details go to the log.
func (st *reportStore) load(days int) (json.RawMessage, string) {
	path := st.path(days)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ""
	}
	if err != nil {
		log.Printf("usage report: reading %s: %v", path, err)
		return nil, fmt.Sprintf("The saved %d-day report can't be read (see the router's log). Run the report again to replace it.", days)
	}
	if why := savedReportFault(data, days); why != "" {
		log.Printf("usage report: %s isn't a usable %d-day report (%s); it's left as it is until the next run replaces it", path, days, why)
		return nil, fmt.Sprintf("The saved %d-day report is damaged. Run the report again to replace it.", days)
	}
	return data, ""
}

// savedReportFault is why data isn't a days-day report the page can show
// (the objects it reads, with the types a report has), or "".
func savedReportFault(data []byte, days int) string {
	var rep usageReport
	if err := json.Unmarshal(data, &rep); err != nil {
		return err.Error()
	}
	if rep.Version != 1 || rep.Days != days {
		return fmt.Sprintf("version %d, range %d days", rep.Version, rep.Days)
	}
	var top map[string]json.RawMessage
	json.Unmarshal(data, &top)
	for _, k := range []string{"scan", "summary", "concurrency"} {
		if v := bytes.TrimSpace(top[k]); len(v) == 0 || v[0] != '{' {
			return k + " is missing"
		}
	}
	if slices.Contains(rep.Keys, nil) || slices.Contains(rep.Models, nil) || slices.Contains(rep.Backends, nil) {
		return "an empty row"
	}
	return ""
}

func (s *Server) reportInput(days int) reportInput {
	cfg := s.cfg.Load()
	return reportInput{dir: filepath.Join(cfg.DataDir, "usage"), cfg: cfg, keys: s.keys.List(), days: days, now: time.Now(), progress: &s.reports.progress}
}

func reportDays(v string) (int, bool) {
	n, err := strconv.Atoi(cmp.Or(v, "30"))
	return n, err == nil && reportRanges[n]
}

// handleReportRun starts a report in the background: POST /admin/reports/usage {"days": 30}.
func (s *Server) handleReportRun(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Days int `json:"days"`
	}
	var data []byte
	var err error
	if r.Body != nil {
		data, err = io.ReadAll(io.LimitReader(r.Body, 4<<10+1))
		if err == nil && len(data) > 4<<10 {
			err = errors.New("body too large")
		}
	}
	if err == nil && len(bytes.TrimSpace(data)) > 0 {
		err = json.Unmarshal(data, &in)
	}
	if err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Invalid request body.")
		return
	}
	days := cmp.Or(in.Days, 30)
	if !reportRanges[days] {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_range", "days must be 1, 7 or 30.")
		return
	}
	noteAction(r, "report.run", fmt.Sprintf("usage %dd", days))
	if !s.reports.start(days) {
		apiError(w, http.StatusConflict, "invalid_request_error", "report_running", "A report is already being built; try again when it's done.")
		return
	}
	in2 := s.reportInput(days)
	ctx := s.bg
	if !s.bgWork.goBG(func() {
		rep, err := buildReport(ctx, in2)
		if err != nil {
			log.Printf("usage report (%d days): %v", days, err)
		}
		s.reports.finish(days, rep, err)
	}) {
		s.reports.finish(days, nil, errors.New("the router is shutting down"))
		apiError(w, http.StatusServiceUnavailable, "api_error", "shutting_down", "The router is shutting down.")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"running": true, "days": days})
}

// handleReportGet answers the last report of a range, and whether one is
// being built: GET /admin/reports/usage?days=30.
func (s *Server) handleReportGet(w http.ResponseWriter, r *http.Request) {
	days, ok := reportDays(r.URL.Query().Get("days"))
	if !ok {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_range", "days must be 1, 7 or 30.")
		return
	}
	st := s.reports
	rep, saveErr := st.load(days)
	st.mu.Lock()
	out := map[string]any{"days": days, "report": rep, "running": st.running != 0}
	if saveErr != "" {
		out["saved_error"] = saveErr
	}
	if st.running != 0 {
		out["running_days"] = st.running
		out["progress_rows"] = st.progress.Load()
		out["running_seconds"] = int(time.Since(st.started).Seconds())
	}
	if e := st.lastErr[days]; e != "" {
		out["error"] = e
	}
	st.mu.Unlock()
	// Findings snoozed on the Advisor stay snoozed here.
	if rep != nil {
		out["snoozed"] = s.snoozedIDs(time.Now())
	}
	writeJSON(w, http.StatusOK, out)
}

// snoozedIDs are the advice ids snoozed right now.
func (s *Server) snoozedIDs(now time.Time) []string {
	ids := []string{}
	if s.insightStore == nil {
		return ids
	}
	return s.insightStore.snoozedIDs(now)
}

// ---- the CLI: llmodelrouter report

func reportText(rep *usageReport) string {
	var b strings.Builder
	s := rep.Summary
	fmt.Fprintf(&b, "Usage report: last %d days (%s to %s), %s rows read in %.1fs\n\n", rep.Days,
		rep.From.Local().Format("2006-01-02 15:04"), rep.To.Local().Format("2006-01-02 15:04"), humanInt(rep.Scan.Rows), rep.Scan.Seconds)
	fmt.Fprintf(&b, "Requests     %s (%.0f a day; busiest %s with %s), %d active days\n", humanInt(s.Requests), s.PerDay, s.BusiestDay, humanInt(s.BusiestCount), s.ActiveDays)
	fmt.Fprintf(&b, "Success      %s ok (%s)\n", humanInt(s.OK), pctText(s.SuccessRate))
	fmt.Fprintf(&b, "Tokens       %s (%s a day)\n", humanInt(s.Tokens), humanInt(int64(s.TokensPerDay)))
	fmt.Fprintf(&b, "Keys         %d used, %d end users\n", s.Keys, s.EndUsers)
	fmt.Fprintf(&b, "Concurrency  peak %d, p95 %d while busy, busy %s of the time\n\n", rep.All.Peak, rep.All.P95Busy, pctText(rep.All.BusyShare))
	if len(rep.Categories) > 0 {
		b.WriteString("What's failing\n")
		for _, c := range rep.Categories {
			fmt.Fprintf(&b, "  %-13s %8s (%5s)  %s / %s  %s\n", c.Category, humanInt(c.Count), pctText(c.Share), c.TopModel, c.TopKey, c.Example)
		}
		b.WriteString("\n")
	}
	b.WriteString("Keys\n")
	for i, k := range rep.Keys {
		if i == 10 {
			break
		}
		fmt.Fprintf(&b, "  %-24s %8s req (%5s)  %10s tokens (%5s)  ok %s\n", k.Name, humanInt(k.Requests), pctText(k.Share), humanInt(k.Tokens), pctText(k.TokenShare), pctText(k.SuccessRate))
	}
	b.WriteString("\nModels\n")
	for _, m := range rep.Models {
		fmt.Fprintf(&b, "  %-24s %8s req  ok %5s  latency p50 %s p95 %s  first token p95 %s\n", m.Name, humanInt(m.Requests), pctText(m.SuccessRate), durOrDash(m.LatencyP50), durOrDash(m.LatencyP95), durOrDash(m.TTFTP95))
	}
	b.WriteString("\nBackends\n")
	for _, x := range rep.Backends {
		state := ""
		if x.Disabled {
			state = " (disabled)"
		}
		last := "never"
		if !x.lastOK.IsZero() {
			last = x.lastOK.Local().Format("Jan 2 15:04")
		}
		peak, busy, at := strconv.Itoa(x.Conc.Peak), pctText(x.Conc.BusyShare), pctText(x.Conc.AtLimit)
		if x.NoConc {
			peak, busy, at = "-", "-", "-"
		}
		fmt.Fprintf(&b, "  %-36s %8s req  slots %d  peak %s  busy %s  at limit %s  last ok %s%s\n", x.URL, humanInt(x.Requests), x.MaxConcurrent, peak, busy, at, last, state)
	}
	if len(rep.Findings) > 0 {
		b.WriteString("\nFindings\n")
		for _, f := range rep.Findings {
			fmt.Fprintf(&b, "  [%s] %s\n      %s\n      Fix: %s\n", f.Severity, f.Title, f.Detail, f.Suggestion)
		}
	}
	return b.String()
}

// cmdReport builds a usage report offline from the data directory, like
// inspect: nothing listens and nothing is contacted.
func cmdReport(w io.Writer, cfgPath string, days int, asJSON bool) error {
	cfg, err := loadConfig(cfgPath)
	if err != nil {
		return err
	}
	if !reportRanges[days] {
		return errors.New("-days must be 1, 7 or 30")
	}
	ks, err := openKeyStore(filepath.Join(cfg.DataDir, "keys.json"))
	if err != nil {
		return err
	}
	rep, err := buildReport(context.Background(), reportInput{dir: filepath.Join(cfg.DataDir, "usage"), cfg: cfg, keys: ks.List(), days: days, now: time.Now()})
	if err != nil {
		return err
	}
	if asJSON {
		data, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return err
		}
		_, err = w.Write(append(data, '\n'))
		return err
	}
	_, err = io.WriteString(w, reportText(rep))
	return err
}
