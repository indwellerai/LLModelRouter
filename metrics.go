package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llmodelrouter/internal/prom"

	"llmodelrouter/internal/rawjson"
)

// Engine metrics: every backend's inference server (vLLM, llama.cpp) is
// scraped for its Prometheus /metrics. The same scrape doubles as an active
// health check; servers without metrics get a GET {url}/models check instead.

const (
	scrapeEvery   = 5 * time.Second
	idleEvery     = 15 * time.Second // scrape interval while a healthy server has no work
	downAfter     = 2                // consecutive soft failures (timeouts) before a server counts as down
	modelsEvery   = 15 * time.Second
	redetectEvery = 5 * time.Minute
	historyEvery  = 15 * time.Second
	historyLen    = 240 // 1 hour at 15s
	latencyWindow = 5 * time.Minute
	snapshotTTL   = 15 * time.Second
)

// enginePrefixes are the engines whose metrics the router reads (see
// compute); of those, only engineFamilies are kept.
var enginePrefixes = []string{"vllm:", "llamacpp:", "sglang:"}

// engineFamilies are the metrics compute reads (a histogram's _bucket, _sum
// and _count samples count as its family). Anything else an engine exports
// under its prefix, however many names, is skipped unparsed: an exporter
// with 190,000 made-up names mustn't cost the router 150 MB a scrape.
var engineFamilies = map[string]bool{}

func init() {
	for _, n := range []string{
		"vllm:num_requests_running", "vllm:num_requests_waiting", "vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc",
		"vllm:prompt_tokens_total", "vllm:prompt_tokens", "vllm:generation_tokens_total", "vllm:generation_tokens",
		"vllm:prefix_cache_queries_total", "vllm:prefix_cache_queries", "vllm:gpu_prefix_cache_queries_total", "vllm:gpu_prefix_cache_queries",
		"vllm:prefix_cache_hits_total", "vllm:prefix_cache_hits", "vllm:gpu_prefix_cache_hits_total", "vllm:gpu_prefix_cache_hits",
		"vllm:request_success_total", "vllm:request_success", "vllm:time_to_first_token_seconds",
		"vllm:inter_token_latency_seconds", "vllm:time_per_output_token_seconds", "vllm:request_queue_time_seconds",
		"vllm:num_preemptions_total", "vllm:num_preemptions",
		"llamacpp:requests_processing", "llamacpp:requests_deferred", "llamacpp:kv_cache_usage_ratio",
		"llamacpp:prompt_tokens_total", "llamacpp:tokens_predicted_total", "llamacpp:predicted_tokens_seconds",
		"llamacpp:n_busy_slots_per_decode", "llamacpp:prompt_tokens_cached_total",
		// SGLang (--enable-metrics). Its prefix (radix) cache
		// hit rate is a gauge of its own, and it has no queue-time histogram.
		"sglang:num_running_reqs", "sglang:num_queue_reqs", "sglang:token_usage",
		"sglang:prompt_tokens_total", "sglang:generation_tokens_total", "sglang:cache_hit_rate",
		"sglang:time_to_first_token_seconds", "sglang:inter_token_latency_seconds",
		"sglang:request_time_per_output_token_seconds",
	} {
		engineFamilies[n] = true
	}
}

// engineFamily reports a sample name of one of engineFamilies: the
// scraper's filter (prom.ParseFor). Another engine's name, or any name
// without an engine's prefix, is turned down at its first bytes.
func engineFamily(name []byte) bool {
	if !hasAnyPrefix(name, enginePrefixes) {
		return false
	}
	if engineFamilies[string(name)] {
		return true
	}
	for _, suf := range []string{"_bucket", "_sum", "_count"} {
		if bytes.HasSuffix(name, []byte(suf)) && engineFamilies[string(name[:len(name)-len(suf)])] {
			return true
		}
	}
	return false
}

func hasAnyPrefix(b []byte, prefixes []string) bool {
	for _, p := range prefixes {
		if bytes.HasPrefix(b, []byte(p)) {
			return true
		}
	}
	return false
}

// ---- per-server state ----

// EngineSnapshot is the normalized view of one inference server. Pointer
// fields are null when the engine doesn't report that metric.
type EngineSnapshot struct {
	Engine      string             `json:"engine"` // vllm, llamacpp, sglang, none
	Health      string             `json:"health"` // up, down, unknown
	Error       string             `json:"error,omitempty"`
	Scraped     time.Time          `json:"scraped"`
	Models      []string           `json:"engine_models,omitempty"`
	Running     *float64           `json:"running"`
	Waiting     *float64           `json:"waiting"`
	KVCache     *float64           `json:"kv_cache"`
	PromptTPS   *float64           `json:"prompt_tps"`
	GenTPS      *float64           `json:"gen_tps"`
	SlotTPS     *float64           `json:"slot_tps,omitempty"`
	PrefixHit   *float64           `json:"prefix_hit"`
	TTFTp50     *float64           `json:"ttft_p50_ms"`
	TTFTp95     *float64           `json:"ttft_p95_ms"`
	ITLp50      *float64           `json:"itl_p50_ms"`
	QueueP50    *float64           `json:"queue_p50_ms"`
	BusySlots   *float64           `json:"busy_slots,omitempty"`
	Slots       *float64           `json:"slots,omitempty"`       // llama.cpp: total parallel slots (from /props)
	ContextLen  *float64           `json:"context_len,omitempty"` // context window in tokens (llama.cpp n_ctx, vLLM max_model_len)
	PromptTotal *float64           `json:"prompt_tokens_total"`
	GenTotal    *float64           `json:"generation_tokens_total"`
	Finished    map[string]float64 `json:"finished,omitempty"`
	Preemptions *float64           `json:"preemptions_total,omitempty"` // vLLM: requests evicted from the KV cache and recomputed
	ClockSkew   *float64           `json:"clock_skew_s,omitempty"`      // server's Date header minus our clock, seconds
}

type HistPoint struct {
	T       int64    `json:"t"`
	GenTPS  *float64 `json:"gen_tps"`
	Prompt  *float64 `json:"prompt_tps"`
	Running *float64 `json:"running"`
	Waiting *float64 `json:"waiting"`
	KVCache *float64 `json:"kv_cache"`
	Preempt *float64 `json:"preemptions_total,omitempty"`
	Prefix  *float64 `json:"prefix_hit,omitempty"`
}

type histFrame struct {
	t              time.Time
	ttft, itl, que map[float64]float64
	pq, ph         float64
}

type metricsCfg struct {
	mode string // auto | off
	url  string // metrics URL
}

type engineState struct {
	metricsURL string
	apiURL     string
	apiCred    cred // the API key and its account scope

	healthy    atomic.Int32 // 0 unknown, 1 up, 2 down
	authFailed atomic.Bool  // the last check that failed was a 401 to the router's key (see credentialRejected)
	apiBad     atomic.Bool  // the last API check behind working metrics failed: check it on every scrape until it answers
	apiFails   atomic.Int32 // API checks failed in a row while the metrics on the same server answered (see apiFailRun)
	hardDown   atomic.Bool  // down for a definite reason (refused, loading), not timeouts
	upSince    atomic.Int64 // when it last came back up after being down (unix nanos); see rampLimit
	waiting    atomic.Int64
	freshUntil atomic.Int64
	busy       atomic.Bool
	active     atomic.Bool  // router has requests in flight to this server
	nextScrape atomic.Int64 // unix nanos; idle servers are scraped less often

	downSince   time.Time // guarded by mu
	downAlerted bool
	// downAlertHold: a down alert that couldn't be delivered isn't tried
	// again before this (under mu).
	downAlertHold time.Time
	fails         int             // consecutive failed checks
	ups           int             // consecutive good checks while down
	slots         float64         // llama.cpp total slots, refreshed with lastProps
	ctxLen        float64         // context window, refreshed with lastProps
	models        map[string]bool // upstream models the routes ask this server for (vLLM's /models may list several)
	lastDown      time.Time
	downs         []time.Time   // when each outage in the last 24h began
	downCh        chan struct{} // closed when the server goes down; see downSignal
	lastProps     time.Time
	outage        *openOutage // the outage in progress, for the outage log
	skew          *float64    // last measured clock skew (server Date minus ours), seconds

	mu              sync.Mutex
	mode            string
	kind            string // "", vllm, llamacpp, none
	lastDetect      time.Time
	lastModelsCheck time.Time
	prev            struct {
		t           time.Time
		prompt, gen float64
		ok          bool
	}
	window   []histFrame
	snap     EngineSnapshot
	history  []HistPoint
	lastHist time.Time
}

func (e *engineState) isDown() bool { return e != nil && e.healthy.Load() == 2 }

// downInfo says since when and why the server is considered down.
func (e *engineState) downInfo() (time.Time, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.downSince, e.snap.Error
}

func (e *engineState) queued(now int64) int64 {
	if e == nil || e.freshUntil.Load() < now {
		return 0
	}
	return e.waiting.Load()
}

func (e *engineState) snapshot() (EngineSnapshot, []HistPoint, string, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.snap
	if s.Health == "" {
		s.Health = "unknown"
	}
	if s.Engine == "" {
		s.Engine = e.kind
	}
	return s, append([]HistPoint(nil), e.history...), e.mode, e.metricsURL
}

// defaultMetricsURL maps an OpenAI base URL (http://host:8000/v1) to the
// server's Prometheus endpoint (http://host:8000/metrics).
func defaultMetricsURL(apiURL string) string {
	return strings.TrimSuffix(strings.TrimRight(apiURL, "/"), "/v1") + "/metrics"
}

// ---- scraper ----

type Scraper struct {
	s *Server
	// listing: a model-list check round (checkModels) is running; a tick
	// meanwhile starts none.
	listing atomic.Bool
	mu      sync.Mutex
	states  map[string]*engineState
	// dropped remembers how many IDs each deployment's last discovery list
	// left out (by Backend.tag), so the log says so when it changes, not
	// every round. attach forgets deployments that are gone.
	dropMu  sync.Mutex
	dropped map[string]int
	// listBad: deployments (by Backend.tag) whose last 200 discovery answer
	// was no usable model list, and why (a fixed phrase): logged when it
	// changes, and shown as llmodelrouter_discovery_invalid and in /status.
	listBad map[string]badList
}

// badList is a deployment whose discovery answer wasn't a model list.
type badList struct{ url, reason string }

func newScraper(s *Server) *Scraper {
	return &Scraper{s: s, states: map[string]*engineState{}, dropped: map[string]int{}, listBad: map[string]badList{}}
}

// noteDropped records n for the deployment and reports whether it changed.
func (sc *Scraper) noteDropped(tag string, n int) bool {
	sc.dropMu.Lock()
	defer sc.dropMu.Unlock()
	last := sc.dropped[tag]
	if n == 0 {
		delete(sc.dropped, tag)
	} else {
		sc.dropped[tag] = n
	}
	return last != n
}

// noteListInvalid records why b's last discovery answer wasn't a model list
// ("" when it was one) and reports whether that changed.
func (sc *Scraper) noteListInvalid(b *Backend, reason string) bool {
	sc.dropMu.Lock()
	defer sc.dropMu.Unlock()
	tag := b.tag()
	last := sc.listBad[tag].reason
	if reason == "" {
		delete(sc.listBad, tag)
	} else {
		sc.listBad[tag] = badList{safeURL(b.URL), reason}
	}
	return last != reason
}

// invalidLists is a copy of listBad.
func (sc *Scraper) invalidLists() map[string]badList {
	sc.dropMu.Lock()
	defer sc.dropMu.Unlock()
	return maps.Clone(sc.listBad)
}

func (sc *Scraper) run(ctx context.Context) {
	sc.tick(false)
	t := time.NewTicker(scrapeEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sc.tick(false)
		}
	}
}

// attach maps every backend in the current router to its server state,
// creating state for new servers and forgetting removed ones.
func (sc *Scraper) attach() []*engineState {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	rt := sc.s.router.Load()
	seen := map[string]bool{}
	busy := map[*engineState]bool{}
	models := map[*engineState]map[string]bool{}
	tags := map[string]bool{}
	attached := map[*Backend]bool{} // one health state per deployment, set by its first binding
	for _, r := range rt.routes {
		for _, b := range r.Backends {
			tags[b.tag()] = true
			cfg := b.metrics
			// One state per health identity: what is scraped, which API is
			// checked and with which credential and scope. A rotated key gets
			// fresh state (never an old key), deployments that merely share a
			// metrics URL don't share health, and neither do two projects or
			// organizations behind one key (each is checked with its own).
			who := credTag(b.APIKey) + "\x00" + b.Org + "\x00" + b.Project
			key := cfg.url + "\x00" + b.URL + "\x00" + who
			if cfg.mode == "off" {
				key = "off:" + b.URL + "\x00" + who
			}
			st := sc.states[key]
			if st == nil {
				st = &engineState{metricsURL: cfg.url, apiURL: b.URL, apiCred: b.cred()}
				sc.states[key] = st
			}
			st.mu.Lock()
			st.mode = cfg.mode
			st.mu.Unlock()
			if !attached[b.Backend] {
				// A deployment's first binding sets its health state;
				// config validation (checkHealthAgrees) makes the others'
				// settings the same, so a later one can't swap it.
				b.eng.Store(st)
				attached[b.Backend] = true
			}
			seen[key] = true
			if b.inflight.Load() > 0 {
				busy[st] = true
			}
			if models[st] == nil {
				models[st] = map[string]bool{}
			}
			if b.Model != "" {
				models[st][b.Model] = true
			}
		}
	}
	for st, m := range models {
		st.mu.Lock()
		st.models = m
		st.mu.Unlock()
	}
	var out []*engineState
	for k, st := range sc.states {
		if !seen[k] {
			delete(sc.states, k)
			continue
		}
		st.active.Store(busy[st])
		out = append(out, st)
	}
	sc.dropMu.Lock()
	for t := range sc.dropped {
		if !tags[t] {
			delete(sc.dropped, t)
		}
	}
	for t := range sc.listBad {
		if !tags[t] {
			delete(sc.listBad, t)
		}
	}
	sc.dropMu.Unlock()
	return out
}

// tick scrapes every server that is due; with wait it scrapes all of them and
// blocks until done. A healthy server with nothing running is only due every
// idleEvery (vLLM's /metrics is ~64 KB, which adds up over Wi-Fi).
// checkGate bounds health checks and metrics scrapes running at once, so a
// big config doesn't open a connection to every server in the same instant.
var checkGate = newGate(16)

func (sc *Scraper) tick(wait bool) {
	var due, running []*engineState
	now := time.Now().UnixNano()
	for _, st := range sc.attach() {
		if !wait && !st.active.Load() && now < st.nextScrape.Load() {
			continue
		}
		if st.busy.CompareAndSwap(false, true) {
			due = append(due, st)
		} else if wait {
			running = append(running, st)
		}
	}
	// With wait, a server whose scrape is already running (the background
	// loop's) is scraped again once that one ends, so the caller sees a
	// check made after it called: before, it was skipped,
	// and a test's forced check after changing a server could miss it.
	// Only tests wait.
	defer func() {
		for _, st := range running {
			for !st.busy.CompareAndSwap(false, true) {
				time.Sleep(time.Millisecond)
			}
			checkGate.enter()
			sc.scrape(st)
			checkGate.leave()
			st.busy.Store(false)
		}
	}()
	// A few workers go through the due checks (not a goroutine per server
	// waiting its turn); checkGate also bounds overlapping ticks.
	var wg sync.WaitGroup
	next := make(chan *engineState, len(due))
	for _, st := range due {
		next <- st
	}
	close(next)
	for range min(len(due), cap(checkGate)) {
		wg.Add(1)
		if !sc.s.bgWork.goBG(func() {
			defer wg.Done()
			for st := range next {
				checkGate.enter()
				sc.scrape(st)
				checkGate.leave()
				st.busy.Store(false)
			}
		}) {
			wg.Done() // shutting down
		}
	}
	if wait {
		wg.Wait()
	}
	if sc.s.disc.due(time.Now()) {
		if wait {
			sc.discover()
		} else {
			sc.s.bgWork.goBG(sc.discover)
		}
	}
	sc.recheckMissing(wait)
}

// checkModelsEvery is how often an exact deployment's model is looked up in
// its server's /models list (check_model); one marked missing is looked up
// every modelsEvery, to notice it back soon.
var checkModelsEvery = 60 * time.Second

// recheckMissing looks each pinned deployment's model up in its server's model
// list: one not listed is marked missing (Backend.modelMissing: not ready,
// health state model_missing, ranked after deployments that have it: see
// Router.order), one listed again is
// cleared. Deployments marked missing by an answer (404 model_not_found) are
// looked up too, so they're found back while nothing is sent to them (a load
// balancer that trusts /ready). At most cap(checkGate) lookups run at once,
// by that many workers, and a round never overlaps the previous one.
func (sc *Scraper) recheckMissing(wait bool) {
	if !sc.listing.CompareAndSwap(false, true) {
		return
	}
	now := time.Now().UnixNano()
	seen := map[*Backend]bool{}
	var due []*Backend
	var probes []attempt // refused credentials whose list can't decide (auth_probe)
	for _, r := range sc.s.router.Load().routes {
		for _, b := range r.Backends {
			if seen[b.Backend] || b.disabled {
				continue
			}
			// A refused credential is asked for the list once its cooldown
			// is over (any route): an answer clears the refusal, without
			// waiting for inference readiness keeps away.
			refused := b.authFailed.Load() && !b.coolingAt(now)
			if refused && b.authProbe && b.effModel != "" && b.listUndecided.Load() != 0 && now-b.authProbeAt.Load() >= int64(authProbeEvery) {
				b.authProbeAt.Store(now)
				probes = append(probes, attempt{route: r, backend: b})
			}
			if b.effModel == "" && !refused {
				continue // a prefix route's backend serves whatever is asked
			}
			// Only a pinned model is looked up unasked: an exact route without
			// one sends its own name, which a server answering to any name
			// (llama.cpp, Ollama) needn't list.
			missing := b.modelMissing.Load() || b.modelUnlisted.Load() || refused
			if !missing && (!b.checkModel || b.Model == "") {
				continue
			}
			// Not yet verified (startup, an empty list) is looked up as
			// often as missing: /ready waits for it.
			missing = missing || b.modelUnverified()
			seen[b.Backend] = true
			every := checkModelsEvery
			if missing {
				every = modelsEvery
			}
			if last := b.missingCheck.Load(); last != 0 && now-last < int64(every) {
				continue
			}
			b.missingCheck.Store(now)
			due = append(due, b.Backend)
		}
	}
	if len(probes) > 0 {
		// Few (one per refused deployment a minute), sent one at a time by
		// one worker (before, one goroutine each), each
		// bounded by checkGate like other checks.
		sc.s.bgWork.goBG(func() {
			for _, a := range probes {
				checkGate.enter()
				sc.authProbe(a)
				checkGate.leave()
			}
		})
	}
	if len(due) == 0 {
		sc.listing.Store(false)
		return
	}
	// Deployments on one server with one credential and scope share its
	// list: it's fetched once a round and read for each of them.
	groups := map[listSource][]*Backend{}
	var order []listSource
	for _, b := range due {
		k := listSource{b.URL, b.cred()}
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], b)
	}
	next := make(chan []*Backend, len(order))
	for _, k := range order {
		next <- groups[k]
	}
	close(next)
	var wg sync.WaitGroup
	for range min(len(order), cap(checkGate)) {
		wg.Add(1)
		if !sc.s.bgWork.goBG(func() {
			defer wg.Done()
			for bs := range next {
				checkGate.enter()
				sc.checkListed(bs...)
				checkGate.leave()
			}
		}) {
			wg.Done() // shutting down
		}
	}
	finish := func() { wg.Wait(); sc.listing.Store(false) }
	if wait {
		finish()
	} else if !sc.s.bgWork.goBG(finish) {
		sc.listing.Store(false)
	}
}

// listSource is what a /models list depends on: the server and the
// credential and scope asking for it.
type listSource struct {
	url string
	c   cred
}

// checkListed looks each deployment's model up in their server's /models
// list (ids, and llama.cpp's aliases; all of bs share a listSource, so it's
// fetched once) and marks or clears it. An answer that isn't a list (an
// error, a server without the endpoint, a key that may infer but not list)
// decides nothing; a well-formed empty one only un-verifies the model for
// readiness (modelUnverified).
func (sc *Scraper) checkListed(bs ...*Backend) {
	if len(bs) == 0 {
		return
	}
	started := time.Now().UnixNano()
	code, body, err := sc.get(bs[0].URL+"/models", bs[0].cred(), 4*time.Second)
	// An answer that isn't a list (403, 404, an error body) can't say
	// whether a refused credential is accepted again: auth_probe may.
	undecided := func() {
		for _, b := range bs {
			if b.authFailed.Load() {
				b.listUndecided.Store(started)
			}
		}
	}
	if err != nil {
		return
	}
	if code != http.StatusOK {
		undecided()
		return
	}
	list, err := parseModelList(body)
	if err != nil {
		// No list ({}, "data": null, an error object with a 200, an entry
		// without an id): nothing shows the credential accepted (before, it cleared a refusal). Discovery reads it by
		// the same rule (parseModelList), as no answer.
		undecided()
		return
	}
	for _, b := range bs {
		credAccepted(b, started, "model list")
	}
	if list.empty {
		// A well-formed list of nothing ("data": []): not proof the model
		// is gone (it stays routed), but newer than the evidence it's
		// there, which readiness waits for again (modelUnverified).
		for _, b := range bs {
			b.emptyListAt.Store(started)
		}
		return
	}
	for _, b := range bs {
		if b.effModel != "" {
			applyListed(b, list.ids, list.aliases, started)
		}
	}
}

// credAccepted clears b's refused credential: its server listed models for
// that credential, asked at started, after the refusal (a refusal since is
// newer evidence, and stays). A list shows the key is accepted, not that it
// may infer: if it may not, the next request's 401 refuses it again, for
// another cooldown.
func credAccepted(b *Backend, started int64, how string) {
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	if b.authFailed.Load() && b.authFailedAt.Load() < started {
		b.authFailed.Store(false)
		b.listUndecided.Store(0)
		log.Printf("%s: credential accepted again (%s)", safeURL(b.URL), how)
	}
}

// authProbeEvery is how often auth_probe tests a refused credential whose
// model list can't (a var for tests).
var authProbeEvery = time.Minute

// authProbe tests a's refused credential with a 1-token chat request for
// its model: a chat answer, to a request sent after the refusal, clears it
// (credAccepted). A 401 leaves it; anything else decides nothing. Not a
// client request: nothing is recorded in usage.
//
// It is generation like any other: it is sent only while the
// backend is still in service and refused, and takes one of the server's
// slots (max_concurrent) without waiting: a full server is probed next
// time. And only a whole chat answer (a JSON object with choices, read in
// full) clears the refusal: an empty, HTML, truncated or error 2xx doesn't.
func (sc *Scraper) authProbe(a attempt) {
	b := a.backend
	if sc.s.bg.Err() != nil || !b.authFailed.Load() || !sc.s.router.Load().dispatchable(a) {
		return
	}
	if !b.tryAcquire() {
		return // the server is full: its own traffic goes first
	}
	defer b.release()
	started := time.Now().UnixNano()
	// Spelled as the backend's requests are (cap_field: OpenAI-hosted
	// models refuse max_tokens).
	body, _ := json.Marshal(map[string]any{"model": b.effModel, "messages": []map[string]string{{"role": "user", "content": "ping"}}, cmp.Or(b.capField, "max_tokens"): 1})
	ctx, cancel := context.WithTimeout(sc.s.bg, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.URL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	b.cred().setAuth(req.Header)
	resp, err := sc.s.client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return
	}
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxProbeAnswer+1))
	if err != nil || len(answer) > maxProbeAnswer || !probeAnswerOK(answer) {
		now := time.Now().UnixNano()
		if last := b.probeLog.Load(); now-last >= int64(time.Minute) && b.probeLog.CompareAndSwap(last, now) {
			log.Printf("%s: auth probe answered HTTP %d without a chat answer: credential still refused", safeURL(b.URL), resp.StatusCode)
		}
		return
	}
	credAccepted(b.Backend, started, "auth probe")
}

// maxProbeAnswer bounds an auth probe's answer (a 1-token chat answer).
const maxProbeAnswer = 64 << 10

// probeAnswerOK reports a chat answer: a JSON object without an error whose
// choices hold at least one (hasChoices, the rule a client's buffered answer
// is held to), each usable as a client's answer is checked
// (usableChoices, before which an empty or null choice
// passed).
func probeAnswerOK(answer []byte) bool {
	answer = bytes.TrimSpace(answer)
	if !rawjson.IsObject(answer) {
		return false
	}
	if _, ok := rawjson.Field(answer, "error"); ok {
		return false
	}
	v, _ := rawjson.Field(answer, "choices")
	return hasChoices(v) && usableChoices(v, "/chat/completions")
}

// applyListed marks or clears b's model by a list fetched at started.
func applyListed(b *Backend, ids, aliases []string, started int64) {
	listed := slices.Contains(ids, b.effModel) || slices.Contains(aliases, b.effModel)
	// The list is as of when it was asked for: an answer since (a success,
	// a 404) is newer evidence, and wins.
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	if listed {
		b.modelUnlisted.Store(false)
		b.modelListed.Store(true)
		b.listedAt.Store(started)
		if b.missingAt.Load() < started && b.modelMissing.Swap(false) {
			log.Printf("%s: %s is listed again", safeURL(b.URL), b.effModel)
		}
		return
	}
	if b.okAt.Load() >= started {
		return // a success since the list was asked for is newer evidence
	}
	b.modelListed.Store(false)
	if !b.modelUnlisted.Swap(true) {
		log.Printf("%s: %s isn't in its model list: not ready where check_model is on", safeURL(b.URL), b.effModel)
	}
}

// credTag identifies a credential without keeping it in a map key.
func credTag(key string) string {
	if key == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:8])
}

// metricsKey is the credential to send to the metrics URL: the backend's API
// key only goes to the API's own host, never to a metrics_url elsewhere.
// The scheme must match too, so an https API key is never sent over http.
func (st *engineState) metricsKey() cred {
	if sameOrigin(st.metricsURL, st.apiURL) {
		return st.apiCred
	}
	return cred{}
}

// sameOrigin compares scheme, host and port (default ports made explicit).
func sameOrigin(a, b string) bool {
	oa := originOf(a)
	return oa != "" && oa == originOf(b)
}

// originOf is scheme://host:port with the default port made explicit, or ""
// for an unparseable URL.
func originOf(s string) string {
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return ""
	}
	scheme, port := strings.ToLower(u.Scheme), u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[scheme]
	}
	return scheme + "://" + strings.ToLower(u.Hostname()) + ":" + port
}

func (sc *Scraper) get(url string, c cred, timeout time.Duration) (int, []byte, error) {
	code, body, _, err := sc.fetch(url, c, timeout)
	return code, body, err
}

// What an API's answer to GET /models says about the server.
const (
	apiUp         = iota // 2xx, or a 4xx: a key that may infer but not list models, or no /models at all
	apiDown              // 5xx, 1xx, 3xx
	apiLoading           // llama.cpp's 503 "Loading model": down, but starting
	apiAuthFailed        // 401 to the router's own key: the credential is wrong (down until fixed)
)

// credentialRejected is the check's reason for apiAuthFailed.
const credentialRejected = "credential rejected (HTTP 401): check the backend's api_key"

// apiReachable classifies an answer to GET /models. Both health paths (the
// models check, and the fallback when /metrics fails) use it, so a metrics
// outage can't eject a server the models check would keep.
// A 401 to a request that carried a key (keyed) means that key is refused:
// inference with it will fail too, so it is down, not "reachable". Other 4xx
// (403 for a key that may infer but not list, 404 for no /models) stay up.
func apiReachable(code int, body []byte, keyed bool) int {
	switch {
	case code == http.StatusServiceUnavailable && bytes.Contains(bytes.ToLower(body), []byte("loading")):
		return apiLoading
	case code == http.StatusUnauthorized && keyed:
		return apiAuthFailed
	case code >= 500 || code < 200 || (code >= 300 && code < 400):
		return apiDown
	}
	return apiUp
}

// fetch is get that also returns the response headers.
func (sc *Scraper) fetch(url string, c cred, timeout time.Duration) (int, []byte, http.Header, error) {
	ctx, cancel := context.WithTimeout(sc.s.bg, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	c.setAuth(req.Header)
	resp, err := sc.s.client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxFetch+1))
	if err == nil && len(body) > maxFetch {
		return resp.StatusCode, nil, resp.Header, errFetchTooLarge // not a silently cut parse
	}
	return resp.StatusCode, body, resp.Header, err
}

// maxFetch bounds a health, metrics or discovery answer.
const maxFetch = 8 << 20

var errFetchTooLarge = errors.New("answer larger than 8 MB")

// measureSkew compares the server's Date header with our clock (1s
// resolution; only from quick answers, so latency doesn't count as skew).
func (st *engineState) measureSkew(h http.Header, sent time.Time) {
	if h == nil || time.Since(sent) > time.Second {
		return
	}
	d, err := http.ParseTime(h.Get("Date"))
	if err != nil {
		return
	}
	skew := d.Sub(sent).Seconds()
	if math.Abs(skew) < 2 {
		skew = 0
	}
	st.mu.Lock()
	st.skew = &skew
	st.mu.Unlock()
}

func (sc *Scraper) scrape(st *engineState) {
	now := time.Now()
	st.mu.Lock()
	mode, kind, lastDetect := st.mode, st.kind, st.lastDetect
	st.mu.Unlock()

	if mode == "off" || (kind == "none" && now.Sub(lastDetect) < redetectEvery) {
		sc.modelsCheck(st, now)
		return
	}
	code, body, hdr, err := sc.fetch(st.metricsURL, st.metricsKey(), 3*time.Second)
	st.measureSkew(hdr, now)
	// failed handles metrics that couldn't be read (or parsed).
	failed := func(msg string) {
		msg = maskText(msg, st.apiCred.key)
		// Health must mean "the API answers", not just "/metrics answers": a
		// wrong metrics_url or a metrics-only outage would otherwise block a
		// working backend (routing fails fast when every backend is down). A
		// refused connection on the API's own origin (scheme, host and port:
		// http://gpu/metrics isn't https://gpu/v1) needs no second opinion.
		if msg != "connection refused" || !sameOrigin(st.metricsURL, st.apiURL) {
			c, b, err := sc.get(st.apiURL+"/models", st.apiCred, 3*time.Second)
			if err == nil && apiReachable(c, b, st.apiCred.key != "") == apiAuthFailed {
				sc.markDown(st, now, credentialRejected) // the key is wrong: that's the problem, not metrics
				return
			}
			if err == nil && apiReachable(c, b, st.apiCred.key != "") == apiUp {
				st.mu.Lock()
				st.snap = EngineSnapshot{Engine: st.kind, Health: "up", Error: "metrics: " + msg + " (the API answers, so routing continues)", Scraped: now, ClockSkew: st.skew}
				st.prev.ok = false
				st.freshUntil.Store(0)
				st.mu.Unlock()
				st.nextScrape.Store(0)
				sc.markUp(st)
				return
			}
		}
		sc.markDown(st, now, msg)
	}
	if err != nil {
		failed(shortErr(err, st.apiCred.key))
		return
	}
	if code == http.StatusServiceUnavailable && bytes.Contains(bytes.ToLower(body), []byte("loading")) {
		// llama.cpp answers 503 "Loading model" while it starts: down, but
		// restarting, and worth scraping again rather than giving up on metrics.
		// Only the API's own origin says so for certain: a separate exporter
		// that's loading says nothing about the API, which is asked first.
		if sameOrigin(st.metricsURL, st.apiURL) {
			sc.markDown(st, now, "loading model")
		} else {
			failed("loading model")
		}
		return
	}
	isVLLM, isLlama, isSGLang := bytes.Contains(body, []byte("vllm:")), bytes.Contains(body, []byte("llamacpp:")), bytes.Contains(body, []byte("sglang:"))
	if code != http.StatusOK || (!isVLLM && !isLlama && !isSGLang) {
		// Server is reachable but has no engine metrics (cloud API, llama.cpp
		// without --metrics, Ollama): fall back to /models health checks.
		st.mu.Lock()
		st.kind, st.lastDetect = "none", now
		st.lastModelsCheck = time.Time{}
		st.mu.Unlock()
		sc.modelsCheck(st, now)
		return
	}
	samples, perr := prom.ParseFor(body, engineFamily)
	if perr != nil {
		failed("unreadable metrics: " + perr.Error())
		return
	}
	m := prom.Index(samples)
	st.mu.Lock()
	switch {
	case isVLLM:
		st.kind = "vllm"
	case isSGLang:
		st.kind = "sglang"
	default:
		st.kind = "llamacpp"
	}
	st.compute(m, now)
	needProps := now.Sub(st.lastProps) >= redetectEvery
	idle := isZero(st.snap.Running) && isZero(st.snap.Waiting)
	waiting := 0.0
	if st.snap.Waiting != nil {
		waiting = *st.snap.Waiting
	}
	st.mu.Unlock()
	// Metrics that answer don't prove the API does: a key the API refuses
	// (vLLM serves /metrics without one) or an API down behind a separate
	// exporter would look healthy. The API is asked with the props cadence,
	// and on every scrape while its last answer was bad.
	var api *apiAnswer
	if needProps || st.authFailed.Load() || st.apiBad.Load() {
		c, b, err := sc.get(st.apiURL+"/models", st.apiCred, 3*time.Second)
		api = &apiAnswer{code: c, body: b, err: err}
		state := apiDown
		if err == nil {
			state = apiReachable(c, b, st.apiCred.key != "")
		}
		switch {
		case state == apiAuthFailed:
			st.apiBad.Store(true)
			sc.markDown(st, now, credentialRejected)
			return
		case state != apiUp && !sameOrigin(st.metricsURL, st.apiURL):
			msg := "API answered HTTP " + strconv.Itoa(c)
			if err != nil {
				msg = shortErr(err, st.apiCred.key)
			}
			st.apiBad.Store(true)
			sc.markDown(st, now, "metrics answer, but the API doesn't: "+msg)
			return
		case state == apiLoading:
			// The API says its model is still loading: not ready for
			// inference, whatever the metrics say (an idle engine looks fine
			// on /metrics). Down as "loading model", as on the other paths,
			// and asked again every scrape until it answers.
			st.apiBad.Store(true)
			sc.markDown(st, now, "loading model")
			return
		case state == apiDown:
			// On the metrics' own origin: the server answers, so one 5xx
			// from /models may be a blip. apiFailRun in a row (each scrape
			// asks again while apiBad) is an API that stopped working while
			// its exporter carries on: down, not healthy on metrics alone.
			// (A loading model, or a server without /models (404), isn't.)
			st.apiBad.Store(true)
			if st.apiFails.Add(1) >= apiFailRun {
				msg := "API answered HTTP " + strconv.Itoa(c)
				if err != nil {
					msg = shortErr(err, st.apiCred.key)
				}
				sc.markDown(st, now, fmt.Sprintf("metrics answer, but the API failed %d checks in a row: %s", apiFailRun, msg))
				return
			}
		default:
			st.apiBad.Store(false)
			st.apiFails.Store(0)
		}
	}
	if needProps {
		sc.props(st, now, api)
	}
	st.waiting.Store(int64(min(max(waiting, 0), 1e9))) // a count: a reported 1e300 mustn't wrap the conversion
	st.freshUntil.Store(now.Add(snapshotTTL + idleEvery).UnixNano())
	if idle {
		st.nextScrape.Store(now.Add(idleEvery - time.Second).UnixNano()) // lands on the 3rd 5s tick
	} else {
		st.nextScrape.Store(0)
	}
	sc.markUp(st)
}

// apiFailRun is how many API checks in a row may fail behind metrics that
// answer on the same server before the engine counts as down.
const apiFailRun = 3

// apiAnswer is one GET /models: its status, body and transport error.
type apiAnswer struct {
	code int
	body []byte
	err  error
}

func isZero(v *float64) bool { return v == nil || *v == 0 }

// maxPropsModels bounds the model list props reads (an engine serves a few).
const maxPropsModels = 4096

// props reads static engine facts every redetectEvery: llama.cpp's slot count
// and context size from /props (next to /metrics), vLLM's max_model_len from
// /v1/models. The UI shows them and the advisor compares prompts against them.
// For vLLM, api is the GET /models the scrape just made (nil: none made).
func (sc *Scraper) props(st *engineState, now time.Time, api *apiAnswer) {
	st.mu.Lock()
	st.lastProps = now
	kind := st.kind
	url, key := strings.TrimSuffix(st.metricsURL, "/metrics")+"/props", st.metricsKey()
	if kind == "vllm" || kind == "sglang" {
		url, key = st.apiURL+"/models", st.apiCred
	}
	st.mu.Unlock()
	var code int
	var body []byte
	var err error
	if (kind == "vllm" || kind == "sglang") && api != nil {
		code, body, err = api.code, api.body, api.err
	} else {
		code, body, err = sc.get(url, key, 3*time.Second)
	}
	if err != nil || code != http.StatusOK {
		return
	}
	var p struct {
		TotalSlots float64 `json:"total_slots"`
		Gen        struct {
			NCtx float64 `json:"n_ctx"`
		} `json:"default_generation_settings"`
		RawData json.RawMessage `json:"data"`
		Data    []struct {
			ID          string  `json:"id"`
			MaxModelLen float64 `json:"max_model_len"`
		} `json:"-"`
	}
	if json.Unmarshal(body, &p) != nil {
		return
	}
	// The model list is counted before it's decoded: a million empty
	// entries (3 MB) would otherwise decode into ~128 MB of structs, outside
	// any budget. A list too long to be an engine's is ignored (context
	// unknown).
	if n, _, ok := rawjson.ArrayLen(p.RawData, maxPropsModels); ok && n <= maxPropsModels {
		json.Unmarshal(p.RawData, &p.Data)
	}
	st.mu.Lock()
	models := st.models
	st.mu.Unlock()
	// The context of the model asked for: with several listed, another
	// model's (bigger) window would hide this one's limit. Unclear (several
	// listed, none or several of them asked, with different windows): unknown.
	ctx := p.Gen.NCtx
	var picked []float64
	for _, d := range p.Data {
		if d.MaxModelLen > 0 && (len(p.Data) == 1 || models[d.ID]) {
			picked = append(picked, d.MaxModelLen)
		}
	}
	if len(picked) > 0 {
		ctx = picked[0]
		for _, v := range picked[1:] {
			if v != ctx {
				ctx = 0 // the models asked for have different windows: no one number
			}
		}
	}
	st.mu.Lock()
	if p.TotalSlots > 0 {
		st.slots = p.TotalSlots
		st.snap.Slots = fp(p.TotalSlots)
	}
	// A successful refresh decides: a window that is no longer clear is
	// cleared, not left at its old value (a failed one returned above).
	st.ctxLen, st.snap.ContextLen = ctx, nil
	if ctx > 0 {
		st.snap.ContextLen = fp(ctx)
	}
	st.mu.Unlock()
}

// facts returns what the advisor needs from this server.
func (e *engineState) facts() (snap EngineSnapshot, hist []HistPoint, lastDown time.Time, downs []time.Time) {
	if e == nil {
		return EngineSnapshot{}, nil, time.Time{}, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	downs = make([]time.Time, len(e.downs))
	for i, t := range e.downs {
		downs[i] = wallTime(t)
	}
	return e.snap, append([]HistPoint(nil), e.history...), wallTime(e.lastDown), downs
}

// wallTime re-derives the wall-clock time of an earlier time.Now() from the
// monotonic clock: now minus the real time elapsed since. When the system
// clock jumps after t was taken (a Jetson boots with a stale clock and NTP
// corrects it minutes later), t's own wall reading is wrong but this isn't.
func wallTime(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return time.Now().Add(-time.Since(t))
}

// downSignal returns a channel that is closed when the health checks next
// mark this server down, so requests in flight to it can be ended instead of
// waiting for TCP to give up. Nil (never fires) for a missing state.
func (e *engineState) downSignal() <-chan struct{} {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.healthy.Load() == 2 {
		return closedSignal // already down: a waiter must not wait for the next outage
	}
	if e.downCh == nil {
		e.downCh = make(chan struct{})
	}
	return e.downCh
}

// downFor is how long the server has been marked down (0 when it isn't).
func (e *engineState) downFor() time.Duration {
	if !e.isDown() {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.downSince.IsZero() {
		return 0
	}
	return time.Since(e.downSince)
}

var closedSignal = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

func (sc *Scraper) modelsCheck(st *engineState, now time.Time) {
	st.mu.Lock()
	if now.Sub(st.lastModelsCheck) < modelsEvery {
		st.mu.Unlock()
		return
	}
	st.lastModelsCheck = now
	st.mu.Unlock()
	code, body, hdr, err := sc.fetch(st.apiURL+"/models", st.apiCred, 5*time.Second)
	st.measureSkew(hdr, now)
	if errors.Is(err, errFetchTooLarge) {
		err = nil // it answered (with a very long list): judged by its status
	}
	switch {
	case err != nil:
		if !sc.markDown(st, now, shortErr(err, st.apiCred.key)) {
			st.mu.Lock()
			st.lastModelsCheck = time.Time{} // unconfirmed: check again next tick
			st.mu.Unlock()
		}
	case apiReachable(code, body, st.apiCred.key != "") == apiLoading:
		sc.markDown(st, now, "loading model")
	case apiReachable(code, body, st.apiCred.key != "") == apiAuthFailed:
		sc.markDown(st, now, credentialRejected)
	case apiReachable(code, body, st.apiCred.key != "") == apiDown:
		sc.markDown(st, now, "GET /models answered HTTP "+strconv.Itoa(code))
	default:
		// 200, or a 4xx: a key that may infer but not list models, or a
		// server without /models. Either way the server is there and
		// answering; inference failures are judged by real requests.
		st.mu.Lock()
		st.snap = EngineSnapshot{Engine: "none", Scraped: now, ClockSkew: st.skew}
		if code != http.StatusOK {
			st.snap.Error = "GET /models answered HTTP " + strconv.Itoa(code) + " (counted as reachable)"
		}
		st.mu.Unlock()
		sc.markUp(st)
	}
}

// markDown records a failed check and reports whether the server now counts as
// down. A refused connection is definite; a timeout or other soft error has to
// repeat (downAfter checks in a row) so a single Wi-Fi hiccup doesn't flap the
// backend or wipe its latency window. The whole transition happens under one
// lock, so readers never see health and outage state disagree.
func (sc *Scraper) markDown(st *engineState, now time.Time, msg string) bool {
	msg = maskText(msg, st.apiCred.key) // what's stored, logged and alerted never holds the key
	if bg := sc.s.bg; bg != nil && bg.Err() != nil {
		// The router is shutting down: its checks were cancelled, not
		// failed. Nothing is learned about the server (no failure, no
		// outage, no "down" signal cutting short requests still draining).
		return false
	}
	st.authFailed.Store(msg == credentialRejected)
	st.mu.Lock()
	st.fails++
	st.ups = 0
	hard := msg == "connection refused" || msg == "loading model" || msg == credentialRejected // definite: no need to wait
	if st.healthy.Load() != 2 && !hard && st.fails < downAfter {
		st.mu.Unlock()
		st.nextScrape.Store(0) // re-check on the next tick
		return false
	}
	engine := st.snap.Engine
	if engine == "" {
		engine = st.kind
	}
	st.snap = EngineSnapshot{Engine: engine, Health: "down", Error: msg, Scraped: now, ClockSkew: st.skew}
	st.prev.ok = false
	st.window = nil
	st.addHistory(now)
	st.freshUntil.Store(0)
	st.lastDown = now
	wentDown := st.healthy.Swap(2) != 2
	if wentDown || hard {
		st.hardDown.Store(hard)
	}
	if wentDown {
		if st.outage == nil {
			st.outage = &openOutage{start: now, cause: outageCause(msg)}
		}
		st.downs = append(st.downs, now)
		for len(st.downs) > 0 && now.Sub(st.downs[0]) > windowSpan {
			st.downs = st.downs[1:]
		}
		if st.downCh != nil {
			close(st.downCh)
			st.downCh = nil
		}
	}
	if st.outage != nil {
		st.outage.see(msg, now)
	}
	if st.downSince.IsZero() {
		st.downSince = now
	}
	fire := !st.downAlerted && now.Sub(st.downSince) >= downAlertAfter && !now.Before(st.downAlertHold)
	if fire {
		st.downAlerted = true
	}
	since := st.downSince
	st.mu.Unlock()
	if wentDown {
		log.Printf("health: %s is down: %s", st.apiURL, msg)
	}
	st.nextScrape.Store(0) // keep checking every tick so recovery is noticed fast
	if fire {
		// Marked alerted only while the alert stands a chance: dropped (the
		// queue was full) it's tried again next check; undeliverable, after
		// alertRetryHold. Either way the outage isn't left unannounced.
		notAlerted := func(hold time.Duration) func() {
			return func() {
				st.mu.Lock()
				if !st.downSince.IsZero() {
					st.downAlerted, st.downAlertHold = false, time.Now().Add(hold)
				}
				st.mu.Unlock()
			}
		}
		if !sc.s.alert("backend_down", "Backend down: "+hostOf(st.apiURL),
			fmt.Sprintf("%s has not answered since %s (%s). Routing skips it; requests fail over to other backends or fallback models.", st.apiURL, wallTime(since).Local().Format("15:04:05"), msg), "", 0,
			notAlerted(alertRetryHold)) {
			notAlerted(0)()
		}
	}
	return true
}

// upAfter is how many good checks in a row bring a down server back (a var
// for tests): one lucky answer from a crash-looping engine shouldn't release
// traffic onto it.
var upAfter = 2

// closeOutages logs the outages still in progress as open, at shutdown, so
// the next start can join them with the outage it sees (see mergeOutages).
func (sc *Scraper) closeOutages() {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	now := time.Now()
	for _, st := range sc.states {
		st.mu.Lock()
		o := st.outage
		st.outage = nil
		st.mu.Unlock()
		if o != nil {
			sc.s.outages.add(o.close(st.apiURL, now, true))
		}
	}
	sc.s.outages.close() // then wait for the writes (closeWithin bounds it)
}

// outages returns this server's outages of the last week, including the
// one in progress (open, ending now).
func (e *engineState) outages(ol *outageLog) []Outage {
	if e == nil {
		return nil
	}
	list := ol.forBackend(e.apiURL)
	e.mu.Lock()
	if e.outage != nil {
		list = append(list, e.outage.close(e.apiURL, time.Now(), true))
	}
	e.mu.Unlock()
	return mergeOutages(list)
}

func (sc *Scraper) markUp(st *engineState) {
	st.mu.Lock()
	st.fails = 0
	if st.healthy.Load() == 2 {
		st.ups++
		if st.ups < upAfter {
			st.snap.Health, st.snap.Error = "down", "answering again; confirming on the next check"
			st.mu.Unlock()
			st.nextScrape.Store(0) // confirm on the next tick
			return
		}
	}
	st.ups = 0
	st.snap.Health = "up"
	st.hardDown.Store(false)
	st.authFailed.Store(false)
	wasDown := st.healthy.Swap(1) == 2
	if wasDown {
		st.upSince.Store(time.Now().UnixNano())
	}
	alerted, since := st.downAlerted, st.downSince
	st.downSince, st.downAlerted, st.downAlertHold = time.Time{}, false, time.Time{}
	o := st.outage
	st.outage = nil
	st.mu.Unlock()
	if wasDown {
		log.Printf("health: %s is back up", st.apiURL)
	}
	if o != nil {
		sc.s.outages.add(o.close(st.apiURL, time.Now(), false))
	}
	if alerted {
		sc.s.alert("backend_up", "Backend recovered: "+hostOf(st.apiURL),
			fmt.Sprintf("%s is answering again after %s down.", st.apiURL, time.Since(since).Round(time.Second)), "", 0)
	}
}

func hostOf(u string) string {
	if i := strings.Index(u, "://"); i >= 0 {
		u = u[i+3:]
	}
	if i := strings.IndexByte(u, '/'); i >= 0 {
		u = u[:i]
	}
	return u
}

// shortErr is a health check's error, short, and with the backend's
// credentials masked (secrets): a transport error can quote what the server
// sent (a malformed status line), and this text reaches health state, logs,
// outages and alerts.
func shortErr(err error, secrets ...string) string {
	msg := err.Error()
	for _, s := range []string{"connection refused", "no route to host", "i/o timeout", "context deadline exceeded", "no such host", "network is unreachable"} {
		if strings.Contains(msg, s) {
			return s
		}
	}
	return truncate(maskText(msg, secrets...), 160)
}

func fp(v float64) *float64 { return &v }

// compute builds the snapshot from one scrape; st.mu must be held.
func (st *engineState) compute(m prom.Set, now time.Time) {
	s := EngineSnapshot{Engine: st.kind, Scraped: now}
	opt := func(names ...string) *float64 {
		if v, ok := m.Sum(names...); ok {
			return fp(v)
		}
		return nil
	}
	var promptTotal, genTotal *float64
	var ttft, itl, que map[float64]float64
	var pq, ph float64
	var sglangHit *float64
	if st.kind == "vllm" {
		s.Running = opt("vllm:num_requests_running")
		s.Waiting = opt("vllm:num_requests_waiting")
		s.KVCache = opt("vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc")
		promptTotal = opt("vllm:prompt_tokens_total", "vllm:prompt_tokens")
		genTotal = opt("vllm:generation_tokens_total", "vllm:generation_tokens")
		pq, _ = m.Sum("vllm:prefix_cache_queries_total", "vllm:prefix_cache_queries", "vllm:gpu_prefix_cache_queries_total", "vllm:gpu_prefix_cache_queries")
		ph, _ = m.Sum("vllm:prefix_cache_hits_total", "vllm:prefix_cache_hits", "vllm:gpu_prefix_cache_hits_total", "vllm:gpu_prefix_cache_hits")
		s.Finished = m.SumBy("finished_reason", "vllm:request_success_total", "vllm:request_success")
		ttft = m.Hist("vllm:time_to_first_token_seconds")
		itl = m.Hist("vllm:inter_token_latency_seconds", "vllm:time_per_output_token_seconds")
		que = m.Hist("vllm:request_queue_time_seconds")
		s.Models = m.LabelValues("model_name")
		s.Preemptions = opt("vllm:num_preemptions_total", "vllm:num_preemptions")
	} else if st.kind == "sglang" {
		s.Running = opt("sglang:num_running_reqs")
		s.Waiting = opt("sglang:num_queue_reqs")
		s.KVCache = opt("sglang:token_usage")
		promptTotal = opt("sglang:prompt_tokens_total")
		genTotal = opt("sglang:generation_tokens_total")
		ttft = m.Hist("sglang:time_to_first_token_seconds")
		itl = m.Hist("sglang:inter_token_latency_seconds", "sglang:request_time_per_output_token_seconds")
		s.Models = m.LabelValues("model_name")
		// Several model_name series (data-parallel ranks) each report a
		// rate: their mean, not their sum, is the server's.
		if n := len(m["sglang:cache_hit_rate"]); n > 0 {
			if v, ok := m.Sum("sglang:cache_hit_rate"); ok {
				sglangHit = fp(v / float64(n))
			}
		}
	} else {
		s.Running = opt("llamacpp:requests_processing")
		s.Waiting = opt("llamacpp:requests_deferred")
		s.KVCache = opt("llamacpp:kv_cache_usage_ratio")
		promptTotal = opt("llamacpp:prompt_tokens_total")
		genTotal = opt("llamacpp:tokens_predicted_total")
		s.SlotTPS = opt("llamacpp:predicted_tokens_seconds")
		s.BusySlots = opt("llamacpp:n_busy_slots_per_decode")
		// prompt_tokens_total excludes tokens reused from the prompt cache.
		if cached, ok := m.Sum("llamacpp:prompt_tokens_cached_total"); ok && promptTotal != nil {
			pq, ph = cached+*promptTotal, cached
		}
		if st.slots > 0 {
			s.Slots = fp(st.slots)
		}
	}
	if st.ctxLen > 0 {
		s.ContextLen = fp(st.ctxLen)
	}
	s.ClockSkew = st.skew
	s.PromptTotal, s.GenTotal = promptTotal, genTotal

	// Derived values (rates, percentiles, ratios) can leave the finite
	// range even from finite samples (1.7e308 tokens over 0.6 s): such a
	// value is left out and the snapshot says so, never sent (JSON has no
	// Inf, and one server's nonsense mustn't fail the whole metrics view).
	invalid := false
	fd := func(v float64) *float64 {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			invalid = true
			return nil
		}
		return &v
	}
	// Throughput from counter deltas; a counter going backwards means the
	// engine restarted, so skip one interval instead of reporting nonsense.
	if promptTotal != nil && genTotal != nil {
		if st.prev.ok && *promptTotal >= st.prev.prompt && *genTotal >= st.prev.gen {
			if dt := now.Sub(st.prev.t).Seconds(); dt > 0.5 {
				s.PromptTPS = fd((*promptTotal - st.prev.prompt) / dt)
				s.GenTPS = fd((*genTotal - st.prev.gen) / dt)
			}
		}
		st.prev.t, st.prev.prompt, st.prev.gen, st.prev.ok = now, *promptTotal, *genTotal, true
	}

	// Latency percentiles and prefix-cache hit rate over a sliding window.
	st.window = append(st.window, histFrame{t: now, ttft: ttft, itl: itl, que: que, pq: pq, ph: ph})
	for len(st.window) > 2 && now.Sub(st.window[1].t) > latencyWindow {
		st.window = st.window[1:]
	}
	oldest, newest := st.window[0], st.window[len(st.window)-1]
	if len(st.window) >= 2 {
		pct := func(n, o map[float64]float64, q float64) *float64 {
			if d, ok := prom.HistDelta(n, o); ok {
				if v, ok := prom.Quantile(q, d); ok {
					return fd(v * 1000)
				}
			}
			return nil
		}
		s.TTFTp50, s.TTFTp95 = pct(newest.ttft, oldest.ttft, 0.5), pct(newest.ttft, oldest.ttft, 0.95)
		s.ITLp50 = pct(newest.itl, oldest.itl, 0.5)
		s.QueueP50 = pct(newest.que, oldest.que, 0.5)
		if newest.pq < oldest.pq || newest.ph < oldest.ph { // engine restart
			st.window = []histFrame{newest}
		} else if dq := newest.pq - oldest.pq; dq > 0 {
			s.PrefixHit = fd((newest.ph - oldest.ph) / dq)
		}
	}
	if s.PrefixHit == nil && pq > 0 {
		s.PrefixHit = fd(ph / pq)
	}
	if s.PrefixHit == nil && sglangHit != nil && *sglangHit <= 1 {
		s.PrefixHit = fd(*sglangHit)
	}
	if invalid && s.Error == "" {
		s.Error = "metrics: derived values out of range (left out)"
	}
	st.snap = s
	st.addHistory(now)
}

// addHistory records a sparkline point at most every historyEvery; st.mu held.
func (st *engineState) addHistory(now time.Time) {
	if now.Sub(st.lastHist) < historyEvery-time.Second { // slack: idle scrapes land ~15s apart
		return
	}
	st.lastHist = now
	s := st.snap
	st.history = append(st.history, HistPoint{T: now.Unix(), GenTPS: s.GenTPS, Prompt: s.PromptTPS, Running: s.Running, Waiting: s.Waiting, KVCache: s.KVCache, Preempt: s.Preemptions, Prefix: s.PrefixHit})
	if len(st.history) > historyLen {
		st.history = st.history[len(st.history)-historyLen:]
	}
}
