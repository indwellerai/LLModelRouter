package main

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"llmodelrouter/internal/rawjson"
)

// GET /metrics: the router's own counters in the Prometheus text format, for
// external monitoring (admin auth; Prometheus sends it as a bearer token).
// Labels only ever hold configured names: the route a request matched (a
// prefix route is reported as "local/*", never the requested model) and
// backend URLs from config.json. Never prompts, keys, users or request IDs.

var (
	requestBuckets = []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}
	ttftBuckets    = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60}
	queueBuckets   = []float64{0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30}
)

type histogram struct {
	buckets []float64
	counts  []int64 // per bucket, not cumulative
	sum     float64
	n       int64
}

func newHistogram(b []float64) *histogram {
	return &histogram{buckets: b, counts: make([]int64, len(b))}
}

func (h *histogram) observe(v float64) {
	for i, b := range h.buckets {
		if v <= b {
			h.counts[i]++
			break
		}
	}
	h.sum += v
	h.n++
}

type reqKey struct{ model, backend, class string }
type tokKey struct{ model, kind string }

type routerMetrics struct {
	mu        sync.Mutex
	requests  map[reqKey]int64
	errors    map[string]int64 // model -> requests that ended with an error (in-band ones included)
	tokens    map[tokKey]int64
	failovers map[string]int64
	failedMs  map[string]int64 // model -> time spent on failed attempts
	withheld  map[string]int64 // model -> characters cut from streamed answers (legacy counter)
	tokOK     map[string]int64 // model -> prompts counted by a backend's tokenizer
	tokFailed map[string]int64 // model -> tokenizer counts that failed (the estimate was used)
	tokSkip   map[string]int64 // model -> counts due but never sent
	latency   map[string]*histogram
	ttft      map[string]*histogram  // route -> time to the first output the client got
	upTTFT    map[string]*histogram  // route -> time to the backend's first output (before the credential guard)
	attTTFT   map[ttftKey]*histogram // route, backend -> the same from the serving attempt's dispatch
	queue     map[string]*histogram  // endpoint -> time waiting for a slot
	queueBy   map[string]*histogram  // interactive|batch -> the same by the key's priority
	header    map[string]*histogram  // route -> time from sending to the serving backend's headers
	rejected  map[string]int64       // reason -> API requests answered before routing (see rejectReason)
	responses map[codeKey]int64      // route, exact status (bounded) -> finished requests
	attempts  map[attKey]int64       // route, backend, outcome -> upstream attempts
	usage     map[tokKey]int64       // route, unknown|estimated -> requests whose tokens weren't reported
	affinity  map[tokKey]int64       // route, hit|spill -> requests planned with an affinity key
}

// snapshot copies the counters and histograms (not the lock) for rendering.
func (m *routerMetrics) snapshot() *routerMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	hists := func(src map[string]*histogram) map[string]*histogram {
		out := make(map[string]*histogram, len(src))
		for k, h := range src {
			c := *h
			c.counts = slices.Clone(h.counts)
			out[k] = &c
		}
		return out
	}
	return &routerMetrics{
		requests: maps.Clone(m.requests), errors: maps.Clone(m.errors), tokens: maps.Clone(m.tokens),
		failovers: maps.Clone(m.failovers), failedMs: maps.Clone(m.failedMs), withheld: maps.Clone(m.withheld),
		tokOK: maps.Clone(m.tokOK), tokFailed: maps.Clone(m.tokFailed), tokSkip: maps.Clone(m.tokSkip),
		latency: hists(m.latency), ttft: hists(m.ttft), upTTFT: hists(m.upTTFT), queue: hists(m.queue), header: hists(m.header),
		queueBy:  hists(m.queueBy),
		attTTFT:  cloneHists(m.attTTFT),
		rejected: maps.Clone(m.rejected), responses: maps.Clone(m.responses), attempts: maps.Clone(m.attempts), usage: maps.Clone(m.usage),
		affinity: maps.Clone(m.affinity),
	}
}

type codeKey struct{ model, code string }
type ttftKey struct{ model, backend string }

// cloneHists copies histograms keyed by anything, for a snapshot.
func cloneHists[K comparable](src map[K]*histogram) map[K]*histogram {
	out := make(map[K]*histogram, len(src))
	for k, h := range src {
		c := *h
		c.counts = slices.Clone(h.counts)
		out[k] = &c
	}
	return out
}

type attKey struct {
	model, backend string
	outcome        attemptOutcome
}

// statusCode is a status for the exact-code metric: the codes that tell
// failures apart (429 from other 4xx, 502 from 503 and 504), the rest by class.
func statusCode(code int) string {
	switch code {
	case 200, 400, 401, 403, 404, 408, 413, 429, 499, 500, 502, 503, 504:
		return strconv.Itoa(code)
	}
	return statusClass(code)
}

// attempt counts one upstream attempt by how it ended.
func (m *routerMetrics) attempt(route, backend string, o attemptOutcome) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.attempts == nil {
		m.attempts = map[attKey]int64{}
	}
	m.attempts[attKey{route, backend, o}]++ // backend: the binding's label (already safe)
}

// outcomeWriter notes the status of an API answer and whether the request
// reached the normal (recorded, observed) path, so answers given before it
// (bad key, malformed body, unknown model, limits) are still counted.
// Unwrap keeps http.ResponseController (flush, deadlines) working.
type outcomeWriter struct {
	http.ResponseWriter
	status   int
	observed bool
	code     string // an error answer's code (its first write; for the reject log line)
}

func (o *outcomeWriter) WriteHeader(code int) {
	if o.status == 0 {
		o.status = code
	}
	o.ResponseWriter.WriteHeader(code)
}

func (o *outcomeWriter) Write(p []byte) (int, error) {
	if o.status == 0 {
		o.status = http.StatusOK
	}
	if o.status >= 400 && o.code == "" && !o.observed && len(p) <= 4<<10 {
		if c, _ := rawjson.String(rawjson.Obj(p, "error"), "code"); validHeaderValue(c, 64) {
			o.code = c // the router's own error codes: short and plain
		}
	}
	return o.ResponseWriter.Write(p)
}

func (o *outcomeWriter) Unwrap() http.ResponseWriter { return o.ResponseWriter }

// rejectLog limits the lines logged for unauthenticated rejections (a
// scanner, a misconfigured client) to rejectLinesPerSec; the next one logged
// says how many were left out. Others are always logged.
type rejectLog struct {
	mu         sync.Mutex
	sec        int64
	n          int
	suppressed int
}

const rejectLinesPerSec = 5

// allow reports whether to log a rejection, and the suffix to add to it.
func (l *rejectLog) allow(unauthenticated bool) (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if unauthenticated {
		if now := time.Now().Unix(); now != l.sec {
			l.sec, l.n = now, 0
		}
		if l.n >= rejectLinesPerSec {
			l.suppressed++
			return "", false
		}
		l.n++
	}
	if l.suppressed == 0 {
		return "", true
	}
	s := fmt.Sprintf(" (%d unauthenticated rejections not logged before this)", l.suppressed)
	l.suppressed = 0
	return s, true
}

// markObserved tells the outcomeWriter (if w is one) that the request is on
// the normal path, which records and observes it itself.
func markObserved(w http.ResponseWriter) {
	if o, ok := w.(*outcomeWriter); ok {
		o.observed = true
	}
}

// rejectReason classifies an early answer by status (a bounded label set).
func rejectReason(status int) string {
	switch status {
	case http.StatusUnauthorized:
		return "auth"
	case http.StatusForbidden:
		return "not_allowed"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusRequestTimeout:
		return "timeout"
	case http.StatusRequestEntityTooLarge:
		return "too_large"
	case http.StatusTooManyRequests:
		return "rate_limited"
	case http.StatusServiceUnavailable:
		return "overloaded"
	}
	if status >= 400 && status < 500 {
		return "bad_request"
	}
	return "other"
}

func (m *routerMetrics) reject(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rejected == nil {
		m.rejected = map[string]int64{}
	}
	m.rejected[reason]++
}

func statusClass(code int) string {
	if code < 100 || code > 599 {
		return "other"
	}
	return strconv.Itoa(code/100) + "xx"
}

// observe counts one finished request under its route name.
func (m *routerMetrics) observe(route string, r *Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.requests == nil {
		m.requests, m.errors, m.tokens, m.failovers, m.failedMs = map[reqKey]int64{}, map[string]int64{}, map[tokKey]int64{}, map[string]int64{}, map[string]int64{}
		m.latency, m.ttft, m.queue, m.header = map[string]*histogram{}, map[string]*histogram{}, map[string]*histogram{}, map[string]*histogram{}
		m.upTTFT, m.queueBy = map[string]*histogram{}, map[string]*histogram{}
		m.responses, m.usage, m.affinity = map[codeKey]int64{}, map[tokKey]int64{}, map[tokKey]int64{}
	}
	if m.withheld == nil {
		m.withheld = map[string]int64{}
	}
	if m.tokOK == nil {
		m.tokOK, m.tokFailed, m.tokSkip = map[string]int64{}, map[string]int64{}, map[string]int64{}
	}
	m.responses[codeKey{route, statusCode(r.Status)}]++
	switch {
	case r.TokensUnknown:
		m.usage[tokKey{route, "unknown"}]++
	case r.Estimated:
		m.usage[tokKey{route, "estimated"}]++
	}
	if r.Affinity != "" {
		m.affinity[tokKey{route, r.Affinity}]++
	}
	if r.UsageUnreadable {
		// Counted besides the above: the usage was there but (in part) of
		// the wrong type, which a provider's format change looks like.
		m.usage[tokKey{route, "unreadable"}]++
	}
	backend := r.backendLabel
	if backend == "" {
		backend = safeURL(r.Backend)
	}
	if backend == "" {
		backend = "none"
	}
	m.requests[reqKey{route, backend, statusClass(r.Status)}]++
	if r.incomplete() {
		m.errors[route]++
	}
	if !r.Estimated {
		m.tokens[tokKey{route, "prompt"}] += r.PromptTokens
		m.tokens[tokKey{route, "completion"}] += r.CompletionTokens
		m.tokens[tokKey{route, "reasoning"}] += r.ReasoningTokens
		if r.CachedTokens != nil {
			m.tokens[tokKey{route, "cached"}] += *r.CachedTokens
		}
	} else {
		m.tokens[tokKey{route, "estimated"}] += r.TotalTokens
	}
	if r.UncountedTokens > 0 {
		// Failed attempts that may have run: charged to key quotas, in no
		// other kind.
		m.tokens[tokKey{route, "uncounted"}] += r.UncountedTokens
	}
	if r.Attempts > 1 {
		m.failovers[route] += int64(r.Attempts - 1)
	}
	if r.FailedMs > 0 {
		m.failedMs[route] += r.FailedMs
	}
	if r.WithheldChars > 0 {
		m.withheld[route] += int64(r.WithheldChars)
	}
	// Each count sent, by its result (before, one per
	// request, by the last count's).
	if r.Tokenized > 0 {
		failed := min(int64(r.TokenizeFailures), int64(r.Tokenized))
		if failed == 0 && r.TokenizeFailed {
			failed = 1 // a record from earlier builds
		}
		m.tokFailed[route] += failed
		m.tokOK[route] += int64(r.Tokenized) - failed
	} else if r.TokenizeSkipped {
		m.tokSkip[route]++
	}
	h := m.latency[route]
	if h == nil {
		h = newHistogram(requestBuckets)
		m.latency[route] = h
	}
	h.observe(float64(r.LatencyMs) / 1000)
	if r.TTFTMs > 0 {
		h := m.ttft[route]
		if h == nil {
			h = newHistogram(ttftBuckets)
			m.ttft[route] = h
		}
		h.observe(float64(r.TTFTMs) / 1000)
	}
	if r.UpstreamTTFTMs > 0 {
		h := m.upTTFT[route]
		if h == nil {
			h = newHistogram(ttftBuckets)
			m.upTTFT[route] = h
		}
		h.observe(float64(r.UpstreamTTFTMs) / 1000)
	}
	if r.AttemptTTFTMs > 0 {
		// By backend too: one slowing deployment behind a shared route shows
		// in its own series, without queueing or earlier attempts.
		if m.attTTFT == nil {
			m.attTTFT = map[ttftKey]*histogram{}
		}
		k := ttftKey{route, backend}
		h := m.attTTFT[k]
		if h == nil {
			h = newHistogram(ttftBuckets)
			m.attTTFT[k] = h
		}
		h.observe(float64(r.AttemptTTFTMs) / 1000)
	}
	if r.QueueMs > 0 {
		h := m.queue[r.Endpoint]
		if h == nil {
			h = newHistogram(queueBuckets)
			m.queue[r.Endpoint] = h
		}
		h.observe(float64(r.QueueMs) / 1000)
		class := "interactive"
		if r.Batch {
			class = "batch"
		}
		hc := m.queueBy[class]
		if hc == nil {
			hc = newHistogram(queueBuckets)
			m.queueBy[class] = hc
		}
		hc.observe(float64(r.QueueMs) / 1000)
	}
	if r.HeaderMs > 0 {
		h := m.header[route]
		if h == nil {
			h = newHistogram(ttftBuckets)
			m.header[route] = h
		}
		h.observe(float64(r.HeaderMs) / 1000)
	}
}

// promLabel escapes a label value.
func promLabel(v string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v)
}

type promWriter struct {
	b    strings.Builder
	seen map[string]bool
}

func (p *promWriter) head(name, typ, help string) {
	if p.seen == nil {
		p.seen = map[string]bool{}
	}
	if !p.seen[name] {
		p.seen[name] = true
		fmt.Fprintf(&p.b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
	}
}

func (p *promWriter) sample(name string, v float64, labels ...string) {
	p.b.WriteString(name)
	if len(labels) > 0 {
		p.b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				p.b.WriteByte(',')
			}
			fmt.Fprintf(&p.b, `%s="%s"`, labels[i], promLabel(labels[i+1]))
		}
		p.b.WriteByte('}')
	}
	p.b.WriteByte(' ')
	p.b.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
	p.b.WriteByte('\n')
}

func (p *promWriter) hist(name string, h *histogram, labels ...string) {
	var cum int64
	for i, b := range h.buckets {
		cum += h.counts[i]
		p.sample(name+"_bucket", float64(cum), append(append([]string(nil), labels...), "le", strconv.FormatFloat(b, 'g', -1, 64))...)
	}
	p.sample(name+"_bucket", float64(h.n), append(append([]string(nil), labels...), "le", "+Inf")...)
	p.sample(name+"_sum", h.sum, labels...)
	p.sample(name+"_count", float64(h.n), labels...)
}

func sortedMapKeys[K comparable, V any](m map[K]V, less func(a, b K) bool) []K {
	out := make([]K, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return less(out[i], out[j]) })
	return out
}

func (s *Server) handlePromMetrics(w http.ResponseWriter, r *http.Request) {
	var p promWriter
	// Copied under the lock, sorted and formatted after: a scrape mustn't
	// hold up the requests that record their metrics.
	m := s.obs.snapshot()
	p.head("llmodelrouter_requests_total", "counter", "Finished proxied requests by route, serving backend and status class.")
	for _, k := range sortedMapKeys(m.requests, func(a, b reqKey) bool { return a.model+a.backend+a.class < b.model+b.backend+b.class }) {
		p.sample("llmodelrouter_requests_total", float64(m.requests[k]), "model", k.model, "backend", k.backend, "status", k.class)
	}
	p.head("llmodelrouter_request_errors_total", "counter", "Requests that ended with an error, including streams cut off after a 200.")
	for _, k := range sortedMapKeys(m.errors, func(a, b string) bool { return a < b }) {
		p.sample("llmodelrouter_request_errors_total", float64(m.errors[k]), "model", k)
	}
	p.head("llmodelrouter_tokens_total", "counter", "Tokens by route and kind (prompt, completion, reasoning, cached, estimated; uncounted: charged to key quotas for failed attempts that may have run).")
	for _, k := range sortedMapKeys(m.tokens, func(a, b tokKey) bool { return a.model+a.kind < b.model+b.kind }) {
		p.sample("llmodelrouter_tokens_total", float64(m.tokens[k]), "model", k.model, "kind", k.kind)
	}
	p.head("llmodelrouter_withheld_characters_total", "counter", "Characters cut from the end of streamed answers because they matched the start of the backend's key (legacy counter, now always zero).")
	for _, k := range sortedMapKeys(m.withheld, func(a, b string) bool { return a < b }) {
		p.sample("llmodelrouter_withheld_characters_total", float64(m.withheld[k]), "model", k)
	}
	p.head("llmodelrouter_variant_total", "counter", "Canary and shadow routing per model, by result: canary (requests sent to the model's canary first), shadow_ok and shadow_failed (copies sent to its shadow, by the shadow's answer), shadow_dropped (copies not sent: shadow_max_inflight reached, shutting down, or the config reloaded before the copy was sent).")
	vs := s.variants.snapshot()
	for _, k := range sortedMapKeys(vs, func(a, b [2]string) bool { return a[0]+"\x00"+a[1] < b[0]+"\x00"+b[1] }) {
		p.sample("llmodelrouter_variant_total", float64(vs[k]), "model", k[0], "result", k[1])
	}
	p.head("llmodelrouter_batch_requests_total", "counter", "Batch API requests by result: ok, failed (in the error file, expired ones included), retried (sent again after a transient failure), expired (not sent before the batch's window ended).")
	for _, kv := range []struct {
		r string
		n int64
	}{{"ok", s.batches.ok.Load()}, {"failed", s.batches.failed.Load()}, {"retried", s.batches.retried.Load()}, {"expired", s.batches.expired.Load()}} {
		p.sample("llmodelrouter_batch_requests_total", float64(kv.n), "result", kv.r)
	}
	byStatus, fileBytes := s.batchGauges()
	p.head("llmodelrouter_batches", "gauge", "Batches the router keeps, by status (finished ones until batches.retention_days).")
	for _, st := range []string{"validating", "in_progress", "cancelling", "completed", "failed", "expired", "cancelled"} {
		p.sample("llmodelrouter_batches", float64(byStatus[st]), "status", st)
	}
	p.head("llmodelrouter_batch_files_bytes", "gauge", "Bytes of Files API files stored (batch inputs and results).")
	p.sample("llmodelrouter_batch_files_bytes", float64(fileBytes))
	p.head("llmodelrouter_tokenize_total", "counter", "Prompt counts by a backend's tokenizer (tokenizer), by result: ok and failed (each count sent; a failed one's prompt was estimated unless another counted it); skipped (a request whose count was due but never sent: the server's count limit busy, no time, the body budget, or the key or backend refused meanwhile; estimated).")
	for _, k := range sortedMapKeys(m.tokOK, func(a, b string) bool { return a < b }) {
		p.sample("llmodelrouter_tokenize_total", float64(m.tokOK[k]), "model", k, "result", "ok")
	}
	for _, k := range sortedMapKeys(m.tokFailed, func(a, b string) bool { return a < b }) {
		p.sample("llmodelrouter_tokenize_total", float64(m.tokFailed[k]), "model", k, "result", "failed")
	}
	for _, k := range sortedMapKeys(m.tokSkip, func(a, b string) bool { return a < b }) {
		p.sample("llmodelrouter_tokenize_total", float64(m.tokSkip[k]), "model", k, "result", "skipped")
	}
	p.head("llmodelrouter_failovers_total", "counter", "Extra upstream attempts made by failover.")
	for _, k := range sortedMapKeys(m.failovers, func(a, b string) bool { return a < b }) {
		p.sample("llmodelrouter_failovers_total", float64(m.failovers[k]), "model", k)
	}
	p.head("llmodelrouter_failed_attempt_seconds_total", "counter", "Time spent on upstream attempts that failed before another answered.")
	for _, k := range sortedMapKeys(m.failedMs, func(a, b string) bool { return a < b }) {
		p.sample("llmodelrouter_failed_attempt_seconds_total", float64(m.failedMs[k])/1000, "model", k)
	}
	p.head("llmodelrouter_request_seconds", "histogram", "Request duration, start to last byte.")
	for _, k := range sortedMapKeys(m.latency, func(a, b string) bool { return a < b }) {
		p.hist("llmodelrouter_request_seconds", m.latency[k], "model", k)
	}
	p.head("llmodelrouter_ttft_seconds", "histogram", "Time until the client was sent the first streamed event carrying generated text, reasoning or a tool call (role-only chunks don't count), credential-guard holding included.")
	for _, k := range sortedMapKeys(m.ttft, func(a, b string) bool { return a < b }) {
		p.hist("llmodelrouter_ttft_seconds", m.ttft[k], "model", k)
	}
	p.head("llmodelrouter_upstream_ttft_seconds", "histogram", "Time from the request's arrival until the serving backend's first streamed event carrying generated output, before the credential guard holds any of it back (queueing and earlier attempts included; a record's attempt_ttft_ms excludes them).")
	for _, k := range sortedMapKeys(m.upTTFT, func(a, b string) bool { return a < b }) {
		p.hist("llmodelrouter_upstream_ttft_seconds", m.upTTFT[k], "model", k)
	}
	p.head("llmodelrouter_attempt_ttft_seconds", "histogram", "Time from sending the serving attempt to the backend's first streamed event carrying generated output, by route and backend: the backend's own latency, without upload, queueing or earlier attempts.")
	for _, k := range sortedMapKeys(m.attTTFT, func(a, b ttftKey) bool { return a.model+"\x00"+a.backend < b.model+"\x00"+b.backend }) {
		p.hist("llmodelrouter_attempt_ttft_seconds", m.attTTFT[k], "model", k.model, "backend", k.backend)
	}
	p.head("llmodelrouter_queue_seconds", "histogram", "Time requests waited for a backend under max_concurrent, by endpoint.")
	for _, k := range sortedMapKeys(m.queue, func(a, b string) bool { return a < b }) {
		p.hist("llmodelrouter_queue_seconds", m.queue[k], "endpoint", k)
	}
	p.head("llmodelrouter_queue_class_seconds", "histogram", "Time requests waited for a backend under max_concurrent, by the key's priority: interactive or batch.")
	for _, k := range sortedMapKeys(m.queueBy, func(a, b string) bool { return a < b }) {
		p.hist("llmodelrouter_queue_class_seconds", m.queueBy[k], "class", k)
	}
	p.head("llmodelrouter_upstream_header_seconds", "histogram", "Time from sending a request to the serving backend's response headers (prompt processing, for a stream).")
	for _, k := range sortedMapKeys(m.header, func(a, b string) bool { return a < b }) {
		p.hist("llmodelrouter_upstream_header_seconds", m.header[k], "model", k)
	}
	p.head("llmodelrouter_responses_total", "counter", "Finished requests by route and status: 200, 400, 401, 403, 404, 408, 413, 429, 499, 500, 502, 503, 504 exactly, others by class.")
	for _, k := range sortedMapKeys(m.responses, func(a, b codeKey) bool { return a.model+a.code < b.model+b.code }) {
		p.sample("llmodelrouter_responses_total", float64(m.responses[k]), "model", k.model, "code", k.code)
	}
	p.head("llmodelrouter_attempts_total", "counter", "Upstream attempts by route, backend and outcome (ok, client_error, auth, rate_limited, server_error, gateway, transport, timeout, protocol, stalled, client_gone, router).")
	for _, k := range sortedMapKeys(m.attempts, func(a, b attKey) bool {
		return a.model+a.backend+string(a.outcome) < b.model+b.backend+string(b.outcome)
	}) {
		p.sample("llmodelrouter_attempts_total", float64(m.attempts[k]), "model", k.model, "backend", k.backend, "outcome", string(k.outcome))
	}
	p.head("llmodelrouter_usage_uncertain_total", "counter", "Requests whose tokens the backend didn't report, by route: estimated (counted from the text) or unknown (not counted); unreadable counts answers whose usage or timings had fields of the wrong type (left out, besides the other kinds).")
	for _, k := range sortedMapKeys(m.usage, func(a, b tokKey) bool { return a.model+a.kind < b.model+b.kind }) {
		p.sample("llmodelrouter_usage_uncertain_total", float64(m.usage[k]), "model", k.model, "kind", k.kind)
	}
	p.head("llmodelrouter_affinity_total", "counter", "Requests to a model with affinity, by route: hit (sent first to the deployment their session or prefix prefers) or spill (it was busier than affinity_slack allows, or full).")
	for _, k := range sortedMapKeys(m.affinity, func(a, b tokKey) bool { return a.model+a.kind < b.model+b.kind }) {
		p.sample("llmodelrouter_affinity_total", float64(m.affinity[k]), "model", k.model, "result", k.kind)
	}

	cfg := s.cfg.Load()
	p.head("llmodelrouter_inflight_requests", "gauge", "Requests being proxied right now.")
	p.sample("llmodelrouter_inflight_requests", float64(s.active.Load()))
	p.head("llmodelrouter_max_inflight", "gauge", "Router-wide limit on requests in flight.")
	p.sample("llmodelrouter_max_inflight", float64(cfg.MaxInflight))
	p.head("llmodelrouter_buffered_bytes", "gauge", "Request and response body bytes held in memory (max_buffered_mb).")
	p.sample("llmodelrouter_buffered_bytes", float64(s.adm.buffered.Load()))
	p.head("llmodelrouter_overload_rejections_total", "counter", "Requests refused by max_inflight or max_buffered_mb.")
	p.sample("llmodelrouter_overload_rejections_total", float64(s.adm.rejected.Load()))
	p.head("llmodelrouter_rejections_total", "counter", "API requests answered before routing (bad key or body, unknown model, key limits, overload), by reason.")
	reasons := make([]string, 0, len(m.rejected))
	for r := range m.rejected {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	for _, r := range reasons {
		p.sample("llmodelrouter_rejections_total", float64(m.rejected[r]), "reason", r)
	}
	p.head("llmodelrouter_streams_active", "gauge", "Streamed answers being relayed right now.")
	p.sample("llmodelrouter_streams_active", float64(s.streams.Load()))
	h := s.storageHealth()
	p.head("llmodelrouter_storage_dropped_total", "counter", "Records not persisted because the writer was behind or failing, by store (usage, request_log, outages).")
	p.sample("llmodelrouter_storage_dropped_total", float64(h.Dropped), "store", "usage")
	p.sample("llmodelrouter_storage_dropped_total", float64(h.BodyDropped), "store", "request_log")
	p.sample("llmodelrouter_storage_dropped_total", float64(h.OutagesDropped), "store", "outages")
	p.head("llmodelrouter_storage_write_errors_total", "counter", "Failed writes, by store (usage, outages, state_owners: an unreadable file at start counts too; config_history: old versions that couldn't be pruned).")
	p.sample("llmodelrouter_storage_write_errors_total", float64(h.WriteErrors), "store", "usage")
	p.sample("llmodelrouter_storage_write_errors_total", float64(h.OutagesWriteErrors), "store", "outages")
	p.sample("llmodelrouter_storage_write_errors_total", float64(h.OwnersErrors), "store", "state_owners")
	p.sample("llmodelrouter_storage_write_errors_total", float64(h.HistoryErrors), "store", "config_history")
	p.sample("llmodelrouter_storage_write_errors_total", float64(h.Ledger.Errors), "store", "ledger")
	p.head("llmodelrouter_usage_replay_skipped", "gauge", "Rows in usage files the last start couldn't read (oversized or not JSON): their usage isn't in totals or quotas. 0 when every row was read.")
	var skippedRows int64
	for _, n := range h.ReplaySkipped {
		skippedRows += n
	}
	p.sample("llmodelrouter_usage_replay_skipped", float64(skippedRows))
	p.head("llmodelrouter_keys_poll_age_seconds", "gauge", "Seconds since keys.json was last checked (every 2s; 0 before the first check): revocations by file or CLI wait this long.")
	p.sample("llmodelrouter_keys_poll_age_seconds", h.KeysPollAgeSecs)
	p.head("llmodelrouter_ledger_failing", "gauge", "1 while the priced-work ledger can't be written, its writer is stuck past the hold wait (5 s), a recovery is pending, or the usage file isn't taking priced records: priced models aren't served.")
	p.sample("llmodelrouter_ledger_failing", b2f(h.Ledger.Failing || h.Ledger.Stalled || h.Ledger.RecoveryPending || h.Ledger.SettleFailing))
	p.head("llmodelrouter_ledger_open_holds", "gauge", "Priced requests whose hold may be on disk and isn't settled yet.")
	p.sample("llmodelrouter_ledger_open_holds", float64(h.Ledger.Open))
	p.head("llmodelrouter_ledger_journal_bytes", "gauge", "Size of data/ledger.jsonl (checkpointed to the open holds past 1 MiB).")
	p.sample("llmodelrouter_ledger_journal_bytes", float64(h.Ledger.JournalBytes))
	p.head("llmodelrouter_ledger_oldest_open_seconds", "gauge", "Age of the oldest priced hold still open (0: none).")
	p.sample("llmodelrouter_ledger_oldest_open_seconds", h.Ledger.OldestOpenSecs)
	p.head("llmodelrouter_ledger_compact_seconds", "gauge", "How long the ledger's last checkpoint took (priced holds wait meanwhile).")
	p.sample("llmodelrouter_ledger_compact_seconds", h.Ledger.CompactSecs)
	p.head("llmodelrouter_ledger_settle_pending", "gauge", "Finished priced requests whose usage record isn't on disk yet.")
	p.sample("llmodelrouter_ledger_settle_pending", float64(h.Ledger.SettlePending))
	p.head("llmodelrouter_ledger_settle_oldest_seconds", "gauge", "Age of the oldest finished priced request whose usage record isn't on disk yet (0: none).")
	p.sample("llmodelrouter_ledger_settle_oldest_seconds", h.Ledger.SettleOldestSecs)
	logDrop, logFail := logDropped()
	p.head("llmodelrouter_alerts_total", "counter", "Alerts by event and what became of them: sent (on the first try or a retry), failed (all 3 tries failed, counted once), dropped (queue full).")
	s.alerts.mu.Lock()
	for _, ev := range alertEvents {
		c := s.alerts.counts[ev]
		if c == nil {
			c = &[3]int64{}
		}
		for i, res := range []string{"sent", "failed", "dropped"} {
			p.sample("llmodelrouter_alerts_total", float64(c[i]), "event", ev, "result", res)
		}
	}
	s.alerts.mu.Unlock()
	p.head("llmodelrouter_log_dropped_total", "counter", "Log lines dropped because stdout was too slow.")
	p.sample("llmodelrouter_log_dropped_total", float64(logDrop))
	p.head("llmodelrouter_log_write_errors_total", "counter", "Log lines the output refused or wrote short (lost).")
	p.sample("llmodelrouter_log_write_errors_total", float64(logFail))
	p.head("llmodelrouter_config_rejected", "gauge", "1 while config.json on disk is a version the router refused (invalid): the previous config still runs. 0 once a valid one is loaded.")
	rejected := 0.0
	if s.cfgRejected.Load() {
		rejected = 1
	}
	p.sample("llmodelrouter_config_rejected", rejected)
	p.head("llmodelrouter_config_unreadable", "gauge", "1 while config.json can't be found or read (deleted, unmounted, permissions): the running config stays, but a restart would fail. 0 once it can be read.")
	unreadable := 0.0
	if s.cfgUnreadable.Load() {
		unreadable = 1
	}
	p.sample("llmodelrouter_config_unreadable", unreadable)
	p.head("llmodelrouter_state_owners_evicted_total", "counter", fmt.Sprintf("Stored-state ids (responses, conversations, items) forgotten to stay under %d (the oldest of the key holding the most): with strict_state a later request for one is refused, its creator included.", maxStateOwners))
	if s.owners != nil {
		p.sample("llmodelrouter_state_owners_evicted_total", float64(s.owners.evicted.Load()))
	}
	p.head("llmodelrouter_turn_journal_queued", "gauge", fmt.Sprintf("Conversation turns waiting for their entry in data/state-owners.turns to be synced (at most %d; past that, or after a turn's wait, it isn't sent: 503 storage_unavailable).", journalQueue))
	if s.owners != nil {
		p.sample("llmodelrouter_turn_journal_queued", float64(s.owners.journalQueued()))
	}
	p.head("llmodelrouter_prompt_calibrations", "gauge", fmt.Sprintf("Learned tokens-per-character ratios kept (one per deployment and model; at most %d, the oldest forgotten first).", maxCalibrations))
	p.sample("llmodelrouter_prompt_calibrations", float64(s.promptCal.size()))
	p.head("llmodelrouter_retry_budget", "gauge", "Failover retries the router may still spend now.")
	p.sample("llmodelrouter_retry_budget", s.retries.available())

	type bview struct {
		url, deployment string
		inflight        int64
		state           string // up, down, unknown, cooling
	}
	var bs []bview
	seen := map[*Backend]bool{}
	now := time.Now().UnixNano()
	for _, rt := range s.router.Load().routes {
		for _, b := range rt.Backends {
			if seen[b.Backend] {
				continue
			}
			seen[b.Backend] = true
			state := "unknown"
			if e := b.eng.Load(); e != nil {
				switch e.healthy.Load() {
				case 1:
					state = "up"
				case 2:
					state = "down"
					if e.authFailed.Load() {
						state = "auth_failed" // down because its health check's key was refused
					}
				}
			}
			if state != "down" && b.coolingAt(now) {
				state = "cooling"
				if b.authFailed.Load() {
					state = "auth_failed" // cooling because the router's credential was refused
				}
			}
			if state == "up" && b.authFailed.Load() {
				state = "auth_failed" // its cooldown ran out, but nothing has succeeded since the refusal
			}
			if state != "down" && state != "auth_failed" && b.modelOut() {
				state = "model_missing" // the server is up, but says this model isn't there
			}
			if state == "up" && b.modelUnverified() {
				state = "model_unverified" // the server is up, but nothing has shown the model since it listed none
			}
			// One URL can be several deployments (other upstream model, key
			// or scope): each gets its own series, keyed by a hash of its
			// identity, never the key.
			bs = append(bs, bview{safeURL(b.URL), b.tag(), b.inflight.Load(), state})
		}
	}
	// Deployments a reload removed keep their series while requests still
	// run on them, as draining: they hold capacity until they finish.
	rtNow := s.router.Load()
	oldBackends, oldPools := rtNow.reg.draining(rtNow)
	for _, b := range oldBackends {
		if !seen[b] {
			seen[b] = true
			bs = append(bs, bview{safeURL(b.URL), b.tag(), b.inflight.Load(), "draining"})
		}
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i].url < bs[j].url })
	p.head("llmodelrouter_backend_inflight", "gauge", "Requests in flight per backend (URL; aliases with the same URL are summed).")
	sums := map[string]int64{}
	var urls []string
	for _, b := range bs {
		if _, ok := sums[b.url]; !ok {
			urls = append(urls, b.url)
		}
		sums[b.url] += b.inflight
	}
	for _, u := range urls {
		p.sample("llmodelrouter_backend_inflight", float64(sums[u]), "backend", u)
	}
	p.head("llmodelrouter_backend_up", "gauge", "1 when the deployment has passed its health checks, isn't cooling down and its model is there and verified: its health state is up (unknown counts as 0).")
	for _, b := range bs {
		v := 0.0
		if b.state == "up" {
			v = 1
		}
		p.sample("llmodelrouter_backend_up", v, "backend", b.url, "deployment", b.deployment)
	}
	p.head("llmodelrouter_backend_health", "gauge", "The deployment's health state: 1 for the current one of up, down, unknown (no check passed yet), cooling, auth_failed (the router's key was refused, by a request or a health check), model_missing (the server answered that this deployment's model doesn't exist, and nothing has succeeded since), model_unverified (the server is up, but no model list or successful request has shown the model since the server listed none) and draining (removed by a reload, requests still running on it).")
	for _, b := range bs {
		for _, st := range []string{"up", "down", "unknown", "cooling", "auth_failed", "model_missing", "model_unverified", "draining"} {
			v := 0.0
			if b.state == st {
				v = 1
			}
			p.sample("llmodelrouter_backend_health", v, "backend", b.url, "deployment", b.deployment, "state", st)
		}
	}
	if s.scraper != nil {
		p.head("llmodelrouter_discovery_invalid", "gauge", "1 for a deployment of a prefix route whose last discovery answer was a 200 without a usable model list ({}, \"data\": null, an error object, an entry without an id, too long a list); its previous list is kept, and stops deciding after 10 minutes. Gone once it lists models again.")
		bad := s.scraper.invalidLists()
		for _, tag := range slices.Sorted(maps.Keys(bad)) {
			p.sample("llmodelrouter_discovery_invalid", 1, "backend", bad[tag].url, "deployment", tag, "reason", bad[tag].reason)
		}
	}
	// The physical servers: what max_concurrent and max_queue_per_server
	// count, over every model and credential that reaches one.
	// A server a reload removed is listed while requests still hold or wait
	// for its slots (oldPools), with the limit it was last published with.
	rt := rtNow
	servers := make(map[string]*pool, len(rt.pools)+len(oldPools))
	maps.Copy(servers, oldPools)
	maps.Copy(servers, rt.pools)
	origins := slices.Sorted(maps.Keys(servers))
	p.head("llmodelrouter_server_inflight", "gauge", "Generation units in flight per server (scheme, host and port), all models and keys: one per sequence asked for (n, best_of, a completions batch), as max_concurrent counts them.")
	for _, o := range origins {
		p.sample("llmodelrouter_server_inflight", float64(servers[o].inflight.Load()), "server", safeURL(o))
	}
	p.head("llmodelrouter_server_waiting", "gauge", "Requests waiting for a slot per server, those waiting out its 429 included (max_queue_per_server counts both).")
	for _, o := range origins {
		p.sample("llmodelrouter_server_waiting", float64(servers[o].waiting.Load()), "server", safeURL(o))
	}
	p.head("llmodelrouter_server_waiting_busy", "gauge", "Of llmodelrouter_server_waiting, the requests waiting out the server's 429 (Retry-After).")
	for _, o := range origins {
		p.sample("llmodelrouter_server_waiting_busy", float64(servers[o].parkedN.Load()), "server", safeURL(o))
	}
	p.head("llmodelrouter_server_limit", "gauge", "The server's hard max_concurrent in effect (0 = none).")
	for _, o := range origins {
		lim, ok := rt.hard[o]
		if !ok {
			lim = max(servers[o].limit.Load()-1, 0) // draining: as last published
		}
		p.sample("llmodelrouter_server_limit", float64(lim), "server", safeURL(o))
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Write([]byte(p.b.String()))
}

// retire drops the series of routes and backends a new config no longer
// has, so configuration churn doesn't grow the metrics without bound
// (Prometheus sees the series end; a route added back starts from zero).
func (m *routerMetrics) retire(rt *Router) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retireLocked(rt)
}

// retireCurrent is retire against the router current() returns, read under
// the metrics lock: a cleanup that runs late (a drained snapshot's) can't
// retire against a router a reload has replaced since, deleting the series
// the newer one's requests recorded meanwhile (they record under this lock).
func (m *routerMetrics) retireCurrent(current func() *Router) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retireLocked(current())
}

func (m *routerMetrics) retireLocked(rt *Router) {
	routes, backends := map[string]bool{}, map[string]bool{"none": true}
	for _, r := range rt.routes {
		routes[r.Name] = true
		for _, b := range r.Backends {
			backends[b.label] = true
		}
	}
	for k := range m.requests {
		if !routes[k.model] || !backends[k.backend] {
			delete(m.requests, k)
		}
	}
	for k := range m.attempts {
		if !routes[k.model] || !backends[k.backend] {
			delete(m.attempts, k)
		}
	}
	for k := range m.attTTFT {
		if !routes[k.model] || !backends[k.backend] {
			delete(m.attTTFT, k)
		}
	}
	for k := range m.responses {
		if !routes[k.model] {
			delete(m.responses, k)
		}
	}
	for _, mp := range []map[tokKey]int64{m.tokens, m.usage, m.affinity} {
		for k := range mp {
			if !routes[k.model] {
				delete(mp, k)
			}
		}
	}
	for _, mp := range []map[string]int64{m.errors, m.failovers, m.failedMs, m.withheld, m.tokOK, m.tokFailed, m.tokSkip} {
		for k := range mp {
			if !routes[k] {
				delete(mp, k)
			}
		}
	}
	for _, mp := range []map[string]*histogram{m.latency, m.ttft, m.upTTFT, m.header} {
		for k := range mp {
			if !routes[k] {
				delete(mp, k)
			}
		}
	}
	// Queue time is by endpoint: built-in ones stay, an extra_endpoints one
	// goes with the config that had it.
	for k := range m.queue {
		if rt.cfg != nil && !endpointAllowed(k, rt.cfg) {
			delete(m.queue, k)
		}
	}
}

// b2f is a boolean as a gauge value.
func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
