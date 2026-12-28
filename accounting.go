package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"llmodelrouter/internal/sse"

	"llmodelrouter/internal/rawjson"
)

// quotaHolds are the tokens requests in flight may still use, per key ID
// and the local day each request arrived: a request is checked against, and
// settled into, its arrival day and month (Record.Time), so its hold counts
// against that period only, not one it merely runs into.
type quotaHolds struct {
	mu sync.Mutex
	m  map[string]map[string]int64 // key ID -> arrival day -> tokens
}

// addOn adds n (negative: releases) to the key's holds for day.
func (q *quotaHolds) addOn(id, day string, n int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.addLocked(id, day, n)
}

func (q *quotaHolds) addLocked(id, day string, n int64) {
	if q.m == nil {
		q.m = map[string]map[string]int64{}
	}
	d := q.m[id]
	if d == nil {
		d = map[string]int64{}
		q.m[id] = d
	}
	if d[day] = satAdd(d[day], n); d[day] <= 0 {
		delete(d, day)
	}
	if len(d) == 0 {
		delete(q.m, id)
	}
}

// add is addOn for requests arriving today.
func (q *quotaHolds) add(id string, n int64) { q.addOn(id, dayOf(time.Now()), n) }

// reserve adds n to the key's holds for at's day if ok, called with what
// the key already holds in at's day and month, agrees; the check and the
// addition happen under one lock, so concurrent requests can't all pass on
// the same remaining quota.
func (q *quotaHolds) reserve(id string, at time.Time, n int64, ok func(day, month int64) bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !ok(q.heldLocked(id, at)) {
		return false
	}
	if n > 0 {
		q.addLocked(id, dayOf(at), n)
	}
	return true
}

// settle releases n of the key's holds for day once count has added the
// request's record to the usage totals, both under the holds' lock: quota
// checks read holds and usage under it too (reserve, Server.tokenQuota), so
// none sees the work counted twice (record and hold; in earlier builds a
// moment's false quota_exceeded) or not at all. count only touches memory.
func (q *quotaHolds) settle(id, day string, n int64, count func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	count()
	q.addLocked(id, day, -n)
}

// held is what the key holds for requests that arrived on at's day, and in
// its month.
func (q *quotaHolds) held(id string, at time.Time) (day, month int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.heldLocked(id, at)
}

func (q *quotaHolds) heldLocked(id string, at time.Time) (day, month int64) {
	d, m := dayOf(at), at.Local().Format("2006-01")
	for k, n := range q.m[id] {
		if k == d {
			day = satAdd(day, n)
		}
		if strings.HasPrefix(k, m) {
			month = satAdd(month, n)
		}
	}
	return day, month
}

// get is everything the key holds, whatever day.
func (q *quotaHolds) get(id string) int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	var t int64
	for _, n := range q.m[id] {
		t = satAdd(t, n)
	}
	return t
}

// overQuota checks the key's token quotas and requests-per-minute limit.
// Requests in flight count by what they may use (quotaHolds); once they
// finish, by what they used. A new request is admitted only if what it may
// use fits in what's left (tokenQuotaAt with need); quotas stay soft where
// that bound isn't known: a request without an output cap, an attempt that
// failed after the backend started on it, records lost in a crash.
func (s *Server) overQuota(k *Key, at time.Time) (msg, code string, retry time.Duration) {
	if msg, retry := s.tokenQuota(k, at); msg != "" {
		return msg, "quota_exceeded", retry
	}
	if ok, wait := s.keys.allowRate(k, time.Now()); !ok { // admission time, not request start (the body may have been slow)
		// Requests per minute, not tokens: the code /v1/models uses too.
		return fmt.Sprintf("Rate limit reached for this key (%d requests per minute). Retry in %ds.", k.RPM, int(wait.Seconds()+0.999)), "rate_limit_exceeded", wait
	}
	return "", "", 0
}

// tokenQuota checks the key's daily and monthly token quotas for a request
// that arrived at at.
// Holds and usage are read under the holds' lock, as settle changes them.
func (s *Server) tokenQuota(k *Key, at time.Time) (msg string, retry time.Duration) {
	s.holds.reserve(k.ID, at, 0, func(day, month int64) bool {
		msg, retry = s.tokenQuotaAt(k, at, time.Now(), day, month, 0)
		return true
	})
	return msg, retry
}

// tokenQuotaAt is tokenQuota with the key's holds (requests in flight, by
// what they may still use) for at's day and month given, for a request that
// arrived at at and may use need tokens (0: just whether any quota is
// left). The period is at's, the one the request is settled into; how long
// until it resets is counted from now.
func (s *Server) tokenQuotaAt(k *Key, at, now time.Time, heldDay, heldMonth, need int64) (string, time.Duration) {
	if k.DailyTokens > 0 || k.MonthlyTokens > 0 {
		today, month := s.usage.KeyTokens(k.ID, at)
		today, month = satAdd(today, heldDay), satAdd(month, heldMonth)
		l := at.Local()
		if k.DailyTokens > 0 && overBy(today, need, k.DailyTokens) {
			midnight := time.Date(l.Year(), l.Month(), l.Day()+1, 0, 0, 0, 0, l.Location())
			if today < k.DailyTokens {
				return fmt.Sprintf("This request may use up to %d tokens, more than is left of this key's daily quota (%d of %d). It resets at midnight; a lower max_tokens may fit now.", need, k.DailyTokens-today, k.DailyTokens), untilReset(midnight, now)
			}
			return fmt.Sprintf("Daily token quota reached for this key (%d of %d). It resets at midnight.", today, k.DailyTokens), untilReset(midnight, now)
		}
		if k.MonthlyTokens > 0 && overBy(month, need, k.MonthlyTokens) {
			first := time.Date(l.Year(), l.Month()+1, 1, 0, 0, 0, 0, l.Location())
			if month < k.MonthlyTokens {
				return fmt.Sprintf("This request may use up to %d tokens, more than is left of this key's monthly quota (%d of %d). It resets on the 1st; a lower max_tokens may fit now.", need, k.MonthlyTokens-month, k.MonthlyTokens), untilReset(first, now)
			}
			return fmt.Sprintf("Monthly token quota reached for this key (%d of %d). It resets on the 1st.", month, k.MonthlyTokens), untilReset(first, now)
		}
	}
	return "", 0
}

// untilReset is how long from now until reset: at least a second (a request
// that arrived before a reset that has since passed is retried at once).
func untilReset(reset, now time.Time) time.Duration {
	return max(reset.Sub(now), time.Second)
}

// overBy reports whether a request that may use need tokens doesn't fit a
// quota of which used is gone: with need 0, whether nothing is left.
func overBy(used, need, quota int64) bool {
	if need <= 0 {
		return used >= quota
	}
	return used >= quota || need > quota-used // not used+need: that stops at the top, where nothing is ever over
}

// quotaTooSmall says why a request that may use need tokens can never fit
// the key's quotas, whatever was used ("" if it can).
func quotaTooSmall(k *Key, need int64) string {
	switch {
	case k.DailyTokens > 0 && need > k.DailyTokens:
		return fmt.Sprintf("This request may use up to %d tokens (prompt estimate plus output cap), more than this key's whole daily quota (%d). Lower max_tokens (or shorten the prompt).", need, k.DailyTokens)
	case k.MonthlyTokens > 0 && need > k.MonthlyTokens:
		return fmt.Sprintf("This request may use up to %d tokens (prompt estimate plus output cap), more than this key's whole monthly quota (%d). Lower max_tokens (or shorten the prompt).", need, k.MonthlyTokens)
	}
	return ""
}

// unmeteredEndpoints do work text tokens don't measure (images,
// transcriptions): unless their answer reports usage, a model's
// request_tokens is all a key's token quota can count for them, so a key
// with quotas needs one. (Speech counts its input text; moderations count
// theirs, tokenEndpoints.)
var unmeteredEndpoints = map[string]bool{"/images/generations": true, "/images/edits": true, "/images/variations": true,
	"/audio/transcriptions": true, "/audio/translations": true}

// unmetered reports an endpoint whose work tokens don't measure: those above,
// and every extra_endpoints path (its body and answer are the backend's own
// format, which the router can't read a size, cap or usage from). Each
// charges its model's request_tokens; a key with token quotas is refused
// one whose model has none.
func unmetered(endpoint string) bool {
	return unmeteredEndpoints[endpoint] || !inferenceEndpoints[endpoint]
}

// countsWork reports whether a request to endpoint on route has its work
// counted against token quotas, so work that may have run without an answer
// (the client left, a gateway error) is charged its hold rather than nothing:
// text generation, embeddings and the like, speech (its input), and images
// or transcriptions on a model with request_tokens.
func countsWork(endpoint string, route *Route) bool {
	return paramEndpoints[endpoint] || tokenEndpoints[endpoint] || endpoint == "/audio/speech" ||
		(unmetered(endpoint) && route != nil && route.ReqTokens > 0)
}

// tokenEndpoints are the endpoints besides paramEndpoints whose work is
// counted in tokens: an answer without usage is unknown, not zero (its input
// is estimated). Moderation too: free at OpenAI, but not on every deployment
// a router may send it to, so a key's quota counts it like embeddings.
var tokenEndpoints = map[string]bool{"/embeddings": true, "/moderations": true, "/rerank": true, "/score": true}

// parseFinish reads choices[0].finish_reason (or the Responses API status) from
// a non-streamed response, in place: only those fields, nothing else in the
// answer, is read.
func parseFinish(data []byte) string {
	if !rawjson.IsObject(data) {
		return ""
	}
	str := func(raw []byte) string {
		var b strings.Builder
		if bytes.HasPrefix(bytes.TrimSpace(raw), []byte(`"`)) {
			appendJSONText(&b, raw)
		}
		if b.Len() > maxFinishLen {
			return "<oversized>" // the backend's string isn't kept (boundRecord)
		}
		return b.String()
	}
	if ch := rawjson.Obj(data, "choices"); ch != nil {
		first, found := []byte(nil), false
		rawjson.EachElem(ch, func(c []byte) bool { first, found = c, true; return false })
		if found {
			return str(rawjson.Obj(first, "finish_reason"))
		}
	}
	if str(rawjson.Obj(rawjson.Obj(data, "incomplete_details"), "reason")) == "max_output_tokens" {
		return "length"
	}
	if str(rawjson.Obj(data, "status")) == "completed" {
		return "stop"
	}
	return ""
}

type usageJSON struct {
	PromptTokens      int64         `json:"prompt_tokens"`
	CompletionTokens  int64         `json:"completion_tokens"`
	TotalTokens       int64         `json:"total_tokens"`
	InputTokens       int64         `json:"input_tokens"`  // Responses API
	OutputTokens      int64         `json:"output_tokens"` // Responses API
	PromptDetails     *tokenDetails `json:"prompt_tokens_details"`
	InputDetails      *tokenDetails `json:"input_tokens_details"`
	CompletionDetails *tokenDetails `json:"completion_tokens_details"`
	OutputDetails     *tokenDetails `json:"output_tokens_details"`
	bad               bool          // a field was there but couldn't be read (left out)
	// inBad, outBad and totalBad: that count was there but unreadable, so a
	// zero in it is unknown, not a known zero (see apply).
	inBad, outBad, totalBad bool
	// inAbsent, outAbsent: neither name for that count was there (or both were
	// null). On an endpoint that generates, a missing output count is unknown
	// too: {"prompt_tokens":5} doesn't say nothing was generated.
	inAbsent, outAbsent bool
}

type tokenDetails struct {
	CachedTokens    *int64 `json:"cached_tokens"`
	ReasoningTokens int64  `json:"reasoning_tokens"`
}

// UnmarshalJSON reads each count on its own: a field of the wrong type (a
// string count, a details object of another shape) is left at zero instead
// of failing the whole usage, so the counts that are valid still count.
func (u *usageJSON) UnmarshalJSON(b []byte) error {
	if i := rawjson.SkipSpace(b, 0); i >= len(b) || b[i] != '{' {
		return errors.New("usage is not an object")
	}
	bad := false
	num := func(obj []byte, k string) (int64, bool) {
		var n int64
		raw := rawjson.Obj(obj, k)
		if raw == nil || rawjson.IsNull(raw) {
			return 0, false
		}
		if json.Unmarshal(raw, &n) != nil {
			bad = true
			return 0, false
		}
		return n, true
	}
	// count reads a count; broken notes one that was there but unreadable.
	count := func(broken *bool, k string) int64 {
		before := bad
		bad = false
		n, _ := num(b, k)
		*broken = *broken || bad
		bad = bad || before
		return n
	}
	var inBad, outBad, totalBad bool
	details := func(k string) *tokenDetails {
		raw := rawjson.Obj(b, k)
		if raw == nil || rawjson.IsNull(raw) {
			return nil
		}
		if i := rawjson.SkipSpace(raw, 0); i >= len(raw) || raw[i] != '{' {
			bad = true
			return nil
		}
		d := &tokenDetails{}
		d.ReasoningTokens, _ = num(raw, "reasoning_tokens")
		if c, ok := num(raw, "cached_tokens"); ok {
			d.CachedTokens = &c
		}
		return d
	}
	*u = usageJSON{
		PromptTokens: count(&inBad, "prompt_tokens"), CompletionTokens: count(&outBad, "completion_tokens"), TotalTokens: count(&totalBad, "total_tokens"),
		InputTokens: count(&inBad, "input_tokens"), OutputTokens: count(&outBad, "output_tokens"),
		PromptDetails: details("prompt_tokens_details"), InputDetails: details("input_tokens_details"),
		CompletionDetails: details("completion_tokens_details"), OutputDetails: details("output_tokens_details"),
	}
	u.bad, u.inBad, u.outBad, u.totalBad = bad, inBad, outBad, totalBad
	has := func(k string) bool { raw := rawjson.Obj(b, k); return raw != nil && !rawjson.IsNull(raw) }
	u.inAbsent = !has("prompt_tokens") && !has("input_tokens")
	u.outAbsent = !has("completion_tokens") && !has("output_tokens")
	return nil
}

// details copies prompt-cache and reasoning counts, when the engine reports them.
func (u *usageJSON) details(rec *Record) {
	for _, d := range []*tokenDetails{u.PromptDetails, u.InputDetails} {
		if d != nil && d.CachedTokens != nil && validTokens(*d.CachedTokens) {
			c := *d.CachedTokens
			rec.CachedTokens = &c
		}
	}
	for _, d := range []*tokenDetails{u.CompletionDetails, u.OutputDetails} {
		if d != nil && d.ReasoningTokens > 0 && validTokens(d.ReasoningTokens) {
			rec.ReasoningTokens = d.ReasoningTokens
		}
	}
}

func (u *usageJSON) apply(rec *Record) {
	u.details(rec)
	p, c, t := u.PromptTokens, u.CompletionTokens, u.TotalTokens
	if p == 0 {
		p = u.InputTokens
	}
	if c == 0 {
		c = u.OutputTokens
	}
	// A count that was there but unreadable is unknown, not zero, and so is
	// one left out (or null) by an endpoint that generates (embeddings have
	// no output to count). With the other one and a readable total it follows
	// from them; otherwise it's left to an estimate (what was generated is
	// measured), and the readable counts are kept.
	gen := paramEndpoints[rec.Endpoint]
	outMissing := c == 0 && (u.outBad || u.outAbsent && gen)
	inMissing := p == 0 && (u.inBad || u.inAbsent && gen)
	if !gen && p == 0 && c == 0 && u.inAbsent && u.outAbsent && !u.inBad && !u.outBad && !u.totalBad && t > 0 {
		// Embeddings, rerank, score: their work is all input, so a total
		// alone is the input (priced as such), not a known zero input.
		p = t
	}
	if outMissing && !inMissing && !u.totalBad && t > p {
		c, outMissing = t-p, false
	}
	if inMissing && !outMissing && !u.totalBad && t > c {
		p, inMissing = t-c, false
	}
	// All three reported, readable, and disagreeing: the total isn't the
	// sum of its parts. Quotas take the larger; the record says so, and its
	// cost (the parts priced) is partial (call.finish). No split is
	// invented for the difference.
	mismatch := !inMissing && !outMissing && !u.totalBad && !u.inBad && !u.outBad && t > 0 && t != p+c
	// A readable total whose split is unknown still says how much work
	// there was: kept as a floor the estimates of the parts can't go under
	// (estimateUsage), not dropped for them.
	var known int64
	if (inMissing || outMissing) && !u.totalBad && t > p+c && validTokens(t) {
		known = t
	}
	if t < p+c || inMissing || outMissing {
		t = p + c // a total below its parts is wrong; quotas use the larger (and one with a part unknown can't stand)
	}
	if p == 0 && c == 0 && t == 0 && known == 0 {
		return
	}
	if !validTokens(p) || !validTokens(c) || !validTokens(t) {
		// A broken or hostile usage block must not poison totals and quotas.
		rec.TokensUnknown = true
		return
	}
	rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens = p, c, t
	rec.TokensUnknown = false // valid usage (cumulative) replaces a broken block seen earlier
	rec.UsageMismatch = mismatch
	rec.knownTotal = known
	rec.outputUnknown = outMissing && paramEndpoints[rec.Endpoint]
	rec.inputUnknown = inMissing
	if rec.outputUnknown || rec.inputUnknown {
		rec.TokensUnknown = true // estimated below (relay, proxy), keeping what was readable
	}
}

// checkDetails drops token details that contradict the totals they belong to
// (more cached tokens than prompt tokens, more reasoning than completion):
// from a confused backend they would only poison metrics and the Advisor.
// A known zero total is a total too; a count still unknown (TokensUnknown,
// nothing estimated) leaves its details be, as does reasoning the router
// estimated from text it saw (ReasoningEstimated: not the backend's claim).
func checkDetails(rec *Record) {
	promptKnown := rec.PromptTokens > 0 || !rec.TokensUnknown
	outKnown := rec.CompletionTokens > 0 || !rec.TokensUnknown && !rec.ReasoningEstimated
	if c := rec.CachedTokens; c != nil && (!validTokens(*c) || (promptKnown && *c > rec.PromptTokens)) {
		rec.CachedTokens = nil
	}
	if rec.ReasoningTokens < 0 || (outKnown && rec.ReasoningTokens > rec.CompletionTokens) {
		rec.ReasoningTokens = 0
	}
}

// validTokens bounds a token count reported by a backend.
func validTokens(n int64) bool { return n >= 0 && n < 1e9 }

type usageEnvelope struct {
	Usage    *usageJSON
	Response *struct {
		Usage *usageJSON
	}
	Timings *struct { // llama.cpp: cache_n = prompt tokens reused from the cache
		CacheN *int64 `json:"cache_n"`
	}
	bad bool // usage, response.usage or timings was there but (in part) couldn't be read
}

// bufferedUsage reads the usage of a JSON answer (or one stream event) from
// its top-level fields, in place: usage, response.usage and timings are
// decoded, nothing else (an answer's results can be many times larger once
// decoded). Each is decoded on its own, and within usage each count: one of
// the wrong type (a provider's changed extension) is left out and noted in
// bad, never a reason to drop the others. ok is false for anything but a JSON
// object.
func bufferedUsage(data []byte) (e usageEnvelope, ok bool) {
	if !rawjson.IsObject(data) {
		return e, false
	}
	decode := func(raw []byte) *usageJSON {
		if raw == nil || rawjson.IsNull(raw) {
			return nil
		}
		var uj usageJSON
		if json.Unmarshal(raw, &uj) != nil {
			e.bad = true // not an object
			return nil
		}
		e.bad = e.bad || uj.bad
		return &uj
	}
	e.Usage = decode(rawjson.Obj(data, "usage"))
	if uj := decode(rawjson.Obj(rawjson.Obj(data, "response"), "usage")); uj != nil {
		e.Response = &struct{ Usage *usageJSON }{uj}
	}
	if t := rawjson.Obj(data, "timings"); t != nil && !rawjson.IsNull(t) {
		if json.Unmarshal(t, &e.Timings) != nil {
			e.Timings, e.bad = nil, true
		}
	}
	return e, true
}

// cacheTimings takes llama.cpp's cache_n when usage didn't report cached tokens.
func (e *usageEnvelope) cacheTimings(rec *Record) {
	if rec.CachedTokens == nil && e.Timings != nil && e.Timings.CacheN != nil && validTokens(*e.Timings.CacheN) {
		c := *e.Timings.CacheN
		rec.CachedTokens = &c
	}
}

// usageFor picks the usage that counts on endpoint: the response's own on
// Responses (in a stream event, response.usage; a whole answer is the
// response, so its top-level usage), elsewhere the top-level one. The other
// is taken only when the first is missing or counts nothing ({}): an extra
// or empty envelope a provider adds can't hide the counts reported.
func (e *usageEnvelope) usageFor(endpoint string, event bool) *usageJSON {
	var resp *usageJSON
	if e.Response != nil {
		resp = e.Response.Usage
	}
	first, other := e.Usage, resp
	if endpoint == "/responses" && event {
		first, other = resp, e.Usage
	}
	if first == nil || (!first.counts() && other != nil && other.counts()) {
		return other
	}
	return first
}

// counts reports usage with a count in it (an input or output count, or a
// total), not an empty object.
func (u *usageJSON) counts() bool {
	return !u.inAbsent || !u.outAbsent || u.TotalTokens != 0
}

// inspectEvent records usage found in an SSE event. It reports whether the
// event should be dropped: the usage-only chunk (empty choices) that we asked
// for on the client's behalf, which the client never requested. One that
// also carries an error is the stream's failure, and goes to the client.
func inspectEvent(ev []byte, rec *Record, injected bool) bool {
	data, ok := sse.Data(ev)
	if !ok {
		return false
	}
	data = bytes.TrimSpace(data)
	if bytes.Equal(data, []byte("[DONE]")) {
		return false
	}
	e, ok := bufferedUsage(data)
	if !ok {
		return false
	}
	rec.UsageUnreadable = rec.UsageUnreadable || e.bad
	if u := e.usageFor(rec.Endpoint, true); u != nil {
		if imageDone(rec.Endpoint, data) {
			// An image stream's completed events each may carry usage, and
			// whether one is that image's own or the stream's so far
			// isn't settled by any provider contract: the largest counts
			// are kept (never double-counted), and with more than one the
			// total is uncertain: unknown, so its cost is partial and
			// request_tokens per image is the floor (estimateUsage).
			p, c, t := rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens
			u.apply(rec)
			rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens = max(p, rec.PromptTokens), max(c, rec.CompletionTokens), max(t, rec.TotalTokens)
			if rec.imageUsages++; rec.imageUsages > 1 {
				rec.TokensUnknown = true
			}
			return false
		}
		u.apply(rec)
		e.cacheTimings(rec) // after usage: its cached_tokens wins
		n, _, list := rawjson.ArrayLen(rawjson.Obj(data, "choices"), 1)
		errField := rawjson.Obj(data, "error")
		return injected && list && n == 0 && (errField == nil || rawjson.IsNull(errField))
	}
	e.cacheTimings(rec)
	return false
}

// imageDone reports an image stream's completed event (one per image).
func imageDone(endpoint string, data []byte) bool {
	if endpoint != "/images/generations" && endpoint != "/images/edits" {
		return false
	}
	t, _ := rawjson.String(data, "type")
	return t == "image_generation.completed" || t == "image_edit.completed"
}

// ensureStreamUsage sets stream_options.include_usage so streamed responses
// report token counts. Returns true if the client hadn't asked for it.
func ensureStreamUsage(req map[string]json.RawMessage) bool {
	var so map[string]json.RawMessage
	if raw, ok := req["stream_options"]; ok && string(raw) != "null" {
		if rawjson.CountValues(raw, maxStreamOptionValues) > maxStreamOptionValues || json.Unmarshal(raw, &so) != nil {
			return false
		}
	}
	if so == nil {
		so = make(map[string]json.RawMessage)
	}
	var include bool
	if raw, ok := so["include_usage"]; ok {
		_ = json.Unmarshal(raw, &include)
	}
	if include {
		return false
	}
	so["include_usage"] = json.RawMessage("true")
	req["stream_options"], _ = json.Marshal(so)
	return true
}

// includesUsage reports a request whose stream_options.include_usage is true
// (the exact key, as ensureStreamUsage and the backend read it).
func includesUsage(req map[string]json.RawMessage) bool {
	v, ok := rawjson.Field(req["stream_options"], "include_usage")
	return ok && string(bytes.TrimSpace(v)) == "true"
}

// satAdd and satMul are int64 arithmetic that stops at the largest value
// instead of wrapping: token reservations add up client-chosen numbers, and a
// wrapped (negative) hold would let requests past any quota.
func satAdd(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func satMul(a, b int64) int64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > 0 && b > 0 && a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}
