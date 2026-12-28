package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptrace"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"llmodelrouter/internal/rawjson"
)

// pickReason says, for the record, why the serving backend was the one used.
func pickReason(a attempt, requested *Route, planned []attempt, tries int) string {
	switch {
	case a.probe:
		return "probe: every backend was cooling down"
	case a.route != requested:
		return "fallback to " + a.route.Name
	case tries > 1:
		return fmt.Sprintf("failover (attempt %d)", tries)
	case a.full:
		return "spill-over: the preferred backends were at max_concurrent"
	case a.deferred:
		return "spill-over: the preferred backends were over max_load"
	}
	same := map[*Backend]bool{}
	for _, p := range planned {
		if p.route == requested && p.backend.priority == a.backend.priority {
			same[p.backend.Backend] = true
		}
	}
	if total := len(requested.Backends); len(same) <= 1 {
		if total > 1 {
			return "only available backend"
		}
		return "only backend"
	}
	return fmt.Sprintf("least loaded of %d (priority %d)", len(same), a.backend.priority)
}

// pinsModel reports whether any enabled backend of a route sends a fixed
// upstream model, so any requested name works there. A disabled one serves
// nothing, so it doesn't widen what the route accepts.
func pinsModel(r *Route) bool {
	for _, b := range r.Backends {
		if b.Model != "" && !b.disabled {
			return true
		}
	}
	return false
}

// stateDomains lists the places a request to route could find stored
// Responses state in: one per API base URL (path included) and credential
// among its enabled backends and those of the fallbacks the key may use. Two
// projects or accounts behind one host are two domains.
//
// Only backends that can serve endpoint count (a chat-only deployment can't
// hold Responses state); health doesn't matter: the state may well be on a
// backend that's down right now.
func stateDomains(rt *Router, route *Route, key *Key, endpoint string) map[string]bool {
	out := map[string]bool{}
	add := func(r *Route) {
		for _, b := range r.Backends {
			if !b.disabled && (len(b.serves) == 0 || slicesContains(b.serves, endpoint)) {
				out[b.stateID()] = true
			}
		}
	}
	add(route)
	for _, fb := range route.Fallbacks {
		if fr := rt.exact[fb]; fr != nil && key.allows(fb) {
			add(fr)
		}
	}
	return out
}

type attempt struct {
	route    *Route
	backend  *binding
	upstream string
	deferred bool // moved to the end once because it was over max_load
	full     bool // moved to the end once because it was at max_concurrent
	probe    bool // a half-open probe of a cooling backend (see Backend.probing)
}

// allDown returns why no attempt can succeed when every one is on a backend
// the health checks mark down, or "" if any might work.
func allDown(attempts []attempt) string {
	var since time.Time
	var why, host string
	for _, a := range attempts {
		e := a.backend.eng.Load()
		if !e.isDown() {
			return ""
		}
		if t, msg := e.downInfo(); since.IsZero() || t.Before(since) {
			since, why, host = t, msg, hostOf(a.backend.URL)
		}
	}
	msg := "backend " + host + " is down"
	if len(attempts) > 1 {
		msg = fmt.Sprintf("all %d backends are down (first: %s)", len(attempts), host)
	}
	if !since.IsZero() {
		msg += " since " + wallTime(since).Local().Format("15:04:05")
	}
	if why != "" {
		msg += " (" + why + ")"
	}
	return msg
}

// roomLater reports whether any remaining attempt is healthy and under its
// max_load, max_concurrent and recovery ramp.
func roomLater(rest []attempt) bool {
	now := time.Now().UnixNano()
	for _, a := range rest {
		b, e := a.backend, a.backend.eng.Load()
		if b.coolingAt(now) || e.isDown() {
			continue
		}
		if b.atHardMax() || b.busyAt(now) {
			continue
		}
		if lim := b.rampLimit(now); lim > 0 && b.inflight.Load() >= lim {
			continue
		}
		if b.maxLoad == 0 || b.inflight.Load()+e.queued(now) < b.maxLoad {
			return true
		}
	}
	return false
}

// busyPast reports whether every candidate is in a 429 window that lasts
// past until, and when the first of those windows ends.
func busyPast(cands map[int]*binding, until time.Time) (int64, bool) {
	first := int64(0)
	for _, b := range cands {
		bu := b.busyUntil.Load()
		if bu <= until.UnixNano() {
			return 0, false
		}
		if first == 0 || bu < first {
			first = bu
		}
	}
	return first, len(cands) > 0
}

// slotPoll is how often a request waiting for max_concurrent looks for a free slot.
var slotPoll = 25 * time.Millisecond

// waitable lists the attempts a full request may queue for, keyed by their
// index in attempts: the current one, and every later one that isn't cooling
// down or health-down.
func waitable(attempts []attempt, i int) map[int]*binding {
	now := time.Now().UnixNano()
	out := map[int]*binding{}
	if b := attempts[i].backend; attempts[i].probe || (!b.coolingAt(now) && !b.eng.Load().isDown()) {
		out[i] = b
	}
	for j := i + 1; j < len(attempts); j++ {
		if b := attempts[j].backend; !b.coolingAt(now) && !b.eng.Load().isDown() {
			out[j] = b
		}
	}
	return out
}

// waitSlot waits until one of the candidate deployments has a free slot
// under its hard limit (and reserves it), the deadline passes, or the client
// leaves. It returns the key of the candidate it reserved.
//
// Each round first checks the client and the deadline, then re-checks every
// candidate's health and cooldown, since they change while requests wait: a
// slot is never taken for a request that has gone, or on a backend that has
// gone down. When no candidate is usable any more it returns errNoneUsable.
//
// It queues at every candidate server, each within maxQueue
// (max_queue_per_server; 0: no limit): a server whose queue is full isn't
// joined, and when every usable one is full at the start, errQueueFull. A
// request waiting out a server's 429 counts there too (pool.hold, parked).
func waitSlot(ctx context.Context, cands map[int]*binding, until time.Time, maxQueue int64, gens func(k int) int64, probes ...int) (int, int64, error) {
	keys := make([]int, 0, len(cands))
	for k := range cands {
		keys = append(keys, k)
	}
	sort.Ints(keys) // prefer the earliest (best-ranked) option
	// The request queues, in turn, at every server it could use: whichever
	// gives it a slot first. It leaves every queue when it is done waiting.
	ticket := ticketSeq.Add(1)
	batch := queueBatch(ctx)
	// wake: a pool it waits in says a slot may be free for it (its head was
	// served or gave up, or a slot was given back). The ticker stays for the
	// rest: a limit raised by a reload, a 429 window ending, a server back up.
	wake := make(chan struct{}, 1)
	queued := map[*pool]bool{}
	defer func() {
		for p := range queued {
			p.dequeue(ticket)
		}
	}()
	t := time.NewTicker(slotPoll)
	defer t.Stop()
	for first := true; ; first = false {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		if !time.Now().Before(until) {
			return 0, 0, errors.New("queue timeout")
		}
		now := time.Now().UnixNano()
		type option struct {
			k    int
			b    *binding
			g    int64
			p    *pool
			busy bool
		}
		var opts []option
		open := map[*pool]bool{} // pools with an option that isn't in a 429 window
		for _, k := range keys {
			b := cands[k]
			if b.eng.Load().isDown() || (b.coolingAt(now) && !slices.Contains(probes, k)) {
				continue
			}
			g := int64(1)
			if gens != nil {
				g = gens(k)
			}
			p := b.pool()
			if hard := b.limitOf(p); hard > 0 && g > hard {
				continue // never fits there (a limit lowered meanwhile): not queued, so it holds nobody up
			}
			o := option{k, b, g, p, b.busyAt(now)}
			opts = append(opts, o)
			if !o.busy {
				open[p] = true
			}
		}
		usable, busyFree, full := len(opts), 0, 0
		inUse := map[*pool]bool{}   // the pools this request waits at now
		refused := map[*pool]bool{} // pools whose waiting places are all taken
		for _, o := range opts {
			if o.p == nil {
				if o.busy {
					busyFree++ // no pool to count it in (a binding built without one)
					continue
				}
			} else if !inUse[o.p] {
				// Every wait at a server counts within max_queue_per_server,
				// a 429 wait too: when every option there said 429, parked
				// (it holds no place in the queue's order meanwhile).
				if refused[o.p] || !o.p.hold(ticket, maxQueue, !open[o.p]) {
					if !refused[o.p] {
						full++
					}
					refused[o.p] = true
					continue // as many wait there as it may hold: not joined (nor served before them)
				}
				if !queued[o.p] {
					o.p.wakeOn(ticket, wake, batch)
				}
				queued[o.p], inUse[o.p] = true, true
			}
			if o.busy {
				continue // it said 429: still worth waiting for
			}
			if _, units, ok := o.b.acquireTicket(o.g, ticket); ok {
				return o.k, units, nil
			}
		}
		for p := range queued {
			if !inUse[p] {
				// That server went down or cooled for this request: it
				// doesn't hold others up there meanwhile (back of the
				// queue if it becomes usable again).
				p.dequeue(ticket)
				delete(queued, p)
			}
		}
		if usable == 0 {
			return 0, 0, errNoneUsable
		}
		if first && len(queued) == 0 && busyFree == 0 && full > 0 {
			return 0, 0, errQueueFull
		}
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		case <-wake:
		case <-t.C:
		}
	}
}

// batchCtx marks a request context as a batch key's (Key.Priority), for
// the order it waits in at busy servers (waitSlot, pool.headLocked).
type batchCtx struct{}

func withQueueBatch(ctx context.Context, batch bool) context.Context {
	if !batch {
		return ctx
	}
	return context.WithValue(ctx, batchCtx{}, true)
}

func queueBatch(ctx context.Context) bool {
	b, _ := ctx.Value(batchCtx{}).(bool)
	return b
}

var (
	errNoneUsable = errors.New("no usable backend left")
	errQueueFull  = errors.New("every usable server's queue is full")
)

// retryable reports whether an upstream answer should be tried elsewhere:
// gateway-type 5xx (502, 503, 504 and the other codes above 500), and 404 on
// a prefix route (the model may live on another backend of the same route).
// A plain 500 is not retried: it is as often caused by the request itself (a
// template or tool-schema error) as by the server, and replaying it would
// repeat the failure on every backend.
func retryable(code int, r *Route, replay bool) bool {
	switch {
	case code == http.StatusInternalServerError:
		return false
	case code == http.StatusNotFound:
		return r.wildcard
	case code == http.StatusUnauthorized:
		// The router's own credential for that backend was refused: nothing
		// ran, and another backend (with its own key) may well work.
		return true
	case code == http.StatusNotImplemented:
		// The operation isn't implemented there: nothing ran, and another
		// deployment may have it.
		return true
	case code >= 300 && code < 400:
		// Redirected (redirects aren't followed, the key mustn't go wherever
		// a backend points). A redirect doesn't prove nothing ran: a 303
		// can point at the result of work already done. Like a gateway
		// error, it fails over only when replaying is safe.
		return replay
	case code == http.StatusTooManyRequests:
		// Refused for capacity or quota: another deployment may have room.
		// Only when replaying is safe (and within the retry budget): a 429
		// is usually sent before any work, but not provably.
		return replay
	}
	// A gateway error doesn't prove the backend never did the work (an image
	// generated, then the answer lost on the way back): when replaying isn't
	// safe, no 5xx is retried.
	return code > 500 && replay
}

// mayHaveRun reports whether an upstream error status leaves open that the
// backend did (and billed) the work: a gateway error (502, 504, and the
// rarer ones above 500: 507, 520–524, …) can come after it. On a local
// server 503 doesn't: vLLM and llama.cpp send it to refuse work they haven't
// started (overloaded, or not ready), and 500 is the request's own error. On
// a model with a price, any 5xx counts: a provider's gateway can answer 500
// or 503 after the work was done, and there it costs money. 501 says the
// operation isn't there (it fails over, see retryable): counted as possibly
// run only where a price is at stake. A redirect (3xx) may come after the
// work too (a 303 to its result): possibly run, everywhere.
func mayHaveRun(code int, priced bool) bool {
	if code >= 300 && code < 400 {
		return true
	}
	if priced {
		return code >= 500
	}
	return code > 500 && code != http.StatusServiceUnavailable && code != http.StatusNotImplemented
}

// replaySafe reports whether sending a request to a second backend after a
// failure that may have come after the first one did the work costs nothing
// but compute. Image generation is billed per image, and a stored Responses
// request (or one using hosted tools) leaves state or side effects upstream,
// so those fail over only when the request surely never arrived (notSent).
// So does a Chat Completions request with store: true (stored completions):
// a retry would store, and bill, a second one. On an OpenAI-hosted backend
// (hosted), where accounts may store chat completions by default, only an
// explicit store: false is replay-safe; local engines store nothing.
// Endpoints in extra_endpoints are unknown, so treated as unsafe too.
//
// A Responses request with hosted tools (MCP, web search, code interpreter,
// file search, image generation: any tool not of type "function" or "custom",
// which the client runs itself) is unsafe even with store: false, since the provider
// may already have acted.
func replaySafe(endpoint string, req map[string]json.RawMessage, hosted bool) bool {
	switch {
	case strings.HasPrefix(endpoint, "/images/"):
		return false
	case endpoint == "/chat/completions" && hosted && string(bytes.TrimSpace(req["store"])) != "false":
		return false
	case endpoint == "/chat/completions" && !falseOrAbsent(req["store"]):
		return false // stored, or a value a backend may read as true
	case endpoint == "/responses":
		if string(bytes.TrimSpace(req["store"])) != "false" {
			return false
		}
		if convID(req["conversation"]) != "" || (len(req["conversation"]) > 0 && !rawjson.IsNull(req["conversation"])) {
			return false // the turn is added to the conversation, whatever store says: twice, if sent twice
		}
		raw, ok := req["tools"]
		if !ok || rawjson.IsNull(raw) {
			return true
		}
		// Counted first: a request can't make this check cost many times
		// its size (more tools than maxTools is refused anyway).
		if n, _, ok := rawjson.ArrayLen(raw, maxTools); !ok || n > maxTools {
			return false
		}
		// Each tool's type read exactly, as the provider reads it
		// (rawjson.String): {"type":"mcp","Type":"function"} is an MCP tool.
		// One without a string type is unsafe too.
		safe := true
		rawjson.EachElem(raw, func(t []byte) bool {
			typ, ok := rawjson.String(t, "type")
			safe = ok && (typ == "function" || typ == "custom") // both run by the client, not the provider
			return safe
		})
		return safe
	}
	return inferenceEndpoints[endpoint]
}

// providerTool is the type of the first tool in a Responses request that the
// provider would run itself (not "function" or "custom", which the client
// runs), "" when there is none. Types are read exactly, as the provider reads
// them; a tool without a string type counts as one ("?"). More tools than
// maxTools count as one too (the request is refused for them anyway).
func providerTool(req map[string]json.RawMessage) string {
	raw, ok := req["tools"]
	if !ok || rawjson.IsNull(raw) {
		return ""
	}
	if n, _, ok := rawjson.ArrayLen(raw, maxTools); !ok || n > maxTools {
		return "?"
	}
	tool := ""
	rawjson.EachElem(raw, func(t []byte) bool {
		if typ, ok := rawjson.String(t, "type"); !ok {
			tool = "?"
		} else if typ != "function" && typ != "custom" {
			tool = typ
		}
		return tool == ""
	})
	return tool
}

// notSent reports whether a transport error proves the request never reached
// the backend: the connection was never made (refused, unreachable, DNS), or
// its certificate was refused (verification ends the TLS handshake, before
// any of the request is written), or the transport never got a connection for
// it at all (unsentError: a TLS handshake that timed out, say). Other TLS
// errors aren't proof: they can come after the request was sent.
func notSent(err error) bool {
	var us unsentError
	if errors.As(err, &us) {
		return true
	}
	var op *net.OpError
	var cv *tls.CertificateVerificationError
	var ua x509.UnknownAuthorityError
	var hn x509.HostnameError
	var ci x509.CertificateInvalidError
	return errors.Is(err, syscall.ECONNREFUSED) || (errors.As(err, &op) && op.Op == "dial") ||
		errors.As(err, &cv) || errors.As(err, &ua) || errors.As(err, &hn) || errors.As(err, &ci)
}

// retryBudget caps failover across the whole router: retries earn 0.2 tokens
// per new request plus a floor of 5 per second, up to 20. During an outage
// this keeps total upstream calls near the request rate instead of a multiple.
//
// Each model has one of its own too, half the size (modelRetryCap,
// modelRetryFloor), and a retry takes from both (spendBoth): a model whose
// backends are failing uses up its own first, and leaves at least half of the
// router's for the others. The zero value is the router's.
type retryBudget struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
	cap    float64 // 0: retryCap
	floor  float64 // 0: retryFloor
}

const (
	retryRatio      = 0.2
	retryFloor      = 5.0 // per second
	retryCap        = 20.0
	modelRetryCap   = retryCap / 2
	modelRetryFloor = retryFloor / 2
)

// newModelRetries is one model's own budget.
func newModelRetries() *retryBudget {
	return &retryBudget{cap: modelRetryCap, floor: modelRetryFloor}
}

func (rb *retryBudget) limits() (capacity, floor float64) {
	if rb.cap == 0 {
		return retryCap, retryFloor
	}
	return rb.cap, rb.floor
}

func (rb *retryBudget) refillLocked(now time.Time) {
	capacity, floor := rb.limits()
	if rb.last.IsZero() {
		rb.tokens, rb.last = capacity, now
		return
	}
	rb.tokens = min(capacity, rb.tokens+now.Sub(rb.last).Seconds()*floor)
	rb.last = now
}

func (rb *retryBudget) earn() {
	capacity, _ := rb.limits()
	rb.mu.Lock()
	rb.refillLocked(time.Now())
	rb.tokens = min(capacity, rb.tokens+retryRatio)
	rb.mu.Unlock()
}

// spendBoth takes a retry from a model's budget and the router's, or from
// neither. The model's is locked first, always.
func spendBoth(model, router *retryBudget) bool {
	model.mu.Lock()
	defer model.mu.Unlock()
	model.refillLocked(time.Now())
	if model.tokens < 1 || !router.spend() {
		return false
	}
	model.tokens--
	return true
}

// available reports the tokens left now (for /metrics).
func (rb *retryBudget) available() float64 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.refillLocked(time.Now())
	return rb.tokens
}

func (rb *retryBudget) spend() bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.refillLocked(time.Now())
	if rb.tokens < 1 {
		return false
	}
	rb.tokens--
	return true
}

// planAttempts lists every backend to try, in order: the route's own enabled
// backends, then each fallback model's (one level deep, only models the key
// may use). Each deployment+model is tried once; on a prefix route, backends
// whose discovered model list lacks the model are left out. When some options
// are available, ones cooling down or marked down are dropped, and ones known
// to lack the model go last; when none are, only the first is tried (a probe,
// not a retry storm).
func planAttempts(rt *Router, route *Route, rest string, key *Key, disc *discovery, eligible func(attempt) bool) []attempt {
	out, _ := planAttemptsAff(rt, route, rest, key, disc, eligible, 0, nil)
	return out
}

// planAttemptsAff is planAttempts with an affinity key (affinity.go): each
// route's deployments are ordered with it, and it reports the requested
// route's affinity result ("hit", "spill" or "").
// lead, when set, is the request's canary: its deployments
// are planned first, then the requested route's and its fallbacks', so a
// canary that can't serve the request falls back to the model itself.
func planAttemptsAff(rt *Router, route *Route, rest string, key *Key, disc *discovery, eligible func(attempt) bool, aff uint64, lead *Route) ([]attempt, string) {
	var out []attempt
	affRes := ""
	type dk struct {
		b  *Backend
		up string
	}
	seen := map[dk]bool{}
	add := func(r *Route, requested string) {
		bs, res := rt.orderAff(r, aff)
		if r == route {
			affRes = res
		}
		if r.wildcard && disc != nil {
			var keep []*binding
			for _, b := range bs {
				if serves, known := disc.serves(r.Name, b.Backend, requested); !known || serves || b.Model != "" {
					keep = append(keep, b)
				}
			}
			if len(keep) > 0 {
				bs = keep
			}
		}
		for _, b := range bs {
			up := b.Model
			if up == "" {
				up = requested
			}
			if seen[dk{b.Backend, up}] {
				continue
			}
			a := attempt{route: r, backend: b, upstream: up}
			// Whether it can serve the request at all comes before how
			// available it is: a cooling backend that can is a better plan
			// (a probe) than a healthy one that can't. Eligibility is the
			// route's (its prompt limit, ceiling, defaults), so a deployment
			// one route can't use is still tried for a fallback that can.
			if eligible != nil && !eligible(a) {
				continue
			}
			seen[dk{b.Backend, up}] = true
			out = append(out, a)
		}
	}
	if lead != nil && lead != route {
		add(lead, lead.Name)
	}
	add(route, rest)
	for _, fb := range route.Fallbacks {
		if fr := rt.exact[fb]; fr != nil && fr != route && key.allows(fb) {
			add(fr, fb)
		}
	}
	now := time.Now().UnixNano()
	var avail []attempt
	for _, a := range out {
		if !a.backend.coolingAt(now) && !a.backend.eng.Load().isDown() {
			avail = append(avail, a)
		}
	}
	switch {
	case len(avail) > 0:
		// Deployments known to lack the model (a 404 model_not_found, or
		// absent from a checked model list) go after every other option,
		// fallbacks included: each order() demotes them only within its own
		// route, and the attempts spent on them used to hide a working
		// fallback. They stay as a last resort (a list can be stale; a
		// success clears it). The flag is live (a model list
		// or a success changes it at any time): it's read once per attempt,
		// so each goes to exactly one side (an earlier build read it twice, and a
		// change in between dropped or duplicated one).
		var has, missing []attempt
		for _, a := range avail {
			if a.backend.modelOut() {
				missing = append(missing, a)
			} else {
				has = append(has, a)
			}
		}
		return append(has, missing...), affRes
	case len(out) > 0:
		// Nothing is fully available: send one probe, preferring a backend
		// that is only cooling down (its server answers health checks) over
		// one that is health-down, so a down backend can't hide a working
		// one, and one that has the model over one that
		// doesn't.
		p, rank := out[0], 0
		for _, a := range out {
			if a.backend.eng.Load().isDown() {
				continue
			}
			if !a.backend.modelOut() {
				p = a
				break
			}
			if rank == 0 {
				p, rank = a, 1
			}
		}
		p.probe = true
		return []attempt{p}, affRes
	}
	return out, affRes
}

// validHeaderValue reports a value of at most max printable ASCII characters
// (no control characters, so nothing can split or extend a header).
func validHeaderValue(v string, max int) bool {
	if len(v) > max {
		return false
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x20 || v[i] > 0x7e {
			return false
		}
	}
	return true
}

// forwardHeaders are client headers passed upstream as-is (besides
// Content-Type, Accept and User-Agent). Credentials never are.
var forwardHeaders = []string{"Traceparent", "Tracestate", "X-Request-Id"}

// idempotencyKey is the Idempotency-Key sent upstream for a client's value:
// the same for every attempt of the same key, but distinct per router key.
// Every key reaches the provider with the same credential, so a provider
// that deduplicates per account and Idempotency-Key would otherwise hand one
// tenant's result (or refusal) to another using the same value.
func idempotencyKey(keyID, v string) string {
	h := sha256.Sum256([]byte("llmodelrouter idempotency\x00" + keyID + "\x00" + v))
	return "mr-" + hex.EncodeToString(h[:16])
}

func (s *Server) send(ctx context.Context, r *http.Request, b *binding, endpoint string, payload []byte, ctype, keyID string) (*http.Response, error) {
	u := b.URL + endpoint
	if r.URL.RawQuery != "" && !inferenceEndpoints[endpoint] {
		// Only extra_endpoints get the client's query string: inference
		// calls are defined by their body, and a query could change what the
		// backend does without the router seeing it.
		u += "?" + r.URL.RawQuery
	}
	up, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	// Without GetBody the transport can't resend the request on its own (it
	// does for a POST with Idempotency-Key when a reused connection fails):
	// every resend is the router's decision, counted and budgeted.
	up.GetBody = nil
	up.Header.Set("Content-Type", ctype)
	if a := r.Header.Get("Accept"); a != "" {
		up.Header.Set("Accept", a)
	}
	if ua := r.Header.Get("User-Agent"); ua != "" {
		up.Header.Set("User-Agent", ua)
	}
	for _, h := range forwardHeaders {
		if v := r.Header.Get(h); v != "" {
			up.Header.Set(h, v)
		}
	}
	if v := r.Header.Get("Idempotency-Key"); v != "" {
		up.Header.Set("Idempotency-Key", idempotencyKey(keyID, v))
	}
	// The client's own correlation ID (OpenAI's X-Client-Request-Id), when
	// it's plain enough to pass on.
	if v := r.Header.Get("X-Client-Request-Id"); validHeaderValue(v, 512) && v != "" {
		up.Header.Set("X-Client-Request-Id", v)
	}

	// The key and its account scope are the deployment's, never the caller's:
	// a shared key mustn't be re-scoped by whoever uses the router.
	b.cred().setAuth(up.Header)
	// Whether a connection was ever handed to the request: until one is,
	// none of it has been written (see unsentError).
	var asked, got atomic.Bool
	up = up.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) { asked.Store(true) },
		GotConn: func(httptrace.GotConnInfo) { got.Store(true) },
	}))
	resp, err := s.client.Do(up)
	if err != nil && asked.Load() && !got.Load() {
		err = unsentError{err}
	}
	return resp, err
}

// unsentError is a transport error from before the request had a connection:
// dialing, a proxy's CONNECT or the TLS handshake failed or timed out, so
// nothing of the request was written and the backend can't have carried it
// out. The transport says so itself (it asked for a connection and never got
// one), whatever the error is.
type unsentError struct{ error }

func (e unsentError) Unwrap() error { return e.error }

// attemptOutcome is how one upstream attempt ended: a small, fixed set, so
// it can label metrics (llmodelrouter_attempts_total) and separate a
// backend's failures from the client's and the router's own.
type attemptOutcome string

const (
	outcomeOK          attemptOutcome = "ok"           // answered, and the answer was relayed whole
	outcomeClientError attemptOutcome = "client_error" // the backend refused the request (4xx)
	outcomeAuth        attemptOutcome = "auth"         // the backend refused the router's credential (401)
	outcomeRateLimited attemptOutcome = "rate_limited" // 429
	outcomeServerError attemptOutcome = "server_error" // 500
	outcomeGateway     attemptOutcome = "gateway"      // 502, 503, 504 and other codes above 500, and redirects
	outcomeTransport   attemptOutcome = "transport"    // the connection failed
	outcomeTimeout     attemptOutcome = "timeout"      // response_header_seconds or max_generation_seconds
	outcomeProtocol    attemptOutcome = "protocol"     // an answer the client couldn't use (invalid JSON or events, an error body, cut short)
	outcomeStalled     attemptOutcome = "stalled"      // stopped sending, or went down mid-answer
	outcomeClientGone  attemptOutcome = "client_gone"  // the client left first
	outcomeRouter      attemptOutcome = "router"       // the router's own limits ended it (body budget, shutdown)
	outcomePartial     attemptOutcome = "partial"      // relayed, but with fewer choices than n asked for
)

// statusOutcome classifies an upstream HTTP status.
func statusOutcome(code int) attemptOutcome {
	switch {
	case code < 300:
		return outcomeOK
	case code < 400:
		return outcomeGateway // a redirect: no answer
	case code == http.StatusUnauthorized:
		return outcomeAuth
	case code == http.StatusTooManyRequests:
		return outcomeRateLimited
	case code == http.StatusInternalServerError:
		return outcomeServerError
	case code > 500:
		return outcomeGateway
	}
	return outcomeClientError
}

// Failure classes (Record.Fail): what kind of failure a record's Error is,
// set where the failure happens, so metrics and advice don't depend on how
// the message is worded.
const (
	failClientGone    = "client_gone"    // the client left before the answer was delivered
	failStalled       = "stalled"        // the backend stopped sending, or went down, mid-answer
	failHeaderTimeout = "header_timeout" // no response headers within response_header_seconds
	failTimeout       = "timeout"        // max_generation_seconds / max_request_seconds
	failRouter        = "router"         // the router's own limit or shutdown
	failTransport     = "transport"      // reading the backend's answer failed
	failUpstream      = "upstream"       // the backend reported an error (in-band, or an error status)
	failProtocol      = "protocol"       // the backend's answer was malformed, incomplete or unusable
	failPromptLimit   = "prompt_limit"   // refused by max_prompt_tokens
	failRefused       = "refused"        // refused before any backend was asked (other client errors, no capacity)
	failPartial       = "partial"        // relayed, but incomplete (fewer choices than n): no error text
)

var failClasses = map[string]bool{failClientGone: true, failStalled: true, failHeaderTimeout: true, failTimeout: true,
	failRouter: true, failTransport: true, failUpstream: true, failProtocol: true, failPromptLimit: true, failRefused: true,
	failPartial: true}

// failed records a failure and its class.
func (r *Record) failed(class, msg string) {
	r.Error, r.Fail = msg, class
}

// failClass is r's failure class: Fail, or for a record from earlier builds
// (or an error set without one) the class its message's wording implies.
func (r *Record) failClass() string { return failClassOf(r.Fail, r.Error) }

// incomplete reports a request that didn't get a whole answer: an error
// status, an error, or a partial answer (fewer choices than asked for,
// relayed with 200 and no error). Every count of failures and successes uses
// it.
func (r *Record) incomplete() bool { return failedRec(r.Status, r.Error, r.Fail) }

// upstreamTTFT is when the backend's first output came: generation speed
// and the engine's latency are measured from it, not from when the
// credential guard let it go. Records from earlier builds have only
// ttft_ms, which was this. From arrival, as latency_ms is (speeds subtract
// it from latency_ms): attempt_ttft_ms is the attempt's own.
func (r *Record) upstreamTTFT() int64 {
	if r.UpstreamTTFTMs > 0 {
		return r.UpstreamTTFTMs
	}
	return r.TTFTMs
}

func failedRec(status int, err, fail string) bool {
	return status >= 400 || err != "" || fail == failPartial
}

func failClassOf(fail, err string) string {
	if fail != "" || err == "" {
		return fail
	}
	return legacyFailClass(err)
}

// legacyFailClass classifies an error message the way records were before
// Record.Fail: by its wording.
func legacyFailClass(e string) string {
	switch {
	case e == "client disconnected" || strings.HasPrefix(e, "client closed request"):
		return failClientGone
	case strings.HasPrefix(e, "upstream stalled") || strings.HasPrefix(e, "upstream down"):
		return failStalled
	case strings.HasPrefix(e, "upstream timeout") || strings.Contains(e, "timeout awaiting response headers"):
		return failHeaderTimeout
	case strings.HasPrefix(e, "generation time limit") || strings.HasPrefix(e, "request time limit"):
		return failTimeout
	case strings.HasPrefix(e, "prompt too large"):
		return failPromptLimit
	case strings.HasPrefix(e, "router "):
		return failRouter
	case strings.HasPrefix(e, "reading upstream"):
		return failTransport
	case strings.HasPrefix(e, "upstream error:"):
		return failUpstream
	case strings.HasPrefix(e, "upstream sent") || strings.HasPrefix(e, "upstream error (HTTP 200)") ||
		strings.HasPrefix(e, "upstream ended") || strings.HasPrefix(e, "upstream answer larger"):
		return failProtocol
	}
	return "" // unclassified (a relayed error status's text, ...)
}

// servedOutcome classifies the attempt that answered, from what relay
// recorded about it.
func servedOutcome(upstream int, rec *Record, stalled bool) attemptOutcome {
	if rec.Error == "" {
		switch {
		case stalled:
			return outcomeProtocol
		case rec.Fail == failPartial:
			return outcomePartial
		}
		return statusOutcome(upstream)
	}
	switch rec.failClass() {
	case failClientGone:
		return outcomeClientGone
	case failStalled:
		if stalled {
			return outcomeStalled
		}
	case failTimeout, failHeaderTimeout:
		return outcomeTimeout
	case failRouter:
		return outcomeRouter
	case failTransport:
		return outcomeTransport
	case failUpstream:
		if upstream >= 400 && rec.inband == "" {
			return statusOutcome(upstream) // an error status, relayed
		}
		// The backend reported a failure in-band: what kind it said it was.
		switch rec.inband {
		case errServer:
			return outcomeServerError
		case errRateLimit:
			return outcomeRateLimited
		case errClient:
			return outcomeClientError
		}
		return outcomeProtocol
	case failProtocol:
		return outcomeProtocol
	}
	if stalled || upstream < 400 {
		// A success status, but the answer failed on the way (held back,
		// cancelled upstream, ...): never "ok". New kinds of error land here
		// rather than among the successes.
		return outcomeProtocol
	}
	return statusOutcome(upstream)
}

// modelNotFound reports an error body that says the requested model doesn't
// exist on that server: OpenAI's code "model_not_found", or a message such as
// vLLM's "The model `x` does not exist." or Ollama's "model 'x' not found".
// A 404 without one (a wrong path) is the request's own.
func modelNotFound(body []byte) bool {
	var e struct {
		Error   json.RawMessage `json:"error"`
		Message string          `json:"message"`
		Code    json.RawMessage `json:"code"`
	}
	if json.Unmarshal(body, &e) != nil {
		return false
	}
	var obj struct {
		Message string          `json:"message"`
		Code    json.RawMessage `json:"code"`
	}
	msg, code := e.Message, e.Code
	if len(e.Error) > 0 {
		var str string
		if json.Unmarshal(e.Error, &obj) == nil {
			msg = cmp.Or(obj.Message, msg)
			if len(obj.Code) > 0 {
				code = obj.Code
			}
		} else if json.Unmarshal(e.Error, &str) == nil {
			msg = str
		}
	}
	var c string
	if json.Unmarshal(code, &c) == nil && c == "model_not_found" {
		return true
	}
	m := strings.ToLower(msg)
	return strings.Contains(m, "model") && (strings.Contains(m, "does not exist") || strings.Contains(m, "not found"))
}

// entitlementCodes are the 403 error codes that say the router's credential
// for a deployment may not use its model (the account's entitlement, which
// the caller can't fix), not that the request was refused: only these fail
// over. No message is read; other 403s are relayed.
var entitlementCodes = map[string]bool{"model_access_denied": true, "model_not_allowed": true, "model_permission_denied": true}

// entitlementDenied reports a 403 body whose error code (error.code, or a
// top-level code) is one of entitlementCodes.
func entitlementDenied(body []byte) bool {
	var e struct {
		Error json.RawMessage `json:"error"`
		Code  json.RawMessage `json:"code"`
	}
	if json.Unmarshal(body, &e) != nil {
		return false
	}
	code := e.Code
	var obj struct {
		Code json.RawMessage `json:"code"`
	}
	if len(e.Error) > 0 && json.Unmarshal(e.Error, &obj) == nil && len(obj.Code) > 0 {
		code = obj.Code
	}
	var c string
	return json.Unmarshal(code, &c) == nil && entitlementCodes[c]
}
