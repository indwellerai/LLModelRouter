package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Backend holds live state for one upstream deployment (URL + upstream model
// + credential). Backends are shared between routes and survive config
// reloads, so in-flight counts reflect the real load on each server. They hold
// runtime state only; routing policy lives in each route's binding.
type Backend struct {
	URL    string
	APIKey string
	// effModel is the model this deployment serves, for its identity: Model,
	// or an exact route's own name when Model is empty (what is sent then).
	// Two such routes on one server and key are two deployments, each with
	// its own cooldown and model state; the server's health and capacity
	// stay shared (engineState, pools).
	effModel string
	// Org and Project are the account scope sent with APIKey (BackendConfig
	// organization/project): part of what the deployment is, so two projects
	// behind one key are two deployments (their own health, state and attempts).
	Org, Project string

	inflight      atomic.Int64
	requests      atomic.Int64
	failures      atomic.Int64
	cooldownUntil atomic.Int64
	lastError     atomic.Pointer[string]
	streak500     atomic.Int64 // HTTP 500 answers in a row (see note500)
	last500       atomic.Int64 // unix nanos of the latest
	probing       atomic.Bool  // a request is probing this backend while it cools down
	nextProbe     atomic.Int64 // no new probe before this (unix nanos); see claimProbe
	recoveredAt   atomic.Int64 // its cooldown ended (a probe succeeded, or it ran out; unix nanos); see rampLimit
	busyUntil     atomic.Int64 // answered 429: send nothing more until then (unix nanos)
	// epoch counts adverse observations (failures, 429s, 500s). An answer only
	// clears state if no newer adverse one arrived since its request was
	// sent: a slow old success must not erase a fresh failure. stateMu
	// serializes these transitions.
	epoch      atomic.Int64
	stateMu    sync.Mutex
	authFailed atomic.Bool // its credential was refused (401) and nothing has succeeded since
	// authFailedAt: when authFailed was last set. A model list fetched with
	// the deployment's credential after it clears the flag (checkListed):
	// readiness can't wait for inference a load balancer stopped sending.
	authFailedAt atomic.Int64
	// modelMissing: the server said this deployment's model doesn't exist
	// (an exact route's 404 model_not_found) and nothing has succeeded since.
	// The server may be up for its other models; this one isn't ready.
	modelMissing atomic.Bool
	// modelUnlisted: the server's /models list doesn't have this model
	// (check_model). Only bindings that check it count it (binding.modelOut):
	// an alias with check_model false shares the deployment, not the policy.
	modelUnlisted atomic.Bool
	// modelListed: a model list has shown this model (the positive half of
	// check_model; unknown until then: see binding.modelUnverified).
	modelListed  atomic.Bool
	missingCheck atomic.Int64 // last /models recheck of it (unix nanos; see recheckMissing)
	// listUndecided: when a model list asked for while its credential was
	// refused got an answer that wasn't a list (403, 404: a provider that
	// doesn't let the key list). authProbeAt: the last auth probe.
	listUndecided atomic.Int64
	authProbeAt   atomic.Int64
	tokenizeLog   atomic.Int64 // when a failed tokenizer count was last logged
	probeLog      atomic.Int64 // when an auth probe's unusable answer was last logged
	// listedAt and emptyListAt are when a model list that listed this model,
	// and one that was empty (a well-formed list of nothing), were asked
	// for, unix nanos: an empty list newer than every sign the model is
	// there makes it unverified again (modelUnverified).
	listedAt    atomic.Int64
	emptyListAt atomic.Int64
	// okAt and missingAt are when an answer last showed the model there (a
	// success) or gone (404 model_not_found), unix nanos: a model list fetched
	// before either can't overrule it (checkListed).
	okAt      atomic.Int64
	missingAt atomic.Int64

	eng atomic.Pointer[engineState] // server health + engine metrics, set by the scraper
}

// pool counts requests in flight to one server (scheme, host and port), over
// every model and credential that reaches it: max_concurrent protects the
// machine, so aliases of one server share it. Pools survive reloads.
type pool struct {
	inflight atomic.Int64
	waiting  atomic.Int64 // requests waiting here: len(queue)+len(parked), for readers without qmu (max_queue_per_server)
	parkedN  atomic.Int64 // of those, the ones waiting out a 429 (len(parked))
	// limit is the hard max_concurrent of the published config, plus one (0 =
	// never published). It is live: a lowered limit applies at once to
	// requests that started on an older snapshot and haven't taken a slot.
	limit atomic.Int64
	// queue is the requests waiting for a slot here, oldest first (their
	// tickets): a freed slot goes to the head (headLocked), and a request
	// arriving while others wait queues behind them (mayTake). Within a
	// priority class it is strict FIFO: one needing several slots (n,
	// best_of) isn't passed by smaller ones of its class.
	qmu   sync.Mutex
	queue []uint64
	// batch is the waiting tickets of batch keys (Key.Priority); every
	// other ticket is interactive. batchSkips counts the slots given to
	// interactive work while batch work waited here, since batch work was
	// last served: at batchEvery, batch goes next.
	batch      map[uint64]struct{}
	batchSkips int
	// parked is the requests waiting out a 429 (Retry-After) here: they hold
	// a place within max_queue_per_server, but no place in the queue's order
	// (nothing is dispatched there meanwhile), so they hold nobody up.
	parked map[uint64]struct{}
	// waiters wakes a waiting request (by ticket) when it may have a slot:
	// the queue's head, when a slot is given back or the head before it
	// leaves (before, every waiter only looked every slotPoll,
	// so freed slots went out about one per 25 ms, however many were free).
	waiters map[uint64]chan<- struct{}
}

// afterLimitRead runs in acquireTicket between reading the hard limit and
// taking slots under it (a test seam: a reload can land there).
var afterLimitRead func()

// ticketSeq numbers waiting requests (waitSlot); 0 is a request that
// isn't waiting.
var ticketSeq atomic.Uint64

// enqueue puts a waiting request's ticket at the back of the queue, unless
// max (max_queue_per_server; 0: no limit) are waiting there already. Every
// server a request queues at counts it: waiting is the queue's length.
func (p *pool) enqueue(t uint64, max int64) bool { return p.hold(t, max, false) }

// hold gives a waiting request's ticket its place here: in the queue's order,
// or parked (busy: the server said 429, so it waits out the Retry-After
// without holding up the queue). Both count within max (max_queue_per_server;
// 0: no limit). A ticket already here only moves between the two (to the
// back of the queue when it unparks): it has its place already.
func (p *pool) hold(t uint64, max int64, busy bool) bool {
	p.qmu.Lock()
	defer p.qmu.Unlock()
	defer p.counted()
	_, parked := p.parked[t]
	queued := !parked && slices.Contains(p.queue, t)
	switch {
	case parked && !busy:
		delete(p.parked, t)
		p.queue = append(p.queue, t)
		p.wakeHeadLocked() // it may be the only one waiting now
		return true
	case queued && busy:
		p.removeQueued(t)
		p.park(t)
		return true
	case parked || queued:
		return true
	}
	if max > 0 && int64(len(p.queue)+len(p.parked)) >= max {
		return false
	}
	if busy {
		p.park(t)
	} else {
		p.queue = append(p.queue, t)
	}
	return true
}

// dequeue takes a ticket out of the pool (it was served, or gave up), and
// wakes the next in line: there may be a slot for it too.
func (p *pool) dequeue(t uint64) {
	p.qmu.Lock()
	defer p.qmu.Unlock()
	delete(p.parked, t)
	delete(p.waiters, t)
	delete(p.batch, t)
	p.removeQueued(t)
	p.counted()
	p.wakeHeadLocked()
}

// wakeOn registers wake as how ticket t is told to look for a slot again
// (it waits here: hold), and its priority class (batch: a batch key's).
func (p *pool) wakeOn(t uint64, wake chan<- struct{}, batch bool) {
	p.qmu.Lock()
	defer p.qmu.Unlock()
	if p.waiters == nil {
		p.waiters = map[uint64]chan<- struct{}{}
	}
	p.waiters[t] = wake
	if batch {
		if p.batch == nil {
			p.batch = map[uint64]struct{}{}
		}
		p.batch[t] = struct{}{}
	}
	p.wakeHeadLocked() // it may be the head already, with a slot free
}

// batchEvery is how many slots interactive work gets in a row while batch
// work waits at the same server; the next goes to batch. So batch work keeps
// at least 1 slot in batchEvery+1 under any interactive load.
const batchEvery = 4

// headLocked is the ticket the next free slot goes to (qmu held): the oldest
// interactive one, unless interactive work has had batchEvery slots in a row
// while batch work waited, or none waits; then the oldest batch one. With no
// batch keys waiting it is the oldest, as in earlier builds.
func (p *pool) headLocked() (uint64, bool) {
	if len(p.queue) == 0 {
		return 0, false
	}
	if len(p.batch) == 0 {
		return p.queue[0], true
	}
	firstI, firstB := -1, -1
	for i, t := range p.queue {
		if _, b := p.batch[t]; b {
			if firstB < 0 {
				firstB = i
			}
		} else if firstI < 0 {
			firstI = i
		}
		if firstI >= 0 && firstB >= 0 {
			break
		}
	}
	switch {
	case firstB < 0:
		return p.queue[firstI], true
	case firstI < 0 || p.batchSkips >= batchEvery:
		return p.queue[firstB], true
	}
	return p.queue[firstI], true
}

// served records that ticket t took a slot here (after mayTake), for the
// batch share: a batch ticket resets the count, an interactive one counts
// when batch work was waiting.
func (p *pool) served(t uint64) {
	if t == 0 || p.waiting.Load() == 0 {
		return
	}
	p.qmu.Lock()
	defer p.qmu.Unlock()
	if _, b := p.batch[t]; b {
		p.batchSkips = 0
		return
	}
	for _, q := range p.queue {
		if _, b := p.batch[q]; b {
			p.batchSkips++
			return
		}
	}
	p.batchSkips = 0 // no batch work waits: nothing owed
}

// wakeHead tells the oldest waiting request to look for a slot now (a slot
// was given back). Nothing to do, and no lock taken, while nobody waits.
func (p *pool) wakeHead() {
	if p.waiting.Load() == 0 {
		return
	}
	p.qmu.Lock()
	defer p.qmu.Unlock()
	p.wakeHeadLocked()
}

// wakeHeadLocked wakes the queue's head (qmu held). The channel holds one
// wake, so one sent while the head is between looks isn't lost, and more
// don't pile up.
func (p *pool) wakeHeadLocked() {
	h, ok := p.headLocked()
	if !ok {
		return
	}
	if w := p.waiters[h]; w != nil {
		select {
		case w <- struct{}{}:
		default:
		}
	}
}

// park adds t to the parked tickets (qmu held): the one place they're added,
// so the set exists whichever way a ticket first arrives there.
func (p *pool) park(t uint64) {
	if p.parked == nil {
		p.parked = map[uint64]struct{}{}
	}
	p.parked[t] = struct{}{}
}

// removeQueued takes t out of the queue's order (qmu held).
func (p *pool) removeQueued(t uint64) {
	if i := slices.Index(p.queue, t); i >= 0 {
		p.queue = append(p.queue[:i], p.queue[i+1:]...)
	}
}

// counted publishes the waiting counts (qmu held).
func (p *pool) counted() {
	p.waiting.Store(int64(len(p.queue) + len(p.parked)))
	p.parkedN.Store(int64(len(p.parked)))
}

// mayTake reports whether a request holding ticket t (0: not waiting) may
// take a free slot now: nobody waits, or it is the head (headLocked).
func (p *pool) mayTake(t uint64) bool {
	p.qmu.Lock()
	defer p.qmu.Unlock()
	h, ok := p.headLocked()
	return !ok || h == t
}

// seat is a server's place in the pools: which pool its requests count
// against now. Every snapshot of the server shares it, so a request on an
// older snapshot takes its slot in the pool the server belongs to now, not
// the one it belonged to when the request started. It only changes (a
// resource_group change, see regroupBusy) while that server holds no slot in
// its old pool, and while it changes it reads nil (frozen): no slot is taken
// then. So a request holding a slot always finds the seat on the pool it took
// the slot in, and gives it back there.
type seat struct {
	cur atomic.Pointer[pool]
	key string // the pool's key (runtimeRegistry.mu)
}

// pool is the server's current pool (waiting out a change in progress).
func (st *seat) pool() *pool {
	for {
		if p := st.cur.Load(); p != nil {
			return p
		}
		runtime.Gosched() // a change in progress: a few loads under a lock
	}
}

// binding is one route's use of a backend, with that route's policy. It is
// immutable once the router is built, so two aliases of one deployment keep
// their own settings and a request keeps the snapshot it started with.
type binding struct {
	*Backend
	// Model is the upstream model this route sends here (BackendConfig.Model;
	// "" = the name asked for). Route policy, so it's here, not on the
	// shared Backend: an unpinned route and an alias pinned to the same
	// model share one deployment but not their spelling of it.
	Model    string
	disabled bool
	priority int64
	maxLoad  int64  // soft: spill over to other backends at this load
	hardMax  int64  // hard: never more in flight on this server (min over everything configured on it)
	label    string // its name in metrics: the URL, plus a short tag when another backend of the route shares that URL
	seat     *seat  // the server's shared in-flight count (its current pool)
	metrics  metricsCfg
	capField string          // output-cap field the ceiling adds to chat requests sent here
	openAI   bool            // OpenAI-hosted (openAIHosted): chat may be stored unless store: false
	lacks    []string        // request features it can't serve (BackendConfig.Unsupported)
	serves   []string        // endpoints it serves (BackendConfig.Endpoints; empty = all)
	poolKey  string          // what its hard limit counts against (see poolKey)
	context  int64           // context window in tokens (0 = unknown)
	engineOK map[string]bool // engine-only fields it may be sent (BackendConfig.EngineFields; stripEngineFields)
	// lenientFinish: a whole buffered answer without finish_reason is taken
	// as finished (BackendConfig.LenientFinish).
	lenientFinish bool
	stateName     string // BackendConfig.StateDomain ("" = identified by URL, key and scope)
	hosted        bool   // BackendConfig.HostedResources
	provTools     bool   // BackendConfig.ProviderTools
	authProbe     bool   // BackendConfig.AuthProbe
	tokenizer     string // BackendConfig.Tokenizer: "vllm", "llamacpp" or "" (estimate)
	checkModel    bool   // BackendConfig.CheckModel (default true): its model must be listed for /ready

}

// wildNamed returns the prefix route called name (nil if none).
func (rt *Router) wildNamed(name string) *Route {
	for _, r := range rt.wild {
		if r.Name == name {
			return r
		}
	}
	return nil
}

// poolKey is what a backend's hard limit and queue count against: its
// resource group, or else its server origin.
func poolKey(bc BackendConfig) string {
	if bc.ResourceGroup != "" {
		return "group:" + bc.ResourceGroup
	}
	return originOf(bc.URL)
}

func (b *Backend) coolingAt(now int64) bool { return b.cooldownUntil.Load() > now }

// probeGap is the least time between two probes of a cooling backend (var for
// tests): a backend that fails fast must not get a probe right after each one.
var probeGap = 2 * time.Second

// claimProbe makes the caller the one request probing the cooling backend,
// unless another is probing it or the last probe started under probeGap ago.
func (b *Backend) claimProbe(now time.Time) bool {
	if !b.probing.CompareAndSwap(false, true) {
		return false
	}
	if now.UnixNano() < b.nextProbe.Load() {
		b.probing.Store(false)
		return false
	}
	b.nextProbe.Store(now.Add(probeGap).UnixNano())
	return true
}

// busyAt reports whether the backend recently said it's overloaded (429).
func (b *Backend) busyAt(now int64) bool { return b.busyUntil.Load() > now }

// noteBusy records a 429: for its Retry-After (else 5 s, at most maxBusy,
// max_busy_seconds) the backend counts as full, so requests go to others
// first. It isn't marked failed: it answered, and its health is fine.
func (b *Backend) noteBusy(retryAfter string, maxBusy time.Duration) {
	d := 5 * time.Second
	if n, err := strconv.ParseInt(strings.TrimSpace(retryAfter), 10, 64); (err == nil && n > 0) || errors.Is(err, strconv.ErrRange) {
		// Clamped before it becomes a Duration: a huge value would overflow
		// (wrapping to a short wait) instead of meaning "as long as allowed".
		d = maxBusy
		if err == nil && n < int64(maxBusy/time.Second) {
			d = time.Duration(n) * time.Second
		}
	} else if t, err := http.ParseTime(retryAfter); err == nil {
		d = time.Until(t)
	}
	d = min(max(d, time.Second), max(maxBusy, time.Second))
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	b.epoch.Add(1)
	if until := time.Now().Add(d).UnixNano(); until > b.busyUntil.Load() {
		b.busyUntil.Store(until)
	}
}

// admission reads, in one step under the state lock, the epoch an answer to
// a request sent now is weighed against (markOKSince) and whether a 429's
// window is open: a 429 noted after this moves the epoch (noteBusy), so this
// request's success can't clear it.
func (b *Backend) admission(now int64) (epoch int64, busy bool) {
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	return b.epoch.Load(), b.busyUntil.Load() > now
}

func (b *Backend) markFailed(err string, cooldown time.Duration) {
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	b.markFailedLocked(err, cooldown)
}

// markAuthFailed records that the deployment's credential was refused: the
// failure and the flag are one transition, so a newer success (markOKSince
// with the epoch this moves to) clears both or neither.
func (b *Backend) markAuthFailed(cooldown time.Duration) {
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	b.markFailedLocked("credential rejected (HTTP 401): check the backend's api_key", cooldown)
	b.authFailed.Store(true)
	b.authFailedAt.Store(time.Now().UnixNano())
}

// markModelMissing records an answer saying the deployment's model isn't on
// its server (404 model_not_found), in one transition like markAuthFailed.
func (b *Backend) markModelMissing(msg string, cooldown time.Duration) {
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	b.markFailedLocked(msg, cooldown)
	b.missingAt.Store(time.Now().UnixNano())
	b.modelMissing.Store(true)
}

// markFailedLocked is markFailed with stateMu held.
func (b *Backend) markFailedLocked(err string, cooldown time.Duration) {
	b.epoch.Add(1)
	b.failures.Add(1)
	b.cooldownUntil.Store(time.Now().Add(cooldown).UnixNano())
	b.lastError.Store(&err)
}

// credentialCooldown is how long a deployment whose credential was refused
// stays out of rotation before a probe tries it again.
var credentialCooldown = 5 * time.Minute

// Answers are classified by what they say about the backend, not the request:
//   - transport errors and 502/503/504 (and other codes above 500) are
//     infrastructure failures: cool down at once (markFailed);
//   - 500 is as often the request's fault (template or tool-schema errors), so
//     a client can't eject a backend with one bad request: only fiveHundredRun
//     of them in a row within fiveHundredSpan cool it down (note500);
//   - 401 means the router's credential for the deployment was refused: it's
//     unusable until fixed (markFailed for credentialCooldown);
//   - 403 and 429 say nothing about health: leave the state alone (429 is
//     handled by noteBusy);
//   - anything else is a healthy answer (markOK).
//
// A stream's in-band server error counts like a 500, and so does a stream
// whose headers didn't come within response_header_seconds (noteSlowStart):
// either can be one request's bad luck, a few in a row are a wedged worker.
var (
	fiveHundredRun  = int64(3)
	fiveHundredSpan = time.Minute
)

// noteAnswer updates the backend's state for an HTTP answer to a request
// sent at epoch since (-1: whenever).
func (b *Backend) noteAnswer(code int, msg string, cooldown time.Duration, since int64) {
	switch {
	case code == http.StatusInternalServerError:
		b.note500(msg, cooldown)
	case code == http.StatusNotImplemented:
		// This operation isn't there (a chat-only server asked for
		// /responses): the server answered, and its other endpoints may
		// work. Not a failure of the deployment, nor a success.
		b.markOKSince(since, false)
	case code > 500:
		b.markFailed(msg, cooldown)
	case code >= 300 && code < 400:
		// A redirect: the url points somewhere that isn't the API (or it
		// moved). Unusable as configured.
		b.markFailed(fmt.Sprintf("redirected (HTTP %d): check the backend's url", code), cooldown)
	case code == http.StatusUnauthorized:
		// The router's credential for this deployment was refused (the
		// client's key never reaches backends): unusable until it's fixed,
		// re-tried by a probe after a long cooldown.
		b.markAuthFailed(max(cooldown, credentialCooldown))
	case code == http.StatusForbidden || code == http.StatusTooManyRequests:
	default:
		// Any other answer shows the server reachable; only a success shows
		// the model there and generation working (a 400 or 422 is the
		// request's own: an API front end can refuse a bad request while
		// its inference worker is wedged).
		b.markOKSince(since, code < 300)
	}
}

func (b *Backend) note500(msg string, cooldown time.Duration) {
	b.noteServerFault(msg, cooldown, fiveHundredSpan)
}

// noteSlowStart records a streamed request whose response headers didn't
// come within wait. A stream's headers come once its first output is ready,
// so the worker is stuck or hopelessly behind; the request isn't retried (it
// may still be generating), but fiveHundredRun of them in a row, each
// within wait plus fiveHundredSpan of the last, cool the backend down.
func (b *Backend) noteSlowStart(msg string, cooldown, wait time.Duration) {
	b.noteServerFault(msg, cooldown, wait+fiveHundredSpan)
}

func (b *Backend) noteServerFault(msg string, cooldown, span time.Duration) {
	b.stateMu.Lock() // one transition with markOKSince's check-and-clear
	defer b.stateMu.Unlock()
	now := time.Now().UnixNano()
	if now-b.last500.Load() > int64(span) {
		b.streak500.Store(0)
	}
	b.last500.Store(now)
	b.lastError.Store(&msg)
	b.epoch.Add(1)
	if b.streak500.Add(1) >= fiveHundredRun {
		b.streak500.Store(0)
		b.markFailedLocked(msg, cooldown)
	}
}

// markOK records a real request that the backend handled. Health is left to
// the scraper (which is asked to look again soon), so the down/up transition,
// outage log and alerts stay in one place.
func (b *Backend) markOK() { b.markOKSince(-1, true) }

// markOKSince is markOK for an answer to a request sent at epoch since: if
// anything adverse was observed after that (since >= 0), the answer is
// older news and changes nothing. verified: a success, which shows the model
// there and generating (okAt, clears modelMissing and authFailed, the
// failure streak, cooldown and busy window). An unverified answer (a 4xx
// the request caused) only shows the server reachable: it asks for a health
// check soon and changes nothing else, so it can't end a cooldown.
func (b *Backend) markOKSince(since int64, verified bool) {
	if e := b.eng.Load(); e != nil && e.healthy.Load() == 2 {
		e.nextScrape.Store(0)
	}
	if !verified {
		return
	}
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	if since >= 0 && b.epoch.Load() != since {
		return
	}
	// A success is newer evidence than any earlier model list or refusal:
	// the model is there and the credential works. (A list fetched after it
	// decides again: applyListed.)
	b.authFailed.Store(false)
	b.modelMissing.Store(false)
	b.modelUnlisted.Store(false)
	b.okAt.Store(time.Now().UnixNano())
	if b.failures.Load() != 0 {
		b.failures.Store(0)
	}
	if b.streak500.Load() != 0 {
		b.streak500.Store(0)
	}
	if b.busyUntil.Load() != 0 {
		b.busyUntil.Store(0)
	}
	if cu := b.cooldownUntil.Load(); cu != 0 {
		// It was cooling: ramp it back in (rampLimit), from now if a probe
		// ended the cooldown early, else from when it ran out (the ramp
		// already started then).
		b.recoveredAt.Store(min(cu, time.Now().UnixNano()))
		b.cooldownUntil.Store(0)
	}
}

// slowStart is how long a backend that has just come back (health checks up
// again, or a probe ended its cooldown) is eased back in (a var for tests).
var slowStart = 30 * time.Second

// rampLimit is how many requests a recovering backend takes before it counts
// as full, so the others get new requests first: 1 at once, growing to 10 over
// slowStart, then no limit (0). Without it, least-load routing sends every new
// request to the idle, just-recovered server at once, which is what a cold or
// crash-looping engine handles worst. It never refuses a request: a model's
// only backend is still used.
func (b *Backend) rampLimit(now int64) int64 {
	since := b.recoveredAt.Load()
	if e := b.eng.Load(); e != nil {
		since = max(since, e.upSince.Load())
	}
	if cu := b.cooldownUntil.Load(); cu != 0 && cu <= now {
		// The cooldown ran out without a probe proving the backend back: it
		// is eligible again, but eased in like a recovered one, not handed
		// a burst at once.
		since = max(since, cu)
	}
	if since == 0 || now-since >= int64(slowStart) || now < since {
		return 0
	}
	return 1 + 9*(now-since)/int64(slowStart)
}

// tryAcquire reserves an in-flight slot, refusing when the server is at its
// hard limit (0 = none).
func (b *binding) tryAcquire() bool {
	_, ok := b.acquire()
	return ok
}

// acquire is tryAcquire that also returns the request's place among those in
// flight to this deployment (1 = alone). Places are handed out atomically, so
// of several requests arriving at once only the first max_load stay (see the
// max_load check in proxy) instead of all of them seeing each other and
// spilling over together.
func (b *binding) acquire() (int64, bool) {
	pos, _, ok := b.acquireN(1)
	return pos, ok
}

// acquireN is acquire for a request that generates gens sequences at once
// (n, a completions batch, best_of): it takes that many of the server's
// max_concurrent units, since the engine runs (or queues) each one, and
// returns how many it took for releaseN. A request asking for more than the
// limit never fits (planning leaves such servers out; this guards a limit
// lowered meanwhile). The deployment's own count (max_load, the status page)
// stays one per request.
func (b *binding) acquireN(gens int64) (pos, units int64, ok bool) {
	return b.acquireTicket(gens, 0)
}

// acquireTicket is acquireN for a request waiting in the queue with ticket
// (0: one that isn't): under a hard limit, a slot is taken only in turn
// (pool.mayTake).
func (b *binding) acquireTicket(gens int64, ticket uint64) (pos, units int64, ok bool) {
	if b.busyAt(time.Now().UnixNano()) {
		return 0, 0, false // it said 429: nothing more until its Retry-After
	}
	for {
		p := b.pool()
		lim, hard := b.limiter(p), b.limitOf(p)
		if afterLimitRead != nil {
			afterLimitRead()
		}
		w := max(gens, 1)
		if hard > 0 && w > hard {
			return 0, 0, false
		}
		if hard > 0 && p != nil && !p.mayTake(ticket) {
			return 0, 0, false // others were waiting first
		}
		if hard <= 0 {
			pos = lim.Add(w)
		} else {
			for {
				n := lim.Load()
				if n+w > hard {
					return 0, 0, false
				}
				if lim.CompareAndSwap(n, n+w) {
					pos = n + w
					break
				}
			}
		}
		if now := b.limitOf(p); now > 0 && pos > now {
			// A reload lowered the limit since it was read: what was
			// taken under the old one goes back, and the new one decides
			// (work that had its slots before the reload keeps them).
			lim.Add(-w)
			continue
		}
		if p != nil && b.seat.cur.Load() != p {
			// The server is changing pools: take the slot in the new one.
			lim.Add(-w)
			continue
		}
		if lim != &b.inflight {
			pos = b.inflight.Add(1)
		}
		if hard > 0 && p != nil {
			p.served(ticket)
		}
		return pos, w, true
	}
}

// release gives back a slot taken by tryAcquire (in the pool the seat is
// on: it can't have moved while the slot was held).
func (b *binding) release() { b.releaseN(1) }

// releaseN gives back what acquireN took.
func (b *binding) releaseN(units int64) {
	if p := b.pool(); p != nil {
		b.inflight.Add(-1)
		p.inflight.Add(-units)
		p.wakeHead() // the oldest waiting request may take it now
		return
	}
	b.inflight.Add(-units)
}

// pool is the server's pool now (nil for a binding built without one).
func (b *binding) pool() *pool {
	if b.seat == nil {
		return nil
	}
	return b.seat.pool()
}

// limiter is the counter the hard limit applies to: the server's pool.
func (b *binding) limiter(p *pool) *atomic.Int64 {
	if p != nil {
		return &p.inflight
	}
	return &b.inflight
}

// limitOf is the server's hard limit now: the published config's, shared by
// every snapshot (an unpublished router uses its own).
func (b *binding) limitOf(p *pool) int64 {
	if p != nil {
		if v := p.limit.Load(); v > 0 {
			return v - 1
		}
	}
	return b.hardMax
}

// atHardMax reports whether the server is at its hard limit.
func (b *binding) atHardMax() bool {
	p := b.pool()
	hard := b.limitOf(p)
	return hard > 0 && b.limiter(p).Load() >= hard
}

type Route struct {
	Name      string
	prefix    string
	wildcard  bool
	Backends  []*binding
	Defaults  map[string]json.RawMessage
	Overrides map[string]json.RawMessage
	Fallbacks []string
	Pricing   *Pricing
	// StrictCount (strict_token_count): for keys with token quotas, only
	// a candidate whose tokenizer counted the prompt exactly is used.
	StrictCount bool
	Ceiling     int64 // max_output_tokens
	PromptMax   int64 // max_prompt_tokens
	ReqTokens   int64 // request_tokens
	// MediaTok is media_tokens (defaultMediaTokens when omitted; 0: a key
	// with token quotas is refused media, see mediaTokens).
	MediaTok int64
	// BatchMax is max_batch_inputs (the model's, else the config's, else
	// defaultMaxBatchInputs; 0: no limit).
	BatchMax int64
	// StreamUsage: ask streamed chat/completions for a usage chunk (stream_usage).
	StreamUsage bool
	// Affinity is the route's affinity mode (affinityOff, ...) and
	// AffSlack its affinity_slack (see affinity.go).
	Affinity int
	AffSlack int64
	// Canary and Shadow are the model's variants (variants.go).
	Canary, Shadow *VariantConfig

	rr     atomic.Uint64 // round-robin tie-breaking, per route so other models' traffic can't skew it
	params string        // paramsKey, set when the router is built
}

// paramsKey names the route's parameters (defaults and overrides) by their
// content: routes with equal ones send a request alike, so planning merges
// it once for all of them (see proxyCall.bodyFor). "" for none.
func (r *Route) paramsKey() string {
	if r.params != "" || (len(r.Defaults) == 0 && len(r.Overrides) == 0) {
		return r.params
	}
	return paramsKeyOf(r.Defaults, r.Overrides)
}

func paramsKeyOf(defaults, overrides map[string]json.RawMessage) string {
	if len(defaults) == 0 && len(overrides) == 0 {
		return ""
	}
	var canon [2]map[string]any
	for i, m := range []map[string]json.RawMessage{defaults, overrides} {
		canon[i] = make(map[string]any, len(m))
		for k, v := range m {
			// Decoded and encoded again: keys sorted at every level,
			// numbers kept as written (UseNumber), so equal parameters
			// written differently share a key and different ones don't.
			d := json.NewDecoder(bytes.NewReader(v))
			d.UseNumber()
			var x any
			if d.Decode(&x) != nil {
				canon[i][k] = v // validated already (validateParams): not reached
				continue
			}
			canon[i][k] = x
		}
	}
	b, _ := json.Marshal(canon)
	return string(b)
}

// capFieldFor picks the output-cap field the router adds to chat requests
// sent to one backend: the backend's cap_field, else the model's, else by the
// backend's own host: max_completion_tokens for OpenAI and Azure OpenAI (their
// reasoning models reject max_tokens), max_tokens for everything else
// (llama.cpp and older servers only read that one). Per backend, so a route
// mixing a local engine with an OpenAI fallback sends each what it reads.
func capFieldFor(m ModelConfig, bc BackendConfig) string {
	switch {
	case bc.CapField != "":
		return bc.CapField
	case m.CapField != "":
		return m.CapField
	}
	if openAIHosted(bc.URL) {
		return "max_completion_tokens"
	}
	return "max_tokens"
}

// openAIHosted reports a backend URL on OpenAI's own API or Azure OpenAI,
// whose Chat Completions spell the cap max_completion_tokens and may store
// a completion unless the request says store: false.
func openAIHosted(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	h := strings.ToLower(u.Hostname())
	return h == "api.openai.com" || strings.HasSuffix(h, ".openai.azure.com")
}

// Router is one immutable routing snapshot, published as a whole together
// with the config it was built from.
type Router struct {
	cfg      *Config
	exact    map[string]*Route
	wild     []*Route // longest prefix first
	routes   []*Route // config order
	all      map[string]*Backend
	pools    map[string]*pool // pool key -> in-flight count
	seats    map[string]*seat // server origin -> its seat
	hard     map[string]int64 // server origin -> hard max_concurrent (0 = none)
	cooldown time.Duration
	reg      *runtimeRegistry // shared by every snapshot of one server
	users    atomic.Int64     // requests running on this snapshot (see Server.useRouter)
}

func backendID(bc BackendConfig) string {
	return bc.URL + "\x00" + bc.Model + "\x00" + bc.APIKey + "\x00" + bc.Organization + "\x00" + bc.Project
}

// effectiveModel is the model a route's backend serves: its configured
// model, or for an exact route without one, the route's name (what is sent
// upstream). A prefix route without one serves whatever is asked: "".
func effectiveModel(bc BackendConfig, route string) string {
	if bc.Model == "" && !strings.HasSuffix(route, "*") {
		return route
	}
	return bc.Model
}

// deploymentID is a deployment's identity (see Backend.effModel): backendID
// with the model it serves, so model state (missing, cooling) is per model.
func deploymentID(bc BackendConfig, route string) string {
	return bc.URL + "\x00" + effectiveModel(bc, route) + "\x00" + bc.APIKey + "\x00" + bc.Organization + "\x00" + bc.Project
}

// modelOut reports a binding whose model isn't there: an answer said so
// (404 model_not_found), or, if this route checks it (check_model), its
// server's model list lacks it. Not ready (/ready), health model_missing,
// and ranked after deployments that have it (order).
// readyAt reports a binding that can serve now, for /ready: enabled, its
// server healthy (a check passed), not cooling, its model there and verified
// (check_model), and its credential not refused since its last success. A
// refused credential's cooldown running out makes it eligible for a probe
// (routing), not ready: a success clears authFailed, or a model list the
// credential fetched since (checkListed).
func (b *binding) readyAt(now int64) bool { return b.notReadyAt(now) == "" }

// notReadyAt is why b isn't ready (readyAt), "" when it is: the first of
// disabled, down or unknown (its server: no check passed), auth_failed (the
// router's credential refused, cooling or not), cooling, model_missing and
// model_unverified. /admin/status shows it as not_ready, so a
// deployment whose server is up but whose model nothing has shown since an
// empty list says why /ready doesn't count it.
func (b *binding) notReadyAt(now int64) string {
	e := b.eng.Load()
	switch {
	case b.disabled:
		return "disabled"
	case e == nil || e.healthy.Load() == 0:
		return "unknown"
	case e.healthy.Load() != 1:
		return "down"
	case b.authFailed.Load():
		return "auth_failed"
	case b.coolingAt(now):
		return "cooling"
	case b.modelOut():
		return "model_missing"
	case b.modelUnverified():
		return "model_unverified"
	}
	return ""
}

func (b *binding) modelOut() bool {
	return b.modelMissing.Load() || (b.checkModel && b.modelUnlisted.Load())
}

// modelUnverified reports a binding that checks its pinned model
// (check_model) whose model nothing has shown to be there since its server
// last listed no models at all: no model list has listed it and no request
// to it has succeeded, since then. A failed or unreadable list decides
// nothing. An empty one isn't proof the model is gone (some servers list
// nothing to some keys), so it doesn't take the model out of routing, but it
// is newer than the old evidence: not ready (/ready) until a list shows the
// model again or a request to it succeeds.
func (b *binding) modelUnverified() bool {
	if !b.checkModel || b.Model == "" {
		return false
	}
	empty := b.emptyListAt.Load()
	listed := b.modelListed.Load() && b.listedAt.Load() >= empty
	served := b.okAt.Load() != 0 && b.okAt.Load() >= empty
	return !listed && !served
}

// cred is what a request to a backend authenticates with: the key and the
// account scope that goes with it.
type cred struct{ key, org, project string }

func (b *Backend) cred() cred { return cred{b.APIKey, b.Org, b.Project} }

// id is the deployment's identity, the same fields as backendID: everything
// that keys its state (health, metrics series, discovery) must use it, so two
// scopes behind one key never share any.
func (b *Backend) id() string {
	return b.URL + "\x00" + b.effModel + "\x00" + b.APIKey + "\x00" + b.Org + "\x00" + b.Project
}

// tag names the deployment outside the process (metrics labels, map keys
// kept for long): a hash of id, never the key itself.
func (b *Backend) tag() string { return credTag(b.id()) }

// setAuth puts c on an outgoing request: the key as a Bearer token, the
// scope as OpenAI-Organization / OpenAI-Project.
func (c cred) setAuth(h http.Header) {
	if c.key != "" {
		h.Set("Authorization", "Bearer "+c.key)
	}
	if c.org != "" {
		h.Set("OpenAI-Organization", c.org)
	}
	if c.project != "" {
		h.Set("OpenAI-Project", c.project)
	}
}

// runtimeRegistry owns the live state behind routing snapshots: each
// backend's health/cooldown state and each server's in-flight pool. Taking it
// from a registry rather than from the previous snapshot means a backend that
// is removed and added back while its old requests still run gets the same
// counters, so max_concurrent can't be exceeded across reloads. State is
// retired only once no snapshot in use refers to it and nothing is in flight
// or waiting: a request still reading its body on an old snapshot (it hasn't
// taken a slot yet) keeps that snapshot's state alive too.
type runtimeRegistry struct {
	mu       sync.Mutex
	backends map[string]*Backend
	pools    map[string]*pool
	seats    map[string]*seat // server origin -> the pool it counts against now
	snaps    []*Router        // snapshots built so far that may still be in use
}

func newRuntimeRegistry() *runtimeRegistry {
	return &runtimeRegistry{backends: map[string]*Backend{}, pools: map[string]*pool{}, seats: map[string]*seat{}}
}

// seat returns the server's seat, on the pool for key. A server already
// seated elsewhere moves only if its old pool is idle (reload checks that
// first with regroupBusy, all servers at once; this covers routers built
// without it, in tests).
func (g *runtimeRegistry) seat(origin, key string) *seat {
	st := g.seats[origin]
	if st == nil {
		st = &seat{key: key}
		st.cur.Store(g.pool(key))
		g.seats[origin] = st
		return st
	}
	if st.key != key {
		old := st.cur.Swap(nil)
		if old.inflight.Load() > 0 {
			st.cur.Store(old)
		} else {
			st.key = key
			st.cur.Store(g.pool(key))
		}
	}
	return st
}

func (g *runtimeRegistry) backend(id string, bc BackendConfig, effModel string) *Backend {
	b := g.backends[id]
	if b == nil {
		b = &Backend{URL: bc.URL, APIKey: bc.APIKey, effModel: effModel, Org: bc.Organization, Project: bc.Project}
		g.backends[id] = b
	}
	return b
}

func (g *runtimeRegistry) pool(origin string) *pool {
	p := g.pools[origin]
	if p == nil {
		p = &pool{}
		g.pools[origin] = p
	}
	return p
}

// draining returns the deployments and pools a reload removed from current
// that requests (on an older snapshot) still use: retained by retire until
// they finish, and reported in the metrics meanwhile.
func (g *runtimeRegistry) draining(current *Router) (backends []*Backend, pools map[string]*pool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for id, b := range g.backends {
		if current.all[id] == nil && b.inflight.Load() > 0 {
			backends = append(backends, b)
		}
	}
	for k, p := range g.pools {
		if current.pools[k] == nil && (p.inflight.Load() > 0 || p.waiting.Load() > 0) {
			if pools == nil {
				pools = map[string]*pool{}
			}
			pools[k] = p
		}
	}
	return backends, pools
}

// retire drops state that neither the current snapshot nor any snapshot
// still in use refers to, once it has drained. Called after the current
// snapshot is published (see Server.publish), so a request pinning an older
// one either did so before (and is seen here) or will find the new one.
func (g *runtimeRegistry) retire(current *Router) {
	g.mu.Lock()
	defer g.mu.Unlock()
	live := g.snaps[:0]
	for _, r := range g.snaps {
		if r == current || r.users.Load() > 0 {
			live = append(live, r)
		}
	}
	clear(g.snaps[len(live):])
	g.snaps = live
	used := func(id, key, origin string) bool {
		for _, r := range g.snaps {
			if (id != "" && r.all[id] != nil) || (key != "" && r.pools[key] != nil) || (origin != "" && r.seats[origin] != nil) {
				return true
			}
		}
		return false
	}
	for id, b := range g.backends {
		if !used(id, "", "") && b.inflight.Load() == 0 {
			delete(g.backends, id)
		}
	}
	for o, st := range g.seats {
		if p := st.cur.Load(); !used("", "", o) && p.inflight.Load() == 0 && p.waiting.Load() == 0 {
			delete(g.seats, o)
		}
	}
	seated := map[*pool]bool{}
	for _, st := range g.seats {
		seated[st.cur.Load()] = true
	}
	for k, p := range g.pools {
		if !used("", k, "") && !seated[p] && p.inflight.Load() == 0 && p.waiting.Load() == 0 {
			delete(g.pools, k)
		}
	}
}

func buildRouter(cfg *Config, prev *Router) *Router {
	rt := &Router{
		cfg:      cfg,
		exact:    make(map[string]*Route),
		all:      make(map[string]*Backend),
		pools:    make(map[string]*pool),
		seats:    make(map[string]*seat),
		cooldown: time.Duration(cfg.CooldownSeconds) * time.Second,
		reg:      newRuntimeRegistry(),
	}
	if prev != nil && prev.reg != nil {
		rt.reg = prev.reg
	}
	rt.reg.mu.Lock()
	defer rt.reg.mu.Unlock()
	// A hard limit protects the physical server, so every route, model and
	// credential on it gets the strictest one configured anywhere for it.
	hard := hardLimits(cfg)
	for _, m := range cfg.Models {
		r := &Route{Name: m.Name, Defaults: m.Defaults, Overrides: m.Overrides, Fallbacks: m.Fallbacks, Pricing: m.Pricing, StrictCount: m.StrictTokenCount, Ceiling: int64(m.MaxOutputTokens), PromptMax: int64(m.MaxPromptTokens), ReqTokens: int64(m.RequestTokens), MediaTok: mediaTokensOf(m),
			BatchMax: batchMaxOf(cfg, m), StreamUsage: m.StreamUsage == nil || *m.StreamUsage, params: paramsKeyOf(m.Defaults, m.Overrides),
			Affinity: affinityMode(m.Affinity), AffSlack: defaultAffinitySlack, Canary: m.Canary, Shadow: m.Shadow}
		if m.AffinitySlack != nil {
			r.AffSlack = int64(*m.AffinitySlack)
		}
		if p, ok := strings.CutSuffix(m.Name, "*"); ok {
			r.wildcard, r.prefix = true, p
		}
		for _, bc := range m.Backends {
			id := deploymentID(bc, m.Name)
			b := rt.reg.backend(id, bc, effectiveModel(bc, m.Name))
			rt.all[id] = b
			o := poolKey(bc)
			rt.pools[o] = rt.reg.pool(o)
			st := rt.reg.seat(originOf(bc.URL), o)
			rt.seats[originOf(bc.URL)] = st
			bd := &binding{Backend: b, Model: bc.Model, disabled: bc.Disabled, priority: int64(bc.Priority), maxLoad: int64(bc.MaxLoad), hardMax: hard[o], seat: st, poolKey: o, capField: capFieldFor(m, bc), openAI: openAIHosted(bc.URL), lacks: bc.Unsupported, serves: bc.Endpoints, context: int64(bc.ContextTokens), engineOK: engineFieldsSet(bc.EngineFields), lenientFinish: bc.LenientFinish, stateName: bc.StateDomain, hosted: bc.HostedResources, provTools: bc.ProviderTools, authProbe: bc.AuthProbe, tokenizer: bc.Tokenizer, checkModel: bc.CheckModel == nil || *bc.CheckModel,
				metrics: metricsCfg{mode: "auto", url: defaultMetricsURL(bc.URL)}}
			if bc.Metrics == "off" {
				bd.metrics.mode = "off"
			}
			if bc.MetricsURL != "" {
				bd.metrics.url = bc.MetricsURL
			}
			r.Backends = append(r.Backends, bd)
		}
		// Metrics name backends by URL; two of one route on the same URL
		// (another key, model or account) get a short tag of their identity
		// (never the key itself) so their series stay apart.
		perURL := map[string]int{}
		for _, b := range r.Backends {
			perURL[safeURL(b.URL)]++
		}
		for _, b := range r.Backends {
			b.label = safeURL(b.URL)
			if perURL[b.label] > 1 {
				b.label += " #" + b.tag()[:min(6, len(b.tag()))]
			}
		}
		rt.routes = append(rt.routes, r)
		if r.wildcard {
			rt.wild = append(rt.wild, r)
		} else {
			rt.exact[r.Name] = r
		}
	}
	rt.hard = hard
	sort.SliceStable(rt.wild, func(i, j int) bool { return len(rt.wild[i].prefix) > len(rt.wild[j].prefix) })
	rt.reg.snaps = append(rt.reg.snaps, rt)
	return rt
}

// resolve finds the route for a requested model and returns the name to send
// upstream when the backend doesn't pin one.
func (rt *Router) resolve(model string) (*Route, string) {
	if r, ok := rt.exact[model]; ok {
		return r, model
	}
	for _, r := range rt.wild {
		if rest, ok := strings.CutPrefix(model, r.prefix); ok && rest != "" {
			return r, rest
		}
	}
	return nil, ""
}

// dispatchable reports whether attempt a (planned on an earlier snapshot)
// may still be sent under rt, the current one: its route still uses that
// deployment (the same Backend, kept across reloads by its identity) for
// that upstream model, and doesn't have it disabled. A drain applies to
// requests that are waiting or still uploading, not only to new ones.
func (rt *Router) dispatchable(a attempt) bool {
	for _, r := range rt.routes {
		if r.Name != a.route.Name {
			continue
		}
		for _, b := range r.Backends {
			if b.Backend == a.backend.Backend && b.Model == a.backend.Model {
				return !b.disabled
			}
		}
		return false
	}
	return false
}

// order returns the route's enabled backends in the order to try them:
//  1. available before cooling down or down (per the health checks),
//  2. its model there before known missing (modelOut: an answer said
//     model_not_found, or, with check_model, its server's list lacks it):
//     demoted, not excluded, so it still serves when nothing else can, and
//     the model lists (recheckMissing) or a success clear it,
//  3. under max_load / max_concurrent before full,
//  4. lower priority tier first,
//  5. least load (router in-flight plus the engine's own queue when fresh),
//     ties broken round-robin.
func (rt *Router) order(r *Route) []*binding {
	out, _ := rt.orderAff(r, 0)
	return out
}

// orderAff is order with affinity (affinity.go): with a key (aff, not 0) on
// a route that has it, the deployment the key prefers among the healthy ones
// in the best priority tier goes first when it isn't full and its load is
// within the route's slack of the least loaded. It reports "hit" when the
// preferred one leads, "spill" when it doesn't, "" when affinity didn't
// apply (off, no key, fewer than two deployments to choose from).
func (rt *Router) orderAff(r *Route, aff uint64) ([]*binding, string) {
	n := len(r.Backends)
	if n == 0 {
		return nil, ""
	}
	type cand struct {
		b           *binding
		unavailable bool
		missing     bool
		full        bool
		prio        int64
		load        int64
	}
	// Ties are rotated among the tied entries only (below): a disabled
	// entry, or one in another tier, would otherwise hand its turns to the
	// entry after it (before, the whole list was rotated
	// first, and with priorities 0,0,1,1 the first of the two best
	// deployments led 3 times in 4).
	enabled := make([]*binding, 0, n)
	for _, b := range r.Backends {
		if !b.disabled {
			enabled = append(enabled, b)
		}
	}
	m := len(enabled)
	if m == 0 {
		return nil, ""
	}
	turn := r.rr.Add(1)
	now := time.Now().UnixNano()
	cs := make([]cand, 0, m)
	for _, b := range enabled {
		e := b.eng.Load()
		queued := e.queued(now)
		load := b.inflight.Load() + queued
		full := (b.maxLoad > 0 && load >= b.maxLoad) || b.atHardMax() || b.busyAt(now)
		if lim := b.rampLimit(now); lim > 0 && b.inflight.Load() >= lim {
			full = true
		}
		// Ranked by the machine's load: requests for other models or keys on
		// the same server (or resource group) use the same GPU. max_load and
		// slow-start above stay this deployment's own.
		rank := load
		if p := b.pool(); p != nil {
			rank = p.inflight.Load() + queued
		}
		cs = append(cs, cand{b, b.coolingAt(now) || e.isDown(), b.modelOut(), full, b.priority, rank})
	}
	sort.SliceStable(cs, func(i, j int) bool {
		a, c := cs[i], cs[j]
		if a.unavailable != c.unavailable {
			return !a.unavailable
		}
		if a.missing != c.missing {
			return !a.missing
		}
		if a.full != c.full {
			return !a.full
		}
		if a.prio != c.prio {
			return a.prio < c.prio
		}
		return a.load < c.load
	})
	// Each run of equally ranked candidates takes turns leading it.
	for i := 0; i < len(cs); {
		j := i + 1
		for j < len(cs) && cs[j].unavailable == cs[i].unavailable && cs[j].missing == cs[i].missing &&
			cs[j].full == cs[i].full && cs[j].prio == cs[i].prio && cs[j].load == cs[i].load {
			j++
		}
		if k := int(turn % uint64(j-i)); k > 0 {
			run := cs[i:j]
			rotated := append(append(make([]cand, 0, len(run)), run[k:]...), run[:k]...)
			copy(run, rotated)
		}
		i = j
	}
	res := ""
	if aff != 0 && r.Affinity != affinityOff {
		// The healthy candidates of the best tier among them: the key's
		// preference is chosen there, whatever their load, so it stays put
		// while load moves and only spills when it must.
		tier, healthy := int64(0), 0
		for _, c := range cs {
			if !c.unavailable && !c.missing {
				if healthy == 0 || c.prio < tier {
					tier = c.prio
				}
				healthy++
			}
		}
		pref, best := -1, uint64(0)
		for i, c := range cs {
			if c.unavailable || c.missing || c.prio != tier {
				continue
			}
			if s := affinityScore(aff, c.b); pref < 0 || s > best {
				pref, best = i, s
			}
		}
		if healthy >= 2 && pref >= 0 {
			p, lead := cs[pref], cs[0]
			switch {
			case pref == 0:
				res = "hit"
			case !p.full && !lead.full && lead.prio == p.prio && p.load <= lead.load+r.AffSlack:
				copy(cs[1:pref+1], cs[:pref])
				cs[0] = p
				res = "hit"
			default:
				res = "spill"
			}
		}
	}
	out := make([]*binding, len(cs))
	for i, c := range cs {
		out[i] = c.b
	}
	return out, res
}

// errRegroupBusy: a reload would move a server to another concurrency pool
// (its resource_group changed) while it holds slots in its current one: the
// two pools would each allow max_concurrent, so the change waits until the
// old pool is idle.
var errRegroupBusy = errors.New("resource_group change waits for the server to be idle")

// hardLimits is each pool's hard max_concurrent in cfg (the lowest any of
// its backends sets; 0 = none).
func hardLimits(cfg *Config) map[string]int64 {
	hard := map[string]int64{}
	for _, m := range cfg.Models {
		for _, bc := range m.Backends {
			if o := poolKey(bc); bc.MaxConcurrent > 0 && (hard[o] == 0 || int64(bc.MaxConcurrent) < hard[o]) {
				hard[o] = int64(bc.MaxConcurrent)
			}
		}
	}
	return hard
}

// regroupBusy moves every server whose pool key changes in cfg to its new
// pool, or none of them: if any still holds a slot in its old pool, it
// reports that and nothing moves. The seats are what every snapshot takes
// slots through (a request pinned to an older snapshot, a server removed and
// added back), so once moved no snapshot can take a slot in the old pool.
// They're frozen while checked, so no slot is taken meanwhile.
func regroupBusy(prev *Router, cfg *Config) error {
	if prev == nil || prev.reg == nil {
		return nil
	}
	g := prev.reg
	g.mu.Lock()
	defer g.mu.Unlock()
	type move struct {
		st       *seat
		old      *pool
		origin   string
		from, to string
	}
	var moves []move
	seen := map[string]bool{}
	for _, m := range cfg.Models {
		for _, bc := range m.Backends {
			o, k := originOf(bc.URL), poolKey(bc)
			st := g.seats[o]
			if seen[o] || st == nil || st.key == k {
				continue
			}
			seen[o] = true
			moves = append(moves, move{st, st.cur.Swap(nil), o, st.key, k})
		}
	}
	var busy error
	for _, mv := range moves {
		if n := mv.old.inflight.Load(); n > 0 && busy == nil {
			busy = fmt.Errorf("%w: %s has %d requests in flight in pool %q (new: %q)", errRegroupBusy, safeURL(mv.origin), n, mv.from, mv.to)
		}
	}
	hard := hardLimits(cfg)
	for _, mv := range moves {
		if busy != nil {
			mv.st.cur.Store(mv.old)
		} else {
			// The new pool's limit is set before any seat leads to it: a
			// request pinned to an older snapshot (whose binding still has
			// the old hardMax) takes slots there only under the new limit.
			// publish sets the same value again.
			np := g.pool(mv.to)
			np.limit.Store(hard[mv.to] + 1)
			mv.st.key = mv.to
			mv.st.cur.Store(np)
		}
	}
	return busy
}

// defaultMaxBatchInputs is max_batch_inputs when no config sets it: the
// embeddings API's own limit on inputs.
const defaultMaxBatchInputs = 2048

// maxBatchInputsLimit bounds max_batch_inputs (under what the batch counters
// count before saturating: rawjson.ArrayLen's 1<<20).
const maxBatchInputsLimit = 1_000_000

// batchMaxOf is model m's max_batch_inputs: its own, else cfg's, else the
// default.
func batchMaxOf(cfg *Config, m ModelConfig) int64 {
	switch {
	case m.MaxBatchInputs != nil:
		return int64(*m.MaxBatchInputs)
	case cfg.MaxBatchInputs != nil:
		return int64(*cfg.MaxBatchInputs)
	}
	return defaultMaxBatchInputs
}

// defaultMediaTokens is what one image, audio clip or file counts as when a
// model doesn't set media_tokens.
const defaultMediaTokens = 1000

func mediaTokensOf(m ModelConfig) int64 {
	if m.MediaTokens == nil {
		return defaultMediaTokens
	}
	return *m.MediaTokens
}
