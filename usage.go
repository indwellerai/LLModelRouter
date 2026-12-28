package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// AttemptInfo is one upstream call of a request: where it went and how it
// ended.
type AttemptInfo struct {
	Backend string `json:"backend"`
	Outcome string `json:"outcome"`          // see attemptOutcome: ok, auth, rate_limited, gateway, transport, ...
	Status  int    `json:"status,omitempty"` // HTTP status (0: no answer)
	Ms      int64  `json:"ms"`
	Error   string `json:"error,omitempty"`
}

// Record is one proxied request, appended as a line to data/usage/usage-YYYY-MM.jsonl.
type Record struct {
	ID               string        `json:"id,omitempty"` // request ID (X-Request-Id)
	Time             time.Time     `json:"ts"`
	KeyID            string        `json:"key_id"`
	User             string        `json:"user"`
	Model            string        `json:"model"`
	Requested        string        `json:"requested,omitempty"` // the name asked for, when Model is the pinned prefix route that took it
	Route            string        `json:"route,omitempty"`     // the prefix route that served Model, when Model is a name discovered under it
	TraceID          string        `json:"trace_id,omitempty"`  // W3C trace ID (the client's traceparent, or one the router started)
	Backend          string        `json:"backend,omitempty"`
	Endpoint         string        `json:"endpoint"`
	Status           int           `json:"status"`
	Stream           bool          `json:"stream,omitempty"`
	PromptTokens     int64         `json:"prompt_tokens"`
	CompletionTokens int64         `json:"completion_tokens"`
	TotalTokens      int64         `json:"total_tokens"`
	LatencyMs        int64         `json:"latency_ms"`
	TTFTMs           int64         `json:"ttft_ms,omitempty"`          // first generated content (text, reasoning or a tool call) written to the client. Older records measured arrival at the router.
	UpstreamTTFTMs   int64         `json:"upstream_ttft_ms,omitempty"` // first generated content from the backend, before the credential guard
	AttemptTTFTMs    int64         `json:"attempt_ttft_ms,omitempty"`  // the same, from when the serving attempt was sent (upstream_ttft_ms is from arrival)
	FirstByteMs      int64         `json:"first_byte_ms,omitempty"`    // first streamed event of any kind (the old ttft_ms)
	QueueMs          int64         `json:"queue_ms,omitempty"`         // waited for a backend under max_concurrent
	Batch            bool          `json:"batch,omitempty"`            // a batch key's request: it waited after interactive work
	EndUser          string        `json:"end_user,omitempty"`         // the person behind a shared key: X-User, Open WebUI's user headers, or the body's "user"
	PrevToken        bool          `json:"prev_token,omitempty"`       // sent with the key's previous token, during a rotation's grace period
	Variant          string        `json:"variant,omitempty"`          // "canary": sent to the model's canary first (served_by says who answered); "shadow": a copy sent to a model's shadow
	ShadowOf         string        `json:"shadow_of,omitempty"`        // a shadow's original request (its rid)
	ShadowFor        string        `json:"shadow_for,omitempty"`       // the model a shadow copies
	BatchID          string        `json:"batch_id,omitempty"`         // a Batch API request's batch
	CustomID         string        `json:"custom_id,omitempty"`        // ... and its custom_id
	ReplayOf         string        `json:"replay_of,omitempty"`        // a replay's logged request (body id)
	Affinity         string        `json:"affinity,omitempty"`         // "hit": sent first to the deployment its affinity key prefers; "spill": that one was too busy
	Estimated        bool          `json:"estimated,omitempty"`        // tokens estimated: the stream ended before usage was reported
	Finish           string        `json:"finish,omitempty"`           // finish_reason of the (first) choice: stop, length, tool_calls, ...
	TokensUnknown    bool          `json:"tokens_unknown,omitempty"`   // the backend generated but no usage came back (e.g. upstream timeout)
	ChargedHold      bool          `json:"charged_hold,omitempty"`     // tokens unknown, so total_tokens is what the key's quota held (prompt estimate + output cap)
	MaxTokens        int64         `json:"max_tokens,omitempty"`       // output cap sent upstream (after model defaults/overrides); 0 = none
	Error            string        `json:"error,omitempty"`
	Fail             string        `json:"fail,omitempty"`              // what kind of failure Error is (failTimeout, ...), set where it happens. failClass reads older records.
	Applied          string        `json:"applied,omitempty"`           // model defaults/overrides that changed the request
	Attempts         int           `json:"attempts,omitempty"`          // upstream calls made (failover included)
	FailedMs         int64         `json:"failed_attempt_ms,omitempty"` // time spent on attempts that failed before the one that answered (work a backend may have done for nothing)
	Picked           string        `json:"picked,omitempty"`            // why the serving backend was chosen
	AttemptErrors    []string      `json:"attempt_errors,omitempty"`    // why earlier attempts failed (first 3)
	AttemptLog       []AttemptInfo `json:"attempt_log,omitempty"`       // every upstream call, in order
	UsageUnreadable  bool          `json:"usage_unreadable,omitempty"`  // the backend's usage or timings had fields of the wrong type (left out)
	ServedBy         string        `json:"served_by,omitempty"`         // fallback model that answered, if not the requested one
	Cost             float64       `json:"cost,omitempty"`              // USD, from the serving model's pricing
	CostPartial      bool          `json:"cost_partial,omitempty"`
	RequestedTokens  int64         `json:"requested_tokens,omitempty"` // a request refused for its size: about how many tokens it needed (prompt, plus the output cap for a context check); not used, nothing was sent
	UsageMismatch    bool          `json:"usage_mismatch,omitempty"`   // the backend's total wasn't its input plus output (the larger counted)
	Tx               string        `json:"tx,omitempty"`               // a priced request's ledger transaction (ledger.go)
	RID              string        `json:"rid,omitempty"`              // the router's own id for this record: ID is the client's X-Request-Id, which may repeat; history pages by time, ID and RID
	RequestCharged   bool          `json:"request_charged,omitempty"`  // total_tokens is the model's request_tokens (no usage reported)       // cost is a lower bound: a charged hold, or failed attempts that may have run
	BodyID           string        `json:"body_id,omitempty"`          // logged request/response, if the key logs bodies
	HeaderMs         int64         `json:"header_ms,omitempty"`        // sent to the serving backend until its response headers
	// SlotMs: the max_concurrent units held on the deployment that served
	// the request (Backend) times how long they were held, from taking them
	// to giving them back, in milliseconds (at least 1 per unit held): the
	// Costs page's busy time. Units held for attempts on
	// other deployments aren't in it; queueing, before the units were
	// taken, isn't either.
	SlotMs           int64  `json:"slot_ms,omitempty"`
	UpstreamID       string `json:"upstream_id,omitempty"`        // the serving backend's own request ID (x-request-id), for its support
	Masked           int    `json:"masked,omitempty"`             // backend keys removed from a stream where they were split across events
	MediaInputs      int    `json:"media_inputs,omitempty"`       // images, audio clips and files in the prompt, each estimated as the model's media_tokens (an allowance, not a measurement) where the prompt was estimated
	Tokenized        int    `json:"tokenized,omitempty"`          // prompts sent to a backend's tokenizer to be counted (tokenizer; at most one)
	TokenizeFailed   bool   `json:"tokenize_failed,omitempty"`    // a count failed (in earlier builds: the last count; the prompt was estimated)
	TokenizeFailures int    `json:"tokenize_failures,omitempty"`  // how many of the Tokenized counts failed
	TokenizeSkipped  bool   `json:"tokenize_skipped,omitempty"`   // a count was due but nothing was sent (gate busy, no time, budget, key or backend refused): estimated
	WithheldChars    int    `json:"withheld_chars,omitempty"`     // characters cut from a streamed answer's text because they were the start of the backend's key, held when they could be held no longer (the stream's end); the rest was sent
	MissingChoices   int    `json:"missing_choices,omitempty"`    // choices asked for (n) that a buffered answer didn't have
	NullFinish       bool   `json:"null_finish,omitempty"`        // a buffered choice's finish_reason was null: relayed, recorded partial
	MissingFinish    bool   `json:"missing_finish,omitempty"`     // a buffered choice had no finish_reason (or ""), from a backend without lenient_finish: relayed, recorded partial
	Uncounted        int    `json:"uncounted_attempts,omitempty"` // failed attempts that may have generated (and billed) work not in these totals
	UncountedTokens  int64  `json:"uncounted_tokens,omitempty"`   // what those attempts are charged against the key's token quotas: the hold (prompt estimate + output cap) each; not in total_tokens or cost
	// Advisor facts.
	CachedTokens       *int64 `json:"cached_tokens,omitempty"`       // prompt tokens served from the engine's prefix cache; nil = not reported
	ReasoningTokens    int64  `json:"reasoning_tokens,omitempty"`    // reported, or counted from streamed reasoning deltas
	ReasoningEstimated bool   `json:"reasoning_estimated,omitempty"` // reasoning_tokens were counted from deltas, not reported
	NoContent          bool   `json:"no_content,omitempty"`          // finished with no visible text and no tool calls
	ToolText           bool   `json:"tool_text,omitempty"`           // raw tool-call markup in the visible text (server didn't parse it)
	Tools              bool   `json:"tools,omitempty"`               // request offered tools
	ToolRequired       bool   `json:"tool_required,omitempty"`       // tool_choice required or a named function
	ReqHash            string `json:"req_hash,omitempty"`            // hash of the prompt/messages, to spot identical retries
	Greedy             bool   `json:"greedy,omitempty"`              // client sent temperature 0

	abort bool // the answer was cut off after its headers went out: abort the connection (not stored)
	// outputUnknown, inputUnknown: the backend's usage had that count but it
	// couldn't be read; the other counts are its, this one is estimated (not stored)
	outputUnknown, inputUnknown bool
	// base64Embed: an embeddings request asked for encoding_format "base64",
	// so a vector may come back as a string (answerShape).
	base64Embed bool
	// embedInputs: how many inputs an embeddings request sent (0: can't
	// tell); its answer must hold as many results (answerShape).
	embedInputs int
	// want: what else the request says its answer must hold (moderation
	// inputs, rerank documents and top_n, score pairs, embedding
	// dimensions; answerShapeWant; not stored).
	want answerWant
	// wantChoices: how many choices the request asked for (n, per prompt of
	// a completions batch); a buffered answer is checked against it.
	wantChoices int
	// echoChars: the prompt characters a legacy completions answer repeats
	// (echo: true; once per choice): input, not output, when output has to
	// be estimated.
	echoChars int64
	// stateDomain: the serving backend's upstream state domain (see
	// stateOwners), for recording the stored state an answer creates.
	stateDomain string
	// convTurn: this attempt's turn on a conversation (stateOwners.beginTurn).
	convTurn turnRef
	// backendLabel: the serving backend's name in metrics (binding.label).
	backendLabel  string
	choices       int    // choices the request asked for (n), for the stream observer (not stored)
	inband        string // kind of error the stream reported in-band (errServer, ...), for the backend's health (not stored)
	jsonOut       bool   // the request asked for JSON output: dropping any of its text breaks it (not stored)
	counts        bool   // its work counts against token quotas (countsWork): an answer lost on the way is charged (not stored)
	results       int    // images a buffered answer delivered (0: not counted), what request_tokens charges (not stored)
	knownTotal    int64  // a total reported without its split: what estimates of the parts can't go under (not stored)
	imageUsages   int    // image stream events that carried usage (more than one: the total is uncertain; not stored)
	textOut       bool   // a transcription or translation asked for text, srt or vtt, not JSON (not stored)
	rawErrors     bool   // the admin playground: a backend's error text reaches it as sent, addresses included (not stored)
	wantSSE       bool   // a media request asked for events (speech stream_format "sse", stream: true): relay checks the answer's representation (not stored)
	errMode       string // error_detail for transport errors met while relaying (upstreamErr; not stored)
	lenientFinish bool   // the serving backend's lenient_finish: a missing finish_reason isn't partial (not stored)
	reqSum        uint64 // the request's unkeyed fingerprint (recFacts); finish stores it keyed as ReqHash (not stored)
	hasReqSum     bool
}

type Agg struct {
	Requests         int64 `json:"requests"`
	Errors           int64 `json:"errors"`
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
	// UncountedTokens: what failed attempts that may have run were charged
	// against key quotas (Record.UncountedTokens), not in total_tokens: total
	// plus this is what the quotas counted.
	UncountedTokens int64   `json:"uncounted_tokens,omitempty"`
	Cost            float64 `json:"cost"`
	// CostPartial: requests whose cost is incomplete (Record.CostPartial:
	// priced work without a usage split, or attempts that may have run): Cost
	// is then a lower bound.
	CostPartial int64 `json:"cost_partial,omitempty"`
}

// srvAgg is one day's totals on one server for one model: what the Costs
// page needs (an earlier build kept a whole Agg, and busy time in every
// Agg, which nothing else reads). Error and quota counts stay in the per-key
// totals (Agg).
type srvAgg struct {
	Requests         int64   `json:"requests"`
	PromptTokens     int64   `json:"prompt_tokens"`     // with CompletionTokens: the cloud equivalent
	CompletionTokens int64   `json:"completion_tokens"` //
	TotalTokens      int64   `json:"total_tokens"`
	Cost             float64 `json:"cost,omitempty"` // a priced model's charges (a cloud API: on no machine); omitted for self-hosted rows
	// CostPartial: requests whose cost is incomplete (Record.CostPartial):
	// Cost is then a lower bound, and so is any spend or saving built on it.
	CostPartial int64 `json:"cost_partial,omitempty"`
	// BusyMs: the time backends spent answering these requests (latency
	// less queueing and failed attempts), summed over requests running at
	// once: slot-milliseconds.
	BusyMs int64 `json:"busy_ms,omitempty"`
}

func (a *srvAgg) addRecord(r *Record) {
	a.Requests++
	a.PromptTokens += r.PromptTokens
	a.CompletionTokens += r.CompletionTokens
	a.TotalTokens += r.TotalTokens
	a.Cost += r.Cost
	if r.CostPartial {
		a.CostPartial++
	}
	a.BusyMs = satAdd(a.BusyMs, r.busyMs())
}

func (a *srvAgg) merge(b *srvAgg) {
	a.Requests += b.Requests
	a.PromptTokens += b.PromptTokens
	a.CompletionTokens += b.CompletionTokens
	a.TotalTokens += b.TotalTokens
	a.Cost += b.Cost
	a.CostPartial = satAdd(a.CostPartial, max(b.CostPartial, 0))
	a.BusyMs = satAdd(a.BusyMs, max(b.BusyMs, 0))
}

// busyMs is the slot time r took on the deployment that served it: SlotMs,
// measured. A record from before has none, so it is estimated
// as before: 0 unless a backend started answering it, else its latency less
// queueing and failed attempts, at least HeaderMs (one slot, whatever the
// request held; time before its slot was taken counted too: the principal audit's M9).
func (r *Record) busyMs() int64 {
	if r.SlotMs > 0 {
		return r.SlotMs
	}
	if r.Backend == "" || r.HeaderMs <= 0 {
		return 0
	}
	return max(r.HeaderMs, r.LatencyMs-max(r.QueueMs, 0)-max(r.FailedMs, 0))
}

func (a *Agg) addRecord(r *Record) {
	a.Requests++
	if r.incomplete() {
		a.Errors++
	}
	a.PromptTokens += r.PromptTokens
	a.CompletionTokens += r.CompletionTokens
	a.TotalTokens += r.TotalTokens
	a.UncountedTokens = satAdd(a.UncountedTokens, max(r.UncountedTokens, 0))
	a.Cost += r.Cost
	if r.CostPartial {
		a.CostPartial++
	}
}

func (a *Agg) merge(b *Agg) {
	a.Requests += b.Requests
	a.Errors += b.Errors
	a.PromptTokens += b.PromptTokens
	a.CompletionTokens += b.CompletionTokens
	a.TotalTokens += b.TotalTokens
	a.UncountedTokens = satAdd(a.UncountedTokens, b.UncountedTokens)
	a.Cost += b.Cost
	a.CostPartial = satAdd(a.CostPartial, max(b.CostPartial, 0))
}

// aggKey is one day's totals bucket: the key's name (User), the model and
// the person behind a shared key (EndUser, "" when not sent).
type aggKey struct{ Day, User, Model, EndUser string }

// srvKey is one day's totals for one server (the serving backend's origin)
// and the model that answered there, for the Costs page.
type srvKey struct{ Day, Origin, Model string }

// srvKeyOf is r's server bucket; ok is false for a record no backend served.
func srvKeyOf(r *Record) (srvKey, bool) {
	o := originOf(r.Backend)
	if o == "" {
		return srvKey{}, false
	}
	m := r.ServedBy
	if m == "" {
		m = r.Model
	}
	return srvKey{dayOf(r.Time), o, m}, true
}

// maxEndUsersPerKeyDay bounds the people one key's records are told apart
// by in a day: a key sending a new "user" with every request would otherwise
// grow the totals without end. Past it they count as otherEndUsers.
const (
	maxEndUsersPerKeyDay = 100
	otherEndUsers        = "(other)"
)

const recentSize = 200

// keyRecentSize is how many of its latest records each key keeps for GET /v1/me.
const keyRecentSize = 25

// keyRing is one key's latest records: O(1) per record, so replaying a
// month at startup costs nothing extra.
type keyRing struct {
	recs []Record
	n    int
}

func (k *keyRing) push(r Record) {
	if len(k.recs) < keyRecentSize {
		k.recs = append(k.recs, r)
	} else {
		k.recs[k.n%keyRecentSize] = r
	}
	k.n++
}

// pruneBefore drops the records from before day (YYYY-MM-DD, local) and
// reports whether none are left.
func (k *keyRing) pruneBefore(day string) bool {
	all := k.newest()
	kept := slices.DeleteFunc(slices.Clone(all), func(r Record) bool { return dayOf(r.Time) < day })
	if len(kept) == len(all) {
		return len(kept) == 0
	}
	*k = keyRing{}
	for i := len(kept) - 1; i >= 0; i-- { // oldest first, as they were pushed
		k.push(kept[i])
	}
	return len(kept) == 0
}

// newest returns the records newest first.
func (k *keyRing) newest() []Record {
	out := make([]Record, len(k.recs))
	for i := range out {
		out[i] = k.recs[(k.n-1-i)%len(k.recs)]
	}
	return out
}

// Usage keeps daily per-user/per-model totals in memory (rebuilt from the
// JSONL files at startup) and writes records to disk on a background goroutine.
//
// Usage is best-effort telemetry with visible failures, not a ledger: the
// in-memory totals (and quotas) count a record at once; writing it to disk
// goes through a queue that never makes a request wait. Drops and write errors are
// counted and shown on /admin/status and by the Advisor.
type Usage struct {
	dir     string
	ch      chan Record
	done    chan struct{}
	flushCh chan chan error // flush requests for the writer
	durCh   chan durableReq // records written and synced before they are acknowledged (writeDurable)

	chMu   sync.RWMutex // Record sends under RLock; Close closes ch under Lock
	closed bool

	dropped  atomic.Int64
	lastDrop atomic.Int64 // when a record was last dropped (unix ns)
	sinkDown atomic.Bool  // the usage file failed a write and hasn't taken one since (losing)
	// replaySkipped: rows of each usage file (by name) the start couldn't
	// read (oversized, or not JSON: a torn write, damage): their usage isn't
	// in the totals, or in any key's quota (reported in
	// /admin/status, a metric and the Advisor; before, only logged). Set
	// while opening, read-only after.
	replaySkipped map[string]int64
	writeErrs     atomic.Int64
	lastErr       atomic.Pointer[string]

	mu       sync.RWMutex
	days     map[aggKey]*Agg
	lastUsed map[string]time.Time        // key ID -> last request
	keyDays  map[string]map[string]int64 // key ID -> day -> total tokens (for quotas)
	keyAggs  map[string]map[string]*Agg  // key ID -> day -> totals (the Keys page; by ID, so renames keep history)
	srvDays  map[srvKey]*srvAgg          // day, server and model -> totals (the Costs page)
	recent   [recentSize]Record
	rn       int
	// keyRecent is each key's last keyRecentSize records, oldest first, for
	// its holder's own page (GET /v1/me).
	keyRecent map[string]*keyRing
	// euSeen is the end users each key's day has been told apart by
	// (day + "\x00" + key name), for maxEndUsersPerKeyDay.
	euSeen  map[string]map[string]struct{}
	window  recordRing                     // the last windowSpan of records, for the advisor
	rates   map[string]map[string]*rateDay // model -> day -> decode-speed samples (baseline.go)
	largest map[string]map[string]int64    // model -> day -> largest prompt+answer (baseline.go)

	// syncedTx: priced records that took the usual way (the ledger
	// couldn't take their settlement) and are synced to disk now: their
	// holds can go at the ledger's next checkpoint (takeSynced).
	syncMu   sync.Mutex
	syncedTx map[string]bool
}

const windowSpan = 24 * time.Hour

// usageQueue is how many records can wait for the disk writer.
const usageQueue = 16384

// usageMemoryMonths is how many months of usage totals are kept in memory.
const usageMemoryMonths = 13

// pruneBefore drops in-memory daily totals older than day (YYYY-MM-DD), so a
// router that runs for years doesn't keep every day it has seen.
func (u *Usage) pruneBefore(day string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for k := range u.days {
		if k.Day < day {
			delete(u.days, k)
		}
	}
	for k := range u.euSeen {
		if d, _, _ := strings.Cut(k, "\x00"); d < day {
			delete(u.euSeen, k)
		}
	}
	for id, kd := range u.keyDays {
		for d := range kd {
			if d < day {
				delete(kd, d)
			}
		}
		if len(kd) == 0 {
			delete(u.keyDays, id)
		}
	}
	for id, t := range u.lastUsed {
		if dayOf(t) < day {
			delete(u.lastUsed, id) // nothing of it is in memory any more either
		}
	}
	// Each key's recent records age out with its totals: the
	// rings of keys deleted or unused that long were kept for the life of
	// the process, 25 full records each (principal audit, M11).
	for id, kr := range u.keyRecent {
		if kr.pruneBefore(day) {
			delete(u.keyRecent, id)
		}
	}
	// The Advisor's baselines only look back baselineDays: drop older days,
	// and models that have none left (renamed, removed, made-up names).
	bcut := dayOf(time.Now().AddDate(0, 0, -baselineDays))
	for m, days := range u.largest {
		for d := range days {
			if d < bcut {
				delete(days, d)
			}
		}
		if len(days) == 0 {
			delete(u.largest, m)
		}
	}
	for m, days := range u.rates {
		for d := range days {
			if d < bcut {
				delete(days, d)
			}
		}
		if len(days) == 0 {
			delete(u.rates, m)
		}
	}
	for id, ka := range u.keyAggs {
		for d := range ka {
			if d < day {
				delete(ka, d)
			}
		}
		if len(ka) == 0 {
			delete(u.keyAggs, id)
		}
	}
	for k := range u.srvDays {
		if k.Day < day {
			delete(u.srvDays, k)
		}
	}
}

// maxWindow caps the advisor's in-memory window (a var for tests): at ~1 KB a
// record that's ~200 MB at most, reached only above ~2 requests/second.
var maxWindow = 200_000

// maxRecordBytes bounds one usage line, both written and read back (records
// are ~1 KB; anything near this is malformed).
const maxRecordBytes = 4 << 20

func openUsage(dir string) (*Usage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// The directory's name, and the names of month files in it, are made
	// durable at every start, not only when created: a sync that failed
	// last time (a start that then stopped) isn't skipped forever.
	for _, d := range []string{filepath.Dir(dir), dir} {
		if err := syncDirDurable(d); err != nil {
			return nil, err
		}
	}
	u := &Usage{dir: dir, ch: make(chan Record, usageQueue), done: make(chan struct{}), flushCh: make(chan chan error), durCh: make(chan durableReq), days: make(map[aggKey]*Agg), lastUsed: make(map[string]time.Time), keyDays: make(map[string]map[string]int64)}
	files, err := datedFiles(dir, "usage-", "2006-01")
	if err != nil {
		return nil, fmt.Errorf("usage: listing %s: %w", dir, err)
	}
	// Only recent months are replayed into memory: older totals aren't shown
	// anywhere (the longest dashboard range is 90 days, quotas are monthly),
	// and replaying years of history would slow every start and grow memory
	// forever. Older files stay on disk, searchable through /admin/requests.
	first := "usage-" + addMonths(time.Now().UTC(), -(usageMemoryMonths-1)).Format("2006-01") + ".jsonl"
	for _, f := range files {
		if filepath.Base(f) < first {
			continue
		}
		if err := u.loadMonth(f, time.Now()); err != nil {
			return nil, err
		}
	}
	go u.writer()
	return u, nil
}

func (u *Usage) loadFile(path string) error {
	return u.loadFileWith(path, u.add)
}

// loadFileWith replays a usage file through add.
func (u *Usage) loadFileWith(path string, add func(*Record)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	bad := 0
	// A priced record is written once per transaction, but a retry after a
	// sync that failed (or answered late) can append it again: counted once.
	// A record is filed by its start, so both copies are in this file, and
	// written minutes apart at most: the last maxWrittenTx transactions are
	// all it takes to remember (not a whole month's).
	seenTx := newTxWindow(maxWrittenTx)
	skipped, err := eachLine(f, maxRecordBytes, func(line []byte) {
		var r Record
		if json.Unmarshal(line, &r) == nil {
			if r.Tx != "" && !seenTx.add(r.Tx) {
				return
			}
			add(&r)
		} else {
			bad++
		}
	})
	if skipped+bad > 0 {
		log.Printf("usage: %s: skipped %d oversized and %d unreadable records: their usage isn't counted in totals or quotas", filepath.Base(path), skipped, bad)
		if u.replaySkipped == nil {
			u.replaySkipped = map[string]int64{}
		}
		u.replaySkipped[filepath.Base(path)] += int64(skipped + bad)
	}
	return err
}

func (u *Usage) add(r *Record) {
	u.addTotals(r)
	u.addRecent(r)
}

// addRecent feeds the parts of usage that only look back days, not months:
// decode-speed baselines, the recent list and the Advisor window.
func (u *Usage) addRecent(r *Record) {
	u.addRate(r)
	u.recent[u.rn%recentSize] = *r
	u.rn++
	if r.KeyID != "" {
		if u.keyRecent == nil {
			u.keyRecent = map[string]*keyRing{}
		}
		kr := u.keyRecent[r.KeyID]
		if kr == nil {
			kr = &keyRing{}
			u.keyRecent[r.KeyID] = kr
		}
		kr.push(*r)
	}
	if cut := time.Now().Add(-windowSpan); r.Time.After(cut) {
		u.window.push(*r, cut)
	}
}

// addTotals counts a record in the long-lived totals: per day, user and
// model; per key (quotas, the Keys page); last use. A past month's totals
// can come from its summary file instead (usagesum.go).
func (u *Usage) addTotals(r *Record) {
	k := aggKey{dayOf(r.Time), r.User, r.Model, u.endUserBucket(dayOf(r.Time), r.User, r.EndUser)}
	a := u.days[k]
	if a == nil {
		a = &Agg{}
		u.days[k] = a
	}
	a.addRecord(r)
	if sk, ok := srvKeyOf(r); ok {
		if u.srvDays == nil {
			u.srvDays = map[srvKey]*srvAgg{}
		}
		sa := u.srvDays[sk]
		if sa == nil {
			sa = &srvAgg{}
			u.srvDays[sk] = sa
		}
		sa.addRecord(r)
	}
	if r.KeyID != "" {
		if r.Time.After(u.lastUsed[r.KeyID]) {
			u.lastUsed[r.KeyID] = r.Time
		}
		if n := satAdd(max(r.TotalTokens, 0), max(r.UncountedTokens, 0)); n > 0 {
			kd := u.keyDays[r.KeyID]
			if kd == nil {
				kd = map[string]int64{}
				u.keyDays[r.KeyID] = kd
			}
			kd[k.Day] = satAdd(max(kd[k.Day], 0), n) // never past the top and around to negative: that would reopen the quota
		}
		if u.keyAggs == nil {
			u.keyAggs = map[string]map[string]*Agg{}
		}
		ka := u.keyAggs[r.KeyID]
		if ka == nil {
			ka = map[string]*Agg{}
			u.keyAggs[r.KeyID] = ka
		}
		if ka[k.Day] == nil {
			ka[k.Day] = &Agg{}
		}
		ka[k.Day].addRecord(r)
	}
}

// recordRing is the advisor window: records in chunks, so dropping old ones
// never copies the rest (a flat slice meant copying ~200k records, tens of
// ms, under the usage lock that every request takes). It keeps the last
// windowSpan, and on a busy router at most about maxWindow records (the
// advisor's rules work on shares and rates, so a recent sample is enough).
type recordRing struct {
	chunks [][]Record
	n      int
	// capped is the newest record dropped to stay under maxWindow, not for
	// its age: while it is inside windowSpan, the window covers less than
	// windowSpan (windowCoverage).
	capped time.Time
	// newest is each chunk's newest record time. Records are added as
	// requests finish but carry their start: a chunk's last record isn't
	// always its newest, and a slow one must not expire the chunk's recent
	// ones with it.
	newest []time.Time
}

func ringChunk() int { return min(4096, max(1, maxWindow/8)) }

func (q *recordRing) push(r Record, cut time.Time) {
	size := ringChunk()
	if len(q.chunks) == 0 || len(q.chunks[len(q.chunks)-1]) == cap(q.chunks[len(q.chunks)-1]) {
		q.chunks = append(q.chunks, make([]Record, 0, size))
		q.newest = append(q.newest, time.Time{})
	}
	last := len(q.chunks) - 1
	q.chunks[last] = append(q.chunks[last], r)
	if r.Time.After(q.newest[last]) {
		q.newest[last] = r.Time
	}
	q.n++
	// Drop whole chunks that are entirely too old (by their newest record),
	// or beyond the cap.
	for len(q.chunks) > 1 {
		first, newest := q.chunks[0], q.newest[0]
		if newest.After(cut) && q.n-len(first) < maxWindow {
			break
		}
		if newest.After(cut) && newest.After(q.capped) {
			q.capped = newest // dropped for the cap, still in windowSpan
		}
		q.chunks[0] = nil
		q.chunks, q.newest = q.chunks[1:], q.newest[1:]
		q.n -= len(first)
	}
}

func (q *recordRing) each(fn func(*Record)) {
	for _, c := range q.chunks {
		for i := range c {
			fn(&c[i])
		}
	}
}

// Window returns the records of the last 24 hours (roughly oldest first).
//
// The copy (up to maxWindow records, ~100 MB when full) is made outside
// u.mu, so requests finishing meanwhile (Record) don't wait for it: under
// the lock only the chunks' slice headers are taken. That is safe because a
// chunk is append-only, its records never written again once added, and a
// dropped chunk is only unlinked: what the headers cover stays as it was.
func (u *Usage) Window() []advRec {
	u.mu.RLock()
	chunks := make([][]Record, len(u.window.chunks))
	copy(chunks, u.window.chunks) // headers: each fixed at its current length
	n := u.window.n
	u.mu.RUnlock()
	cut := time.Now().Add(-windowSpan)
	out := make([]advRec, 0, n)
	for _, c := range chunks {
		for i := range c {
			if c[i].Time.After(cut) {
				out = append(out, project(&c[i])) // only what the advisor reads (see advRec)
			}
		}
	}
	return out
}

// windowCoverage is what the advisor window actually covers.
type windowCoverage struct {
	From      time.Time `json:"from"`      // its oldest record (zero when empty)
	Hours     float64   `json:"hours"`     // from From (or the full span) to now
	Records   int       `json:"records"`   // records in it
	Truncated bool      `json:"truncated"` // records younger than windowSpan were dropped to stay under maxWindow
}

// WindowCoverage reports the span the advisor window covers at now: the
// full windowSpan, or, on a router busy enough to fill maxWindow, less.
func (u *Usage) WindowCoverage(now time.Time) windowCoverage {
	u.mu.RLock()
	defer u.mu.RUnlock()
	cut := now.Add(-windowSpan)
	c := windowCoverage{Hours: windowSpan.Hours(), Truncated: u.window.capped.After(cut)}
	u.window.each(func(r *Record) {
		if r.Time.After(cut) {
			if c.Records == 0 || r.Time.Before(c.From) {
				c.From = r.Time
			}
			c.Records++
		}
	})
	if c.Truncated && !c.From.IsZero() {
		c.Hours = now.Sub(c.From).Hours()
	}
	return c
}

// span is how the advisor's request-based rules name the window: "in 24h",
// or what a truncated window really covers.
func (c windowCoverage) span() string {
	if !c.Truncated {
		return "in 24h"
	}
	if c.Hours < 1 {
		return fmt.Sprintf("in the last %d min", max(1, int(c.Hours*60)))
	}
	return fmt.Sprintf("in the last %.1f h", c.Hours)
}

func (u *Usage) Record(r Record) {
	if r.RID == "" {
		r.RID = randHex(8)
	}
	boundRecord(&r)
	u.mu.Lock()
	u.add(&r)
	u.mu.Unlock()
	u.enqueue(r)
}

// enqueue queues a record (already counted in memory) for the disk.
func (u *Usage) enqueue(r Record) {
	u.chMu.RLock()
	defer u.chMu.RUnlock()
	if u.closed {
		u.drop("usage store closed (shutdown)")
		return
	}
	// Never wait: Record runs at the end of a request, before its response is
	// complete (the final chunk of a stream goes out when the handler returns),
	// so a stalled disk must not delay clients. The queue holds thousands of
	// records; if it's full the disk has stopped keeping up, and the drop is
	// counted and reported (storage health, Advisor).
	select {
	case u.ch <- r:
	default:
		u.drop("write queue full (disk too slow?)")
	}
}

// boundRecord caps the record's strings that come from a backend or a
// client before it's kept: the recent window holds up to maxWindow records
// for days, and a request's buffers are released long before, so a 1 MB
// finish_reason would otherwise outlive its budget (max_buffered_mb) a
// thousand times over. A finish reason longer than any real one is replaced.
func boundRecord(r *Record) {
	if len(r.Finish) > maxFinishLen {
		r.Finish = "<oversized>"
	}
	r.Error = clampUTF8(r.Error, 2048)
	if !failClasses[r.Fail] || (r.Error == "" && r.Fail != failPartial) {
		r.Fail = "" // a class only goes with an error (or a partial answer)
	}
	r.UpstreamID = clampUTF8(r.UpstreamID, 128)
	r.Requested = clampUTF8(r.Requested, 256)
	r.Route = clampUTF8(r.Route, 256)
	r.ServedBy = clampUTF8(r.ServedBy, 256)
	r.Applied = clampUTF8(r.Applied, 1024)
	r.Picked = clampUTF8(r.Picked, 256)
	r.TraceID = clampUTF8(r.TraceID, 64)
	r.EndUser = clampUTF8(r.EndUser, maxEndUser) // as cleanEndUser bounds it; a replayed record too
	if len(r.AttemptErrors) > 3 {
		r.AttemptErrors = r.AttemptErrors[:3]
	}
	errs := make([]string, len(r.AttemptErrors)) // its own slice: the request's may be shared
	for i, e := range r.AttemptErrors {
		errs[i] = strings.Clone(clampUTF8(e, 256))
	}
	if len(errs) == 0 {
		errs = nil
	}
	r.AttemptErrors = errs
	// Every kept string gets its own bytes: a short value cut from a large
	// buffer (a trimmed form field, a header, a slice of an answer) would
	// otherwise keep that buffer alive as long as the record, outside every
	// byte budget.
	// EndUser too: a 128-byte label cut from a long header or
	// "user" value kept all of it alive (principal audit, H6).
	for _, f := range []*string{&r.ID, &r.KeyID, &r.User, &r.Model, &r.Requested, &r.Route, &r.TraceID, &r.Backend,
		&r.Endpoint, &r.Finish, &r.Error, &r.Applied, &r.Picked, &r.ServedBy, &r.BodyID, &r.UpstreamID, &r.ReqHash, &r.EndUser} {
		*f = strings.Clone(*f)
	}
}

// maxFinishLen bounds a finish reason ("stop", "tool_calls",
// "content_filter": short names).
const maxFinishLen = 64

// clampUTF8 cuts s to at most n bytes, on a character boundary, marked "…".
func clampUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n - len("…")
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

// usageLossWindow is how long after a dropped record usage counts as being
// lost (a var for tests).
var usageLossWindow = 30 * time.Second

// losing reports whether usage records are being lost now: the usage file
// isn't writable, or a record was dropped in the last usageLossWindow (the
// queue is full: the disk has stopped keeping up). What is lost comes off no
// quota after a restart, so models that cost money aren't served meanwhile
// (plan).
// replaySkippedCopy is the unreadable rows per usage file the start found.
func (u *Usage) replaySkippedCopy() map[string]int64 {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return maps.Clone(u.replaySkipped)
}

func (u *Usage) losing() bool {
	if u == nil {
		return false
	}
	return u.sinkDown.Load() || time.Now().UnixNano()-u.lastDrop.Load() < int64(usageLossWindow)
}

func (u *Usage) drop(why string) {
	u.lastDrop.Store(time.Now().UnixNano())
	if u.dropped.Add(1) == 1 || u.dropped.Load()%1000 == 0 {
		log.Printf("usage: dropping records: %s (%d so far)", why, u.dropped.Load())
	}
}

func (u *Usage) writeFailed(err error) {
	u.writeErrs.Add(1)
	msg := err.Error()
	u.lastErr.Store(&msg)
	log.Printf("usage: write failed: %v", err)
}

// storageHealth is what /admin/status and the Advisor report about persistence.
type storageHealth struct {
	Dropped            int64        `json:"dropped"`
	WriteErrors        int64        `json:"write_errors"`
	LastError          string       `json:"last_error,omitempty"`
	BodyDropped        int64        `json:"body_log_dropped"`               // request-log entries lost
	OutagesDropped     int64        `json:"outages_dropped,omitempty"`      // outage records the disk didn't keep up with
	OutagesWriteErrors int64        `json:"outages_write_errors,omitempty"` // outage writes that failed
	KeysMissing        bool         `json:"keys_missing,omitempty"`         // keys.json is gone while keys are loaded
	ConfigUnreadable   bool         `json:"config_unreadable,omitempty"`    // config.json can't be found or read; the running config stays
	KeysPollAgeSecs    float64      `json:"keys_poll_age_secs,omitempty"`   // since keys.json was last checked (every 2s): a large value means revocations by file or CLI aren't picked up
	OwnersErrors       int64        `json:"state_owners_errors,omitempty"`  // data/state-owners.json unreadable at start, or failed saves
	TurnJournalQueued  int          `json:"turn_journal_queued,omitempty"`  // conversation turns waiting for data/state-owners.turns
	DirSyncErrors      int64        `json:"dir_sync_errors,omitempty"`      // a file was replaced but its directory couldn't be synced (may not survive a power loss)
	DirSyncsOwed       int64        `json:"dir_syncs_owed,omitempty"`       // directories still waiting for a sync that works: their recent changes could be undone by a power loss
	HistoryErrors      int64        `json:"history_errors,omitempty"`       // old config-history versions that couldn't be pruned (they keep old credentials)
	Ledger             ledgerHealth `json:"ledger"`                         // priced holds (ledger.go)
	// ReplaySkipped: rows per usage file the last start couldn't read; their
	// usage isn't in totals or quotas.
	ReplaySkipped map[string]int64 `json:"replay_skipped,omitempty"`
	// SnoozesError: data/insights.json (the Advisor's snoozes) couldn't be read
	// at start; snoozed advice shows again.
	SnoozesError string `json:"advisor_snoozes_error,omitempty"`
}

func (u *Usage) health() storageHealth {
	h := storageHealth{Dropped: u.dropped.Load(), WriteErrors: u.writeErrs.Load(), ReplaySkipped: u.replaySkipped}
	if e := u.lastErr.Load(); e != nil {
		h.LastError = *e
	}
	return h
}

// usageRetry is how long the writer waits before reopening the usage file
// after a write error (a var for tests).
var usageRetry = 5 * time.Second

// openUsageFile opens a monthly usage file for appending. If the file ends in
// a partial line (a write cut off by a crash or a full disk), a newline is
// added first so the next record starts on its own line. A var for tests.
var openUsageFile = func(path string) (io.WriteCloser, error) {
	f, _, err := openAppendDurable(path) // a new month's file survives a power cut with its records
	if err != nil {
		return nil, err
	}
	return f, nil
}

// usageSink is the writer goroutine's open file. After a write error the file
// is closed (a bufio.Writer stays failed forever once it has seen an error)
// and reopened on a later record, so a full disk that recovers doesn't stop
// usage logging until the next restart.
type usageSink struct {
	wc      io.WriteCloser
	w       *bufio.Writer
	month   string
	retryAt time.Time
	broken  bool
	txSet   map[string]bool // priced transactions appended (writeSynced: a retry doesn't append twice)
	txOrder []string
}

func (s *usageSink) fail(u *Usage, err error) {
	u.writeFailed(err)
	u.sinkDown.Store(true)
	if s.wc != nil {
		s.wc.Close()
	}
	s.wc, s.w, s.broken = nil, nil, true
	s.retryAt = time.Now().Add(usageRetry)
}

// open opens month's usage file for appending. After a failure it is also
// synced first, so a reopen that clears sinkDown has reached the disk: the
// writer retries it on its own (recover), with no record needed.
func (s *usageSink) open(u *Usage, month string) error {
	wc, err := openUsageFile(filepath.Join(u.dir, "usage-"+month+".jsonl"))
	if err == nil && s.broken {
		if f, ok := wc.(interface{ Sync() error }); ok {
			if err = f.Sync(); err != nil {
				wc.Close()
			}
		}
	}
	if err != nil {
		s.fail(u, err)
		return err
	}
	if s.broken {
		log.Printf("usage: writing again after an error")
		u.lastErr.Store(nil)
		s.broken = false
	}
	u.sinkDown.Store(false)
	s.wc, s.w, s.month = wc, bufio.NewWriter(wc), month
	return nil
}

// recover reopens a sink that failed once its retry time is due: readiness
// (losing) mustn't wait for a record that only traffic would bring.
func (s *usageSink) recover(u *Usage) {
	if !s.broken || s.wc != nil || time.Now().Before(s.retryAt) {
		return
	}
	s.open(u, time.Now().Format("2006-01"))
}

func (s *usageSink) flush(u *Usage) error {
	if s.w == nil {
		return nil
	}
	if err := s.w.Flush(); err != nil {
		s.fail(u, err)
		return err
	}
	u.sinkDown.Store(false) // records reach the file again
	return nil
}

// sync flushes the buffer and syncs the file to disk (a file that can't be
// synced, such as a test's, is only flushed).
func (s *usageSink) sync(u *Usage) error {
	if err := s.flush(u); err != nil {
		return err
	}
	if f, ok := s.wc.(interface{ Sync() error }); ok && s.wc != nil {
		if err := f.Sync(); err != nil {
			s.fail(u, err)
			return err
		}
	}
	return nil
}

func (s *usageSink) close(u *Usage) {
	if s.wc == nil {
		return
	}
	if s.flush(u) == nil {
		if err := s.wc.Close(); err != nil {
			u.writeFailed(err)
		}
	}
	s.wc, s.w = nil, nil
}

var errUsageDown = errors.New("usage file not writable (retrying)")

func (u *Usage) writer() {
	defer close(u.done)
	var (
		sink   usageSink
		failed error // first write failure since the last flush request
	)
	defer sink.close(u)
	retry := time.NewTicker(usageRetry)
	defer retry.Stop()
	for {
		select {
		case <-retry.C:
			sink.recover(u)
		case r, ok := <-u.ch:
			if !ok {
				return
			}
			if err := u.writeOrdinary(&sink, r); err != nil && failed == nil {
				failed = err
			}
			if len(u.ch) == 0 {
				if err := sink.flush(u); err != nil && failed == nil {
					failed = err
				}
			}
		case req := <-u.durCh:
			req.ack <- u.writeSynced(&sink, req.rs) // buffered: a caller that gave up doesn't block the writer
		case ack := <-u.flushCh:
			// Write what was queued when the flush was asked for, then flush
			// to disk. Records arriving meanwhile wait: under steady traffic
			// "until the queue is empty" might never come.
			err := failed
			failed = nil
			for n := len(u.ch); n > 0; n-- {
				q, more := <-u.ch
				if !more {
					ack <- sink.flush(u)
					return
				}
				if werr := u.writeOrdinary(&sink, q); werr != nil && err == nil {
					err = werr
				}
			}
			if ferr := sink.flush(u); ferr != nil && err == nil {
				err = ferr
			}
			ack <- err // buffered: a caller that gave up doesn't block the writer
		}
	}
}

// writeOrdinary writes a record that came the usual way (Record, enqueue).
// One with a transaction is a priced request whose settlement the ledger
// couldn't take: its hold stays open until this record is on disk, so it is
// synced at once (rare), and then noted for the ledger (takeSynced). A
// record that is only readable (flushed, not synced) frees no hold: a power
// loss could take it.
func (u *Usage) writeOrdinary(s *usageSink, r Record) error {
	if r.Tx == "" {
		return u.writeRecord(s, r)
	}
	if !s.wroteTx(r.Tx) {
		if err := u.writeRecord(s, r); err != nil {
			return err
		}
		if err := s.sync(u); err != nil {
			return err // the hold stays: charged or found by the next start
		}
		s.noteTx(r.Tx)
	}
	u.noteSynced(r.Tx)
	return nil
}

// noteSynced remembers that tx's record is on disk (at most
// maxLedgerPending; past that its hold waits for the next start).
func (u *Usage) noteSynced(tx string) {
	u.syncMu.Lock()
	defer u.syncMu.Unlock()
	if u.syncedTx == nil {
		u.syncedTx = map[string]bool{}
	}
	if len(u.syncedTx) < maxLedgerPending {
		u.syncedTx[tx] = true
	}
}

// takeSynced returns the open transactions whose records are synced to disk
// (writeOrdinary), forgetting them, and forgets those no longer open.
func (u *Usage) takeSynced(open map[string]ledgerEntry) []string {
	u.syncMu.Lock()
	defer u.syncMu.Unlock()
	var out []string
	for tx := range u.syncedTx {
		if _, ok := open[tx]; ok {
			out = append(out, tx)
		}
		delete(u.syncedTx, tx)
	}
	return out
}

// writeRecord appends one record, rotating to a new monthly file as needed
// and reopening the file after an earlier failure.
func (u *Usage) writeRecord(s *usageSink, r Record) error {
	m := r.Time.Format("2006-01")
	if s.wc != nil && m != s.month {
		s.close(u)
	}
	if s.wc == nil {
		if s.broken && time.Now().Before(s.retryAt) {
			u.drop("usage file not writable; retrying every " + usageRetry.String())
			return errUsageDown
		}
		if err := s.open(u, m); err != nil {
			u.drop("usage file not writable")
			return err
		}
	}
	line, err := json.Marshal(r)
	if err == nil && len(line) > maxRecordBytes {
		err = fmt.Errorf("usage record %s is %d bytes (limit %d); not written", r.ID, len(line), maxRecordBytes)
	}
	if err != nil { // this record only; the file is fine
		u.writeFailed(err)
		return err
	}
	if _, err := s.w.Write(append(line, '\n')); err != nil {
		s.fail(u, err)
		return err
	}
	return nil
}

// durableReq is a batch of records for writeDurable, and its answer.
type durableReq struct {
	rs  []Record
	ack chan error
}

// usageDurableWait bounds how long writeDurable waits for the disk. (A var
// for tests.)
var usageDurableWait = 10 * time.Second

// writeDurable writes records to their monthly files and syncs them to disk
// before returning: nil means they are there (a power loss can't take them).
// Priced requests' records go this way (through the ledger), so the hold
// that stands for each is settled only once the record is safe. It doesn't
// touch the in-memory totals (addMemory does). Other records keep the fast,
// best-effort path (Record).
func (u *Usage) writeDurable(rs []Record) error {
	if len(rs) == 0 {
		return nil
	}
	for i := range rs {
		boundRecord(&rs[i])
	}
	req := durableReq{rs: rs, ack: make(chan error, 1)}
	t := time.NewTimer(usageDurableWait)
	defer t.Stop()
	select {
	case u.durCh <- req:
	case <-u.done:
		return errors.New("usage store closed")
	case <-t.C:
		return errors.New("usage writer busy (disk too slow?)")
	}
	select {
	case err := <-req.ack:
		return err
	case <-t.C:
		return errors.New("usage file didn't sync in time")
	}
}

// addMemory counts a record in the in-memory totals only (its disk write
// goes through writeDurable).
func (u *Usage) addMemory(r Record) {
	boundRecord(&r)
	u.mu.Lock()
	u.add(&r)
	u.mu.Unlock()
}

// writeSynced is the writer's side of writeDurable: each record written, and
// each file synced (before moving to another month's file, and at the end).
func (u *Usage) writeSynced(s *usageSink, rs []Record) error {
	for _, r := range rs {
		if r.Tx != "" && s.wroteTx(r.Tx) {
			continue // on disk already: an earlier try that answered after its caller gave up
		}
		if m := r.Time.Format("2006-01"); s.wc != nil && m != s.month {
			if err := s.sync(u); err != nil {
				return err
			}
		}
		if err := u.writeRecord(s, r); err != nil {
			return err
		}
	}
	if err := s.sync(u); err != nil {
		// May be on disk anyway: a retry appends it again, and replay
		// counts each transaction once (loadFileWith).
		return err
	}
	for _, r := range rs {
		if r.Tx != "" {
			s.noteTx(r.Tx)
		}
	}
	return nil
}

// txWindow remembers the last n transaction ids seen.
type txWindow struct {
	set  map[string]bool
	ring []string // in arrival order, oldest at next once full
	max  int
	next int
}

func newTxWindow(max int) *txWindow { return &txWindow{set: map[string]bool{}, max: max} }

// add reports whether tx is new, and remembers it (forgetting the oldest
// past max).
func (w *txWindow) add(tx string) bool {
	if w.set[tx] {
		return false
	}
	if len(w.ring) < w.max {
		w.ring = append(w.ring, tx)
	} else {
		delete(w.set, w.ring[w.next])
		w.ring[w.next] = tx
		w.next = (w.next + 1) % w.max
	}
	w.set[tx] = true
	return true
}

// maxWrittenTx bounds the transactions a sink remembers having appended.
// Retries come within minutes; this is many times what that takes.
const maxWrittenTx = 50000

// wroteTx reports whether this writer already appended tx's record.
func (s *usageSink) wroteTx(tx string) bool { return s.txSet[tx] }

// noteTx remembers that tx's record was appended (the oldest forgotten past
// maxWrittenTx).
func (s *usageSink) noteTx(tx string) {
	if s.txSet == nil {
		s.txSet = map[string]bool{}
	}
	s.txSet[tx] = true
	s.txOrder = append(s.txOrder, tx)
	if len(s.txOrder) > maxWrittenTx {
		drop := len(s.txOrder) - maxWrittenTx/2
		for _, t := range s.txOrder[:drop] {
			delete(s.txSet, t)
		}
		s.txOrder = append([]string(nil), s.txOrder[drop:]...)
	}
}

// flush waits until every queued record is written, and reports whether
// writing (and flushing) them worked.
// flush waits until the records queued so far are on disk, or ctx ends
// (a search whose client left, while the disk is stuck).
func (u *Usage) flush(ctx context.Context) error {
	ack := make(chan error, 1)
	select {
	case u.flushCh <- ack:
	case <-u.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close flushes pending records and stops the writer. Records arriving
// afterwards (a request that outlived shutdown) are counted as dropped
// instead of panicking.
func (u *Usage) Close() {
	u.chMu.Lock()
	if u.closed {
		u.chMu.Unlock()
		<-u.done
		return
	}
	u.closed = true
	close(u.ch)
	u.chMu.Unlock()
	<-u.done
}

// Totals sums usage from the given day (YYYY-MM-DD, local time) onward,
// grouped by the key function.
func (u *Usage) Totals(since string, group func(aggKey) string) map[string]*Agg {
	u.mu.RLock()
	defer u.mu.RUnlock()
	out := make(map[string]*Agg)
	for k, a := range u.days {
		if k.Day < since {
			continue
		}
		g := group(k)
		t := out[g]
		if t == nil {
			t = &Agg{}
			out[g] = t
		}
		t.merge(a)
	}
	return out
}

// SeriesRow is one day x user x model (x end user) aggregate; the UI pivots these.
type SeriesRow struct {
	Day     string `json:"day"`
	User    string `json:"user"`
	Model   string `json:"model"`
	EndUser string `json:"end_user,omitempty"`
	Agg
}

// Series returns all aggregates from the given day onward, sorted by day.
func (u *Usage) Series(since string) []SeriesRow {
	u.mu.RLock()
	out := make([]SeriesRow, 0, len(u.days))
	for k, a := range u.days {
		if k.Day >= since {
			out = append(out, SeriesRow{k.Day, k.User, k.Model, k.EndUser, *a})
		}
	}
	u.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Day != out[j].Day {
			return out[i].Day < out[j].Day
		}
		if out[i].User != out[j].User {
			return out[i].User < out[j].User
		}
		return out[i].Model < out[j].Model
	})
	return out
}

// SrvRow is one day's totals on one server for one model (ServerTotals).
type SrvRow struct {
	Day    string `json:"day"`
	Origin string `json:"origin"`
	Model  string `json:"model"`
	srvAgg
}

// ServerTotals lists the per-server day totals since day (YYYY-MM-DD).
func (u *Usage) ServerTotals(since string) []SrvRow {
	u.mu.RLock()
	out := make([]SrvRow, 0, len(u.srvDays))
	for k, a := range u.srvDays {
		if k.Day >= since {
			out = append(out, SrvRow{k.Day, k.Origin, k.Model, *a})
		}
	}
	u.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return cmp.Or(cmp.Compare(out[i].Day, out[j].Day), cmp.Compare(out[i].Origin, out[j].Origin), cmp.Compare(out[i].Model, out[j].Model)) < 0
	})
	return out
}

// KeyTokens returns a key's token use today and this month (local time).
// KeyTotals sums one key's usage since day (YYYY-MM-DD), by key ID: a key
// renamed since keeps its history, and a new key reusing a name doesn't
// inherit another's.
func (u *Usage) KeyTotals(keyID, since string) Agg {
	u.mu.RLock()
	defer u.mu.RUnlock()
	var t Agg
	for day, a := range u.keyAggs[keyID] {
		if day >= since {
			t.merge(a)
		}
	}
	return t
}

func (u *Usage) KeyTokens(keyID string, now time.Time) (today, month int64) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	d, m := dayOf(now), now.Local().Format("2006-01")
	for day, n := range u.keyDays[keyID] {
		if day == d {
			today = satAdd(today, max(n, 0))
		}
		if len(day) >= 7 && day[:7] == m {
			month = satAdd(month, max(n, 0))
		}
	}
	return today, month
}

// KeyRecent returns a key's latest records (at most keyRecentSize), newest first.
func (u *Usage) KeyRecent(keyID string) []Record {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if kr := u.keyRecent[keyID]; kr != nil {
		return kr.newest()
	}
	return nil
}

// DayAgg is one day of a key's usage.
type DayAgg struct {
	Day string `json:"day"`
	Agg
}

// KeyDays returns a key's usage per day from since (YYYY-MM-DD), oldest
// first, by key ID like KeyTotals. Days without requests are left out.
func (u *Usage) KeyDays(keyID, since string) []DayAgg {
	u.mu.RLock()
	defer u.mu.RUnlock()
	var out []DayAgg
	for day, a := range u.keyAggs[keyID] {
		if day >= since {
			out = append(out, DayAgg{day, *a})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Day < out[j].Day })
	return out
}

// LastUsed reports when a key last made a request (zero if never).
func (u *Usage) LastUsed(keyID string) time.Time {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.lastUsed[keyID]
}

// Recent returns up to n of the latest records, newest first.
func (u *Usage) Recent(n int) []Record {
	u.mu.RLock()
	defer u.mu.RUnlock()
	n = min(n, u.rn, recentSize)
	out := make([]Record, n)
	for i := range n {
		out[i] = u.recent[(u.rn-1-i)%recentSize]
	}
	return out
}

func byUser(k aggKey) string  { return k.User }
func byModel(k aggKey) string { return k.Model }
func byDay(k aggKey) string   { return k.Day }

func dayOf(t time.Time) string { return t.Local().Format("2006-01-02") }

// daysAgo returns the local date string n days before today (0 = today).
func daysAgo(n int) string { return dayOf(time.Now().AddDate(0, 0, -n)) }

// endUserBucket is the end user a record is totalled under: as sent, until
// its key has maxEndUsersPerKeyDay of them that day; then otherEndUsers.
func (u *Usage) endUserBucket(day, keyName, endUser string) string {
	if endUser == "" {
		return ""
	}
	if u.euSeen == nil {
		u.euSeen = map[string]map[string]struct{}{}
	}
	dk := day + "\x00" + keyName
	seen := u.euSeen[dk]
	if seen == nil {
		seen = map[string]struct{}{}
		u.euSeen[dk] = seen
	}
	if _, ok := seen[endUser]; ok {
		return endUser
	}
	if len(seen) >= maxEndUsersPerKeyDay {
		return otherEndUsers
	}
	seen[endUser] = struct{}{}
	return endUser
}
