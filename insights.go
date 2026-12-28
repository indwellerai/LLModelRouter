package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llmodelrouter/internal/rawjson"
)

// The advisor turns the last 24 hours of traffic plus live engine facts into
// concrete advice: problems clients and operators can fix downstream (runaway
// answers, token-limit cutoffs, prompts outgrowing the context window, backend
// flags missing for a feature clients use, client timeouts). Each rule below
// comes from something seen on a live deployment. Advice is never applied
// automatically; where the router can fix it, the insight carries an action
// the UI offers behind a confirmation.

type Insight struct {
	ID         string         `json:"id"`   // rule:subject, stable across refreshes (dismissals key on it)
	Rule       string         `json:"rule"` // see advise() and docs/advisor.md for the full list
	Severity   string         `json:"severity"`
	Model      string         `json:"model,omitempty"`
	User       string         `json:"user,omitempty"`
	Title      string         `json:"title"`
	Detail     string         `json:"detail"`
	Suggestion string         `json:"suggestion"`
	Evidence   []string       `json:"evidence,omitempty"`
	Action     *InsightAction `json:"action,omitempty"`
	Link       string         `json:"link,omitempty"` // UI page that fixes it, e.g. #/settings
}

// InsightAction is a model change the UI can apply: patch is merged into the
// model's defaults or overrides, or (kind "model") into the model itself, e.g.
// {"max_output_tokens": 8192}.
type InsightAction struct {
	Kind  string         `json:"kind"` // defaults | overrides | model | key (patch goes to PATCH /admin/keys/{key})
	Model string         `json:"model"`
	Key   string         `json:"key,omitempty"` // kind "key": the key's id
	Patch map[string]any `json:"patch"`
	Label string         `json:"label"`
}

const (
	runawayTokens       = 16000
	runawayDuration     = 10 * time.Minute
	suggestedCap        = 8192
	lengthShare         = 0.10
	lengthMinRequests   = 10
	contextWarn         = 0.75
	contextCrit         = 0.90
	timeoutCluster      = 3
	slowNonStream       = 60 * time.Second
	slotsWaitingShare   = 0.20
	errorRepeat         = 2
	insightSnooze       = 7 * 24 * time.Hour
	adviceAlertInterval = 5 * time.Minute
)

type engineFacts struct {
	URL      string
	Disabled bool
	Snap     EngineSnapshot
	Hist     []HistPoint
	LastDown time.Time
	Downs    []time.Time // outage starts in the last 24h (since the router started)
	Outages  []Outage    // the last week's outages, from the outage log (survives restarts)
	MaxLoad  int64
	HardMax  int64 // max_concurrent
}

type adviceInput struct {
	now     time.Time
	recs    []advRec // the window (Usage.Window), compact
	records []Record // tests: full records, projected into recs by advise

	models  []ModelConfig
	engines map[string][]engineFacts // model name -> its backends
	alerts  bool
	// headerSecs is response_header_seconds: the longest a non-streamed
	// answer can take before the router gives up (0 = default 600).
	headerSecs int
	genSecs    int                     // max_generation_seconds (0 = off)
	baselines  map[string]rateBaseline // per model: decode speed now vs the week before, largest request
	keys       []Key
	ops        opsFacts
	logDays    int      // request_log_days
	bodyKeys   []string // keys that log request bodies
	// withheldText is the deprecated withheld_text, when set (ruleDeprecated).
	withheldText string
}

// ruleCtx is what every per-model rule gets besides the model's records.
type ruleCtx struct {
	now        time.Time
	headerSecs int
	rate       float64 // median decode speed of this model, tokens/s (0 = unknown)
	safe       int64   // ceiling that counts as "handled" for the runaway/timeout rules (never below runawayTokens)
	fits       int64   // longest answer that actually finishes within headerSecs at rate (0 = unknown)
	base       rateBaseline
	genSecs    int // max_generation_seconds (0 = off)
}

// decodeRate is the median generation speed of a model's completed answers.
// Non-streamed answers include prompt processing, so this errs on the slow
// (conservative) side.
func decodeRate(recs []advRec) float64 {
	var rates []float64
	for _, r := range recs {
		gen := r.LatencyMs - r.TTFTMs
		if !r.incomplete() && !r.Estimated && r.CompletionTokens >= 200 && gen > 1000 {
			rates = append(rates, float64(r.CompletionTokens)/(float64(gen)/1000))
		}
	}
	if len(rates) < 3 {
		return 0
	}
	sort.Float64s(rates)
	return rates[len(rates)/2]
}

// safeCeiling is the largest output ceiling that still ends answers before the
// response timeout (with 20% headroom) at the model's observed speed. It's never
// below runawayTokens, the size the runaway rule itself treats as normal.
func safeCeiling(rate float64, headerSecs int) int64 {
	if headerSecs <= 0 {
		headerSecs = 600
	}
	if rate <= 0 {
		return runawayTokens
	}
	return max(int64(runawayTokens), int64(rate*0.8*float64(headerSecs)))
}

var severityRank = map[string]int{"crit": 0, "warn": 1, "info": 2}

// advise runs every rule over the window. It owns in.recs (a copy from
// Usage.Window) and reorders it in place instead of copying records into
// groups: sorted by route and time, each model's records are one subslice;
// sorted again by user and time, so are each client's. A full window is
// 200,000 records, and a copy of it per grouping (and per rule) cost
// gigabytes of allocation per refresh.
func advise(in adviceInput) []Insight {
	var out []Insight
	if in.recs == nil && in.records != nil {
		in.recs = advRecs(in.records) // tests hand in full records
	}
	ops := opsRules(in) // before the window is reordered: they read it as it came
	routeOf := routeKeys(in.models)
	keys := make([]string, len(in.recs))
	for i := range in.recs {
		keys[i] = routeOf(&in.recs[i])
	}
	byModel := groupInPlace(in.recs, keys)
	anyDown := false
	for _, m := range in.models {
		recs := byModel[m.Name]
		engs := in.engines[m.Name]
		c := ruleCtx{now: in.now, headerSecs: in.headerSecs, rate: decodeRate(recs), base: in.baselines[m.Name], genSecs: in.genSecs}
		c.safe = safeCeiling(c.rate, in.headerSecs)
		if c.rate > 0 {
			c.fits = int64(c.rate * 0.8 * float64(cmp.Or(in.headerSecs, 600)))
		}
		for _, rule := range []func(ModelConfig, []advRec, []engineFacts, ruleCtx) *Insight{ruleRunaway, ruleTimeouts, ruleCeilingTight, ruleBigPromptOutages, rulePromptLimit, ruleLength, ruleRepetition, ruleContext, ruleNoFallback, ruleSlots,
			ruleCacheMiss, rulePreemption, ruleDecodeDrift, ruleUnsupervised, ruleColdStart, ruleContextOversized,
			ruleEmptyAnswers, ruleReasoningShare, ruleToolCalls, ruleUnbounded} {
			if ins := rule(m, recs, engs, c); ins != nil {
				out = append(out, *ins)
			}
		}
		out = append(out, ruleBackendErrors(m, recs)...)
		if ins := ruleSampling(m, recs, out); ins != nil {
			out = append(out, *ins)
		}
		for _, e := range engs {
			if e.Snap.Health == "down" || in.now.Sub(e.LastDown) < windowSpan {
				anyDown = true
			}
		}
	}
	for i := range in.recs {
		keys[i] = in.recs[i].User
	}
	byUser := groupInPlace(in.recs, keys)
	for user, recs := range byUser {
		if ins := ruleClientTimeout(user, recs); ins != nil {
			out = append(out, *ins)
		}
		out = append(out, ruleSlowNonStream(user, recs)...)
		if ins := ruleRetryStorm(user, recs); ins != nil {
			out = append(out, *ins)
		}
	}
	out = append(out, ops...)
	if anyDown && !in.alerts {
		out = append(out, Insight{ID: "no_alerts", Rule: "no_alerts", Severity: "warn",
			Title:      "Backend outages aren't alerted",
			Detail:     "At least one backend was down in the last 24 hours, and nobody was notified because alerts aren't configured.",
			Suggestion: "Set up alerts (ntfy, Slack, Discord, Telegram or a JSON webhook) in Settings → Alerts to hear about outages and recoveries.",
			Link:       "#/settings"})
	}
	// Several models can share a server; server-level advice appears once.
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

// routeKeys returns what groups a record under its configured model: the
// route it recorded (Record.Route), or, for records from earlier builds, its
// model when that is a configured name, else the longest prefix route that
// matches it (a discovered name under "local/*" belongs to "local/*").
func routeKeys(models []ModelConfig) func(*advRec) string {
	exact := map[string]bool{}
	var wild []string
	for _, m := range models {
		exact[m.Name] = true
		if strings.HasSuffix(m.Name, "*") {
			wild = append(wild, m.Name)
		}
	}
	sort.Slice(wild, func(i, j int) bool { return len(wild[i]) > len(wild[j]) })
	return func(r *advRec) string {
		if r.Route != "" {
			return r.Route
		}
		if exact[r.Model] {
			return r.Model
		}
		for _, w := range wild {
			if strings.HasPrefix(r.Model, strings.TrimSuffix(w, "*")) {
				return w
			}
		}
		return r.Model
	}
}

// groupInPlace reorders recs by (key, time) and returns each key's records
// as a subslice of recs: nothing is copied but an index. keys[i] is the key of
// recs[i] and is reordered with it.
func groupInPlace(recs []advRec, keys []string) map[string][]advRec {
	idx := make([]int32, len(recs))
	for i := range idx {
		idx[i] = int32(i)
	}
	sort.Slice(idx, func(a, b int) bool {
		i, j := idx[a], idx[b]
		if keys[i] != keys[j] {
			return keys[i] < keys[j]
		}
		return recs[i].Time.Before(recs[j].Time)
	})
	// Apply the order in place: recs[i] becomes old recs[idx[i]], one cycle
	// at a time with a single record held aside.
	for i := range idx {
		if idx[i] < 0 {
			continue
		}
		tmp, tmpKey := recs[i], keys[i]
		j := i
		for {
			k := int(idx[j])
			idx[j] = -1
			if k == i {
				recs[j], keys[j] = tmp, tmpKey
				break
			}
			recs[j], keys[j] = recs[k], keys[k]
			j = k
		}
	}
	groups := map[string][]advRec{}
	for lo := 0; lo < len(recs); {
		hi := lo + 1
		for hi < len(recs) && keys[hi] == keys[lo] {
			hi++
		}
		groups[keys[lo]] = recs[lo:hi:hi]
		lo = hi
	}
	return groups
}

// hasParam reports whether the model's defaults or overrides set any of keys.
func hasParam(m ModelConfig, keys ...string) bool {
	for _, k := range keys {
		if _, ok := m.Defaults[k]; ok {
			return true
		}
		if v, ok := m.Overrides[k]; ok && !rawjson.IsNull(v) {
			return true
		}
	}
	return false
}

var capKeys = []string{"max_tokens", "max_completion_tokens", "max_output_tokens"}

// capsEveryone reports whether the model already limits every answer to a
// safe size (see safeCeiling): a ceiling, or an override cap.
func capsEveryone(m ModelConfig, safe int64) bool {
	if m.MaxOutputTokens > 0 && int64(m.MaxOutputTokens) <= safe {
		return true
	}
	for _, k := range capKeys {
		var n float64
		if v, ok := m.Overrides[k]; ok && json.Unmarshal(v, &n) == nil && n > 0 && int64(n) <= safe {
			return true
		}
	}
	return false
}

// uncappedRisk reports whether a record could run away under the model's
// current config: it had no cap (and the model has no default cap now) or a
// cap above runawayTokens.
func uncappedRisk(m ModelConfig, r advRec) bool {
	if r.MaxTokens == 0 {
		return !hasParam(m, capKeys...)
	}
	return r.MaxTokens > runawayTokens
}

func ceilingAction(m ModelConfig) *InsightAction {
	return &InsightAction{Kind: "model", Model: m.Name, Patch: map[string]any{"max_output_tokens": suggestedCap}, Label: "Limit answers to " + humanInt(suggestedCap) + " tokens"}
}

// ruleRunaway: answers of tens of thousands of tokens, or running for many
// minutes, with no cap. Usually a reasoning or repetition loop; each one holds a
// slot and fills the host's memory.
func ruleRunaway(m ModelConfig, recs []advRec, _ []engineFacts, c ruleCtx) *Insight {
	if capsEveryone(m, c.safe) {
		return nil
	}
	var n, uncapped int
	var maxTok, maxMs int64
	for _, r := range recs {
		if !uncappedRisk(m, r) {
			continue
		}
		// Duration only counts for answers that finished: a client hanging up
		// at its own timeout is the client_timeout rule's business.
		if r.CompletionTokens > runawayTokens || (r.Error == "" && r.LatencyMs > runawayDuration.Milliseconds()) {
			n++
			if r.MaxTokens == 0 {
				uncapped++
			}
			maxTok, maxMs = max(maxTok, r.CompletionTokens), max(maxMs, r.LatencyMs)
		}
	}
	if n == 0 {
		return nil
	}
	sev := "warn"
	if n >= 3 {
		sev = "crit"
	}
	return &Insight{ID: "runaway:" + m.Name, Rule: "runaway", Severity: sev, Model: m.Name,
		Title: "Runaway answers",
		Detail: fmt.Sprintf("%d answer%s in 24h ran past %s tokens or %s with no effective cap. That's usually a reasoning or repetition loop: each one holds an engine slot, fills memory, and the client waits for text it can't use.",
			n, plural(n), humanInt(runawayTokens), runawayDuration),
		Suggestion: "Set an output ceiling (max_output_tokens) on the model: the router lowers bigger client caps to it and adds it when a client sends none, so it works whatever the clients do. Reasoning models spend part of it thinking; if answers start ending at the limit, raise it or turn thinking off.",
		Evidence:   []string{"Longest: " + humanInt(maxTok) + " tokens", "Slowest: " + (time.Duration(maxMs) * time.Millisecond).Round(time.Second).String(), fmt.Sprintf("%d of %d sent no max_tokens", uncapped, n)},
		Action:     ceilingAction(m)}
}

const (
	nearCeiling = 0.85 // "just below the ceiling" = at least 85% of it
	loopMinCuts = 3    // fewer cut-offs than this can't tell loops from long answers
	loopRatio   = 2    // cut-offs > 2x near-ceiling finishes means they're loops
)

// ceilingLoops: answers pile up at the ceiling instead of tailing off below
// it, which is the signature of reasoning/repetition loops. Suggest a mild
// repetition penalty (unless one is set) and streaming, not a bigger ceiling.
func ceilingLoops(m ModelConfig, engs []engineFacts, hits, near int, ceiling int64) *Insight {
	ins := &Insight{ID: "ceiling_loops:" + m.Name, Rule: "ceiling_loops", Severity: "warn", Model: m.Name,
		Title: "Answers are looping until they hit the ceiling",
		Detail: fmt.Sprintf("%d answers in 24h stopped at the %s-token ceiling, but only %d finished on their own in the top 15%% below it. Real answer lengths thin out towards the top; a pile-up at the limit means these answers would have kept going, usually reasoning or repetition loops. A higher ceiling would only let them run longer.",
			hits, humanInt(ceiling), near),
		Evidence: []string{fmt.Sprintf("%d cut off at %s", hits, humanInt(ceiling)), fmt.Sprintf("%d finished between %s and %s", near, humanInt(int64(nearCeiling*float64(ceiling))), humanInt(ceiling))}}
	if hasParam(m, "repetition_penalty", "repeat_penalty", "frequency_penalty", "presence_penalty") {
		ins.Suggestion = "A repetition penalty is already set; try turning thinking off for this model or lowering temperature. Keep the ceiling as it is: it is what stops these loops. Turning on request logging for the key shows what the looping answers contain."
		return ins
	}
	ins.Suggestion = "Keep the ceiling: it is what stops these loops. Add a mild repetition penalty as a model default to make them rarer, and turn on request logging for the key for a day to confirm what the cut-off answers contain."
	switch oneEngine(engs) {
	case "llamacpp":
		ins.Action = &InsightAction{Kind: "defaults", Model: m.Name, Patch: map[string]any{"repeat_penalty": 1.1}, Label: "Add repeat_penalty 1.1"}
	case "vllm", "sglang":
		ins.Action = &InsightAction{Kind: "defaults", Model: m.Name, Patch: map[string]any{"repetition_penalty": 1.05}, Label: "Add repetition_penalty 1.05"}
	default:
		ins.Suggestion += " " + mixedEngines
	}
	return ins
}

// oneEngine is the local engine (vllm, llamacpp or sglang) every enabled backend of a
// model runs, or "" if they differ, one isn't a local engine (a cloud API, an
// engine not recognized) or one isn't known yet. A one-click default is sent
// to every backend of the model, so an engine-specific parameter
// (repeat_penalty, chat_template_kwargs) is only offered when all of them
// read it: a cloud fallback would refuse it (400, not retried).
func oneEngine(engs []engineFacts) string {
	engine := ""
	for _, e := range engs {
		if e.Disabled {
			continue
		}
		switch got := e.Snap.Engine; {
		case got != "vllm" && got != "llamacpp" && got != "sglang":
			return ""
		case engine == "":
			engine = got
		case engine != got:
			return ""
		}
	}
	return engine
}

// mixedEngines is said instead of a one-click action that oneEngine rules out.
const mixedEngines = "This model's backends don't all run the same local engine (vLLM or llama.cpp), so there's no one-click default: a parameter one engine reads, another (a cloud API) may refuse. Set it per backend server, or give each engine its own model entry."

// ceilingLadder are the ceiling sizes the advisor suggests.
var ceilingLadder = []int64{4096, 8192, 12288, 16384, 24576, 32768, 49152, 65536, 98304, 131072}

// ruleCeilingTight: the model's output ceiling keeps cutting answers off,
// while the same model also finishes complete answers near or above it (seen
// in the last 24h, usually from before the ceiling). So the ceiling is below
// what this workload really needs: suggest the smallest step that fits the
// longest complete answer with room to spare, but still ends before the
// response timeout at the model's speed.
func ruleCeilingTight(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	ceiling := int64(m.MaxOutputTokens)
	if ceiling <= 0 {
		return nil
	}
	hits, near := 0, 0
	var longest int64
	for _, r := range recs {
		if r.Finish == "length" && r.MaxTokens == ceiling && strings.Contains(r.Applied, "ceiling") {
			hits++
			continue
		}
		complete := !r.incomplete() && !r.Estimated && r.Finish != "length"
		if complete && r.CompletionTokens > longest {
			longest = r.CompletionTokens
		}
		if complete && float64(r.CompletionTokens) >= nearCeiling*float64(ceiling) {
			near++
		}
	}
	// Real answer lengths thin out towards the top; if far more answers stop
	// at the ceiling than finish just below it, the cut-offs aren't a tail of
	// long answers but loops that would have kept going. Raising the ceiling
	// would only let them run longer: treat the loops instead.
	if hits >= loopMinCuts && hits > loopRatio*near {
		return ceilingLoops(m, engs, hits, near, ceiling)
	}
	// One cut-off can be a loop the ceiling rightly stopped; complete answers
	// near the ceiling show real answers are that long.
	if hits < 2 || float64(longest) < 0.75*float64(ceiling) {
		return nil
	}
	want := int64(float64(longest) * 1.15)
	suggest := int64(0)
	limit := c.fits // a raise must really finish before the response timeout
	if limit == 0 {
		limit = runawayTokens // speed unknown: stay within the runaway size
	}
	for _, step := range ceilingLadder {
		if step > ceiling && step >= want && step <= limit {
			suggest = step
			break
		}
	}
	if suggest == 0 { // nothing fits the longest answer: take the largest step that still ends in time
		for _, step := range ceilingLadder {
			if step > ceiling && step <= limit {
				suggest = step
			}
		}
	}
	ev := []string{fmt.Sprintf("%d cut off at %s", hits, humanInt(ceiling)), "Longest complete answer: " + humanInt(longest) + " tokens"}
	if c.rate > 0 {
		ev = append(ev, fmt.Sprintf("Speed: ~%.0f tok/s", c.rate), "Ends in time up to ~"+humanInt(limit)+" tokens ("+(time.Duration(cmp.Or(c.headerSecs, 600))*time.Second).String()+" response timeout)")
	}
	ins := &Insight{ID: "ceiling_tight:" + m.Name, Rule: "ceiling_tight", Severity: "warn", Model: m.Name, Evidence: ev,
		Title: "Output ceiling cuts off complete answers",
		Detail: fmt.Sprintf("%d answers in 24h stopped at the ceiling of %s tokens, but this model has also finished answers of up to %s tokens, so the workload's real answers are longer than the ceiling and clients get them truncated.",
			hits, humanInt(ceiling), humanInt(longest))}
	if suggest == 0 {
		ins.Suggestion = "The ceiling is already as high as this backend can generate before the response timeout. Have the client stream (stream: true): a stream isn't bound by the response timeout, only by max_generation_seconds and max_request_seconds (config.json); or raise response_header_seconds."
		return ins
	}
	if suggest >= want {
		ins.Suggestion = fmt.Sprintf("Raise the ceiling to %s: it fits the longest complete answer with room to spare and still ends in time at this model's speed, so runaways stay stopped.", humanInt(suggest))
	} else {
		ins.Suggestion = fmt.Sprintf("Raise the ceiling to %s, the most this model can generate before the response timeout at its speed. It covers most answers; the longest (%s tokens) need the client to stream (stream: true), which isn't bound by the response timeout, only by max_generation_seconds and max_request_seconds (config.json).", humanInt(suggest), humanInt(longest))
	}
	ins.Action = &InsightAction{Kind: "model", Model: m.Name, Patch: map[string]any{"max_output_tokens": suggest}, Label: "Raise ceiling to " + humanInt(suggest)}
	return ins
}

const (
	bigPrompt        = 32000           // prompts at least this big are suspects when a backend dies right after
	outageLookback   = 5 * time.Minute // how long before an outage a request counts as its trigger
	minPromptSuggest = 8192
)

// outageStarts collects when this model's backends went down in the window:
// from the health checks (since the router started) and from fast-fail records,
// which say "is down since HH:MM:SS" and survive restarts.
func outageStarts(recs []advRec, engs []engineFacts) []time.Time {
	var out []time.Time
	for _, e := range engs {
		out = append(out, e.Downs...)
	}
	for _, r := range recs {
		i := strings.Index(r.Error, "is down since ")
		if r.Status != http.StatusServiceUnavailable || i < 0 {
			continue
		}
		hms := r.Error[i+len("is down since "):]
		if len(hms) < 8 {
			continue
		}
		t, err := time.ParseInLocation("15:04:05", hms[:8], time.Local)
		if err != nil {
			continue
		}
		l := r.Time.Local()
		at := time.Date(l.Year(), l.Month(), l.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.Local)
		if at.After(l) { // went down before midnight, request after
			at = at.AddDate(0, 0, -1)
		}
		out = append(out, at)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Before(out[j]) })
	var merged []time.Time // one entry per outage
	for _, t := range out {
		if len(merged) == 0 || t.Sub(merged[len(merged)-1]) > 2*time.Minute {
			merged = append(merged, t)
		}
	}
	return merged
}

// ruleBigPromptOutages: the backend keeps going down right after very large
// prompts (a host running out of memory freezes rather than rejecting the
// request). Suggest a prompt limit below the smallest prompt that preceded an
// outage, so such requests get a clean context_length_exceeded instead.
func ruleBigPromptOutages(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	var hit int
	var smallest int64
	var ev []string
	// The biggest prompt in each outage's lookback: records and outage
	// starts are both in time order (advise groups by model and time), so
	// one window slides over the records with a deque of candidate maxima
	// (linear; a scan of every record per outage was ~1.3 s for 500 outages
	// over 200,000 records, during the incident it's diagnosing).
	if !slices.IsSortedFunc(recs, func(a, b advRec) int { return a.Time.Compare(b.Time) }) {
		recs = slices.Clone(recs)
		slices.SortStableFunc(recs, func(a, b advRec) int { return a.Time.Compare(b.Time) })
	}
	var dq []int // indices into recs in the window, prompt sizes decreasing
	next := 0
	for _, down := range outageStarts(recs, engs) {
		from := down.Add(-outageLookback)
		for ; next < len(recs) && !recs[next].Time.After(down); next++ {
			for len(dq) > 0 && recs[dq[len(dq)-1]].PromptTokens <= recs[next].PromptTokens {
				dq = dq[:len(dq)-1]
			}
			dq = append(dq, next)
		}
		for len(dq) > 0 && !recs[dq[0]].Time.After(from) {
			dq = dq[1:]
		}
		var biggest int64
		if len(dq) > 0 {
			biggest = max(0, recs[dq[0]].PromptTokens)
		}
		if biggest < bigPrompt {
			continue
		}
		hit++
		if smallest == 0 || biggest < smallest {
			smallest = biggest
		}
		ev = append(ev, fmt.Sprintf("Down at %s after a %s-token prompt", down.Local().Format("15:04"), humanInt(biggest)))
	}
	if hit < 2 {
		return nil
	}
	limit := max(int64(minPromptSuggest), int64(float64(smallest)*0.8)/4096*4096)
	if m.MaxPromptTokens > 0 && int64(m.MaxPromptTokens) <= limit {
		return nil // already limited at or below what we'd suggest
	}
	sev := "warn"
	if hit >= 3 {
		sev = "crit"
	}
	return &Insight{ID: "big_prompt_outages:" + m.Name, Rule: "big_prompt_outages", Severity: sev, Model: m.Name, Evidence: ev,
		Title:      "Backend goes down after very large prompts",
		Detail:     fmt.Sprintf("%d outages in the last 24 hours each started within %s of a prompt of %s tokens or more. The host is likely running out of memory and freezing instead of rejecting the request, which takes the model down for everyone.", hit, outageLookback, humanInt(bigPrompt)),
		Suggestion: fmt.Sprintf("Set a prompt limit of %s tokens (20%% under the smallest prompt that preceded an outage): bigger requests get a context_length_exceeded error, which agent frameworks usually handle by compacting their history. Longer term, give the host fewer slots or a smaller context so it fails cleanly.", humanInt(limit)),
		Action:     &InsightAction{Kind: "model", Model: m.Name, Patch: map[string]any{"max_prompt_tokens": limit}, Label: "Limit prompts to " + humanInt(limit) + " tokens"}}
}

// rulePromptLimit: requests are being turned away by max_prompt_tokens; the
// client needs to compact its history (or the limit is set too low).
func rulePromptLimit(m ModelConfig, recs []advRec, _ []engineFacts, _ ruleCtx) *Insight {
	var n int
	var biggest int64
	users := map[string]bool{}
	for _, r := range recs {
		if r.failClass() == failPromptLimit {
			n++
			users[r.User] = true
			biggest = max(biggest, r.RequestedTokens, r.PromptTokens) // PromptTokens: records in earlier builds
		}
	}
	if n == 0 {
		return nil
	}
	var who []string
	for u := range users {
		who = append(who, u)
	}
	sort.Strings(who)
	return &Insight{ID: "prompt_limit:" + m.Name, Rule: "prompt_limit", Severity: "info", Model: m.Name, User: strings.Join(who, ", "),
		Title:      "Requests rejected by the prompt limit",
		Detail:     fmt.Sprintf("%d request%s in 24h from %s were over this model's prompt limit of %s tokens and got context_length_exceeded (largest ~%s).", n, plural(n), strings.Join(who, ", "), humanInt(int64(m.MaxPromptTokens)), humanInt(biggest)),
		Suggestion: "Working as intended if the limit protects a fragile host. If the client keeps retrying the same oversized request, make it compact or summarize its history when it gets context_length_exceeded."}
}

// isHeaderTimeout matches requests the router gave up on because the backend
// never started answering (including records from before response_header_seconds).
func isHeaderTimeout(r advRec) bool {
	return r.failClass() == failHeaderTimeout
}

// ruleTimeouts: requests that got no response at all before the router's
// response timeout. The backend kept generating the whole time (usually a
// non-streamed runaway), so this is GPU time spent on answers nobody receives,
// and the router can't count its tokens.
func ruleTimeouts(m ModelConfig, recs []advRec, _ []engineFacts, c ruleCtx) *Insight {
	var n, nonStream, uncapped int
	var last time.Time
	users := map[string]bool{}
	for _, r := range recs {
		if !isHeaderTimeout(r) || !uncappedRisk(m, r) {
			continue
		}
		n++
		users[r.User] = true
		if !r.Stream {
			nonStream++
		}
		if r.MaxTokens == 0 {
			uncapped++
		}
		if r.Time.After(last) {
			last = r.Time
		}
	}
	if n == 0 || capsEveryone(m, c.safe) {
		return nil
	}
	sev := "warn"
	if n >= 2 {
		sev = "crit"
	}
	var who []string
	for u := range users {
		who = append(who, u)
	}
	sort.Strings(who)
	return &Insight{ID: "timeouts:" + m.Name, Rule: "timeouts", Severity: sev, Model: m.Name, User: strings.Join(who, ", "),
		Title:      "Requests timing out with no answer",
		Detail:     fmt.Sprintf("%d request%s in 24h got no response before the router gave up (response_header_seconds). The backend was busy generating the whole time, almost always an uncapped answer that ran away, so that GPU time produced nothing and its tokens can't be counted.", n, plural(n)),
		Suggestion: "Set an output ceiling on the model so answers end in time, and have the client stream (stream: true), so the answer arrives as it's written instead of all at once at the end.",
		Evidence:   []string{fmt.Sprintf("%d of %d non-streamed", nonStream, n), fmt.Sprintf("%d of %d sent no max_tokens", uncapped, n), "Last: " + last.Local().Format("Jan 2 15:04") + " from " + strings.Join(who, ", ")},
		Action:     ceilingAction(m)}
}

// ruleLength: answers cut off at the token limit (finish_reason "length").
func ruleLength(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	var total, hit int
	caps := map[int64]int{}
	for _, r := range recs {
		if r.Finish == "" || strings.Contains(r.Applied, "ceiling") {
			continue // cut-offs caused by the router's own ceiling are ruleCeilingTight's
		}
		total++
		if r.Finish == "length" {
			hit++
			caps[r.MaxTokens]++
		}
	}
	var ev []string
	engTotal, engHit := 0.0, 0.0
	// The engine's own length counter can't tell the router's ceiling from a
	// client's max_tokens; with a ceiling set, only the records (which can)
	// count, or ceiling cut-offs would come back here as "raise max_tokens".
	if m.MaxOutputTokens > 0 {
		engs = nil
	}
	for _, e := range engs {
		for k, v := range e.Snap.Finished {
			engTotal += v
			if k == "length" {
				engHit += v
			}
		}
	}
	fromRecords := total >= lengthMinRequests && float64(hit)/float64(total) >= lengthShare
	fromEngine := engTotal >= lengthMinRequests && engHit/engTotal >= lengthShare
	if !fromRecords && !fromEngine {
		return nil
	}
	if total > 0 {
		ev = append(ev, fmt.Sprintf("%d of %d answers in 24h ended at the limit", hit, total))
	}
	if engTotal > 0 {
		ev = append(ev, fmt.Sprintf("Engine: %.0f of %.0f since it started (%.0f%%)", engHit, engTotal, 100*engHit/engTotal))
	}
	var capList []string
	for c := range caps {
		if c == 0 {
			capList = append(capList, "none (engine default)")
		} else {
			capList = append(capList, humanInt(c))
		}
	}
	sort.Strings(capList)
	if len(capList) > 0 {
		ev = append(ev, "Caps in use: "+strings.Join(capList, ", "))
	}
	return &Insight{ID: "length:" + m.Name, Rule: "length", Severity: "warn", Model: m.Name,
		Title:      "Answers cut off at the token limit",
		Detail:     "A share of answers stop because they reached max_tokens, not because they were finished, so clients get truncated text or tool calls. With reasoning models this usually means the thinking used up the budget.",
		Suggestion: "Raise max_tokens (in the client, or as a model default), or turn thinking off for this model (Models → Defaults → Thinking off).",
		Evidence:   ev}
}

// ruleRepetition: the engine stopped answers for repeating themselves.
func ruleRepetition(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	if hasParam(m, "repetition_penalty", "repeat_penalty", "frequency_penalty", "presence_penalty") {
		return nil
	}
	n := 0.0
	for _, e := range engs {
		n += e.Snap.Finished["repetition"]
	}
	for _, r := range recs {
		if r.Finish == "repetition" {
			n++
		}
	}
	if n == 0 {
		return nil
	}
	ins := &Insight{ID: "repetition:" + m.Name, Rule: "repetition", Severity: "info", Model: m.Name,
		Title:      "Answers stopped for repeating themselves",
		Detail:     fmt.Sprintf("The engine ended %.0f answer%s because the model kept repeating itself.", n, plural(int(n))),
		Suggestion: "A mild repetition penalty as a model default usually stops these loops."}
	switch oneEngine(engs) {
	case "llamacpp":
		ins.Action = &InsightAction{Kind: "defaults", Model: m.Name, Patch: map[string]any{"repeat_penalty": 1.1}, Label: "Add a repetition penalty"}
	case "vllm", "sglang":
		ins.Action = &InsightAction{Kind: "defaults", Model: m.Name, Patch: map[string]any{"repetition_penalty": 1.05}, Label: "Add a repetition penalty"}
	default:
		ins.Suggestion += " " + mixedEngines
	}
	return ins
}

// ruleContext: prompts are approaching the context window; soon they fail or
// the engine silently drops the oldest context.
func ruleContext(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	ctx := 0.0
	for _, e := range engs {
		if e.Snap.ContextLen != nil && (ctx == 0 || *e.Snap.ContextLen < ctx) {
			ctx = *e.Snap.ContextLen
		}
	}
	if ctx == 0 {
		return nil
	}
	var biggest int64
	user := ""
	for _, r := range recs {
		if !r.Estimated && r.PromptTokens+r.CompletionTokens > biggest {
			biggest, user = r.PromptTokens+r.CompletionTokens, r.User
		}
	}
	ratio := float64(biggest) / ctx
	if ratio < contextWarn {
		return nil
	}
	sev := "warn"
	if ratio >= contextCrit {
		sev = "crit"
	}
	return &Insight{ID: "context:" + m.Name, Rule: "context", Severity: sev, Model: m.Name, User: user,
		Title:      "Conversations are outgrowing the context window",
		Detail:     fmt.Sprintf("The largest request in 24h used %s of %s tokens (%.0f%%). Past the limit, requests fail or the engine drops the oldest context, and long prompts slow every answer down.", humanInt(biggest), humanInt(int64(ctx)), 100*ratio),
		Suggestion: "Have the client trim or summarize old turns (agents often resend their whole history, including earlier long answers), or cap max_tokens so single answers can't eat the window.",
		Evidence:   []string{"Largest: " + humanInt(biggest) + " tokens from " + user, "Context window: " + humanInt(int64(ctx))}}
}

// ruleNoFallback: a single-backend model had an outage and has nowhere to go.
func ruleNoFallback(m ModelConfig, _ []advRec, engs []engineFacts, c ruleCtx) *Insight {
	now := c.now
	if len(m.Fallbacks) > 0 || strings.HasSuffix(m.Name, "*") {
		return nil
	}
	enabled := 0
	var last time.Time
	for _, e := range engs {
		if !e.Disabled {
			enabled++
		}
		if e.LastDown.After(last) {
			last = e.LastDown
		}
	}
	if enabled != 1 || last.IsZero() || now.Sub(last) >= windowSpan {
		return nil
	}
	return &Insight{ID: "no_fallback:" + m.Name, Rule: "no_fallback", Severity: "warn", Model: m.Name,
		Title:      "Outage with nowhere to fail over",
		Detail:     "This model's only backend was down in the last 24 hours. While it's down, every request fails.",
		Suggestion: "Add a fallback model (Models → edit → Fallbacks), or a second backend. Pick one that supports the same features the clients use, such as tool calling.",
		Evidence:   []string{"Last seen down: " + last.Local().Format("Jan 2 15:04")},
		Link:       "#/models"}
}

// ruleSlots: requests waited for a free llama.cpp slot ("slots") or in
// vLLM's queue ("queueing") for a good part of the last hour: the backend is
// undersized for the concurrency clients bring.
func ruleSlots(m ModelConfig, _ []advRec, engs []engineFacts, _ ruleCtx) *Insight {
	for _, e := range engs {
		if (e.Snap.Engine != "llamacpp" && e.Snap.Engine != "vllm" && e.Snap.Engine != "sglang") || len(e.Hist) < 20 {
			continue
		}
		waiting := 0
		for _, p := range e.Hist {
			if p.Waiting != nil && *p.Waiting > 0 {
				waiting++
			}
		}
		share := float64(waiting) / float64(len(e.Hist))
		if share < slotsWaitingShare {
			continue
		}
		spill := "add a second backend with max_load set on this one, so extra requests go there instead of queueing"
		if e.MaxLoad > 0 {
			spill = "add a second backend: max_load is set, but there's nothing for the overflow to spill to"
		}
		if e.Snap.Engine == "vllm" {
			return &Insight{ID: "queueing:" + m.Name, Rule: "queueing", Severity: "info", Model: m.Name, Link: "#/models",
				Title:      "Requests are queueing on the engine",
				Detail:     fmt.Sprintf("For %.0f%% of the last hour, requests on %s waited in vLLM's queue before starting: more arrive at once than it runs.", 100*share, hostOf(e.URL)),
				Suggestion: "If the GPU has memory to spare, raise --max-num-seqs; otherwise " + spill + ". Capping max_tokens also frees sequences sooner."}
		}
		if e.Snap.Engine == "sglang" {
			return &Insight{ID: "queueing:" + m.Name, Rule: "queueing", Severity: "info", Model: m.Name, Link: "#/models",
				Title:      "Requests are queueing on the engine",
				Detail:     fmt.Sprintf("For %.0f%% of the last hour, requests on %s waited in SGLang's queue before starting: more arrive at once than it runs.", 100*share, hostOf(e.URL)),
				Suggestion: "If the GPU has memory to spare, raise --max-running-requests (or --mem-fraction-static for a bigger KV cache); otherwise " + spill + ". Capping max_tokens also frees sequences sooner."}
		}
		slots := "all"
		if e.Snap.Slots != nil {
			slots = "all " + strconv.Itoa(int(*e.Snap.Slots))
		}
		return &Insight{ID: "slots:" + m.Name, Rule: "slots", Severity: "info", Model: m.Name,
			Title:      "Requests are waiting for a free slot",
			Detail:     fmt.Sprintf("For %.0f%% of the last hour, %s slots on %s were busy and requests queued behind them.", 100*share, slots, hostOf(e.URL)),
			Suggestion: "Start llama-server with more --parallel slots (each gets a share of the context), " + spill + ", or cap max_tokens so slots free up sooner."}
	}
	return nil
}

// ruleBackendErrors: the backend keeps rejecting the same kind of request.
// These are fixable, but only the operator can see the pattern.
func ruleBackendErrors(m ModelConfig, recs []advRec) []Insight {
	type group struct {
		n    int
		msg  string
		last time.Time
		user string
	}
	groups := map[string]*group{}
	for _, r := range recs {
		var msg string
		switch {
		case r.Backend == "" || r.Status >= 500 || r.Status == 429:
			continue
		case r.Status >= 400:
			msg = upstreamMessage(r.Error)
		case r.failClass() == failUpstream:
			// Rejected after the stream started (llama.cpp reports a full
			// context this way, after a 200): the same kind of refusal.
			msg = strings.TrimPrefix(r.Error, "upstream error: ")
		default:
			continue
		}
		k := truncate(msg, 100)
		g := groups[k]
		if g == nil {
			g = &group{msg: msg}
			groups[k] = g
		}
		g.n++
		if r.Time.After(g.last) {
			g.last, g.user = r.Time, r.User
		}
	}
	var out []Insight
	for k, g := range groups {
		if g.n < errorRepeat {
			continue
		}
		title, sug := backendErrorHint(g.msg)
		out = append(out, Insight{ID: "backend_errors:" + m.Name + ":" + shortHash(k), Rule: "backend_errors", Severity: "warn", Model: m.Name, User: g.user,
			Title:      title,
			Detail:     fmt.Sprintf("The backend rejected %d request%s in 24h with: %s", g.n, plural(g.n), truncate(g.msg, 240)),
			Suggestion: sug,
			Evidence:   []string{"Last: " + g.last.Local().Format("Jan 2 15:04") + " from " + g.user}})
	}
	return out
}

func backendErrorHint(msg string) (string, string) {
	l := strings.ToLower(msg)
	switch {
	case strings.Contains(l, "tool-call-parser") || strings.Contains(l, "auto-tool-choice") || strings.Contains(l, "auto tool choice"):
		return "Tool calling isn't enabled on the backend",
			"Clients send tools/tool_choice, but the server wasn't started with tool calling. For vLLM add --enable-auto-tool-choice --tool-call-parser <parser> (hermes for Qwen models); for llama.cpp use --jinja."
	case strings.Contains(l, "context length") || strings.Contains(l, "context_length") || strings.Contains(l, "exceed_context") ||
		strings.Contains(l, "exceeds the available context") || strings.Contains(l, "too many tokens") || strings.Contains(l, "maximum context") ||
		strings.Contains(l, "context size"):
		return "Requests exceed the context window",
			"Prompts plus max_tokens don't fit the model's context. Trim history in the client, lower max_tokens, or serve the model with a longer context. On llama.cpp with several slots the slots can share one context (unified KV cache): concurrent long requests then run out together even when each fits alone, so also limit this server's max_concurrent or set max_prompt_tokens."
	case strings.Contains(l, "model") && (strings.Contains(l, "does not exist") || strings.Contains(l, "not found")):
		return "The backend doesn't know this model name",
			"The upstream model name doesn't match what the server serves. Use Test & detect on the model's backend to pick the right name."
	case strings.Contains(l, "extra inputs are not permitted") || strings.Contains(l, "unrecognized") || strings.Contains(l, "unknown field") || strings.Contains(l, "not supported"):
		return "Clients send a parameter the backend doesn't support",
			"Remove the parameter in the client, or strip it for this model with an override of null (Models → Overrides)."
	}
	return "The backend keeps rejecting requests",
		"Clients send something this server refuses. The message above says what; fix it in the client or with a model default or override."
}

// upstreamMessage extracts error.message from a (possibly truncated) JSON error body.
func upstreamMessage(s string) string {
	var e struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal([]byte(s), &e) == nil && len(e.Error) > 0 {
		var m struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(e.Error, &m) == nil && m.Message != "" {
			return m.Message
		}
		var str string
		if json.Unmarshal(e.Error, &str) == nil && str != "" {
			return str
		}
	}
	if i := strings.Index(s, `"message":"`); i >= 0 {
		rest := s[i+len(`"message":"`):]
		for j := 0; j < len(rest); j++ {
			if rest[j] == '"' && (j == 0 || rest[j-1] != '\\') {
				return strings.ReplaceAll(rest[:j], `\"`, `"`)
			}
		}
		return strings.TrimSuffix(rest, "…")
	}
	return s
}

// ruleClientTimeout: a client keeps hanging up at about the same duration,
// which is its own timeout cutting off long answers.
func ruleClientTimeout(user string, recs []advRec) *Insight {
	var ds []int64
	for _, r := range recs {
		if r.failClass() == failClientGone && r.LatencyMs >= 30_000 {
			ds = append(ds, r.LatencyMs)
		}
	}
	if len(ds) < timeoutCluster {
		return nil
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	// The largest group within +10% of its smallest member: the window's end
	// only moves forward as its start does, so one pass (not one per start).
	best, center := 0, int64(0)
	j := 0
	for i, d := range ds {
		for j < len(ds) && float64(ds[j]) <= float64(d)*1.10 {
			j++
		}
		if n := j - i; n > best {
			best, center = n, d
		}
	}
	if best < timeoutCluster {
		return nil
	}
	at := (time.Duration(center) * time.Millisecond).Round(time.Second)
	return &Insight{ID: "client_timeout:" + user, Rule: "client_timeout", Severity: "warn", User: user,
		Title:      "A client keeps timing out",
		Detail:     fmt.Sprintf("%s hung up %d times after about %s. That looks like the client's own request timeout cutting off long answers; the work done up to then is wasted.", user, best, at),
		Suggestion: "Raise the client's timeout, stream the response (streaming keeps the connection active), or cap max_tokens so answers finish sooner.",
		Evidence:   []string{fmt.Sprintf("%d disconnects between %s and %s", best, at, (time.Duration(float64(center)*1.10) * time.Millisecond).Round(time.Second))}}
}

// ruleSlowNonStream: slow answers requested without streaming; the client sees
// nothing until the end and is exposed to every timeout on the way.
func ruleSlowNonStream(user string, recs []advRec) []Insight {
	byModel := map[string][]int64{}
	for _, r := range recs {
		if !r.Stream && !r.incomplete() && paramEndpoints[r.Endpoint] {
			byModel[r.Model] = append(byModel[r.Model], r.LatencyMs)
		}
	}
	var out []Insight
	for model, ds := range byModel {
		if len(ds) < 3 {
			continue
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		med := time.Duration(ds[len(ds)/2]) * time.Millisecond
		if med < slowNonStream {
			continue
		}
		out = append(out, Insight{ID: "slow_nonstream:" + user + ":" + model, Rule: "slow_nonstream", Severity: "info", User: user, Model: model,
			Title:      "Slow answers without streaming",
			Detail:     fmt.Sprintf("%s's non-streamed requests to %s take %s (median of %d). The client gets nothing until the whole answer is done.", user, model, med.Round(time.Second), len(ds)),
			Suggestion: "Set stream: true in the client: text arrives as it's generated, time to first token is visible, and idle-connection timeouts in clients and proxies stop being a risk."})
	}
	return out
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

func humanInt(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	if neg {
		return "-" + s
	}
	return s
}

func shortHash(s string) string {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h = (h ^ uint32(s[i])) * 16777619
	}
	return strconv.FormatUint(uint64(h), 36)
}

// ---- server side: gathering, dismissals, alerts, API ----

type insightStore struct {
	path string
	mu   sync.Mutex // the map; never held while writing the file
	// saveMu serializes snoozes (read, write, publish), so the file is
	// written without holding mu: a slow disk can't stall the Advisor's
	// reads, and through them a config reload.
	saveMu sync.Mutex
	// Dismissed maps insight ID -> snoozed until.
	Dismissed   map[string]time.Time `json:"dismissed"`
	loaded      bool
	beforeWrite func() // test seam: runs before the file is written
	// loadErr: insights.json existed but couldn't be read or parsed, so its
	// snoozes are lost (logged, kept aside before the next
	// snooze replaces it, and shown in /admin/status; before, ignored).
	loadErr atomic.Pointer[string]
}

func (st *insightStore) load() {
	if st.loaded {
		return
	}
	st.loaded = true
	st.Dismissed = map[string]time.Time{}
	data, err := os.ReadFile(st.path)
	if err == nil {
		var v struct {
			Dismissed map[string]time.Time `json:"dismissed"`
		}
		if err = json.Unmarshal(data, &v); err == nil {
			for k, t := range v.Dismissed {
				st.Dismissed[k] = t
			}
			return
		}
	}
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	msg := err.Error()
	st.loadErr.Store(&msg)
	log.Printf("advisor: %s can't be read (%v): its snoozed advice shows again", st.path, err)
}

// loadError is why the snoozes file couldn't be loaded ("" if it could).
func (st *insightStore) loadError() string {
	if e := st.loadErr.Load(); e != nil {
		return *e
	}
	return ""
}

func (st *insightStore) dismissed(id string, now time.Time) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.load()
	return now.Before(st.Dismissed[id])
}

// snoozedIDs are the ids snoozed at now (the usage report's findings read
// them).
func (st *insightStore) snoozedIDs(now time.Time) []string {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.load()
	ids := []string{}
	for id, until := range st.Dismissed {
		if now.Before(until) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

func (st *insightStore) dismiss(id string, until time.Time) error {
	st.saveMu.Lock()
	defer st.saveMu.Unlock()
	st.mu.Lock()
	st.load()
	// The change is written first and applied only once saved, so a failed
	// save leaves memory and disk agreeing.
	now := time.Now()
	next := make(map[string]time.Time, len(st.Dismissed)+1)
	for k, t := range st.Dismissed {
		if !now.After(t) {
			next[k] = t
		}
	}
	if until.IsZero() {
		delete(next, id)
	} else {
		next[id] = until
	}
	st.mu.Unlock()
	data, _ := json.MarshalIndent(struct {
		Dismissed map[string]time.Time `json:"dismissed"`
	}{next}, "", "  ")
	if st.beforeWrite != nil {
		st.beforeWrite()
	}
	if st.loadError() != "" {
		// The unreadable file is kept for repair before this one replaces
		// it (once: a later snooze finds the copy there).
		keep := strings.TrimSuffix(st.path, ".json") + "-unreadable.json"
		if _, err := os.Stat(keep); errors.Is(err, os.ErrNotExist) {
			if old, err := os.ReadFile(st.path); err == nil {
				if err := atomicWrite(keep, old, 0o600); err != nil {
					return fmt.Errorf("keeping the unreadable %s: %w", filepath.Base(st.path), err)
				}
			}
		}
	}
	if err := atomicWrite(st.path, data, 0o600); err != nil {
		return err
	}
	st.loadErr.Store(nil) // the file is whole again
	st.mu.Lock()
	st.Dismissed = next
	st.mu.Unlock()
	return nil
}

func newInsightStore(dataDir string) *insightStore {
	return &insightStore{path: filepath.Join(dataDir, "insights.json")}
}

// insights computes the current advice. With all, dismissed insights are
// included (marked) instead of left out.
func (s *Server) insights(now time.Time) (active, snoozed []Insight) {
	cfg := s.cfg.Load()
	rt := s.router.Load()
	in := adviceInput{now: now, recs: s.usage.Window(), models: cfg.Models, engines: map[string][]engineFacts{}, alerts: cfg.Alerts != nil, headerSecs: cfg.HeaderSecs, genSecs: cfg.MaxGenerationSecs,
		baselines: map[string]rateBaseline{}, keys: s.keys.List(), ops: s.opsFacts(cfg.DataDir), logDays: cfg.RequestLogDays, withheldText: cfg.WithheldText}
	for _, k := range in.keys {
		if k.LogBodies {
			in.bodyKeys = append(in.bodyKeys, k.Name)
		}
	}
	for _, m := range cfg.Models {
		in.baselines[m.Name] = s.usage.RateBaseline(m.Name, now)
	}
	for _, r := range rt.routes {
		for _, b := range r.Backends {
			e := b.eng.Load()
			snap, hist, lastDown, downs := e.facts()
			in.engines[r.Name] = append(in.engines[r.Name], engineFacts{URL: b.URL, Disabled: b.disabled, Snap: snap, Hist: hist, LastDown: lastDown, Downs: downs,
				Outages: e.outages(s.outages), MaxLoad: b.maxLoad, HardMax: b.hardMax})
		}
	}
	span := s.usage.WindowCoverage(now).span()
	for _, ins := range advise(in) {
		spanned(&ins, span)
		if s.insightStore.dismissed(ins.ID, now) {
			snoozed = append(snoozed, ins)
		} else {
			active = append(active, ins)
		}
	}
	return active, snoozed
}

// spanned names the window an insight's request counts come from: rules
// that count requests say "in 24h" (outage rules say "in the last 24
// hours": outages are kept apart, for the whole span), and on a router busy
// enough to fill the window that becomes the span it really covers
// (windowCoverage.span).
func spanned(ins *Insight, span string) {
	if span == "in 24h" {
		return
	}
	ins.Title = strings.ReplaceAll(ins.Title, "in 24h", span)
	ins.Detail = strings.ReplaceAll(ins.Detail, "in 24h", span)
	for i, e := range ins.Evidence {
		ins.Evidence[i] = strings.ReplaceAll(e, "in 24h", span)
	}
}

// adviceAlerts sends an "advice" alert once a day per new warn/crit insight
// (only when "advice" is listed in alerts.events).
func (s *Server) adviceAlerts() {
	active, _ := s.insights(time.Now())
	for _, ins := range active {
		if ins.Severity == "info" {
			continue
		}
		subject := ins.Model
		if subject == "" {
			subject = ins.User
		}
		title := "Advice: " + ins.Title
		if subject != "" {
			title += " (" + subject + ")"
		}
		s.alert("advice", title, ins.Detail+"\n\n"+ins.Suggestion, "advice:"+ins.ID, 24*time.Hour)
	}
}

// insightsTTL is how long GET /admin/insights reuses a computed result (a var
// for tests). Every open dashboard polls it every 5 s, and the rules scan up
// to a day of records: computed at most once per TTL, whoever asks.
var insightsTTL = 10 * time.Second

type insightCache struct {
	computing       sync.Mutex // one computation at a time; waiters reuse its result
	mu              sync.Mutex // the fields below, held only to read or swap them
	at              time.Time
	atGen           int64 // gen the result was computed at
	active, snoozed []Insight
	gen             atomic.Int64 // bumped by invalidate: never blocks
}

// get returns the cached result, computing it when stale. The lock is held
// while computing, so concurrent dashboards wait for one computation instead
// of each running their own.
func (c *insightCache) get(compute func() ([]Insight, []Insight)) ([]Insight, []Insight) {
	fresh := func() ([]Insight, []Insight, bool) {
		c.mu.Lock()
		defer c.mu.Unlock()
		ok := !c.at.IsZero() && time.Since(c.at) < insightsTTL && c.atGen == c.gen.Load()
		return c.active, c.snoozed, ok
	}
	if a, sn, ok := fresh(); ok {
		return a, sn
	}
	c.computing.Lock()
	defer c.computing.Unlock()
	if a, sn, ok := fresh(); ok {
		return a, sn // computed while this one waited
	}
	gen := c.gen.Load() // an invalidate during the computation makes the next get recompute
	active, snoozed := compute()
	c.mu.Lock()
	c.active, c.snoozed, c.at, c.atGen = active, snoozed, time.Now(), gen
	c.mu.Unlock()
	return active, snoozed
}

// invalidate makes the next request recompute (after a snooze or a config
// change). It takes no lock: a reload never waits for the Advisor.
func (c *insightCache) invalidate() { c.gen.Add(1) }

func (s *Server) handleInsights(w http.ResponseWriter, r *http.Request) {
	active, snoozed := s.insightCache.get(func() ([]Insight, []Insight) { return s.insights(time.Now()) })
	if active == nil {
		active = []Insight{}
	}
	if snoozed == nil {
		snoozed = []Insight{}
	}
	// coverage is what the request-based advice actually read: windowSpan,
	// or less when a busy router filled the window (maxWindow).
	writeJSON(w, http.StatusOK, map[string]any{"insights": active, "snoozed": snoozed, "window_hours": int(windowSpan.Hours()),
		"coverage": s.usage.WindowCoverage(time.Now())})
}

func (s *Server) handleInsightDismiss(w http.ResponseWriter, r *http.Request) {
	noteAction(r, "insight.dismiss", r.PathValue("id"))
	var body struct {
		Days    int  `json:"days"`
		Restore bool `json:"restore"`
	}
	// The body is optional. One of unknown length (chunked) is read too, up
	// to 64 KB: empty means the defaults, like no body.
	switch {
	case r.ContentLength > 0:
		if !decodeBody(w, r, &body) {
			return
		}
	case r.ContentLength < 0 && r.Body != nil:
		data, err := io.ReadAll(io.LimitReader(r.Body, 64<<10+1))
		switch {
		case err != nil || len(data) > 64<<10:
			rejectEarly(w, r)
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Invalid request body.")
			return
		case len(bytes.TrimSpace(data)) > 0:
			if err := decodeStrict(bytes.NewReader(data), &body); err != nil {
				apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Invalid request body: "+err.Error())
				return
			}
		}
	}
	id := r.PathValue("id")
	if id == "" || len(id) > 300 {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_id", "Invalid insight id.")
		return
	}
	until := time.Now().Add(insightSnooze)
	if body.Days > 0 {
		until = time.Now().Add(time.Duration(min(body.Days, 365)) * 24 * time.Hour)
	}
	if body.Restore {
		until = time.Time{}
	}
	if err := s.insightStore.dismiss(id, until); err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "save_failed", err.Error())
		return
	}
	s.insightCache.invalidate()
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "until": until})
}

// ruleUnbounded: a model several keys use, on a server with no hard
// max_concurrent and no max_generation_seconds, has nothing between a burst
// of traffic and its GPU but the router-wide max_inflight (256 by default).
func ruleUnbounded(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	users := map[string]bool{}
	for _, r := range recs {
		users[r.User] = true
	}
	if len(recs) < unboundedMinRecs || len(users) < 2 || c.genSecs > 0 {
		return nil
	}
	var open []string
	slots := 0.0
	for _, e := range engs {
		if e.Disabled || e.HardMax > 0 {
			continue
		}
		open = append(open, hostOf(e.URL))
		if e.Snap.Slots != nil {
			slots = *e.Snap.Slots
		}
	}
	if len(open) == 0 {
		return nil
	}
	peak := peakConcurrency(recs)
	suggest := "Set max_concurrent on each backend to what its engine runs at once (llama.cpp --parallel, vLLM --max-num-seqs), so extra requests queue in the router (queue_seconds) instead of on the GPU"
	if slots > 0 {
		suggest = fmt.Sprintf("Set max_concurrent to %.0f (the engine's slots) on %s, so extra requests queue in the router (queue_seconds) instead of on the GPU", slots, strings.Join(open, ", "))
	}
	return &Insight{ID: "unbounded:" + m.Name, Rule: "unbounded", Severity: "info", Model: m.Name, Link: "#/models",
		Title:      "Nothing limits how much work this model's server gets",
		Detail:     fmt.Sprintf("%d keys used %s in 24h (up to %d requests at once), but %s has no max_concurrent and the router has no max_generation_seconds: a burst, or an answer that never ends, reaches the GPU unchecked.", len(users), m.Name, peak, strings.Join(open, ", ")),
		Suggestion: suggest + "; and set max_generation_seconds (and max_request_seconds) in config.json so a looping answer can't hold a slot forever."}
}

// unboundedMinRecs is the traffic below which ruleUnbounded stays quiet.
const unboundedMinRecs = 20

// peakConcurrency is the most records that overlapped in time.
func peakConcurrency(recs []advRec) int {
	type ev struct {
		t     int64
		delta int
	}
	evs := make([]ev, 0, 2*len(recs))
	for _, r := range recs {
		start := r.Time.UnixMilli()
		evs = append(evs, ev{start, 1}, ev{start + max(r.LatencyMs, 1), -1})
	}
	sort.Slice(evs, func(i, j int) bool {
		if evs[i].t != evs[j].t {
			return evs[i].t < evs[j].t
		}
		return evs[i].delta < evs[j].delta // an end before a start at the same instant
	})
	n, peak := 0, 0
	for _, e := range evs {
		n += e.delta
		peak = max(peak, n)
	}
	return peak
}
