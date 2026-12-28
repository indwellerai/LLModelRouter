package main

// Canary and shadow routing. A model's canary serves a share
// of its chat and completions requests (the model itself is the canary's
// fallback); its shadow gets a copy of a share after the model has
// answered, and its answer is thrown away. Both are recorded, so
// GET /admin/experiments can compare them with the model on real traffic.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"hash/fnv"
	"maps"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// shadowKey is who shadow requests run as: no quotas or limits of its own
// (shadow_max_inflight bounds them), batch priority (they wait behind
// interactive work), and no token: it can't be used from outside, and isn't
// in keys.json. Its usage shows as "(shadow)".
var shadowKey = &Key{ID: "shadow", Name: "(shadow)", Priority: "batch"}

// shadowInfo travels with a shadow request: the record it copies (RID) and
// the model it shadows.
type shadowInfo struct{ of, model string }

type shadowCtxKey struct{}

func shadowOf(ctx context.Context) *shadowInfo {
	si, _ := ctx.Value(shadowCtxKey{}).(*shadowInfo)
	return si
}

// variantRoll is where a request falls in [0, 10000) for model's variant of
// kind: the same for every request of one session (X-Session-ID,
// prompt_cache_key or user), so a conversation stays on one side; random
// without one.
func variantRoll(r *http.Request, req map[string]json.RawMessage, kind, model string) uint64 {
	k := affinityKey(affinitySession, r, req)
	if k == 0 {
		var b [8]byte
		rand.Read(b[:])
		return binary.LittleEndian.Uint64(b[:]) % 10000
	}
	h := fnv.New64a()
	h.Write([]byte(kind + "\x00" + model + "\x00" + strconv.FormatUint(k, 16)))
	return h.Sum64() % 10000
}

// variantFor reports whether a request of key falls in variant v (kind
// "canary" or "shadow") of model.
func variantFor(v *VariantConfig, key *Key, r *http.Request, req map[string]json.RawMessage, kind, model string) bool {
	if v == nil {
		return false
	}
	if len(v.Keys) > 0 && !slicesContainsFold(v.Keys, key.Name) {
		return false
	}
	return variantRoll(r, req, kind, model) < uint64(v.Percent*100)
}

func slicesContainsFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}

// chooseVariants decides, once the request is parsed, whether it goes to its
// model's canary first and whether a copy goes to its shadow afterwards.
// Not for the Playground (it asks for a model exactly), shadow requests
// themselves, prefix routes, or other endpoints (variantEndpoints).
func (c *proxyCall) chooseVariants() {
	if c.req == nil || c.debug || c.key == shadowKey || c.route == nil || c.route.wildcard || !variantEndpoints[c.endpoint] {
		return
	}
	if v := c.route.Canary; variantFor(v, c.key, c.r, c.req, "canary", c.route.Name) {
		c.canary = c.rt.exact[v.Model]
	}
	if v := c.route.Shadow; variantFor(v, c.key, c.r, c.req, "shadow", c.route.Name) {
		c.shadowTo = v.Model
	}
}

// routeAllowed: attempt a's route may serve the request for key k: the
// requested model, its canary (the operator's choice, serving under the
// requested name), or a fallback the key may use.
func (c *proxyCall) routeAllowed(k *Key, a attempt) bool {
	return a.route == c.route || (c.canary != nil && a.route == c.canary) || k.allows(a.route.Name)
}

// discardWriter is a shadow request's client: the answer is read in full,
// as a client's would be, and dropped.
type discardWriter struct {
	h      http.Header
	status int
}

func (d *discardWriter) Header() http.Header { return d.h }
func (d *discardWriter) WriteHeader(code int) {
	if d.status == 0 {
		d.status = code
	}
}
func (d *discardWriter) Write(p []byte) (int, error) {
	if d.status == 0 {
		d.status = http.StatusOK
	}
	return len(p), nil
}
func (d *discardWriter) Flush() {}

// launchShadow sends the request's copy to its shadow, once it has been
// answered (status below 400): in the background, after the client's answer,
// so the two don't compete for one GPU at the same moment. At most
// shadow_max_inflight at once; past it the copy is dropped, never queued.
func (c *proxyCall) launchShadow() {
	s := c.s
	if c.shadowTo == "" || c.rec.Status == 0 || c.rec.Status >= 400 || c.req == nil {
		return
	}
	model, target, chosen := c.model, c.shadowTo, c.rt
	if s.shadowInflight.Add(1) > int64(c.cfg.ShadowMaxInflight) {
		s.shadowInflight.Add(-1)
		s.countVariant(model, "shadow_dropped")
		return
	}
	body := maps.Clone(c.req)
	name, _ := json.Marshal(target)
	body["model"] = name
	data, err := json.Marshal(body)
	if err != nil {
		s.shadowInflight.Add(-1)
		s.countVariant(model, "shadow_failed")
		return
	}
	info := &shadowInfo{of: c.rec.RID, model: model}
	path, reqID := "/v1"+c.endpoint, c.reqID+"-shadow"
	timeout := time.Duration(c.cfg.MaxRequestSecs) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	ok := s.bgWork.goBG(func() {
		defer s.shadowInflight.Add(-1)
		ctx, cancel := context.WithTimeout(context.WithValue(s.bg, shadowCtxKey{}, info), timeout)
		defer cancel()
		ctx, outcome := withOutcome(ctx)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, path, bytes.NewReader(data))
		if err != nil {
			s.countVariant(model, "shadow_failed")
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-Id", reqID)
		req.RemoteAddr = "127.0.0.1:0"
		rt, unpin := s.useRouter()
		defer unpin()
		if rt != chosen {
			// The config was reloaded since the shadow was chosen: its rule
			// may be gone, or its model name now point somewhere else, so the
			// copy isn't sent (before, it went to whatever the
			// name meant now).
			s.countVariant(model, "shadow_dropped")
			return
		}
		dw := &discardWriter{h: http.Header{}}
		s.proxy(dw, req, shadowKey, rt, false)
		// By how its record ended, not its status: a stream that broke off
		// after a 200 failed too.
		if !outcome.ok() {
			s.countVariant(model, "shadow_failed")
			return
		}
		s.countVariant(model, "shadow_ok")
	})
	if !ok {
		s.shadowInflight.Add(-1)
		s.countVariant(model, "shadow_dropped")
	}
}

// variantCounts are canary and shadow outcomes per model, for /metrics.
type variantCounts struct {
	m sync.Map // [2]string{model, result} -> *atomic.Int64
}

func (s *Server) countVariant(model, result string) {
	v, _ := s.variants.m.LoadOrStore([2]string{model, result}, new(atomic.Int64))
	v.(*atomic.Int64).Add(1)
}

func (vc *variantCounts) snapshot() map[[2]string]int64 {
	out := map[[2]string]int64{}
	vc.m.Range(func(k, v any) bool {
		out[k.([2]string)] = v.(*atomic.Int64).Load()
		return true
	})
	return out
}

// ---- comparison (GET /admin/experiments)

// variantStats are one side of an experiment over the advisor window.
type variantStats struct {
	Requests      int     `json:"requests"`
	Errors        int     `json:"errors"`
	ErrorRate     float64 `json:"error_rate"`
	LatencyP50    int64   `json:"latency_p50_ms"`
	LatencyP95    int64   `json:"latency_p95_ms"`
	TTFTP50       int64   `json:"ttft_p50_ms"`
	TTFTP95       int64   `json:"ttft_p95_ms"`
	MeanOutput    float64 `json:"mean_completion_tokens"`
	LengthRate    float64 `json:"finish_length_rate"`
	NoContentRate float64 `json:"no_content_rate"`
	ToolTextRate  float64 `json:"tool_text_rate"`
}

type experiment struct {
	Model   string                  `json:"model"`
	Canary  *VariantConfig          `json:"canary"`
	Shadow  *VariantConfig          `json:"shadow"`
	Sides   map[string]variantStats `json:"sides"` // primary, canary, shadow
	Served  map[string]int          `json:"canary_served_by"`
	Covered windowCoverage          `json:"window"`
	// Feedback is the ratings of each side's answers given in the last 7
	// days: primary and canary (a shadow's answers reach no one).
	Feedback map[string]feedbackCount `json:"feedback"`
}

type feedbackCount struct {
	Up   int `json:"up"`
	Down int `json:"down"`
}

func pct(xs []int64, p float64) int64 {
	if len(xs) == 0 {
		return 0
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	i := int(p * float64(len(xs)-1))
	return xs[i]
}

func statsOf(recs []*advRec) variantStats {
	var st variantStats
	var lat, ttft []int64
	var out int64
	var length, empty, toolText, gen int
	for _, r := range recs {
		st.Requests++
		if r.Status >= 500 || r.Fail != "" {
			st.Errors++
			continue
		}
		gen++
		lat = append(lat, r.LatencyMs)
		if r.TTFTMs > 0 {
			ttft = append(ttft, r.TTFTMs)
		}
		out += r.CompletionTokens
		if r.Finish == "length" {
			length++
		}
		if r.NoContent {
			empty++
		}
		if r.ToolText {
			toolText++
		}
	}
	if st.Requests > 0 {
		st.ErrorRate = float64(st.Errors) / float64(st.Requests)
	}
	if gen > 0 {
		st.MeanOutput = float64(out) / float64(gen)
		st.LengthRate = float64(length) / float64(gen)
		st.NoContentRate = float64(empty) / float64(gen)
		st.ToolTextRate = float64(toolText) / float64(gen)
	}
	st.LatencyP50, st.LatencyP95 = pct(lat, 0.5), pct(lat, 0.95)
	st.TTFTP50, st.TTFTP95 = pct(ttft, 0.5), pct(ttft, 0.95)
	return st
}

// experiments compares, per model with a canary or shadow configured (or
// variant records in the window), the model's own requests with its canary's
// and its shadow's, over the advisor window (the last 24 hours).
func experiments(cfg *Config, window []advRec, cover windowCoverage, ratings []feedbackEntry) []experiment {
	byModel := map[string]*experiment{}
	get := func(model string) *experiment {
		if e := byModel[model]; e != nil {
			return e
		}
		e := &experiment{Model: model, Sides: map[string]variantStats{}, Served: map[string]int{}, Covered: cover, Feedback: map[string]feedbackCount{}}
		byModel[model] = e
		return e
	}
	for _, m := range cfg.Models {
		if m.Canary != nil || m.Shadow != nil {
			e := get(m.Name)
			e.Canary, e.Shadow = m.Canary, m.Shadow
		}
	}
	sides := map[string]map[string][]*advRec{}
	add := func(model, side string, r *advRec) {
		if sides[model] == nil {
			sides[model] = map[string][]*advRec{}
		}
		sides[model][side] = append(sides[model][side], r)
	}
	for i := range window {
		r := &window[i]
		switch r.Variant {
		case "canary":
			add(r.Model, "canary", r)
			get(r.Model).Served[cmpOrStr(r.ServedBy, r.Model)]++
		case "shadow":
			add(r.ShadowFor, "shadow", r)
			get(r.ShadowFor)
		default:
			if byModel[r.Model] != nil {
				add(r.Model, "primary", r)
			}
		}
	}
	for _, f := range ratings {
		e := byModel[f.Model]
		if e == nil {
			continue
		}
		side := "primary"
		if f.Variant == "canary" {
			side = "canary"
		}
		c := e.Feedback[side]
		if f.Rating > 0 {
			c.Up++
		} else {
			c.Down++
		}
		e.Feedback[side] = c
	}
	out := make([]experiment, 0, len(byModel))
	for name, e := range byModel {
		for side, recs := range sides[name] {
			e.Sides[side] = statsOf(recs)
		}
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
	return out
}

func cmpOrStr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (s *Server) handleExperiments(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	writeJSON(w, http.StatusOK, map[string]any{"experiments": experiments(s.cfg.Load(), s.usage.Window(), s.usage.WindowCoverage(now), s.feedback.since(now.Add(-7*24*time.Hour)))})
}
