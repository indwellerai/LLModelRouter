package main

import (
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// GET /v1/me: what a key holder may see about their own key:
// its limits, what it used and has left, the models it may use and its
// latest requests. It is the data behind /ui/me.html, which works wherever
// /v1 does (the TLS proxy publishes both), so it shows nothing about the
// router's own network: no backend addresses, upstream IDs or attempts.

// meView is the answer to GET /v1/me.
type meView struct {
	Name     string    `json:"name"`
	Prefix   string    `json:"prefix"`
	Created  time.Time `json:"created"`
	Priority string    `json:"priority"`
	// Expires is when the key stops working (null: never); Expired says it
	// has (GET /v1/me still answers then).
	Expires *time.Time `json:"expires"`
	// AllowedIPs are the addresses the key works from ([] = any), and
	// PrevUntil when its previous token stops working, after a rotation
	AllowedIPs []string   `json:"allowed_ips"`
	Batches    bool       `json:"batches"` // may use the Batch API
	PrevUntil  *time.Time `json:"prev_until,omitempty"`
	Expired    bool       `json:"expired,omitempty"`
	// Models are the exact models the key may use; ModelPrefixes the prefix
	// routes ("local/*") or the key's own patterns under them.
	Models        []string    `json:"models"`
	ModelPrefixes []string    `json:"model_prefixes,omitempty"`
	Limits        meLimits    `json:"limits"`
	Now           meNow       `json:"now"`
	Totals30d     Agg         `json:"totals_30d"`
	Days          []DayAgg    `json:"days"`
	Recent        []meRequest `json:"recent"`
}

type meLimits struct {
	MaxConcurrent int `json:"max_concurrent"`
	// EffectiveMaxConcurrent is the limit the key is held to: its own, or
	// for a key without one the router's share for any key (key_share of
	// max_inflight). "No limit" was shown for that.
	EffectiveMaxConcurrent int64 `json:"effective_max_concurrent"`
	RPM                    int   `json:"rpm"`
	DailyTokens            int64 `json:"daily_tokens"`
	MonthlyTokens          int64 `json:"monthly_tokens"`
}

type meNow struct {
	InFlight        int64     `json:"in_flight"`
	RequestsMinute  int       `json:"requests_last_minute"`
	TokensToday     int64     `json:"tokens_today"`
	TokensMonth     int64     `json:"tokens_month"`
	DailyResetsAt   time.Time `json:"daily_resets_at"`
	MonthlyResetsAt time.Time `json:"monthly_resets_at"`
}

// meRequest is one of the key's requests, as its holder sees it.
type meRequest struct {
	Time             time.Time `json:"ts"`
	ID               string    `json:"id,omitempty"`
	Model            string    `json:"model"`
	Endpoint         string    `json:"endpoint"`
	Status           int       `json:"status"`
	Stream           bool      `json:"stream,omitempty"`
	PromptTokens     int64     `json:"prompt_tokens"`
	CompletionTokens int64     `json:"completion_tokens"`
	LatencyMs        int64     `json:"latency_ms"`
	TTFTMs           int64     `json:"ttft_ms,omitempty"`
	QueueMs          int64     `json:"queue_ms,omitempty"`
	Finish           string    `json:"finish,omitempty"`
	Error            string    `json:"error,omitempty"`
	Estimated        bool      `json:"estimated,omitempty"`
	Batch            bool      `json:"batch,omitempty"`
	Affinity         string    `json:"affinity,omitempty"`
	EndUser          string    `json:"end_user,omitempty"`
}

// maxMeModels bounds the model names in one answer.
const maxMeModels = 500

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request, key *Key, rt *Router) {
	now := time.Now()
	l := now.Local()
	v := meView{Name: key.Name, Prefix: key.Prefix, Created: key.Created, Priority: "interactive",
		Limits: meLimits{MaxConcurrent: key.MaxConcurrent, RPM: key.RPM, DailyTokens: key.DailyTokens, MonthlyTokens: key.MonthlyTokens}}
	if key.batch() {
		v.Priority = "batch"
	}
	v.Limits.EffectiveMaxConcurrent = effectiveMaxConcurrent(key, rt.cfg)
	v.Expires, v.Expired = key.Expires, key.expired(now)
	v.AllowedIPs, v.Batches = key.AllowedIPs, key.Batches
	if v.AllowedIPs == nil {
		v.AllowedIPs = []string{}
	}
	if key.prevValid(now) {
		v.PrevUntil = key.PrevUntil // the holder's old token still works until then
	}
	v.Models, v.ModelPrefixes = meModels(key, rt)
	v.Now.InFlight = s.keys.inflight(key.ID)
	v.Now.RequestsMinute = s.keys.recentRate(key.ID, now)
	v.Now.TokensToday, v.Now.TokensMonth = s.usage.KeyTokens(key.ID, now)
	v.Now.DailyResetsAt = time.Date(l.Year(), l.Month(), l.Day()+1, 0, 0, 0, 0, l.Location())
	v.Now.MonthlyResetsAt = time.Date(l.Year(), l.Month()+1, 1, 0, 0, 0, 0, l.Location())
	since := daysAgo(29)
	v.Totals30d = s.usage.KeyTotals(key.ID, since)
	v.Days = s.usage.KeyDays(key.ID, since)
	if v.Days == nil {
		v.Days = []DayAgg{}
	}
	v.Recent = []meRequest{}
	hosts := backendHosts(rt)
	for _, rec := range s.usage.KeyRecent(key.ID) {
		rec.Error = scrubAddrs(rec.Error, hosts)
		v.Recent = append(v.Recent, meRequest{Time: rec.Time, ID: rec.ID, Model: rec.Model, Endpoint: rec.Endpoint, Status: rec.Status,
			Stream: rec.Stream, PromptTokens: rec.PromptTokens, CompletionTokens: rec.CompletionTokens, LatencyMs: rec.LatencyMs,
			TTFTMs: rec.TTFTMs, QueueMs: rec.QueueMs, Finish: rec.Finish, Error: rec.Error, Estimated: rec.Estimated,
			Batch: rec.Batch, Affinity: rec.Affinity, EndUser: rec.EndUser})
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, v)
}

// meModels lists what the key may ask for: exact models by name, and prefix
// routes as "prefix/*" (or, for a key limited to patterns under one, those
// patterns). Discovered names behind prefix routes aren't listed: that is
// what GET /v1/models is for.
func meModels(key *Key, rt *Router) (models, prefixes []string) {
	models = []string{}
	for _, r := range rt.routes {
		if !r.wildcard && key.allows(r.Name) && len(models) < maxMeModels {
			models = append(models, r.Name)
		}
	}
	for _, r := range rt.wild {
		if len(key.Models) == 0 {
			prefixes = append(prefixes, r.Name)
			continue
		}
		for _, m := range key.Models {
			if strings.HasPrefix(m, r.prefix) && strings.HasSuffix(m, "*") {
				prefixes = append(prefixes, m)
			} else if p, ok := strings.CutSuffix(m, "*"); ok && strings.HasPrefix(r.prefix, p) {
				prefixes = append(prefixes, r.Name)
			} else if !ok && strings.HasPrefix(m, r.prefix) && len(models) < maxMeModels {
				// An exact name the key may use that this prefix route
				// serves (it was listed nowhere: principal audit, L1). Only where it resolves: not a name
				// an exact route or a longer prefix takes.
				if got, _ := rt.resolve(m); got == r {
					models = append(models, m)
				}
			}
		}
	}
	slices.Sort(models)
	models = slices.Compact(models)
	slices.Sort(prefixes)
	prefixes = slices.Compact(prefixes)
	if len(prefixes) > maxMeModels {
		prefixes = prefixes[:maxMeModels]
	}
	return models, prefixes
}

// Errors in records can name backends (a refused connection quotes the URL
// it dialed; a failover message names the server). A key holder learns what
// went wrong, not where: scrubAddrs replaces URLs, IP addresses and the
// configured backends' host names with "backend".
var (
	reURL  = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"'<>()\[\],;]+`)
	reIPv4 = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b`)
	reIPv6 = regexp.MustCompile(`\[[0-9A-Fa-f:.%]+\](?::\d+)?`)
)

func scrubAddrs(msg string, hosts []string) string {
	if msg == "" {
		return msg
	}
	msg = reURL.ReplaceAllString(msg, "backend")
	msg = reIPv6.ReplaceAllString(msg, "backend")
	msg = reIPv4.ReplaceAllString(msg, "backend")
	for _, h := range hosts {
		msg = replaceWord(msg, h, "backend") // whole names only: a host "llm" leaves "allmost" alone
	}
	// The router's own messages already say "backend <address>".
	for strings.Contains(msg, "backend backend") {
		msg = strings.ReplaceAll(msg, "backend backend", "backend")
	}
	return msg
}

// backendHosts lists the host names (longest first, so "gpu10" goes before
// "gpu1") of every backend and metrics URL the router knows.
func backendHosts(rt *Router) []string { return configHosts(rt.cfg) }

// configHosts lists the host names (longest first) of every backend URL and
// metrics_url in cfg: what a key holder's view of an error never names (the
// default metrics URL is on its backend's host).
func configHosts(cfg *Config) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range cfg.Models {
		for _, b := range m.Backends {
			for _, raw := range []string{b.URL, b.MetricsURL} {
				if u, err := url.Parse(raw); err == nil && u.Hostname() != "" && !seen[u.Hostname()] {
					seen[u.Hostname()] = true
					out = append(out, u.Hostname())
				}
			}
		}
	}
	slices.SortFunc(out, func(a, b string) int { return len(b) - len(a) })
	return out
}
