package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// savedKey stands in for a literal backend API key in the admin UI so the
// secret never leaves the server. Backend keys are shown as
// "__saved__:<fingerprint>" and PUT /admin/config swaps each back by exact
// fingerprint, so a save can never hand one backend another backend's key.
const savedKey = "__saved__"

// savedRef is the masked form of a literal backend key.
func savedRef(key string) string {
	sum := sha256.Sum256([]byte("llmodelrouter-saved:" + key))
	return savedKey + ":" + hex.EncodeToString(sum[:6])
}

func isSaved(v string) bool { return v == savedKey || strings.HasPrefix(v, savedKey+":") }

// restoreSaved resolves a masked key against the keys in the current config.
// A fingerprinted reference must match exactly, and only for a backend on the
// same origin (scheme, host, port) the key is already used with: a masked key
// can't be sent anywhere new, or an admin session could hand it to any host.
// A bare "__saved__" (older UI) is accepted only when the same model and URL
// have exactly one saved key; a key is never guessed from the URL alone.
func restoreSaved(v, model, url string, current []ModelConfig) (string, error) {
	byRef := map[string]string{}
	refOK := map[string]bool{} // ref usable at url's origin
	exact := map[string]bool{}
	for _, m := range current {
		for _, b := range m.Backends {
			if b.APIKey == "" || strings.HasPrefix(b.APIKey, "env:") {
				continue
			}
			ref := savedRef(b.APIKey)
			byRef[ref] = b.APIKey
			if sameOrigin(b.URL, url) {
				refOK[ref] = true
			}
			if m.Name == model && b.URL == url {
				exact[b.APIKey] = true
			}
		}
	}
	if v != savedKey {
		k, ok := byRef[v]
		if !ok {
			return "", fmt.Errorf("the saved API key for %s was not found; enter it again", url)
		}
		if !refOK[v] {
			return "", fmt.Errorf("a saved API key can only be reused on the server it was saved for; enter the key for %s again", url)
		}
		return k, nil
	}
	if len(exact) == 1 {
		for k := range exact {
			return k, nil
		}
	}
	if len(exact) > 1 {
		return "", fmt.Errorf("%s has several saved API keys under %q; enter this backend's key again", url, model)
	}
	return "", fmt.Errorf("the saved API key for %s was not found; enter it again", url)
}

// envRefAllowed reports whether an "env:NAME" secret arriving through the
// admin API may be used with url (the destination it will be sent to; "" for
// alert settings, which carry their own destination). The admin API must not
// become a way to read the process environment, or to send one secret
// somewhere else (a session could then carry off a provider's key, or the
// admin key itself):
//   - the admin key's variable is never a credential to send anywhere;
//   - otherwise a name may go only where it is bound (envBindings): the
//     server origins, or alerts, the configs loaded so far used it with.
//     Bindings are never removed, so a session removing a backend doesn't
//     free its key; a name not bound yet is added by editing config.json.
//
// Edits to config.json itself are not restricted.
func envRefAllowed(name, url string, bound *envBindings) bool {
	return name != adminKeyEnv && bound.allowed(name, url)
}

// envRef returns the variable an "env:NAME" secret names, read the way
// parseConfig normalizes it (surrounding space trimmed): the check must see
// the reference that will be resolved, or " env:X" would slip past it.
func envRef(s string) (string, bool) {
	return strings.CutPrefix(strings.TrimSpace(s), "env:")
}

// envIsAdminKey reports a variable holding the admin key, whatever its name.
func envIsAdminKey(name, adminKey string) bool {
	v := os.Getenv(name)
	return v != "" && adminKey != "" && subtle.ConstantTimeCompare([]byte(v), []byte(adminKey)) == 1
}

// adminKeyEnv is the variable the documented setups keep the admin key in
// (deploy/config.team.example.json): never usable as another credential, even
// while the config holds the key some other way.
const adminKeyEnv = "LLMODELROUTER_ADMIN_KEY"

// checkEnvRefs applies envRefAllowed to every env reference in next.
func checkEnvRefs(bound *envBindings, next *Config, adminKey string) error {
	for _, m := range next.Models {
		for _, b := range m.Backends {
			name, ok := envRef(b.APIKey)
			if ok && (!envRefAllowed(name, b.URL, bound) || envIsAdminKey(name, adminKey)) {
				return fmt.Errorf("model %q: api_key env:%s isn't tied to %s: through the admin API an env: name can only be reused with the servers it is already used with (new names are added by editing config.json; the admin key's variable never can be)", m.Name, name, safeURL(b.URL))
			}
		}
	}
	if a := next.Alerts; a != nil {
		for _, v := range []string{a.URL, a.TelegramToken, a.TelegramChat} {
			if name, ok := envRef(v); ok && (!envRefAllowed(name, "", bound) || envIsAdminKey(name, adminKey)) {
				return fmt.Errorf("alerts: env:%s isn't tied to alerts: through the admin API an env: name can only be reused where it is already used (new names are added by editing config.json; the admin key's variable never can be)", name)
			}
		}
	}
	return nil
}

// adminConfigOK checks a config the admin API is about to save (an edit or a
// restored version), answering why when it can't be saved: its env
// references are held to checkEnvRefs, whatever path the config came by,
// then it must load.
func (s *Server) adminConfigOK(w http.ResponseWriter, next *Config) bool {
	if err := checkEnvRefs(s.envBound, next, s.cfg.Load().AdminKey); err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "env_ref_not_allowed", upperFirst(err.Error())+".")
		return false
	}
	if err := checkLoadable(next); err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_config", err.Error())
		return false
	}
	return true
}

var configMu sync.Mutex // serializes config writes from the UI

// admin guards a handler with the admin key sent as a Bearer token. It never
// sends WWW-Authenticate: the UI handles 401s itself, and the header would
// make browsers pop up a native login box on every fetch.
func (s *Server) admin(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		want := s.cfg.Load().AdminKey
		if want == "" {
			rejectEarly(w, r)
			apiError(w, http.StatusForbidden, "permission_error", "admin_disabled", "Set admin_key in config.json to enable the admin API and web UI.")
			return
		}
		got := adminCred(r)
		viewer := s.cfg.Load().ViewerKey
		// Sessions are random tokens, so a valid one works even from a
		// throttled address. The admin key itself may be chosen by a person, so
		// from a blocked address it isn't even checked (guesses learn nothing).
		// A client that stops reading can't hold an answer for long: every
		// write is bounded by writeIdle (writeDeadlines).
		role, session := "", true
		switch {
		case s.sessions.valid(got, want):
			role = roleAdmin
		case s.sessions.validViewer(got, viewer):
			role = roleViewer
		default:
			session = false
			guess := s.reserveGuess(w, r)
			if guess == nil {
				return
			}
			switch {
			case constantEq(got, want):
				role = roleAdmin
			case viewer != "" && constantEq(got, viewer):
				role = roleViewer
			default:
				guess(false)
				rejectEarly(w, r)
				apiError(w, http.StatusUnauthorized, "invalid_request_error", "invalid_admin_key", "Admin key or session required.")
				return
			}
			guess(true)
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-LLModelRouter-Role", role)
		if role == roleViewer && !viewerMay(r) {
			rejectEarly(w, r)
			apiError(w, http.StatusForbidden, "permission_error", "read_only", "This is a read-only sign-in (viewer_key): sign in with the admin key to change anything.")
			return
		}
		// A change is logged with who made it (actions.go).
		s.withAction(h, w, r, credActor(got, role, session), role)
	}
}

// Roles of a dashboard sign-in.
const (
	roleAdmin  = "admin"
	roleViewer = "viewer"
)

// viewerMay reports what a viewer may do: read, except the logged request
// and response bodies (people's prompts, opted in for debugging). Every
// change, the Playground (it runs inference outside any key's limits) and
// alert tests are the admin's.
func viewerMay(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	// Replay jobs hold logged prompts and answers, like the body log.
	return !strings.HasPrefix(r.URL.Path, "/admin/bodies") && !strings.HasPrefix(r.URL.Path, "/admin/v1/") && !strings.HasPrefix(r.URL.Path, "/admin/replay")
}

// metricsAuth guards GET /metrics: the metrics_key opens it (and nothing
// else), so a Prometheus server needn't hold the admin key; the admin key and
// sessions work too. From a throttled address neither key is checked, and a
// credential that is neither counts as one failed attempt: the whole check is
// one reserved guess, judged and charged once, with or without an admin key.
func (s *Server) metricsAuth(h http.HandlerFunc) http.HandlerFunc {
	admin := s.admin(h)
	return func(w http.ResponseWriter, r *http.Request) {
		cfg := s.cfg.Load()
		if cfg.MetricsKey == "" {
			admin(w, r)
			return
		}
		got := adminCred(r)
		if cfg.AdminKey != "" && (s.sessions.valid(got, cfg.AdminKey) || s.sessions.validViewer(got, cfg.ViewerKey)) {
			w.Header().Set("Cache-Control", "no-store")
			h(w, r)
			return
		}
		guess := s.reserveGuess(w, r)
		if guess == nil {
			return
		}
		if !constantEq(got, cfg.MetricsKey) && (cfg.AdminKey == "" || (!constantEq(got, cfg.AdminKey) && (cfg.ViewerKey == "" || !constantEq(got, cfg.ViewerKey)))) {
			guess(false)
			rejectEarly(w, r)
			if cfg.AdminKey == "" {
				apiError(w, http.StatusForbidden, "permission_error", "admin_disabled", "Set admin_key in config.json to enable the admin API and web UI.")
				return
			}
			apiError(w, http.StatusUnauthorized, "invalid_request_error", "invalid_admin_key", "Admin key or session required.")
			return
		}
		guess(true)
		w.Header().Set("Cache-Control", "no-store")
		h(w, r)
	}
}

// adminCred is the credential a request offers for the admin API or
// /metrics: a Bearer token, or else a Basic password.
func adminCred(r *http.Request) string {
	if got := bearer(r); got != "" {
		return got
	}
	_, p, _ := r.BasicAuth()
	return p
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	return decodeBodyMax(w, r, v, 1<<20)
}

// decodeBodyMax decodes an admin JSON body of at most limit bytes.
func decodeBodyMax(w http.ResponseWriter, r *http.Request, v any, limit int64) bool {
	// Admin bodies are small: the whole body must arrive within bodyIdle, so
	// an unauthenticated login can't hold a connection open by trickling.
	rc := http.NewResponseController(w)
	until := time.Now().Add(bodyIdle)
	rc.SetReadDeadline(until)
	if g, ok := r.Body.(guardedBody); ok {
		g.until = until // guardBodies' rolling deadline must not extend it
	}
	err := decodeStrict(http.MaxBytesReader(w, r.Body, limit), v)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		w.Header().Set("Connection", "close")
		apiError(w, http.StatusRequestTimeout, "invalid_request_error", "request_timeout", fmt.Sprintf("The request body didn't arrive within %s.", bodyIdle))
		return false
	}
	if tooBig := (*http.MaxBytesError)(nil); errors.As(err, &tooBig) {
		w.Header().Set("Connection", "close") // the rest isn't read
		apiError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", fmt.Sprintf("The request body is over %d bytes.", limit))
		return false
	}
	if err != nil {
		// The decoder may have stopped before the end of the body: closing
		// instead of draining it, so a stalled remainder can't hold the
		// connection with no deadline (the server drains after the handler).
		rejectEarly(w, r)
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Invalid request body: "+err.Error())
		return false
	}
	rc.SetReadDeadline(time.Time{}) // all of it read: the answer may take its time
	return true
}

// ---- keys ----

type keyView struct {
	ID            string     `json:"id"`
	Name          string     `json:"name"`
	Prefix        string     `json:"prefix"`
	Created       time.Time  `json:"created"`
	Models        []string   `json:"models"`
	MaxConcurrent int        `json:"max_concurrent"`
	Inflight      int64      `json:"inflight"`
	LastUsed      time.Time  `json:"last_used"`
	Tokens30d     int64      `json:"tokens_30d"`
	Uncounted30d  int64      `json:"uncounted_tokens_30d,omitempty"` // charged to the quotas for failed attempts that may have run, besides tokens_30d
	Cost30d       float64    `json:"cost_30d"`
	Requests30d   int64      `json:"requests_30d"`
	DailyTokens   int64      `json:"daily_tokens"`
	MonthlyTokens int64      `json:"monthly_tokens"`
	RPM           int        `json:"rpm"`
	TokensToday   int64      `json:"tokens_today"`
	TokensMonth   int64      `json:"tokens_month"`
	RateNow       int        `json:"requests_last_minute"`
	LogBodies     bool       `json:"log_bodies"`
	Priority      string     `json:"priority"` // "interactive" or "batch"
	Expires       *time.Time `json:"expires"`  // null: never
	Expired       bool       `json:"expired,omitempty"`
	AllowedIPs    []string   `json:"allowed_ips"` // [] = any address
	Batches       bool       `json:"batches"`     // may use the Batch API
	// Rotation: when the token was last replaced, and the
	// previous token's prefix, until when it works and when it was last
	// used (since this start) while it does.
	Rotated      *time.Time `json:"rotated,omitempty"`
	PrevPrefix   string     `json:"prev_prefix,omitempty"`
	PrevUntil    *time.Time `json:"prev_until,omitempty"`
	PrevLastUsed *time.Time `json:"prev_last_used,omitempty"`
}

func (s *Server) keyViews() []keyView {
	keys := s.keys.List()
	since := daysAgo(29)
	out := make([]keyView, len(keys))
	for i, k := range keys {
		v := keyView{ID: k.ID, Name: k.Name, Prefix: k.Prefix, Created: k.Created, Models: k.Models,
			MaxConcurrent: k.MaxConcurrent, Inflight: s.keys.inflight(k.ID), LastUsed: s.usage.LastUsed(k.ID)}
		if v.Models == nil {
			v.Models = []string{}
		}
		a := s.usage.KeyTotals(k.ID, since)
		v.Tokens30d, v.Requests30d, v.Cost30d, v.Uncounted30d = a.TotalTokens, a.Requests, a.Cost, a.UncountedTokens
		now := time.Now()
		v.DailyTokens, v.MonthlyTokens, v.RPM = k.DailyTokens, k.MonthlyTokens, k.RPM
		v.TokensToday, v.TokensMonth = s.usage.KeyTokens(k.ID, now)
		v.RateNow = s.keys.recentRate(k.ID, now)
		v.LogBodies = k.LogBodies
		v.Priority = "interactive"
		if k.batch() {
			v.Priority = "batch"
		}
		v.Expires, v.Expired = k.Expires, k.expired(now)
		v.AllowedIPs, v.Batches = k.AllowedIPs, k.Batches
		if v.AllowedIPs == nil {
			v.AllowedIPs = []string{}
		}
		v.Rotated = k.Rotated
		if k.prevValid(now) {
			v.PrevPrefix, v.PrevUntil = k.PrevPrefix, k.PrevUntil
			if t := s.keys.prevLastUsed(k.ID); !t.IsZero() {
				v.PrevLastUsed = &t
			}
		}
		out[i] = v
	}
	return out
}

func (s *Server) handleKeyList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"keys": s.keyViews()})
}

func cleanModels(in []string) []string {
	var out []string
	for _, m := range in {
		if m = strings.TrimSpace(m); m != "" {
			out = append(out, m)
		}
	}
	return out
}

func (s *Server) handleKeyCreate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name          string   `json:"name"`
		Models        []string `json:"models"`
		MaxConcurrent int      `json:"max_concurrent"`
		DailyTokens   int64    `json:"daily_tokens"`
		MonthlyTokens int64    `json:"monthly_tokens"`
		RPM           int      `json:"rpm"`
		LogBodies     bool     `json:"log_bodies"`
		Priority      string   `json:"priority"`
		Expires       string   `json:"expires"`
		AllowedIPs    []string `json:"allowed_ips"`
		Batches       bool     `json:"batches"`
	}
	noteAction(r, "key.create", "")
	if !decodeBody(w, r, &in) {
		return
	}
	setActionTarget(r, in.Name)
	exp, err := parseExpiry(in.Expires, time.Now())
	if err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_expires", err.Error())
		return
	}
	// Limits go in as sent: AddWith rejects negative ones, as PATCH does.
	token, k, err := s.keys.AddWith(Key{Name: in.Name, Models: cleanModels(in.Models), MaxConcurrent: in.MaxConcurrent,
		DailyTokens: in.DailyTokens, MonthlyTokens: in.MonthlyTokens, RPM: in.RPM, LogBodies: in.LogBodies, Priority: in.Priority, Expires: exp,
		AllowedIPs: cleanModels(in.AllowedIPs), Batches: in.Batches})
	if err != nil && !errors.Is(err, errNotDurable) {
		setActionDetail(r, "error", err.Error())
		keyError(w, err, "key_create_failed", "No key was created.")
		return
	}
	setActionTarget(r, k.Name)
	for name, v := range keySummary(k) {
		setActionDetail(r, name, v)
	}
	writeJSON(w, http.StatusCreated, durability(map[string]any{
		"key": token, "id": k.ID, "name": k.Name, "models": k.Models, "max_concurrent": k.MaxConcurrent,
	}, err))
}

func (s *Server) handleKeyUpdate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name          *string   `json:"name"`
		Models        *[]string `json:"models"`
		MaxConcurrent *int      `json:"max_concurrent"`
		DailyTokens   *int64    `json:"daily_tokens"`
		MonthlyTokens *int64    `json:"monthly_tokens"`
		RPM           *int      `json:"rpm"`
		LogBodies     *bool     `json:"log_bodies"`
		Priority      *string   `json:"priority"`
		Expires       *string   `json:"expires"`     // "" or "never" clears it
		AllowedIPs    *[]string `json:"allowed_ips"` // [] clears it
		Batches       *bool     `json:"batches"`
	}
	noteAction(r, "key.update", r.PathValue("ref"))
	if !decodeBody(w, r, &in) {
		return
	}
	var before Key
	var exp *time.Time
	if in.Expires != nil {
		var err error
		if exp, err = parseExpiry(*in.Expires, time.Now()); err != nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_expires", err.Error())
			return
		}
	}
	k, err := s.keys.Update(r.PathValue("ref"), func(k *Key) error {
		before = k.clone()
		if in.AllowedIPs != nil {
			k.AllowedIPs = cleanModels(*in.AllowedIPs)
		}
		if in.Batches != nil {
			k.Batches = *in.Batches
		}
		if in.Name != nil {
			k.Name = *in.Name
		}
		if in.Models != nil {
			k.Models = cleanModels(*in.Models)
		}
		if in.MaxConcurrent != nil {
			k.MaxConcurrent = *in.MaxConcurrent
		}
		if in.DailyTokens != nil {
			k.DailyTokens = *in.DailyTokens
		}
		if in.MonthlyTokens != nil {
			k.MonthlyTokens = *in.MonthlyTokens
		}
		if in.RPM != nil {
			k.RPM = *in.RPM
		}
		if in.LogBodies != nil {
			k.LogBodies = *in.LogBodies
		}
		if in.Priority != nil {
			k.Priority = *in.Priority
		}
		if in.Expires != nil {
			k.Expires = exp
		}
		return nil
	})
	if err != nil && !errors.Is(err, errNotDurable) {
		setActionDetail(r, "error", err.Error())
		keyError(w, err, "key_update_failed", "The key is unchanged.")
		return
	}
	setActionTarget(r, k.Name)
	for name, v := range keyChanges(before, k) {
		setActionDetail(r, name, v)
	}
	writeJSON(w, http.StatusOK, durability(map[string]any{"id": k.ID, "name": k.Name, "models": k.Models, "max_concurrent": k.MaxConcurrent}, err))
}

func (s *Server) handleKeyRevoke(w http.ResponseWriter, r *http.Request) {
	noteAction(r, "key.revoke", r.PathValue("ref"))
	k, err := s.keys.Revoke(r.PathValue("ref"))
	if err != nil && !errors.Is(err, errNotDurable) {
		setActionDetail(r, "error", err.Error())
		keyError(w, err, "key_not_found", "The key still works.")
		return
	}
	setActionTarget(r, k.Name)
	setActionDetail(r, "id", k.ID)
	writeJSON(w, http.StatusOK, durability(map[string]any{"revoked": k.ID, "name": k.Name}, err))
}

// handleKeyRotate gives a key a new token (POST /admin/keys/{ref}/rotate,
// {"grace": "24h"}). The answer has the token, once, as a
// create's does; the old token works for grace ("0": not at all).
func (s *Server) handleKeyRotate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Grace string `json:"grace"`
	}
	noteAction(r, "key.rotate", r.PathValue("ref"))
	if r.ContentLength != 0 && !decodeBody(w, r, &in) {
		return
	}
	grace, err := parseGrace(in.Grace)
	if err != nil {
		setActionDetail(r, "error", err.Error())
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_grace", err.Error())
		return
	}
	setActionDetail(r, "grace", graceText(grace))
	token, k, err := s.keys.Rotate(r.PathValue("ref"), grace)
	if err != nil && !errors.Is(err, errNotDurable) {
		setActionDetail(r, "error", err.Error())
		keyError(w, err, "key_rotate_failed", "The key's token is unchanged.")
		return
	}
	setActionTarget(r, k.Name)
	setActionDetail(r, "id", k.ID)
	setActionDetail(r, "prefix", k.Prefix)
	if k.PrevUntil != nil {
		setActionDetail(r, "previous_works_until", k.PrevUntil.Truncate(time.Second).Format(time.RFC3339))
	}
	writeJSON(w, http.StatusOK, durability(map[string]any{
		"key": token, "id": k.ID, "name": k.Name, "prefix": k.Prefix, "prev_until": k.PrevUntil,
	}, err))
}

// durability marks an answer whose change is in effect but not yet safe from
// a power loss (errNotDurable): a 500 "unchanged" would be untrue.
func durability(out map[string]any, err error) map[string]any {
	if errors.Is(err, errNotDurable) {
		out["durable"], out["warning"] = false, notDurableWarning
	}
	return out
}

// keyError answers a failed key change: 404 for a ref naming no key, 500
// storage_failed when keys.json couldn't be read or written (nothing changed:
// unsaved means not applied), else 400 with code (the request was invalid).
func keyError(w http.ResponseWriter, err error, code, unchanged string) {
	switch {
	case errors.Is(err, errKeyNotFound):
		apiError(w, http.StatusNotFound, "invalid_request_error", "key_not_found", err.Error())
	case isStorageErr(err):
		apiError(w, http.StatusInternalServerError, "api_error", "storage_failed", "Saving keys.json failed: "+err.Error()+". "+unchanged)
	default:
		apiError(w, http.StatusBadRequest, "invalid_request_error", code, err.Error())
	}
}

// ---- usage & status ----

func (s *Server) handleUsage(w http.ResponseWriter, r *http.Request) {
	days := 30
	if v, err := strconv.Atoi(r.URL.Query().Get("days")); err == nil && v > 0 {
		days = min(v, 3660)
	}
	since := daysAgo(days - 1)
	writeJSON(w, http.StatusOK, map[string]any{
		"since":    since,
		"today":    daysAgo(0),
		"by_user":  s.usage.Totals(since, byUser),
		"by_model": s.usage.Totals(since, byModel),
		"by_day":   s.usage.Totals(since, byDay),
		"series":   s.usage.Series(since),
		"recent":   s.usage.Recent(recentSize),
	})
}

type backendStatus struct {
	Model         string   `json:"model"`
	URL           string   `json:"url"`
	Upstream      string   `json:"upstream_model,omitempty"`
	Inflight      int64    `json:"inflight"`
	Requests      int64    `json:"requests"`
	Failures      int64    `json:"consecutive_failures"`
	CoolingS      int64    `json:"cooling_seconds,omitempty"`
	LastError     string   `json:"last_error,omitempty"`
	Health        string   `json:"health"`           // up, down, unknown (active checks)
	Engine        string   `json:"engine,omitempty"` // vllm, llamacpp, sglang, none
	HealthErr     string   `json:"health_error,omitempty"`
	AuthFailed    bool     `json:"auth_failed,omitempty"` // the router's key for it was refused (401), by a request or a health check
	Disabled      bool     `json:"disabled,omitempty"`
	Drained       bool     `json:"drained,omitempty"`       // disabled and nothing in flight: nothing more starts there
	ModelMissing  bool     `json:"model_missing,omitempty"` // its server is up but doesn't have the model (a model list or an answer said so): not ready
	NotReady      string   `json:"not_ready,omitempty"`     // why /ready doesn't count it (binding.notReadyAt)
	Priority      int64    `json:"priority,omitempty"`
	MaxLoad       int64    `json:"max_load,omitempty"`
	MaxConcurrent int64    `json:"max_concurrent,omitempty"`
	Waiting       *float64 `json:"waiting,omitempty"`
	KVCache       *float64 `json:"kv_cache,omitempty"`
	GenTPS        *float64 `json:"gen_tps,omitempty"`
}

func (s *Server) backendStatuses() []backendStatus {
	out := []backendStatus{}
	now := time.Now()
	for _, r := range s.router.Load().routes {
		for _, b := range r.Backends {
			st := backendStatus{Model: r.Name, URL: b.URL, Upstream: b.Model, Inflight: b.inflight.Load(), Requests: b.requests.Load(), Failures: b.failures.Load()}
			if until := time.Unix(0, b.cooldownUntil.Load()); until.After(now) {
				st.CoolingS = int64(until.Sub(now).Seconds() + 0.999)
			}
			if e := b.lastError.Load(); e != nil && st.Failures > 0 {
				st.LastError = *e
			}
			st.Disabled, st.Priority, st.MaxLoad, st.MaxConcurrent = b.disabled, b.priority, b.maxLoad, b.hardMax
			st.Drained = b.disabled && st.Inflight == 0
			st.ModelMissing = b.modelOut()
			st.NotReady = b.notReadyAt(now.UnixNano())
			st.Health = "unknown"
			if e := b.eng.Load(); e != nil {
				snap, _, _, _ := e.snapshot()
				st.Health, st.Engine, st.HealthErr = snap.Health, snap.Engine, snap.Error
				st.Waiting, st.KVCache, st.GenTPS = snap.Waiting, snap.KVCache, snap.GenTPS
				st.AuthFailed = e.healthy.Load() == 2 && e.authFailed.Load()
			}
			st.AuthFailed = st.AuthFailed || b.authFailed.Load()
			out = append(out, st)
		}
	}
	return out
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	backends := s.backendStatuses()
	// Each deployment once, however many routes use it: by its runtime state
	// (URL, model and credential), not by URL and model alone.
	var inflight int64
	seen := map[*Backend]bool{}
	for _, r := range s.router.Load().routes {
		for _, b := range r.Backends {
			if !seen[b.Backend] {
				seen[b.Backend] = true
				inflight += b.inflight.Load()
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version":    version,
		"started":    s.started,
		"uptime_s":   int64(time.Since(s.started).Seconds()),
		"listen":     cfg.Listen,
		"models":     len(cfg.Models),
		"keys":       s.keys.Count(),
		"inflight":   inflight,
		"backends":   backends,
		"server_tz":  time.Now().Format("MST"),
		"sessions":   s.sessions.count(cfg.AdminKey),
		"storage":    s.storageHealth(),
		"accounting": s.accountingView(),
		"memory":     s.mem.status(),
	})
}

// storageHealth reports usage-record and request-log persistence problems.
func (s *Server) storageHealth() storageHealth {
	h := s.usage.health()
	h.BodyDropped = s.bodies.dropped.Load()
	h.Ledger = s.ledger.health()
	if s.outages != nil {
		h.OutagesDropped = s.outages.dropped.Load()
		h.OutagesWriteErrors = s.outages.writeErrs.Load()
	}
	h.KeysMissing = s.keys.missing.Load()
	h.ConfigUnreadable = s.cfgUnreadable.Load()
	if s.insightStore != nil {
		h.SnoozesError = s.insightStore.loadError()
	}
	if t := s.keysPolled.Load(); t > 0 {
		h.KeysPollAgeSecs = time.Since(time.Unix(0, t)).Seconds()
	}
	h.DirSyncErrors = dirSyncErrs.Load()
	h.DirSyncsOwed = dirSyncsOwed()
	h.HistoryErrors = s.historyErrs.Load()
	if s.owners != nil {
		h.OwnersErrors = s.owners.loadErrs.Load() + s.owners.writeErrs.Load()
		h.TurnJournalQueued = s.owners.journalQueued()
		if e, _ := s.owners.lastErr.Load().(string); e != "" && h.LastError == "" {
			h.LastError = e
		}
	}
	return h
}

func (s *Server) handleReload(w http.ResponseWriter, r *http.Request) {
	noteAction(r, "config.reload", "config.json")
	if err := s.reload(); err != nil {
		setActionDetail(r, "error", err.Error())
		apiError(w, http.StatusBadRequest, "invalid_request_error", "reload_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"reloaded": true, "models": len(s.cfg.Load().Models)})
}

// ---- config ----

func (s *Server) configView() (map[string]any, error) {
	raw, err := readRawConfig(s.cfgPath)
	if err != nil {
		return nil, err
	}
	for i := range raw.Models {
		for j := range raw.Models[i].Backends {
			b := &raw.Models[i].Backends[j]
			if b.APIKey != "" && !strings.HasPrefix(b.APIKey, "env:") {
				b.APIKey = savedRef(b.APIKey)
			}
		}
	}
	if a := raw.Alerts; a != nil {
		mask := func(v string) string {
			if v != "" && !strings.HasPrefix(v, "env:") {
				return savedKey
			}
			return v
		}
		a.URL, a.TelegramToken = mask(a.URL), mask(a.TelegramToken)
	}
	eff := s.cfg.Load()
	source := "none"
	switch {
	case strings.HasPrefix(raw.AdminKey, "env:"):
		source = "environment (" + strings.TrimPrefix(raw.AdminKey, "env:") + ")"
	case raw.AdminKey != "":
		source = "config file"
	}
	path, _ := filepath.Abs(s.cfgPath)
	dataDir, _ := filepath.Abs(eff.DataDir)
	discovered := map[string][]string{}
	for _, r := range s.router.Load().wild {
		if ids := s.disc.get(r); ids != nil {
			discovered[r.Name] = ids
		}
	}
	// Backends whose last discovery answer was no model list (their
	// previous list is kept): by URL, why (a fixed phrase).
	discoveryInvalid := map[string]string{}
	if s.scraper != nil {
		for _, bl := range s.scraper.invalidLists() {
			discoveryInvalid[bl.url] = bl.reason
		}
	}
	// Settings only config.json changes, shown as they are in effect (defaults
	// filled in), with the output-cap field each backend actually gets.
	capFields := map[string]map[string]string{}
	for _, m := range eff.Models {
		per := map[string]string{}
		for _, b := range m.Backends {
			per[safeURL(b.URL)] = capFieldFor(m, b)
		}
		capFields[m.Name] = per
	}
	effective := map[string]any{
		"error_detail":           eff.ErrorDetail,
		"max_response_mb":        eff.MaxResponseMB,
		"max_upload_seconds":     eff.MaxUploadSecs,
		"key_share":              eff.KeyShare,
		"max_generation_seconds": eff.MaxGenerationSecs,
		"max_request_seconds":    eff.MaxRequestSecs,
		"require_limits":         eff.requireLimits(),
		"ready_routes":           eff.ReadyRoutes,
		"moderation_model":       eff.ModerationModel,
		"extra_endpoints":        eff.ExtraEndpoints,
		"cap_fields":             capFields,
		"file_only":              true,
	}
	return map[string]any{
		"effective":               effective,
		"models":                  raw.Models,
		"cooldown_seconds":        eff.CooldownSeconds,
		"max_body_mb":             eff.MaxBodyMB,
		"request_log_days":        eff.RequestLogDays,
		"stream_idle_seconds":     eff.StreamIdleSecs,
		"response_header_seconds": eff.HeaderSecs,
		"queue_seconds":           eff.QueueSecs,
		"max_busy_seconds":        eff.MaxBusySecs,
		"max_attempts":            eff.MaxAttempts,
		"trusted_proxies":         eff.TrustedProxies,
		"max_inflight":            eff.MaxInflight,
		"max_buffered_mb":         eff.MaxBufferedMB,
		"max_queue_per_server":    eff.MaxQueuePerServer,
		"tls":                     eff.TLSCert != "",
		"listen":                  eff.Listen,
		"data_dir":                dataDir,
		"config_path":             path,
		"admin_key_source":        source,
		"discovered":              discovered,
		"discovery_invalid":       discoveryInvalid,
		"alerts":                  raw.Alerts,
		"machines":                machinesOrEmpty(eff.Machines),
	}, nil
}

// machinesOrEmpty lists no machines as [] rather than null.
func machinesOrEmpty(m []Machine) []Machine {
	if m == nil {
		return []Machine{}
	}
	return m
}

func (s *Server) handleConfigGet(w http.ResponseWriter, r *http.Request) {
	s.writeConfig(w, nil)
}

// writeConfig answers the config as it is now; after a change, saveErr
// errNotDurable adds durable:false and its warning.
func (s *Server) writeConfig(w http.ResponseWriter, saveErr error) {
	tag, tagErr := configETag(s.cfgPath) // before the read: a change in between only makes the tag older
	v, err := s.configView()
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "config_read_failed", err.Error())
		return
	}
	if tagErr == nil {
		w.Header().Set("ETag", tag)
	}
	writeJSON(w, http.StatusOK, durability(v, saveErr))
}

// configETag names the version of config.json on disk (a hash of its bytes),
// for If-Match on config changes.
func configETag(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return configTag(data), nil
}

// configTag is the version name of config.json's bytes.
func configTag(data []byte) string {
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}

// staleConfig answers 412 config_changed when the request's If-Match names a
// version of config.json other than base, the version of the very bytes the
// change is made to (called with configMu held, after that read; before, If-Match was checked against a read of its own, and an edit
// to the file between that read and the change's was overwritten). Without
// If-Match the change applies as before: the dashboard sends it, so an edit
// made from an older view can't silently undo another admin's.
func (s *Server) staleConfig(w http.ResponseWriter, r *http.Request, base string) bool {
	want := strings.TrimSpace(r.Header.Get("If-Match"))
	if want == "" || want == "*" || strings.TrimPrefix(want, "W/") == base {
		return false
	}
	w.Header().Set("ETag", base)
	apiError(w, http.StatusPreconditionFailed, "invalid_request_error", "config_changed",
		"The config changed since you loaded it (another admin, or an edit to config.json). Nothing was changed: reload it and apply your edit again.")
	return true
}

func (s *Server) handleConfigPut(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Models          *[]ModelConfig `json:"models"`
		CooldownSeconds *int           `json:"cooldown_seconds"`
		MaxBodyMB       *int           `json:"max_body_mb"`
		RequestLogDays  *int           `json:"request_log_days"`
		StreamIdleSecs  *int           `json:"stream_idle_seconds"`
		HeaderSecs      *int           `json:"response_header_seconds"`
		QueueSecs       *int           `json:"queue_seconds"`
		MaxAttempts     *int           `json:"max_attempts"`
		MaxInflight     *int           `json:"max_inflight"`
		MaxBufferedMB   *int           `json:"max_buffered_mb"`
		MaxQueue        *int           `json:"max_queue_per_server"`
		Alerts          *AlertsConfig  `json:"alerts"`
		ClearAlerts     bool           `json:"clear_alerts"`
		Machines        *[]Machine     `json:"machines"` //
	}
	noteAction(r, "config.save", "config.json")
	if !decodeBody(w, r, &in) {
		return
	}
	configMu.Lock()
	defer configMu.Unlock()
	raw, base, err := readRawConfigTag(s.cfgPath)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "config_read_failed", err.Error())
		return
	}
	before := *raw // shallow: the edits below replace fields, they don't change the old values
	if s.staleConfig(w, r, base) {
		return
	}
	if in.Models != nil {
		models := *in.Models
		for i := range models {
			for j := range models[i].Backends {
				b := &models[i].Backends[j]
				b.URL = strings.TrimRight(strings.TrimSpace(b.URL), "/")
				if !isSaved(b.APIKey) {
					continue
				}
				k, err := restoreSaved(b.APIKey, strings.TrimSpace(models[i].Name), b.URL, raw.Models)
				if err != nil {
					code := "saved_key_missing"
					if strings.Contains(err.Error(), "several") {
						code = "saved_key_ambiguous"
					}
					apiError(w, http.StatusBadRequest, "invalid_request_error", code, upperFirst(err.Error())+".")
					return
				}
				b.APIKey = k
			}
		}
		if models == nil {
			models = []ModelConfig{}
		}
		keepStateDomains(models, raw.Models)
		raw.Models = models
	}
	if in.Machines != nil {
		raw.Machines = *in.Machines
	}
	if in.ClearAlerts {
		raw.Alerts = nil
	} else if in.Alerts != nil {
		a := *in.Alerts
		if prev := raw.Alerts; prev != nil {
			if a.URL == savedKey {
				a.URL = prev.URL
			}
			if a.TelegramToken == savedKey {
				a.TelegramToken = prev.TelegramToken
			}
		}
		if a.URL == savedKey || a.TelegramToken == savedKey {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "saved_key_missing", "The saved alert secret was not found; enter it again.")
			return
		}
		raw.Alerts = &a
	}
	if in.CooldownSeconds != nil {
		if *in.CooldownSeconds < 1 || *in.CooldownSeconds > 3600 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Cooldown must be between 1 and 3600 seconds.")
			return
		}
		raw.CooldownSeconds = *in.CooldownSeconds
	}
	if in.RequestLogDays != nil {
		if *in.RequestLogDays < 1 || *in.RequestLogDays > 90 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Request log retention must be between 1 and 90 days.")
			return
		}
		raw.RequestLogDays = *in.RequestLogDays
	}
	if in.StreamIdleSecs != nil {
		if *in.StreamIdleSecs < 1 || *in.StreamIdleSecs > 86400 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Stream idle timeout must be between 1 and 86400 seconds.")
			return
		}
		raw.StreamIdleSecs = *in.StreamIdleSecs
	}
	if in.HeaderSecs != nil {
		if *in.HeaderSecs < 1 || *in.HeaderSecs > 86400 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Response timeout must be between 1 and 86400 seconds.")
			return
		}
		raw.HeaderSecs = *in.HeaderSecs
	}
	if in.QueueSecs != nil {
		if *in.QueueSecs < 1 || *in.QueueSecs > 3600 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Queue wait must be between 1 and 3600 seconds.")
			return
		}
		raw.QueueSecs = *in.QueueSecs
	}
	if in.MaxAttempts != nil {
		if *in.MaxAttempts < 1 || *in.MaxAttempts > 20 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Max attempts must be between 1 and 20.")
			return
		}
		raw.MaxAttempts = *in.MaxAttempts
	}
	if in.MaxInflight != nil {
		if *in.MaxInflight < 1 || *in.MaxInflight > 100000 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Max requests in flight must be between 1 and 100000.")
			return
		}
		raw.MaxInflight = *in.MaxInflight
	}
	if in.MaxBufferedMB != nil {
		if *in.MaxBufferedMB < 1 || *in.MaxBufferedMB > 65536 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Max buffered request bodies must be between 1 and 65536 MB.")
			return
		}
		raw.MaxBufferedMB = *in.MaxBufferedMB
	}
	if in.MaxQueue != nil {
		if *in.MaxQueue < 1 || *in.MaxQueue > 100000 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Max queued per server must be between 1 and 100000.")
			return
		}
		raw.MaxQueuePerServer = *in.MaxQueue
	}
	if in.MaxBodyMB != nil {
		if *in.MaxBodyMB < 1 || *in.MaxBodyMB > 1024 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_setting", "Max request size must be between 1 and 1024 MB.")
			return
		}
		raw.MaxBodyMB = *in.MaxBodyMB
	}
	if !s.adminConfigOK(w, raw) {
		return
	}
	if err := s.snapshotConfig(); err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "snapshot_failed", err.Error())
		return
	}
	for k, v := range configChanges(&before, raw) {
		setActionDetail(r, k, v)
	}
	if ok, saveErr := s.applyConfig(w, raw, base); ok {
		s.writeConfig(w, saveErr)
	}
}

// applyConfig commits an admin change to the config and answers the error if
// it fails (true: applied, with errNotDurable when its directory sync is
// still owed). A change that would move a busy server to another resource
// group is refused with 409 and nothing changes, on disk or live; one built
// from a version of config.json (base) that has since been replaced, with
// 412.
func (s *Server) applyConfig(w http.ResponseWriter, c *Config, base string) (bool, error) {
	saved, err := s.commitConfig(c, base)
	switch {
	case err == nil, errors.Is(err, errNotDurable):
		return true, err
	case errors.Is(err, errConfigChanged):
		if tag, terr := configETag(s.cfgPath); terr == nil {
			w.Header().Set("ETag", tag)
		}
		apiError(w, http.StatusPreconditionFailed, "invalid_request_error", "config_changed",
			"config.json changed while this change was being made (an edit to the file, or a restore). Nothing was changed: reload it and apply your edit again.")
	case !saved && isStorageErr(err):
		apiError(w, http.StatusInternalServerError, "api_error", "storage_failed", "Saving config.json failed: "+err.Error()+". Nothing was changed.")
	case !saved:
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_config", err.Error())
	case errors.Is(err, errRegroupBusy):
		apiError(w, http.StatusConflict, "invalid_request_error", "config_busy", upperFirst(err.Error())+". Nothing was changed; try again once it is idle.")
	default:
		apiError(w, http.StatusInternalServerError, "api_error", "reload_failed", err.Error())
	}
	return false, err
}

// handleProbe calls GET {url}/models on a backend so the UI can test a
// connection and offer the upstream's model names.
func (s *Server) handleProbe(w http.ResponseWriter, r *http.Request) {
	var in struct {
		URL          string `json:"url"`
		APIKey       string `json:"api_key"`
		Model        string `json:"model"`        // route name, used to find a saved key
		Organization string `json:"organization"` // account scope, sent as inference sends it
		Project      string `json:"project"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	u := strings.TrimRight(strings.TrimSpace(in.URL), "/")
	if err := checkURL(u); err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	key := strings.TrimSpace(in.APIKey) // as parseConfig will store it
	if isSaved(key) {
		raw, err := readRawConfig(s.cfgPath)
		if err == nil {
			key, err = restoreSaved(key, in.Model, u, raw.Models)
		}
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": err.Error()})
			return
		}
	} else if name, ok := envRef(key); ok {
		if !envRefAllowed(name, u, s.envBound) || envIsAdminKey(name, s.cfg.Load().AdminKey) {
			writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "env:" + name + " isn't tied to this server: through the dashboard an env: name can only be reused with the servers it is already used with (new names are added by editing config.json)"})
			return
		}
		key = secret(key)
		if why := backendKeyFault(key); why != "" {
			// What the config would refuse, a test refuses too, before
			// anything is sent: a key sent in another form than the one
			// looked for in the answer could come back in it.
			writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "env:" + name + " " + why})
			return
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u+"/models", nil)
	// The same credential and scope inference uses (a project-scoped key may
	// list other models, or none, without its project).
	cred{key: key, org: strings.TrimSpace(in.Organization), project: strings.TrimSpace(in.Project)}.setAuth(req.Header)
	start := time.Now()
	resp, err := s.client.Do(req)
	latency := time.Since(start).Milliseconds()
	if err != nil {
		// The transport's error can quote what the server sent (a malformed
		// status line echoing the key): masked like every other error.
		writeJSON(w, http.StatusOK, map[string]any{"ok": false, "latency_ms": latency, "error": safeErr(err, key)})
		return
	}
	defer resp.Body.Close()
	raw, readErr := io.ReadAll(http.MaxBytesReader(nil, resp.Body, 8<<20))
	var listed []string
	decodeErr := readErr
	if decodeErr == nil {
		// Counted before it's read, and read by exact keys, by the rule
		// discovery uses (parseModelList): {} or an error object with a 200
		// is no list, not "0 models".
		var list modelList
		list, decodeErr = parseModelList(raw)
		listed = list.ids
	}
	if resp.StatusCode != http.StatusOK {
		writeJSON(w, http.StatusOK, map[string]any{"ok": false, "latency_ms": latency, "status": resp.StatusCode,
			"error": fmt.Sprintf("backend answered HTTP %d", resp.StatusCode)})
		return
	}
	models := []string{}
	dropped := 0
	for _, id := range listed {
		switch {
		case id == "":
		case !usableModelID(id, maskable(key)) || len(models) >= maxDiscovered:
			dropped++ // the same rule as discovery: never show the backend's key
		default:
			models = append(models, id)
		}
	}
	sort.Strings(models)
	res := map[string]any{"ok": true, "latency_ms": latency, "status": resp.StatusCode, "models": models}
	switch {
	case decodeErr != nil:
		res["warning"] = "connected, but the model list could not be read"
		if readErr == nil {
			res["warning"] = "connected, but the answer isn't a model list (" + decodeErr.Error() + ")" // a fixed phrase, not the backend's text
		}
	case dropped > 0:
		res["warning"] = fmt.Sprintf("%d model IDs left out (too long, control characters, or containing the backend's key)", dropped)
	}
	writeJSON(w, http.StatusOK, res)
}

// handleMetrics returns one entry per inference server (backends sharing a
// server are merged) with its engine snapshot and 1-hour history.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	type serverView struct {
		URL        string         `json:"url"`
		MetricsURL string         `json:"metrics_url"`
		Mode       string         `json:"mode"`
		Routes     []string       `json:"routes"`
		Snapshot   EngineSnapshot `json:"snapshot"`
		History    []HistPoint    `json:"history"`
		Inflight   int64          `json:"router_inflight"`
	}
	var out []*serverView
	byState := map[*engineState]*serverView{}
	counted := map[*Backend]bool{} // aliases share a Backend: count its in-flight once
	for _, rt := range s.router.Load().routes {
		for _, b := range rt.Backends {
			e := b.eng.Load()
			if e == nil {
				continue
			}
			v := byState[e]
			if v == nil {
				snap, hist, mode, murl := e.snapshot()
				v = &serverView{URL: b.URL, MetricsURL: murl, Mode: mode, Snapshot: snap, History: hist}
				if v.History == nil {
					v.History = []HistPoint{}
				}
				byState[e] = v
				out = append(out, v)
			}
			if !counted[b.Backend] {
				counted[b.Backend] = true
				v.Inflight += b.inflight.Load()
			}
			if len(v.Routes) == 0 || v.Routes[len(v.Routes)-1] != rt.Name {
				v.Routes = append(v.Routes, rt.Name)
			}
		}
	}
	if out == nil {
		out = []*serverView{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"servers": out, "scrape_seconds": int(scrapeEvery.Seconds())})
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// playgroundKey is the identity the admin playground runs as: no quotas, all
// models, usage recorded under a clearly labelled name.
var playgroundKey = &Key{ID: "playground", Name: "admin · playground"}

// handlePlayground proxies /admin/v1/... like /v1/... with the admin key and
// adds routing details as response headers.
func (s *Server) handlePlayground(w http.ResponseWriter, r *http.Request) {
	noteAction(r, "playground", "/v1/"+r.PathValue("path")) // what was asked isn't logged
	r.URL.Path = "/v1/" + r.PathValue("path")
	rt, unpin := s.useRouter()
	defer unpin()
	s.proxy(w, r, playgroundKey, rt, true)
}

func (s *Server) handlePlaygroundModels(w http.ResponseWriter, r *http.Request) {
	s.listModels(w, playgroundKey, s.router.Load())
}

func upperFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

func constantEq(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }

// keepStateDomains gives a backend saved without state_domain the one it had
// (same model, same URL): an editor that doesn't know the field (an older
// dashboard, a script) mustn't move the account's stored state out of the
// ownership check's reach. Removing one is a config.json edit.
func keepStateDomains(models, prev []ModelConfig) {
	had := map[[2]string]string{}
	for _, m := range prev {
		for _, b := range m.Backends {
			if b.StateDomain != "" {
				had[[2]string{m.Name, strings.TrimRight(strings.TrimSpace(b.URL), "/")}] = b.StateDomain
			}
		}
	}
	for i := range models {
		for j := range models[i].Backends {
			b := &models[i].Backends[j]
			if b.StateDomain == "" {
				b.StateDomain = had[[2]string{strings.TrimSpace(models[i].Name), b.URL}]
			}
		}
	}
}

// Expensive admin work has budgets of its own, apart from inference
// (max_inflight): backend probes (outbound connections), history searches
// (disk scans), Advisor analyses (a full-window pass) and Prometheus
// rendering; body-log reads and usage reports (file scans and
// aggregation); alert tests (an outbound call). A burst of them from a dashboard or a script waits up to
// adminWait for room, then gets 503 admin_busy; inference isn't affected.
// Health, readiness, the UI and cheap admin calls aren't limited. (Vars for
// tests.)
var (
	probeGate    = newGate(4)
	searchGate   = newGate(2)
	insightsGate = newGate(2)
	promGate     = newGate(4)
	bodiesGate   = newGate(2)
	usageGate    = newGate(2)
	alertGate    = newGate(1)
	adminWait    = 5 * time.Second
)

// adminLimit runs h within g's budget (see probeGate).
func adminLimit(g gate, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !g.enterWithin(r.Context(), adminWait) {
			rejectEarly(w, r)
			w.Header().Set("Retry-After", "2")
			apiError(w, http.StatusServiceUnavailable, "api_error", "admin_busy", "The router is already running as many of these as it allows at once. Retry shortly.")
			return
		}
		defer g.leave()
		h(w, r)
	}
}
