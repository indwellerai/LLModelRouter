package main

// The admin action log: who changed what, when and from
// where. Every change made through the admin API (keys, config, reloads,
// acknowledgements, sign-ins, ...), by the CLI (key commands) and to
// keys.json by hand is one JSON line in data_dir/admin-actions.jsonl. Secrets
// never go in it: no tokens, hashes, API keys or env values, and config
// changes are named, not shown.

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	actionsFile   = "admin-actions.jsonl"
	actionsPrev   = "admin-actions.1.jsonl"
	maxActionLine = 64 << 10 // an entry's line at most (details are names, not content)
)

// actionsMaxSize: past this the file moves to actionsPrev (one kept). A var
// for tests.
var actionsMaxSize int64 = 10 << 20

// actionEntry is one line of the log.
type actionEntry struct {
	Time   time.Time      `json:"time"`
	Actor  string         `json:"actor"`          // "admin key", "session 3f9a1c", "cli", "keys.json edited on disk"
	Role   string         `json:"role,omitempty"` // admin or viewer, for dashboard sign-ins
	IP     string         `json:"ip,omitempty"`
	Action string         `json:"action"` // key.create, config.save, signin, ...
	Target string         `json:"target,omitempty"`
	Detail map[string]any `json:"detail,omitempty"`
	OK     bool           `json:"ok"`
	Status int            `json:"status,omitempty"` // the answer's HTTP status, for API actions
	Error  string         `json:"error,omitempty"`
}

var actionsMu sync.Mutex // serializes this process's appends (the file lock covers other processes)

// appendAction adds e to dataDir's log, synced: an action the router says
// it took is on record after a power loss too. The log moves aside past
// actionsMaxSize.
func appendAction(dataDir string, e actionEntry) error {
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	e.Time = e.Time.UTC().Truncate(time.Millisecond)
	line, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if len(line) > maxActionLine {
		e.Detail = map[string]any{"truncated": true}
		if line, err = json.Marshal(e); err != nil {
			return err
		}
	}
	line = append(line, '\n')
	actionsMu.Lock()
	defer actionsMu.Unlock()
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(dataDir, actionsFile)
	if unlock, err := lockFile(path + ".lock"); err == nil {
		defer unlock()
	} // without file locks (some platforms) this process's mutex still orders its own lines
	if st, err := os.Stat(path); err == nil && st.Size()+int64(len(line)) > actionsMaxSize {
		if err := os.Rename(path, filepath.Join(dataDir, actionsPrev)); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(line); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// readActions returns the log's entries newest first: at most limit, before
// a time (zero: any), whose action starts with action ("" any), and that
// mention q (actor, IP, target or details; "" any).
func readActions(dataDir string, limit int, before time.Time, action, q string) ([]actionEntry, error) {
	var all []actionEntry
	for _, name := range []string{actionsPrev, actionsFile} {
		f, err := os.Open(filepath.Join(dataDir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64<<10), maxActionLine+1)
		for sc.Scan() {
			var e actionEntry
			if json.Unmarshal(sc.Bytes(), &e) != nil {
				continue // a torn last line (a crash mid-write)
			}
			all = append(all, e)
		}
		f.Close()
	}
	// Newest first: by time, and entries of the same millisecond in the
	// reverse of the order they were written.
	slices.Reverse(all)
	sort.SliceStable(all, func(i, j int) bool { return all[i].Time.After(all[j].Time) })
	q = strings.ToLower(q)
	out := []actionEntry{}
	for _, e := range all {
		if !before.IsZero() && !e.Time.Before(before) {
			continue
		}
		if action != "" && !strings.HasPrefix(e.Action, action) {
			continue
		}
		if q != "" {
			d, _ := json.Marshal(e.Detail)
			hay := strings.ToLower(e.Actor + " " + e.IP + " " + e.Target + " " + e.Action + " " + string(d))
			if !strings.Contains(hay, q) {
				continue
			}
		}
		out = append(out, e)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// actionNote is what an admin request did, filled by its handler (noteAction)
// and written by the admin wrapper once the answer's status is known.
type actionNote struct {
	actor, role, ip string
	action, target  string
	detail          map[string]any
	skip            bool // the handler logged it itself
}

type actionCtxKey struct{}

// noteAction names the change an admin request makes; the admin wrapper logs
// it with the answer's status. detail may be added to later (setActionDetail).
func noteAction(r *http.Request, action, target string) {
	if n, ok := r.Context().Value(actionCtxKey{}).(*actionNote); ok {
		n.action, n.target = action, target
	}
}

// setActionDetail adds a detail to the request's noted action.
func setActionDetail(r *http.Request, k string, v any) {
	if n, ok := r.Context().Value(actionCtxKey{}).(*actionNote); ok {
		if n.detail == nil {
			n.detail = map[string]any{}
		}
		n.detail[k] = v
	}
}

// setActionTarget replaces the noted action's target (known only once done).
func setActionTarget(r *http.Request, target string) {
	if n, ok := r.Context().Value(actionCtxKey{}).(*actionNote); ok {
		n.target = target
	}
}

// credActor names who a credential is without revealing it: the admin key,
// or a session by a short hash of its token.
func credActor(cred, role string, session bool) string {
	if !session {
		if role == roleViewer {
			return "viewer key"
		}
		return "admin key"
	}
	h := sha256.Sum256([]byte(cred))
	who := "session "
	if role == roleViewer {
		who = "viewer session "
	}
	return who + hex.EncodeToString(h[:3])
}

// actionWriter records an admin answer's status for the log.
type actionWriter struct {
	http.ResponseWriter
	status int
}

func (a *actionWriter) WriteHeader(code int) {
	if a.status == 0 {
		a.status = code
	}
	a.ResponseWriter.WriteHeader(code)
}

func (a *actionWriter) Write(p []byte) (int, error) {
	if a.status == 0 {
		a.status = http.StatusOK
	}
	return a.ResponseWriter.Write(p)
}

func (a *actionWriter) Flush() { _ = http.NewResponseController(a.ResponseWriter).Flush() }

func (a *actionWriter) Unwrap() http.ResponseWriter { return a.ResponseWriter }

// withAction runs an admin handler that may change something (any method but
// GET and HEAD) with an action note, and logs the note it leaves.
func (s *Server) withAction(h http.HandlerFunc, w http.ResponseWriter, r *http.Request, actor, role string) {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		h(w, r)
		return
	}
	n := &actionNote{actor: actor, role: role, ip: s.clientIP(r)}
	aw := &actionWriter{ResponseWriter: w}
	h(aw, r.WithContext(context.WithValue(r.Context(), actionCtxKey{}, n)))
	if n.action == "" || n.skip {
		return
	}
	status := cmpOr(aw.status, http.StatusOK)
	s.logAction(actionEntry{Actor: n.actor, Role: n.role, IP: n.ip, Action: n.action, Target: n.target,
		Detail: n.detail, OK: status < 400, Status: status})
}

func cmpOr(a, b int) int {
	if a != 0 {
		return a
	}
	return b
}

// logAction appends e to the log; a failure is logged (at most once a
// minute) and counted, and never fails the action itself, which is done.
func (s *Server) logAction(e actionEntry) {
	if err := appendAction(s.cfg.Load().DataDir, e); err != nil {
		s.actionErrs.Add(1)
		if now := time.Now().Unix(); s.actionWarn.Swap(now) < now-60 {
			log.Printf("admin action log: %v (the action itself was done: %s %s)", err, e.Action, e.Target)
		}
	}
}

// signinFails counts failed dashboard sign-ins per address between log
// lines: at most one line a minute per address says how many there were.
type signinFails struct {
	mu   sync.Mutex
	seen map[string]*signinFail
}

type signinFail struct {
	n      int
	logged time.Time
}

// note counts a failed sign-in from ip, and reports how many to log now
// (0: not yet; the next line includes them).
func (f *signinFails) note(ip string, now time.Time) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.seen == nil {
		f.seen = map[string]*signinFail{}
	}
	if len(f.seen) > 10000 {
		for k, v := range f.seen {
			if now.Sub(v.logged) > time.Minute {
				delete(f.seen, k)
			}
		}
	}
	e := f.seen[ip]
	if e == nil {
		e = &signinFail{}
		f.seen[ip] = e
	}
	e.n++
	if now.Sub(e.logged) < time.Minute {
		return 0
	}
	n := e.n
	e.n, e.logged = 0, now
	return n
}

// handleActions answers GET /admin/actions: the log, newest first.
// ?limit (default 100, at most 1000), ?before (RFC 3339), ?action (a
// prefix: "key", "config.save"), ?q (text anywhere in an entry).
func (s *Server) handleActions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 100
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_limit", "limit must be a positive whole number.")
			return
		}
		limit = min(n, 1000)
	}
	var before time.Time
	if v := q.Get("before"); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_before", "before must be an RFC 3339 time.")
			return
		}
		before = t
	}
	out, err := readActions(s.cfg.Load().DataDir, limit, before, q.Get("action"), q.Get("q"))
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "actions_unreadable", "The admin action log can't be read: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"actions": out})
}

// keyChanges is what an update changed on a key, old → new, by field name
// (never its hashes).
func keyChanges(old, cur Key) map[string]any {
	out := map[string]any{}
	add := func(name string, a, b any) {
		ja, _ := json.Marshal(a)
		jb, _ := json.Marshal(b)
		if string(ja) != string(jb) {
			out[name] = map[string]any{"from": a, "to": b}
		}
	}
	add("name", old.Name, cur.Name)
	add("models", old.Models, cur.Models)
	add("max_concurrent", old.MaxConcurrent, cur.MaxConcurrent)
	add("daily_tokens", old.DailyTokens, cur.DailyTokens)
	add("monthly_tokens", old.MonthlyTokens, cur.MonthlyTokens)
	add("rpm", old.RPM, cur.RPM)
	add("log_bodies", old.LogBodies, cur.LogBodies)
	add("priority", old.Priority, cur.Priority)
	add("expires", old.Expires, cur.Expires)
	add("allowed_ips", old.AllowedIPs, cur.AllowedIPs)
	add("batches", old.Batches, cur.Batches)
	return out
}

// keySummary is a new or revoked key's settings for the log (no hash).
func keySummary(k Key) map[string]any {
	out := map[string]any{"id": k.ID, "prefix": k.Prefix}
	if len(k.Models) > 0 {
		out["models"] = k.Models
	}
	for name, v := range map[string]int64{"max_concurrent": int64(k.MaxConcurrent), "daily_tokens": k.DailyTokens,
		"monthly_tokens": k.MonthlyTokens, "rpm": int64(k.RPM)} {
		if v != 0 {
			out[name] = v
		}
	}
	if k.Priority != "" {
		out["priority"] = k.Priority
	}
	if k.Expires != nil {
		out["expires"] = k.Expires
	}
	if len(k.AllowedIPs) > 0 {
		out["allowed_ips"] = k.AllowedIPs
	}
	if k.LogBodies {
		out["log_bodies"] = true
	}
	if k.Batches {
		out["batches"] = true
	}
	return out
}

// configChanges names what changed between two configs: the models added,
// removed and changed, and the other settings changed (by name only: a
// setting's value may be a secret).
func configChanges(before, after *Config) map[string]any {
	out := map[string]any{}
	top := func(c *Config) map[string]json.RawMessage {
		m := map[string]json.RawMessage{}
		if b, err := json.Marshal(c); err == nil {
			_ = json.Unmarshal(b, &m)
		}
		delete(m, "models")
		return m
	}
	tb, ta := top(before), top(after)
	var settings []string
	for k, v := range ta {
		if string(tb[k]) != string(v) {
			settings = append(settings, k)
		}
	}
	for k := range tb {
		if _, ok := ta[k]; !ok {
			settings = append(settings, k)
		}
	}
	models := func(c *Config) map[string]string {
		m := map[string]string{}
		for _, mc := range c.Models {
			b, _ := json.Marshal(mc)
			m[mc.Name] = string(b)
		}
		return m
	}
	mb, ma := models(before), models(after)
	var added, removed, changed []string
	for name, v := range ma {
		switch old, ok := mb[name]; {
		case !ok:
			added = append(added, name)
		case old != v:
			changed = append(changed, name)
		}
	}
	for name := range mb {
		if _, ok := ma[name]; !ok {
			removed = append(removed, name)
		}
	}
	for k, v := range map[string][]string{"settings": settings, "models_added": added, "models_removed": removed, "models_changed": changed} {
		if len(v) > 0 {
			slices.Sort(v)
			out[k] = v
		}
	}
	return out
}

// cliAction logs a key command run from the CLI (actor "cli"). The data
// directory is the config's; without one the action isn't logged, and says so.
func cliAction(cfgPath string, e actionEntry) {
	dir := absDir(configDataDir(cfgPath))
	if dir == "" {
		return
	}
	e.Actor = "cli"
	if err := appendAction(dir, e); err != nil {
		fmt.Fprintf(os.Stderr, "warning: the change was made, but the admin action log couldn't be written: %v\n", err)
	}
}
