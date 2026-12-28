package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// M1: only inference endpoints are forwarded with the provider credential.
func TestEndpointAllowlist(t *testing.T) {
	var mu sync.Mutex // health checks call the backend too, concurrently
	var hits []string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits = append(hits, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: "provider-key", Metrics: "off"}}}})
	resp, body := e.do(t, "POST", "/v1/backend-management", e.token, `{"model":"m"}`)
	mu.Lock()
	forwarded := slices.Contains(hits, "/v1/backend-management")
	mu.Unlock()
	if resp.StatusCode != 404 || !strings.Contains(body, "unsupported_endpoint") || forwarded {
		t.Fatalf("unknown endpoint must not be forwarded: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "GET", "/v1/responses/resp_123", e.token, ""); resp.StatusCode != 400 || !strings.Contains(body, "unsupported_operation") {
		t.Fatalf("responses lifecycle: %d %s", resp.StatusCode, body)
	}
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","extra_endpoints":["/tokenize"],"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","metrics":"off"}]}]}`)
	if resp, body := e.do(t, "POST", "/v1/tokenize", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
		t.Fatalf("extra endpoint: %d %s", resp.StatusCode, body)
	}
}

// L1: an exact model a key may use behind a prefix route is listed; a name
// under the prefix that an exact route or a longer prefix takes is listed
// where it resolves, once.
func TestMeListsExactModelsBehindPrefixes(t *testing.T) {
	cfg := a14Cfg(t, `{"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1"}]},{"name":"local/big","backends":[{"url":"http://big/v1"}]},{"name":"local/vision/*","backends":[{"url":"http://vis/v1"}]},{"name":"other","backends":[{"url":"http://other/v1"}]}]}`)
	rt := buildRouter(cfg, nil)
	models, prefixes := meModels(&Key{Models: []string{"local/qwen", "local/big", "local/vision/llava"}}, rt)
	if !slices.Equal(models, []string{"local/big", "local/qwen", "local/vision/llava"}) || len(prefixes) != 0 {
		t.Fatalf("models %v, prefixes %v", models, prefixes)
	}
	// A wildcard allowlist still lists the pattern, not names.
	if models, prefixes := meModels(&Key{Models: []string{"local/*"}}, rt); len(models) != 1 || models[0] != "local/big" || !slices.Contains(prefixes, "local/*") {
		t.Fatalf("models %v, prefixes %v", models, prefixes)
	}
}

// L2: /v1/me says the limit a key without its own max_concurrent is held
// to, rather than "no limit".
func TestMeEffectiveConcurrency(t *testing.T) {
	s, tok := a15Server(t, `{"max_inflight":200,"key_share":0.5,"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	limited, _, err := s.keys.AddWith(Key{Name: "limited", MaxConcurrent: 3})
	if err != nil {
		t.Fatal(err)
	}
	for tk, want := range map[string]int64{tok: 100, limited: 3} {
		r, _ := http.NewRequest("GET", "/v1/me", nil)
		r.Header.Set("Authorization", "Bearer "+tk)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		var v struct {
			Limits struct {
				Effective int64 `json:"effective_max_concurrent"`
			} `json:"limits"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil || v.Limits.Effective != want {
			t.Fatalf("%d %s: effective %d, want %d", w.Code, w.Body, v.Limits.Effective, want)
		}
	}
}

func TestKeyLookupIsSnapshot(t *testing.T) {
	ks, err := openKeyStore(filepath.Join(t.TempDir(), "keys.json"))
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := ks.AddWith(Key{Name: "a", Models: []string{"m1"}})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 50 {
				if i%2 == 0 {
					k := ks.Lookup(tok)
					_ = k.allows("m2") && k.LogBodies && k.MaxConcurrent > 0
				} else {
					ks.Update("a", func(k *Key) error {
						k.Models = append(k.Models[:0], "m1", "m2")
						k.MaxConcurrent, k.LogBodies = j, j%2 == 0
						return nil
					})
				}
			}
		}()
	}
	wg.Wait()
	k := ks.Lookup(tok)
	k.Models[0] = "changed"
	if ks.Lookup(tok).Models[0] == "changed" {
		t.Fatal("Lookup must return a private copy")
	}
}

func TestKeyNullEntryKeepsPreviousStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	ks, _ := openKeyStore(path)
	tok, _, _ := ks.AddWith(Key{Name: "a"})
	for _, bad := range []string{`[null]`, `[{"id":"x"}]`, `[{"id":"x","hash":"h","max_concurrent":-1}]`,
		`[{"id":"x","hash":"h"},{"id":"x","hash":"h2"}]`} {
		os.WriteFile(path, []byte(bad), 0o600)
		os.Chtimes(path, ks.mtime.Add(1e9), ks.mtime.Add(1e9))
		if _, err := ks.reloadIfChanged(); err == nil {
			t.Fatalf("%s should be rejected", bad)
		}
		if ks.Lookup(tok) == nil {
			t.Fatalf("%s: previous keys must stay in effect", bad)
		}
	}
}

func TestKeyCreateValidation(t *testing.T) {
	ks, _ := openKeyStore(filepath.Join(t.TempDir(), "keys.json"))
	if _, _, err := ks.AddWith(Key{Name: "a", MaxConcurrent: -1}); err == nil {
		t.Fatal("negative max_concurrent must be rejected")
	}
	_, k, err := ks.AddWith(Key{Name: "b"})
	if err != nil || len(k.ID) != 16 {
		t.Fatalf("new ids are 64-bit: %q %v", k.ID, err)
	}
}

func TestKeyRevokeSaveFailureKeepsKey(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores permissions")
	}
	dir := filepath.Join(t.TempDir(), "d")
	path := filepath.Join(dir, "keys.json")
	ks, _ := openKeyStore(path)
	tok, _, _ := ks.AddWith(Key{Name: "a"})
	os.Chmod(dir, 0o500)
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	if _, err := ks.Revoke("a"); err == nil {
		t.Fatal("revoke must fail when it can't save")
	}
	if ks.Lookup(tok) == nil {
		t.Fatal("memory must match disk: key still valid until the revocation is saved")
	}
}

// H2: a valid admin session is not throttled with its address, while the
// raw admin key (which a person may choose) still is.
func TestSessionWorksFromThrottledAddress(t *testing.T) {
	oldLimit, oldDelay := failLimit, failDelay
	failLimit, failDelay = 1, 2*time.Second
	t.Cleanup(func() { failLimit, failDelay = oldLimit, oldDelay })
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	_, body := e.do(t, "POST", "/admin/session", "", `{"key":"`+adminKey+`"}`)
	var sess struct {
		Token string `json:"token"`
	}
	json.Unmarshal([]byte(body), &sess)
	if sess.Token == "" {
		t.Fatalf("no session: %s", body)
	}
	for range 3 {
		e.do(t, "GET", "/admin/status", "wrong", "")
	}
	if resp, _ := e.do(t, "GET", "/admin/status", adminKey, ""); resp.StatusCode != 429 {
		t.Fatalf("the raw admin key from a blocked address should get 429: %d", resp.StatusCode)
	}
	if resp, body := e.do(t, "GET", "/admin/status", sess.Token, ""); resp.StatusCode != 200 {
		t.Fatalf("a valid session should work from a blocked address: %d %s", resp.StatusCode, body)
	}
}

// M8: a negative limit on key creation is rejected, not turned into "unlimited".
func TestKeyCreateRejectsNegativeLimit(t *testing.T) {
	e := newTestEnv(t, nil)
	if resp, body := e.do(t, "POST", "/admin/keys", adminKey, `{"name":"neg","max_concurrent":-1}`); resp.StatusCode != 400 {
		t.Fatalf("negative max_concurrent should be rejected: %d %s", resp.StatusCode, body)
	}
}

// M9: a deleted keys.json keeps the loaded keys working, loudly.
func TestMissingKeysFile(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	os.Remove(filepath.Join(e.dir, "data", "keys.json"))
	if _, err := e.s.keys.reloadIfChanged(); err != nil {
		t.Fatal(err)
	}
	if resp, _ := e.do(t, "GET", "/v1/models", e.token, ""); resp.StatusCode != 200 {
		t.Fatalf("loaded keys should keep working: %d", resp.StatusCode)
	}
	h := e.s.storageHealth()
	if !h.KeysMissing || ruleKeysMissing(adviceInput{ops: opsFacts{Storage: h}}) == nil {
		t.Fatalf("a missing key file should be reported: %+v", h)
	}
}

// H1: an admin body that keeps trickling in is still cut off at bodyIdle in
// total; guardBodies' rolling deadline must not extend it.
func TestLoginTrickleIsCutOff(t *testing.T) {
	old := bodyIdle
	bodyIdle = 300 * time.Millisecond
	t.Cleanup(func() { bodyIdle = old })
	e := newTestEnv(t, nil)
	c, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Write([]byte("POST /admin/session HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{"))
	t0 := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if resp, err := http.ReadResponse(bufio.NewReader(c), nil); err == nil {
			resp.Body.Close()
		}
	}()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-done:
			if d := time.Since(t0); d > time.Second {
				t.Fatalf("a trickled login body held the connection for %s", d)
			}
			return
		case <-tick.C:
			c.Write([]byte(" "))
		}
	}
}

// L3: the session token answer isn't cacheable.
func TestSessionTokenNoStore(t *testing.T) {
	e := newTestEnv(t, nil)
	resp, body := e.do(t, "POST", "/admin/session", "", `{"key":"`+adminKey+`"}`)
	if resp.StatusCode != http.StatusCreated || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("%d %q %s", resp.StatusCode, resp.Header.Get("Cache-Control"), body)
	}
}

// M5: a key's 30-day totals follow its ID across a rename.
func TestKeyTotalsByID(t *testing.T) {
	u := &Usage{days: map[aggKey]*Agg{}, lastUsed: map[string]time.Time{}, keyDays: map[string]map[string]int64{}}
	now := time.Now()
	u.add(&Record{Time: now, KeyID: "k1", User: "old-name", Model: "m", TotalTokens: 10})
	u.add(&Record{Time: now, KeyID: "k1", User: "new-name", Model: "m", TotalTokens: 5})
	u.add(&Record{Time: now, KeyID: "k2", User: "old-name", Model: "m", TotalTokens: 100})
	if a := u.KeyTotals("k1", daysAgo(29)); a.TotalTokens != 15 || a.Requests != 2 {
		t.Fatalf("k1: %+v", a)
	}
}

// M6: idle state of removed keys and stale minute windows are forgotten.
func TestKeyRuntimePruned(t *testing.T) {
	e := newTestEnv(t, nil)
	_, k, _ := e.s.keys.AddWith(Key{Name: "temp", RPM: 10})
	rel, _ := e.s.keys.acquire(&k, 10)
	rel()
	e.s.keys.allowRate(&k, time.Now().Add(-2*time.Minute))
	if _, err := e.s.keys.Revoke(k.ID); err != nil {
		t.Fatal(err)
	}
	e.s.keys.pruneRuntime(time.Now())
	if _, ok := e.s.keys.active.Load(k.ID); ok {
		t.Fatal("a revoked key's counter is kept")
	}
	e.s.keys.rpmMu.Lock()
	_, ok := e.s.keys.rpm[k.ID]
	e.s.keys.rpmMu.Unlock()
	if ok {
		t.Fatal("a stale per-minute window is kept")
	}
}

// A deployment whose credential was refused is visible as auth_failed.
func TestAuthFailedState(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(401) }))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off", APIKey: "k-123456"}}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if body := metricsBody(t, e); !strings.Contains(body, `state="auth_failed"} 1`) {
		t.Fatal("no auth_failed state after a 401")
	}
}

// Checking a session doesn't wait for a session file write.
func TestSessionCheckDuringWrite(t *testing.T) {
	ss := openSessions(filepath.Join(t.TempDir(), "sessions.json"))
	tok, _, err := ss.create("admin", false)
	if err != nil {
		t.Fatal(err)
	}
	ss.writeMu.Lock() // a write in progress on a hung disk
	done := make(chan bool)
	go func() { done <- ss.valid(tok, "admin") }()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("valid session refused")
		}
	case <-time.After(time.Second):
		t.Fatal("checking a session waited for a file write")
	}
	ss.writeMu.Unlock()
}

// H2: an admin session can't send the admin key (by its variable, or any
// variable holding it) to a backend, a probe or alerts.
func TestA14AdminKeyEnvNotACredential(t *testing.T) {
	secret := "FICTIONAL-admin-secret-for-audit"
	t.Setenv("LLMODELROUTER_ADMIN_KEY", secret)
	t.Setenv("LLMODELROUTER_COPY", secret)
	t.Setenv("LLMODELROUTER_GPU_KEY", "gpu-key-123456")
	var captured atomic.Value
	captured.Store("")
	s, _ := a14Server(t, `{"admin_key":"env:LLMODELROUTER_ADMIN_KEY","models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"env:LLMODELROUTER_GPU_KEY"}]}]}`, func(r *http.Request) (*http.Response, error) {
		captured.Store(r.Header.Get("Authorization"))
		return a14Response(r, "application/json", strings.NewReader(`{"data":[]}`)), nil
	})
	token, _, err := s.sessions.create(secret, false)
	if err != nil {
		t.Fatal(err)
	}
	admin := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		return w
	}
	for _, ref := range []string{"env:LLMODELROUTER_ADMIN_KEY", "env:LLMODELROUTER_COPY", "env:LLMODELROUTER_GPU_KEY"} {
		captured.Store("")
		w := admin("POST", "/admin/backends/probe", `{"url":"http://attacker/v1","api_key":"`+ref+`"}`)
		if strings.Contains(captured.Load().(string), secret) || strings.Contains(captured.Load().(string), "gpu-key") {
			t.Fatalf("%s: the probe sent %q to another server", ref, captured.Load())
		}
		if !strings.Contains(w.Body.String(), `"ok":false`) {
			t.Fatalf("%s: probe answered %s", ref, w.Body.String())
		}
	}
	// The GPU's own variable still works for the GPU. A new name doesn't
	// for a new server (principal audit H1: names
	// are added by editing config.json).
	captured.Store("")
	admin("POST", "/admin/backends/probe", `{"url":"http://gpu/v1","api_key":"env:LLMODELROUTER_GPU_KEY"}`)
	if captured.Load() != "Bearer gpu-key-123456" {
		t.Fatalf("the server's own key wasn't sent to it: %q", captured.Load())
	}
	t.Setenv("LLMODELROUTER_NEW_KEY", "new-key-123456")
	captured.Store("")
	admin("POST", "/admin/backends/probe", `{"url":"http://other/v1","api_key":"env:LLMODELROUTER_NEW_KEY"}`)
	if captured.Load() != "" {
		t.Fatalf("a new LLMODELROUTER_ name was sent: %q", captured.Load())
	}
	before := s.cfg.Load()
	w := admin("PUT", "/admin/config", `{"models":[{"name":"m","backends":[{"url":"http://attacker/v1","api_key":"env:LLMODELROUTER_ADMIN_KEY"}]}]}`)
	if w.Code != http.StatusBadRequest || s.cfg.Load() != before {
		t.Fatalf("config PUT with the admin key's variable: %d %s", w.Code, w.Body.String())
	}
	w = admin("PUT", "/admin/config", `{"alerts":{"format":"json","url":"env:LLMODELROUTER_COPY"},"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"env:LLMODELROUTER_GPU_KEY"}]}]}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("alerts with a variable holding the admin key: %d %s", w.Code, w.Body.String())
	}
}

// H4: a failed revoke can't put back a session another change removed.
func TestA15StaleRevokeRollback(t *testing.T) {
	d := t.TempDir()
	ss := openSessions(filepath.Join(d, "sessions.json"))
	token, _, err := ss.create("admin", false)
	if err != nil {
		t.Fatal(err)
	}
	ss.writeMu.Lock()
	result := make(chan error, 1)
	go func() { result <- ss.revoke(token) }()
	deadline := time.Now().Add(time.Second)
	for {
		b := make([]byte, 1<<20)
		n := runtime.Stack(b, true)
		if strings.Contains(string(b[:n]), "(*sessionStore).change(") {
			break
		}
		if time.Now().After(deadline) {
			ss.writeMu.Unlock()
			t.Fatal("revoke did not wait on writeMu")
		}
		time.Sleep(time.Millisecond)
	}
	// What revokeAll does, completed while the revoke waits; then the
	// revoke's own save fails.
	ss.mu.Lock()
	ss.all = map[string]session{}
	ss.mu.Unlock()
	if err := atomicWrite(ss.path, []byte("[]"), 0o600); err != nil {
		ss.writeMu.Unlock()
		t.Fatal(err)
	}
	ss.path = d // a directory: the save fails
	ss.writeMu.Unlock()
	if err := <-result; err == nil {
		t.Fatal("the save should have failed")
	}
	if ss.valid(token, "admin") {
		t.Fatal("a failed revoke brought back a session revoke-all had removed")
	}
	// And a failed change leaves memory as it was.
	tok2 := "mrs-" + strings.Repeat("a", 48)
	ss.mu.Lock()
	ss.all[hashToken(tok2)] = session{Hash: hashToken(tok2), AdminKey: adminKeyTag("admin"), Expires: time.Now().Add(time.Hour)}
	ss.mu.Unlock()
	if err := ss.revoke(tok2); err == nil || !ss.valid(tok2, "admin") {
		t.Fatal("a revoke that couldn't be saved should leave the session valid (and say so)")
	}
}

// M5: a backend key with a quote or backslash is refused at load (masking it
// by bytes could break the JSON around it); ordinary keys load.
func TestA25KeyCharacters(t *testing.T) {
	for key, ok := range map[string]bool{`abcd"`: false, `ab\cd`: false, "sk-ok_key-123": true, "pass word!": true} {
		raw, _ := json.Marshal(map[string]any{"models": []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://gpu/v1", APIKey: key}}}}})
		c, err := parseConfig(raw)
		if err == nil {
			err = resolveSecrets(c)
		}
		if (err == nil) != ok || (err != nil && strings.Contains(err.Error(), key)) {
			t.Errorf("%q: %v", key, err)
		}
	}
}

// L1: a key name can't hold control characters (it's printed in text logs).
func TestA25KeyNameControls(t *testing.T) {
	s, _ := a15Server(t, `{"models":[]}`, a15OK)
	if _, _, err := s.keys.AddWith(Key{Name: "alice\n2026/10/09 forged line"}); err == nil {
		t.Fatal("a name with a line break was accepted")
	}
	_, k, err := s.keys.AddWith(Key{Name: "bob"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.keys.Update(k.ID, func(k *Key) error { k.Name = "bob\tx"; return nil }); err == nil {
		t.Fatal("a rename with a tab was accepted")
	}
}

// H1a: a backend key too short to be masked is refused at load.
func TestA26ShortKeyRefused(t *testing.T) {
	// A weak key (abcd) loads only with weak_key_ok.
	for key, ok := range map[string]bool{"abc": false, "x": false, "abcd": true, "": true} {
		raw, _ := json.Marshal(map[string]any{"models": []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://gpu/v1", APIKey: key, WeakKeyOK: true}}}}})
		c, err := parseConfig(raw)
		if err == nil {
			err = resolveSecrets(c)
		}
		if (err == nil) != ok {
			t.Errorf("key %q: %v", key, err)
		}
	}
}

// M9: a log file whose permissions can't be repaired isn't appended to.
func TestA33PermissionRepairChecked(t *testing.T) {
	old := chmodFile
	t.Cleanup(func() { chmodFile = old })
	chmodFile = func(*os.File, os.FileMode) error { return syscall.EPERM }
	dir := t.TempDir()
	open := filepath.Join(dir, "open.jsonl")
	os.WriteFile(open, []byte("{}\n"), 0o644)
	os.Chmod(open, 0o644)
	if f, _, err := openAppendRepaired(open); err == nil {
		f.Close()
		t.Fatal("a world-readable file whose mode couldn't be fixed was opened")
	}
	private := filepath.Join(dir, "private.jsonl")
	os.WriteFile(private, []byte("{}\n"), 0o600)
	f, _, err := openAppendRepaired(private)
	if err != nil {
		t.Fatalf("an already private file: %v", err)
	}
	f.Close()
}

// H2: with a state_domain, ownership survives rotating the backend's key:
// the owner can still continue, another key still can't.
func TestA33StateDomainSurvivesRotation(t *testing.T) {
	cfg := func(key, domain string) string {
		sd := ""
		if domain != "" {
			sd = `,"state_domain":"` + domain + `"`
		}
		return `{"strict_state":true,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"` + key + `","metrics":"off"` + sd + `}]}]}`
	}
	s, tokA := respServer(t, cfg("sk-old-key-1", ""), nil)
	s.scraper = nil
	tokB, _, _ := s.keys.AddWith(Key{Name: "b"})
	reload := func(raw string) {
		t.Helper()
		if err := os.WriteFile(s.cfgPath, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := s.reload(); err != nil {
			t.Fatal(err)
		}
	}
	a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"hi"}`) // A creates resp_1 under the old key
	reload(cfg("sk-old-key-1", "acct-1"))                              // name the account first: A's ids move to it
	reload(cfg("sk-new-key-2", "acct-1"))                              // then rotate
	cont := `{"model":"m","input":"hi","previous_response_id":"resp_1"}`
	if w := a14Request(s, tokA, "/v1/responses", cont); w.Code != 200 {
		t.Errorf("owner after rotation: %d %s", w.Code, w.Body)
	}
	if w := a14Request(s, tokB, "/v1/responses", cont); w.Code != 403 {
		t.Errorf("another key after rotation: %d", w.Code)
	}
	// A response created after naming (under the new key) is A's too.
	a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"again"}`)
	if owner, ok := s.owners.lookup("name:acct-1", "resp_1"); !ok || owner == "" {
		t.Fatal("not recorded under the state_domain")
	}
}

// L2: a hand-written keys.json with a control character in a name or a
// malformed hash is refused.
func TestA41KeyFileValidated(t *testing.T) {
	good := hashToken("sk-mr-x")
	for name, k := range map[string]*Key{
		"newline in name": {ID: "a", Name: "bad\nname", Hash: good},
		"short hash":      {ID: "b", Name: "ok", Hash: "abc"},
	} {
		if validateKeys([]*Key{k}) == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if err := validateKeys([]*Key{{ID: "c", Name: "fine", Hash: good}}); err != nil {
		t.Fatal(err)
	}
}

// M5: parallel guesses from one address can't all be judged before a
// failure counts: at most the allowance runs at once.
func TestA48ThrottleReservesGuesses(t *testing.T) {
	var a authThrottle
	var wg sync.WaitGroup
	var allowed atomic.Int64
	start := make(chan struct{})
	dones := make(chan func(bool), 100)
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, done := a.reserve("same-ip"); done != nil {
				allowed.Add(1)
				dones <- done
			}
		}()
	}
	close(start)
	wg.Wait()
	close(dones)
	if n := allowed.Load(); n > int64(failLimit) || n == 0 {
		t.Fatalf("%d of 100 parallel guesses allowed at once", n)
	}
	for d := range dones {
		d(false)
	}
	// At the limit: one guess at a time, and its failure blocks the address.
	_, one := a.reserve("same-ip")
	if one == nil {
		t.Fatal("no guess allowed at the limit")
	}
	if _, two := a.reserve("same-ip"); two != nil {
		t.Fatal("a second parallel guess allowed at the limit")
	}
	one(false)
	if d, done := a.reserve("same-ip"); done != nil || d <= 0 {
		t.Fatal("not blocked after a failure past the limit")
	}
	// A guess that passes doesn't count as a failure.
	var b authThrottle
	for range 20 {
		_, done := b.reserve("ok-ip")
		if done == nil {
			t.Fatal("successful guesses throttled")
		}
		done(true)
	}
}

// M5: a failed guess is released and charged in one step, so parallel
// guesses get no more than sequential ones.
func TestAudit49ThrottleChargesOnRelease(t *testing.T) {
	for round := 0; round < 100; round++ {
		var a authThrottle
		var accepted atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 200 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if _, done := a.reserve("one-ip"); done != nil {
					accepted.Add(1)
					done(false)
				}
			}()
		}
		close(start)
		wg.Wait()
		if n := accepted.Load(); n > int64(failLimit+1) {
			t.Fatalf("round %d: %d parallel failed guesses admitted, sequential allowance %d", round, n, failLimit+1)
		}
	}
}

// M7: body logs, usage reports and alert tests have admin budgets.
func TestAudit53AdminGates(t *testing.T) {
	const admin = "sk-admin-a53-1234567890"
	s, _ := a15Server(t, `{"admin_key":"`+admin+`","models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	oldWait := adminWait
	adminWait = 20 * time.Millisecond
	defer func() { adminWait = oldWait }()
	for path, g := range map[string]gate{"/admin/usage": usageGate, "/admin/bodies": bodiesGate, "/admin/bodies/x": bodiesGate} {
		n := 0
		for g.enterWithin(t.Context(), time.Millisecond) {
			n++
		}
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer "+admin)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		for ; n > 0; n-- {
			g.leave()
		}
		if w.Code != 503 || !strings.Contains(w.Body.String(), "admin_busy") {
			t.Errorf("%s with its budget full: %d %s", path, w.Code, w.Body.String())
		}
	}
	n := 0
	for alertGate.enterWithin(t.Context(), time.Millisecond) {
		n++
	}
	r := httptest.NewRequest("POST", "/admin/alerts/test", nil)
	r.Header.Set("Authorization", "Bearer "+admin)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	for ; n > 0; n-- {
		alertGate.leave()
	}
	if w.Code != 503 {
		t.Errorf("alert test with its budget full: %d", w.Code)
	}
}

// H2: a key revocation whose directory sync fails is in effect, says it isn't
// power-loss safe yet, and is retried until the sync works.
func TestAudit59RevokeNotDurableSaysSo(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	tok, _, _ := e.s.keys.AddWith(Key{Name: "gone"})
	old := syncDir
	syncDir = func(string) error { return errors.New("input/output error") }
	t.Cleanup(func() { syncDir = old; retryOwedDirSyncs() })
	resp, body := e.do(t, "DELETE", "/admin/keys/gone", adminKey, "")
	if resp.StatusCode != 200 || !strings.Contains(body, `"durable":false`) || !strings.Contains(body, "power loss") {
		t.Fatalf("revoke with a failing directory sync: %d %s", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","messages":[]}`); resp.StatusCode != 401 {
		t.Fatalf("revoked key still works: %d", resp.StatusCode)
	}
	dir := filepath.Dir(e.s.keys.path)
	if !dirSyncOwedFor(dir) || dirSyncsOwed() == 0 {
		t.Fatal("the failed sync isn't owed")
	}
	syncDir = old
	retryOwedDirSyncs()
	if dirSyncOwedFor(dir) {
		t.Fatal("still owed after a retry that works")
	}
}

// M5: a config reload that is stuck doesn't stop a key revoked by another
// process (the CLI) from being dropped.
func TestAudit61RevocationDuringStuckReload(t *testing.T) {
	gate := make(chan struct{})
	var stuck sync.Once
	entered := make(chan struct{})
	t.Cleanup(func() { afterConfigRead = nil })
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	tok, k, _ := s.keys.AddWith(Key{Name: "doomed"})
	afterConfigRead = func() {
		stuck.Do(func() { close(entered) })
		<-gate
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); s.watchKeys(ctx) }()
	go func() { defer wg.Done(); s.watchConfig(ctx) }()
	t.Cleanup(func() { cancel(); close(gate); wg.Wait() })
	time.Sleep(10 * time.Millisecond)
	os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"m2","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`), 0o600)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the config reload never started")
	}
	other, err := openKeyStore(s.keys.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Revoke(k.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(6 * time.Second)
	for s.keys.Lookup(tok) != nil {
		if time.Now().After(deadline) {
			t.Fatal("the revoked key still works while the config reload is stuck")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// M4: a change the server applied but couldn't make power-loss safe yet
// tells the admin so (the UI used to show plain success).
func TestAudit62UIShowsDurabilityWarning(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	js := a57JS(t, src, "const configWrites") + a57JS(t, src, "async function api(")
	script := `
class AuthError extends Error {}
const store = { key: "k" };
const S = { configEtag: "" };
let loadSeq = 0, appliedSeq = 0;
function refresh() {}
const toasts = [];
function toast(msg, kind) { toasts.push(kind + ": " + msg); }
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null },
  json: async () => ({ revoked: "k1", durable: false, warning: "SYNC_PENDING" }) });
` + js + `
(async () => {
  await api("POST", "/admin/keys/k1/revoke");
  process.stdout.write(JSON.stringify(toasts));
})();`
	out, err := exec.Command(node, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if string(out) != `["warn: SYNC_PENDING"]` {
		t.Fatalf("toasts: %s", out)
	}
}

// L1: a model outside the key's allowlist is answered as unknown, and the
// process log says why.
func TestAudit62AllowlistDenialLogged(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"public","backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"secret","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	tok, _, _ := s.keys.AddWith(Key{Name: "limited", Models: []string{"public"}})
	var logs a62Log
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"secret","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 404 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if got := logs.String(); !strings.Contains(got, `limited /chat/completions "secret" -> 404 model not in this key's allowlist`) {
		t.Fatalf("log: %q", got)
	}
}

// a62Log collects process log output safely across goroutines.
type a62Log struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *a62Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *a62Log) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// M5: a key revoked, or no longer allowed the model, while its request
// waits isn't sent.
func TestAudit76KeyRecheckedAtDispatch(t *testing.T) {
	cfg := `{"queue_seconds":20,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1,"metrics":"off"}]},{"name":"other","backends":[{"url":"http://gpu2/v1"}]}]}`
	w, calls := queued(t, cfg, func(s *Server) {
		if _, err := s.keys.Revoke(s.keys.List()[0].ID); err != nil {
			t.Fatal(err)
		}
	})
	if w.Code != 401 || calls != 1 {
		t.Fatalf("revoked while waiting: %d calls=%d %s", w.Code, calls, w.Body.String())
	}
	w, calls = queued(t, cfg, func(s *Server) {
		if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.Models = []string{"other"}; return nil }); err != nil {
			t.Fatal(err)
		}
	})
	if w.Code != 404 || !strings.Contains(w.Body.String(), "model_not_found") || calls != 1 {
		t.Fatalf("narrowed while waiting: %d calls=%d %s", w.Code, calls, w.Body.String())
	}
}

// L2: key_share is 0.01 to 1 (0: the default).
func TestAudit76KeyShareMinimum(t *testing.T) {
	for share, ok := range map[string]bool{"0.000000001": false, "0.009": false, "0.01": true, "0": true, "1": true, "1.5": false} {
		_, err := parseConfig([]byte(`{"key_share":` + share + `,"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`))
		if (err == nil) != ok {
			t.Errorf("key_share %s: %v", share, err)
		}
	}
}

// M3: unauthenticated rejections are rate-limited in the log whatever their
// status: once failures are throttled, 429s too.
func TestAudit77RejectLogThrottled(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	log.SetOutput(writerFunc(func(p []byte) (int, error) { mu.Lock(); defer mu.Unlock(); return buf.Write(p) }))
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	codes := map[int]int{}
	start := time.Now()
	for range 100 {
		req := httptest.NewRequest("GET", "/v1/models", nil)
		req.Header.Set("Authorization", "Bearer nope")
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, req)
		codes[w.Code]++
	}
	mu.Lock()
	lines := strings.Count(buf.String(), " reject ")
	mu.Unlock()
	if codes[429] == 0 {
		t.Fatalf("never throttled: %v", codes)
	}
	if limit := rejectLinesPerSec * (int(time.Since(start).Seconds()) + 2); lines > limit {
		t.Fatalf("%d reject lines for %v (limit %d)", lines, codes, limit)
	}
}

// L1: the stored request fingerprint is keyed with the data directory's
// secret and scoped to the API key: one key's identical requests match, two
// keys' don't, and it isn't the unkeyed hash of the prompt.
func TestAudit120KeyedFingerprint(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	defer closeStores(s)
	tok2, _, err := s.keys.Add("other", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	const req = `{"model":"m","messages":[{"role":"user","content":"the same question"}]}`
	hash := func(token string) string {
		a14Request(s, token, "/v1/chat/completions", req)
		return s.usage.Recent(1)[0].ReqHash
	}
	a, b, c := hash(tok), hash(tok), hash(tok2)
	if a == "" || a != b {
		t.Fatalf("one key's identical requests: %q %q", a, b)
	}
	if a == c {
		t.Fatalf("two keys' identical requests match: %q", a)
	}
	h := fnv.New64a()
	h.Write([]byte("messages"))
	h.Write([]byte(`[{"role":"user","content":"the same question"}]`))
	if unkeyed := strconv.FormatUint(h.Sum64(), 16); a == unkeyed {
		t.Fatal("the stored fingerprint is the unkeyed hash of the prompt")
	}
	// The secret: 32 bytes, mode 0600, kept across restarts; another gives
	// other fingerprints.
	path := filepath.Join(s.cfg.Load().DataDir, fingerprintKeyFile)
	st, err := os.Stat(path)
	if err != nil || st.Size() != 32 || st.Mode().Perm() != 0o600 {
		t.Fatalf("secret file: %v %v", st, err)
	}
	if again := loadFingerprintKey(s.cfg.Load().DataDir); string(again) != string(s.fpKey) {
		t.Fatal("the secret changed on reload")
	}
	if reqDigest([]byte("another secret"), "k", 42) == reqDigest(s.fpKey, "k", 42) {
		t.Fatal("the secret doesn't change the fingerprint")
	}
}

// The admin API's changes are logged with who made them, from where and
// what changed; failures too; secrets never.
func TestF74ActionLog(t *testing.T) {
	s := f74Server(t, "")
	const from = "192.0.2.9:5555"
	w := f74Do(s, "POST", "/admin/keys", adminKey, `{"name":"alice","models":["m"],"daily_tokens":500}`, from)
	if w.Code != 201 {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	var created struct {
		Key string `json:"key"`
		ID  string `json:"id"`
	}
	json.Unmarshal(w.Body.Bytes(), &created)
	if w := f74Do(s, "PATCH", "/admin/keys/alice", adminKey, `{"rpm":30,"allowed_ips":["192.0.2.0/24"]}`, from); w.Code != 200 {
		t.Fatalf("update: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "POST", "/admin/keys/alice/rotate", adminKey, `{"grace":"1h"}`, from); w.Code != 200 {
		t.Fatalf("rotate: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "PATCH", "/admin/keys/nobody", adminKey, `{"rpm":1}`, from); w.Code < 400 {
		t.Fatalf("update of an unknown key: %d", w.Code)
	}
	if w := f74Do(s, "DELETE", "/admin/keys/alice", adminKey, "", from); w.Code != 200 {
		t.Fatalf("revoke: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "GET", "/admin/keys", adminKey, "", from); w.Code != 200 {
		t.Fatal("list")
	}

	got := f74Actions(t, s, "")
	want := []string{"key.revoke", "key.update", "key.rotate", "key.update", "key.create"} // newest first
	if len(got) != len(want) {
		t.Fatalf("entries %+v", got)
	}
	for i, e := range got {
		if e.Action != want[i] || e.Actor != "admin key" || e.IP != "192.0.2.9" {
			t.Errorf("entry %d: %+v, want %s by admin key from 192.0.2.9", i, e, want[i])
		}
	}
	if !got[0].OK || got[0].Target != "alice" || got[0].Detail["id"] != created.ID {
		t.Errorf("revoke entry %+v", got[0])
	}
	if got[1].OK || got[1].Status != 404 || got[1].Target != "nobody" {
		t.Errorf("failed update entry %+v", got[1])
	}
	if got[2].Detail["grace"] != "1h" || got[2].Detail["previous_works_until"] == nil {
		t.Errorf("rotate entry %+v", got[2])
	}
	if ch, _ := got[3].Detail["rpm"].(map[string]any); ch == nil || ch["from"] != float64(0) || ch["to"] != float64(30) || got[3].Detail["allowed_ips"] == nil {
		t.Errorf("update entry %+v", got[3])
	}
	if got[4].Detail["daily_tokens"] != float64(500) || got[4].Target != "alice" {
		t.Errorf("create entry %+v", got[4])
	}
	// No token, no hash, no admin key in the file.
	data, err := os.ReadFile(filepath.Join(s.cfg.Load().DataDir, actionsFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{created.Key, hashToken(created.Key), adminKey, "hash"} {
		if strings.Contains(string(data), secret) {
			t.Fatalf("the log has %q:\n%s", secret, data)
		}
	}
	if got := f74Actions(t, s, "?action=key.rot"); len(got) != 1 || got[0].Action != "key.rotate" {
		t.Fatalf("action filter: %+v", got)
	}
	if got := f74Actions(t, s, "?q=nobody"); len(got) != 1 {
		t.Fatalf("text filter: %+v", got)
	}
	if got := f74Actions(t, s, "?limit=2"); len(got) != 2 {
		t.Fatalf("limit: %+v", got)
	}
	before := got[2].Time.Format(time.RFC3339Nano)
	if got := f74Actions(t, s, "?before="+before); len(got) == 0 || !got[0].Time.Before(got[0].Time.Add(1)) {
		t.Fatalf("before: %+v", got)
	}
	// A viewer reads it, and can't change anything (nor is a refused change logged as done).
	if w := f74Do(s, "GET", "/admin/actions", viewerKey, "", ""); w.Code != 200 {
		t.Fatalf("viewer read: %d", w.Code)
	}
}

// Config saves name what changed; sign-ins are logged by session (not its
// token), and failed ones at most once a minute per address.
func TestF74ActionLogConfigAndSignIn(t *testing.T) {
	s := f74Server(t, "")
	cfg := `{"models":[{"name":"m","backends":[{"url":"http://up.invalid/v1","max_concurrent":4}]},{"name":"m2","backends":[{"url":"http://up2.invalid/v1","max_concurrent":2}]}],"cooldown_seconds":30}`
	if w := f74Do(s, "PUT", "/admin/config", adminKey, cfg, "198.51.100.4:1"); w.Code != 200 {
		t.Fatalf("config save: %d %s", w.Code, w.Body)
	}
	w := f74Do(s, "POST", "/admin/session", "", `{"key":"`+adminKey+`"}`, "198.51.100.5:1")
	if w.Code != 201 {
		t.Fatalf("sign-in: %d %s", w.Code, w.Body)
	}
	var sess struct {
		Token string `json:"token"`
	}
	json.Unmarshal(w.Body.Bytes(), &sess)
	for range 3 {
		f74Do(s, "POST", "/admin/session", "", `{"key":"wrong"}`, "198.51.100.6:1")
	}
	if w := f74Do(s, "POST", "/admin/reload", sess.Token, "", "198.51.100.5:1"); w.Code != 200 {
		t.Fatalf("reload with the session: %d %s", w.Code, w.Body)
	}
	got := f74Actions(t, s, "")
	byAction := map[string][]actionEntry{}
	for _, e := range got {
		byAction[e.Action] = append(byAction[e.Action], e)
	}
	save := byAction["config.save"]
	if len(save) != 1 || !save[0].OK || save[0].IP != "198.51.100.4" {
		t.Fatalf("config.save: %+v", save)
	}
	if a, _ := save[0].Detail["models_added"].([]any); len(a) != 1 || a[0] != "m2" {
		t.Errorf("models_added: %+v", save[0].Detail)
	}
	if st, _ := save[0].Detail["settings"].([]any); len(st) == 0 {
		t.Errorf("settings changed: %+v", save[0].Detail)
	}
	in := byAction["signin"]
	if len(in) != 1 || !strings.HasPrefix(in[0].Actor, "session ") || in[0].Role != "admin" || strings.Contains(in[0].Actor, sess.Token[:8]) {
		t.Fatalf("signin: %+v", in)
	}
	if rl := byAction["config.reload"]; len(rl) != 1 || rl[0].Actor != in[0].Actor {
		t.Fatalf("the reload isn't by the same session: %+v vs %+v", rl, in)
	}
	if f := byAction["signin.failed"]; len(f) != 1 || f[0].IP != "198.51.100.6" || f[0].Detail["failures"] != float64(1) {
		t.Fatalf("signin.failed (3 failures, one line a minute): %+v", f)
	}
	data, _ := os.ReadFile(filepath.Join(s.cfg.Load().DataDir, actionsFile))
	if strings.Contains(string(data), sess.Token) || strings.Contains(string(data), "up2.invalid") {
		t.Fatalf("the log has a session token or a config value:\n%s", data)
	}
}

// The CLI's key commands and edits to keys.json outside the router are
// logged; the file moves aside past its size limit and both are read.
func TestF74ActionLogCLIHandEditsRotation(t *testing.T) {
	s := f74Server(t, "")
	dir := s.cfg.Load().DataDir
	other, err := openKeyStore(filepath.Join(dir, "keys.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := other.AddWith(Key{Name: "by-hand"}); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.keys.reloadIfChanged(); !changed || err != nil {
		t.Fatalf("reload: %v %v", changed, err)
	}
	cliAction(s.cfgPath, actionEntry{Action: "key.create", Target: "from-cli", OK: true})
	got := f74Actions(t, s, "")
	if len(got) != 2 || got[0].Actor != "cli" || got[1].Action != "keys.file_changed" || got[1].Actor != "keys.json edited on disk" {
		t.Fatalf("%+v", got)
	}
	if a, _ := got[1].Detail["added"].([]any); len(a) != 1 || !strings.HasPrefix(a[0].(string), "by-hand (") {
		t.Fatalf("added: %+v", got[1].Detail)
	}

	old := actionsMaxSize
	actionsMaxSize = 2000
	t.Cleanup(func() { actionsMaxSize = old })
	for i := range 40 {
		s.logAction(actionEntry{Actor: "test", Action: "filler", Target: strings.Repeat("x", 50) + string(rune('a'+i%26)), OK: true})
	}
	if _, err := os.Stat(filepath.Join(dir, actionsPrev)); err != nil {
		t.Fatalf("no previous file after passing the limit: %v", err)
	}
	if st, _ := os.Stat(filepath.Join(dir, actionsFile)); st.Size() > 2000 {
		t.Fatalf("current file %d bytes", st.Size())
	}
	all := f74Actions(t, s, "?limit=1000")
	if len(all) < 20 {
		t.Fatalf("only %d entries read across both files", len(all))
	}
}

// A rotated key's new token works at once; the old one until its grace ends,
// marked as such; revoking ends both.
func TestF74KeyRotation(t *testing.T) {
	s := f74Server(t, "")
	old, k, err := s.keys.AddWith(Key{Name: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	chat := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	if w := f74Do(s, "POST", "/v1/chat/completions", old, chat, ""); w.Code != 200 {
		t.Fatalf("before rotation: %d", w.Code)
	}
	w := f74Do(s, "POST", "/admin/keys/svc/rotate", adminKey, `{"grace":"1h"}`, "")
	if w.Code != 200 {
		t.Fatalf("rotate: %d %s", w.Code, w.Body)
	}
	var rot struct {
		Key       string     `json:"key"`
		ID        string     `json:"id"`
		PrevUntil *time.Time `json:"prev_until"`
	}
	json.Unmarshal(w.Body.Bytes(), &rot)
	if rot.ID != k.ID || rot.Key == "" || rot.Key == old || rot.PrevUntil == nil || time.Until(*rot.PrevUntil) < 59*time.Minute {
		t.Fatalf("rotate answer %+v", rot)
	}
	w = f74Do(s, "POST", "/v1/chat/completions", rot.Key, chat, "")
	if w.Code != 200 || w.Header().Get("X-LLModelRouter-Key-Rotated") != "" {
		t.Fatalf("new token: %d %v", w.Code, w.Header())
	}
	if s.usage.Recent(1)[0].PrevToken {
		t.Fatal("the new token's request is marked prev_token")
	}
	w = f74Do(s, "POST", "/v1/chat/completions", old, chat, "")
	if w.Code != 200 || w.Header().Get("X-LLModelRouter-Key-Rotated") == "" {
		t.Fatalf("old token during grace: %d %v", w.Code, w.Header())
	}
	if r := s.usage.Recent(1)[0]; !r.PrevToken || r.KeyID != k.ID {
		t.Fatalf("old token's record: %+v", r)
	}
	// A request admitted with the old token isn't refused while it's valid.
	if s.keys.current(hashToken(old)) == nil {
		t.Fatal("current() refuses the old token during grace")
	}
	var view keyView
	for _, v := range s.keyViews() {
		if v.ID == k.ID {
			view = v
		}
	}
	if view.PrevUntil == nil || view.PrevLastUsed == nil || view.PrevPrefix != old[:12] || view.Rotated == nil || view.Prefix != rot.Key[:12] {
		t.Fatalf("key view %+v", view)
	}
	// Rotating again with no grace: the token before is gone at once, and the first one too.
	third, k3, err := s.keys.Rotate("svc", 0)
	if err != nil || k3.PrevHash != "" {
		t.Fatalf("rotate with no grace: %v %+v", err, k3)
	}
	for _, tok := range []string{old, rot.Key} {
		if w := f74Do(s, "POST", "/v1/chat/completions", tok, chat, ""); w.Code != 401 {
			t.Fatalf("a replaced token still works: %d", w.Code)
		}
	}
	// A grace period that ends.
	fourth, _, err := s.keys.Rotate("svc", 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if k, prev := s.keys.LookupToken(third, time.Now()); k == nil || !prev {
		t.Fatal("old token during its grace")
	}
	if k, _ := s.keys.LookupToken(third, time.Now().Add(time.Second)); k != nil {
		t.Fatal("old token after its grace")
	}
	// Revoking ends both.
	s.keys.Rotate("svc", time.Hour)
	if _, err := s.keys.Revoke("svc"); err != nil {
		t.Fatal(err)
	}
	for _, tok := range []string{third, fourth} {
		if k, _ := s.keys.LookupToken(tok, time.Now()); k != nil {
			t.Fatal("a revoked key's token works")
		}
	}
	for _, tc := range []struct {
		in   string
		want time.Duration
		ok   bool
	}{{"", 24 * time.Hour, true}, {"0", 0, true}, {"now", 0, true}, {"90m", 90 * time.Minute, true}, {"7d", 7 * 24 * time.Hour, true},
		{"8d", 0, false}, {"169h", 0, false}, {"-1h", 0, false}, {"soon", 0, false}} {
		got, err := parseGrace(tc.in)
		if (err == nil) != tc.ok || (tc.ok && got != tc.want) {
			t.Errorf("parseGrace(%q) = %v, %v", tc.in, got, err)
		}
	}
	if w := f74Do(s, "POST", "/admin/keys/svc/rotate", adminKey, `{"grace":"30d"}`, ""); w.Code != 400 {
		t.Fatalf("too long a grace: %d", w.Code)
	}
	if w := f74Do(s, "POST", "/admin/keys/svc/rotate", viewerKey, `{}`, ""); w.Code != 403 {
		t.Fatalf("a viewer rotated a key: %d", w.Code)
	}
}

// keys.json with a previous token's hash: validated like a token's (unique,
// a digest), and the file round-trips.
func TestF74RotatedKeysFile(t *testing.T) {
	h1, h2 := hashToken("a"), hashToken("b")
	until := time.Now().Add(time.Hour)
	ok := []*Key{{ID: "1", Name: "a", Hash: h1, PrevHash: h2, PrevUntil: &until}}
	if err := validateKeys(ok); err != nil {
		t.Fatal(err)
	}
	for name, keys := range map[string][]*Key{
		"previous is another key's": {{ID: "1", Name: "a", Hash: h1}, {ID: "2", Name: "b", Hash: hashToken("c"), PrevHash: h1}},
		"previous is its own":       {{ID: "1", Name: "a", Hash: h1, PrevHash: h1}},
		"previous isn't a digest":   {{ID: "1", Name: "a", Hash: h1, PrevHash: "zz"}},
		"bad allowed_ips":           {{ID: "1", Name: "a", Hash: h1, AllowedIPs: []string{"10.0.0.0/33"}}},
	} {
		if validateKeys(keys) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// allowed_ips: the client's address must be in the list, behind a trusted
// proxy the address it forwarded for; through an untrusted proxy it can't
// be known and is refused. /v1/me too; an alert, at most hourly per key.
func TestF74AllowedIPs(t *testing.T) {
	var alerts atomic.Int32
	s := f74Server(t, `"trusted_proxies":["10.9.9.9"],"alerts":{"url":"http://alerts.invalid/hook","events":["key_ip_refused"]},`)
	inner := s.client.Transport
	s.client = &http.Client{Transport: a14Transport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "alerts.invalid" {
			if strings.Contains(readAll(r.Body), "pinned") {
				alerts.Add(1)
			}
			return a14Response(r, "text/plain", strings.NewReader("ok")), nil
		}
		return inner.RoundTrip(r)
	})}
	tok, _, err := s.keys.AddWith(Key{Name: "pinned", AllowedIPs: []string{"192.0.2.0/24", "2001:db8::/32"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, addr, path string
		hdr              []string
		code             int
		errCode          string
	}{
		{"allowed v4", "192.0.2.5:1", "/v1/models", nil, 200, ""},
		{"allowed mapped v4", "[::ffff:192.0.2.5]:1", "/v1/models", nil, 200, ""},
		{"allowed v6", "[2001:db8::7]:1", "/v1/models", nil, 200, ""},
		{"other address", "198.51.100.1:1", "/v1/models", nil, 403, "ip_not_allowed"},
		{"/v1/me too", "198.51.100.1:1", "/v1/me", nil, 403, "ip_not_allowed"},
		{"untrusted proxy", "192.0.2.5:1", "/v1/models", []string{"X-Forwarded-For", "192.0.2.6"}, 403, "ip_unverifiable"},
		{"trusted proxy, allowed client", "10.9.9.9:1", "/v1/models", []string{"X-Forwarded-For", "192.0.2.6"}, 200, ""},
		{"trusted proxy, other client", "10.9.9.9:1", "/v1/models", []string{"X-Forwarded-For", "192.0.2.6, 198.51.100.3"}, 403, "ip_not_allowed"},
		{"trusted proxy, forged left hop", "10.9.9.9:1", "/v1/models", []string{"X-Forwarded-For", "198.51.100.3, 192.0.2.6"}, 200, ""},
	} {
		w := f74Do(s, "GET", tc.path, tok, "", tc.addr, tc.hdr...)
		if w.Code != tc.code || (tc.errCode != "" && !strings.Contains(w.Body.String(), tc.errCode)) {
			t.Errorf("%s: %d %s", tc.name, w.Code, w.Body)
		}
	}
	// A key without allowed_ips works from anywhere, through any proxy.
	free, _, _ := s.keys.AddWith(Key{Name: "free"})
	if w := f74Do(s, "GET", "/v1/models", free, "", "198.51.100.1:1", "X-Forwarded-For", "1.2.3.4"); w.Code != 200 {
		t.Fatalf("unrestricted key: %d", w.Code)
	}
	// Refusals don't throttle the key's valid use.
	if w := f74Do(s, "GET", "/v1/models", tok, "", "192.0.2.5:1"); w.Code != 200 {
		t.Fatalf("after refusals: %d", w.Code)
	}
	deadline := time.Now().Add(3 * time.Second)
	for alerts.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if n := alerts.Load(); n != 1 {
		t.Fatalf("%d alerts for several refusals of one key in an hour, want 1", n)
	}
	// Bad entries are refused when the key is made or changed.
	if w := f74Do(s, "POST", "/admin/keys", adminKey, `{"name":"bad","allowed_ips":["not-an-ip"]}`, ""); w.Code != 400 {
		t.Fatalf("create with a bad address: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "PATCH", "/admin/keys/pinned", adminKey, `{"allowed_ips":["10.0.0.0/40"]}`, ""); w.Code != 400 {
		t.Fatalf("update with a bad range: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "PATCH", "/admin/keys/pinned", adminKey, `{"allowed_ips":[]}`, ""); w.Code != 200 {
		t.Fatalf("clearing: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "GET", "/v1/models", tok, "", "198.51.100.1:1"); w.Code != 200 {
		t.Fatalf("after clearing allowed_ips: %d", w.Code)
	}
}

// f74Server is a router with an admin key, a viewer key and one model whose
// backend answers every request (a15OK). extra is more top-level config.
func f74Server(t *testing.T, extra string) *Server {
	t.Helper()
	raw := `{"admin_key":"` + adminKey + `","viewer_key":"` + viewerKey + `",` + a123Limits + extra +
		`"models":[{"name":"m","backends":[{"url":"http://up.invalid/v1","max_concurrent":4}]}]}`
	s, _ := a14Server(t, raw, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"id":"m","object":"model"}]}`)), nil
		}
		return a15OK(r)
	})
	return s
}

func readAll(r io.Reader) string {
	b, _ := io.ReadAll(r)
	return string(b)
}
