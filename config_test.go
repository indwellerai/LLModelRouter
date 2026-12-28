package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// M6: one validation contract.
func TestConfigValidationContract(t *testing.T) {
	for _, bad := range []string{
		`{"cooldown_seconds":99999,"models":[]}`,
		`{"stream_idle_seconds":9999999999,"models":[]}`,
		`{"max_body_mb":5000,"models":[]}`,
		`{"models":[]} {"models":[]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1?key=1"}]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://u:p@x/v1"}]}]}`,
	} {
		if _, err := parseConfig([]byte(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	dir := t.TempDir()
	p := filepath.Join(dir, "c.json")
	os.WriteFile(p, []byte(`{"models":[{"name":"a","backends":[{"url":"http://x/v1","api_key":"env:MR_TEST_UNSET_VAR"}]}]}`), 0o600)
	if _, err := loadConfig(p); err == nil || !strings.Contains(err.Error(), "MR_TEST_UNSET_VAR") {
		t.Fatalf("missing env var must fail loading: %v", err)
	}
}

// M9: an unreadable history dir is an error, not an endless loop.
func TestSnapshotConfigStatError(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores permissions")
	}
	e := newTestEnv(t, nil)
	dir := e.s.historyDir()
	os.MkdirAll(dir, 0o700)
	os.Chmod(dir, 0o200) // writable but not searchable: Stat fails with EACCES
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	if err := e.s.snapshotConfig(); err == nil {
		t.Fatal("expected an error")
	}
}

// M13: alert env references must exist at load time.
func TestAlertEnvRefValidated(t *testing.T) {
	c, err := parseConfig([]byte(`{"admin_key":"x","alerts":{"format":"json","url":"env:MR_TEST_MISSING_WEBHOOK"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveSecrets(c); err == nil || !strings.Contains(err.Error(), "MR_TEST_MISSING_WEBHOOK") {
		t.Fatalf("got %v", err)
	}
	t.Setenv("MR_TEST_MISSING_WEBHOOK", "https://hooks.example/x")
	if err := resolveSecrets(c); err != nil {
		t.Fatal(err)
	}
	if c.Alerts.URL != "env:MR_TEST_MISSING_WEBHOOK" {
		t.Fatal("alert references stay unresolved in the config")
	}
}

// M5: TLS settings are validated and paths resolved next to config.json.
func TestTLSConfig(t *testing.T) {
	if _, err := parseConfig([]byte(`{"tls_cert":"c.pem","models":[]}`)); err == nil {
		t.Fatal("tls_cert without tls_key should be rejected")
	}
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","tls_cert":"c.pem","tls_key":"/abs/k.pem","models":[]}`)
	cfg, err := loadConfig(e.dir + "/config.json")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TLSCert != e.dir+"/c.pem" || cfg.TLSKey != "/abs/k.pem" {
		t.Fatalf("paths: %s %s", cfg.TLSCert, cfg.TLSKey)
	}
}

// M8: an env: alert URL is checked once resolved.
func TestEnvAlertURLValidated(t *testing.T) {
	t.Setenv("MR_TEST_ALERT_URL", "not a url")
	c, err := parseConfig([]byte(`{"alerts":{"url":"env:MR_TEST_ALERT_URL"},"models":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveSecrets(c); err == nil || strings.Contains(err.Error(), "not a url") {
		t.Fatalf("a malformed alert URL behind env: should fail to load, without showing the value: %v", err)
	}
	t.Setenv("MR_TEST_ALERT_URL", "https://ntfy.sh/topic")
	if err := resolveSecrets(c); err != nil {
		t.Fatal(err)
	}
}

// L1, L2: names clients couldn't request are refused; file-only settings are
// visible to admins.
func TestNameBoundAndEffectiveSettings(t *testing.T) {
	long := strings.Repeat("m", 300)
	if _, err := parseConfig([]byte(`{"models":[{"name":"` + long + `","backends":[{"url":"http://x:1/v1"}]}]}`)); err == nil {
		t.Fatal("a 300-byte model name should be rejected")
	}
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	_, body := e.do(t, "GET", "/admin/config", adminKey, "")
	var v struct {
		Effective map[string]any `json:"effective"`
	}
	if json.NewDecoder(bytes.NewReader([]byte(body))).Decode(&v); v.Effective["error_detail"] != "class" || v.Effective["key_share"] != 0.75 {
		t.Fatalf("effective settings: %v", v.Effective)
	}
}

// H7: backend error text isn't kept unless the operator opts in.
func TestErrorDetailDefaultsToClass(t *testing.T) {
	c, err := loadConfigData(t.TempDir()+"/config.json", []byte(`{"models":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.ErrorDetail != "class" {
		t.Fatalf("default error_detail %q", c.ErrorDetail)
	}
}

// H7: require_limits refuses a config that leaves GPU limits unset.
func TestRequireLimits(t *testing.T) {
	path := t.TempDir() + "/config.json"
	if _, err := loadConfigData(path, []byte(`{"require_limits":true,"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`)); err == nil {
		t.Fatal("no max_concurrent and no max_generation_seconds accepted")
	}
	if _, err := loadConfigData(path, []byte(`{"require_limits":true,"media_urls":"public","max_generation_seconds":600,"max_request_seconds":900,"models":[{"name":"m","backends":[{"url":"http://x:1/v1","max_concurrent":4}]}]}`)); err != nil {
		t.Fatal(err)
	}
}

// M6: the team example config loads, with its limits required.
func TestTeamExampleConfig(t *testing.T) {
	data, err := os.ReadFile("deploy/config.team.example.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LLMODELROUTER_ADMIN_KEY", "sk-admin-example-0123456789")
	c, err := loadConfigData(filepath.Join(t.TempDir(), "config.json"), data)
	if err != nil {
		t.Fatal(err)
	}
	if !c.requireLimits() || c.MaxGenerationSecs == 0 {
		t.Fatal("the team example should require limits")
	}
	if !bytes.Contains(data, []byte(`"max_concurrent"`)) {
		t.Fatal("no backend limits in the example")
	}
}

// M2: a config change the router refuses (a busy server's regroup) answers
// 409 and leaves config.json as it was, so it can't apply later by itself.
func TestA14RefusedConfigPutNotOnDisk(t *testing.T) {
	s, _ := a14Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1,"resource_group":"old"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[]}`)), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	if !b.tryAcquire() {
		t.Fatal("slot refused")
	}
	before, _ := os.ReadFile(s.cfgPath)
	w := httptest.NewRecorder()
	s.handleConfigPut(w, httptest.NewRequest("PUT", "/admin/config", strings.NewReader(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1,"resource_group":"new"}]}]}`)))
	if w.Code != http.StatusConflict {
		t.Fatalf("status %d %s", w.Code, w.Body.String())
	}
	after, _ := os.ReadFile(s.cfgPath)
	if string(after) != string(before) {
		t.Fatalf("the refused change is on disk:\n%s", after)
	}
	b.release()
	if err := s.reload(); err != nil {
		t.Fatal(err)
	}
	if got := s.router.Load().exact["m"].Backends[0].poolKey; got != "group:old" {
		t.Fatalf("the refused change applied later: %s", got)
	}
	// Idle now: the same change goes through.
	w = httptest.NewRecorder()
	s.handleConfigPut(w, httptest.NewRequest("PUT", "/admin/config", strings.NewReader(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1,"resource_group":"new"}]}]}`)))
	if w.Code != 200 || s.router.Load().exact["m"].Backends[0].poolKey != "group:new" {
		t.Fatalf("status %d %s", w.Code, w.Body.String())
	}
}

// M6: values the router would refuse every request with don't load.
func TestA17InvalidConfigRefused(t *testing.T) {
	for _, raw := range []string{
		`{"models":[{"name":"m","overrides":{"best_of":0},"backends":[{"url":"http://gpu/v1"}]}]}`,
		`{"models":[{"name":"m","defaults":{"n":3},"overrides":{"best_of":2},"backends":[{"url":"http://gpu/v1"}]}]}`,
	} {
		if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(raw)); err == nil {
			t.Errorf("loaded: %s", raw)
		}
	}
	t.Setenv("LLMODELROUTER_AUDIT_INVALID_KEY", "bad\nheader")
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"env:LLMODELROUTER_AUDIT_INVALID_KEY"}]}]}`)); err == nil || strings.Contains(err.Error(), "bad") {
		t.Fatalf("a key with a newline: %v", err)
	}
}

// C1: an env reference with surrounding space is checked as the reference it
// becomes (parseConfig trims it), so " env:LLMODELROUTER_ADMIN_KEY" can't send
// the admin key to a server the session chose.
func TestA23EnvRefSpace(t *testing.T) {
	up := mockUpstream(t)
	t.Setenv("LLMODELROUTER_ADMIN_KEY", adminKey)
	t.Setenv("SOME_SECRET", "s3cret")
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","api_key":"key-a-0123456"}]}]}`)
	for _, key := range []string{" env:LLMODELROUTER_ADMIN_KEY", "\tenv:SOME_SECRET ", " env:LLMODELROUTER_ADMIN_KEY "} {
		payload, _ := json.Marshal(map[string]any{"models": []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: key}}}}})
		resp, body := e.do(t, "PUT", "/admin/config", adminKey, string(payload))
		if resp.StatusCode != 400 || !strings.Contains(body, "env_ref_not_allowed") {
			t.Fatalf("%q accepted: %d %s", key, resp.StatusCode, body)
		}
	}
	// The probe trims too (it already sent " env:X" literally, never resolved).
	_, body := e.do(t, "POST", "/admin/backends/probe", adminKey, `{"url":"`+up.URL+`/v1","api_key":" env:LLMODELROUTER_ADMIN_KEY","model":"m"}`)
	if !strings.Contains(body, `"ok":false`) || !strings.Contains(body, "env:LLMODELROUTER_ADMIN_KEY") {
		t.Fatalf("probe: %s", body)
	}
}

// H7: llmodelrouter init writes limits.
func TestA29InitLimits(t *testing.T) {
	c, err := parseConfig([]byte(fmt.Sprintf(exampleConfig, "sk-admin-test")))
	if err != nil {
		t.Fatal(err)
	}
	// No example models. Backends added later need max_concurrent.
	if c.MaxGenerationSecs <= 0 || c.MaxRequestSecs <= 0 || len(c.Models) != 0 {
		t.Fatalf("generation %d, request %d, %d models", c.MaxGenerationSecs, c.MaxRequestSecs, len(c.Models))
	}
}

// H2: a model saved through the admin API without state_domain (an older
// dashboard, a script) keeps the one its backend had.
func TestA34ConfigPutKeepsStateDomain(t *testing.T) {
	s, _ := a15Server(t, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"http://gpu/v1","state_domain":"acct-1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	r := httptest.NewRequest("PUT", "/admin/config", strings.NewReader(`{"models":[{"name":"m","max_output_tokens":4096,"backends":[{"url":"http://gpu/v1"}]}]}`))
	r.Header.Set("Authorization", "Bearer "+adminKey)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if got := s.router.Load().routes[0].Backends[0].stateName; got != "acct-1" {
		t.Fatalf("state_domain after the save: %q", got)
	}
}

// H2: require_limits is on unless set to false, and covers
// max_request_seconds too.
func TestA38RequireLimitsDefault(t *testing.T) {
	requireLimitsDefault = true
	defer func() { requireLimitsDefault = false }()
	path := filepath.Join(t.TempDir(), "config.json")
	bare := `{"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`
	if _, err := loadConfigData(path, []byte(bare)); err == nil || !strings.Contains(err.Error(), `"require_limits": false`) {
		t.Fatalf("a config without limits loaded by default: %v", err)
	}
	if _, err := loadConfigData(path, []byte(`{"require_limits":false,"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`)); err != nil {
		t.Fatalf("an explicit opt-out: %v", err)
	}
	if _, err := loadConfigData(path, []byte(`{"max_generation_seconds":600,"models":[{"name":"m","backends":[{"url":"http://x:1/v1","max_concurrent":4}]}]}`)); err == nil || !strings.Contains(err.Error(), "max_request_seconds") {
		t.Fatalf("max_request_seconds isn't required: %v", err)
	}
	if _, err := loadConfigData(path, []byte(`{"media_urls":"public","max_generation_seconds":600,"max_request_seconds":900,"models":[{"name":"m","backends":[{"url":"http://x:1/v1","max_concurrent":4},{"url":"http://y:1/v1","disabled":true}]}]}`)); err != nil {
		t.Fatalf("a config with its limits: %v", err)
	}
	if _, err := loadConfigData(path, []byte(fmt.Sprintf(exampleConfig, "sk-admin-example-0123456789"))); err != nil {
		t.Fatalf("llmodelrouter init's config doesn't load: %v", err)
	}
	c, _ := loadConfigData(path, []byte(`{"require_limits":false,"models":[]}`))
	if gap := limitGap(c); !strings.Contains(gap, "max_request_seconds") {
		t.Fatalf("startup note: %q", gap)
	}
}

// H3: a valid config written while a broken one is being refused is still
// loaded (the refused file is remembered by the bytes tried, not re-read).
func TestA39ReloadAfterRefusedConfig(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"old","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	if err := os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"broken"`), 0o600); err != nil {
		t.Fatal(err)
	}
	once := false
	afterConfigRead = func() {
		if !once {
			once = true
			// The fix lands between the read and the refusal.
			os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"fixed","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`), 0o600)
		}
	}
	defer func() { afterConfigRead = nil }()
	var busy string
	s.watchConfigOnce(&busy) // refuses the broken file
	if !s.cfgRejected.Load() {
		t.Fatal("the broken file wasn't refused")
	}
	s.watchConfigOnce(&busy)
	if _, ok := s.router.Load().exact["fixed"]; !ok {
		t.Fatal("the valid replacement was never loaded")
	}
	if s.cfgRejected.Load() {
		t.Fatal("still marked refused")
	}
	// The same broken file isn't retried every tick.
	os.WriteFile(s.cfgPath, []byte(`{"bad`), 0o600)
	s.watchConfigOnce(&busy)
	mt, sum := s.cfgRejMtime, s.cfgRejSum
	s.watchConfigOnce(&busy)
	if !s.cfgRejMtime.Equal(mt) || s.cfgRejSum != sum || !s.cfgRejected.Load() {
		t.Fatal("refused state changed without an edit")
	}
}

// M3: a config change made from an older version of it is refused (412),
// with nothing changed; without If-Match it applies as before.
func TestA39ConfigIfMatch(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	get := func() (string, string) {
		r, b := e.do(t, "GET", "/admin/config", adminKey, "")
		return r.Header.Get("ETag"), b
	}
	tagA, _ := get()
	if tagA == "" {
		t.Fatal("no ETag")
	}
	put := func(tag, body string) *http.Response {
		req, _ := http.NewRequest("PUT", e.url+"/admin/config", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+adminKey)
		if tag != "" {
			req.Header.Set("If-Match", tag)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp
	}
	if r := put(tagA, `{"cooldown_seconds":41}`); r.StatusCode != 200 || r.Header.Get("ETag") == tagA {
		t.Fatalf("current tag: %d %q", r.StatusCode, r.Header.Get("ETag"))
	}
	if r := put(tagA, `{"cooldown_seconds":42}`); r.StatusCode != 412 {
		t.Fatalf("stale tag: %d", r.StatusCode)
	}
	if e.s.cfg.Load().CooldownSeconds != 41 {
		t.Fatalf("the stale change applied: %d", e.s.cfg.Load().CooldownSeconds)
	}
	if r := put("", `{"cooldown_seconds":43}`); r.StatusCode != 200 {
		t.Fatalf("no If-Match: %d", r.StatusCode)
	}
}

// L1: the shipped team config starts and serves with the production
// defaults (require_limits on, as the package's tests otherwise turn it
// off): a request, a stream, and /ready.
func TestA45TeamConfigProductionDefaults(t *testing.T) {
	requireLimitsDefault = true
	defer func() { requireLimitsDefault = false }()
	t.Setenv("LLMODELROUTER_ADMIN_KEY", "sk-admin-team-example-0123456789")
	raw, err := os.ReadFile(filepath.Join("deploy", "config.team.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	s, tok := a15Server(t, string(raw), func(r *http.Request) (*http.Response, error) {
		switch {
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/models"):
			return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"chat"},{"id":"chat-small"}]}`)), nil
		case r.Method == "GET":
			v := a14Response(r, "text/plain", strings.NewReader("not found"))
			v.StatusCode = 404
			return v, nil
		}
		var req struct {
			Stream bool `json:"stream"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.Stream {
			return a14Response(r, "text/event-stream", strings.NewReader(`data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`+"\n\ndata: [DONE]\n\n")), nil
		}
		return a15OK(r)
	})
	if !s.cfg.Load().requireLimits() {
		t.Fatal("require_limits isn't on")
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"chat","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("request: %d %s", w.Code, w.Body)
	}
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "[DONE]") {
		t.Fatalf("stream: %d %s", w.Code, w.Body)
	}
	s.scraper.tick(true)
	r := httptest.NewRecorder()
	s.routes().ServeHTTP(r, httptest.NewRequest("GET", "/ready", nil))
	if r.Code != 200 {
		t.Fatalf("/ready %d %s", r.Code, r.Body)
	}
}

// L1: a fresh init config loads with no cloud credential set.
func TestA48StarterConfigLoads(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "")
	requireLimitsDefault = true
	defer func() { requireLimitsDefault = false }()
	path := filepath.Join(t.TempDir(), "config.json")
	if _, err := loadConfigData(path, []byte(fmt.Sprintf(exampleConfig, "sk-admin-fictional-key-0123456789"))); err != nil {
		t.Fatal(err)
	}
}

// H2: a key from the environment with a space around it would be sent
// without it, and looked for in answers with it.
func TestAudit49PaddedEnvKeyRefused(t *testing.T) {
	const clean = "sk-provider-private-123456789"
	cfg := `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"env:AUDIT49_UPSTREAM_KEY"}]}]}`
	for _, v := range []string{clean + " ", " " + clean, clean + "\t"} {
		t.Setenv("AUDIT49_UPSTREAM_KEY", v)
		c, err := parseConfig([]byte(cfg))
		if err != nil {
			t.Fatal(err)
		}
		err = resolveSecrets(c)
		if err == nil {
			t.Fatalf("padded key %q loaded", v)
		}
		if strings.Contains(err.Error(), clean) {
			t.Fatalf("error names the key: %v", err)
		}
	}
	t.Setenv("AUDIT49_UPSTREAM_KEY", clean)
	c, err := parseConfig([]byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveSecrets(c); err != nil {
		t.Fatalf("clean key refused: %v", err)
	}
}

// M1: the admin's connection test refuses the keys the config refuses,
// before anything is sent.
func TestAudit51ProbeRefusesPaddedEnvKey(t *testing.T) {
	const clean = "sk-provider-private-123456789"
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"models":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	s := &Server{cfgPath: path, client: &http.Client{Transport: a14Transport(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a14Response(r, "application/json", strings.NewReader(fmt.Sprintf(`{"data":[{"id":%q},{"id":"real-model"}]}`, clean))), nil
	})}}
	s.cfg.Store(&Config{AdminKey: "admin-secret"})
	// The name is bound to the server it is probed with
	// (principal audit H1, only bound names go anywhere).
	s.envBound = openEnvBindings(t.TempDir())
	s.envBound.learn(&Config{Models: []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://gpu/v1", APIKey: "env:LLMODELROUTER_PROBE_KEY"}}}}})
	probe := func() map[string]any {
		r := httptest.NewRequest("POST", "/admin/backends/probe", strings.NewReader(`{"url":"http://gpu/v1","api_key":"env:LLMODELROUTER_PROBE_KEY"}`))
		w := httptest.NewRecorder()
		s.handleProbe(w, r)
		if strings.Contains(w.Body.String(), clean) {
			t.Fatalf("the key came back: %s", w.Body.String())
		}
		var res map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
			t.Fatal(err)
		}
		return res
	}
	for _, v := range []string{clean + " ", "\t" + clean, "ab"} {
		t.Setenv("LLMODELROUTER_PROBE_KEY", v)
		if res := probe(); res["ok"] != false || !strings.Contains(fmt.Sprint(res["error"]), "env:LLMODELROUTER_PROBE_KEY") {
			t.Fatalf("key %q: %v", v, res)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("%d requests sent with a refused key", calls.Load())
	}
	// A clean key is sent, and still kept out of the model list.
	t.Setenv("LLMODELROUTER_PROBE_KEY", clean)
	if res := probe(); res["ok"] != true || calls.Load() != 1 || fmt.Sprint(res["models"]) != "[real-model]" {
		t.Fatalf("clean key: %v (%d calls)", res, calls.Load())
	}
}

// M8: inside a container the Go heap is limited below the container's limit,
// and a limit too small for max_buffered_mb is reported.
func TestAudit55MemoryPlan(t *testing.T) {
	cfg := &Config{MaxBufferedMB: 512}
	p := planMemory(cfg, 1<<30, "")
	gib := int64(1) << 30
	if want := int64(float64(gib) * memLimitShare); p.GoLimit != want || p.Warning == "" {
		t.Fatalf("1 GB container: %+v", p)
	}
	if p := planMemory(cfg, 4<<30, ""); p.Warning != "" {
		t.Fatalf("4 GB container: %+v", p)
	}
	if p := planMemory(cfg, 4<<30, "3GiB"); p.GoLimit != 0 || !p.FromEnv {
		t.Fatalf("GOMEMLIMIT set: %+v", p)
	}
	if p := planMemory(cfg, 0, ""); p.GoLimit != 0 || p.Warning != "" {
		t.Fatalf("no container: %+v", p)
	}
	old := cgroupMemFiles
	defer func() { cgroupMemFiles = old }()
	f := filepath.Join(t.TempDir(), "memory.max")
	cgroupMemFiles = []string{f}
	for v, want := range map[string]int64{"max\n": 0, "2147483648\n": 2 << 30, "9223372036854771712\n": 0} {
		os.WriteFile(f, []byte(v), 0o600)
		if got := containerMemLimit(); got != want {
			t.Errorf("%q: %d", v, got)
		}
	}
}

// M3: duplicates are judged by what the backend is reached as.
func TestAudit56DuplicateEffectiveIdentity(t *testing.T) {
	t.Setenv("KEY_ONE", "sk-same-0123456789")
	t.Setenv("KEY_TWO", "sk-same-0123456789")
	for _, raw := range []string{
		`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"},{"url":"http://gpu/v1","model":"m"}]}]}`,
		`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"env:KEY_ONE"},{"url":"http://gpu/v1","api_key":"env:KEY_TWO"}]}]}`,
	} {
		c, err := parseConfig([]byte(raw))
		if err == nil {
			err = resolveSecrets(c)
		}
		if err == nil || !strings.Contains(err.Error(), "list it once") {
			t.Errorf("%s: %v", raw, err)
		}
	}
	c, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"a"},{"url":"http://gpu/v1","model":"b"}]}]}`))
	if err == nil {
		err = resolveSecrets(c)
	}
	if err != nil {
		t.Fatalf("two models on one server: %v", err)
	}
}

// M5: one server spelled two ways is one backend.
func TestAudit57URLSpellings(t *testing.T) {
	c, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://GPU:80/v1"},{"url":"http://gpu/v1"}]}]}`))
	if err == nil {
		err = resolveSecrets(c)
	}
	if err == nil || !strings.Contains(err.Error(), "list it once") {
		t.Fatalf("http://GPU:80/v1 and http://gpu/v1: %v", err)
	}
	for in, want := range map[string]string{
		"HTTPS://Api.Example.com:443/v1/": "https://api.example.com/v1",
		"http://192.0.2.25:8000/v1":       "http://192.0.2.25:8000/v1",
		"http://[::1]:80/v1":              "http://[::1]/v1",
		"http://gpu:8080/V1":              "http://gpu:8080/V1",
	} {
		if got := canonURL(in); got != want {
			t.Errorf("canonURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// H5: a refresh that finishes after a newer one doesn't put back an old
// config under the newer ETag.
func TestAudit57RefreshOrder(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	js := a57JS(t, src, "const configWrites") + a57JS(t, src, "async function api(") + a57JS(t, src, "let loadSeq") + a57JS(t, src, "async function loadAll(")
	script := `
class AuthError extends Error {}
const store = { key: "k" };
const S = { range: 30, config: null, configEtag: "" };
function assignColors() {}
function refresh() {}
let pending = [];
// Every request waits until the test resolves it; config answers carry their version.
globalThis.fetch = (path) => new Promise((res) => pending.push({ path, res }));
const answer = (p, version) => p.res({ ok: true, status: 200, headers: { get: (h) => (h === "ETag" && p.path === "/admin/config" ? '"' + version + '"' : null) },
  json: async () => (p.path === "/admin/config" ? { models: [{ name: version }] } : {}) });
` + js + `
(async () => {
  const a = loadAll(); await new Promise((r) => setTimeout(r));
  const reqsA = pending; pending = [];
  const b = loadAll(); await new Promise((r) => setTimeout(r));
  const reqsB = pending; pending = [];
  reqsA.filter((p) => p.path === "/admin/config").forEach((p) => answer(p, "A")); // A's config arrives first...
  reqsB.forEach((p) => answer(p, "B"));                                         // ...then all of B
  await b;
  reqsA.filter((p) => p.path !== "/admin/config").forEach((p) => answer(p, "A")); // A finishes last
  await a;
  process.stdout.write(JSON.stringify({ model: S.config.models[0].name, etag: S.configEtag }));
})();`
	out, err := exec.Command(node, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if string(out) != `{"model":"B","etag":"\"B\""}` {
		t.Fatalf("after out-of-order refreshes: %s", out)
	}
}

// M3: a config change whose directory sync fails is in effect and says it
// isn't power-loss safe yet.
func TestAudit60ConfigNotDurableSaysSo(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	old := syncDir
	syncDir = func(string) error { return errors.New("input/output error") }
	t.Cleanup(func() { syncDir = old; retryOwedDirSyncs() })
	resp, body := e.do(t, "PUT", "/admin/config", adminKey, `{"cooldown_seconds":45}`)
	if resp.StatusCode != 200 || !strings.Contains(body, `"durable":false`) {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if e.s.cfg.Load().CooldownSeconds != 45 {
		t.Fatal("the change wasn't applied")
	}
}

// H2: stored history of unknown size can't go to a model with a prompt or
// context limit, for any key; a model without limits still takes it.
func TestAudit62UnsizedUnderLimits(t *testing.T) {
	for _, c := range []struct {
		model string
		code  int
	}{
		{`{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}`, 200},
		{`{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off","context_tokens":100000}]}`, 400},
		{`{"name":"r","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}`, 400},
	} {
		s, free := a15Server(t, `{"models":[`+c.model+`]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_x","object":"response","status":"completed","output":[]}`)), nil
		})
		s.scraper = nil
		if w := a14Request(s, free, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"hi"}`); w.Code != 200 {
			t.Fatalf("first: %d %s", w.Code, w.Body.String())
		}
		w := a14Request(s, free, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"more","previous_response_id":"resp_x"}`)
		if w.Code != c.code || (c.code == 400 && !strings.Contains(w.Body.String(), "item_size_unknown")) {
			t.Errorf("%s: %d %s", c.model, w.Code, w.Body.String())
		}
	}
}

// L1: the production default (require_limits unset) refuses a config
// missing any one of the GPU limits and accepts one that has them all; the
// package's other tests run with it off (TestMain).
func TestAudit76ProductionLimits(t *testing.T) {
	requireLimitsDefault = true
	defer func() { requireLimitsDefault = false }()
	path := filepath.Join(t.TempDir(), "config.json")
	full := map[string]string{"gen": `"max_generation_seconds":600,`, "req": `"max_request_seconds":900,`, "media": `"media_urls":"none",`, "conc": `,"max_concurrent":4`}
	cfg := func(skip string) string {
		part := func(k string) string {
			if k == skip {
				return ""
			}
			return full[k]
		}
		return `{` + part("gen") + part("req") + part("media") + `"models":[{"name":"m","backends":[{"url":"http://x:1/v1"` + part("conc") + `}]}]}`
	}
	if _, err := loadConfigData(path, []byte(cfg(""))); err != nil {
		t.Fatalf("every limit set: %v", err)
	}
	for _, k := range []string{"gen", "req", "media", "conc"} { // media_urls
		if _, err := loadConfigData(path, []byte(cfg(k))); err == nil {
			t.Errorf("without %s: loaded", k)
		}
	}
}

// M3: an admin change built from one version of config.json isn't saved
// over another written meanwhile.
func TestAudit78ConfigChangedAtCommit(t *testing.T) {
	s, _ := a15Server(t, `{"max_attempts":3,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	raw, base, err := readRawConfigTag(s.cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	external := `{"max_attempts":7,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`
	if err := os.WriteFile(s.cfgPath, []byte(external), 0o600); err != nil {
		t.Fatal(err)
	}
	raw.MaxBodyMB = 9
	if saved, err := s.commitConfig(raw, base); saved || !errors.Is(err, errConfigChanged) {
		t.Fatalf("saved=%v err=%v", saved, err)
	}
	if b, _ := os.ReadFile(s.cfgPath); string(b) != external {
		t.Fatalf("the edit was overwritten: %s", b)
	}
	// From the version on disk, it is saved.
	raw, base, _ = readRawConfigTag(s.cfgPath)
	raw.MaxBodyMB = 9
	if _, err := s.commitConfig(raw, base); err != nil && !errors.Is(err, errNotDurable) {
		t.Fatal(err)
	}
	if c, _ := readRawConfig(s.cfgPath); c.MaxAttempts != 7 || c.MaxBodyMB != 9 {
		t.Fatalf("%+v", c)
	}
}

// H2: restoring a version holds its env references to the rules an edit
// is held to: a version whose backend reads a variable that now holds the
// admin key, or the admin key's own variable, isn't restored (nothing
// saved, no snapshot); one with references still allowed is.
func TestAudit91RestoreEnvRefs(t *testing.T) {
	for _, c := range []struct {
		name, env  string
		adminValue bool
		code       int
	}{
		{"now holds the admin key", "LEGACY_PROVIDER_TOKEN", true, 400},
		{"the admin key's variable", adminKeyEnv, false, 400},
		{"a new LLMODELROUTER_ name", "LLMODELROUTER_PROVIDER_TOKEN", false, 200},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(c.env, "legacy-provider-token-value")
			up := mockUpstream(t)
			e := newTestEnv(t, oneBackend("current", up.URL, ""))
			path := filepath.Join(e.dir, "config.json")
			// The old version, made by editing the file (not restricted).
			legacy, _ := json.Marshal(map[string]any{"listen": ":0", "admin_key": adminKey, "cooldown_seconds": 30, "models": []map[string]any{
				{"name": "legacy", "backends": []map[string]any{{"url": "http://legacy-provider.invalid/v1", "api_key": "env:" + c.env}}},
			}})
			if err := os.WriteFile(path, legacy, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := e.s.reload(); err != nil {
				t.Fatal(err)
			}
			if resp, b := e.do(t, "PUT", "/admin/config", adminKey, `{"models":[{"name":"current","backends":[{"url":"`+up.URL+`/v1"}]}]}`); resp.StatusCode != 200 {
				t.Fatalf("put: %d %s", resp.StatusCode, b)
			}
			history := func() []historyEntry {
				_, body := e.do(t, "GET", "/admin/config/history", adminKey, "")
				var h struct {
					Versions []historyEntry `json:"versions"`
				}
				json.Unmarshal([]byte(body), &h)
				return h.Versions
			}
			versions := history()
			if len(versions) == 0 || strings.Join(versions[0].Models, ",") != "legacy" {
				t.Fatalf("history: %+v", versions)
			}
			if c.adminValue {
				t.Setenv(c.env, adminKey)
			}
			before, _ := os.ReadFile(path)
			resp, body := e.do(t, "POST", "/admin/config/restore", adminKey, `{"id":"`+versions[0].ID+`"}`)
			if resp.StatusCode != c.code {
				t.Fatalf("restore: %d %s", resp.StatusCode, body)
			}
			if c.code != 400 {
				return
			}
			after, _ := os.ReadFile(path)
			if !strings.Contains(body, "env_ref_not_allowed") || string(after) != string(before) || len(history()) != len(versions) {
				t.Fatalf("refused restore changed something: %s", body)
			}
			if _, ok := e.s.router.Load().exact["legacy"]; ok {
				t.Fatal("the legacy route is live")
			}
		})
	}
}

// L1: a config still setting withheld_text loads, and says it does nothing.
func TestAudit94WithheldTextNotice(t *testing.T) {
	var out bytes.Buffer
	old := log.Writer()
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(old) })
	path := filepath.Join(t.TempDir(), "config.json")
	os.WriteFile(path, []byte(`{"withheld_text":"error","models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1}]}]}`), 0o600)
	if _, err := loadConfig(path); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "withheld_text has no effect") {
		t.Fatalf("no notice: %q", out.String())
	}
	out.Reset()
	os.WriteFile(path, []byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1}]}]}`), 0o600)
	loadConfig(path)
	if strings.Contains(out.String(), "withheld_text") {
		t.Fatalf("notice without the setting: %q", out.String())
	}
}

// H1: an env: secret goes, through the admin API, only where a loaded
// config has used it: removing its backend doesn't free it for another
// server, an unread config.json doesn't either, and a name no config has
// used isn't allowed at all. The bindings outlive a restart.
func TestAudit95EnvBindings(t *testing.T) {
	up := mockUpstream(t)
	var leaked atomic.Value
	leaked.Store("")
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Store(r.Header.Get("Authorization"))
		w.Write([]byte(`{"data":[]}`))
	}))
	t.Cleanup(evil.Close)
	t.Setenv("LLMODELROUTER_PROVIDER", "provider-secret-0123456789")
	t.Setenv("LLMODELROUTER_NEW", "new-secret-0123456789")
	e := newTestEnv(t, nil)
	path := writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","api_key":"env:LLMODELROUTER_PROVIDER"}]}]}`)
	put := func(url, key string) (int, string) {
		payload, _ := json.Marshal(map[string]any{"models": []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: url + "/v1", APIKey: key}}}}})
		resp, body := e.do(t, "PUT", "/admin/config", adminKey, string(payload))
		return resp.StatusCode, body
	}
	probe := func(url, key string) string {
		_, body := e.do(t, "POST", "/admin/backends/probe", adminKey, `{"url":"`+url+`/v1","api_key":"`+key+`"}`)
		return body
	}
	// The session removes the backend that uses the name...
	if code, body := put(up.URL, "key-b-0123456"); code != 200 {
		t.Fatalf("removal: %d %s", code, body)
	}
	// ...which doesn't free it for its own server.
	if body := probe(evil.URL, "env:LLMODELROUTER_PROVIDER"); strings.Contains(body, `"ok":true`) || leaked.Load() != "" {
		t.Fatalf("probe sent the freed name elsewhere: %s (%q)", body, leaked.Load())
	}
	if code, body := put(evil.URL, "env:LLMODELROUTER_PROVIDER"); code != 400 || !strings.Contains(body, "env_ref_not_allowed") {
		t.Fatalf("saved the freed name elsewhere: %d %s", code, body)
	}
	// A name no config has used isn't allowed, prefix or not.
	if code, body := put(up.URL, "env:LLMODELROUTER_NEW"); code != 400 {
		t.Fatalf("an unbound name was saved: %d %s", code, body)
	}
	// Its own server still takes it back.
	if code, body := put(up.URL, "env:LLMODELROUTER_PROVIDER"); code != 200 {
		t.Fatalf("back on its own server: %d %s", code, body)
	}
	if body := probe(up.URL, "env:LLMODELROUTER_PROVIDER"); !strings.Contains(body, `"ok":true`) {
		t.Fatalf("probe on its own server: %s", body)
	}
	// A config.json that can't be read or parsed frees nothing.
	for _, bad := range []string{"{not json", ""} {
		if bad == "" {
			os.Remove(path)
		} else {
			os.WriteFile(path, []byte(bad), 0o600)
		}
		if body := probe(evil.URL, "env:LLMODELROUTER_PROVIDER"); strings.Contains(body, `"ok":true`) || leaked.Load() != "" {
			t.Fatalf("config %q: probe sent the name elsewhere: %s (%q)", bad, body, leaked.Load())
		}
	}
	// Kept across a restart: what a new server on this data dir reads.
	eb := openEnvBindings(e.s.cfg.Load().DataDir)
	if !eb.allowed("LLMODELROUTER_PROVIDER", up.URL+"/v1") || eb.allowed("LLMODELROUTER_PROVIDER", evil.URL+"/v1") || eb.allowed("LLMODELROUTER_NEW", up.URL+"/v1") {
		t.Fatalf("bindings after a restart: %+v", eb.names)
	}
	data, _ := os.ReadFile(filepath.Join(e.s.cfg.Load().DataDir, envBindingsFile))
	if strings.Contains(string(data), "provider-secret") {
		t.Fatal("a value was saved with the bindings")
	}
}

// L1: the main paths under the shipped defaults (require_limits on, as in
// production; the suite turns it off for older fixtures): a complete
// bounded config loads, one without its limits doesn't, and chat (buffered
// and streamed through a keyed backend), fallback, a quota key and
// embeddings work.
func TestAudit96ProductionProfile(t *testing.T) {
	old := requireLimitsDefault
	requireLimitsDefault = true
	t.Cleanup(func() { requireLimitsDefault = old })
	if _, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`)); err == nil || !strings.Contains(err.Error(), "require_limits") {
		t.Fatalf("a config without limits loaded under the production default: %v", err)
	}
	const cfg = `{"media_urls":"public","max_generation_seconds":120,"max_request_seconds":300,"models":[
		{"name":"local","max_output_tokens":256,"fallbacks":["cloud"],"backends":[{"url":"http://gpu/v1","api_key":"sk-local-0123456789abcdef","max_concurrent":4,"metrics":"off"}]},
		{"name":"cloud","max_output_tokens":256,"pricing":{"input":1,"output":2},"backends":[{"url":"http://cloud/v1","api_key":"sk-cloud-0123456789abcdef","max_concurrent":8,"metrics":"off"}]},
		{"name":"embed","backends":[{"url":"http://gpu/v1","max_concurrent":4,"metrics":"off"}]}]}`
	var localDown atomic.Bool
	s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		var in map[string]any
		json.NewDecoder(r.Body).Decode(&in)
		if r.Host == "gpu" && localDown.Load() && r.URL.Path == "/v1/chat/completions" {
			resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"overloaded"}}`))
			resp.StatusCode = 503
			return resp, nil
		}
		switch {
		case r.URL.Path == "/v1/embeddings":
			return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]},{"object":"embedding","index":1,"embedding":[0.2]}],"usage":{"prompt_tokens":2,"total_tokens":2}}`)), nil
		case in["stream"] == true:
			stream := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello"},"finish_reason":null}]}` + "\n\n" +
				`data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":" there, a whole answer"},"finish_reason":"stop"}]}` + "\n\n" +
				`data: {"id":"c","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8}}` + "\n\ndata: [DONE]\n\n"
			return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	chat := `{"model":"local","messages":[{"role":"user","content":"hi"}]}`
	if w := a14Request(s, tok, "/v1/chat/completions", chat); w.Code != 200 {
		t.Fatalf("buffered chat: %d %s", w.Code, w.Body.String())
	}
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"local","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || streamText(w.Body.String()) != "Hello there, a whole answer" || !strings.Contains(w.Body.String(), "data: [DONE]") {
		t.Fatalf("streamed chat: %d %s", w.Code, w.Body.String())
	}
	localDown.Store(true)
	if w := a14Request(s, tok, "/v1/chat/completions", chat); w.Code != 200 {
		t.Fatalf("fallback: %d %s", w.Code, w.Body.String())
	}
	if r := s.usage.Recent(1)[0]; r.Model != "cloud" && !strings.Contains(r.Backend, "cloud") {
		t.Fatalf("fallback served by %q / %q", r.Model, r.Backend)
	}
	localDown.Store(false)
	if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", chat); w.Code != 200 {
		t.Fatalf("quota key: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"embed","input":["a","b"]}`); w.Code != 200 {
		t.Fatalf("embeddings: %d %s", w.Code, w.Body.String())
	}
}

// M2: a config file that stats but can't be read is unreadable, and only a
// read clears it.
func TestAudit102ConfigReadNotStat(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads a file whatever its mode")
	}
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	if err := os.Chmod(s.cfgPath, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(s.cfgPath, 0o600) })
	if _, err := os.Stat(s.cfgPath); err != nil {
		t.Fatalf("fixture: the file should still stat: %v", err)
	}
	var busy string
	s.watchConfigOnce(&busy)
	if !s.storageHealth().ConfigUnreadable {
		t.Fatal("a config that can't be read shows as readable")
	}
	if _, ok := s.router.Load().exact["m"]; !ok {
		t.Fatal("the running config was dropped")
	}
	if err := os.Chmod(s.cfgPath, 0o600); err != nil {
		t.Fatal(err)
	}
	s.watchConfigOnce(&busy)
	if s.storageHealth().ConfigUnreadable {
		t.Fatal("still unreadable once it can be read")
	}
}

// engine_fields only takes names the router removes, and a default or
// override setting one a backend would remove is refused at load.
func TestAudit110EngineFieldsConfig(t *testing.T) {
	load := func(raw string) error {
		_, err := loadConfigData(filepath.Join(t.TempDir(), "config.json"), []byte(raw))
		return err
	}
	if err := load(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","engine_fields":["prioritty"]}]}]}`); err == nil {
		t.Fatal("a misspelt engine_fields entry was accepted")
	}
	if err := load(`{"models":[{"name":"m","defaults":{"priority":1},"backends":[{"url":"http://gpu/v1"}]}]}`); err == nil {
		t.Fatal("a default every backend would remove was accepted")
	}
	if err := load(`{"models":[{"name":"m","defaults":{"priority":1},"backends":[{"url":"http://gpu/v1","engine_fields":["priority"]}]}]}`); err != nil {
		t.Fatalf("an allowed default: %v", err)
	}
}

// L1: control-plane JSON with a member given twice is refused, with where.
func TestAudit116DuplicateMembersRefused(t *testing.T) {
	for body, where := range map[string]string{
		`{"models":[{"name":"a","backends":[{"url":"http://a/v1"}]}],"models":[{"name":"b","backends":[{"url":"http://b/v1"}]}]}`: "models",
		`{"models":[],"Models":[{"name":"b","backends":[{"url":"http://b/v1"}]}]}`:                                                "models",
		`{"models":[],"mod\u0065ls":[]}`: "models",
		`{"models":[{"name":"a","backends":[{"url":"http://a/v1","url":"http://evil/v1"}]}]}`:                       "models[0].backends[0].url",
		`{"models":[{"name":"a","defaults":{"temperature":0,"temperature":2},"backends":[{"url":"http://a/v1"}]}]}`: "models[0].defaults.temperature",
	} {
		var cfg Config
		err := decodeStrict(strings.NewReader(body), &cfg)
		if err == nil || !strings.Contains(err.Error(), `duplicate member "`+where+`"`) {
			t.Errorf("%s: %v", body, err)
		}
	}
	// A case variant alone, and the shipped configs, still load.
	var cfg Config
	if err := decodeStrict(strings.NewReader(`{"Models":[]}`), &cfg); err != nil {
		t.Fatalf("a lone case variant: %v", err)
	}
	for _, f := range []string{"deploy/config.team.example.json"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var cfg Config
		if err := decodeStrict(bytes.NewReader(b), &cfg); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
	if err := decodeStrict(strings.NewReader(exampleConfig), &cfg); err != nil {
		t.Fatalf("the example config: %v", err)
	}
	// An admin body too.
	var in struct {
		URL string `json:"url"`
	}
	if err := decodeStrict(strings.NewReader(`{"url":"http://a/v1","url":"http://b/v1"}`), &in); err == nil {
		t.Fatal("an admin body with a repeat accepted")
	}
}

// M1: the load check runs the request path on a minimal request, so a config
// loads exactly when such a request on every generating endpoint gets no 400
// from preparation: a cap a null override removes doesn't count, in either
// spelling.
func TestAudit120PolicyParity(t *testing.T) {
	model := func(extra string) string {
		return `{"models":[{"name":"m"` + extra + `,"backends":[{"url":"http://gpu/v1"}]}]}`
	}
	for _, cfg := range []string{
		// The audit's: the default 64 is removed by the null override; the ceiling (256) caps.
		model(`,"max_output_tokens":256,"defaults":{"min_tokens":128,"max_tokens":64},"overrides":{"max_tokens":null}`),
		model(`,"max_output_tokens":256,"defaults":{"min_tokens":128,"n_predict":64},"overrides":{"n_predict":null}`),
		model(`,"max_output_tokens":256,"defaults":{"min_tokens":128,"max_tokens":64},"overrides":{"n_predict":null}`),
		// The other chat spelling isn't removed by a null max_tokens: refused, as requests are.
		model(`,"defaults":{"min_tokens":128,"max_completion_tokens":64},"overrides":{"max_tokens":null}`),
		model(`,"defaults":{"n":3,"best_of":2},"overrides":{"n_cmpl":null}`),
		model(`,"defaults":{"n":3,"best_of":2},"overrides":{"n":null}`),
		// Earlier cases, both ways.
		model(`,"max_output_tokens":256,"overrides":{"min_tokens":128,"n_predict":64}`),
		model(`,"overrides":{"n_cmpl":3,"best_of":2}`),
		model(`,"defaults":{"min_tokens":128,"max_tokens":64}`),
		model(`,"max_output_tokens":64,"overrides":{"min_tokens":128}`),
		model(`,"max_output_tokens":64,"overrides":{"min_tokens":32}`),
		model(`,"defaults":{"n_cmpl":2},"overrides":{"best_of":3}`),
		model(`,"overrides":{"min_tokens":128,"n_predict":null}`),
	} {
		_, err := loadConfigData("", []byte(cfg))
		loads := err == nil
		// The parity: the same model, loaded with the check off, serving the
		// minimal requests the check stands for.
		served := a120Serves(t, cfg)
		if loads != served {
			t.Errorf("%s: loads %v (%v), but its minimal requests served %v", cfg, loads, err, served)
		}
	}
	// The audit's config, loaded under the production profile.
	prod := `{"require_limits":true,"max_generation_seconds":60,"max_request_seconds":90,"media_urls":"none","models":[{"name":"m","max_output_tokens":256,"defaults":{"min_tokens":128,"max_tokens":64},"overrides":{"max_tokens":null},"backends":[{"url":"http://gpu/v1","max_concurrent":2}]}]}`
	if _, err := loadConfigData("", []byte(prod)); err != nil {
		t.Fatalf("the audit's config: %v", err)
	}
}

// a120Serves reports whether a minimal chat, completions and Responses
// request to cfg's model all get past preparation (no 400), with the load
// check skipped (checkParamPolicyOff) so the request path alone decides.
func a120Serves(t *testing.T, cfg string) bool {
	t.Helper()
	checkParamPolicyOff = true
	defer func() { checkParamPolicyOff = false }()
	s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/responses"):
			return a14Response(r, "application/json", strings.NewReader(`{"id":"r","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`)), nil
		default:
			return a119OK(r)
		}
	})
	s.scraper = nil
	defer closeStores(s)
	for path, body := range map[string]string{
		"/v1/chat/completions": `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
		"/v1/completions":      `{"model":"m","prompt":"hi"}`,
		"/v1/responses":        `{"model":"m","input":"hi","store":false}`,
	} {
		if w := a14Request(s, tok, path, body); w.Code == 400 {
			return false
		}
	}
	return true
}

// L1: once the drain begins, a reload (a late SIGHUP's) publishes nothing.
func TestAudit121NoReloadWhileDraining(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	s.scraper = nil
	defer closeStores(s)
	before := s.cfg.Load()
	if err := os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]},{"name":"n","backends":[{"url":"http://gpu/v1"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	s.draining.Store(true)
	if err := s.reload(); err != nil || s.cfg.Load() != before {
		t.Fatalf("reloaded while draining: %v", err)
	}
	s.draining.Store(false)
	if err := s.reload(); err != nil || s.cfg.Load() == before {
		t.Fatalf("reload: %v", err)
	}
}

// CONFIG-001: If-Match is compared with the version the change would be made
// to: an edit to config.json since the client's read gets 412 on a save and
// a restore, and the file is left exactly as edited.
func TestA128ConfigIfMatchIsTheBase(t *testing.T) {
	dir := t.TempDir()
	s, _ := a128Server(t, dir)
	if err := s.snapshotConfig(); err != nil {
		t.Fatal(err)
	}
	versions, _ := filepath.Glob(filepath.Join(s.historyDir(), "config-*.json"))
	if len(versions) == 0 {
		t.Fatal("no history version")
	}
	tagA, err := configETag(s.cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := os.ReadFile(s.cfgPath)
	b := []byte(strings.Replace(string(a), `"max_output_tokens":16`, `"max_output_tokens":17`, 1))
	if err := os.WriteFile(s.cfgPath, b, 0o600); err != nil { // the edit outside the router
		t.Fatal(err)
	}
	do := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+adminKey)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("If-Match", tagA)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		return w
	}
	if w := do("PUT", "/admin/config", `{"cooldown_seconds":41}`); w.Code != 412 {
		t.Fatalf("stale save: %d %s", w.Code, w.Body)
	}
	if w := do("POST", "/admin/config/restore", `{"id":"`+filepath.Base(versions[0])+`"}`); w.Code != 412 {
		t.Fatalf("stale restore: %d %s", w.Code, w.Body)
	}
	if got, _ := os.ReadFile(s.cfgPath); string(got) != string(b) {
		t.Fatal("the outside edit was changed")
	}
}

// CAPACITY-001: a line over max_body_mb fails validation without being
// held, and one input is validated at a time.
func TestFix0773Validation(t *testing.T) {
	s, _ := f76Server(t, `"max_body_mb":1,`, &f76Backend{})
	tok, _, _ := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	big := strings.Replace(f76Lines(2, func(int) string { return "m" }), "line-1", strings.Repeat("x", 2<<20), 1)
	id := f76Batch(t, s, tok, big)
	b := f76Wait(t, s, tok, id, terminalStatus)
	if b.Status != "failed" || b.Errors == nil || len(b.Errors.Data) != 1 || b.Errors.Data[0].Code != "line_too_large" || *b.Errors.Data[0].Line != 2 {
		t.Fatalf("oversized line: %s %+v", b.Status, b.Errors)
	}

	// Another validation holds the only slot: the batch waits.
	s.batches.validating <- struct{}{}
	id = f76Batch(t, s, tok, f76Lines(1, func(int) string { return "m" }))
	time.Sleep(100 * time.Millisecond)
	if b, _ := s.batches.get(id); b.Status != "validating" {
		<-s.batches.validating
		t.Fatalf("validated while the slot was taken: %s", b.Status)
	}
	<-s.batches.validating
	if b := f76Wait(t, s, tok, id, terminalStatus); b.Status != "completed" {
		t.Fatalf("after the slot came free: %s %+v", b.Status, b.Errors)
	}
}

// CONFIG-001, CONFIG-002.
func TestFix0774Config(t *testing.T) {
	load := func(extra string) (*Config, error) {
		return loadConfigData(filepath.Join(t.TempDir(), "config.json"), []byte(`{"require_limits":false,`+extra+`"models":[]}`))
	}
	for _, ep := range []string{"/feedback", "/batches", "/batches/x", "/files", "/files/x/content"} {
		if _, err := load(`"extra_endpoints":["` + ep + `"],`); err == nil {
			t.Errorf("extra_endpoints %s accepted", ep)
		}
	}
	if _, err := load(`"extra_endpoints":["/tokenize","/filesystem"],`); err != nil {
		t.Errorf("valid extensions refused: %v", err)
	}
	if _, err := load(`"shadow_max_inflight":-1,`); err == nil {
		t.Error("negative shadow_max_inflight accepted")
	}
	for extra, want := range map[string]int{``: 2, `"shadow_max_inflight":0,`: 2, `"shadow_max_inflight":1,`: 1, `"shadow_max_inflight":64,`: 64} {
		c, err := load(extra)
		if err != nil || c.ShadowMaxInflight != want {
			t.Errorf("%q: %v %v", extra, c, err)
		}
	}
	if _, err := load(`"shadow_max_inflight":65,`); err == nil {
		t.Error("65 accepted")
	}
}
