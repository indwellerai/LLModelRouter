package main

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryListsPrefixModels(t *testing.T) {
	up := httptest.NewServer(newMockHandler([]string{"llama-3.3-8b", "phi-4-mini", "shadowed"}, 0))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{
		{Name: "local/*", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
		{Name: "local/shadowed", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "shadowed"}}},
	})
	e.s.scraper.tick(true)
	_, body := e.do(t, "GET", "/v1/models", e.token, "")
	for _, want := range []string{`"local/llama-3.3-8b"`, `"local/phi-4-mini"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %s in %s", want, body)
		}
	}
	if strings.Count(body, `"local/shadowed"`) != 1 {
		t.Fatalf("an exact route must not be listed twice: %s", body)
	}
	if strings.Contains(body, `"local/*"`) {
		t.Fatal("the wildcard itself must not be listed")
	}
	// Key allowlist applies to discovered names.
	tok, _, _ := e.s.keys.Add("narrow", []string{"local/phi*"}, 0)
	_, body = e.do(t, "GET", "/v1/models", tok, "")
	if !strings.Contains(body, "local/phi-4-mini") || strings.Contains(body, "llama") {
		t.Fatalf("allowlist not applied to discovered models: %s", body)
	}
	// Discovered names actually route.
	if resp, b := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/phi-4-mini","messages":[{"role":"user","content":"x"}]}`); resp.StatusCode != 200 || !strings.Contains(b, `"model":"phi-4-mini"`) {
		t.Fatalf("route discovered model: %d %s", resp.StatusCode, b)
	}
	_, cfg := e.do(t, "GET", "/admin/config", adminKey, "")
	if !strings.Contains(cfg, `"discovered":{"local/*":[`) {
		t.Fatalf("config view should expose discovered models: %s", cfg)
	}
}

func TestDiscoveryKeepsLastListWhenBackendDown(t *testing.T) {
	up := httptest.NewServer(newMockHandler([]string{"a"}, 0))
	e := newTestEnv(t, []ModelConfig{{Name: "p/*", Backends: []BackendConfig{{URL: up.URL + "/v1"}}}})
	e.s.scraper.tick(true)
	up.Close()
	e.s.disc.dirty.Store(true)
	e.s.scraper.tick(true)
	if got := e.s.disc.get(e.s.router.Load().wildNamed("p/*")); len(got) != 1 || got[0] != "a" {
		t.Fatalf("should keep the last known list on failure: %v", got)
	}
}

func TestRPMLimit(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	tok, _, err := e.s.keys.AddWith(Key{Name: "bot", RPM: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
			t.Fatalf("request %d under limit: %d", i, resp.StatusCode)
		}
	}
	resp, body := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","messages":[]}`)
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" || !strings.Contains(body, "requests per minute") {
		t.Fatalf("third request: %d %q %s", resp.StatusCode, resp.Header.Get("Retry-After"), body)
	}
	// Other keys are unaffected.
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("other key: %d", resp.StatusCode)
	}
	now := time.Now()
	if ok, wait := e.s.keys.allowRate(&Key{ID: "x", RPM: 1}, now); !ok || wait != 0 {
		t.Fatal("fresh key should be allowed")
	}
	if ok, wait := e.s.keys.allowRate(&Key{ID: "x", RPM: 1}, now.Add(61*time.Second)); !ok || wait != 0 {
		t.Fatal("window should slide after a minute")
	}
}

func TestTokenQuotas(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	tok, k, _ := e.s.keys.AddWith(Key{Name: "capped", DailyTokens: 10})
	// Each mock call uses prompt words + reply words ("echo: a b c d" = 5 + 4 prompt words... ) — just go until capped.
	var last int
	for i := 0; i < 10; i++ {
		resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","max_tokens":1,"messages":[{"role":"user","content":"a b c d"}]}`)
		last = resp.StatusCode
		if last == 429 {
			break
		}
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) { // wait for the deferred usage record
			if d, _ := e.s.usage.KeyTokens(k.ID, time.Now()); d > 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	if last != 429 {
		t.Fatal("daily quota never enforced")
	}
	// The same request again: refused, whether nothing is left or what it
	// may use doesn't fit what is (counted at admission).
	resp, body := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","max_tokens":1,"messages":[{"role":"user","content":"a b c d"}]}`)
	if resp.StatusCode != 429 || !strings.Contains(strings.ToLower(body), "daily") || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("quota response: %d %s", resp.StatusCode, body)
	}
	// Raising the quota via the admin API unblocks immediately.
	if r, b := e.do(t, "PATCH", "/admin/keys/capped", adminKey, `{"daily_tokens":0,"monthly_tokens":100000,"rpm":30}`); r.StatusCode != 200 {
		t.Fatalf("patch limits: %d %s", r.StatusCode, b)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","max_tokens":1,"messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("after raising quota: %d", resp.StatusCode)
	}
	_, keys := e.do(t, "GET", "/admin/keys", adminKey, "")
	if !strings.Contains(keys, `"monthly_tokens":100000`) || !strings.Contains(keys, `"rpm":30`) || !strings.Contains(keys, `"tokens_today":`) {
		t.Fatalf("key view: %s", keys)
	}
	if _, _, err := e.s.keys.AddWith(Key{Name: "neg", DailyTokens: -1}); err == nil {
		t.Fatal("negative quota accepted")
	}
}

func TestConfigHistoryAndRestore(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("first", up.URL, ""))
	put := func(models string) {
		t.Helper()
		if resp, b := e.do(t, "PUT", "/admin/config", adminKey, `{"models":`+models+`}`); resp.StatusCode != 200 {
			t.Fatalf("put: %d %s", resp.StatusCode, b)
		}
	}
	put(`[{"name":"first","backends":[{"url":"` + up.URL + `/v1","api_key":"sk-secret-1"}]},{"name":"second","backends":[{"url":"` + up.URL + `/v1"}]}]`)
	put(`[{"name":"third","backends":[{"url":"` + up.URL + `/v1"}]}]`)

	_, body := e.do(t, "GET", "/admin/config/history", adminKey, "")
	var h struct {
		Versions []historyEntry `json:"versions"`
	}
	json.Unmarshal([]byte(body), &h)
	if len(h.Versions) != 2 {
		t.Fatalf("expected 2 snapshots, got %s", body)
	}
	newest := h.Versions[0] // the config just before the last save: first + second
	if strings.Join(newest.Models, ",") != "first,second" || strings.Join(newest.Removed, ",") != "first,second" || strings.Join(newest.Added, ",") != "third" {
		t.Fatalf("diff: %+v", newest)
	}
	_, v := e.do(t, "GET", "/admin/config/history/"+newest.ID, adminKey, "")
	if strings.Contains(v, "sk-secret-1") || strings.Contains(v, adminKey) {
		t.Fatalf("history view leaks secrets: %s", v)
	}
	if resp, _ := e.do(t, "GET", "/admin/config/history/..%2Fconfig.json", adminKey, ""); resp.StatusCode != 404 {
		t.Fatalf("path traversal must be rejected: %d", resp.StatusCode)
	}

	if resp, b := e.do(t, "POST", "/admin/config/restore", adminKey, `{"id":"`+newest.ID+`"}`); resp.StatusCode != 200 {
		t.Fatalf("restore: %d %s", resp.StatusCode, b)
	}
	if e.s.router.Load().exact["second"] == nil || e.s.router.Load().exact["third"] != nil {
		t.Fatal("restore did not bring back the old models")
	}
	raw, _ := os.ReadFile(filepath.Join(e.dir, "config.json"))
	if !strings.Contains(string(raw), "sk-secret-1") || !strings.Contains(string(raw), adminKey) {
		t.Fatalf("restore must keep secrets and the current admin key: %s", raw)
	}
	// The restore itself was snapshotted, so it can be undone.
	_, body = e.do(t, "GET", "/admin/config/history", adminKey, "")
	json.Unmarshal([]byte(body), &h)
	if len(h.Versions) != 3 {
		t.Fatalf("restore should snapshot first: %d versions", len(h.Versions))
	}
	// Retention.
	for i := 0; i < historyKeep+3; i++ {
		e.s.snapshotConfig()
	}
	files, _ := os.ReadDir(e.s.historyDir())
	if len(files) != historyKeep {
		t.Fatalf("keeps %d versions, want %d", len(files), historyKeep)
	}
}
