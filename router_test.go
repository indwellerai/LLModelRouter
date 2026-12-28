package main

import (
	"bufio"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const adminKey = "admin-secret"

func mockUpstream(t *testing.T) *httptest.Server {
	t.Helper()
	up := httptest.NewServer(newMockHandler([]string{"up-model"}, 0))
	t.Cleanup(up.Close)
	return up
}

func deadURL(t *testing.T) string {
	t.Helper()
	s := httptest.NewServer(http.NotFoundHandler())
	u := s.URL
	s.Close()
	return u
}

type testEnv struct {
	s     *Server
	url   string
	token string
	dir   string
}

func newTestEnv(t *testing.T, models []ModelConfig) *testEnv {
	t.Helper()
	dir := t.TempDir()
	cfg := map[string]any{"listen": ":0", "admin_key": adminKey, "cooldown_seconds": 30, "models": models}
	data, _ := json.Marshal(cfg)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := newServer(path)
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := s.keys.Add("alice", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(s.routes())
	t.Cleanup(func() { front.Close(); closeStores(s) })
	return &testEnv{s: s, url: front.URL, token: token, dir: dir}
}

func (e *testEnv) do(t *testing.T, method, path, token, body string) (*http.Response, string) {
	t.Helper()
	req, _ := http.NewRequest(method, e.url+path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

// waitUsage waits for the deferred usage record of in-flight requests.
func (e *testEnv) waitUsage(t *testing.T, user string, requests int64) *Agg {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if a := e.s.usage.Totals(daysAgo(0), byUser)[user]; a != nil && a.Requests >= requests {
			return a
		}
		if time.Now().After(deadline) {
			t.Fatalf("usage for %s did not reach %d requests", user, requests)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func oneBackend(name, url, upstream string) []ModelConfig {
	return []ModelConfig{{Name: name, Backends: []BackendConfig{{URL: url + "/v1", Model: upstream}}}}
}

func TestAuth(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, "up-model"))
	if resp, _ := e.do(t, "GET", "/v1/models", "", ""); resp.StatusCode != 401 {
		t.Fatalf("no key: got %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "GET", "/v1/models", "sk-mr-wrong", ""); resp.StatusCode != 401 {
		t.Fatalf("bad key: got %d", resp.StatusCode)
	}
	resp, body := e.do(t, "GET", "/v1/models", e.token, "")
	if resp.StatusCode != 200 || !strings.Contains(body, `"id":"mock"`) {
		t.Fatalf("models: %d %s", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "GET", "/v1/models/mock", e.token, ""); resp.StatusCode != 200 {
		t.Fatalf("get model: %d", resp.StatusCode)
	}
}

func TestChatNonStream(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, "up-model"))
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token,
		`{"model":"mock","messages":[{"role":"user","content":"hello there world"}]}`)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	var out struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct{ Content string } `json:"message"`
		} `json:"choices"`
	}
	json.Unmarshal([]byte(body), &out)
	if out.Model != "up-model" {
		t.Fatalf("upstream should receive pinned model name, got %q", out.Model)
	}
	if out.Choices[0].Message.Content != "echo: hello there world" {
		t.Fatalf("content %q", out.Choices[0].Message.Content)
	}
	a := e.waitUsage(t, "alice", 1)
	if a.PromptTokens != 3 || a.CompletionTokens != 4 || a.TotalTokens != 7 {
		t.Fatalf("usage %+v", a)
	}
}

func readSSE(t *testing.T, body string) (events []string, done bool) {
	t.Helper()
	sc := bufio.NewScanner(strings.NewReader(body))
	for sc.Scan() {
		line := sc.Text()
		if d, ok := strings.CutPrefix(line, "data: "); ok {
			if d == "[DONE]" {
				done = true
				continue
			}
			events = append(events, d)
		}
	}
	return events, done
}

func TestStreamInjectsAndHidesUsage(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, "up-model"))
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token,
		`{"model":"mock","stream":true,"messages":[{"role":"user","content":"one two three"}]}`)
	if resp.StatusCode != 200 || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("status %d type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	events, done := readSSE(t, body)
	if !done {
		t.Fatal("missing [DONE]")
	}
	var text strings.Builder
	for _, ev := range events {
		if strings.Contains(ev, `"choices":[]`) {
			t.Fatalf("client didn't ask for usage but got usage-only chunk: %s", ev)
		}
		var c struct {
			Choices []struct {
				Delta struct{ Content string } `json:"delta"`
			} `json:"choices"`
		}
		json.Unmarshal([]byte(ev), &c)
		for _, ch := range c.Choices {
			text.WriteString(ch.Delta.Content)
		}
	}
	if text.String() != "echo: one two three" {
		t.Fatalf("streamed text %q", text.String())
	}
	a := e.waitUsage(t, "alice", 1)
	if a.PromptTokens != 3 || a.CompletionTokens != 4 {
		t.Fatalf("stream usage not captured: %+v", a)
	}
	if r := e.s.usage.Recent(1)[0]; !r.Stream || r.TTFTMs < 0 {
		t.Fatalf("record %+v", r)
	}
}

func TestStreamKeepsRequestedUsage(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, "up-model"))
	_, body := e.do(t, "POST", "/v1/chat/completions", e.token,
		`{"model":"mock","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hi"}]}`)
	events, _ := readSSE(t, body)
	last := events[len(events)-1]
	if !strings.Contains(last, `"usage"`) || !strings.Contains(last, `"choices":[]`) {
		t.Fatalf("client asked for usage chunk; last event: %s", last)
	}
	e.waitUsage(t, "alice", 1)
}

func TestLegacyCompletionsStream(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, "up-model"))
	_, body := e.do(t, "POST", "/v1/completions", e.token, `{"model":"mock","stream":true,"prompt":"a b"}`)
	if _, done := readSSE(t, body); !done {
		t.Fatalf("completions stream incomplete: %s", body)
	}
	if a := e.waitUsage(t, "alice", 1); a.TotalTokens == 0 {
		t.Fatal("no usage for /completions stream")
	}
}

func TestEmbeddings(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("embed", up.URL, "up-model"))
	resp, body := e.do(t, "POST", "/v1/embeddings", e.token, `{"model":"embed","input":["a b c","d"]}`)
	if resp.StatusCode != 200 || !strings.Contains(body, `"embedding"`) {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if a := e.waitUsage(t, "alice", 1); a.PromptTokens != 4 {
		t.Fatalf("usage %+v", a)
	}
}

func TestFailoverOnConnectionError(t *testing.T) {
	up := mockUpstream(t)
	dead := deadURL(t)
	e := newTestEnv(t, []ModelConfig{{Name: "mock", Backends: []BackendConfig{
		{URL: dead + "/v1", Model: "up-model"}, {URL: up.URL + "/v1", Model: "up-model"},
	}}})
	for i := range 4 {
		resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"mock","messages":[{"role":"user","content":"x"}]}`)
		if resp.StatusCode != 200 {
			t.Fatalf("request %d: %d %s", i, resp.StatusCode, body)
		}
	}
	now := time.Now().UnixNano()
	for _, b := range e.s.router.Load().routes[0].Backends {
		if b.URL == dead+"/v1" && !b.coolingAt(now) {
			t.Fatal("dead backend should be cooling down")
		}
		if b.URL == up.URL+"/v1" && b.coolingAt(now) {
			t.Fatal("healthy backend should not be cooling")
		}
	}
}

func TestFailoverOn5xx(t *testing.T) {
	up := mockUpstream(t)
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "overloaded", http.StatusServiceUnavailable)
	}))
	t.Cleanup(broken.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "mock", Backends: []BackendConfig{
		{URL: broken.URL + "/v1", Model: "up-model"}, {URL: up.URL + "/v1", Model: "up-model"},
	}}})
	for range 3 {
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"mock","messages":[{"role":"user","content":"x"}]}`); resp.StatusCode != 200 {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}
	}
}

func TestAllBackendsDown(t *testing.T) {
	e := newTestEnv(t, oneBackend("mock", deadURL(t), ""))
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"mock","messages":[]}`)
	if resp.StatusCode != 502 || !strings.Contains(body, "upstream_unavailable") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
}

func TestClientErrorNotRetried(t *testing.T) {
	up1, up2 := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "bad", Backends: []BackendConfig{
		{URL: up1.URL + "/v1", Model: "fail400"}, {URL: up2.URL + "/v1", Model: "fail400"},
	}}})
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"bad","messages":[]}`)
	if resp.StatusCode != 400 || !strings.Contains(body, "mock_bad_request") {
		t.Fatalf("upstream 400 should pass through: %d %s", resp.StatusCode, body)
	}
	var total int64
	for _, b := range e.s.router.Load().routes[0].Backends {
		total += b.requests.Load()
		if b.coolingAt(time.Now().UnixNano()) {
			t.Fatal("4xx must not cool a backend")
		}
	}
	if total != 1 {
		t.Fatalf("4xx must not be retried; %d attempts", total)
	}
}

func TestPrefixRoute(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "local/*", Backends: []BackendConfig{{URL: up.URL + "/v1"}}}})
	_, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/qwen-test","messages":[{"role":"user","content":"x"}]}`)
	if !strings.Contains(body, `"model":"qwen-test"`) {
		t.Fatalf("prefix should be stripped upstream: %s", body)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/","messages":[]}`); resp.StatusCode != 404 {
		t.Fatalf("bare prefix should not match: %d", resp.StatusCode)
	}
}

func TestUnknownModelAndBadBody(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, ""))
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"nope"}`); resp.StatusCode != 404 {
		t.Fatalf("unknown model: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `not json`); resp.StatusCode != 400 {
		t.Fatalf("bad json: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"messages":[]}`); resp.StatusCode != 400 {
		t.Fatalf("missing model: %d", resp.StatusCode)
	}
}

func TestKeyModelAllowlist(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "small", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
		{Name: "big", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
	})
	tok, _, _ := e.s.keys.Add("bob", []string{"small"}, 0)
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"big","messages":[]}`); resp.StatusCode != 404 { // answered as unknown
		t.Fatalf("disallowed model: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"small","messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("allowed model: %d", resp.StatusCode)
	}
	if _, body := e.do(t, "GET", "/v1/models", tok, ""); strings.Contains(body, `"big"`) {
		t.Fatalf("model list should be filtered: %s", body)
	}
}

func TestConcurrencyLimit(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("slow", up.URL, "sleep"))
	tok, _, _ := e.s.keys.Add("carol", nil, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"slow","messages":[]}`)
	}()
	time.Sleep(100 * time.Millisecond)
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"slow","messages":[]}`); resp.StatusCode != 429 {
		t.Fatalf("second concurrent request should be 429, got %d", resp.StatusCode)
	}
	wg.Wait()
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"slow","messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("after first finished: %d", resp.StatusCode)
	}
}

func TestLeastBusyBalancing(t *testing.T) {
	up1, up2 := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "mock", Backends: []BackendConfig{
		{URL: up1.URL + "/v1", Model: "sleep"}, {URL: up2.URL + "/v1", Model: "sleep"},
	}}})
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"mock","messages":[]}`)
		}()
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
	bs := e.s.router.Load().routes[0].Backends
	if bs[0].requests.Load() != 3 || bs[1].requests.Load() != 3 {
		t.Fatalf("expected 3/3 split, got %d/%d", bs[0].requests.Load(), bs[1].requests.Load())
	}
}

func TestAdminAPI(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, ""))
	if resp, _ := e.do(t, "GET", "/admin/keys", "", ""); resp.StatusCode != 401 {
		t.Fatalf("admin without key: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "GET", "/admin/keys", e.token, ""); resp.StatusCode != 401 {
		t.Fatalf("user key must not be admin: %d", resp.StatusCode)
	}
	resp, body := e.do(t, "POST", "/admin/keys", adminKey, `{"name":"dave","models":["mock"]}`)
	if resp.StatusCode != 201 {
		t.Fatalf("create: %d %s", resp.StatusCode, body)
	}
	var created struct{ Key, ID string }
	json.Unmarshal([]byte(body), &created)
	if resp, _ := e.do(t, "GET", "/v1/models", created.Key, ""); resp.StatusCode != 200 {
		t.Fatalf("new key should work: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "POST", "/admin/keys", adminKey, `{"name":"DAVE"}`); resp.StatusCode != 400 {
		t.Fatalf("duplicate name should fail: %d", resp.StatusCode)
	}
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"mock","messages":[{"role":"user","content":"x"}]}`)
	e.waitUsage(t, "alice", 1)
	if resp, body := e.do(t, "GET", "/admin/usage?days=7", adminKey, ""); resp.StatusCode != 200 || !strings.Contains(body, `"alice"`) {
		t.Fatalf("usage: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "GET", "/admin/status", adminKey, ""); resp.StatusCode != 200 || !strings.Contains(body, up.URL) {
		t.Fatalf("status: %d %s", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "DELETE", "/admin/keys/dave", adminKey, ""); resp.StatusCode != 200 {
		t.Fatalf("revoke: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "GET", "/v1/models", created.Key, ""); resp.StatusCode != 401 {
		t.Fatalf("revoked key should fail: %d", resp.StatusCode)
	}
}

func TestWebUIServed(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, ""))
	resp, body := e.do(t, "GET", "/ui/", "", "")
	if resp.StatusCode != 200 || !strings.Contains(body, "<title>") {
		t.Fatalf("ui: %d %s", resp.StatusCode, truncate(body, 200))
	}
	if resp.Header.Get("Content-Security-Policy") == "" {
		t.Fatal("ui should send a CSP")
	}
	me, usage := e.do(t, "GET", "/ui/me.html", "", "")
	if me.StatusCode != http.StatusOK || !strings.Contains(body, `href="favicon.svg"`) || !strings.Contains(usage, `href="favicon.svg"`) {
		t.Error("dashboard and usage page must reference the shared icon")
	}
	icon, svg := e.do(t, "GET", "/ui/favicon.svg", "", "")
	if icon.StatusCode != http.StatusOK || !strings.HasPrefix(icon.Header.Get("Content-Type"), "image/svg+xml") || !strings.Contains(svg, "<svg") {
		t.Error("shared app icon unavailable")
	}
	c := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, p := range []string{"/", "/dashboard"} {
		r, err := c.Get(e.url + p)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusFound || r.Header.Get("Location") != "/ui/" {
			t.Fatalf("%s should redirect to /ui/: %d %s", p, r.StatusCode, r.Header.Get("Location"))
		}
	}
	// A 401 must not trigger the browser's native login prompt.
	if resp, _ := e.do(t, "GET", "/admin/status", "wrong", ""); resp.StatusCode != 401 || resp.Header.Get("WWW-Authenticate") != "" {
		t.Fatalf("admin 401 should not challenge: %d %q", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}
}

func writeConfig(t *testing.T, e *testEnv, raw string) string {
	t.Helper()
	p := filepath.Join(e.dir, "config.json")
	if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := e.s.reload(); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestConfigRoundTripKeepsSecrets(t *testing.T) {
	t.Setenv("SOME_KEY", "from-env")
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	path := writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[
		{"name":"cloud","backends":[{"url":"`+up.URL+`/v1","api_key":"sk-literal-secret"}]},
		{"name":"envd","backends":[{"url":"`+up.URL+`/v1","api_key":"env:SOME_KEY"}]}]}`)

	resp, body := e.do(t, "GET", "/admin/config", adminKey, "")
	if resp.StatusCode != 200 {
		t.Fatalf("get config: %d %s", resp.StatusCode, body)
	}
	if strings.Contains(body, "sk-literal-secret") {
		t.Fatal("literal backend key leaked to the UI")
	}
	if !strings.Contains(body, savedKey) || !strings.Contains(body, "env:SOME_KEY") {
		t.Fatalf("expected masked literal and env ref: %s", body)
	}

	// Send the models back unchanged plus a new one; secrets must survive.
	var cfg struct {
		Models []ModelConfig `json:"models"`
	}
	json.Unmarshal([]byte(body), &cfg)
	cfg.Models = append(cfg.Models, ModelConfig{Name: "fresh", Backends: []BackendConfig{{URL: up.URL + "/v1/", Model: "up-model"}}})
	payload, _ := json.Marshal(map[string]any{"models": cfg.Models, "cooldown_seconds": 12})
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, string(payload)); resp.StatusCode != 200 {
		t.Fatalf("put config: %d %s", resp.StatusCode, body)
	}
	saved, _ := os.ReadFile(path)
	if !strings.Contains(string(saved), "sk-literal-secret") || !strings.Contains(string(saved), "env:SOME_KEY") {
		t.Fatalf("secrets lost on save: %s", saved)
	}
	if strings.Contains(string(saved), savedKey) {
		t.Fatal("sentinel written to disk")
	}
	if e.s.cfg.Load().CooldownSeconds != 12 {
		t.Fatal("setting not applied")
	}
	// The new model is live immediately.
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"fresh","messages":[{"role":"user","content":"x"}]}`); resp.StatusCode != 200 {
		t.Fatalf("new model not live: %d %s", resp.StatusCode, body)
	}
}

func TestConfigPutRejectsInvalid(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, ""))
	path := filepath.Join(e.dir, "config.json")
	before, _ := os.ReadFile(path)
	cases := []string{
		`{"models":[{"name":"a","backends":[]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"not a url"}]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}]},{"name":"a","backends":[{"url":"http://y/v1"}]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1","api_key":"__saved__"}]}]}`,
		`{"cooldown_seconds":0}`,
		`{"bogus":1}`,
	}
	for _, c := range cases {
		if resp, body := e.do(t, "PUT", "/admin/config", adminKey, c); resp.StatusCode != 400 {
			t.Errorf("%s: expected 400, got %d %s", c, resp.StatusCode, body)
		}
	}
	after, _ := os.ReadFile(path)
	if string(before) != string(after) {
		t.Fatal("invalid PUT modified config.json")
	}
}

func TestProbe(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, ""))
	_, body := e.do(t, "POST", "/admin/backends/probe", adminKey, `{"url":"`+up.URL+`/v1"}`)
	var res struct {
		OK     bool     `json:"ok"`
		Models []string `json:"models"`
		Error  string   `json:"error"`
	}
	json.Unmarshal([]byte(body), &res)
	if !res.OK || len(res.Models) != 1 || res.Models[0] != "up-model" {
		t.Fatalf("probe: %s", body)
	}
	_, body = e.do(t, "POST", "/admin/backends/probe", adminKey, `{"url":"`+deadURL(t)+`/v1"}`)
	res = struct {
		OK     bool     `json:"ok"`
		Models []string `json:"models"`
		Error  string   `json:"error"`
	}{}
	json.Unmarshal([]byte(body), &res)
	if res.OK || res.Error == "" {
		t.Fatalf("dead probe should fail with an error: %s", body)
	}
}

func TestKeyPatch(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "small", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
		{Name: "big", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
	})
	if resp, body := e.do(t, "PATCH", "/admin/keys/alice", adminKey, `{"models":["small"],"max_concurrent":2}`); resp.StatusCode != 200 {
		t.Fatalf("patch: %d %s", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"big","messages":[]}`); resp.StatusCode != 404 { // answered as unknown
		t.Fatalf("allowlist not enforced after patch: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "PATCH", "/admin/keys/nobody", adminKey, `{"max_concurrent":1}`); resp.StatusCode != 404 {
		t.Fatalf("patch missing key: %d", resp.StatusCode)
	}
	e.s.keys.Add("bob", nil, 0)
	if resp, _ := e.do(t, "PATCH", "/admin/keys/alice", adminKey, `{"name":"Bob"}`); resp.StatusCode != 400 {
		t.Fatalf("rename onto existing name should fail: %d", resp.StatusCode)
	}
	_, body := e.do(t, "GET", "/admin/keys", adminKey, "")
	if !strings.Contains(body, `"max_concurrent":2`) {
		t.Fatalf("keys list: %s", body)
	}
}

func TestUsageSeries(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, ""))
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"mock","messages":[{"role":"user","content":"a b"}]}`)
	e.waitUsage(t, "alice", 1)
	_, body := e.do(t, "GET", "/admin/usage?days=7", adminKey, "")
	var res struct {
		Series []SeriesRow `json:"series"`
	}
	json.Unmarshal([]byte(body), &res)
	if len(res.Series) != 1 || res.Series[0].User != "alice" || res.Series[0].Model != "mock" || res.Series[0].TotalTokens == 0 {
		t.Fatalf("series: %s", body)
	}
	_, body = e.do(t, "GET", "/admin/keys", adminKey, "")
	if !strings.Contains(body, `"requests_30d":1`) || strings.Contains(body, `"last_used":"0001`) {
		t.Fatalf("key usage fields: %s", body)
	}
}

func TestKeysAndConfigHotReload(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("mock", up.URL, ""))
	// A second store on the same file stands in for the CLI.
	cli, err := openKeyStore(filepath.Join(e.dir, "data", "keys.json"))
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := cli.Add("erin", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := e.s.keys.reloadIfChanged(); err != nil || !changed {
		t.Fatalf("reload: %v %v", changed, err)
	}
	if resp, _ := e.do(t, "GET", "/v1/models", tok, ""); resp.StatusCode != 200 {
		t.Fatalf("CLI-created key should work after reload: %d", resp.StatusCode)
	}

	cfg := map[string]any{"admin_key": adminKey, "models": []ModelConfig{
		{Name: "mock", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
		{Name: "added", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
	}}
	data, _ := json.Marshal(cfg)
	os.WriteFile(filepath.Join(e.dir, "config.json"), data, 0o600)
	if resp, body := e.do(t, "POST", "/admin/reload", adminKey, ""); resp.StatusCode != 200 {
		t.Fatalf("reload: %d %s", resp.StatusCode, body)
	}
	if _, body := e.do(t, "GET", "/v1/models", e.token, ""); !strings.Contains(body, `"added"`) {
		t.Fatalf("new model after reload: %s", body)
	}
}

func TestUsagePersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	u.Record(Record{Time: time.Now().UTC(), User: "alice", Model: "m", Status: 200, PromptTokens: 5, CompletionTokens: 7, TotalTokens: 12})
	u.Close()
	u2, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer u2.Close()
	if a := u2.Totals(daysAgo(0), byUser)["alice"]; a == nil || a.TotalTokens != 12 {
		t.Fatalf("usage not reloaded from disk: %+v", a)
	}
}

func TestConfigValidation(t *testing.T) {
	dir := t.TempDir()
	bad := map[string]string{
		"unknown field": `{"modles":[]}`,
		"no backends":   `{"models":[{"name":"a","backends":[]}]}`,
		"bad url":       `{"models":[{"name":"a","backends":[{"url":"localhost:8000"}]}]}`,
		"duplicate":     `{"models":[{"name":"a","backends":[{"url":"http://x/v1"}]},{"name":"a","backends":[{"url":"http://y/v1"}]}]}`,
	}
	for name, body := range bad {
		p := filepath.Join(dir, "c.json")
		os.WriteFile(p, []byte(body), 0o600)
		if _, err := loadConfig(p); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	t.Setenv("MR_TEST_KEY", "from-env")
	p := filepath.Join(dir, "ok.json")
	os.WriteFile(p, []byte(`{"admin_key":"env:MR_TEST_KEY","models":[{"name":"a","backends":[{"url":"http://x:1/v1/"}]}]}`), 0o600)
	c, err := loadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if c.AdminKey != "from-env" || c.Models[0].Backends[0].URL != "http://x:1/v1" || c.Listen != ":4000" {
		t.Fatalf("defaults/env not applied: %+v", c)
	}
}

// BenchmarkProxyOverhead compares a direct call to the mock backend with the
// same call through the router, so the difference is the router's cost.
func BenchmarkProxyOverhead(b *testing.B) {
	log.SetOutput(io.Discard)
	defer log.SetOutput(os.Stderr)
	up := httptest.NewServer(newMockHandler([]string{"up-model"}, 0))
	defer up.Close()
	e := newTestEnvB(b, oneBackend("mock", up.URL, "up-model"))
	body := `{"model":"mock","messages":[{"role":"user","content":"hello there"}]}`
	run := func(b *testing.B, url, token string) {
		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				req, _ := http.NewRequest("POST", url, strings.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+token)
				// b.Error, not Fatal: this is not the benchmark's goroutine.
				if err := benchAnswered(client.Do(req)); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	b.Run("direct", func(b *testing.B) { run(b, up.URL+"/v1/chat/completions", "") })
	b.Run("via-router", func(b *testing.B) { run(b, e.url+"/v1/chat/completions", e.token) })
}

func newTestEnvB(b *testing.B, models []ModelConfig) *testEnv {
	dir := b.TempDir()
	data, _ := json.Marshal(map[string]any{"admin_key": adminKey, "models": models})
	path := filepath.Join(dir, "config.json")
	os.WriteFile(path, data, 0o600)
	s, err := newServer(path)
	if err != nil {
		b.Fatal(err)
	}
	token, _, _ := s.keys.Add("bench", nil, 0)
	front := httptest.NewServer(s.routes())
	b.Cleanup(func() { front.Close(); closeStores(s) })
	return &testEnv{s: s, url: front.URL, token: token, dir: dir}
}
