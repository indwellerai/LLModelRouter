package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func backendByURL(t *testing.T, e *testEnv, route, prefix string) *Backend {
	t.Helper()
	for _, b := range e.s.router.Load().exact[route].Backends {
		if strings.HasPrefix(b.URL, prefix) {
			return b.Backend
		}
	}
	t.Fatalf("no backend %s in %s", prefix, route)
	return nil
}

func TestDisabledBackendDrains(t *testing.T) {
	a, b := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: a.URL + "/v1", Disabled: true}, {URL: b.URL + "/v1"},
	}}})
	for range 4 {
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}
	}
	if n := backendByURL(t, e, "m", a.URL).requests.Load(); n != 0 {
		t.Fatalf("disabled backend got %d requests", n)
	}
	_, status := e.do(t, "GET", "/admin/status", adminKey, "")
	if !strings.Contains(status, `"disabled":true`) {
		t.Fatalf("status should show disabled: %s", status)
	}
}

func TestAllDisabled(t *testing.T) {
	a, fb := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "m", Backends: []BackendConfig{{URL: a.URL + "/v1", Disabled: true}}},
		{Name: "only", Backends: []BackendConfig{{URL: a.URL + "/v1", Model: "x", Disabled: true}}},
		{Name: "cloud", Backends: []BackendConfig{{URL: fb.URL + "/v1", Model: "cloud-model"}}},
	})
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"only","messages":[]}`); resp.StatusCode != 503 || !strings.Contains(body, "model_unavailable") {
		t.Fatalf("all disabled, no fallback: %d %s", resp.StatusCode, body)
	}
	// Same situation with a fallback: served by the fallback.
	e2 := newTestEnv(t, []ModelConfig{
		{Name: "m", Backends: []BackendConfig{{URL: a.URL + "/v1", Disabled: true}}, Fallbacks: []string{"cloud"}},
		{Name: "cloud", Backends: []BackendConfig{{URL: fb.URL + "/v1", Model: "cloud-model"}}},
	})
	resp, body := e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m","messages":[{"role":"user","content":"x"}]}`)
	if resp.StatusCode != 200 || !strings.Contains(body, `"model":"cloud-model"`) {
		t.Fatalf("fallback while drained: %d %s", resp.StatusCode, body)
	}
}

func TestPriorityTiers(t *testing.T) {
	local, cloud := mockUpstream(t), mockUpstream(t)
	dead := deadURL(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: cloud.URL + "/v1", Priority: 1}, {URL: local.URL + "/v1"},
	}}})
	for range 5 {
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
	}
	if n := backendByURL(t, e, "m", cloud.URL).requests.Load(); n != 0 {
		t.Fatalf("priority 1 backend used while priority 0 was healthy: %d", n)
	}
	// Priority 0 down -> priority 1 takes over.
	e2 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: dead + "/v1"}, {URL: cloud.URL + "/v1", Priority: 1},
	}}})
	e2.s.scraper.tick(true)
	for range 3 {
		if resp, _ := e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
			t.Fatalf("failover to priority 1: %d", resp.StatusCode)
		}
	}
}

func TestMaxLoadSpillsOver(t *testing.T) {
	local, cloud := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: local.URL + "/v1", Model: "sleep", MaxLoad: 1}, {URL: cloud.URL + "/v1", Model: "sleep", Priority: 1},
	}}})
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
		}()
	}
	wg.Wait()
	l, c := backendByURL(t, e, "m", local.URL).requests.Load(), backendByURL(t, e, "m", cloud.URL).requests.Load()
	if l < 1 || c < 1 {
		t.Fatalf("expected spill-over once local was full: local=%d cloud=%d", l, c)
	}
}

func TestFallbackModelUsesItsOwnParams(t *testing.T) {
	up, last := captureUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "qwen", Backends: []BackendConfig{{URL: deadURL(t) + "/v1"}},
			Defaults: map[string]json.RawMessage{"chat_template_kwargs": raw(`{"enable_thinking":false}`)}, Fallbacks: []string{"cloud"}},
		{Name: "cloud", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "gpt"}},
			Defaults: map[string]json.RawMessage{"max_tokens": raw(`100`)}},
	})
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"qwen","messages":[{"role":"user","content":"x"}]}`)
	if resp.StatusCode != 200 {
		t.Fatalf("fallback: %d %s", resp.StatusCode, body)
	}
	got := last()
	if _, leaked := got["chat_template_kwargs"]; leaked || got["max_tokens"] != float64(100) || got["model"] != "gpt" {
		t.Fatalf("fallback should use the fallback model's params only: %v", got)
	}
	e.waitUsage(t, "alice", 1)
	r := e.s.usage.Recent(1)[0]
	if r.ServedBy != "cloud" || r.Model != "qwen" || r.Applied != "default max_tokens" {
		t.Fatalf("record: served_by=%q model=%q applied=%q", r.ServedBy, r.Model, r.Applied)
	}
}

func TestFallbackRespectsKeyAllowlist(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "local", Backends: []BackendConfig{{URL: deadURL(t) + "/v1"}}, Fallbacks: []string{"cloud"}},
		{Name: "cloud", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
	})
	tok, _, _ := e.s.keys.Add("restricted", []string{"local"}, 0)
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"local","messages":[]}`); resp.StatusCode != 502 {
		t.Fatalf("key without access to the fallback must not use it: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local","messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("unrestricted key should fall back: %d", resp.StatusCode)
	}
}

func TestRoutingConfigValidation(t *testing.T) {
	bad := []string{
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"fallbacks":["a"]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"fallbacks":["missing"]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"fallbacks":["p/*"]},{"name":"p/*","backends":[{"url":"http://x/v1"}]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1","priority":-1}]}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1","max_load":-2}]}]}`,
	}
	for _, b := range bad {
		if _, err := parseConfig([]byte(b)); err == nil {
			t.Errorf("accepted: %s", b)
		}
	}
	ok := `{"models":[{"name":"a","backends":[{"url":"http://x/v1","priority":2,"max_load":8,"disabled":true}],"fallbacks":["b"]},{"name":"b","backends":[{"url":"http://y/v1"}]}]}`
	if _, err := parseConfig([]byte(ok)); err != nil {
		t.Fatal(err)
	}
}

// H2: aliases sharing one deployment keep their own policy.
func TestSharedBackendPolicyPerRoute(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "off", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model", Disabled: true}}},
		{Name: "on", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model"}}},
		{Name: "other", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
	})
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"off"}`); resp.StatusCode != 503 {
		t.Fatalf("disabled alias must stay disabled: %d %s", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"on"}`); resp.StatusCode != 200 {
		t.Fatal("enabled alias should work")
	}
	rt := e.s.router.Load()
	if rt.exact["off"].Backends[0].Backend != rt.exact["on"].Backends[0].Backend {
		t.Fatal("the deployment's runtime state should still be shared")
	}
	// An unpinned exact route serves its own name: another deployment.
	if rt.exact["other"].Backends[0].Backend == rt.exact["on"].Backends[0].Backend {
		t.Fatal("routes serving different models share one deployment")
	}
}

func TestBuildRouterDoesNotMutatePrevious(t *testing.T) {
	c1 := &Config{CooldownSeconds: 30, Models: []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://x/v1", Priority: 1}}}}}
	c2 := &Config{CooldownSeconds: 30, Models: []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://x/v1", Priority: 7, Disabled: true}}}}}
	r1 := buildRouter(c1, nil)
	r2 := buildRouter(c2, r1)
	if b := r1.exact["m"].Backends[0]; b.priority != 1 || b.disabled {
		t.Fatalf("old snapshot changed: %+v", b)
	}
	if r2.exact["m"].Backends[0].Backend != r1.exact["m"].Backends[0].Backend || r2.cfg != c2 {
		t.Fatal("new snapshot should share runtime state and carry its config")
	}
}

// H3: wildcard routes send a model only to backends that serve it.
func TestWildcardMembership(t *testing.T) {
	a, aCalls := listingUpstream(t, "supported")
	b, bCalls := listingUpstream(t, "other")
	e := newTestEnv(t, []ModelConfig{{Name: "local/*", Backends: []BackendConfig{{URL: a.URL + "/v1", Metrics: "off"}, {URL: b.URL + "/v1", Metrics: "off"}}}})
	// Before discovery: B's 404 fails over to A.
	for range 4 {
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/supported"}`); resp.StatusCode != 200 {
			t.Fatalf("404 on a prefix route should fail over: %d %s", resp.StatusCode, body)
		}
	}
	e.s.scraper.discover()
	bCalls.Store(0)
	for range 6 {
		if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/supported"}`); resp.StatusCode != 200 {
			t.Fatal("discovered model should route to its backend")
		}
	}
	if bCalls.Load() != 0 || aCalls.Load() < 6 {
		t.Fatalf("B doesn't list the model and should get nothing: a=%d b=%d", aCalls.Load(), bCalls.Load())
	}
}

// H4: max_concurrent is a hard limit; extra requests queue, then get 503.
func TestHardMaxConcurrent(t *testing.T) {
	up, peak := slowUpstream(t, 150*time.Millisecond)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","queue_seconds":2,"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","max_concurrent":1,"metrics":"off"}]}]}`)
	var wg sync.WaitGroup
	codes := make([]int, 3)
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
			codes[i] = resp.StatusCode
		}()
	}
	wg.Wait()
	if peak.Load() != 1 {
		t.Fatalf("upstream saw %d at once, limit 1", peak.Load())
	}
	for _, c := range codes {
		if c != 200 {
			t.Fatalf("queued requests should succeed within queue_seconds: %v", codes)
		}
	}

	slow, _ := slowUpstream(t, 1500*time.Millisecond)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","queue_seconds":1,"models":[{"name":"m","backends":[{"url":"`+slow.URL+`/v1","max_concurrent":1,"metrics":"off"}]}]}`)
	go func() {
		req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("Authorization", "Bearer "+e.token)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	time.Sleep(100 * time.Millisecond)
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if resp.StatusCode != 503 || !strings.Contains(body, "backends_busy") || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("a full backend after queue_seconds should 503: %d %s", resp.StatusCode, body)
	}
}

// H5: duplicates are tried once, attempts are capped, cooling backends skipped.
func TestRetryBounds(t *testing.T) {
	// Duplicate entries are refused when the config loads; before,
	// they were tried once.
	c, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"},{"url":"http://gpu/v1"}]}]}`))
	if err == nil {
		err = resolveSecrets(c)
	}
	if err == nil || !strings.Contains(err.Error(), "list it once") {
		t.Fatalf("duplicate backends: %v", err)
	}

	var ups []BackendConfig
	var counters []*atomic.Int32
	for range 6 {
		u, c := failingUpstream(t, 503)
		ups = append(ups, BackendConfig{URL: u.URL + "/v1", Metrics: "off"})
		counters = append(counters, c)
	}
	e2 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: ups}})
	resp, _ := e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m"}`)
	total := int32(0)
	for _, c := range counters {
		total += c.Load()
	}
	if total != 3 || resp.StatusCode != 503 {
		t.Fatalf("max_attempts 3: %d upstream calls, status %d", total, resp.StatusCode)
	}
	if r := lastRecord(t, e2); r.Attempts != 3 || len(r.AttemptErrors) != 2 {
		t.Fatalf("record should list attempts: %d %v", r.Attempts, r.AttemptErrors)
	}
	// A second request uses the three untried backends; then all six are cooling
	// and the next request probes one, no storm.
	e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m"}`)
	for _, c := range counters {
		c.Store(0)
	}
	e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m"}`)
	total = 0
	for _, c := range counters {
		total += c.Load()
	}
	if total != 1 {
		t.Fatalf("with every backend cooling, only one probe should go out, got %d", total)
	}
}

// M3: a 429 (overloaded) doesn't clear cooldown or count as healthy.
func TestTooManyRequestsKeepsCooldown(t *testing.T) {
	up, _ := failingUpstream(t, 429)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	b := e.s.router.Load().routes[0].Backends[0]
	b.markFailed("earlier", time.Minute)
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 429 {
		t.Fatalf("429 should pass through: %d", resp.StatusCode)
	}
	if !b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("429 must not clear the cooldown")
	}
}

func failingUpstream(t *testing.T, code int) (*httptest.Server, *atomic.Int32) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		calls.Add(1)
		w.WriteHeader(code)
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

// C2: a 5xx that never finishes its body must not block failover.
func TestStalled5xxStillFailsOver(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(503)
		io.WriteString(w, "overloaded")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(bad.Close)
	good := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: bad.URL + "/v1", Priority: 0}, {URL: good.URL + "/v1", Priority: 1}}}})
	t0 := time.Now()
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if resp.StatusCode != 200 || time.Since(t0) > 4*time.Second {
		t.Fatalf("failover after stalled 5xx: %d %s after %v", resp.StatusCode, body, time.Since(t0))
	}
}

// A backend that just came back is eased in: it counts as full above a small,
// growing number of requests, so the others get new work first.
func TestSlowStartAfterRecovery(t *testing.T) {
	old := slowStart
	slowStart = time.Second
	t.Cleanup(func() { slowStart = old })
	rec, steady := &Backend{}, &Backend{}
	rec.markFailed("x", time.Minute)
	rec.markOK() // a probe ended its cooldown
	now := time.Now().UnixNano()
	if lim := rec.rampLimit(now); lim != 1 {
		t.Fatalf("right after recovery the limit is 1, got %d", lim)
	}
	if lim := rec.rampLimit(now + int64(slowStart)/2); lim < 4 || lim > 6 {
		t.Fatalf("halfway it should be ~5, got %d", lim)
	}
	if lim := rec.rampLimit(now + int64(slowStart)); lim != 0 {
		t.Fatalf("after slowStart there's no limit, got %d", lim)
	}
	steady.markOK()
	if steady.rampLimit(now) != 0 {
		t.Fatal("a backend that wasn't cooling isn't ramped")
	}

	r := &Route{Backends: []*binding{{Backend: rec}, {Backend: steady}}}
	rec.inflight.Store(1)
	steady.inflight.Store(3)
	rt := &Router{}
	if got := rt.order(r); got[0].Backend != steady {
		t.Fatal("during slow-start a busier steady backend comes first")
	}
	// Health recovery (scraper) ramps too.
	e := &engineState{}
	e.upSince.Store(time.Now().UnixNano())
	h := &Backend{}
	h.eng.Store(e)
	if h.rampLimit(time.Now().UnixNano()) != 1 {
		t.Fatal("a server whose health checks just recovered is ramped")
	}
}

func TestLocalBackendsBypassProxy(t *testing.T) {
	for host, local := range map[string]bool{
		"10.0.0.25": true, "10.0.0.10": true, "127.0.0.1": true, "::1": true, "fe80::1": true,
		"localhost": true, "router.local": true, "gpu-one": true, "gpu.internal": true,
		"api.openai.com": false, "8.8.8.8": false, "2001:4860::8888": false,
	} {
		if isLocalHost(host) != local {
			t.Errorf("%s: local=%v", host, !local)
		}
	}
	r, _ := http.NewRequest("POST", "http://10.0.0.25:8000/v1/chat/completions", nil)
	if u, err := proxyUnlessLocal(r); u != nil || err != nil {
		t.Fatalf("a LAN backend must not use a proxy: %v %v", u, err)
	}
}

// H11: a full request waits for whichever usable backend frees first.
func TestWaitSlotAnyCandidate(t *testing.T) {
	a := &binding{Backend: &Backend{}, hardMax: 1}
	b := &binding{Backend: &Backend{}, hardMax: 1}
	a.inflight.Store(1)
	b.inflight.Store(1)
	go func() {
		time.Sleep(50 * time.Millisecond)
		b.inflight.Add(-1)
	}()
	k, _, err := waitSlot(t.Context(), map[int]*binding{0: a, 3: b}, time.Now().Add(2*time.Second), 0, nil)
	if err != nil || k != 3 || b.inflight.Load() != 1 {
		t.Fatalf("got %d %v (b inflight %d)", k, err, b.inflight.Load())
	}
	if _, _, err := waitSlot(t.Context(), map[int]*binding{0: a}, time.Now().Add(60*time.Millisecond), 0, nil); err == nil {
		t.Fatal("expected a queue timeout")
	}
}

// M1: one route's traffic doesn't skew another's round-robin.
func TestRoundRobinPerRoute(t *testing.T) {
	cfg, err := parseConfig([]byte(`{"admin_key":"x","models":[
		{"name":"a","backends":[{"url":"http://a1/v1","metrics":"off"},{"url":"http://a2/v1","metrics":"off"}]},
		{"name":"b","backends":[{"url":"http://b1/v1","metrics":"off"},{"url":"http://b2/v1","metrics":"off"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	rt := buildRouter(cfg, nil)
	ra, _ := rt.resolve("a")
	rb, _ := rt.resolve("b")
	seen := map[string]bool{}
	for range 10 {
		seen[rt.order(ra)[0].URL] = true
		rt.order(rb)
	}
	if len(seen) != 2 {
		t.Fatalf("route a only used %v", seen)
	}
}

// H3: a 500 is passed through, not replayed on other backends, and one bad
// request doesn't cool the backend; three in a row do.
func TestFiveHundredIsNotRetriedOrEjecting(t *testing.T) {
	bad, badCalls := failingUpstream(t, 500)
	other, otherCalls := failingUpstream(t, 503)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: bad.URL + "/v1", Metrics: "off"}, {URL: other.URL + "/v1", Metrics: "off", Priority: 1}}}})
	b := backendByURL(t, e, "m", bad.URL)
	for i := 1; i <= 3; i++ {
		resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
		if resp.StatusCode != 500 {
			t.Fatalf("request %d: the 500 should pass through: %d %s", i, resp.StatusCode, body)
		}
		if otherCalls.Load() != 0 {
			t.Fatal("a 500 must not be replayed on another backend")
		}
		if cooling := b.coolingAt(time.Now().UnixNano()); cooling != (i == 3) {
			t.Fatalf("after %d 500s cooling=%v", i, cooling)
		}
	}
	if badCalls.Load() != 3 {
		t.Fatalf("calls %d", badCalls.Load())
	}
	// A good answer in between resets the run.
	b.cooldownUntil.Store(0)
	b.note500("x", time.Minute)
	b.markOK()
	b.note500("x", time.Minute)
	b.note500("x", time.Minute)
	if b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("a success should reset the run of 500s")
	}
}

// M3: max_concurrent protects the server, so two models (aliases) on one
// server share the limit.
func TestMaxConcurrentIsPerServer(t *testing.T) {
	up, peak := slowUpstream(t, 150*time.Millisecond)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","queue_seconds":3,"models":[
		{"name":"a","backends":[{"url":"`+up.URL+`/v1","model":"x","max_concurrent":2,"metrics":"off"}]},
		{"name":"b","backends":[{"url":"`+up.URL+`/v1","model":"y","max_concurrent":2,"metrics":"off"}]}]}`)
	var wg sync.WaitGroup
	codes := make([]int, 6)
	for i := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"`+[]string{"a", "b"}[i%2]+`"}`)
			codes[i] = resp.StatusCode
		}()
	}
	wg.Wait()
	if p := peak.Load(); p != 2 {
		t.Fatalf("the server saw %d requests at once, limit 2 across both models", p)
	}
	for _, c := range codes {
		if c != 200 {
			t.Fatalf("queued requests should succeed: %v", codes)
		}
	}
	// The pool outlives a reload, so in-flight requests stay counted.
	rt := e.s.router.Load()
	e.s.storeConfig(rt.cfg)
	if rt.pools[originOf(up.URL)] != e.s.router.Load().pools[originOf(up.URL)] {
		t.Fatal("a reload must keep the server's pool")
	}
}

// H1: the router refuses work beyond max_inflight, and request bodies beyond
// max_buffered_mb, with 503 router_overloaded.
func TestRouterAdmissionLimits(t *testing.T) {
	up, _ := slowUpstream(t, 400*time.Millisecond)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","max_inflight":2,"key_share":1,"max_buffered_mb":1,"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","metrics":"off"}]}]}`)
	var wg sync.WaitGroup
	var ok, overloaded atomic.Int32
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
			switch {
			case resp.StatusCode == 200:
				ok.Add(1)
			case resp.StatusCode == 503 && strings.Contains(body, "router_overloaded") && resp.Header.Get("Retry-After") != "":
				overloaded.Add(1)
			default:
				t.Errorf("unexpected %d %s", resp.StatusCode, body)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 2 || overloaded.Load() != 3 {
		t.Fatalf("max_inflight 2: %d ok, %d overloaded", ok.Load(), overloaded.Load())
	}
	big := `{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("x", 2<<20) + `"}]}`
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, big); resp.StatusCode != 503 || !strings.Contains(body, "max_buffered_mb") {
		t.Fatalf("a body over the buffer budget should be refused: %d %.200s", resp.StatusCode, body)
	}
	if n := e.s.adm.buffered.Load(); n != 0 {
		t.Fatalf("the budget should be released after each request, %d bytes still held", n)
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
		t.Fatalf("small requests should work again: %d", resp.StatusCode)
	}
}

// H4: a down signal requested after the server went down fires at once; a
// queued request never takes a slot after the client left or on a backend
// that went down; the single probe prefers a cooling backend over a down one.
func TestQueueAndProbeEligibility(t *testing.T) {
	st := &engineState{}
	st.healthy.Store(2)
	select {
	case <-st.downSignal():
	default:
		t.Fatal("downSignal on a down server should already be closed")
	}

	a := &binding{Backend: &Backend{}, hardMax: 1}
	a.tryAcquire() // full
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := waitSlot(ctx, map[int]*binding{0: a}, time.Now().Add(time.Second), 0, nil); err == nil {
		t.Fatal("a cancelled request must not get a slot")
	}
	a.release()
	down := &binding{Backend: &Backend{}}
	down.eng.Store(st)
	if _, _, err := waitSlot(t.Context(), map[int]*binding{0: down}, time.Now().Add(time.Second), 0, nil); !errors.Is(err, errNoneUsable) {
		t.Fatalf("a down backend must not be taken: %v", err)
	}
	if down.inflight.Load() != 0 {
		t.Fatal("no slot should be held")
	}

	upA, downB := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: downB.URL + "/v1", Metrics: "off"}, {URL: upA.URL + "/v1", Metrics: "off", Priority: 1}}}})
	e.s.scraper.tick(true)
	bDown, bCool := backendByURL(t, e, "m", downB.URL), backendByURL(t, e, "m", upA.URL)
	e.s.scraper.markDown(bDown.eng.Load(), time.Now(), "connection refused")
	bCool.markFailed("x", time.Minute)
	rt := e.s.router.Load()
	plan := planAttempts(rt, rt.exact["m"], "m", &Key{}, &e.s.disc, nil)
	if len(plan) != 1 || plan[0].backend.Backend != bCool || !plan[0].probe {
		t.Fatalf("the probe should go to the cooling (health-up) backend: %+v", plan)
	}
}

// H5: while a backend cools down, one request at a time probes it; the rest
// get a fast 503. A 429 makes the backend count as full for its Retry-After.
func TestHalfOpenProbeAndBusy(t *testing.T) {
	up, peak := slowUpstream(t, 300*time.Millisecond)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	backendByURL(t, e, "m", up.URL).markFailed("x", time.Minute)
	var wg sync.WaitGroup
	var ok, cooling atomic.Int32
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
			switch {
			case resp.StatusCode == 200:
				ok.Add(1)
			case resp.StatusCode == 503 && strings.Contains(body, "backend_cooling") && resp.Header.Get("Retry-After") != "":
				cooling.Add(1)
			}
		}()
	}
	wg.Wait()
	if peak.Load() != 1 || ok.Load() < 1 || ok.Load()+cooling.Load() != 20 {
		t.Fatalf("one probe at a time: peak %d, ok %d, cooling %d", peak.Load(), ok.Load(), cooling.Load())
	}
	if backendByURL(t, e, "m", up.URL).coolingAt(time.Now().UnixNano()) {
		t.Fatal("a successful probe ends the cooldown")
	}

	var busyCalls atomic.Int32
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			busyCalls.Add(1)
		}
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(429)
	}))
	t.Cleanup(busy.Close)
	var otherCalls atomic.Int32
	calls := &otherCalls
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			calls.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"index":0,"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(other.Close)
	e2 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: busy.URL + "/v1", Metrics: "off"}, {URL: other.URL + "/v1", Metrics: "off", Priority: 1}}}})
	// The 429 itself fails over (a chat request is safe to
	// replay), and the busy backend is skipped for its Retry-After after.
	e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m"}`)
	if busyCalls.Load() != 1 || calls.Load() != 1 {
		t.Fatalf("the 429 should fail over: busy %d, other %d", busyCalls.Load(), calls.Load())
	}
	e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m"}`)
	if busyCalls.Load() != 1 || calls.Load() != 2 {
		t.Fatalf("after a 429 the next request should go to the other backend despite its priority: busy %d, other %d", busyCalls.Load(), calls.Load())
	}
}

// C2 residual: one full server can only hold max_queue_per_server waiters.
func TestQueuePerServerCap(t *testing.T) {
	up, _ := slowUpstream(t, 400*time.Millisecond)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","max_queue_per_server":1,"queue_seconds":5,"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","max_concurrent":1,"metrics":"off"}]}]}`)
	var wg sync.WaitGroup
	codes := make([]int, 3)
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(i) * 50 * time.Millisecond)
			resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
			codes[i] = resp.StatusCode
		}()
	}
	wg.Wait()
	if codes[0] != 200 || codes[1] != 200 || codes[2] != 503 {
		t.Fatalf("one runs, one waits, the third is refused at once: %v", codes)
	}
}

// M1: a burst of waiters can't overshoot max_queue_per_server.
func TestQueueReservationIsAtomic(t *testing.T) {
	var p pool
	var got atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if p.enqueue(uint64(i+1), 5) {
				got.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got.Load() != 5 || p.waiting.Load() != 5 {
		t.Fatalf("reserved %d, waiting %d; want 5", got.Load(), p.waiting.Load())
	}
}

// H4: probes of a cooling backend are at least probeGap apart, even when
// each one finishes at once.
func TestProbesArePaced(t *testing.T) {
	b := &Backend{}
	now := time.Now()
	if !b.claimProbe(now) {
		t.Fatal("the first probe should be allowed")
	}
	if b.claimProbe(now) {
		t.Fatal("only one probe at a time")
	}
	b.probing.Store(false) // the probe finished (and failed)
	if b.claimProbe(now.Add(probeGap / 2)) {
		t.Fatal("the next probe must wait probeGap")
	}
	if !b.claimProbe(now.Add(probeGap)) {
		t.Fatal("a probe is allowed again after probeGap")
	}

	up, calls := failingUpstream(t, 503)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	backendByURL(t, e, "m", up.URL).markFailed("x", time.Minute)
	for range 5 {
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	}
	if calls.Load() != 1 {
		t.Fatalf("back-to-back requests sent %d probes to a failing backend; want 1", calls.Load())
	}
}

// H2: made-up names on a pinned prefix route share one aggregate.
func TestPinnedWildcardAggregatesByRoute(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "local/*", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model", Metrics: "off"}}}})
	for _, m := range []string{"local/a", "local/b", "local/c"} {
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"`+m+`"}`); resp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", m, resp.StatusCode, body)
		}
	}
	e.waitUsage(t, "alice", 3)
	r := e.s.usage.Recent(1)[0]
	if r.Model != "local/*" || r.Requested != "local/c" {
		t.Fatalf("record should name the route and keep the request: model %q requested %q", r.Model, r.Requested)
	}
	e.s.usage.mu.RLock()
	n := 0
	for k := range e.s.usage.days {
		if strings.HasPrefix(k.Model, "local/") {
			n++
		}
	}
	e.s.usage.mu.RUnlock()
	if n != 1 {
		t.Fatalf("%d aggregates for one pinned route; want 1", n)
	}
}

// H2: names a non-pinned prefix route hasn't listed (discovery unknown) are
// accounted under the route; listed ones keep their name.
func TestUnlistedWildcardNamesAggregateByRoute(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "local/*", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/made-up-1"}`)
	e.waitUsage(t, "alice", 1)
	if r := e.s.usage.Recent(1)[0]; r.Model != "local/*" || r.Requested != "local/made-up-1" {
		t.Fatalf("an unlisted name should count under the route: %q / %q", r.Model, r.Requested)
	}
	e.s.scraper.discover()
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/up-model"}`)
	e.waitUsage(t, "alice", 2)
	if r := e.s.usage.Recent(1)[0]; r.Model != "local/up-model" || r.Requested != "" {
		t.Fatalf("a listed name keeps its own aggregate: %q / %q", r.Model, r.Requested)
	}
}

// H4: a backend that went into cooldown after the request was planned isn't
// sent to.
func TestDispatchRechecksEligibility(t *testing.T) {
	var second atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		second.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"message":{"content":"x"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
	}))
	t.Cleanup(other.Close)
	var e *testEnv
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// While this attempt fails, another request ejects the next backend.
		backendByURL(t, e, "m", other.URL).markFailed("seen failing", time.Minute)
		w.WriteHeader(503)
	}))
	t.Cleanup(first.Close)
	e = newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: first.URL + "/v1", Metrics: "off"},
		{URL: other.URL + "/v1", Metrics: "off", Priority: 1},
	}}})
	resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if second.Load() != 0 {
		t.Fatalf("a backend that went into cooldown after planning was still sent the request (status %d)", resp.StatusCode)
	}
}

// H3: removing a backend and adding it back while its request still runs
// keeps the same max_concurrent counter.
func TestPoolSurvivesRemoveAndReadd(t *testing.T) {
	up, peak := slowUpstream(t, 400*time.Millisecond)
	e := newTestEnv(t, nil)
	with := `{"admin_key":"` + adminKey + `","queue_seconds":5,"models":[{"name":"m","backends":[{"url":"` + up.URL + `/v1","max_concurrent":1,"metrics":"off"}]}]}`
	without := `{"admin_key":"` + adminKey + `","models":[{"name":"other","backends":[{"url":"http://127.0.0.1:1/v1","metrics":"off"}]}]}`
	writeConfig(t, e, with)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`) }()
	time.Sleep(100 * time.Millisecond)
	writeConfig(t, e, without)
	writeConfig(t, e, with)
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	wg.Wait()
	if peak.Load() != 1 {
		t.Fatalf("max_concurrent 1, but %d ran at once across the reload", peak.Load())
	}
}

// H6: two deployments on one host (other path or key) are two state domains.
func TestStatefulResponsesNeedOneDeployment(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: up.URL + "/v1", APIKey: "project-a", Metrics: "off"},
		{URL: up.URL + "/v1", APIKey: "project-b", Metrics: "off"},
	}}})
	resp, body := e.do(t, "POST", "/v1/responses", e.token, `{"model":"m","input":"hi","previous_response_id":"resp_1"}`)
	if resp.StatusCode != 400 || !strings.Contains(body, "deployments") {
		t.Fatalf("one host, two credentials: %d %s", resp.StatusCode, body)
	}
}

// H8: an image request whose connection failed after it was sent isn't
// generated a second time elsewhere; a chat request still fails over.
func TestNoReplayForSideEffects(t *testing.T) {
	var first, second atomic.Int32
	a := hangUp(t, &first)
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		second.Add(1)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"data":[]}`)
	}))
	t.Cleanup(b.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: a.URL + "/v1", Metrics: "off"}, {URL: b.URL + "/v1", Metrics: "off", Priority: 1},
	}}})
	resp, _ := e.do(t, "POST", "/v1/images/generations", e.token, `{"model":"m","prompt":"a cat"}`)
	if resp.StatusCode != http.StatusBadGateway || second.Load() != 0 {
		t.Fatalf("image request replayed: status %d, second backend called %d times", resp.StatusCode, second.Load())
	}
	if !replaySafe("/chat/completions", nil, false) || replaySafe("/responses", map[string]json.RawMessage{}, false) || !replaySafe("/responses", map[string]json.RawMessage{"store": json.RawMessage("false")}, false) {
		t.Fatal("replay policy")
	}
}

// H1: a request pinning an old snapshot keeps its pool, even if the backend
// is removed and added back before the request takes a slot.
func TestPinnedSnapshotKeepsPool(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	with := `{"admin_key":"` + adminKey + `","models":[{"name":"m","backends":[{"url":"` + up.URL + `/v1","max_concurrent":1,"metrics":"off"}]}]}`
	writeConfig(t, e, with)
	old, unpin := e.s.useRouter()
	defer unpin()
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"other","backends":[{"url":"http://127.0.0.1:1/v1","metrics":"off"}]}]}`)
	writeConfig(t, e, with)
	a, b := old.exact["m"].Backends[0], e.s.router.Load().exact["m"].Backends[0]
	if !a.tryAcquire() {
		t.Fatal("the old snapshot's slot")
	}
	if b.tryAcquire() {
		t.Fatal("max_concurrent 1, but the re-added backend got a second slot from a new pool")
	}
}

// H2: an image request isn't sent again after a 502.
func TestNoReplayAfterGatewayError(t *testing.T) {
	var second atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	t.Cleanup(a.Close)
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		second.Add(1)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"data":[]}`)
	}))
	t.Cleanup(b.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: a.URL + "/v1", Metrics: "off"}, {URL: b.URL + "/v1", Metrics: "off", Priority: 1}}}})
	if resp, _ := e.do(t, "POST", "/v1/images/generations", e.token, `{"model":"m","prompt":"x"}`); resp.StatusCode != 502 || second.Load() != 0 {
		t.Fatalf("image request replayed after 502: status %d, second backend %d calls", resp.StatusCode, second.Load())
	}
}

// M1: a lowered max_concurrent binds requests still on an older snapshot.
func TestLoweredLimitBindsOldSnapshot(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	cfg := func(n int) string {
		return fmt.Sprintf(`{"admin_key":"%s","models":[{"name":"m","backends":[{"url":"%s/v1","max_concurrent":%d,"metrics":"off"}]}]}`, adminKey, up.URL, n)
	}
	writeConfig(t, e, cfg(3))
	old, unpin := e.s.useRouter()
	defer unpin()
	writeConfig(t, e, cfg(1))
	cur := e.s.router.Load().exact["m"].Backends[0]
	if !cur.tryAcquire() {
		t.Fatal("the new snapshot's slot")
	}
	defer cur.release()
	if b := old.exact["m"].Backends[0]; b.tryAcquire() {
		b.release()
		t.Fatal("the old snapshot took a second slot after the limit was lowered to 1")
	}
}

// H4: a success to a request sent before a newer failure doesn't clear it.
func TestStaleSuccessKeepsNewerFailure(t *testing.T) {
	b := &Backend{}
	sent := b.epoch.Load()
	b.markFailed("x", time.Minute)
	b.noteAnswer(200, "", time.Minute, sent)
	if !b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("an answer to a request sent before the failure ended the cooldown")
	}
	b.noteAnswer(200, "", time.Minute, b.epoch.Load())
	if b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("an answer sent after the failure should end it")
	}
	sent = b.epoch.Load()
	b.noteBusy("30", time.Minute)
	b.noteAnswer(200, "", time.Minute, sent)
	if !b.busyAt(time.Now().UnixNano()) {
		t.Fatal("an older success cleared a newer 429")
	}
}

// M4: after a 429 with Retry-After, nothing more is sent to that backend
// until then; a request that can't wait gets 503 at once.
func TestRetryAfterStopsSends(t *testing.T) {
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "60")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		io.WriteString(w, `{"error":{"message":"slow down"}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 429 {
		t.Fatalf("first: %d", resp.StatusCode)
	}
	start := time.Now()
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if resp.StatusCode != 503 || !strings.Contains(body, "backends_busy") || calls.Load() != 1 || time.Since(start) > 2*time.Second {
		t.Fatalf("during Retry-After: %d %s, %d upstream calls, took %s", resp.StatusCode, body, calls.Load(), time.Since(start))
	}
	if ra := resp.Header.Get("Retry-After"); ra == "" || ra == "0" {
		t.Fatalf("Retry-After %q", ra)
	}
}

// H5: a backend refusing the router's credential is skipped for a working one.
func TestCredentialFailureFailsOver(t *testing.T) {
	var badCalls atomic.Int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		badCalls.Add(1)
		w.WriteHeader(401)
		io.WriteString(w, `{"error":{"message":"Incorrect API key"}}`)
	}))
	t.Cleanup(bad.Close)
	good := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: bad.URL + "/v1", Metrics: "off", APIKey: "wrong-key-123"}, {URL: good.URL + "/v1", Metrics: "off", Priority: 1}}}})
	for i := range 4 {
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
			t.Fatalf("request %d: %d %s", i, resp.StatusCode, body)
		}
	}
	if badCalls.Load() != 1 {
		t.Fatalf("the refusing backend got %d requests; it should sit out after the first", badCalls.Load())
	}
}

// M4: a failover after a 502 flags the attempt as possibly billed.
func TestGatewayFailoverUncounted(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	t.Cleanup(bad.Close)
	good := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: bad.URL + "/v1", Metrics: "off"}, {URL: good.URL + "/v1", Metrics: "off", Priority: 1}}}})
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
		t.Fatalf("%d", resp.StatusCode)
	}
	if r := lastRecord(t, e); r.Uncounted != 1 {
		t.Fatalf("uncounted_attempts %d", r.Uncounted)
	}
}

// Backends on different ports of one GPU share max_concurrent through their
// resource group.
func TestResourceGroup(t *testing.T) {
	cfg := &Config{CooldownSeconds: 30, Models: []ModelConfig{
		{Name: "a", Backends: []BackendConfig{{URL: "http://gpu:8000/v1", MaxConcurrent: 1, ResourceGroup: "gpu0"}}},
		{Name: "b", Backends: []BackendConfig{{URL: "http://gpu:8001/v1", ResourceGroup: "gpu0"}}},
	}}
	rt := buildRouter(cfg, nil)
	a, b := rt.exact["a"].Backends[0], rt.exact["b"].Backends[0]
	if a.pool() != b.pool() {
		t.Fatal("one resource group, two pools")
	}
	if !a.tryAcquire() {
		t.Fatal("first slot")
	}
	if b.tryAcquire() {
		t.Fatal("the group's max_concurrent 1 was exceeded through the other port")
	}
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(`{"models":[{"name":"m","backends":[{"url":"http://x:1/v1","resource_group":"no spaces"}]}]}`)); err == nil {
		t.Fatal("a bad group name was accepted")
	}
}

// H1: one server, one resource group; a busy server's group change waits.
func TestResourceIdentity(t *testing.T) {
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(`{"models":[
		{"name":"a","backends":[{"url":"http://gpu:8000/v1","resource_group":"g1"}]},
		{"name":"b","backends":[{"url":"http://gpu:8000/v1","model":"x","resource_group":"g2"}]}]}`)); err == nil {
		t.Fatal("one server in two resource groups was accepted")
	}
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	cfg := func(group string) string {
		return fmt.Sprintf(`{"admin_key":"%s","models":[{"name":"m","backends":[{"url":"%s/v1","max_concurrent":1,"metrics":"off","resource_group":"%s"}]}]}`, adminKey, up.URL, group)
	}
	writeConfig(t, e, cfg("g1"))
	b := e.s.router.Load().exact["m"].Backends[0]
	if !b.tryAcquire() {
		t.Fatal("slot")
	}
	os.WriteFile(filepath.Join(e.dir, "config.json"), []byte(cfg("g2")), 0o600)
	if err := e.s.reload(); !errors.Is(err, errRegroupBusy) {
		t.Fatalf("regrouping a busy server: %v", err)
	}
	if e.s.router.Load().exact["m"].Backends[0].poolKey != "group:g1" {
		t.Fatal("the busy server was regrouped anyway")
	}
	b.release()
	if err := e.s.reload(); err != nil {
		t.Fatalf("regrouping an idle server: %v", err)
	}
}

// H1: a server moved to another resource group can't hold slots in both: a
// request pinned to the old snapshot takes its slot in the new pool.
func TestA14RegroupPinnedSnapshot(t *testing.T) {
	c1 := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1","model":"fixed","max_concurrent":1,"resource_group":"old"}]}]}`)
	c2 := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1","model":"fixed","max_concurrent":1,"resource_group":"new"}]}]}`)
	s := &Server{}
	s.publish(buildRouter(c1, nil))
	old, unpin := s.useRouter()
	defer unpin()
	if err := regroupBusy(old, c2); err != nil {
		t.Fatalf("an idle server's regroup was refused: %v", err)
	}
	s.publish(buildRouter(c2, old))
	a, b := old.exact["m"].Backends[0], s.router.Load().exact["m"].Backends[0]
	if !a.tryAcquire() {
		t.Fatal("old snapshot's slot refused")
	}
	defer a.release()
	if b.tryAcquire() {
		b.release()
		t.Fatal("max_concurrent 1, but the old and the new snapshot each got a slot")
	}
	if a.pool() != b.pool() {
		t.Fatal("the old snapshot still counts against the old pool")
	}
}

func TestA14RegroupRemoveReadd(t *testing.T) {
	c1 := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1","max_concurrent":1,"resource_group":"old"}]}]}`)
	c2 := a14Cfg(t, `{"models":[]}`)
	c3 := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1","max_concurrent":1,"resource_group":"new"}]}]}`)
	s := &Server{}
	s.publish(buildRouter(c1, nil))
	old, done := s.useRouter()
	defer done()
	a := old.exact["m"].Backends[0]
	if !a.tryAcquire() {
		t.Fatal("slot refused")
	}
	s.publish(buildRouter(c2, old))
	middle := s.router.Load()
	if err := regroupBusy(middle, c3); !errors.Is(err, errRegroupBusy) {
		t.Fatalf("re-adding a busy server under another group: %v", err)
	}
	a.release()
	if err := regroupBusy(middle, c3); err != nil {
		t.Fatalf("idle now: %v", err)
	}
	s.publish(buildRouter(c3, middle))
	if got := s.router.Load().exact["m"].Backends[0].poolKey; got != "group:new" {
		t.Fatalf("pool %q", got)
	}
}

// Slots taken through old and new snapshots while the group flips back and
// forth: never more than max_concurrent at once.
func TestA14RegroupConcurrent(t *testing.T) {
	cfgs := []*Config{
		a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1","max_concurrent":1,"resource_group":"a"}]}]}`),
		a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1","max_concurrent":1,"resource_group":"b"}]}]}`),
	}
	s := &Server{}
	s.publish(buildRouter(cfgs[0], nil))
	var holding, worst atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rt, done := s.useRouter()
				b := rt.exact["m"].Backends[0]
				if b.tryAcquire() {
					n := holding.Add(1)
					for {
						w := worst.Load()
						if n <= w || worst.CompareAndSwap(w, n) {
							break
						}
					}
					runtime.Gosched()
					holding.Add(-1)
					b.release()
				}
				done()
			}
		}()
	}
	for i := range 2000 {
		s.reloadMu.Lock() // reloads are serialized, against draining snapshots too (retireDrained)
		next := cfgs[(i+1)%2]
		if regroupBusy(s.router.Load(), next) == nil {
			s.publish(buildRouter(next, s.router.Load()))
		}
		s.reloadMu.Unlock()
	}
	close(stop)
	wg.Wait()
	if w := worst.Load(); w > 1 {
		t.Fatalf("max_concurrent 1, but %d requests held slots at once", w)
	}
}

// M1: a deployment a primary route can't use is still tried for a fallback
// route that can.
func TestA14FallbackAfterIneligiblePrimary(t *testing.T) {
	c := a14Cfg(t, `{"models":[{"name":"small","max_prompt_tokens":1,"fallbacks":["large"],"backends":[{"url":"http://gpu/v1","model":"fixed"}]},{"name":"large","backends":[{"url":"http://gpu/v1","model":"fixed"}]}]}`)
	rt := buildRouter(c, nil)
	attempts := planAttempts(rt, rt.exact["small"], "small", &Key{}, nil, func(a attempt) bool { return a.route.Name == "large" })
	if len(attempts) != 1 || attempts[0].route.Name != "large" {
		t.Fatalf("plan %+v", attempts)
	}
	// Through the proxy: a prompt too big for "small" is served by "large".
	s, tok := a14Server(t, `{"models":[{"name":"small","max_prompt_tokens":1,"fallbacks":["large"],"backends":[{"url":"http://gpu/v1","model":"fixed"}]},{"name":"large","backends":[{"url":"http://gpu/v1","model":"fixed"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}`)), nil
	})
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"small","messages":[{"role":"user","content":"this prompt is longer than one token"}]}`)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

// M3: two credentials on one URL and model are two deployments in the
// in-flight total.
func TestA15StatusInflightByDeployment(t *testing.T) {
	s, _ := a15Server(t, `{"admin_key":"sk-admin-a15-123456","models":[{"name":"a","backends":[{"url":"http://gpu/v1","model":"x","api_key":"key-one-1234"}]},{"name":"b","backends":[{"url":"http://gpu/v1","model":"x","api_key":"key-two-1234"}]}]}`, nil)
	rt := s.router.Load()
	if !rt.exact["b"].Backends[0].tryAcquire() {
		t.Fatal("slot")
	}
	defer rt.exact["b"].Backends[0].release()
	w := httptest.NewRecorder()
	s.handleStatus(w, httptest.NewRequest("GET", "/admin/status", nil))
	var st struct {
		Inflight int64 `json:"inflight"`
	}
	json.Unmarshal(w.Body.Bytes(), &st)
	if st.Inflight != 1 {
		t.Fatalf("in flight %d, want 1", st.Inflight)
	}
}

// M1: a server busy with another model's requests ranks behind an idle one.
func TestA15RankBySharedLoad(t *testing.T) {
	c := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu1:8000/v1","model":"x"},{"url":"http://gpu2:8000/v1","model":"x"}]},{"name":"other","backends":[{"url":"http://gpu1:8000/v1","model":"y"}]}]}`)
	rt := buildRouter(c, nil)
	other := rt.exact["other"].Backends[0]
	for range 3 {
		if !other.tryAcquire() {
			t.Fatal("slot")
		}
		defer other.release()
	}
	for range 4 { // round-robin start varies: every order must agree
		if got := rt.order(rt.exact["m"])[0].URL; got != "http://gpu2:8000/v1" {
			t.Fatalf("first choice %s, though gpu1 is busy with another model", got)
		}
	}
}

// H5: a request generating n sequences takes n of max_concurrent (one
// larger than the limit doesn't fit).
func TestA16WeightedAdmission(t *testing.T) {
	c := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":4}]}]}`)
	s := &Server{}
	s.publish(buildRouter(c, nil))
	b := s.router.Load().exact["m"].Backends[0]
	_, u1, ok := b.acquireN(3)
	if !ok || u1 != 3 {
		t.Fatalf("3 of 4: %v %d", ok, u1)
	}
	if _, _, ok := b.acquireN(2); ok {
		t.Fatal("2 more fit in 4 with 3 taken")
	}
	_, u2, ok := b.acquireN(1)
	if !ok {
		t.Fatal("1 more should fit")
	}
	b.releaseN(u1)
	b.releaseN(u2)
	if _, _, ok := b.acquireN(256); ok {
		t.Fatal("n 256 fit in max_concurrent 4") // refused, not clamped (see audit17)
	}
	_, u3, ok := b.acquireN(4)
	if !ok || u3 != 4 || b.pool().inflight.Load() != 4 || b.inflight.Load() != 1 {
		t.Fatalf("n 4 with max_concurrent 4: ok %v units %d pool %d deployment %d", ok, u3, b.pool().inflight.Load(), b.inflight.Load())
	}
	b.releaseN(u3)
	if b.pool().inflight.Load() != 0 || b.inflight.Load() != 0 {
		t.Fatal("not all given back")
	}
	// Through the proxy: n=4 occupies all 4 units while it runs.
	var observed atomic.Int64
	var srv *Server
	srv, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
		observed.Store(srv.router.Load().routes[0].Backends[0].pool().inflight.Load())
		return a15OK(r)
	})
	if w := a14Request(srv, tok, "/v1/chat/completions", `{"model":"m","n":4,"max_tokens":5}`); w.Code != 200 || observed.Load() != 4 {
		t.Fatalf("n 4: status %d, pool in flight %d", w.Code, observed.Load())
	}
}

// M1: a provider's Retry-After is honoured up to max_busy_seconds, not a
// minute (the 429 failover itself is in TestHalfOpenProbeAndBusy).
func TestA22RetryAfterHonoured(t *testing.T) {
	b := &Backend{}
	b.noteBusy("3600", 600*time.Second)
	if left := time.Until(time.Unix(0, b.busyUntil.Load())); left < 590*time.Second || left > 600*time.Second {
		t.Fatalf("busy for %s", left)
	}
	c := a14Cfg(t, `{"models":[]}`)
	if c.MaxBusySecs != 600 {
		t.Fatalf("default max_busy_seconds %d", c.MaxBusySecs)
	}
	if !retryable(http.StatusTooManyRequests, &Route{}, true) || retryable(http.StatusTooManyRequests, &Route{}, false) {
		t.Fatal("429 fails over only when replaying is safe")
	}
}

// M6: a cooldown that runs out eases the backend back in.
func TestA22ExpiredCooldownRamps(t *testing.T) {
	b := &Backend{}
	now := time.Now().UnixNano()
	b.cooldownUntil.Store(now - int64(time.Second))
	if lim := b.rampLimit(now); lim < 1 || lim > 2 {
		t.Fatalf("ramp right after expiry: %d", lim)
	}
	b.markOKSince(-1, true)
	if lim := b.rampLimit(time.Now().UnixNano()); lim < 1 || lim > 2 {
		t.Fatalf("ramp after the first success: %d", lim)
	}
}

// L2 + L3: queue series of a removed extra endpoint are retired; browsers
// may send trace headers.
func TestA22QueueRetireAndCORS(t *testing.T) {
	s, tok := a15Server(t, `{"extra_endpoints":["/tokenize"],"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	s.obs.observe("m", &Record{Model: "m", Endpoint: "/tokenize", Status: 200, QueueMs: 5})
	s.publish(buildRouter(a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`), s.router.Load()))
	if _, ok := s.obs.snapshot().queue["/tokenize"]; ok {
		t.Fatal("queue series of a removed endpoint kept")
	}
	r := httptest.NewRequest("OPTIONS", "/v1/chat/completions", nil)
	r.Header.Set("Origin", "https://app.example")
	r.Header.Set("Access-Control-Request-Headers", "traceparent")
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if !strings.Contains(strings.ToLower(w.Header().Get("Access-Control-Allow-Headers")), "traceparent") {
		t.Fatalf("allowed: %q", w.Header().Get("Access-Control-Allow-Headers"))
	}
	_ = tok
}

// H2: a stored Chat Completions request isn't sent again after a failure that
// may have come after the first backend stored it; store: false still fails over.
func TestA24StoredChatNotReplayed(t *testing.T) {
	for _, c := range []struct {
		store    string
		attempts int32
		code     int
	}{{"true", 1, 502}, {"false", 2, 200}, {"", 2, 200}} {
		var calls atomic.Int32
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			if calls.Load() == 1 {
				resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"lost"}}`))
				resp.StatusCode = 502
				return resp, nil
			}
			return a15OK(r)
		})
		s.scraper = nil
		body := `{"model":"m","messages":[{"role":"user","content":"hi"}]`
		if c.store != "" {
			body += `,"store":` + c.store
		}
		w := a14Request(s, tok, "/v1/chat/completions", body+"}")
		if calls.Load() != c.attempts || w.Code != c.code {
			t.Errorf("store %q: %d attempts, %d (want %d, %d)", c.store, calls.Load(), w.Code, c.attempts, c.code)
		}
	}
}

// M4: a Retry-After too big for a Duration is the longest wait allowed, not a
// wrapped-around short one.
func TestA25RetryAfterOverflow(t *testing.T) {
	maxBusy := 600 * time.Second
	for _, ra := range []string{"9223372036854775807", "99999999999999999999", "86400"} {
		b := &Backend{}
		before := time.Now()
		b.noteBusy(ra, maxBusy)
		if got := time.Duration(b.busyUntil.Load() - before.UnixNano()); got < maxBusy-time.Second || got > maxBusy+time.Second {
			t.Errorf("Retry-After %s: busy for %v, want %v", ra, got, maxBusy)
		}
	}
	b := &Backend{}
	before := time.Now()
	b.noteBusy("30", maxBusy)
	if got := time.Duration(b.busyUntil.Load() - before.UnixNano()); got < 29*time.Second || got > 31*time.Second {
		t.Errorf("Retry-After 30: busy for %v", got)
	}
}

// L1: a removed route's learned prompt ratio and discovery trim count go.
func TestA26PruneRouteMaps(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"a","backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"local/*","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[]}`)), nil
	})
	keyA := soleCalKey(s, "a")
	s.promptCal.learn(keyA, 20000, 1000)
	s.disc.mu.Lock()
	s.disc.trimmed = map[string]int{"local/*": 0, "old/*": 5}
	s.disc.mu.Unlock()
	if err := os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"b","backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"local/*","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.reload(); err != nil {
		t.Fatal(err)
	}
	s.scraper.discover()
	s.promptCal.mu.Lock()
	_, kept := s.promptCal.ratio[keyA]
	s.promptCal.mu.Unlock()
	s.disc.mu.RLock()
	_, oldKept := s.disc.trimmed["old/*"]
	s.disc.mu.RUnlock()
	if kept || oldKept {
		t.Fatalf("stale entries kept: ratio %v, trimmed %v", kept, oldKept)
	}
}

// M1: only backends that serve /responses count as places stored state can
// be; two that do still make the request ambiguous.
func TestA27StateDomainsEligible(t *testing.T) {
	ok := func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"id":"r2","object":"response","status":"completed","output":[]}`)), nil
	}
	req := `{"model":"m","input":"hi","previous_response_id":"resp_1"}`
	s, tok := a15Server(t, `{"strict_state":false,"models":[{"name":"m","backends":[{"url":"http://chat/v1","endpoints":["/chat/completions"],"metrics":"off"},{"url":"http://resp/v1","endpoints":["/responses"],"metrics":"off"}]}]}`, ok)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/responses", req); w.Code != 200 {
		t.Fatalf("one eligible deployment: %d %s", w.Code, w.Body)
	}
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://r1/v1","metrics":"off"},{"url":"http://r2/v1","metrics":"off"}]}]}`, ok)
	s2.scraper = nil
	if w := a14Request(s2, tok2, "/v1/responses", req); w.Code != 400 {
		t.Fatalf("two deployments: %d", w.Code)
	}
}

// H1: a stored response or conversation created through one key can't be
// continued with another; its own key can, unknown ids pass, and the owners
// survive a restart.
func TestA28StateOwnership(t *testing.T) {
	var sent atomic.Int32
	s, tokA := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		var body struct {
			Stream bool `json:"stream"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		if body.Stream {
			return a14Response(r, "text/event-stream", strings.NewReader(
				"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_S\",\"status\":\"in_progress\",\"output\":[]}}\n\n"+
					"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_S\",\"status\":\"completed\",\"output\":[],\"conversation\":{\"id\":\"conv_S\"}}}\n\n")), nil
		}
		return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_A","object":"response","status":"completed","output":[],"conversation":{"id":"conv_A"}}`)), nil
	})
	s.scraper = nil
	tokB, kB, err := s.keys.AddWith(Key{Name: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != 200 {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"hi","stream":true}`); w.Code != 200 {
		t.Fatalf("create (stream): %d", w.Code)
	}
	for _, ref := range []string{`"previous_response_id":"resp_A"`, `"conversation":"conv_A"`, `"conversation":{"id":"conv_S"}`, `"previous_response_id":"resp_S"`} {
		before := sent.Load()
		if w := a14Request(s, tokB, "/v1/responses", `{"model":"m","input":"hi",`+ref+`}`); w.Code != 403 || sent.Load() != before {
			t.Errorf("key B with %s: %d, sent %d", ref, w.Code, sent.Load()-before)
		}
	}
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"hi","previous_response_id":"resp_A"}`); w.Code != 200 {
		t.Errorf("own response: %d", w.Code)
	}
	// An id the router never saw is refused by default (strict_state, on
	// unless set to false).
	if w := a14Request(s, tokB, "/v1/responses", `{"model":"m","input":"hi","previous_response_id":"resp_unknown"}`); w.Code != 403 {
		t.Errorf("unknown id: %d", w.Code)
	}
	s.owners.Close()
	again := openStateOwners(s.owners.path)
	d := stateDomain("http://gpu/v1", "", "", "")
	otherOwns := func(id string) bool { o, known := again.lookup(d, id); return known && o != kB.ID }
	if !otherOwns("resp_A") || !otherOwns("conv_S") {
		t.Fatal("owners lost across a restart")
	}
}

// M1: a binary answer the backend breaks off cools it down.
func TestA28BinaryTruncationCools(t *testing.T) {
	var toA, toB atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"tts","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "a" {
			toA.Add(1)
			resp := a14Response(r, "audio/mpeg", nil)
			resp.Body = &failingBody{strings.NewReader(strings.Repeat("A", 1000))}
			return resp, nil
		}
		toB.Add(1)
		return a14Response(r, "audio/mpeg", strings.NewReader("ID3 ok")), nil
	})
	s.scraper = nil
	req := `{"model":"tts","input":"hi","voice":"alloy"}`
	func() {
		defer func() { recover() }() // the cut-off transfer is aborted (http.ErrAbortHandler)
		a14Request(s, tok, "/v1/audio/speech", req)
	}()
	for range 2 {
		if w := a14Request(s, tok, "/v1/audio/speech", req); w.Code != 200 {
			t.Fatalf("after the broken file: %d", w.Code)
		}
	}
	if toA.Load() != 1 || toB.Load() != 2 {
		t.Fatalf("a %d, b %d", toA.Load(), toB.Load())
	}
}

// H1: item references, ids inserted by a route's defaults, and streams whose
// event type is written with escapes are all covered.
func TestA29OwnershipGaps(t *testing.T) {
	s, tokA := respServer(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]},`+
		`{"name":"d","defaults":{"previous_response_id":"resp_1"},"backends":[{"url":"http://gpu/v1","model":"m","metrics":"off"}]}]}`, nil)
	s.scraper = nil
	tokB, _, _ := s.keys.AddWith(Key{Name: "b"})
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != 200 {
		t.Fatalf("create: %d", w.Code)
	}
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"hi","stream":true}`); w.Code != 200 {
		t.Fatalf("create (stream): %d", w.Code)
	}
	for name, body := range map[string]string{
		"item_reference":      `{"model":"m","input":[{"type":"item_reference","id":"msg_gpu"}]}`,
		"bare item id":        `{"model":"m","input":[{"id":"msg_gpu"}]}`,
		"inserted by default": `{"model":"d","input":"hi"}`,
		"escaped event type":  `{"model":"m","input":"hi","previous_response_id":"resp_E"}`,
	} {
		if w := a14Request(s, tokB, "/v1/responses", body); w.Code != 403 {
			t.Errorf("%s: %d", name, w.Code)
		}
	}
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":[{"type":"item_reference","id":"msg_gpu"}]}`); w.Code != 200 {
		t.Errorf("own item: %d", w.Code)
	}
}

// M1: ids are per upstream: two providers both answering resp_1 don't lock
// each other's keys out.
func TestA29OwnershipPerUpstream(t *testing.T) {
	s, tokA := respServer(t, `{"models":[{"name":"one","backends":[{"url":"http://p1/v1","metrics":"off"}]},{"name":"two","backends":[{"url":"http://p2/v1","metrics":"off"}]}]}`, nil)
	s.scraper = nil
	tokB, _, _ := s.keys.AddWith(Key{Name: "b"})
	a14Request(s, tokA, "/v1/responses", `{"model":"one","input":"hi"}`)
	a14Request(s, tokB, "/v1/responses", `{"model":"two","input":"hi"}`)
	if w := a14Request(s, tokB, "/v1/responses", `{"model":"two","input":"hi","previous_response_id":"resp_1"}`); w.Code != 200 {
		t.Errorf("B's own resp_1 at p2: %d", w.Code)
	}
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"one","input":"hi","previous_response_id":"resp_1"}`); w.Code != 200 {
		t.Errorf("A's own resp_1 at p1: %d", w.Code)
	}
	if w := a14Request(s, tokB, "/v1/responses", `{"model":"one","input":"hi","previous_response_id":"resp_1"}`); w.Code != 403 {
		t.Errorf("B using A's resp_1 at p1: %d", w.Code)
	}
}

// H4: a save that started earlier can't overwrite a newer one, and Close
// waits for a save already running.
func TestA29OwnersSaveOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state-owners.json")
	o := openStateOwners(path)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	o.beforeWrite = func() {
		select {
		case entered <- struct{}{}:
			<-release // the first save stalls in its write
		default:
		}
	}
	o.add("d", "first", "k")
	go o.save()
	<-entered
	o.add("d", "second", "k")
	closed := make(chan struct{})
	go func() { o.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while a save was still running")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-closed
	again := openStateOwners(path)
	for _, id := range []string{"first", "second"} {
		if _, ok := again.lookup("d", id); !ok {
			t.Errorf("%s lost", id)
		}
	}
}

// M2: at full capacity an add doesn't copy the whole list.
func TestA29OwnersEvictionCheap(t *testing.T) {
	o := openStateOwners(filepath.Join(t.TempDir(), "o.json"))
	o.shut = true // no saves: only the bookkeeping is measured
	for i := range maxStateOwners {
		o.mu.Lock()
		o.addLocked(ownerKey("d", fmt.Sprint(i)), "k")
		o.mu.Unlock()
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range 1000 {
		o.mu.Lock()
		o.addLocked(ownerKey("d", fmt.Sprint("new", i)), "k")
		o.mu.Unlock()
	}
	runtime.ReadMemStats(&after)
	if per := (after.TotalAlloc - before.TotalAlloc) / 1000; per > 10000 {
		t.Fatalf("%d bytes allocated per add at capacity", per)
	}
	if len(o.owner) != maxStateOwners {
		t.Fatalf("%d ids kept", len(o.owner))
	}
}

// H5: a request that adds to a conversation isn't sent again after an
// ambiguous failure; without one, store:false still fails over.
func TestA29ConversationNotReplayed(t *testing.T) {
	for _, c := range []struct {
		body  string
		calls int32
	}{
		{`{"model":"m","input":"hi","store":false,"conversation":"conv_1"}`, 1},
		{`{"model":"m","input":"hi","store":false}`, 2},
	} {
		var calls atomic.Int32
		s, tok := a15Server(t, `{"strict_state":false,"models":[{"name":"m","fallbacks":["f"],"backends":[{"url":"http://gpu/v1","model":"x","metrics":"off"}]},{"name":"f","backends":[{"url":"http://gpu/v1","model":"y","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"busy"}}`))
				resp.StatusCode = 503
				return resp, nil
			}
			return a14Response(r, "application/json", strings.NewReader(`{"id":"r","object":"response","status":"completed","output":[]}`)), nil
		})
		s.scraper = nil
		a14Request(s, tok, "/v1/responses", c.body)
		if calls.Load() != c.calls {
			t.Errorf("%s: %d calls, want %d", c.body, calls.Load(), c.calls)
		}
	}
}

// H6: moving a server to a new resource_group with a lower limit binds a
// request on the old snapshot to the new limit at once.
func TestA29RegroupLimit(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","resource_group":"g1","max_concurrent":100,"metrics":"off"}]}]}`, a15OK)
	old := s.router.Load().routes[0].Backends[0]
	cfg, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","resource_group":"g2","max_concurrent":1,"metrics":"off"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := regroupBusy(s.router.Load(), cfg); err != nil {
		t.Fatal(err)
	}
	if !old.tryAcquire() {
		t.Fatal("first slot refused")
	}
	if old.tryAcquire() {
		t.Fatal("an old-snapshot request got a second slot over the new limit of 1")
	}
}

// L1: the probe sends the backend's organization and project.
func TestA31ProbeScope(t *testing.T) {
	var org, proj atomic.Value
	s, _ := a15Server(t, `{"admin_key":"`+adminKey+`","models":[]}`, func(r *http.Request) (*http.Response, error) {
		org.Store(r.Header.Get("OpenAI-Organization"))
		proj.Store(r.Header.Get("OpenAI-Project"))
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"m"}]}`)), nil
	})
	w := a14Request(s, adminKey, "/admin/backends/probe", `{"url":"http://gpu/v1","api_key":"sk-x","model":"m","organization":"org-1","project":"proj-1"}`)
	if w.Code != 200 || org.Load() != "org-1" || proj.Load() != "proj-1" {
		t.Fatalf("%d, org %v, project %v", w.Code, org.Load(), proj.Load())
	}
}

// H4: buffered Responses objects that report a server failure (HTTP 200,
// status "failed") cool the backend after a few in a row, like 500s; a good
// answer afterwards brings it back.
func TestA32BufferedFailuresCool(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if fail.Load() {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_x","object":"response","status":"failed","output":[],"error":{"code":"server_error","message":"worker died"}}`)), nil
		}
		return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_y","object":"response","status":"completed","output":[{"type":"message","id":"msg_1","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`)), nil
	})
	s.scraper = nil
	b := s.router.Load().routes[0].Backends[0]
	for range fiveHundredRun {
		a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`)
	}
	if !b.coolingAt(time.Now().UnixNano()) {
		t.Fatalf("%d failed generations in a row didn't cool the backend (streak %d)", fiveHundredRun, b.streak500.Load())
	}
	// The cooldown's probe gets a good answer: the backend is back.
	fail.Store(false)
	b.nextProbe.Store(0)
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != 200 {
		t.Fatalf("probe: %d %s", w.Code, w.Body)
	}
	if b.coolingAt(time.Now().UnixNano()) || b.streak500.Load() != 0 {
		t.Fatal("a good answer didn't end the cooldown")
	}
}

// M3: a disabled backend that pins a model doesn't make a prefix route take
// any name.
func TestA33DisabledPinIgnored(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://a/v1","model":"fixed","disabled":true,"metrics":"off"},{"url":"http://b/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"ok"}]}`)), nil
		}
		calls.Add(1)
		return a15OK(r)
	})
	s.scraper.discover()
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"local/missing","messages":[{"role":"user","content":"hi"}]}`); w.Code != 404 || calls.Load() != 0 {
		t.Fatalf("unlisted name: %d, %d inference calls", w.Code, calls.Load())
	}
	r := httptest.NewRequest("GET", "/v1/models/local/missing", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if w.Code != 404 {
		t.Fatalf("model retrieval: %d", w.Code)
	}
}

// H3: naming an account's state domain doesn't break requests still on the
// previous config: their lookups and the ids they record go to the name too,
// and that still holds after a restart.
func TestA34MigrationKeepsOldSnapshots(t *testing.T) {
	cfg := func(domain string) string {
		sd := ""
		if domain != "" {
			sd = `,"state_domain":"` + domain + `"`
		}
		return `{"strict_state":true,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"sk-key-1","metrics":"off"` + sd + `}]}]}`
	}
	s, tokA := respServer(t, cfg(""), nil)
	s.scraper = nil
	a14Request(s, tokA, "/v1/responses", `{"model":"m","input":"hi"}`) // resp_1, A's
	keyA := s.usage.fullWindow()[0].KeyID
	old, done := s.useRouter() // a request still running on this config
	defer done()
	ob := old.routes[0].Backends[0]
	if err := os.WriteFile(s.cfgPath, []byte(cfg("acct-1")), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.reload(); err != nil {
		t.Fatal(err)
	}
	nb := s.router.Load().routes[0].Backends[0]
	if owner, ok := s.owners.lookup(ob.stateID(), "resp_1"); !ok || owner != keyA {
		t.Errorf("old config after the migration: %q %v", owner, ok)
	}
	if owner, ok := s.owners.lookup(nb.stateID(), "resp_1"); !ok || owner != keyA {
		t.Errorf("new config: %q %v", owner, ok)
	}
	s.owners.add(ob.stateID(), "resp_late", keyA) // recorded by the old config's request
	if owner, ok := s.owners.lookup(nb.stateID(), "resp_late"); !ok || owner != keyA {
		t.Errorf("id recorded on the old config, seen by the new: %q %v", owner, ok)
	}
	// After a restart the alias is still known.
	s.owners.Close()
	o := openStateOwners(s.owners.path)
	defer o.Close()
	if owner, ok := o.lookup(ob.stateID(), "resp_1"); !ok || owner != keyA {
		t.Errorf("old domain after a restart: %q %v", owner, ok)
	}
}

// H1: a request that names a hosted file or vector store of the provider
// account (shared by every key) is refused unless the backend allows it.
func TestA35HostedResources(t *testing.T) {
	cases := map[string]struct{ path, body string }{
		"responses input_file": {"/v1/responses", `{"model":"m","input":[{"role":"user","content":[{"type":"input_file","file_id":"file-abc"}]}]}`},
		"chat file":            {"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":[{"type":"file","file":{"file_id":"file-abc"}}]}]}`},
		"file_search tool":     {"/v1/responses", `{"model":"m","input":"hi","tools":[{"type":"file_search","vector_store_ids":["vs_1"]}]}`},
		"escaped key":          {"/v1/responses", `{"model":"m","input":[{"role":"user","content":[{"type":"input_file","file\u005fid":"file-abc"}]}]}`},
	}
	for _, allowed := range []bool{false, true} {
		// provider_tools (principal audit M5): these requests carry provider-run tools; this test is about something else.
		cfg := `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","provider_tools":true}]}]}`
		if allowed {
			cfg = `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","hosted_resources":true,"provider_tools":true}]}]}`
		}
		var calls atomic.Int32
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			if strings.HasSuffix(r.URL.Path, "/responses") {
				return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[]}`)), nil
			}
			return a15OK(r)
		})
		s.scraper = nil
		for name, c := range cases {
			w := a14Request(s, tok, c.path, c.body)
			if want := map[bool]int{false: 403, true: 200}[allowed]; w.Code != want {
				t.Errorf("allowed=%v %s: %d, want %d: %s", allowed, name, w.Code, want, w.Body)
			}
		}
		if !allowed && calls.Load() != 0 {
			t.Errorf("%d refused requests reached the backend", calls.Load())
		}
		// Text that merely mentions file_id is no reference.
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"what is a file_id?"}]}`); w.Code != 200 {
			t.Errorf("allowed=%v, text mentioning file_id: %d", allowed, w.Code)
		}
	}
}

// H3: on an exact model name, a deployment that says the model doesn't exist
// gives way to the next one; a plain 404 (no such endpoint) still doesn't.
func TestA35ModelNotFoundFailsOver(t *testing.T) {
	for name, c := range map[string]struct {
		body string
		want int
	}{
		"vllm model_not_found":   {`{"object":"error","message":"The model ` + "`old`" + ` does not exist.","type":"NotFoundError","code":404}`, 200},
		"openai model_not_found": {`{"error":{"message":"The model 'old' does not exist","type":"invalid_request_error","code":"model_not_found"}}`, 200},
		"plain 404":              {`404 page not found`, 404},
	} {
		var calls atomic.Int32
		s, tok := a15Server(t, `{"models":[{"name":"chat","backends":[{"url":"http://a/v1","model":"old","metrics":"off"},{"url":"http://b/v1","model":"new","priority":1,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			if r.URL.Host == "a" {
				resp := a14Response(r, "application/json", strings.NewReader(c.body))
				resp.StatusCode = 404
				return resp, nil
			}
			return a15OK(r)
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"chat","messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != c.want {
			t.Errorf("%s: %d, want %d (%d calls): %s", name, w.Code, c.want, calls.Load(), w.Body)
		}
		if c.want == 200 {
			// The deployment without the model is set aside, so the next
			// request doesn't try it first again.
			calls.Store(0)
			a14Request(s, tok, "/v1/chat/completions", `{"model":"chat","messages":[{"role":"user","content":"hi"}]}`)
			if calls.Load() != 1 {
				t.Errorf("%s: next request made %d calls", name, calls.Load())
			}
		}
	}
}

// C1: the hosted-reference check reads the request in place: a field full of
// small objects mentioning "file" costs about nothing, not ~60 times its
// size; nesting too deep to check is refused, not passed.
func TestA36HostedScanBounded(t *testing.T) {
	var b strings.Builder
	b.WriteString(`[{"role":"user","content":[`)
	for i := range 100000 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"t":"file"}`)
	}
	b.WriteString(`]}]`)
	body := map[string]json.RawMessage{"messages": json.RawMessage(b.String())}
	var ref string
	var err error
	got := a16Allocs(func() { ref, err = hostedRef(body) })
	if ref != "" || err != nil {
		t.Fatalf("no reference in it: %q %v", ref, err)
	}
	if got > uint64(b.Len()) {
		t.Errorf("scanning %d bytes allocated %d", b.Len(), got)
	}
	deep := strings.Repeat(`[`, 40) + `{"file_id":"file-x"}` + strings.Repeat(`]`, 40)
	if ref, err := hostedRef(map[string]json.RawMessage{"input": json.RawMessage(deep)}); err == nil {
		t.Errorf("40 levels deep: %q, no error", ref)
	}
}

// M2: a function tool's schema is the client's, not a provider resource:
// an example holding file_id is no reference. Real references still are.
func TestA36HostedSchemaExamples(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a15OK(r)
	})
	s.scraper = nil
	schema := `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"doc":{"type":"object","examples":[{"file_id":"example-only"}],"default":{"vector_store_ids":["vs_x"]}}}}}}]}`
	if w := a14Request(s, tok, "/v1/chat/completions", schema); w.Code != 200 || calls.Load() != 1 {
		t.Fatalf("schema example: %d (%d calls): %s", w.Code, calls.Load(), w.Body)
	}
	for name, body := range map[string]string{
		"chat file part": `{"model":"m","messages":[{"role":"user","content":[{"type":"file","file":{"file_id":"file-abc"}}]}]}`,
		"escaped key":    `{"model":"m","messages":[{"role":"user","content":[{"type":"file","file":{"file\u005fid":"file-abc"}}]}]}`,
		"file_search":    `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"file_search","vector_store_ids":["vs_1"]}]}`,
		"code container": `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"code_interpreter","container":{"type":"auto","file_ids":["file-1"]}}]}`,
	} {
		if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code != 403 {
			t.Errorf("%s: %d, want 403", name, w.Code)
		}
	}
}

// H2: on an OpenAI-hosted backend a chat request without store: false may
// be stored, so an ambiguous failure isn't replayed elsewhere; on a local
// engine (or with store: false) it is.
func TestA36ChatStoreReplay(t *testing.T) {
	for name, c := range map[string]struct {
		url, store string
		want       int32
	}{
		"openai, store omitted": {"https://api.openai.com/v1", "", 1},
		"openai, store false":   {"https://api.openai.com/v1", `"store":false,`, 2},
		"local, store omitted":  {"http://a/v1", "", 2},
	} {
		var calls atomic.Int32
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"`+c.url+`","api_key":"sk-test-1","metrics":"off"},{"url":"http://b/v1","priority":1,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			if r.URL.Host != "b" {
				return nil, errors.New("read: connection reset by peer")
			}
			return a15OK(r)
		})
		s.scraper = nil
		a14Request(s, tok, "/v1/chat/completions", `{"model":"m",`+c.store+`"messages":[{"role":"user","content":"hi"}]}`)
		if calls.Load() != c.want {
			t.Errorf("%s: %d attempts, want %d", name, calls.Load(), c.want)
		}
	}
}

// M3: renaming a state_domain that already holds ids moves them to the new
// name; requests on the config with the old name still find them.
func TestA36StateDomainRename(t *testing.T) {
	o := openStateOwners(filepath.Join(t.TempDir(), "owners.json"))
	defer o.Close()
	o.add("legacy", "resp_1", "keyA")
	o.rekey("legacy", "name:one")
	o.rekey("legacy", "name:two")
	for _, d := range []string{"legacy", "name:one", "name:two"} {
		if owner, ok := o.lookup(d, "resp_1"); !ok || owner != "keyA" {
			t.Errorf("after the rename, lookup in %s: %q %v", d, owner, ok)
		}
	}
	o.rekey("legacy", "name:one") // and back
	for _, d := range []string{"legacy", "name:one", "name:two"} {
		if owner, ok := o.lookup(d, "resp_1"); !ok || owner != "keyA" {
			t.Errorf("after renaming back, lookup in %s: %q %v", d, owner, ok)
		}
	}
}

// C1: a case variant of id ("ID") can't hide a stored reference from the
// ownership check while the backend still reads the exact "id". Such a request is refused before the ownership check, as a case
// variant (400 invalid_field_name; a case-insensitive backend would read the
// variant instead): either way it never reaches a backend.
func TestA39StateRefsExact(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_2","object":"response","status":"completed","output":[]}`)), nil
	})
	s.scraper = nil
	domain := s.router.Load().exact["m"].Backends[0].stateID()
	s.owners.add(domain, "msg_victim", "someone-else")
	s.owners.add(domain, "conv_victim", "someone-else")
	for name, body := range map[string]string{
		"item_reference": `{"model":"m","input":[{"type":"item_reference","id":"msg_victim","ID":""}]}`,
		"bare item":      `{"model":"m","input":[{"id":"msg_victim","ID":""}]}`,
		"type variant":   `{"model":"m","input":[{"type":"item_reference","Type":"message","id":"msg_victim"}]}`,
		"conversation":   `{"model":"m","conversation":{"id":"conv_victim","ID":""},"input":"hi"}`,
		"escaped type":   `{"model":"m","input":[{"type":"item\u005freference","id":"msg_victim","ID":""}]}`,
		"escaped id":     `{"model":"m","input":[{"type":"item_reference","id":"msg_victim","ID":""}]}`,
		"unknown, exact": `{"model":"m","input":[{"type":"item_reference","id":"msg_unknown","Id":""}]}`,
	} {
		if w := a14Request(s, tok, "/v1/responses", body); w.Code != 400 || !strings.Contains(w.Body.String(), `"invalid_field_name"`) {
			t.Errorf("%s: %d, want 400 invalid_field_name: %s", name, w.Code, w.Body)
		}
	}
	if calls.Load() != 0 {
		t.Errorf("%d refused requests reached the backend", calls.Load())
	}
	// Recording reads exact ids too: an answer's "ID" variant can't
	// replace the id the client gets.
	s.owners.recordResponse([]byte(`{"id":"resp_x","output":[{"id":"msg_mine","ID":"msg_other"}]}`), domain, "k1", nil)
	if owner, _ := s.owners.lookup(domain, "msg_mine"); owner != "k1" {
		t.Errorf("output item recorded as %q", owner)
	}
	if _, known := s.owners.lookup(domain, "msg_other"); known {
		t.Error("the case variant was recorded")
	}
}

// H1: a hosted tool with a "Type":"function" variant is still hosted: the
// request isn't replayed on another backend after a 502.
func TestA39HostedToolNotReplayed(t *testing.T) {
	for name, tools := range map[string]string{
		"case variant": `[{"type":"mcp","server_label":"x","server_url":"https://example.com","Type":"function"}]`,
		"no type":      `[{"name":"f"}]`,
		"non-string":   `[{"type":7}]`,
		"escaped type": `[{"type":"web_search","Type":"function"}]`,
	} {
		var calls atomic.Int32
		// provider_tools (principal audit M5): these requests carry provider-run tools; this test is about something else.
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off","provider_tools":true},{"url":"http://b/v1","metrics":"off","provider_tools":true}]}]}`, func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"bad gateway"}}`))
				resp.StatusCode = 502
				return resp, nil
			}
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[]}`)), nil
		})
		s.scraper = nil
		a14Request(s, tok, "/v1/responses", `{"model":"m","store":false,"input":"hi","tools":`+tools+`}`)
		if calls.Load() != 1 {
			t.Errorf("%s: sent %d times, want 1", name, calls.Load())
		}
	}
	// Client-run function tools stay replay-safe.
	if !replaySafe("/responses", map[string]json.RawMessage{"store": json.RawMessage(`false`), "tools": json.RawMessage(`[{"type":"function","name":"f"}]`)}, false) {
		t.Error("a function tool became unsafe")
	}
}

// H4: while a save is stuck on the disk, changes don't stack up more save
// goroutines behind it.
func TestA39OwnerSavesBounded(t *testing.T) {
	old := ownersSaveDelay
	ownersSaveDelay = 10 * time.Millisecond
	defer func() { ownersSaveDelay = old }()
	o := openStateOwners(t.TempDir() + "/owners.json")
	release := make(chan struct{})
	var entered atomic.Int32
	o.beforeWrite = func() {
		if entered.Add(1) == 1 {
			<-release
		}
	}
	for i := range 30 {
		o.add("d", "id"+string(rune('a'+i)), "k")
		time.Sleep(15 * time.Millisecond)
	}
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	saves := strings.Count(string(buf[:n]), "(*stateOwners).save(")
	close(release)
	if saves > 1 {
		t.Fatalf("%d saves running or waiting while one is stuck", saves)
	}
	o.Close()
	if _, known := o.lookup("d", "ida"); !known {
		t.Fatal("ids lost")
	}
}

// H1: the model a route sends is its own binding's pin, whichever route
// created the shared deployment and across reloads.
func TestA41PinPerBinding(t *testing.T) {
	cfgs := map[string]string{
		"unpinned first": `{"models":[{"name":"up-model","backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"public-alias","backends":[{"url":"http://gpu/v1","model":"up-model","metrics":"off"}]}]}`,
		"pinned first":   `{"models":[{"name":"public-alias","backends":[{"url":"http://gpu/v1","model":"up-model","metrics":"off"}]},{"name":"up-model","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
	}
	for name, cfg := range cfgs {
		var sent atomic.Value
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(r.Body)
			var m struct {
				Model string `json:"model"`
			}
			json.Unmarshal(b, &m)
			sent.Store(m.Model)
			return a15OK(r)
		})
		s.scraper = nil
		a14Request(s, tok, "/v1/chat/completions", `{"model":"public-alias","messages":[{"role":"user","content":"hi"}]}`)
		if got, _ := sent.Load().(string); got != "up-model" {
			t.Errorf("%s: sent %q, want up-model", name, got)
		}
		// Reload to only the alias: the deployment survives, the pin applies.
		os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"public-alias","backends":[{"url":"http://gpu/v1","model":"up-model","metrics":"off"}]}]}`), 0o600)
		if err := s.reload(); err != nil {
			t.Fatal(err)
		}
		a14Request(s, tok, "/v1/chat/completions", `{"model":"public-alias","messages":[{"role":"user","content":"hi"}]}`)
		if got, _ := sent.Load().(string); got != "up-model" {
			t.Errorf("%s, after reload: sent %q", name, got)
		}
	}
}

// M2: a model list fetched before a success can't mark the model missing,
// and an alias with check_model false isn't held back by another's check.
func TestA41ListOrderingAndAliasPolicy(t *testing.T) {
	gate := make(chan struct{})
	s, _ := a15Server(t, `{"models":[{"name":"checked","backends":[{"url":"http://gpu/v1","model":"up","metrics":"off"}]},{"name":"unchecked","backends":[{"url":"http://gpu/v1","model":"up","metrics":"off","check_model":false}]}]}`, func(r *http.Request) (*http.Response, error) {
		<-gate
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"other"}]}`)), nil
	})
	rt := s.router.Load()
	b := rt.exact["checked"].Backends[0]
	done := make(chan struct{})
	go func() { s.scraper.checkListed(b.Backend); close(done) }()
	time.Sleep(20 * time.Millisecond)
	b.markOKSince(-1, true) // a success while the list was on its way
	close(gate)
	<-done
	if b.modelUnlisted.Load() {
		t.Fatal("a stale list overruled a newer success")
	}
	// A list fetched after: marked, but only where check_model is on.
	s.scraper.checkListed(b.Backend)
	if !rt.exact["checked"].Backends[0].modelOut() || rt.exact["unchecked"].Backends[0].modelOut() {
		t.Fatal("alias policies not kept apart")
	}
}

// M4: models imported in the dashboard keep their backend's settings
// (max_concurrent, which require_limits needs, and the account scope).
func TestA43ImportKeepsBackendSettings(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(src, []byte("async function importModels("))
	j := bytes.Index(src[i:], []byte("\n}\n"))
	fn := string(src[i : i+j+2])
	script := `let saved; async function saveModels(m){saved=m}; const S={config:{models:[]}}; function toast(){}; function icon(){}; function refresh(){};` + fn +
		`(async()=>{await importModels(["a","b"],{url:"http://gpu/v1",api_key:"__saved__:x",max_concurrent:8,priority:1,kept:{organization:"org",project:"p",resource_group:"g"}},{disabled:false,replaceChildren(){}});process.stdout.write(JSON.stringify(saved))})();`
	out, err := exec.Command(node, "-e", script).Output()
	if err != nil {
		t.Fatal(err)
	}
	var models []ModelConfig
	if err := json.Unmarshal(out, &models); err != nil || len(models) != 2 {
		t.Fatalf("%s %v", out, err)
	}
	b := models[1].Backends[0]
	if b.MaxConcurrent != 8 || b.Organization != "org" || b.Project != "p" || b.ResourceGroup != "g" || b.Model != "b" || b.Priority != 1 {
		t.Fatalf("imported backend %+v", b)
	}
}

// M5: one provider account (URL, key, scope) named by two state_domain
// labels, or labelled on one backend only, is refused at load.
func TestA47StateDomainConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	for raw, ok := range map[string]bool{
		`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up","state_domain":"a"},{"url":"http://gpu/v1","model":"up","state_domain":"b"}]}]}`: false,
		`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up","state_domain":"a"},{"url":"http://gpu/v1","model":"x"}]}]}`:                     false,
		`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up","state_domain":"a"},{"url":"http://gpu/v1","model":"x","state_domain":"a"}]}]}`:  true,
		`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","state_domain":"a"},{"url":"http://other/v1","state_domain":"b"}]}]}`:                         true,
	} {
		if _, err := loadConfigData(path, []byte(raw)); (err == nil) != ok {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

// M3: a certificate the client refuses means nothing was sent: the request
// fails over to the healthy backend, even one that isn't replay-safe.
func TestA48TLSVerificationFailsOver(t *testing.T) {
	var calls atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"https://bad/v1","metrics":"off"},{"url":"https://good/v1","priority":1,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.URL.Host == "bad" {
			return nil, &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
		}
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"url":"https://result/image"}]}`)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"an image"}`)
	if w.Code != 200 || calls.Load() != 2 {
		t.Fatalf("%d after %d calls: %s", w.Code, calls.Load(), w.Body)
	}
	for _, err := range []error{x509.HostnameError{}, x509.CertificateInvalidError{}} {
		if !notSent(fmt.Errorf("Post: %w", err)) {
			t.Errorf("%T not counted as not sent", err)
		}
	}
	if notSent(fmt.Errorf("tls: bad record MAC")) {
		t.Error("an arbitrary TLS error counted as not sent")
	}
}

// M3: a request naming a hosted resource goes to the backend that allows
// them, every time, and is refused the same way when none does.
func TestAudit49HostedRoutingIsDeterministic(t *testing.T) {
	const body = `{"model":"m","messages":[{"role":"user","content":[{"type":"file","file":{"file_id":"file-private"}}]}]}`
	var calls atomic.Int64
	answer := func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.URL.Host != "allowed" {
			return nil, fmt.Errorf("sent to %s", r.URL.Host)
		}
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"content":"ok"},"finish_reason":"stop"}]}`)), nil
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://allowed/v1","hosted_resources":true,"metrics":"off"},{"url":"http://denied/v1","metrics":"off"}]}]}`, answer)
	s.scraper = nil
	for i := 0; i < 6; i++ {
		if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code != 200 {
			t.Fatalf("request %d: status %d: %s", i, w.Code, w.Body.String())
		}
	}
	if calls.Load() != 6 {
		t.Fatalf("upstream calls %d, want 6", calls.Load())
	}

	calls.Store(0)
	s, tok = a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://denied/v1","metrics":"off"},{"url":"http://denied2/v1","metrics":"off"}]}]}`, answer)
	s.scraper = nil
	for i := 0; i < 3; i++ {
		w := a14Request(s, tok, "/v1/chat/completions", body)
		if w.Code != 403 || !strings.Contains(w.Body.String(), "hosted_resource_not_allowed") {
			t.Fatalf("request %d: status %d: %s", i, w.Code, w.Body.String())
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("a refused request reached a backend (%d calls)", calls.Load())
	}
}

// M6: a TLS handshake that times out is before any of the request was
// written, so a request that can't be replayed still fails over.
func TestAudit49TLSHandshakeTimeoutFailsOver(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"https://bad/v1","metrics":"off"},{"url":"http://good/v1","priority":1,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) { return nil, fmt.Errorf("not used") })
	s.scraper = nil
	s.client = newClient()
	tr := s.client.Transport.(*http.Transport)
	tr.TLSHandshakeTimeout = 20 * time.Millisecond
	var bad, good atomic.Int64
	upstreamDone := make(chan struct{}, 4)
	tr.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
		a, b := net.Pipe()
		go func() {
			defer func() { upstreamDone <- struct{}{} }()
			defer b.Close()
			if strings.HasPrefix(addr, "bad:") {
				bad.Add(1)
				io.Copy(io.Discard, b)
				return
			}
			good.Add(1)
			r, err := http.ReadRequest(bufio.NewReader(b))
			if err != nil {
				return
			}
			io.Copy(io.Discard, r.Body)
			body := `{"data":[{"url":"http://result/image"}]}`
			fmt.Fprintf(b, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(body), body)
		}()
		return a, nil
	}
	w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"test image"}`)
	for range bad.Load() + good.Load() {
		<-upstreamDone
	}
	tr.CloseIdleConnections()
	if w.Code != 200 || bad.Load() != 1 || good.Load() != 1 {
		t.Fatalf("status %d; TLS-only attempts=%d; backup attempts=%d: %s", w.Code, bad.Load(), good.Load(), w.Body.String())
	}
}

// M6: an error after the request had its connection stays ambiguous.
func TestAudit49SentRequestIsNotReplayed(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://bad/v1","metrics":"off"},{"url":"http://good/v1","priority":1,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) { return nil, fmt.Errorf("not used") })
	s.scraper = nil
	s.client = newClient()
	tr := s.client.Transport.(*http.Transport)
	var bad, good atomic.Int64
	tr.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
		a, b := net.Pipe()
		go func() {
			defer b.Close()
			if !strings.HasPrefix(addr, "bad:") {
				good.Add(1)
				return
			}
			bad.Add(1)
			if r, err := http.ReadRequest(bufio.NewReader(b)); err == nil {
				io.Copy(io.Discard, r.Body) // read whole, then dropped without an answer
			}
		}()
		return a, nil
	}
	w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"test image"}`)
	tr.CloseIdleConnections()
	if w.Code != 502 || bad.Load() != 1 || good.Load() != 0 {
		t.Fatalf("status %d; first attempts=%d; backup attempts=%d: %s", w.Code, bad.Load(), good.Load(), w.Body.String())
	}
}

// M8: a full store forgets the ids of the key with the most, not another's.
func TestAudit50OwnersEvictPerKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owners.json")
	o := openStateOwners(path)
	for i := range 10 {
		o.add("d", fmt.Sprint("small-", i), "small") // the oldest ids in the store
	}
	for i := range maxStateOwners + 1000 {
		o.add("d", fmt.Sprint("big-", i), "big")
	}
	for i := range 10 {
		if owner, known := o.lookup("d", fmt.Sprint("small-", i)); !known || owner != "small" {
			t.Fatalf("small-%d forgotten (owner %q)", i, owner)
		}
	}
	if n := o.evicted.Load(); n != 1010 {
		t.Fatalf("%d evictions, want 1010", n)
	}
	if _, known := o.lookup("d", "big-1009"); known {
		t.Fatal("big's oldest ids weren't the ones forgotten")
	}
	if owner, _ := o.lookup("d", "big-1010"); owner != "big" {
		t.Fatal("big lost more than it had to")
	}
	// A key under its share adds at big's cost, not its own.
	o.add("d", "small-new", "small")
	if _, known := o.lookup("d", "small-0"); !known {
		t.Fatal("small paid for its own add")
	}
	if _, known := o.lookup("d", "big-1010"); known {
		t.Fatal("big didn't make room")
	}
	if len(o.owner) != maxStateOwners || o.total != maxStateOwners {
		t.Fatalf("%d ids kept (%d counted)", len(o.owner), o.total)
	}
	// Both keys' ids, and each key's order, survive a restart.
	o.Close()
	o = openStateOwners(path)
	defer o.Close()
	if len(o.owner) != maxStateOwners || o.byKey["small"].n != 11 {
		t.Fatalf("after reload: %d ids, %d of small's", len(o.owner), o.byKey["small"].n)
	}
	o.add("d", "big-last", "big")
	if _, known := o.lookup("d", "big-1011"); known {
		t.Fatal("after reload big's oldest wasn't the next forgotten")
	}
	if owner, _ := o.lookup("d", "small-0"); owner != "small" {
		t.Fatal("after reload small lost an id")
	}
}

// M8: with several keys over their share, the largest gives way first.
func TestAudit50OwnersLargestGivesWay(t *testing.T) {
	o := openStateOwners(filepath.Join(t.TempDir(), "owners.json"))
	o.shut = true // no saves
	fill := func(key string, n int) {
		for i := range n {
			o.mu.Lock()
			o.addLocked(ownerKey("d", fmt.Sprint(key, "-", i)), key)
			o.mu.Unlock()
		}
	}
	fill("a", 60000)
	fill("b", 40000)
	fill("c", 30000) // 30,000 over: a gives up 20,000 (down to b's 40,000), then a and b share the rest
	if a, b, c := o.byKey["a"].n, o.byKey["b"].n, o.byKey["c"].n; a+b+c != maxStateOwners || c != 30000 || a < 34999 || a > 35001 || b < 34999 || b > 35001 {
		t.Fatalf("a=%d b=%d c=%d", a, b, c)
	}
}

// M3: a stateless Responses request offering a custom tool (run by the
// client, like a function) fails over.
func TestAudit54CustomToolFailsOver(t *testing.T) {
	const ok = `{"id":"resp_1","object":"response","status":"completed","output":[{"type":"message","id":"m1","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
	var calls int
	s, tok := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host == "first" {
			return a50Gateway(r), nil
		}
		return a14Response(r, "application/json", strings.NewReader(ok)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","store":false,"input":"hi","tools":[{"type":"custom","name":"code_exec","description":"runs code"}]}`)
	if w.Code != 200 || calls != 2 {
		t.Fatalf("custom tool after a 502: status %d, %d calls", w.Code, calls)
	}
	if replaySafe("/responses", map[string]json.RawMessage{"store": json.RawMessage("false"), "tools": json.RawMessage(`[{"type":"mcp"}]`)}, false) {
		t.Fatal("a provider-run tool became replay-safe")
	}
}

// L2: a replaced snapshot's runtime is retired when its last request ends,
// not at the next reload.
func TestAudit54DrainedSnapshotRetired(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	old, done := s.useRouter()
	s.storeConfig(a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://b/v1","metrics":"off"}]}]}`))
	snaps := func() int {
		reg := s.router.Load().reg
		reg.mu.Lock()
		defer reg.mu.Unlock()
		return len(reg.snaps)
	}
	if n := snaps(); n != 2 {
		t.Fatalf("while pinned: %d snapshots, want 2", n)
	}
	done()
	if n := snaps(); n != 1 {
		t.Fatalf("after the last request on the old snapshot: %d snapshots", n)
	}
	_ = old
}

// H1: the ledger's transactions are the router's own, not the client's
// X-Request-Id: two requests sharing one don't touch each other's holds,
// and a record with that id doesn't stand for another request's hold.
func TestAudit56TransactionsAreTheRouters(t *testing.T) {
	dir := t.TempDir()
	s := a55Server(t, dir, a15OK)
	tok, k, _ := s.keys.AddWith(Key{Name: "a"})
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"cloud","messages":[{"role":"user","content":"hi"}]}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("X-Request-Id", "shared")
	s.routes().ServeHTTP(httptest.NewRecorder(), r)
	rec := s.usage.Recent(1)[0]
	if rec.ID != "shared" || !strings.HasPrefix(rec.Tx, "tx-") {
		t.Fatalf("record id %q tx %q", rec.ID, rec.Tx)
	}
	// Another request with the same X-Request-Id is in flight when the
	// process dies.
	if err := s.ledger.hold(t.Context(), ledgerEntry{Tx: "tx-other", ID: "shared", KeyID: k.ID, Tokens: 555, Time: time.Now()}, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	closeStores(s)
	s2 := a55Server(t, dir, a15OK)
	defer closeStores(s2)
	charged := false
	for _, r := range s2.usage.Recent(10) {
		charged = charged || (r.Tx == "tx-other" && r.TotalTokens == 555)
	}
	if !charged {
		t.Fatal("a record sharing the request id kept the other request's hold from being charged")
	}
}

// H3: a withdrawal is never lost, even when the ledger's queue is full.
func TestAudit57AbortWithFullQueue(t *testing.T) {
	dir := t.TempDir()
	u, _ := openUsage(filepath.Join(dir, "usage"))
	defer u.Close()
	path := filepath.Join(dir, "ledger.jsonl")
	l := &ledger{path: path, u: u, ch: make(chan ledgerReq, 1), quit: make(chan struct{}), stopped: make(chan struct{}),
		open: map[string]ledgerEntry{}, withdrawn: map[string]time.Time{}, wake: make(chan struct{}, 1)}
	l.noteQueued("tx-late", 1)                                                     // as hold() does
	l.ch <- ledgerReq{e: ledgerEntry{Op: "hold", Tx: "tx-late", Time: time.Now()}} // the queue is full, the writer stuck
	start := time.Now()
	l.abort("tx-late")
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("abort waited %v", time.Since(start))
	}
	go l.writer() // the writer gets going again
	l.Close()
	if open, _, _ := readLedger(path); len(open) != 0 {
		t.Fatalf("withdrawn hold left open: %v", open)
	}
}

// M2: a continuation a model's defaults add is sized like one the client
// sent.
func TestAudit57DefaultContinuationSized(t *testing.T) {
	var s *Server
	var held int64
	var keyID string
	s, _ = a15Server(t, `{"models":[{"name":"m","max_output_tokens":32,"defaults":{"previous_response_id":"resp_big"},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			held = s.holds.get(keyID)
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_2","object":"response","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`)), nil
		})
	s.scraper = nil
	tok, k, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
	keyID = k.ID
	domain := s.router.Load().exact["m"].Backends[0].stateID()
	s.owners.add(domain, "resp_big", k.ID)
	s.owners.setSize(domain, "resp_big", 4000)
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"go"}`); w.Code != 200 {
		t.Fatalf("status %d %s", w.Code, w.Body.String())
	}
	if held < 4000 {
		t.Fatalf("held %d: the default continuation's history isn't counted", held)
	}
}

// M3: requests waiting for a GPU are served in turn: one needing four slots
// isn't passed by single-slot arrivals.
func TestAudit57QueueIsFIFO(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":4}]}]}`, a15OK)
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	if _, _, ok := b.acquireN(1); !ok {
		t.Fatal("first slot")
	}
	got := make(chan error, 1)
	go func() {
		_, _, err := waitSlot(t.Context(), map[int]*binding{0: b}, time.Now().Add(5*time.Second), 0, func(int) int64 { return 4 })
		got <- err
	}()
	time.Sleep(50 * time.Millisecond) // it is queued
	for i := 0; i < 20; i++ {
		if _, _, ok := b.acquireN(1); ok {
			t.Fatal("a newcomer took a slot while a request was waiting")
		}
		time.Sleep(5 * time.Millisecond)
	}
	b.releaseN(1)
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("the waiting request: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the waiting request wasn't served")
	}
	b.releaseN(4)
	if _, _, ok := b.acquireN(1); !ok {
		t.Fatal("nobody waits: a newcomer should get a slot")
	}
}

// M2: a request queues at every server it could use, and is counted in
// each one's queue: a full one isn't joined, and when all are full it
// isn't queued at all.
func TestAudit58QueueCountsEveryServer(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://one/v1","metrics":"off","max_concurrent":1},{"url":"http://two/v1","metrics":"off","max_concurrent":1}]}]}`, a15OK)
	s.scraper = nil
	bs := s.router.Load().exact["m"].Backends
	a, b := bs[0], bs[1]
	for _, x := range []*binding{a, b} {
		if _, _, ok := x.acquireN(1); !ok {
			t.Fatal("slot")
		}
	}
	got := make(chan error, 1)
	go func() {
		_, _, err := waitSlot(t.Context(), map[int]*binding{0: a, 1: b}, time.Now().Add(400*time.Millisecond), 1, nil)
		got <- err
	}()
	a58Until(t, "the waiter isn't counted at both servers", func() bool {
		return a.pool().waiting.Load() == 1 && b.pool().waiting.Load() == 1
	})
	start := time.Now()
	if _, _, err := waitSlot(t.Context(), map[int]*binding{0: b}, time.Now().Add(time.Second), 1, nil); !errors.Is(err, errQueueFull) {
		t.Fatalf("a full queue: %v", err)
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("a full queue was waited on for %v", time.Since(start))
	}
	<-got
	if a.pool().waiting.Load() != 0 || b.pool().waiting.Load() != 0 {
		t.Fatal("a waiter that left is still counted")
	}
}

// M2: a name a key isn't allowed gets the plain unknown-model answer, even
// on a prefix route whose backends' list would say more.
func TestAudit61ForbiddenWildcardConcealed(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"public","backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"private/*","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/models") {
				return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"present"}]}`)), nil
			}
			return a15OK(r)
		})
	s.scraper.discover()
	tok, _, _ := s.keys.AddWith(Key{Name: "limited", Models: []string{"public"}})
	var bodies []string
	for _, m := range []string{"private/present", "private/absent"} {
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"`+m+`","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != 404 {
			t.Fatalf("%s: %d %s", m, w.Code, w.Body.String())
		}
		bodies = append(bodies, strings.ReplaceAll(w.Body.String(), m, "NAME"))
	}
	if bodies[0] != bodies[1] {
		t.Fatalf("forbidden names answered differently:\n%s\n%s", bodies[0], bodies[1])
	}
}

// H1, end to end: while one turn on a conversation runs, a quota key's
// second turn on it is refused (its size can't be known; 409);
// once the first ends alone, the next one is admitted.
func TestAudit63ConcurrentTurnRefused(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var calls atomic.Int64
	s, _ := a15Server(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			i := calls.Add(1)
			if bytes.Contains(body, []byte("slow")) {
				entered <- struct{}{}
				<-release
			}
			return a14Response(r, "application/json", strings.NewReader(fmt.Sprintf(
				`{"id":"resp_%d","object":"response","status":"completed","conversation":{"id":"conv_c"},"output":[],"usage":{"input_tokens":10,"output_tokens":10,"total_tokens":20}}`, i))), nil
		})
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	send := func(input string) int {
		return a14Request(s, quota, "/v1/responses", `{"model":"r","max_output_tokens":10,"conversation":"conv_c","input":"`+input+`"}`).Code
	}
	// The first turn creates it (the request names none).
	if w := a14Request(s, quota, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"start"}`); w.Code != 200 {
		t.Fatalf("start: %d %s", w.Code, w.Body.String())
	}
	done := make(chan int, 1)
	go func() { done <- send("slow") }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the slow turn never reached the backend")
	}
	if c := send("meanwhile"); c != 409 {
		t.Errorf("a second turn while one runs: %d", c)
	}
	close(release)
	if c := <-done; c != 200 {
		t.Fatalf("the slow turn: %d", c)
	}
	if c := send("after"); c != 200 {
		t.Errorf("after the turn ended alone: %d", c)
	}
}

// M1: a 501 for one endpoint (a chat-only server asked for /responses)
// doesn't cool the deployment: its chat requests still go out normally, and
// the 501 fails over to a deployment that has the endpoint.
func TestAudit63NotImplementedNotCooling(t *testing.T) {
	var hits [2]atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off","priority":1}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			i := 0
			if r.URL.Host == "b" {
				i = 1
			}
			hits[i].Add(1)
			if i == 0 && strings.HasSuffix(r.URL.Path, "/responses") {
				return &http.Response{StatusCode: 501, Header: http.Header{"Content-Type": []string{"application/json"}},
					Body: io.NopCloser(strings.NewReader(`{"error":{"message":"not implemented"}}`)), Request: r}, nil
			}
			if strings.HasSuffix(r.URL.Path, "/responses") {
				return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[]}`)), nil
			}
			return a15OK(r)
		})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","max_output_tokens":5,"input":"hi","store":false}`)
	if w.Code != 200 || hits[1].Load() != 1 {
		t.Fatalf("the 501 didn't fail over: %d (b hit %d) %s", w.Code, hits[1].Load(), w.Body.String())
	}
	a := s.router.Load().exact["m"].Backends[0]
	if a.coolingAt(time.Now().UnixNano()) {
		t.Fatal("a 501 cooled the deployment")
	}
	before := hits[0].Load()
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 || hits[0].Load() != before+1 {
		t.Fatalf("chat after the 501: %d (a hit %d)", w.Code, hits[0].Load()-before)
	}
}

// H1: two turns admitted on the same conversation size, then queued behind
// an unrelated request: the first goes out, and the second is checked again
// on what the conversation holds after it (and no longer fits) rather than
// sent on its stale size. The key's quota isn't overspent.
func TestAudit64QueuedTurnRechecked(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var turns atomic.Int64
	s, free := a15Server(t, `{"queue_seconds":10,"models":[{"name":"m","max_prompt_tokens":150,"backends":[{"url":"http://gpu/v1","metrics":"off","context_tokens":200,"max_concurrent":1}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "occupy") {
				entered <- struct{}{}
				<-release
				return a15OK(r)
			}
			turns.Add(1)
			return a14Response(r, "application/json", strings.NewReader(
				`{"id":"resp_t","object":"response","status":"completed","conversation":{"id":"conv_q"},"output":[],"usage":{"input_tokens":101,"output_tokens":80,"total_tokens":181}}`)), nil
		})
	s.scraper = nil
	quota, k, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 400})
	domain := s.router.Load().exact["m"].Backends[0].stateID()
	s.owners.add(domain, "conv_q", k.ID)
	s.owners.setSize(domain, "conv_q", 100)

	go a14Request(s, free, "/v1/chat/completions", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"occupy"}]}`)
	<-entered
	codes := make(chan int, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes <- a14Request(s, quota, "/v1/responses", `{"model":"m","max_output_tokens":80,"conversation":"conv_q","input":"a"}`).Code
		}()
	}
	time.Sleep(300 * time.Millisecond) // both admitted, waiting for the slot
	close(release)
	wg.Wait()
	close(codes)
	got := map[int]int{}
	for c := range codes {
		got[c]++
	}
	if got[200] != 1 || got[400] != 1 || turns.Load() != 1 {
		t.Fatalf("codes %v, turns sent %d", got, turns.Load())
	}
	if h := s.holds.get(k.ID); h != 0 {
		t.Fatalf("holds left: %d", h)
	}
}

// M1: a continuation's prompt_tokens (stored history included) don't teach
// the estimate a ratio: a later request without history isn't refused.
func TestAudit64ContinuationNotLearned(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":8000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(
				`{"id":"resp_n","object":"response","status":"completed","output":[],"usage":{"input_tokens":6500,"output_tokens":10,"total_tokens":6510}}`)), nil
		})
	s.scraper = nil
	tok, k, _ := s.keys.AddWith(Key{Name: "f"})
	domain := s.router.Load().exact["m"].Backends[0].stateID()
	s.owners.add(domain, "resp_old", k.ID)
	s.owners.setSize(domain, "resp_old", 6000)
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","max_output_tokens":10,"previous_response_id":"resp_old","input":"`+strings.Repeat("a", 2000)+`"}`)
	if w.Code != 200 {
		t.Fatalf("continuation: %d %s", w.Code, w.Body.String())
	}
	w = a14Request(s, tok, "/v1/responses", `{"model":"m","max_output_tokens":10,"store":false,"input":"`+strings.Repeat("a", 6000)+`"}`)
	if w.Code != 200 {
		t.Fatalf("an independent request after it: %d %s", w.Code, w.Body.String())
	}
}

// M2: a fallback whose work can't be counted (no output cap) doesn't keep a
// capped primary from serving a quota key; with no usable option left the
// request is refused as before.
func TestAudit66UncappedFallbackSkipped(t *testing.T) {
	var hits atomic.Int64
	ok := func(r *http.Request) (*http.Response, error) { hits.Add(1); return a15OK(r) }
	s, _ := a15Server(t, `{"models":[{"name":"primary","max_output_tokens":10,"fallbacks":["backup"],"backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"backup","backends":[{"url":"http://gpu2/v1","metrics":"off"}]}]}`, ok)
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	if w := a14Request(s, quota, "/v1/chat/completions", `{"model":"primary","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 || hits.Load() != 1 {
		t.Fatalf("capped primary, uncapped fallback: %d (sent %d) %s", w.Code, hits.Load(), w.Body.String())
	}
	if w := a14Request(s, quota, "/v1/chat/completions", `{"model":"backup","messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 || !strings.Contains(w.Body.String(), "max_tokens_required") {
		t.Fatalf("no usable option: %d %s", w.Code, w.Body.String())
	}

	// Images: a fallback without request_tokens doesn't block one with it.
	s2, _ := a15Server(t, `{"models":[{"name":"img","request_tokens":100,"fallbacks":["img2"],"backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"img2","backends":[{"url":"http://gpu2/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"aGk="}]}`)), nil
		})
	s2.scraper = nil
	q2, _, _ := s2.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	if w := a14Request(s2, q2, "/v1/images/generations", `{"model":"img","prompt":"a cat"}`); w.Code != 200 {
		t.Fatalf("metered primary, unmetered fallback: %d %s", w.Code, w.Body.String())
	}
}

// M3: a binary answer's headers don't end a cooling backend's probe: its
// first bytes do. A probe whose body never comes leaves it cooling.
func TestAudit68BinaryProbeNeedsBytes(t *testing.T) {
	var mode atomic.Int64 // 0: headers, then nothing; 1: bytes
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			if mode.Load() == 0 {
				pr, pw := io.Pipe()
				go func() { <-r.Context().Done(); pw.CloseWithError(r.Context().Err()) }()
				return a14Response(r, "audio/mpeg", pr), nil
			}
			return a14Response(r, "audio/mpeg", strings.NewReader("ID3audio")), nil
		})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	b.markFailed("test", time.Hour)
	b.nextProbe.Store(0)

	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequest("POST", "/v1/audio/speech", strings.NewReader(`{"model":"m","input":"hi","voice":"v"}`)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", "application/json")
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { recover() }() // a transfer cut off aborts the handler (http.ErrAbortHandler)
		s.routes().ServeHTTP(httptest.NewRecorder(), r)
	}()
	time.Sleep(150 * time.Millisecond)
	if !b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("headers alone ended the cooldown")
	}
	cancel()
	<-done
	if !b.coolingAt(time.Now().UnixNano()) || b.probing.Load() {
		t.Fatalf("after the client left: cooling %v probing %v", b.coolingAt(time.Now().UnixNano()), b.probing.Load())
	}

	mode.Store(1)
	b.nextProbe.Store(0)
	if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hi","voice":"v"}`); w.Code != 200 || w.Body.String() != "ID3audio" {
		t.Fatalf("a probe with bytes: %d %q", w.Code, w.Body.String())
	}
	if b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("the probe's bytes didn't end the cooldown")
	}
}

// H1: planning over many fallback routes, each merging a default into a
// large request object, doesn't keep a merged copy per route; what each
// route's request names in stored state is still read through its params.
func TestAudit69PlanningKeepsNoBodies(t *testing.T) {
	const n = 40
	var models []string
	var fallbacks []string
	for i := 1; i < n; i++ {
		fallbacks = append(fallbacks, fmt.Sprintf(`"m%d"`, i))
	}
	for i := range n {
		fb := ""
		if i == 0 {
			fb = `"fallbacks":[` + strings.Join(fallbacks, ",") + `],`
		}
		models = append(models, fmt.Sprintf(`{"name":"m%d",%s"max_output_tokens":10,"defaults":{"extra_body":{"configured":true}},"backends":[{"url":"http://gpu%d/v1","metrics":"off"}]}`, i, fb, i))
	}
	entered, release := make(chan struct{}, 1), make(chan struct{})
	s, _ := a15Server(t, `{"max_buffered_mb":16,"models":[`+strings.Join(models, ",")+`]}`,
		func(r *http.Request) (*http.Response, error) {
			entered <- struct{}{}
			<-release
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[]}`)), nil
		})
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000000})
	big := strings.Repeat("x", 1<<20)
	body := `{"model":"m0","store":false,"input":"hi","extra_body":{"blob":"` + big + `"}}`
	runtime.GC()
	var before, during runtime.MemStats
	runtime.ReadMemStats(&before)
	done := make(chan int, 1)
	go func() { done <- a14Request(s, quota, "/v1/responses", body).Code }()
	<-entered
	runtime.GC()
	runtime.ReadMemStats(&during)
	close(release)
	if c := <-done; c != 200 {
		t.Fatalf("status %d", c)
	}
	grew := int64(during.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("held while running: %d KB", grew>>10)
	if grew > 12<<20 {
		t.Fatalf("a 1 MiB request over %d routes held %d MB while it ran", n, grew>>20)
	}

	// The projection: a route default naming a conversation is seen.
	c := &proxyCall{endpoint: "/responses", req: map[string]json.RawMessage{"input": json.RawMessage(`[{"type":"item_reference","id":"msg_1"}]`)}}
	p := c.stateProjFor(&Route{Defaults: map[string]json.RawMessage{"conversation": json.RawMessage(`"conv_d"`)}, Overrides: map[string]json.RawMessage{"previous_response_id": json.RawMessage(`"resp_o"`)}})
	if p.conv != "conv_d" || p.prev != "resp_o" || len(p.items) != 1 || p.items[0] != "msg_1" {
		t.Fatalf("projection: %+v", p)
	}
}

// H2: a backend disabled while a request waits for it isn't sent that
// request; the status page says when it is drained.
func TestAudit76DispatchFence(t *testing.T) {
	cfg := `{"queue_seconds":20,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1,"metrics":"off"}]}]}`
	var srv *Server
	w, calls := queued(t, cfg, func(s *Server) {
		srv = s // a drain, published as the admin API does
		s.storeConfig(a14Cfg(t, `{"queue_seconds":20,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1,"metrics":"off","disabled":true}]}]}`))
	})
	if w.Code != 503 || !strings.Contains(w.Body.String(), "backend_draining") || calls != 1 {
		t.Fatalf("disabled while waiting: %d calls=%d %s", w.Code, calls, w.Body.String())
	}
	if st := srv.backendStatuses(); len(st) != 1 || !st[0].Drained {
		t.Fatalf("status: %+v", st)
	}
	// Removed from the route (a new snapshot without it): the same.
	w, calls = queued(t, cfg, func(s *Server) {
		s.storeConfig(a14Cfg(t, `{"queue_seconds":20,"models":[{"name":"m","backends":[{"url":"http://gpu3/v1","metrics":"off"}]}]}`))
	})
	if w.Code != 503 || calls != 1 {
		t.Fatalf("removed while waiting: %d calls=%d %s", w.Code, calls, w.Body.String())
	}
}

// M2: round-robin among equals turns over the enabled entries only.
func TestAudit76RoundRobinSkipsDisabled(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off"},{"url":"http://c/v1","metrics":"off"}]}]}`, a15OK)
	rt := s.router.Load()
	r := rt.exact["m"]
	r.Backends[1].disabled = true
	first := map[string]int{}
	for range 300 {
		first[rt.order(r)[0].URL]++
	}
	if first["http://a/v1"] != 150 || first["http://c/v1"] != 150 {
		t.Fatalf("first choices: %v", first)
	}
}

// M3: requests that planned while a recovering backend was idle don't all
// land on it: past its ramp they go to another backend with room.
func TestAudit81RampRecheckedAtSlot(t *testing.T) {
	old := slowStart
	slowStart = time.Hour // the ramp stays at 1
	t.Cleanup(func() { slowStart = old })
	const n = 16
	var cur, peak atomic.Int64
	var arrived sync.WaitGroup
	arrived.Add(n)
	release := make(chan struct{})
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu-a/v1","priority":1,"max_concurrent":16,"metrics":"off"},{"url":"http://gpu-b/v1","priority":2,"max_concurrent":16,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "gpu-a" {
			v := cur.Add(1)
			defer cur.Add(-1)
			for p := peak.Load(); v > p && !peak.CompareAndSwap(p, v); p = peak.Load() {
			}
		}
		arrived.Done()
		<-release
		return a15OK(r)
	})
	s.scraper = nil
	s.router.Load().exact["m"].Backends[0].recoveredAt.Store(time.Now().UnixNano())
	var done sync.WaitGroup
	codes := make(chan int, n)
	for range n {
		done.Add(1)
		go func() {
			defer done.Done()
			codes <- a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`).Code
		}()
	}
	arrived.Wait()
	close(release)
	done.Wait()
	close(codes)
	for c := range codes {
		if c != 200 {
			t.Fatalf("status %d", c)
		}
	}
	if peak.Load() > 1 {
		t.Fatalf("the recovering backend took %d at once (ramp 1)", peak.Load())
	}
	// Its only use stays: a model with just the recovering backend serves.
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu-a/v1","max_concurrent":4,"metrics":"off"}]}]}`, a15OK)
	s2.scraper = nil
	s2.router.Load().exact["m"].Backends[0].recoveredAt.Store(time.Now().UnixNano())
	var wg sync.WaitGroup
	var bad atomic.Int64
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if a14Request(s2, tok2, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`).Code != 200 {
				bad.Add(1)
			}
		}()
	}
	wg.Wait()
	if bad.Load() != 0 {
		t.Fatalf("%d refused on a model's only backend", bad.Load())
	}
}

// M4 and L1: the editor keeps the fallback order; sign-in is bounded.
func TestAudit81EditorFallbackOrder(t *testing.T) {
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	login := src[bytes.Index(src, []byte(`fetch("/admin/session", { method: "POST"`)):]
	if line := login[:bytes.IndexByte(login, '\n')]; !bytes.Contains(line, []byte("AbortSignal.timeout(")) {
		t.Fatalf("sign-in fetch has no timeout: %s", line)
	}
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	script := a57JS(t, src, "function orderedFallbacks(") + `
process.stdout.write(JSON.stringify([
  orderedFallbacks(["cloud-b", "cloud-a"], ["cloud-a", "cloud-b", "new"]),
  orderedFallbacks(["cloud-b", "cloud-a"], ["cloud-a"]),
  orderedFallbacks(undefined, ["x", "y"]),
]));`
	out, err := exec.Command(node, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	var got [][]string
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if !slices.Equal(got[0], []string{"cloud-b", "cloud-a", "new"}) || !slices.Equal(got[1], []string{"cloud-a"}) || !slices.Equal(got[2], []string{"x", "y"}) {
		t.Fatalf("%v", got)
	}
}

// H1: a ticket queued at a fresh pool can move into a 429 wait (parked)
// and back: the parked set is made whichever way a ticket first arrives.
func TestAudit87QueuedToBusy(t *testing.T) {
	var p pool
	counts := func(step string, waiting, parked int64) {
		t.Helper()
		if p.waiting.Load() != waiting || p.parkedN.Load() != parked {
			t.Fatalf("%s: waiting %d parked %d", step, p.waiting.Load(), p.parkedN.Load())
		}
	}
	if !p.hold(1, 0, false) {
		t.Fatal("queue")
	}
	counts("queued", 1, 0)
	if !p.hold(1, 0, true) {
		t.Fatal("to busy")
	}
	counts("parked", 1, 1)
	if !p.hold(1, 0, false) || !p.mayTake(1) {
		t.Fatal("back to the queue")
	}
	counts("queued again", 1, 0)
	p.dequeue(1)
	counts("left", 0, 0)
}

// H1, through a request: queued for a full server, then the server says 429
// (the waiter parks, no panic), then it frees up and the waiter is served.
func TestAudit87QueuedRequestGoesBusy(t *testing.T) {
	s, tok := a15Server(t, `{"queue_seconds":30,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1,"metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	if _, units, ok := b.acquireN(1); !ok || units != 1 {
		t.Fatal("holding the slot")
	}
	p := b.pool()
	done := make(chan int, 1)
	go func() {
		done <- a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`).Code
	}()
	wait := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("%s: waiting %d parked %d", what, p.waiting.Load(), p.parkedN.Load())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	wait("queued", func() bool { return p.waiting.Load() == 1 && p.parkedN.Load() == 0 })
	b.busyUntil.Store(time.Now().Add(3 * time.Second).UnixNano())
	wait("parked", func() bool { return p.parkedN.Load() == 1 })
	b.busyUntil.Store(0)
	b.releaseN(1)
	select {
	case c := <-done:
		if c != 200 {
			t.Fatalf("the waiter: %d", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the waiter never finished")
	}
	if p.waiting.Load() != 0 || p.parkedN.Load() != 0 {
		t.Fatalf("after: waiting %d parked %d", p.waiting.Load(), p.parkedN.Load())
	}
}

// M3: a drained snapshot's cleanup that a reload overtakes retires against
// the router current when it runs, not one loaded before the reload.
func TestAudit88DrainRetireCurrent(t *testing.T) {
	cfgFor := func(models ...string) *Config {
		var ms []string
		for _, m := range models {
			ms = append(ms, `{"name":"`+m+`","backends":[{"url":"http://gpu/v1","metrics":"off"}]}`)
		}
		cfg, err := parseConfig([]byte(`{"models":[` + strings.Join(ms, ",") + `]}`))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	s, _ := a15Server(t, `{"models":[{"name":"a","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	_, done := s.useRouter() // a request on snapshot A
	s.storeConfig(cfgFor("a", "b"))
	beforeDrainRetire = func() {
		beforeDrainRetire = nil
		s.storeConfig(cfgFor("a", "b", "c")) // a reload lands in the cleanup
		s.obs.observe("c", &Record{Status: 200})
	}
	t.Cleanup(func() { beforeDrainRetire = nil })
	done()
	s.obs.mu.Lock()
	n := s.obs.responses[codeKey{"c", "200"}]
	s.obs.mu.Unlock()
	if n != 1 {
		t.Fatalf("c's responses after the cleanup: %d, want 1", n)
	}
}

// M3: a refused credential on a provider that won't list models recovers
// through auth_probe with no client request; without the setting, or when
// the probe is refused (or a refusal comes during it), it doesn't.
func TestAudit95AuthProbe(t *testing.T) {
	old := authProbeEvery
	authProbeEvery = 0
	t.Cleanup(func() { authProbeEvery = old })
	for _, c := range []struct {
		name   string
		probe  bool
		answer int  // the probe's answer
		late   bool // a refusal arrives while the probe runs
		ready  bool
	}{
		{"probe accepted", true, 200, false, true},
		{"probe refused", true, 401, false, false},
		{"refused during the probe", true, 200, true, false},
		{"no auth_probe", false, 200, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var b *binding
			var probes atomic.Int64
			cfg := `{"models":[{"name":"m","backends":[{"url":"http://cloud/v1","model":"up","api_key":"sk-provider-0123456789","metrics":"off"` + map[bool]string{true: `,"auth_probe":true`}[c.probe] + `}]}]}`
			s, _ := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/v1/models" {
					resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"listing is not allowed"}}`))
					resp.StatusCode = 403
					return resp, nil
				}
				probes.Add(1)
				if !c.probe {
					t.Errorf("a probe without auth_probe: %s", r.URL.Path)
				}
				var req struct {
					Model     string `json:"model"`
					MaxTokens int    `json:"max_tokens"`
				}
				json.NewDecoder(r.Body).Decode(&req)
				if req.Model != "up" || req.MaxTokens != 1 {
					t.Errorf("probe asked for %+v", req)
				}
				if c.late {
					b.noteAnswer(401, "", time.Second, b.epoch.Load())
				}
				resp, _ := a15OK(r)
				resp.StatusCode = c.answer
				return resp, nil
			})
			b = s.router.Load().exact["m"].Backends[0]
			e := &engineState{}
			e.healthy.Store(1)
			b.eng.Store(e)
			b.modelListed.Store(true)
			ready := func() bool {
				w := httptest.NewRecorder()
				s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
				return w.Code == 200
			}
			b.noteAnswer(401, "", time.Second, b.epoch.Load())
			for round := 0; round < 3; round++ {
				b.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano())
				b.missingCheck.Store(0)
				s.scraper.recheckMissing(true)
				deadline := time.Now().Add(time.Second)
				for c.probe && probes.Load() <= int64(round-1) && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
				}
			}
			time.Sleep(50 * time.Millisecond) // the last probe's answer
			b.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano())
			if got := ready(); got != c.ready {
				t.Fatalf("ready %v, want %v (%d probes)", got, c.ready, probes.Load())
			}
			if c.probe && probes.Load() == 0 {
				t.Fatal("no probe was sent")
			}
		})
	}
}

// M3 + M4: an auth probe takes a slot of the server without waiting (a
// full server isn't probed), isn't sent for a backend out of service, and
// only a whole chat answer clears the refusal.
func TestAudit98AuthProbeAdmittedAndChecked(t *testing.T) {
	var answer atomic.Value
	var probes atomic.Int64
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://cloud/v1","model":"up","api_key":"sk-provider-0123456789","metrics":"off","auth_probe":true,"max_concurrent":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		probes.Add(1)
		return a14Response(r, "application/json", strings.NewReader(answer.Load().(string))), nil
	})
	r := s.router.Load().exact["m"]
	b := r.Backends[0]
	a := attempt{route: r, backend: b}
	refuse := func() {
		b.noteAnswer(401, "", time.Second, b.epoch.Load())
		time.Sleep(time.Millisecond) // the probe is sent after the refusal
	}
	answer.Store(`{"choices":[{"index":0,"message":{"role":"assistant","content":"p"},"finish_reason":"length"}]}`)
	refuse()
	if !b.tryAcquire() {
		t.Fatal("no slot")
	}
	s.scraper.authProbe(a)
	if probes.Load() != 0 {
		t.Fatal("a probe was sent to a full server")
	}
	b.release()
	for _, bad := range []string{`{}`, `<html>ok</html>`, `{"error":{"message":"no"},"choices":[]}`, `{"choices":[{"index":0`, ``} {
		answer.Store(bad)
		s.scraper.authProbe(a)
		if !b.authFailed.Load() {
			t.Fatalf("a 200 %q cleared the refusal", bad)
		}
	}
	if b.inflight.Load() != 0 {
		t.Fatalf("%d slots still held", b.inflight.Load())
	}
	answer.Store(`{"choices":[{"index":0,"message":{"role":"assistant","content":"p"},"finish_reason":"length"}]}`)
	s.scraper.authProbe(a)
	if b.authFailed.Load() {
		t.Fatal("a chat answer didn't clear the refusal")
	}
	// Out of service: not probed.
	refuse()
	probes.Store(0)
	s.scraper.authProbe(attempt{route: r, backend: &binding{Backend: b.Backend, Model: "elsewhere"}})
	if probes.Load() != 0 {
		t.Fatal("a backend no longer in the config was probed")
	}
}

// A slot given back goes to the oldest waiting request at once, and each
// one served wakes the next: the queue doesn't wait for its poll. With the
// poll made an hour long, only the wake-ups can move it.
func TestAudit106QueueHandoffWakes(t *testing.T) {
	old := slotPoll
	slotPoll = time.Hour
	t.Cleanup(func() { slotPoll = old })
	release := make(chan struct{})
	var first sync.Once
	s, tok := a15Server(t, `{"queue_seconds":30,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		held := false
		first.Do(func() { held = true })
		if held {
			<-release // the first request keeps the only slot until told
		}
		return a15OK(r)
	})
	s.scraper = nil
	chat := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	done := make(chan int, 6)
	go func() { done <- a14Request(s, tok, "/v1/chat/completions", chat).Code }()
	waitFor(t, func() bool { return s.router.Load().exact["m"].Backends[0].pool().inflight.Load() == 1 })
	for range 5 {
		go func() { done <- a14Request(s, tok, "/v1/chat/completions", chat).Code }()
	}
	waitFor(t, func() bool { return s.router.Load().exact["m"].Backends[0].pool().waiting.Load() == 5 })
	start := time.Now()
	close(release)
	for i := range 6 {
		select {
		case code := <-done:
			if code != 200 {
				t.Fatalf("request %d: %d", i, code)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of 6 served: the queue waited for its poll instead of being woken", i)
		}
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("5 queued requests took %s to be served one slot at a time", d)
	}
}

// A state reference the model's overrides remove isn't sent, so the request
// isn't stateful: it isn't refused on a model served by several deployments.
func TestAudit113StatefulAfterOverride(t *testing.T) {
	body := `{"model":"m","previous_response_id":"resp_x","input":"hi"}`
	for _, c := range []struct {
		params string
		ok     bool
	}{
		{`"overrides":{"previous_response_id":null},`, true},
		{``, false},
	} {
		var calls atomic.Int32
		s, tok := respServer(t, `{"models":[{"name":"m",`+c.params+`"backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off"}]}]}`, &calls)
		s.scraper = nil
		w := a14Request(s, tok, "/v1/responses", body)
		stateful := w.Code == 400 && strings.Contains(w.Body.String(), "deployments")
		if c.ok && (stateful || calls.Load() == 0) {
			t.Fatalf("%q: %d (%d sent) %s", c.params, w.Code, calls.Load(), w.Body.String())
		}
		if !c.ok && (!stateful || calls.Load() != 0) {
			t.Fatalf("%q: %d (%d sent) %s", c.params, w.Code, calls.Load(), w.Body.String())
		}
	}
}

// H1: the dashboard's backend test says an answer isn't a model list,
// rather than "0 models".
func TestAudit116ProbeSaysNotAList(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"models":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	s := &Server{cfgPath: path, client: &http.Client{Transport: a14Transport(func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{}`)), nil
	})}}
	s.cfg.Store(&Config{AdminKey: "admin-secret"})
	r := httptest.NewRequest("POST", "/admin/backends/probe", strings.NewReader(`{"url":"http://gpu/v1"}`))
	w := httptest.NewRecorder()
	s.handleProbe(w, r)
	if !strings.Contains(w.Body.String(), "isn't a model list (no model list)") {
		t.Fatalf("%s", w.Body)
	}
}

// M3: a min_tokens every request would be refused for is refused when the
// config loads, not on each request.
func TestAudit117MinTokensAtLoad(t *testing.T) {
	model := func(extra string) string {
		return `{"models":[{"name":"m"` + extra + `,"backends":[{"url":"http://gpu/v1"}]}]}`
	}
	for cfg, refused := range map[string]string{
		model(`,"overrides":{"min_tokens":"bad"}`):                                                     "min_tokens",
		model(`,"overrides":{"min_tokens":-1}`):                                                        "min_tokens",
		model(`,"defaults":{"min_tokens":1.5}`):                                                        "min_tokens",
		model(`,"max_output_tokens":64,"overrides":{"min_tokens":128}`):                                "(64) (max_output_tokens 64, the ceiling)",
		model(`,"max_output_tokens":64,"defaults":{"min_tokens":128}`):                                 "(64) (max_output_tokens 64, the ceiling)",
		model(`,"overrides":{"min_tokens":128,"max_tokens":64}`):                                       "(64) (the max_tokens override)",
		model(`,"defaults":{"min_tokens":128},"overrides":{"max_output_tokens":64}`):                   "(64) (the max_output_tokens override)",
		model(`,"max_output_tokens":64,"overrides":{"min_tokens":32}`):                                 "",
		model(`,"defaults":{"min_tokens":128,"max_tokens":64}`):                                        "(64) (the max_tokens default)",
		model(`,"max_output_tokens":64,"defaults":{"min_tokens":128},"overrides":{"min_tokens":null}`): "",
	} {
		_, err := loadConfigData("", []byte(cfg))
		switch {
		case refused == "" && err != nil:
			t.Errorf("%s: refused: %v", cfg, err)
		case refused != "" && (err == nil || !strings.Contains(err.Error(), refused)):
			t.Errorf("%s: %v, want %q", cfg, err, refused)
		}
	}
	// A config that loads serves a minimal request.
	s, tok := a15Server(t, model(`,"max_output_tokens":64,"overrides":{"min_tokens":32}`), a15OK)
	s.scraper = nil
	defer closeStores(s)
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// M1: defaults and overrides are checked as each endpoint's requests read
// them (llama.cpp's n_predict and n_cmpl translated first): a config that
// loads serves a minimal request on every generating endpoint, and one whose
// every request would be refused doesn't load.
func TestAudit119NativePolicyAtLoad(t *testing.T) {
	model := func(extra string) string {
		return `{"models":[{"name":"m"` + extra + `,"backends":[{"url":"http://gpu/v1"}]}]}`
	}
	for cfg, refused := range map[string]string{
		model(`,"max_output_tokens":256,"overrides":{"min_tokens":128,"n_predict":64}`): "(64) (the n_predict override)",
		model(`,"overrides":{"n_cmpl":3,"best_of":2}`):                                  "`best_of` must be at least `n`",
		model(`,"defaults":{"n_cmpl":3},"overrides":{"best_of":2}`):                     "`best_of` must be at least `n`",
		model(`,"max_output_tokens":64,"overrides":{"min_tokens":128}`):                 "(64) (max_output_tokens 64, the ceiling)",
		model(`,"overrides":{"min_tokens":128,"max_tokens":64}`):                        "(64) (the max_tokens override)",
		// A default cap below min_tokens fails the minimal request: refused.
		// These load: caps at or above the floor, or none.
		model(`,"defaults":{"min_tokens":128,"n_predict":64}`):                           "(64) (the n_predict default)",
		model(`,"defaults":{"n_predict":64},"overrides":{"min_tokens":32}`):              "",
		model(`,"defaults":{"n_cmpl":2},"overrides":{"best_of":3}`):                      "",
		model(`,"overrides":{"min_tokens":128,"n_predict":null}`):                        "",
		model(`,"max_output_tokens":256,"overrides":{"min_tokens":128,"n_predict":200}`): "",
	} {
		_, err := loadConfigData("", []byte(cfg))
		switch {
		case refused == "" && err != nil:
			t.Errorf("%s: refused: %v", cfg, err)
			continue
		case refused != "" && (err == nil || !strings.Contains(err.Error(), refused)):
			t.Errorf("%s: %v, want %q", cfg, err, refused)
			continue
		case refused != "":
			continue
		}
		// Parity: what loads serves a minimal request on each generating
		// endpoint (no 400 the client couldn't avoid).
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) { return a119OK(r) })
		s.scraper = nil
		for path, body := range map[string]string{
			"/v1/chat/completions": `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			"/v1/completions":      `{"model":"m","prompt":"hi"}`,
		} {
			if w := a14Request(s, tok, path, body); w.Code == 400 {
				t.Errorf("%s: %s refused: %s", cfg, path, w.Body)
			}
		}
		closeStores(s)
	}
}

// H1: deployments known to lack the model go after every other candidate,
// fallbacks included, so they can't use up the attempts before a working
// fallback; they stay as a last resort. An earlier build tried them first.
func TestAudit123MissingPrimariesGoLast(t *testing.T) {
	for _, c := range []struct {
		name, extra, primaries string
		missing                []string // primary hosts marked unlisted
		backupFails, keyNoFB   bool
		want                   []string
		code                   int
	}{
		{"default attempts", ``, `{"url":"http://p1/v1","model":"removed","max_concurrent":4,"check_model":true},{"url":"http://p2/v1","model":"removed","max_concurrent":4,"check_model":true},{"url":"http://p3/v1","model":"removed","max_concurrent":4,"check_model":true}`,
			[]string{"p1", "p2", "p3"}, false, false, []string{"backup"}, 200},
		{"one attempt", `"max_attempts":1,`, `{"url":"http://p1/v1","model":"removed","max_concurrent":4,"check_model":true}`,
			[]string{"p1"}, false, false, []string{"backup"}, 200},
		{"healthy primary first", ``, `{"url":"http://p1/v1","model":"removed","max_concurrent":4,"check_model":true},{"url":"http://p2/v1","model":"working","max_concurrent":4,"check_model":true}`,
			[]string{"p1"}, false, false, []string{"p2"}, 200},
		{"stale listing is the last resort", ``, `{"url":"http://p1/v1","model":"removed","max_concurrent":4,"check_model":true}`,
			[]string{"p1"}, true, false, []string{"backup", "p1"}, 200},
		{"fallback not allowed", ``, `{"url":"http://p1/v1","model":"removed","max_concurrent":4,"check_model":true}`,
			[]string{"p1"}, false, true, []string{"p1"}, 404},
	} {
		t.Run(c.name, func(t *testing.T) {
			var calls a123Calls
			cfg := `{` + a123Limits + c.extra + `"models":[{"name":"m","fallbacks":["backup"],"backends":[` + c.primaries + `]},{"name":"backup","backends":[{"url":"http://backup/v1","model":"working","max_concurrent":4}]}]}`
			s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
				calls.add(r.URL.Host)
				switch {
				case r.URL.Host == "backup" && c.backupFails:
					return a123Status(r, 503, `{"error":{"message":"overloaded"}}`)
				case slices.Contains(c.missing, r.URL.Host) && !c.backupFails:
					return a123Status(r, 404, a123NotFound)
				}
				return a15OK(r)
			})
			s.scraper = nil
			defer closeStores(s)
			if c.keyNoFB {
				k := s.keys.Lookup(tok)
				if _, err := s.keys.Update(k.ID, func(k *Key) error { k.Models = []string{"m"}; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			var primary *binding
			for _, route := range s.router.Load().routes {
				for _, b := range route.Backends {
					e := &engineState{}
					e.healthy.Store(1)
					b.eng.Store(e)
					if route.Name == "m" && slices.Contains(c.missing, strings.TrimSuffix(strings.TrimPrefix(b.URL, "http://"), "/v1")) {
						b.modelUnlisted.Store(true)
						if !b.modelOut() {
							t.Fatal("fixture: not missing")
						}
						primary = b
					}
				}
			}
			w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`)
			if got := calls.get(); w.Code != c.code || !slices.Equal(got, c.want) {
				t.Fatalf("status %d calls %v, want %d %v: %s", w.Code, got, c.code, c.want, w.Body)
			}
			if c.backupFails && primary.modelOut() {
				t.Fatal("a success on the listed-missing deployment didn't clear it")
			}
		})
	}
}

// M4: a 403 with an explicit entitlement code (the router's credential may
// not use that model) fails over and sets the deployment aside; other 403s
// are relayed as before.
func TestAudit123EntitlementForbiddenFailsOver(t *testing.T) {
	two := `{` + a123Limits + `"models":[{"name":"m","backends":[{"url":"http://a/v1","max_concurrent":4},{"url":"http://b/v1","max_concurrent":4,"priority":1}]}]}`
	one := `{` + a123Limits + `"models":[{"name":"m","backends":[{"url":"http://a/v1","max_concurrent":4}]}]}`
	for _, c := range []struct {
		name, cfg, body string
		code            int
		want            []string
		cooled          bool
	}{
		{"entitlement", two, `{"error":{"message":"project is not authorized for this model","type":"permission_error","code":"model_access_denied"}}`, 200, []string{"a", "b"}, true},
		{"top-level code", two, `{"message":"no access","code":"model_not_allowed"}`, 200, []string{"a", "b"}, true},
		{"other 403", two, `{"error":{"message":"refused","type":"permission_error","code":"content_policy_violation"}}`, 403, []string{"a"}, false},
		{"last attempt", one, `{"error":{"message":"no","code":"model_access_denied"}}`, 403, []string{"a"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var calls a123Calls
			s, tok := a15Server(t, c.cfg, func(r *http.Request) (*http.Response, error) {
				calls.add(r.URL.Host)
				if r.URL.Host == "a" {
					return a123Status(r, 403, c.body)
				}
				return a15OK(r)
			})
			s.scraper = nil
			defer closeStores(s)
			a := s.router.Load().exact["m"].Backends[0]
			w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`)
			if got := calls.get(); w.Code != c.code || !slices.Equal(got, c.want) {
				t.Fatalf("status %d calls %v, want %d %v: %s", w.Code, got, c.code, c.want, w.Body)
			}
			if c.code == 403 && !strings.Contains(w.Body.String(), strings.Split(strings.Split(c.body, `"code":"`)[1], `"`)[0]) {
				t.Fatalf("403 not relayed as sent: %s", w.Body)
			}
			if cooled := a.coolingAt(time.Now().UnixNano()); cooled != c.cooled {
				t.Fatalf("cooling %t, want %t", cooled, c.cooled)
			}
		})
	}
	for body, want := range map[string]bool{
		`{"error":{"code":"model_access_denied"}}`:     true,
		`{"error":{"code":"model_permission_denied"}}`: true,
		`{"code":"model_not_allowed"}`:                 true,
		`{"error":{"message":"model_access_denied"}}`:  false,
		`{"error":{"code":"insufficient_quota"}}`:      false,
		`{"error":"model_access_denied"}`:              false,
		`not json`:                                     false,
	} {
		if entitlementDenied([]byte(body)) != want {
			t.Errorf("entitlementDenied(%s) != %t", body, want)
		}
	}
}

// a123Calls records the hosts a transport was called for.
type a123Calls struct {
	mu    sync.Mutex
	hosts []string
}

func (c *a123Calls) add(h string) { c.mu.Lock(); c.hosts = append(c.hosts, h); c.mu.Unlock() }

func (c *a123Calls) get() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.hosts)
}

func a123Status(r *http.Request, code int, body string) (*http.Response, error) {
	resp := a14Response(r, "application/json", strings.NewReader(body))
	resp.StatusCode = code
	return resp, nil
}

const a123NotFound = `{"error":{"message":"model removed not found","code":"model_not_found"}}`

// H1: a model-missing flag changing while a request is planned neither drops
// nor duplicates a candidate (an earlier build read it twice: once per partition).
func TestAudit124PlanUnderChangingFlags(t *testing.T) {
	for _, c := range []struct {
		name, cfg string
		want      int
	}{
		{"one deployment", `{"models":[{"name":"m","backends":[{"url":"http://one/v1","model":"m"}]}]}`, 1},
		{"with a fallback", `{"models":[{"name":"m","fallbacks":["fb"],"backends":[{"url":"http://one/v1","model":"m"}]},{"name":"fb","backends":[{"url":"http://two/v1","model":"fb"}]}]}`, 2},
	} {
		rt := buildRouter(a14Cfg(t, c.cfg), nil)
		r := rt.exact["m"]
		b := r.Backends[0]
		b.modelUnlisted.Store(true)
		if !b.modelOut() {
			t.Fatal("fixture: the flag doesn't mark it missing")
		}
		var stop atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			for !stop.Load() {
				b.modelUnlisted.Store(true)
				runtime.Gosched()
				b.modelUnlisted.Store(false)
				runtime.Gosched()
			}
		}()
		bad := 0
		for range 20000 {
			p := planAttempts(rt, r, "m", &Key{}, nil, nil)
			seen := map[*binding]bool{}
			for _, a := range p {
				seen[a.backend] = true
			}
			if len(p) != c.want || len(seen) != c.want {
				bad++
			}
		}
		stop.Store(true)
		<-done
		if bad > 0 {
			t.Errorf("%s: %d of 20000 plans lost or repeated a candidate", c.name, bad)
		}
	}
}

// ROUTE-003 (a): a primary the request can't be prepared for (its ceiling 4
// below min_tokens 6) no longer takes its deployment's place: the fallback
// on the same deployment, whose ceiling (12) fits, serves the request.
func TestA132SharedDeploymentFallback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		backupURL string
		backupMax int
		denied    bool
		status    int
		calls     int
	}{
		{"shared deployment", "http://shared.invalid/v1", 12, false, 200, 1},
		{"distinct deployment", "http://other.invalid/v1", 12, false, 200, 1},
		{"fallback not allowed for the key", "http://shared.invalid/v1", 12, true, 400, 0},
		{"no route can take it", "http://shared.invalid/v1", 5, false, 400, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := "{" + a123Limits + `"models":[{"name":"m","max_output_tokens":4,"fallbacks":["backup"],"backends":[{"url":"http://shared.invalid/v1","model":"engine-model","max_concurrent":4}]},` +
				`{"name":"backup","max_output_tokens":` + jsonNum(tc.backupMax) + `,"backends":[{"url":"` + tc.backupURL + `","model":"engine-model","max_concurrent":4}]}]}`
			calls := &a132Calls{}
			s, token := a14Server(t, raw, calls.transport)
			if tc.denied {
				var err error
				if token, _, err = s.keys.AddWith(Key{Name: "primary-only", Models: []string{"m"}}); err != nil {
					t.Fatal(err)
				}
			}
			w := a14Request(s, token, "/v1/chat/completions", a132MinTokens)
			if w.Code != tc.status || calls.generations() != tc.calls {
				t.Fatalf("status %d, generation posts %d (want %d, %d): %s", w.Code, calls.generations(), tc.status, tc.calls, w.Body)
			}
			if tc.status == 200 {
				if mt, _ := calls.bodies[0]["max_tokens"].(float64); mt > 12 || mt < 6 {
					t.Fatalf("sent max_tokens %v, want the fallback's cap (6..12): %v", calls.bodies[0]["max_tokens"], calls.bodies[0])
				}
			} else if !strings.Contains(w.Body.String(), "min_tokens") {
				t.Fatalf("want the preparation error (min_tokens above the ceiling), got %s", w.Body)
			}
		})
	}
}

// ROUTE-003 (b): with a quota key, an uncapped primary (refused for it:
// max_tokens_required) no longer takes the place of a capped fallback on
// the same deployment.
func TestA132SharedDeploymentQuota(t *testing.T) {
	for _, tc := range []struct {
		name, origin string
		fallbackCap  bool
		status       int
		calls        int
	}{
		{"shared", "http://shared.invalid/v1", true, 200, 1},
		{"distinct", "http://fallback.invalid/v1", true, 200, 1},
		{"neither capped", "http://shared.invalid/v1", false, 400, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cap := ""
			if tc.fallbackCap {
				cap = `"max_output_tokens":12,`
			}
			raw := "{" + a123Limits + `"models":[{"name":"m","fallbacks":["backup"],"backends":[{"url":"http://shared.invalid/v1","model":"physical","max_concurrent":4}]},` +
				`{"name":"backup",` + cap + `"backends":[{"url":` + jsonString(tc.origin) + `,"model":"physical","max_concurrent":4}]}]}`
			calls := &a132Calls{}
			s, _ := a14Server(t, raw, calls.transport)
			token, _, err := s.keys.AddWith(Key{Name: "metered", DailyTokens: 1000})
			if err != nil {
				t.Fatal(err)
			}
			w := a14Request(s, token, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"synthetic prompt"}]}`)
			if w.Code != tc.status || calls.generations() != tc.calls {
				t.Fatalf("status %d, generation posts %d (want %d, %d): %s", w.Code, calls.generations(), tc.status, tc.calls, w.Body)
			}
			if tc.status == 400 && !strings.Contains(w.Body.String(), "max_tokens_required") {
				t.Fatalf("want max_tokens_required: %s", w.Body)
			}
		})
	}
}

// ROUTE-001: equally ranked leaders take equal turns, whatever the lower
// tiers, the order they're listed in, or a disabled entry.
func TestFix0774TieRotation(t *testing.T) {
	for _, tc := range []struct {
		prios    []int64
		disabled int // index, or -1
		want     []int
	}{
		{[]int64{0, 0, 1, 1}, -1, []int{50, 50, 0, 0}},
		{[]int64{1, 0, 1, 0}, -1, []int{0, 50, 0, 50}},
		{[]int64{0, 1, 1, 1, 0}, -1, []int{50, 0, 0, 0, 50}},
		{[]int64{0, 0, 0, 1}, 1, []int{50, 0, 50, 0}},
	} {
		rt := &Router{}
		r := &Route{}
		for i, p := range tc.prios {
			r.Backends = append(r.Backends, &binding{Backend: &Backend{}, priority: p, disabled: i == tc.disabled})
		}
		wins := make([]int, len(tc.prios))
		for range 100 {
			first := rt.order(r)[0]
			for i, b := range r.Backends {
				if b == first {
					wins[i]++
				}
			}
		}
		if fmt.Sprint(wins) != fmt.Sprint(tc.want) {
			t.Errorf("priorities %v (disabled %d): winners %v, want %v", tc.prios, tc.disabled, wins, tc.want)
		}
	}
}
