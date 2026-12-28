package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"llmodelrouter/internal/prom"
	"llmodelrouter/internal/rawjson"
	"log"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const vllmSample = `# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="qwopus"} 3.0
vllm:num_requests_waiting{engine="0",model_name="qwopus"} 2.0
vllm:kv_cache_usage_perc{engine="0",model_name="qwopus"} 0.42
vllm:prompt_tokens_total{engine="0",model_name="qwopus"} 1000.0
vllm:generation_tokens_total{engine="0",model_name="qwopus"} 500.0
vllm:request_success_total{engine="0",finished_reason="stop",model_name="qwopus"} 9.0
vllm:request_success_total{engine="0",finished_reason="length",model_name="qwopus"} 1.0
vllm:time_to_first_token_seconds_bucket{engine="0",le="0.1",model_name="qwopus"} 2.0
vllm:time_to_first_token_seconds_bucket{engine="0",le="0.5",model_name="qwopus"} 8.0
vllm:time_to_first_token_seconds_bucket{engine="0",le="+Inf",model_name="qwopus"} 10.0
vllm:time_to_first_token_seconds_count{engine="0",model_name="qwopus"} 10.0
weird_label{a="x\"y,z}",b="2"} 7 1712345678
`

const llamaSample = `# HELP llamacpp:prompt_tokens_total Number of prompt tokens processed.
# TYPE llamacpp:prompt_tokens_total counter
llamacpp:prompt_tokens_total 4096
llamacpp:tokens_predicted_total 2048
llamacpp:prompt_tokens_seconds 900.5
llamacpp:predicted_tokens_seconds 41.2
llamacpp:requests_processing 1
llamacpp:requests_deferred 4
`

// parseProm is prom.Parse without the error, for tests.
func parseProm(data []byte) []prom.Sample {
	ss, _ := prom.Parse(data)
	return ss
}

func TestComputeRatesAndReset(t *testing.T) {
	st := &engineState{kind: "vllm"}
	t0 := time.Now()
	st.compute(prom.Index(parseProm([]byte(vllmSample))), t0)
	if st.snap.GenTPS != nil {
		t.Fatal("first scrape has no rate yet")
	}
	next := strings.NewReplacer("1000.0", "1400.0", "} 500.0", "} 700.0").Replace(vllmSample)
	st.compute(prom.Index(parseProm([]byte(next))), t0.Add(2*time.Second))
	if st.snap.PromptTPS == nil || *st.snap.PromptTPS != 200 || *st.snap.GenTPS != 100 {
		t.Fatalf("rates: %v %v", st.snap.PromptTPS, st.snap.GenTPS)
	}
	// Engine restart: counters drop. No negative rate.
	reset := strings.NewReplacer("1000.0", "10.0", "} 500.0", "} 5.0").Replace(vllmSample)
	st.compute(prom.Index(parseProm([]byte(reset))), t0.Add(4*time.Second))
	if st.snap.GenTPS != nil {
		t.Fatalf("rate after reset should be skipped, got %v", *st.snap.GenTPS)
	}
	if *st.snap.Waiting != 2 || *st.snap.KVCache != 0.42 {
		t.Fatalf("gauges %+v", st.snap)
	}
}

func startMockEngine(t *testing.T, engine string) (*mockBackend, *httptest.Server) {
	t.Helper()
	mb := newMockBackend([]string{"up-model"}, 0, engine)
	srv := httptest.NewServer(mb.handler())
	t.Cleanup(srv.Close)
	return mb, srv
}

func TestScrapeVLLMAndLlamaCpp(t *testing.T) {
	_, v := startMockEngine(t, "vllm")
	_, l := startMockEngine(t, "llamacpp")
	e := newTestEnv(t, []ModelConfig{
		{Name: "big", Backends: []BackendConfig{{URL: v.URL + "/v1", Model: "up-model"}}},
		{Name: "small", Backends: []BackendConfig{{URL: l.URL + "/v1", Model: "up-model"}}},
	})
	for i := 0; i < 3; i++ {
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"big","messages":[{"role":"user","content":"a b c"}]}`)
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"big","max_tokens":2,"messages":[{"role":"user","content":"one two three four"}]}`)
	}
	e.s.scraper.tick(true)

	_, body := e.do(t, "GET", "/admin/metrics", adminKey, "")
	var res struct {
		Servers []struct {
			URL      string         `json:"url"`
			Routes   []string       `json:"routes"`
			Snapshot EngineSnapshot `json:"snapshot"`
			History  []HistPoint    `json:"history"`
		} `json:"servers"`
	}
	if err := json.Unmarshal([]byte(body), &res); err != nil || len(res.Servers) != 2 {
		t.Fatalf("metrics: %v %s", err, body)
	}
	byEngine := map[string]EngineSnapshot{}
	for _, s := range res.Servers {
		byEngine[s.Snapshot.Engine] = s.Snapshot
		if len(s.History) != 1 {
			t.Fatalf("expected one history point, got %d", len(s.History))
		}
	}
	vs, ls := byEngine["vllm"], byEngine["llamacpp"]
	if vs.Health != "up" || vs.GenTotal == nil || *vs.GenTotal == 0 || vs.KVCache == nil {
		t.Fatalf("vllm snapshot: %+v", vs)
	}
	if vs.Finished["length"] != 3 || vs.Finished["stop"] != 3 {
		t.Fatalf("finish reasons (max_tokens truncation should count as length): %v", vs.Finished)
	}
	if ls.Health != "up" || ls.Waiting == nil || ls.SlotTPS == nil || *ls.SlotTPS != 42.25 {
		t.Fatalf("llama.cpp snapshot: %+v", ls)
	}
	_, status := e.do(t, "GET", "/admin/status", adminKey, "")
	if !strings.Contains(status, `"engine":"vllm"`) || !strings.Contains(status, `"health":"up"`) {
		t.Fatalf("status should carry engine health: %s", status)
	}
}

func TestHealthCheckSkipsDeadBackend(t *testing.T) {
	_, live := startMockEngine(t, "vllm")
	dead := deadURL(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: dead + "/v1", Model: "up-model"}, {URL: live.URL + "/v1", Model: "up-model"},
	}}})
	e.s.scraper.tick(true)
	var deadB *Backend
	for _, b := range e.s.router.Load().routes[0].Backends {
		if strings.HasPrefix(b.URL, dead) {
			deadB = b.Backend
		}
	}
	if !deadB.eng.Load().isDown() {
		t.Fatal("dead backend should be marked down by the scrape")
	}
	for i := range 5 {
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
			t.Fatalf("request %d: %d %s", i, resp.StatusCode, body)
		}
	}
	if n := deadB.requests.Load(); n != 0 {
		t.Fatalf("routing should skip a backend the health check marked down; it got %d attempts", n)
	}
}

func TestQueueAwareBalancing(t *testing.T) {
	busy, bs := startMockEngine(t, "vllm")
	_, idle := startMockEngine(t, "vllm")
	busy.mu.Lock()
	busy.extraWaiting = 25 // traffic that isn't going through the router
	busy.mu.Unlock()
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: bs.URL + "/v1", Model: "up-model"}, {URL: idle.URL + "/v1", Model: "up-model"},
	}}})
	e.s.scraper.tick(true)
	for range 6 {
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
	}
	for _, b := range e.s.router.Load().routes[0].Backends {
		if strings.HasPrefix(b.URL, bs.URL) && b.requests.Load() != 0 {
			t.Fatalf("backend with a long engine queue got %d requests", b.requests.Load())
		}
	}
}

func TestNoMetricsFallsBackToModelsCheck(t *testing.T) {
	up := mockUpstream(t) // engine "none": no /metrics
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	e.s.scraper.tick(true)
	b := e.s.router.Load().routes[0].Backends[0]
	snap, _, _, _ := b.eng.Load().snapshot()
	if snap.Engine != "none" || snap.Health != "up" {
		t.Fatalf("expected engine none + healthy via /models: %+v", snap)
	}
	// metrics: off never touches /metrics but still health-checks.
	e2 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: deadURL(t) + "/v1", Metrics: "off"}}}})
	e2.s.scraper.tick(true)
	if s2, _, mode, _ := e2.s.router.Load().routes[0].Backends[0].eng.Load().snapshot(); s2.Health != "down" || mode != "off" {
		t.Fatalf("metrics off backend: %+v mode=%s", s2, mode)
	}
}

func TestMetricsConfigValidation(t *testing.T) {
	if _, err := parseConfig([]byte(`{"models":[{"name":"a","backends":[{"url":"http://x/v1","metrics":"sometimes"}]}]}`)); err == nil {
		t.Fatal("invalid metrics mode accepted")
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"a","backends":[{"url":"http://x/v1","metrics_url":"nope"}]}]}`)); err == nil {
		t.Fatal("invalid metrics_url accepted")
	}
	if got := defaultMetricsURL("http://h:8000/v1/"); got != "http://h:8000/metrics" {
		t.Fatalf("default metrics url %s", got)
	}
}

func TestRequestIDAndReady(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "up-model")) // a model the server lists (check_model)
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("X-Request-Id", "client-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.Header.Get("X-Request-Id") != "client-123" || lastRecord(t, e).ID != "client-123" {
		t.Fatal("client request id should be echoed and recorded")
	}
	resp, _ = e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if id := resp.Header.Get("X-Request-Id"); !strings.HasPrefix(id, "req-") {
		t.Fatalf("generated id: %q", id)
	}
	// Not ready until a health check has passed (unknown isn't ready).
	if resp, _ := e.do(t, "GET", "/ready", "", ""); resp.StatusCode != 503 {
		t.Fatalf("before any health check: %d", resp.StatusCode)
	}
	e.s.scraper.tick(true)
	if resp, body := e.do(t, "GET", "/ready", "", ""); resp.StatusCode != 200 || !strings.Contains(body, `"models_ready":1`) {
		t.Fatalf("ready: %d %s", resp.StatusCode, body)
	}
	e.s.scraper.markDown(e.s.router.Load().routes[0].Backends[0].eng.Load(), time.Now(), "connection refused")
	if resp, _ := e.do(t, "GET", "/ready", "", ""); resp.StatusCode != 503 {
		t.Fatalf("no usable backend should be 503, got %d", resp.StatusCode)
	}
}

func TestOutageRetentionAtRuntime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outages.jsonl")
	l := openOutageLog(path)
	l.list = append(l.list, Outage{Backend: "old", Start: time.Now().Add(-30 * 24 * time.Hour), End: time.Now().Add(-29 * 24 * time.Hour)})
	l.add(Outage{Backend: "new", Start: time.Now().Add(-time.Minute), End: time.Now()})
	l.flush()
	if len(l.forBackend("old")) != 0 || len(openOutageLog(path).forBackend("new")) != 1 {
		t.Fatal("expired outages should be dropped when adding")
	}
}

func TestDiscoveryEmptyListReplacesStale(t *testing.T) {
	var ids atomic.Value
	ids.Store(`[{"id":"old"}]`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":`+ids.Load().(string)+`}`)
	}))
	t.Cleanup(srv.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "p/*", Backends: []BackendConfig{{URL: srv.URL + "/v1", Metrics: "off"}}}})
	e.s.scraper.discover()
	if got := e.s.disc.get(e.s.router.Load().wildNamed("p/*")); len(got) != 1 {
		t.Fatalf("discovered %v", got)
	}
	ids.Store(`[]`)
	e.s.scraper.discover()
	if got := e.s.disc.get(e.s.router.Load().wildNamed("p/*")); len(got) != 0 {
		t.Fatalf("an empty answer must clear the list, got %v", got)
	}
}

// H6: rotating a backend key moves health checks to the new key.
func TestHealthCheckUsesRotatedKey(t *testing.T) {
	var seen atomic.Value
	seen.Store("")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			seen.Store(r.Header.Get("Authorization"))
		}
		io.WriteString(w, `{"data":[]}`)
	}))
	t.Cleanup(srv.Close)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"`+srv.URL+`/v1","api_key":"old-key-123456","metrics":"off"}]}]}`)
	e.s.scraper.tick(true)
	if seen.Load() != "Bearer old-key-123456" {
		t.Fatalf("first check: %q", seen.Load())
	}
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"`+srv.URL+`/v1","api_key":"new-key-123456","metrics":"off"}]}]}`)
	e.s.scraper.tick(true)
	if seen.Load() != "Bearer new-key-123456" {
		t.Fatalf("after rotation the check must use the new key: %q", seen.Load())
	}
}

// H6: a metrics_url on another host doesn't get the API key.
func TestMetricsKeyStaysOnAPIHost(t *testing.T) {
	st := &engineState{metricsURL: "http://metrics.example:9100/metrics", apiURL: "http://api.example:8000/v1", apiCred: cred{key: "k"}}
	if st.metricsKey().key != "" {
		t.Fatal("credential sent to a different host")
	}
	st.metricsURL = "http://api.example:8000/metrics"
	if st.metricsKey().key != "k" {
		t.Fatal("same host should get the key")
	}
}

// H4: an https API key is never sent to an http metrics URL.
func TestMetricsKeyNoSchemeDowngrade(t *testing.T) {
	st := &engineState{metricsURL: "http://same.example/metrics", apiURL: "https://same.example/v1", apiCred: cred{key: "k"}}
	if st.metricsKey().key != "" {
		t.Fatal("https key sent over http")
	}
	st.metricsURL = "https://SAME.example:443/metrics"
	if st.metricsKey().key != "k" {
		t.Fatal("same origin (default port, case) should get the key")
	}
}

// H8: one backend, one health policy.
func TestConflictingMetricsRejected(t *testing.T) {
	_, err := parseConfig([]byte(`{"admin_key":"x","models":[
		{"name":"a","backends":[{"url":"http://h:8000/v1","model":"m"}]},
		{"name":"b","backends":[{"url":"http://h:8000/v1","model":"m","metrics_url":"http://h:9000/metrics"}]}]}`))
	if err == nil || !strings.Contains(err.Error(), "metrics") {
		t.Fatalf("got %v", err)
	}
	if _, err := parseConfig([]byte(`{"admin_key":"x","models":[
		{"name":"a","backends":[{"url":"http://h:8000/v1","model":"m","metrics":"auto"}]},
		{"name":"b","backends":[{"url":"http://h:8000/v1","model":"m"}]}]}`)); err != nil {
		t.Fatalf("auto and unset are the same: %v", err)
	}
}

// M4: a down verdict from timeouts doesn't end quiet in-flight work until it
// has lasted softDownGrace; past the grace it does.
func TestSoftDownGrace(t *testing.T) {
	fastDownWatch(t)
	og := softDownGrace
	t.Cleanup(func() { softDownGrace = og })
	run := func(grace time.Duration) (int, string, time.Duration) {
		softDownGrace = grace
		slow := slowAnswer(t, 1200*time.Millisecond)
		other := mockUpstream(t)
		e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: slow.URL + "/v1", Metrics: "off"}, {URL: other.URL + "/v1", Model: "up-model", Priority: 1}}}})
		e.s.scraper.tick(true)
		st := backendByURL(t, e, "m", slow.URL).eng.Load()
		go func() {
			time.Sleep(100 * time.Millisecond)
			e.s.scraper.markDown(st, time.Now(), "timeout")
			e.s.scraper.markDown(st, time.Now(), "timeout")
		}()
		t0 := time.Now()
		resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
		return resp.StatusCode, body, time.Since(t0)
	}
	if code, body, _ := run(5 * time.Second); code != 200 || !strings.Contains(body, `"slow"`) {
		t.Fatalf("within the grace the slow answer should finish: %d %s", code, body)
	}
	if code, body, d := run(300 * time.Millisecond); code != 200 || strings.Contains(body, `"slow"`) || d > time.Second {
		t.Fatalf("past the grace the quiet request should fail over: %d %s after %s", code, body, d)
	}
}

// M6: /metrics exposes the router's own counters with bounded labels.
func TestPrometheusMetrics(t *testing.T) {
	up, _ := slowUpstream(t, 200*time.Millisecond)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[
		{"name":"m","backends":[{"url":"`+up.URL+`/v1","max_concurrent":1,"metrics":"off"}]},
		{"name":"p/*","backends":[{"url":"`+up.URL+`/v1","metrics":"off"}]}]}`)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`) }()
	}
	wg.Wait()
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"p/secret-looking-name"}`)
	if resp, _ := e.do(t, "GET", "/metrics", "", ""); resp.StatusCode != 401 {
		t.Fatalf("/metrics needs admin auth: %d", resp.StatusCode)
	}
	resp, body := e.do(t, "GET", "/metrics", adminKey, "")
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
		t.Fatalf("%d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	for _, want := range []string{
		`llmodelrouter_requests_total{model="m",backend="` + up.URL + `/v1",status="2xx"} 2`,
		`llmodelrouter_requests_total{model="p/*",`,
		`llmodelrouter_queue_seconds_count{endpoint="/chat/completions"} 1`,
		`llmodelrouter_request_seconds_bucket{model="m",le="+Inf"} 2`,
		`llmodelrouter_backend_up{backend="` + up.URL + `/v1",deployment="`, // no check has passed: unknown, exported as 0
		`llmodelrouter_inflight_requests 0`,
		"# TYPE llmodelrouter_tokens_total counter",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
	// No check has passed yet (unknown), or /models answered 404, which counts
	// as reachable (up).
	if !strings.Contains(body, `",state="unknown"} 1`) && !strings.Contains(body, `",state="up"} 1`) {
		t.Errorf("no backend_health state in:\n%s", body)
	}
	if strings.Contains(body, "secret-looking-name") || strings.Contains(body, "alice") || strings.Contains(body, e.token) {
		t.Fatal("labels must only hold configured names")
	}
	if r := lastRecordWhere(t, e, func(r Record) bool { return r.QueueMs > 0 }); r.QueueMs < 50 {
		t.Fatalf("the queued request should record its wait: %+v", r)
	}
}

// M8: a prefix route only claims models its backends list.
func TestGetModelOnPrefixRouteUsesDiscovery(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "p/*", Backends: []BackendConfig{{URL: up.URL + "/v1"}}}})
	e.s.scraper.tick(true)
	if resp, body := e.do(t, "GET", "/v1/models/p/up-model", e.token, ""); resp.StatusCode != 200 {
		t.Fatalf("a discovered model exists: %d %s", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "GET", "/v1/models/p/made-up", e.token, ""); resp.StatusCode != 404 {
		t.Fatalf("an unlisted model should not exist: %d", resp.StatusCode)
	}
}

// slowAnswer answers a non-streamed chat request after d (quiet until then).
func slowAnswer(t *testing.T, d time.Duration) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Write([]byte(`{"object":"list","data":[]}`))
			return
		}
		select {
		case <-time.After(d):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":"slow"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// M5: TTFT is the first generated content, not the first event; content in a
// choice that starts after another finished still counts.
func TestTTFTIsFirstContent(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		send := func(s string) { fmt.Fprintf(w, "data: %s\n\n", s); fl.Flush() }
		send(`{"choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`)
		time.Sleep(300 * time.Millisecond)
		send(`{"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":"stop"}]}`)
		send(`{"choices":[{"index":1,"delta":{"content":"b"},"finish_reason":null}]}`)
		send(`{"choices":[{"index":1,"delta":{},"finish_reason":"stop"}]}`)
		send("[DONE]")
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true,"n":2}`)
	r := lastRecord(t, e)
	if r.TTFTMs < 250 || r.FirstByteMs > 200 {
		t.Fatalf("ttft %d ms (want ≥ 300), first byte %d ms (want ~0)", r.TTFTMs, r.FirstByteMs)
	}
	if r.Error != "" {
		t.Fatalf("complete stream recorded an error: %s", r.Error)
	}
}

// M1: discovery that finishes after a reload doesn't publish the old
// backends' lists.
func TestDiscoveryDropsStaleResults(t *testing.T) {
	release := make(chan struct{})
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"data":[{"id":"old-model"}]}`))
	}))
	t.Cleanup(old.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	fresh := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "local/*", Backends: []BackendConfig{{URL: old.URL + "/v1", Metrics: "off"}}}})
	done := make(chan struct{})
	go func() { e.s.scraper.discover(); close(done) }()
	time.Sleep(50 * time.Millisecond)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"local/*","backends":[{"url":"`+fresh.URL+`/v1","metrics":"off"}]}]}`)
	close(release)
	<-done
	if ids := e.s.disc.get(e.s.router.Load().wildNamed("local/*")); len(ids) != 0 {
		t.Fatalf("stale discovery published %v for the new config", ids)
	}
	e.s.scraper.discover()
	if ids := e.s.disc.get(e.s.router.Load().wildNamed("local/*")); len(ids) != 1 || ids[0] != "up-model" {
		t.Fatalf("discovery for the new config: %v", ids)
	}
}

// M2: non-finite samples are dropped, and an answer that can't be encoded is
// a 500, not an empty 200.
func TestNonFiniteMetrics(t *testing.T) {
	ss := parseProm([]byte("vllm:num_requests_waiting +Inf\nvllm:num_requests_running NaN\nvllm:num_requests_running 2\nh_bucket{le=\"+Inf\"} 3\n"))
	if len(ss) != 2 {
		t.Fatalf("want the finite samples only (2), got %+v", ss)
	}
	w := httptest.NewRecorder()
	writeJSON(w, http.StatusOK, map[string]any{"x": math.Inf(1)})
	if w.Code != http.StatusInternalServerError || w.Body.Len() == 0 {
		t.Fatalf("unencodable answer: %d %q", w.Code, w.Body.String())
	}
}

// M4: a deployment whose check passed is up; distinct keys on one URL get
// their own series.
func TestPrometheusHealthPerDeployment(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{
		{URL: up.URL + "/v1", APIKey: "key-a-0123456", Metrics: "off"}, {URL: up.URL + "/v1", APIKey: "key-b-0123456", Metrics: "off"},
	}}})
	e.s.scraper.tick(true)
	_, body := e.do(t, "GET", "/metrics", adminKey, "")
	if n := strings.Count(body, `state="up"} 1`); n != 2 {
		t.Fatalf("want two deployments up, got %d:\n%s", n, body)
	}
	if strings.Contains(body, "key-a-0123456") || strings.Contains(body, "key-b-0123456") {
		t.Fatal("labels must not carry keys")
	}
}

// H3: a server that answers inference but refuses to list its models is
// reachable, not down.
func TestModelsForbiddenStaysUp(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			http.Error(w, `{"error":{"message":"forbidden"}}`, http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.s.scraper.tick(true) // attaches the health state
	st := backendByURL(t, e, "m", up.URL).eng.Load()
	for range 3 {
		st.mu.Lock()
		st.lastModelsCheck = time.Time{}
		st.mu.Unlock()
		e.s.scraper.tick(true)
	}
	if st.isDown() {
		t.Fatal("a 403 from /models marked the server down")
	}
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
}

// M6: GET /v1/models/{id} agrees with generation for a route with a pinned
// backend, and a name two prefix routes both discover is listed once.
func TestModelLookupConsistent(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "local/*", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}, {URL: up.URL + "/v1", Model: "pinned", Metrics: "off"}}},
		{Name: "a/*", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}},
		{Name: "a/b/*", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}},
	})
	e.s.disc.mu.Lock()
	e.s.disc.models = map[string][]string{"local/*": {"listed"}, "a/*": {"b/x"}, "a/b/*": {"x"}}
	e.s.disc.mu.Unlock()
	if resp, body := e.do(t, "GET", "/v1/models/local/unlisted", e.token, ""); resp.StatusCode != 200 {
		t.Fatalf("pinned route alias: %d %s", resp.StatusCode, body)
	}
	_, body := e.do(t, "GET", "/v1/models", e.token, "")
	if n := strings.Count(body, `"a/b/x"`); n != 1 {
		t.Fatalf("a/b/x listed %d times: %s", n, body)
	}
}

// M4: the servers' limits, in-flight and waiting counts are exported.
func TestServerGauges(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", MaxConcurrent: 4, Metrics: "off"}}}})
	_, body := e.do(t, "GET", "/metrics", adminKey, "")
	for _, want := range []string{`llmodelrouter_server_limit{server="` + up.URL + `"} 4`, `llmodelrouter_server_inflight{server="` + up.URL + `"} 0`, `llmodelrouter_server_waiting{`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
}

// M6: a disabled backend's old model list stops counting for its route.
func TestDiscoveryDropsDisabled(t *testing.T) {
	a, _ := listingUpstream(t, "x")
	b, _ := listingUpstream(t, "y")
	e := newTestEnv(t, nil)
	cfg := func(disabled bool) string {
		return fmt.Sprintf(`{"admin_key":"%s","models":[{"name":"local/*","backends":[{"url":"%s/v1","metrics":"off"},{"url":"%s/v1","metrics":"off","disabled":%v}]}]}`, adminKey, a.URL, b.URL, disabled)
	}
	writeConfig(t, e, cfg(false))
	e.s.scraper.discover()
	if got := e.s.disc.get(e.s.router.Load().wildNamed("local/*")); strings.Join(got, ",") != "x,y" {
		t.Fatalf("both enabled: %v", got)
	}
	writeConfig(t, e, cfg(true))
	e.s.scraper.discover()
	if got := e.s.disc.get(e.s.router.Load().wildNamed("local/*")); strings.Join(got, ",") != "x" {
		t.Fatalf("y's backend is disabled: %v", got)
	}
}

// H3: a backend that never listed its models (it may refuse /models) still
// serves names the other backends don't list.
func TestPartialDiscoveryDoesntReject(t *testing.T) {
	a, _ := listingUpstream(t, "x")
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			http.Error(w, "forbidden", 403)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(b.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "local/*", Backends: []BackendConfig{{URL: a.URL + "/v1", Metrics: "off"}, {URL: b.URL + "/v1", Metrics: "off"}}}})
	e.s.scraper.discover()
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local/y"}`); resp.StatusCode != 200 {
		t.Fatalf("local/y: %d %s", resp.StatusCode, body)
	}
}

// Exact status codes and per-attempt outcomes tell a 429 from other 4xx and
// a gateway failure from the answer that followed it.
func TestExactCodesAndAttemptOutcomes(t *testing.T) {
	limited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		io.WriteString(w, `{"error":{"message":"slow down"}}`)
	}))
	t.Cleanup(limited.Close)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	t.Cleanup(bad.Close)
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-Id", "upstream-abc123")
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(good.Close)
	e := newTestEnv(t, []ModelConfig{
		{Name: "l", Backends: []BackendConfig{{URL: limited.URL + "/v1", Metrics: "off"}}},
		{Name: "f", Backends: []BackendConfig{{URL: bad.URL + "/v1", Metrics: "off"}, {URL: good.URL + "/v1", Metrics: "off", Priority: 1}}},
	})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"l"}`)
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"f"}`)
	r := lastRecordWhere(t, e, func(r Record) bool { return r.Model == "f" })
	if r.UpstreamID != "upstream-abc123" || r.HeaderMs <= 0 {
		t.Fatalf("upstream_id %q, header_ms %d", r.UpstreamID, r.HeaderMs)
	}
	body := metricsBody(t, e)
	for _, want := range []string{
		`llmodelrouter_responses_total{model="l",code="429"} 1`,
		`llmodelrouter_attempts_total{model="l",backend="` + limited.URL + `/v1",outcome="rate_limited"} 1`,
		`llmodelrouter_attempts_total{model="f",backend="` + bad.URL + `/v1",outcome="gateway"} 1`,
		`llmodelrouter_attempts_total{model="f",backend="` + good.URL + `/v1",outcome="ok"} 1`,
		`llmodelrouter_usage_uncertain_total{model="f",kind="estimated"} 1`,
		`llmodelrouter_upstream_header_seconds_count{model="f"} 1`,
		`llmodelrouter_storage_dropped_total{store="usage"} 0`,
		`llmodelrouter_log_dropped_total `,
		`llmodelrouter_streams_active 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
}

// A reload that removes a model removes its series.
func TestMetricSeriesRetired(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	two := fmt.Sprintf(`{"admin_key":"%s","models":[{"name":"keep","backends":[{"url":"%s/v1","metrics":"off"}]},{"name":"gone","backends":[{"url":"%s/v1","metrics":"off"}]}]}`, adminKey, up.URL, up.URL)
	writeConfig(t, e, two)
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"gone"}`)
	if !strings.Contains(metricsBody(t, e), `model="gone"`) {
		t.Fatal("no series for gone")
	}
	writeConfig(t, e, fmt.Sprintf(`{"admin_key":"%s","models":[{"name":"keep","backends":[{"url":"%s/v1","metrics":"off"}]}]}`, adminKey, up.URL))
	if strings.Contains(metricsBody(t, e), `model="gone"`) {
		t.Fatal("a removed model's series stayed")
	}
}

// M2: a backend's old discovery list stops deciding routing once stale.
func TestStaleMembershipUnknown(t *testing.T) {
	var d discovery
	b := &Backend{}
	d.members = map[string]map[*Backend]map[string]bool{"r": {b: {"old": true}}}
	d.answered = map[*Backend]time.Time{b: time.Now().Add(-2 * discoverStale)}
	if _, known := d.serves("r", b, "new"); known {
		t.Fatal("a stale list still decides what the backend serves")
	}
	d.answered[b] = time.Now()
	if serves, known := d.serves("r", b, "new"); !known || serves {
		t.Fatal("a fresh list should")
	}
}

// M2: a model with only context_tokens learns its prompt calibration.
func TestA15ContextOnlyLearns(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","context_tokens":100000}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4000,"completion_tokens":1,"total_tokens":4001}}`)), nil
	})
	before := s.promptCal.estimate(soleCalKey(s, "m"), 4000)
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"`+strings.Repeat("z", 4000)+`"}]}`)
	if after := s.promptCal.estimate(soleCalKey(s, "m"), 4000); after <= before {
		t.Fatalf("estimate for 4,000 characters stayed %d (backend said ~4,000 tokens)", after)
	}
}

// H4: when /metrics fails, an API that answers /models with 403 is still up.
func TestA16MetricsOutageKeepsReachable(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics_url":"http://monitor/metrics"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "monitor" {
			return nil, errors.New("metrics unavailable")
		}
		v := a14Response(r, "application/json", strings.NewReader(`{"error":"forbidden"}`))
		v.StatusCode = 403
		return v, nil
	})
	st := s.scraper.attach()[0]
	st.healthy.Store(1)
	s.scraper.scrape(st)
	s.scraper.scrape(st)
	if st.healthy.Load() == 2 {
		t.Fatal("a metrics outage took down a server whose API answers")
	}
	for code, want := range map[int]int{200: apiUp, 401: apiUp, 403: apiUp, 404: apiUp, 429: apiUp, 500: apiDown, 302: apiDown} {
		if got := apiReachable(code, nil, false); got != want { // no key: a 401 says nothing about ours
			t.Errorf("HTTP %d: %d", code, got)
		}
	}
	if apiReachable(503, []byte("Loading model"), false) != apiLoading {
		t.Error("loading not recognised")
	}
}

// H6: a discovered (or probed) model ID containing the backend's key is
// left out.
func TestA16DiscoveryDropsCredential(t *testing.T) {
	secret := "sk-provider-credential-not-for-clients"
	s, tok := a15Server(t, `{"admin_key":"sk-admin-a16-123456","models":[{"name":"local/*","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"`+secret+`"},{"id":"real-model"},{"id":"bad\u0007id"}]}`)), nil
	})
	s.scraper.discover()
	req := httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, req)
	if strings.Contains(w.Body.String(), secret) || !strings.Contains(w.Body.String(), "real-model") || strings.Contains(w.Body.String(), "bad") {
		t.Fatalf("models: %s", w.Body.String())
	}
	if w.Header().Get("X-Request-Id") == "" {
		t.Fatal("model list without X-Request-Id")
	}
	pr := httptest.NewRequest("POST", "/admin/backends/probe", strings.NewReader(`{"url":"http://gpu/v1","api_key":"`+secret+`"}`))
	pr.Header.Set("Authorization", "Bearer sk-admin-a16-123456")
	pw := httptest.NewRecorder()
	s.routes().ServeHTTP(pw, pr)
	if strings.Contains(pw.Body.String(), "credential-not") || !strings.Contains(pw.Body.String(), "left out") {
		t.Fatalf("probe: %s", pw.Body.String())
	}
}

// M7: recording an outage never waits on the disk.
func TestA16OutageWriteNonBlocking(t *testing.T) {
	l := &outageLog{path: filepath.Join(t.TempDir(), "o.jsonl"), jobs: make(chan outageJob), done: make(chan struct{})} // no writer: the disk is "stuck"
	done := make(chan struct{})
	go func() {
		for range 10 {
			l.add(Outage{Backend: "b", Start: time.Now(), End: time.Now()})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("add waited on a stuck writer")
	}
	if l.dropped.Load() != 10 || len(l.forBackend("b")) != 10 {
		t.Fatalf("dropped %d, in memory %d", l.dropped.Load(), len(l.forBackend("b")))
	}
}

// Extra: oversized metrics are an error, not a silently truncated parse.
func TestA16MetricsTooLarge(t *testing.T) {
	big := strings.Repeat("x", maxFetch+10)
	s, _ := a15Server(t, `{"models":[]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/plain", strings.NewReader(big)), nil
	})
	if _, _, _, err := s.scraper.fetch("http://gpu/metrics", cred{}, time.Second); !errors.Is(err, errFetchTooLarge) {
		t.Fatalf("err %v", err)
	}
	if _, err := prom.Parse([]byte("vllm:x " + strings.Repeat("1", 5<<20) + "\n")); err == nil {
		t.Fatal("an unreadable line passed")
	}
}

// H2: two projects behind one URL and key are two deployments: their own
// state, state domain and attempt; checks and discovery send the scope.
func TestA17ScopedIdentity(t *testing.T) {
	c := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"shared-key","project":"p1"},{"url":"http://gpu/v1","api_key":"shared-key","project":"p2"}]}]}`)
	rt := buildRouter(c, nil)
	r := rt.exact["m"]
	key := &Key{}
	if r.Backends[0].Backend == r.Backends[1].Backend {
		t.Fatal("two projects share one Backend")
	}
	if n := len(stateDomains(rt, r, key, "/responses")); n != 2 {
		t.Fatalf("state domains %d", n)
	}
	if n := len(planAttempts(rt, r, "", key, &discovery{}, func(attempt) bool { return true })); n != 2 {
		t.Fatalf("attempts %d", n)
	}
	var seen atomic.Value
	seen.Store("")
	s, _ := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1","api_key":"k-123456","organization":"org-a","project":"p1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		seen.Store(r.Header.Get("OpenAI-Organization") + "/" + r.Header.Get("OpenAI-Project"))
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"x"}]}`)), nil
	})
	s.scraper.discover()
	if got := seen.Load().(string); got != "org-a/p1" {
		t.Fatalf("discovery sent scope %q", got)
	}
}

// H3: metrics keep only what the router reads, and have a line limit.
func TestA17MetricsBounded(t *testing.T) {
	data := []byte(strings.Repeat("a 1\n", 1<<18))
	var samples []prom.Sample
	var err error
	if got := a16Allocs(func() { samples, err = prom.ParseFor(data, engineFamily) }); got > 2*uint64(len(data)) || len(samples) != 0 || err == nil {
		// 262,144 lines: over the limit, and none of them read anyway
		t.Fatalf("allocated %d, %d samples, err %v", got, len(samples), err)
	}
	small := []byte("vllm:num_requests_running 2\nother_metric 5\n")
	if ss, err := prom.ParseFor(small, engineFamily); err != nil || len(ss) != 1 {
		t.Fatalf("%v %v", ss, err)
	}
}

// M5: a discovered ID whose public name would be too long isn't listed.
func TestA17DiscoveryPublicLength(t *testing.T) {
	id := strings.Repeat("a", maxModelName)
	s, tok := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"`+id+`"},{"id":"ok"}]}`)), nil
	})
	s.scraper.discover()
	r := httptest.NewRequest("GET", "/v1/models", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if strings.Contains(w.Body.String(), "local/"+id) || !strings.Contains(w.Body.String(), "local/ok") {
		t.Fatalf("models: %.300s", w.Body.String())
	}
}

// M4: an expired discovery list isn't conclusive.
func TestA17StaleDiscoveryNotConclusive(t *testing.T) {
	b := &Backend{}
	d := &discovery{models: map[string][]string{"local/*": {"old"}},
		members:  map[string]map[*Backend]map[string]bool{"local/*": {b: {"old": true}}},
		answered: map[*Backend]time.Time{b: time.Now().Add(-2 * discoverStale)}}
	if _, known := d.knows(&Route{Name: "local/*", prefix: "local/", wildcard: true, Backends: []*binding{{Backend: b}}}, "new"); known {
		t.Fatal("a stale list still refuses unknown names")
	}
}

// H2 + M1: two projects behind one URL and key get their own health state
// (checked with their own scope) and their own metrics series.
func TestA18ScopedHealthAndMetrics(t *testing.T) {
	s, _ := a15Server(t, `{"admin_key":"sk-admin-a18-123456","models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"shared-key","project":"p1"},{"url":"http://gpu/v1","api_key":"shared-key","project":"p2"}]}]}`, nil)
	s.scraper.attach()
	r := s.router.Load().exact["m"]
	e1, e2 := r.Backends[0].eng.Load(), r.Backends[1].eng.Load()
	if e1 == nil || e1 == e2 {
		t.Fatal("two projects share one health state")
	}
	if e1.apiCred.project != "p1" || e2.apiCred.project != "p2" {
		t.Fatalf("checked with %q and %q", e1.apiCred.project, e2.apiCred.project)
	}
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	seen := map[string]bool{}
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if strings.HasPrefix(line, "llmodelrouter_backend_up{") || strings.HasPrefix(line, "llmodelrouter_backend_health{") {
			series, _, _ := strings.Cut(line, "} ")
			if seen[series] {
				t.Fatalf("duplicate series %s", series)
			}
			seen[series] = true
		}
	}
	if len(seen) != 2+2*8 { // 8 health states (model_unverified; model_missing)
		t.Fatalf("%d series", len(seen))
	}
	if strings.Contains(w.Body.String(), "shared-key") {
		t.Fatal("key in metrics")
	}
}

// L1: discovery's dropped-ID counts are forgotten with their deployment.
func TestA18DiscoveryStatePruned(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, nil)
	s.scraper.noteDropped("gone-deployment", 3)
	s.scraper.attach()
	if len(s.scraper.dropped) != 0 {
		t.Fatalf("kept %v", s.scraper.dropped)
	}
}

// H4: after a reload puts other backends under the same prefix route, the
// old list neither refuses the new backends' models nor is advertised.
func TestA19DiscoveryAfterReload(t *testing.T) {
	var hosts atomic.Value
	hosts.Store("")
	s, tok := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://old/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			id := "new-model"
			if r.URL.Host == "old" {
				id = "old-model"
			}
			return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"`+id+`"}]}`)), nil
		}
		if strings.HasSuffix(r.URL.Path, "/chat/completions") { // not the health checks a reload starts
			hosts.Store(hosts.Load().(string) + r.URL.Host + " ")
		}
		return a15OK(r)
	})
	s.scraper.discover()
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"local/new-model"}`); w.Code != 404 {
		t.Fatalf("before the reload, an unlisted model: %d", w.Code)
	}
	if err := os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"local/*","backends":[{"url":"http://new/v1"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.reload(); err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"local/new-model"}`); w.Code != 200 || hosts.Load() != "new " {
		t.Fatalf("after the reload: %d, sent to %q", w.Code, hosts.Load())
	}
	r := httptest.NewRequest("GET", "/v1/models", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if strings.Contains(w.Body.String(), "old-model") {
		t.Fatalf("still advertised: %s", w.Body.String())
	}
}

// M5: a backend whose /models refuses the router's key (401) is down, not
// "reachable"; without a key (or with a 403) it stays up.
func TestA19HealthCheck401(t *testing.T) {
	for _, c := range []struct {
		key  string
		code int
		down bool
	}{{"sk-wrong-key-123", 401, true}, {"", 401, false}, {"sk-scoped-key-123", 403, false}} {
		keyField := ""
		if c.key != "" {
			keyField = `,"api_key":"` + c.key + `"`
		}
		s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"`+keyField+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"no"}}`))
			resp.StatusCode = c.code
			return resp, nil
		})
		st := s.scraper.attach()[0]
		s.scraper.modelsCheck(st, time.Now())
		if down := st.healthy.Load() == 2; down != c.down {
			t.Errorf("key %q, HTTP %d: down %v, want %v (%s)", c.key, c.code, down, c.down, st.snap.Error)
		}
	}
}

// H1: model lists count against max_inflight and the body budget.
func TestA20ModelListAdmitted(t *testing.T) {
	ids := make([]string, 10000)
	for i := range ids {
		ids[i] = fmt.Sprintf(`{"id":"model-%04d-%s"}`, i, strings.Repeat("x", 80))
	}
	list := `{"data":[` + strings.Join(ids, ",") + `]}`
	s, tok := a15Server(t, `{"max_inflight":1,"max_buffered_mb":1,"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(list)), nil
	})
	s.scraper.discover()
	if w := a20Get(s, tok, "/v1/models"); w.Code != 503 || !strings.Contains(w.Body.String(), "max_buffered_mb") {
		t.Fatalf("a ~2 MB list under a 1 MB budget: %d %.200s", w.Code, w.Body.String())
	}
	if s.adm.buffered.Load() != 0 {
		t.Fatalf("budget not given back: %d", s.adm.buffered.Load())
	}
	s.active.Store(1) // the one place is taken
	if w := a20Get(s, tok, "/v1/models"); w.Code != 503 || !strings.Contains(w.Body.String(), "max_inflight") {
		t.Fatalf("router full: %d %.200s", w.Code, w.Body.String())
	}
	if w := a20Get(s, tok, "/v1/models/local/model-0001"); w.Code != 503 {
		t.Fatalf("router full, one model: %d", w.Code)
	}
	s.active.Store(0)
	small, tok2 := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, nil)
	if w := a20Get(small, tok2, "/v1/models"); w.Code != 200 || !strings.Contains(w.Body.String(), `{"id":"m","object":"model"`) {
		t.Fatalf("list: %d %s", w.Code, w.Body.String())
	}
}

// L1: a test server's cleanup stops its outage writer too.
func TestA20FixtureClosesOutages(t *testing.T) {
	var s *Server
	t.Run("server", func(t *testing.T) {
		s, _ = a15Server(t, `{"models":[]}`, nil)
	})
	select {
	case <-s.outages.done:
	case <-time.After(2 * time.Second):
		t.Fatal("outage writer still running after cleanup")
	}
}

// A backend whose health check is refused (401) shows as auth_failed in the
// status API and in the metrics, and stops once its key works again.
func TestA21HealthAuthFailedVisible(t *testing.T) {
	var code atomic.Int32
	code.Store(401)
	s, _ := a15Server(t, `{"admin_key":"sk-admin-a21-123456","models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"sk-wrong-key-123"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "application/json", strings.NewReader(`{"data":[]}`))
		resp.StatusCode = int(code.Load())
		return resp, nil
	})
	st := s.scraper.attach()[0]
	check := func() {
		st.mu.Lock()
		st.lastModelsCheck = time.Time{}
		st.mu.Unlock()
		s.scraper.modelsCheck(st, time.Now())
	}
	check()
	if bs := s.backendStatuses(); !bs[0].AuthFailed {
		t.Fatalf("status: %+v", bs[0])
	}
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `state="auth_failed"} 1`) {
		t.Fatal("metrics don't say auth_failed")
	}
	code.Store(200)
	for range upAfter {
		check()
	}
	if bs := s.backendStatuses(); bs[0].AuthFailed || bs[0].Health != "up" {
		t.Fatalf("after the key works: %+v", bs[0])
	}
}

// H2: a refused metrics port on another scheme (http://gpu/metrics for
// https://gpu/v1) doesn't take a working API down without asking it.
func TestA22MetricsOtherOrigin(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"https://gpu/v1","metrics_url":"http://gpu/metrics"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme == "http" {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
		}
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"m"}]}`)), nil
	})
	st := s.scraper.attach()[0]
	st.healthy.Store(1)
	s.scraper.scrape(st)
	if st.healthy.Load() == 2 {
		t.Fatalf("down: %s", st.snap.Error)
	}
}

// H4 + M2: telemetry is bounded however it's shaped: series per metric,
// buckets per histogram, and sums that stay finite.
func TestA22MetricsBounded(t *testing.T) {
	var b strings.Builder
	for i := range 25000 {
		fmt.Fprintf(&b, "vllm:time_to_first_token_seconds_bucket{le=\"%d.5\"} %d\n", i, i)
	}
	b.WriteString("vllm:num_requests_waiting{model_name=\"a\"} 1e308\nvllm:num_requests_waiting{model_name=\"b\"} 1e308\n")
	samples, err := prom.ParseFor([]byte(b.String()), nil)
	if err != nil {
		t.Fatal(err)
	}
	m := prom.Index(samples)
	if n := len(m["vllm:time_to_first_token_seconds_bucket"]); n > prom.MaxSamplesPerName {
		t.Fatalf("kept %d series of one metric", n)
	}
	if h := m.Hist("vllm:time_to_first_token_seconds"); len(h) > prom.MaxBuckets {
		t.Fatalf("a histogram of %d buckets", len(h))
	}
	w, _ := m.Sum("vllm:num_requests_waiting")
	if _, err := json.Marshal(EngineSnapshot{Waiting: &w}); err != nil {
		t.Fatalf("snapshot of a summed 2e308: %v", err)
	}
}

// H2: two env names holding the same key are one backend at runtime, so they
// must agree on metrics settings like two literal copies of the key must.
func TestA23ResolvedBackendIdentity(t *testing.T) {
	t.Setenv("LLMODELROUTER_A", "same-key")
	t.Setenv("LLMODELROUTER_B", "same-key")
	raw := `{"models":[
		{"name":"a","backends":[{"url":"http://gpu/v1","model":"m","api_key":"env:LLMODELROUTER_A","metrics_url":"http://gpu:9100/metrics"}]},
		{"name":"b","backends":[{"url":"http://gpu/v1","model":"m","api_key":"env:LLMODELROUTER_B","metrics_url":"http://gpu:9200/metrics"}]}]}` // one model served: one deployment
	c, err := parseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err) // different references: fine as written
	}
	err = resolveSecrets(c)
	if err == nil || !strings.Contains(err.Error(), "same deployment") || strings.Contains(err.Error(), "same-key") {
		t.Fatalf("resolved collision: %v", err)
	}
	t.Setenv("LLMODELROUTER_B", "other-key")
	c, _ = parseConfig([]byte(raw))
	if err := resolveSecrets(c); err != nil {
		t.Fatalf("different keys are different backends: %v", err)
	}
}

// H3: a separate metrics server answering 503 "Loading model" doesn't take a
// working API down without asking it; the API's own origin still does.
func TestA23MetricsLoadingOtherOrigin(t *testing.T) {
	for _, c := range []struct {
		metrics  string
		wantDown bool
	}{{"http://exporter:9100/metrics", false}, {"http://gpu/metrics", true}} {
		s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics_url":"`+c.metrics+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/metrics") {
				resp := a14Response(r, "text/plain", strings.NewReader("Loading model"))
				resp.StatusCode = 503
				return resp, nil
			}
			return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"m"}]}`)), nil
		})
		st := s.scraper.attach()[0]
		st.healthy.Store(1)
		s.scraper.scrape(st)
		if down := st.healthy.Load() == 2; down != c.wantDown {
			t.Errorf("%s: down %v, want %v (%s)", c.metrics, down, c.wantDown, st.snap.Error)
		}
	}
}

// H3: engine metrics that answer don't hide an API refusing the router's key;
// once the key works again the backend comes back (after upAfter checks).
func TestA24MetricsHideAuthFailure(t *testing.T) {
	var refuse atomic.Bool
	refuse.Store(true)
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"sk-rotated"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/metrics") {
			return a14Response(r, "text/plain", strings.NewReader("vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n")), nil
		}
		if refuse.Load() {
			resp := a14Response(r, "application/json", strings.NewReader(`{"error":"bad key"}`))
			resp.StatusCode = 401
			return resp, nil
		}
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"m","max_model_len":8192}]}`)), nil
	})
	st := s.scraper.attach()[0]
	st.healthy.Store(1)
	s.scraper.scrape(st)
	if st.healthy.Load() != 2 || !st.authFailed.Load() {
		t.Fatalf("refused key: healthy %d, auth_failed %v (%s)", st.healthy.Load(), st.authFailed.Load(), st.snap.Error)
	}
	refuse.Store(false)
	for range upAfter + 1 {
		s.scraper.scrape(st)
	}
	if st.healthy.Load() != 1 || st.authFailed.Load() {
		t.Fatalf("key fixed: healthy %d, auth_failed %v (%s)", st.healthy.Load(), st.authFailed.Load(), st.snap.Error)
	}
}

// H4: a backend listing more models than are kept doesn't refuse the ones
// past the cut: they're tried.
func TestA24CutDiscoveryNotAuthoritative(t *testing.T) {
	ids := make([]string, maxDiscovered+1)
	for i := range ids {
		ids[i] = fmt.Sprintf(`{"id":"m%05d"}`, i)
	}
	list := `{"data":[` + strings.Join(ids, ",") + `]}`
	var inferred atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			return a14Response(r, "application/json", strings.NewReader(list)), nil
		}
		inferred.Add(1)
		return a15OK(r)
	})
	s.scraper.discover()
	last := fmt.Sprintf("m%05d", maxDiscovered)
	if _, known := s.disc.knows(s.router.Load().wildNamed("local/*"), last); known {
		t.Fatal("a cut list still decides")
	}
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"local/`+last+`","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || inferred.Load() != 1 {
		t.Fatalf("model past the cut: %d, %d sent (%s)", w.Code, inferred.Load(), w.Body)
	}
}

// M2: model lists count against the key's requests per minute.
func TestA24ModelListCountsRPM(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	tok, _, err := s.keys.AddWith(Key{Name: "rpm1", RPM: 1})
	if err != nil {
		t.Fatal(err)
	}
	if w := a20Get(s, tok, "/v1/models"); w.Code != 200 {
		t.Fatalf("first list: %d", w.Code)
	}
	w := a20Get(s, tok, "/v1/models")
	if w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("second list: %d, Retry-After %q", w.Code, w.Header().Get("Retry-After"))
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 429 {
		t.Fatalf("inference after the lists: %d", w.Code)
	}
}

// M5: the metrics key opens GET /metrics and nothing else; the admin key
// still opens it; it can't equal the admin key.
func TestA24MetricsKey(t *testing.T) {
	s, tok := a15Server(t, `{"admin_key":"`+adminKey+`","metrics_key":"prom-read-only-key","models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	for _, c := range []struct {
		path, key string
		code      int
	}{
		{"/metrics", "prom-read-only-key", 200}, {"/metrics", adminKey, 200}, {"/metrics", "wrong", 401}, {"/metrics", tok, 401},
		{"/admin/config", "prom-read-only-key", 401}, {"/admin/keys", "prom-read-only-key", 401},
	} {
		if w := a20Get(s, c.key, c.path); w.Code != c.code {
			t.Errorf("%s with %q: %d, want %d", c.path, c.key, w.Code, c.code)
		}
	}
	if w := a20Get(s, adminKey, "/admin/config"); w.Code != 200 || strings.Contains(w.Body.String(), "prom-read-only-key") {
		t.Errorf("config view shows the metrics key: %d %s", w.Code, w.Body)
	}
	c, err := parseConfig([]byte(`{"admin_key":"same","metrics_key":"same","models":[]}`))
	if err == nil {
		err = resolveSecrets(c)
	}
	if err == nil {
		t.Fatal("metrics_key equal to admin_key accepted")
	}
}

// M5: with several models listed, the context is the asked model's, or
// unknown, never the biggest.
func TestA30ContextPerModel(t *testing.T) {
	for _, c := range []struct {
		model string
		want  float64
	}{{"small", 8192}, {"", 0}} {
		model := ""
		if c.model != "" {
			model = `,"model":"` + c.model + `"`
		}
		s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"`+model+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/metrics") {
				return a14Response(r, "text/plain", strings.NewReader("vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n")), nil
			}
			return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"small","max_model_len":8192},{"id":"big","max_model_len":131072}]}`)), nil
		})
		st := s.scraper.attach()[0]
		s.scraper.scrape(st)
		st.mu.Lock()
		got := st.ctxLen
		st.mu.Unlock()
		if got != c.want {
			t.Errorf("backend model %q: context %v, want %v", c.model, got, c.want)
		}
	}
}

// M3: a context window that stops being clear is cleared.
func TestA31ContextCleared(t *testing.T) {
	var listing atomic.Value
	listing.Store(`{"data":[{"id":"a","max_model_len":131072}]}`)
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/metrics") {
			return a14Response(r, "text/plain", strings.NewReader("vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n")), nil
		}
		return a14Response(r, "application/json", strings.NewReader(listing.Load().(string))), nil
	})
	st := s.scraper.attach()[0]
	s.scraper.scrape(st)
	listing.Store(`{"data":[{"id":"a","max_model_len":131072},{"id":"b","max_model_len":8192}]}`)
	st.mu.Lock()
	st.lastProps = time.Time{}
	st.mu.Unlock()
	s.scraper.scrape(st)
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.ctxLen != 0 || st.snap.ContextLen != nil {
		t.Fatalf("stale context %v", st.ctxLen)
	}
}

// M7: a deployment a reload removed stays in the metrics while requests
// still use it.
func TestA32DrainingInMetrics(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://old-gpu/v1","metrics":"off","max_concurrent":4}]}]}`, a15OK)
	s.scraper = nil
	rt, done := s.useRouter()
	bd := rt.routes[0].Backends[0]
	_, units, ok := bd.acquireN(1)
	if !ok {
		t.Fatal("no slot")
	}
	s.storeConfig(a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://new-gpu/v1","metrics":"off","max_concurrent":4}]}]}`))
	scrape := func() string {
		w := httptest.NewRecorder()
		s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
	out := scrape()
	if !strings.Contains(out, `llmodelrouter_backend_health{backend="http://old-gpu/v1"`) || !strings.Contains(out, `state="draining"} 1`) {
		t.Fatalf("draining deployment missing from metrics:\n%s", out)
	}
	if !strings.Contains(out, `llmodelrouter_server_inflight{server="http://old-gpu:80"} 1`) {
		t.Fatalf("draining server missing from metrics:\n%s", out)
	}
	bd.releaseN(units)
	done()
	s.router.Load().reg.retire(s.router.Load())
	if out := scrape(); strings.Contains(out, "old-gpu") {
		t.Fatalf("drained deployment still in metrics:\n%s", out)
	}
}

// H5: only the metric families the router reads are parsed; a flood of
// other names under the engine prefix costs neither samples nor memory.
func TestA34MetricsFamiliesOnly(t *testing.T) {
	var b strings.Builder
	for i := range 190000 {
		fmt.Fprintf(&b, "vllm:junk_metric_%d{model_name=\"m\"} 1\n", i)
	}
	b.WriteString("vllm:num_requests_running{model_name=\"m\"} 3\n")
	b.WriteString("vllm:time_to_first_token_seconds_bucket{le=\"0.1\"} 5\n")
	data := []byte(b.String())
	var samples []prom.Sample
	var err error
	got := a16Allocs(func() { samples, err = prom.ParseFor(data, engineFamily) })
	if err != nil || len(samples) != 2 {
		t.Fatalf("%d samples kept, %v", len(samples), err)
	}
	if got > uint64(len(data)) {
		t.Fatalf("%d bytes allocated for a %d-byte answer", got, len(data))
	}
}

// M3: an API that keeps failing behind metrics that answer, on the same
// server, takes the engine down after a few checks (a missing /models
// doesn't; a model still loading is down at once, see TestA35LoadingNotUp).
func TestA34SameOriginAPIFailing(t *testing.T) {
	for name, c := range map[string]struct {
		code int
		body string
		down bool
	}{
		"503":     {503, `{"error":"worker died"}`, true},
		"404":     {404, `not found`, false},
		"loading": {503, `{"error":"Loading model"}`, true}, // not ready either (H2 of the audit)
	} {
		s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/metrics") {
				return a14Response(r, "text/plain", strings.NewReader("vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n")), nil
			}
			resp := a14Response(r, "application/json", strings.NewReader(c.body))
			resp.StatusCode = c.code
			return resp, nil
		})
		st := s.scraper.attach()[0]
		for range 6 {
			s.scraper.scrape(st)
		}
		if down := st.healthy.Load() == 2; down != c.down {
			t.Errorf("%s: down %v, want %v", name, down, c.down)
		}
	}
}

// H5: every metric compute reads is one the parser keeps (the allowlist
// can't fall behind compute).
func TestA34FamiliesCoverCompute(t *testing.T) {
	src, err := os.ReadFile("metrics.go")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`"((?:vllm|llamacpp):[a-z_]+)"`)
	for _, m := range re.FindAllSubmatch(src, -1) {
		name := string(m[1])
		if strings.HasPrefix(name, "vllm:junk") {
			continue
		}
		if !engineFamilies[name] {
			t.Errorf("compute reads %s, which the parser skips", name)
		}
	}
}

// M6: vLLM's own error shape keeps its message (the client needs to know
// its prompt was too long) in OpenAI's shape.
func TestA34VLLMErrorKeepsMessage(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "application/json", strings.NewReader(`{"object":"error","message":"This model's maximum context length is 8192 tokens.","type":"BadRequestError","param":null,"code":400}`))
		resp.StatusCode = http.StatusBadRequest
		return resp, nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	var e struct {
		Error *struct{ Type, Message string } `json:"error"`
	}
	if w.Code != 400 || json.Unmarshal(w.Body.Bytes(), &e) != nil || e.Error == nil || !strings.Contains(e.Error.Message, "maximum context length") || e.Error.Type != "BadRequestError" {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// H2: an API that says its model is still loading isn't healthy because its
// metrics answer.
func TestA35LoadingNotUp(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu:8000/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/metrics") {
			return a14Response(r, "text/plain", strings.NewReader("vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n")), nil
		}
		resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"Loading model","code":503}}`))
		resp.StatusCode = 503
		return resp, nil
	})
	st := s.scraper.attach()[0]
	for range 3 {
		s.scraper.scrape(st)
	}
	if st.healthy.Load() == 1 || !st.apiBad.Load() {
		t.Fatalf("loading model counted as up (healthy %d, apiBad %v)", st.healthy.Load(), st.apiBad.Load())
	}
}

// H4: a sample with an absurd number of labels is skipped, not turned into
// a map of all of them.
func TestA35MetricsLabelBound(t *testing.T) {
	var b strings.Builder
	b.WriteString("vllm:num_requests_running{")
	for i := range 250000 {
		fmt.Fprintf(&b, "l%d=\"v\",", i)
	}
	b.WriteString("model_name=\"m\"} 1\nvllm:num_requests_waiting{model_name=\"m\"} 2\n")
	data := []byte(b.String())
	var samples []prom.Sample
	got := a16Allocs(func() { samples, _ = prom.ParseFor(data, engineFamily) })
	if len(samples) != 1 || samples[0].Name != "vllm:num_requests_waiting" {
		t.Fatalf("kept %d samples", len(samples))
	}
	// The line itself is read whole (lines up to 4 MB are allowed, so the
	// scanner's buffer grows to hold it); what mustn't happen is a map entry
	// per label on top (~19x the answer in the original implementation).
	if got > 4*uint64(len(data)) {
		t.Fatalf("%d bytes allocated for a %d-byte answer", got, len(data))
	}
}

// M5: a model list too long to be an engine's isn't decoded entry by entry.
func TestA37PropsModelListBounded(t *testing.T) {
	var b strings.Builder
	b.WriteString(`{"object":"list","data":[`)
	for i := range 1000000 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString("{}")
	}
	b.WriteString(`]}`)
	st := &engineState{kind: "vllm"}
	body := []byte(b.String())
	got := a16Allocs(func() { (&Scraper{}).props(st, time.Now(), &apiAnswer{code: 200, body: body}) })
	if got > 3*uint64(len(body)) {
		t.Errorf("a %d-byte model list allocated %d", len(body), got)
	}
	st2 := &engineState{kind: "vllm"}
	(&Scraper{}).props(st2, time.Now(), &apiAnswer{code: 200, body: []byte(`{"data":[{"id":"m","max_model_len":4096}]}`)})
	if st2.ctxLen != 4096 {
		t.Errorf("a normal list: context %v", st2.ctxLen)
	}
}

// M4: with ready_routes, /ready needs each listed model usable.
func TestA38ReadyRoutes(t *testing.T) {
	if _, err := loadConfigData(filepath.Join(t.TempDir(), "config.json"), []byte(`{"ready_routes":["nope"],"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`)); err == nil {
		t.Fatal("ready_routes naming no model was accepted")
	}
	for _, bUp := range []bool{false, true} {
		s, _ := a15Server(t, `{"ready_routes":["b"],"models":[{"name":"a","backends":[{"url":"http://a/v1","metrics":"off"}]},{"name":"b","backends":[{"url":"http://b/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "b" && !bUp {
				return nil, errors.New("connection refused")
			}
			return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"id":"x","object":"model"}]}`)), nil
		})
		s.scraper.tick(true)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		want, list := 503, `"not_ready":["b"]`
		if bUp {
			want, list = 200, `"not_ready":[]`
		}
		if w.Code != want || !strings.Contains(w.Body.String(), list) {
			t.Errorf("b up=%v: %d %s", bUp, w.Code, w.Body)
		}
	}
}

// M2: a sole deployment whose model is gone isn't ready, even with no other
// option to fail over to, and is found back once its list has the model.
// (check_model off: this is the 404 path; audit40 tests the list check.)
func TestA39MissingModelNotReady(t *testing.T) {
	var listed atomic.Bool
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"deleted","check_model":false}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" {
			data := `{"object":"list","data":[{"id":"other"}]}`
			if listed.Load() {
				data = `{"object":"list","data":[{"id":"other"},{"id":"deleted"}]}`
			}
			return a14Response(r, "application/json", strings.NewReader(data)), nil
		}
		resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"The model `+"`deleted`"+` does not exist","type":"invalid_request_error","code":"model_not_found"}}`))
		resp.StatusCode = 404
		return resp, nil
	})
	s.scraper.tick(true)
	ready := func() int {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code
	}
	if ready() != 200 {
		t.Fatal("not ready before the request")
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 404 {
		t.Fatalf("request: %d %s", w.Code, w.Body)
	}
	if ready() != 503 {
		t.Fatal("a deployment whose model is gone counts as ready")
	}
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `state="model_missing"} 1`) {
		t.Fatal("no model_missing health state")
	}
	b := s.router.Load().exact["m"].Backends[0]
	b.missingCheck.Store(0)
	s.scraper.recheckMissing(true)
	if !b.modelMissing.Load() {
		t.Fatal("cleared while the model is still not listed")
	}
	listed.Store(true)
	b.missingCheck.Store(0)
	s.scraper.recheckMissing(true)
	if b.modelMissing.Load() {
		t.Fatal("still missing once the model is listed again")
	}
}

// H3: a model list is counted and read by its exact "data": a "Data"
// variant neither dodges the bound nor changes the list.
func TestA40ModelListExact(t *testing.T) {
	big := `{"data":[],"Data":[` + strings.Repeat(`{"id":"x"},`, 30000) + `{"id":"x"}]}`
	list, err := parseModelList([]byte(big))
	if err != nil || len(list.ids) != 0 || !list.empty {
		t.Fatalf("case variant read: %d ids, %v", len(list.ids), err)
	}
	if _, err := parseModelList([]byte(`{"data":[` + strings.Repeat(`{"id":"x"},`, 2*maxDiscovered) + `{"id":"x"}]}`)); err != errTooManyModels {
		t.Fatalf("too long a list: %v", err)
	}
	list, _ = parseModelList([]byte(`{"data":[{"id":"a","ID":"b","aliases":["c"]}]}`))
	ids, aliases := list.ids, list.aliases
	if len(ids) != 1 || ids[0] != "a" || len(aliases) != 1 || aliases[0] != "c" {
		t.Fatalf("%v %v", ids, aliases)
	}
	// Discovery uses it.
	s, _ := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"real"}],"Data":[{"id":"fake"}]}`)), nil
	})
	s.scraper.discover()
	got := s.disc.get(s.router.Load().wild[0])
	if len(got) != 1 || got[0] != "real" {
		t.Fatalf("discovered %v", got)
	}
}

// M3: a pinned model its server doesn't list isn't ready (check_model, on
// by default); a llama.cpp alias counts as listed; check_model:false opts out.
func TestA40PinnedModelListed(t *testing.T) {
	for name, c := range map[string]struct {
		cfg, list string
		ready     bool
	}{
		"not listed": {`"model":"deleted"`, `{"data":[{"id":"working"}]}`, false},
		"listed":     {`"model":"working"`, `{"data":[{"id":"working"}]}`, true},
		"alias":      {`"model":"short"`, `{"data":[{"id":"/models/long.gguf","aliases":["short"]}]}`, true},
		"opted out":  {`"model":"deleted","check_model":false`, `{"data":[{"id":"working"}]}`, true},
		// (An empty list verifies nothing, so the model isn't ready
		// until it's listed or answers; it used to count as ready.)
		"empty list": {`"model":"deleted"`, `{"data":[]}`, false},
	} {
		s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1",`+c.cfg+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.list)), nil
		})
		s.scraper.tick(true)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		if (w.Code == 200) != c.ready {
			t.Errorf("%s: /ready %d", name, w.Code)
		}
	}
}

// C1: malformed model lists end at once, and aren't read.
func TestA41MalformedModelListTerminates(t *testing.T) {
	for _, body := range []string{`{"data":[}}`, `{"data":[}`, `{"data":[1,}]}`, `{"data":[]}garbage`, `[}`, `{"data":[{"id":"a"}]`} {
		within(t, time.Second, "parseModelList("+body+")", func() {
			if list, err := parseModelList([]byte(body)); err == nil || len(list.ids) != 0 {
				t.Errorf("%s: %v %v", body, list.ids, err)
			}
		})
	}
	within(t, time.Second, "eachArrayElem", func() { rawjson.EachElem([]byte(`[}`), func([]byte) bool { return true }) })
	within(t, time.Second, "eachField", func() { rawjson.EachField([]byte(`{"a":}`), func(_, _ []byte) bool { return true }) })
	within(t, time.Second, "topLevelField", func() { rawjson.Field([]byte(`{"a":]`), "a") })
}

// M3: discovery keeps the aliases a server lists.
func TestA41DiscoveryAliases(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"/models/full.gguf","aliases":["short"]}]}`)), nil
	})
	s.scraper.discover()
	got := fmt.Sprint(s.disc.get(s.router.Load().wild[0]))
	if !strings.Contains(got, "short") {
		t.Fatalf("discovered %s", got)
	}
}

// M4: derived engine metrics stay finite (JSON can't carry Inf).
func TestA41DerivedMetricsFinite(t *testing.T) {
	st := &engineState{kind: "vllm"}
	now := time.Now()
	st.compute(prom.Set{"vllm:prompt_tokens_total": {{Value: 0}}, "vllm:generation_tokens_total": {{Value: 0}}}, now)
	st.compute(prom.Set{"vllm:prompt_tokens_total": {{Value: 0}}, "vllm:generation_tokens_total": {{Value: 1.7e308}}}, now.Add(600*time.Millisecond))
	if v := st.snap.GenTPS; v != nil && (math.IsInf(*v, 0) || math.IsNaN(*v)) {
		t.Fatalf("GenTPS %v", *v)
	}
	if _, err := json.Marshal(st.snap); err != nil {
		t.Fatalf("snapshot doesn't encode: %v", err)
	}
}

// H2: routes that are one deployment (an unpinned "m" and an alias pinned
// to "m") must agree on health settings.
func TestA42OneHealthPerDeployment(t *testing.T) {
	_, err := parseConfig([]byte(`{"models":[
		{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"alias","backends":[{"url":"http://gpu/v1","model":"m","metrics_url":"http://gpu:9100/metrics"}]}]}`))
	if err == nil || !strings.Contains(err.Error(), "same deployment") {
		t.Fatalf("conflicting health settings on one deployment: %v", err)
	}
	if _, err := parseConfig([]byte(`{"models":[
		{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"alias","backends":[{"url":"http://gpu/v1","model":"m","metrics":"off"}]}]}`)); err != nil {
		t.Fatalf("agreeing settings refused: %v", err)
	}
}

// M3: health checks cancelled by shutdown aren't failures.
func TestA43ShutdownNotHealthFailure(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	st := &engineState{}
	st.healthy.Store(1)
	st.fails = 1 // one soft failure already
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.bg = ctx
	if s.scraper.markDown(st, time.Now(), "context canceled") || st.healthy.Load() != 1 || st.fails != 1 {
		t.Fatalf("shutdown marked it: healthy=%d fails=%d", st.healthy.Load(), st.fails)
	}
}

// M2: a pinned check_model deployment whose server lists nothing isn't
// ready until a list shows its model or a request to it succeeds.
func TestA44ReadyNeedsVerifiedModel(t *testing.T) {
	var list atomic.Value
	list.Store(`{"data":[]}`)
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/models") {
			return a14Response(r, "application/json", strings.NewReader(list.Load().(string))), nil
		}
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
	})
	ready := func() int {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code
	}
	s.scraper.tick(true)
	if c := ready(); c != 503 {
		t.Fatalf("empty list: /ready %d", c)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("request: %d %s", w.Code, w.Body)
	}
	if c := ready(); c != 200 {
		t.Fatalf("after a success: /ready %d", c)
	}
}

// M5: deployments on one server and credential share one model list a
// round.
func TestA44ModelListCoalesced(t *testing.T) {
	var models []string
	for i := range 8 {
		models = append(models, fmt.Sprintf(`{"name":"m%d","backends":[{"url":"http://gpu/v1","api_key":"same-key-123456","metrics":"off","model":"u%d"}]}`, i, i))
	}
	var lists atomic.Int64
	s, _ := a15Server(t, `{"models":[`+strings.Join(models, ",")+`]}`, func(r *http.Request) (*http.Response, error) {
		lists.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"u0"},{"id":"u1"}]}`)), nil
	})
	for _, r := range s.router.Load().routes {
		r.Backends[0].missingCheck.Store(0)
	}
	lists.Store(0)
	s.scraper.recheckMissing(true)
	if n := lists.Load(); n != 1 {
		t.Fatalf("%d list requests for 8 deployments on one account", n)
	}
	for _, r := range s.router.Load().routes {
		b := r.Backends[0]
		if listed := b.Model == "u0" || b.Model == "u1"; listed == b.modelUnlisted.Load() {
			t.Errorf("%s: unlisted=%v", b.Model, b.modelUnlisted.Load())
		}
	}
}

// M6: the outage rule finds the same prompts as a scan per outage, in
// linear time.
func TestA44OutageCorrelationLinear(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	base := time.Now().Add(-24 * time.Hour)
	gen := func(nrec, ndown int, step, gap time.Duration) ([]Record, []engineFacts) {
		recs := make([]Record, nrec)
		for i := range recs {
			recs[i] = Record{Time: base.Add(time.Duration(i) * step), PromptTokens: int64(rng.Intn(60_000))}
		}
		var downs []time.Time
		for i := range ndown {
			downs = append(downs, base.Add(time.Duration(i)*gap+time.Minute))
		}
		return recs, []engineFacts{{Downs: downs}}
	}
	m := ModelConfig{Name: "m"}
	// Same answer as the scan (small enough for the scan to be quick).
	recs, engs := gen(20_000, 200, 400*time.Millisecond, 37*time.Second)
	want := naiveBigPrompts(recs, outageStarts(advRecs(recs), engs))
	hits := 0
	for _, b := range want {
		if b >= bigPrompt {
			hits++
		}
	}
	got := ruleBigPromptOutages(m, advRecs(recs), engs, ruleCtx{})
	if hits < 2 || got == nil || len(got.Evidence) != hits {
		t.Fatalf("evidence differs from the scan: want %d hits", hits)
	}
	for i, e := range got.Evidence {
		if !strings.Contains(e, humanInt(want[i])) && hits == len(want) {
			t.Fatalf("outage %d: %s, want %s", i, e, humanInt(want[i]))
		}
	}
	// Exercise 500 outages across 200,000 synthetic records.
	recs, engs = gen(200_000, 500, 400*time.Millisecond, 170*time.Second)
	ar := advRecs(recs)
	start := time.Now()
	ruleBigPromptOutages(m, ar, engs, ruleCtx{})
	if d := time.Since(start); d > 300*time.Millisecond {
		t.Fatalf("500 outages over 200,000 records took %s", d)
	}
}

// naiveBigPrompts is the original outage correlation (a scan per outage), the
// reference for the sliding window.
func naiveBigPrompts(recs []Record, downs []time.Time) []int64 {
	var out []int64
	for _, down := range downs {
		var biggest int64
		for _, r := range recs {
			if !r.Time.After(down.Add(-outageLookback)) || r.Time.After(down) {
				continue
			}
			biggest = max(biggest, r.PromptTokens)
		}
		out = append(out, biggest)
	}
	return out
}

// M1: a newer success clears an older list's absence (/ready serves), and a
// list fetched after the success decides again.
func TestA46SuccessClearsOlderAbsence(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up"}]}]}`, a15OK)
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	e := &engineState{}
	e.healthy.Store(1)
	b.eng.Store(e)
	ready := func() int {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code
	}
	applyListed(b.Backend, []string{"other"}, nil, time.Now().Add(-time.Second).UnixNano())
	b.markOKSince(b.epoch.Load(), true)
	if c := ready(); c != 200 {
		t.Fatalf("older absence, newer success: /ready %d", c)
	}
	applyListed(b.Backend, []string{"other"}, nil, time.Now().Add(time.Millisecond).UnixNano())
	if c := ready(); c != 503 {
		t.Fatalf("newer absence: /ready %d", c)
	}
}

// M2: a refused credential stays not ready (and auth_failed in metrics)
// after its cooldown runs out, until a success.
func TestA46RefusedCredentialNotReady(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up"}]}]}`, a15OK)
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	e := &engineState{}
	e.healthy.Store(1)
	b.eng.Store(e)
	b.modelListed.Store(true)
	ready := func() int {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code
	}
	state := func() string {
		w := httptest.NewRecorder()
		s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
		for _, l := range strings.Split(w.Body.String(), "\n") {
			if strings.HasPrefix(l, "llmodelrouter_backend_health{") && strings.HasSuffix(l, " 1") {
				_, st, _ := strings.Cut(l, `state="`)
				st, _, _ = strings.Cut(st, `"`)
				return st
			}
		}
		return ""
	}
	if c := ready(); c != 200 {
		t.Fatalf("before: /ready %d", c)
	}
	b.noteAnswer(401, "", time.Second, b.epoch.Load())
	b.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano()) // the cooldown ran out
	if c, st := ready(), state(); c != 503 || st != "auth_failed" {
		t.Fatalf("after the cooldown, no success: /ready %d, state %q", c, st)
	}
	b.markOKSince(b.epoch.Load(), true)
	if c, st := ready(), state(); c != 200 || st != "up" {
		t.Fatalf("after a success: /ready %d, state %q", c, st)
	}
}

// M2: a wrong metrics key is a failed guess, with or without an admin key.
func TestAudit51MetricsKeyMissesCharged(t *testing.T) {
	for _, adminKey := range []string{"", "admin-secret"} {
		s := &Server{sessions: &sessionStore{all: map[string]session{}}}
		s.cfg.Store(&Config{AdminKey: adminKey, MetricsKey: "metrics-private"})
		miss := http.StatusUnauthorized
		if adminKey == "" {
			miss = http.StatusForbidden
		}
		blocked := 0
		for i := range 20 {
			switch code := a51Metrics(s, "192.0.2.12", "wrong"); code {
			case miss:
			case http.StatusTooManyRequests:
				blocked++
			default:
				t.Fatalf("admin %q, guess %d: status %d", adminKey, i, code)
			}
		}
		s.throttle.mu.Lock()
		fails := s.throttle.ips["192.0.2.12"].fails
		s.throttle.mu.Unlock()
		if fails != failLimit+1 || blocked != 20-(failLimit+1) {
			t.Fatalf("admin %q: %d failures counted, %d guesses refused", adminKey, fails, blocked)
		}
		// Another address isn't held up, and the keys that open /metrics do.
		if code := a51Metrics(s, "192.0.2.13", "metrics-private"); code != 200 {
			t.Fatalf("admin %q: metrics key: %d", adminKey, code)
		}
		if adminKey != "" {
			if code := a51Metrics(s, "192.0.2.14", adminKey); code != 200 {
				t.Fatalf("admin key on /metrics: %d", code)
			}
		}
		s.throttle.mu.Lock()
		for _, ip := range []string{"192.0.2.13", "192.0.2.14"} {
			if f := s.throttle.ips[ip]; f != nil && (f.fails != 0 || f.inflight != 0) {
				t.Fatalf("admin %q: a right key left fails=%d inflight=%d", adminKey, f.fails, f.inflight)
			}
		}
		s.throttle.mu.Unlock()
	}
}

// M2: parallel misses are judged inside their reservations: no more get
// through than sequential ones would.
func TestAudit51MetricsParallelMisses(t *testing.T) {
	for round := range 50 {
		s := &Server{sessions: &sessionStore{all: map[string]session{}}}
		s.cfg.Store(&Config{AdminKey: "admin-secret", MetricsKey: "mrs-metric-secret"})
		var judged atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 100 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if a51Metrics(s, "192.0.2.8", "mrs-wrong") == http.StatusUnauthorized {
					judged.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if n := judged.Load(); n > int64(failLimit+1) {
			t.Fatalf("round %d: %d parallel misses judged, sequential allowance %d", round, n, failLimit+1)
		}
	}
}

func a51Metrics(s *Server, ip, token string) int {
	r := httptest.NewRequest("GET", "/metrics", nil)
	r.RemoteAddr = ip + ":1234"
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	s.metricsAuth(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })(w, r)
	return w.Code
}

// M6, M7: a priced required model isn't ready while its usage can't be
// recorded, and the ledger's state is in storage health.
func TestAudit56ReadyAndHealth(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config.json")
	os.WriteFile(p, []byte(`{"ready_routes":["cloud"],"models":[{"name":"cloud","pricing":{"input":2,"output":8},"max_output_tokens":100,"backends":[{"url":"http://cloud/v1","metrics":"off"}]}]}`), 0o600)
	s, err := newServer(p)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStores(s)
	s.ledger.failing.Store(true)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"cloud"`) || !strings.Contains(w.Body.String(), "storage") {
		t.Fatalf("/ready: %d %s", w.Code, w.Body.String())
	}
	if h := s.storageHealth(); !h.Ledger.Failing {
		t.Fatalf("storage health: %+v", h.Ledger)
	}
	if ins := ruleStorage(adviceInput{ops: opsFacts{Storage: s.storageHealth()}}); ins == nil || ins.Severity != "crit" {
		t.Fatalf("advice: %+v", ins)
	}
}

// H1: the one-pass merge gives what the old one did, and a deep matching
// shape over a large value costs about its size, not depth times it.
func TestAudit68MergeLinear(t *testing.T) {
	for _, c := range [][2]string{
		{`{}`, `{}`},
		{`{"a":1}`, `{"b":2}`},
		{`{"a":1,"b":{"c":1,"d":[1, 2]}}`, `{"b":{"c":2,"e":null},"f":"<&>"}`},
		{`{"a":{"x":1}}`, `{"a":3}`},
		{`{"a":3}`, `{"a":{"x":1}}`},
		{`{"a":1,"a":2}`, `{"b":1,"b":{"z":true}}`},
		{`{"key":{"a":1}}`, `{"key":{"b":2}}`},
		{`{ "s" : "  é é" , "n": 1.50 }`, `{"t":"a\"b"}`},
		{`null`, `{"a":1}`},
		{`{"a":1}`, `null`},
		{`7`, `{"a":1}`},
		{`{"a":1}`, `[1]`},
	} {
		got, want := mergeObjects(json.RawMessage(c[0]), json.RawMessage(c[1])), a68OldMerge(json.RawMessage(c[0]), json.RawMessage(c[1]))
		// Nothing is HTML-escaped (the payload can't grow).
		want = []byte(strings.NewReplacer(`\u003c`, "<", `\u003e`, ">", `\u0026`, "&", `\u2028`, "\u2028", `\u2029`, "\u2029").Replace(string(want)))
		if !bytes.Equal(got, want) {
			t.Errorf("merge(%s, %s) = %s, was %s", c[0], c[1], got, want)
		}
	}

	// 32 matching levels, 1 MiB at the bottom.
	leaf := `"` + strings.Repeat("x", 1<<20) + `"`
	def, req := `{"default":true}`, `{"v":`+leaf+`}`
	for range 32 {
		def, req = `{"n":`+def+`}`, `{"n":`+req+`}`
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	out := mergeObjects(json.RawMessage(def), json.RawMessage(req))
	runtime.ReadMemStats(&after)
	if got := after.TotalAlloc - before.TotalAlloc; got > 8<<20 {
		t.Errorf("merging a 1 MiB value under 32 levels allocated %d MB", got>>20)
	}
	if !bytes.Contains(out, []byte(`"default":true`)) || !bytes.Contains(out, []byte(leaf)) {
		t.Error("the deep merge lost a side")
	}

	// End to end, under a model default (a default nests
	// objects a bounded number of levels, maxMergeDepth: 7 matching here).
	def, req = `{"default":true}`, `{"v":`+leaf+`}`
	for range 6 {
		def, req = `{"n":`+def+`}`, `{"n":`+req+`}`
	}
	var got atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","defaults":{"extra_body":`+def+`},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(r.Body)
			got.Store(b)
			return a15OK(r)
		})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"hi"}],"extra_body":`+req+`}`)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if b, _ := got.Load().([]byte); !bytes.Contains(b, []byte(`"default":true`)) || !bytes.Contains(b, []byte(leaf)) {
		t.Fatal("the payload lost a side of the merge")
	}
}

// a68OldMerge is mergeObjects as originally implemented (decode and re-encode
// at every level): the reference its output must still match.
func a68OldMerge(base, top json.RawMessage) json.RawMessage {
	var a, b map[string]json.RawMessage
	if json.Unmarshal(base, &a) != nil || json.Unmarshal(top, &b) != nil {
		return top
	}
	if a == nil {
		a = map[string]json.RawMessage{}
	}
	for k, bv := range b {
		if av, ok := a[k]; ok && isJSONObject(av) && isJSONObject(bv) {
			a[k] = a68OldMerge(av, bv)
		} else {
			a[k] = bv
		}
	}
	out, err := json.Marshal(a)
	if err != nil {
		return top
	}
	return out
}

// L1: a model whose healthy backends are all busy (429) for longer than a
// request may queue isn't ready; a shorter busy window doesn't flap it.
func TestAudit74ReadyWhileBusy(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"},{"url":"http://gpu2/v1"}]}]}`, a15OK)
	for _, st := range s.scraper.attach() {
		st.healthy.Store(1)
	}
	r := s.router.Load().exact["m"]
	ready := func() (int, string) {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code, w.Body.String()
	}
	if code, body := ready(); code != 200 {
		t.Fatalf("healthy: %d %s", code, body)
	}
	r.Backends[1].disabled = true // one backend left
	busy := func(b *binding, d time.Duration) { b.busyUntil.Store(time.Now().Add(d).UnixNano()) }
	busy(r.Backends[0], 600*time.Second)
	if code, body := ready(); code != 503 || !strings.Contains(body, `"models_busy":1`) {
		t.Fatalf("busy 600 s: %d %s", code, body)
	}
	busy(r.Backends[0], 0)
	r.Backends[0].busyUntil.Store(time.Now().Add(5 * time.Second).UnixNano())
	if code, body := ready(); code != 200 {
		t.Fatalf("busy 5 s (under queue_seconds): %d %s", code, body)
	}
	r.Backends[0].busyUntil.Store(time.Now().Add(-time.Second).UnixNano())
	if code, _ := ready(); code != 200 {
		t.Fatalf("busy window over: %d", code)
	}
	r.Backends[1].disabled = false
	busy(r.Backends[0], 600*time.Second)
	if code, body := ready(); code != 200 || strings.Contains(body, "models_busy") {
		t.Fatalf("another backend free: %d %s", code, body)
	}
}

// M4: a required model is ready when a fallback model can serve it.
func TestAudit75ReadyViaFallback(t *testing.T) {
	s, _ := a15Server(t, `{"ready_routes":["m"],"models":[{"name":"m","fallbacks":["backup"],"backends":[{"url":"http://gpu/v1"}]},{"name":"backup","backends":[{"url":"http://gpu2/v1"}]}]}`, a15OK)
	for _, st := range s.scraper.attach() {
		st.healthy.Store(1)
	}
	rt := s.router.Load()
	m, backup := rt.exact["m"].Backends[0], rt.exact["backup"].Backends[0]
	ready := func() (int, string) {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code, w.Body.String()
	}
	if code, body := ready(); code != 200 || strings.Contains(body, "via_fallback") {
		t.Fatalf("both up: %d %s", code, body)
	}
	m.disabled = true
	if code, body := ready(); code != 200 || !strings.Contains(body, `"via_fallback":["m"]`) || !strings.Contains(body, `"not_ready":[]`) {
		t.Fatalf("m down, backup up: %d %s", code, body)
	}
	backup.disabled = true
	if code, body := ready(); code != 503 || !strings.Contains(body, `"not_ready":["m"]`) {
		t.Fatalf("both down: %d %s", code, body)
	}
}

// L2: the healthcheck asks the configured address, also of a config the
// router would refuse, and never guesses one for a file it can't read.
func TestAudit90HealthTarget(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, c := range []struct {
		name, path, addr, scheme string
	}{
		{"valid", write("ok.json", `{"listen":":4100","models":[]}`), "127.0.0.1:4100", "http"},
		{"refused config", write("bad.json", `{"listen":"127.0.0.1:4200","tls_cert":"c.pem","models":[{"name":""}]}`), "127.0.0.1:4200", "https"},
		{"refused, no listen", write("bad2.json", `{"max_queue_per_server":-5,"models":[]}`), "127.0.0.1:4000", "http"},
	} {
		addr, scheme, err := healthTarget(c.path)
		if err != nil || addr != c.addr || scheme != c.scheme {
			t.Fatalf("%s: %q %q %v", c.name, addr, scheme, err)
		}
	}
	for name, path := range map[string]string{"missing": filepath.Join(dir, "none.json"), "not JSON": write("junk.json", "listen: 4100")} {
		if addr, _, err := healthTarget(path); err == nil {
			t.Fatalf("%s: checked %q", name, addr)
		}
	}
}

// H1: a refused credential (401) becomes ready again once its cooldown is
// over and the server lists models for that credential, with no client
// request: a load balancer trusting /ready sends none. A list asked for
// before the refusal, or a list the server refuses, clears nothing.
func TestAudit94AuthRecoversWithoutTraffic(t *testing.T) {
	const key = "sk-router-credential-0123456789"
	for _, c := range []struct {
		name  string
		list  int  // the /models answer
		late  bool // the refusal comes while the list is being fetched
		ready bool
	}{
		{"listed", 200, false, true},
		{"refused after the list was asked", 200, true, false},
		{"list refused", 401, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var b *binding
			var lists atomic.Int64
			s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up","api_key":"`+key+`","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
				if r.URL.Path != "/v1/models" {
					t.Errorf("client-free recovery sent %s", r.URL.Path)
					return a15OK(r)
				}
				lists.Add(1)
				if r.Header.Get("Authorization") != "Bearer "+key {
					t.Errorf("list asked with %q", r.Header.Get("Authorization"))
				}
				if c.late {
					b.noteAnswer(401, "", time.Second, b.epoch.Load())
				}
				resp := a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"id":"up"}]}`))
				resp.StatusCode = c.list
				return resp, nil
			})
			b = s.router.Load().exact["m"].Backends[0]
			e := &engineState{}
			e.healthy.Store(1)
			b.eng.Store(e)
			b.modelListed.Store(true)
			ready := func() int {
				w := httptest.NewRecorder()
				s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
				return w.Code
			}
			if c := ready(); c != 200 {
				t.Fatalf("before: /ready %d", c)
			}
			b.noteAnswer(401, "", time.Second, b.epoch.Load())
			b.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano()) // the cooldown ran out
			if c := ready(); c != 503 {
				t.Fatalf("refused: /ready %d", c)
			}
			b.missingCheck.Store(0)
			s.scraper.recheckMissing(true)
			if lists.Load() == 0 {
				t.Fatal("no list was asked for")
			}
			b.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano()) // a late refusal's cooldown too
			if got := ready() == 200; got != c.ready {
				t.Fatalf("after the list: ready %v, want %v", got, c.ready)
			}
		})
	}
}

// L2: a debug capture keeps legacy function calls, audio transcripts and
// the Responses tool families it relays.
func TestAudit95CaptureFamilies(t *testing.T) {
	c := &bodyCapture{}
	for _, ev := range []string{
		`data: {"choices":[{"index":0,"delta":{"function_call":{"name":"lookup","arguments":"{\"q\":1}"}}}]}`,
		`data: {"choices":[{"index":0,"delta":{"audio":{"transcript":"spoken words"}}}]}`,
		`data: {"type":"response.custom_tool_call_input.delta","item_id":"c","output_index":0,"delta":"custom input"}`,
		`data: {"type":"response.mcp_call_arguments.delta","item_id":"c","output_index":1,"delta":"mcp args"}`,
	} {
		c.event([]byte(ev + "\n\n"))
	}
	got := c.response()
	for _, want := range []string{"lookup", `{"q":1}`, "spoken words", "custom input", "mcp args"} {
		if !strings.Contains(got, want) {
			t.Errorf("capture lacks %q: %q", want, got)
		}
	}
	c.release()
}

// L1: a deployment whose server is up but whose pinned model nothing has
// verified says so: not_ready in the status, model_unverified in the health
// metric (and not up).
func TestAudit100NotReadyReason(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up"}]}]}`, a15OK)
	for _, st := range s.scraper.attach() {
		st.healthy.Store(1)
	}
	b := s.router.Load().exact["m"].Backends[0]
	if !b.modelUnverified() || b.readyAt(time.Now().UnixNano()) {
		t.Fatal("fixture: the model should be unverified, and not ready")
	}
	st := s.backendStatuses()[0]
	if st.NotReady != "model_unverified" || st.ModelMissing || st.AuthFailed {
		t.Fatalf("status: not_ready %q, model_missing %v, auth_failed %v", st.NotReady, st.ModelMissing, st.AuthFailed)
	}
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	if !strings.Contains(grepLines(body, `state="model_unverified"`), `} 1`) || !strings.Contains(grepLines(body, "llmodelrouter_backend_up{"), "} 0") {
		t.Fatalf("metrics:\n%s\n%s", grepLines(body, "backend_health"), grepLines(body, "backend_up"))
	}
	b.okAt.Store(time.Now().UnixNano()) // a success verifies it
	if st := s.backendStatuses()[0]; st.NotReady != "" {
		t.Fatalf("verified, still not ready: %q", st.NotReady)
	}
}

// M1: while usage storage fails, a priced required model whose free
// fallback can serve is ready, as its requests are served there; a priced
// fallback isn't.
func TestAudit101ReadyFreeFallbackDuringStorageLoss(t *testing.T) {
	for _, c := range []struct {
		fallbackPrice string
		want          int
	}{{"", 200}, {`,"pricing":{"input":1,"output":1}`, 503}} {
		s, tok := a15Server(t, `{"ready_routes":["paid"],"models":[
			{"name":"paid","max_output_tokens":100,"pricing":{"input":1,"output":1},"fallbacks":["free"],"backends":[{"url":"http://paid/v1","metrics":"off"}]},
			{"name":"free","max_output_tokens":100`+c.fallbackPrice+`,"backends":[{"url":"http://free/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			if r.Method == "GET" {
				return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"id":"x","object":"model"}]}`)), nil
			}
			return a15OK(r)
		})
		s.scraper.tick(true)
		s.ledger.failing.Store(true)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		if w.Code != c.want {
			t.Fatalf("fallback priced=%v: /ready %d %s", c.fallbackPrice != "", w.Code, w.Body.String())
		}
		if c.want == 200 {
			if !strings.Contains(w.Body.String(), `"via_fallback":["paid"]`) {
				t.Fatalf("not via its fallback: %s", w.Body.String())
			}
			if r := a14Request(s, tok, "/v1/chat/completions", `{"model":"paid","messages":[{"role":"user","content":"hi"}]}`); r.Code != 200 {
				t.Fatalf("the request /ready vouched for: %d %s", r.Code, r.Body.String())
			}
		}
	}
}

// M4: ttft_ms is when the client got the first output; the credential
// guard's holding shows as the gap to upstream_ttft_ms, and in the metrics.
func TestAudit114TTFTDelivered(t *testing.T) {
	chunk := func(content, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"` + content + `"},"finish_reason":` + f + `}]}` + "\n\n"
	}
	for _, key := range []string{"", `,"api_key":"sk-provider-0123456789abcdef"`} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://cloud/v1","metrics":"off"`+key+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			pr, pw := io.Pipe()
			go func() {
				pw.Write([]byte(chunk("hello", "")))
				time.Sleep(250 * time.Millisecond)
				pw.Write([]byte(chunk("", "stop") + "data: [DONE]\n\n"))
				pw.Close()
			}()
			return a14Response(r, "text/event-stream", pr), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != 200 || !strings.Contains(w.Body.String(), "hello") {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
		r := s.usage.Recent(1)[0]
		if r.UpstreamTTFTMs <= 0 || r.UpstreamTTFTMs >= 150 {
			t.Fatalf("key=%q: upstream ttft %d ms", key, r.UpstreamTTFTMs)
		}
		if key == "" && r.TTFTMs != r.UpstreamTTFTMs {
			t.Fatalf("nothing held, yet ttft %d ≠ upstream %d", r.TTFTMs, r.UpstreamTTFTMs)
		}
		if key != "" && r.TTFTMs < 200 {
			t.Fatalf("held until the end, yet ttft %d ms (upstream %d)", r.TTFTMs, r.UpstreamTTFTMs)
		}
		if r.upstreamTTFT() != r.UpstreamTTFTMs || project(&r).TTFTMs != r.UpstreamTTFTMs {
			t.Fatal("engine speed isn't read from the backend's time")
		}
		mw := httptest.NewRecorder()
		s.handlePromMetrics(mw, httptest.NewRequest("GET", "/metrics", nil))
		for _, m := range []string{`llmodelrouter_ttft_seconds_count{model="m"} 1`, `llmodelrouter_upstream_ttft_seconds_count{model="m"} 1`} {
			if !strings.Contains(mw.Body.String(), m) {
				t.Fatalf("metrics lack %s", m)
			}
		}
	}
	// A record from earlier builds has only ttft_ms, which was the backend's.
	if old := (Record{TTFTMs: 40}); old.upstreamTTFT() != 40 {
		t.Fatal("old record")
	}
}

// H1: a discovery answer that isn't a model list ({}, "data": null, an
// error object with a 200, an entry without an id) doesn't unlist a model:
// the backend keeps its previous list and its answered time, the model stays
// routed and listed, and the failure is shown (a metric, one log line).
func TestAudit116DiscoveryInvalidKeepsList(t *testing.T) {
	for _, bad := range []string{
		`{}`,
		`{"data":null}`,
		`{"error":{"message":"upstream exploded","type":"server_error"}}`,
		`{"data":[{}]}`,
		`{"data":[{"id":"beta"},{}]}`,
		`{"data":[{"id":""}]}`,
		`{"data":[{"id":7}]}`,
		`{"data":"beta"}`,
	} {
		var bList atomic.Value
		bList.Store(`{"data":[{"id":"beta"}]}`)
		var bChats atomic.Int64
		s, tok := a15Server(t, `{"models":[{"name":"pool/*","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/models") {
				if r.URL.Host == "a" {
					return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"alpha"}]}`)), nil
				}
				return a14Response(r, "application/json", strings.NewReader(bList.Load().(string))), nil
			}
			if r.URL.Host == "b" {
				bChats.Add(1)
			}
			return a15OK(r)
		})
		route := s.router.Load().wildNamed("pool/*")
		var bB *Backend
		for _, b := range route.Backends {
			if b.URL == "http://b/v1" {
				bB = b.Backend
			}
		}
		s.scraper.discover()
		if listed, known := s.disc.knows(route, "beta"); !listed || !known {
			t.Fatalf("%s: before: beta listed %v known %v", bad, listed, known)
		}
		s.disc.mu.RLock()
		answeredBefore := s.disc.answered[bB]
		s.disc.mu.RUnlock()

		var logBuf bytes.Buffer
		log.SetOutput(&logBuf)
		bList.Store(bad)
		s.scraper.discover()
		s.scraper.discover() // a second round logs nothing new
		log.SetOutput(os.Stderr)

		if listed, _ := s.disc.knows(route, "beta"); !listed {
			t.Errorf("%s: beta unlisted by an answer that isn't a list", bad)
		}
		s.disc.mu.RLock()
		answeredAfter := s.disc.answered[bB]
		s.disc.mu.RUnlock()
		if !answeredAfter.Equal(answeredBefore) {
			t.Errorf("%s: the answer that isn't a list counted as a fresh answer", bad)
		}
		if n := strings.Count(logBuf.String(), "without a usable model list"); n != 1 {
			t.Errorf("%s: %d log lines: %s", bad, n, logBuf.String())
		}
		if strings.Contains(logBuf.String(), "upstream exploded") {
			t.Errorf("%s: the backend's text was logged: %s", bad, logBuf.String())
		}
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"pool/beta","messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != 200 || strings.Contains(w.Body.String(), "model_not_found") {
			t.Errorf("%s: pool/beta answered %d %s", bad, w.Code, w.Body)
		}
		if bChats.Load() == 0 {
			t.Errorf("%s: pool/beta never reached b", bad)
		}
		if !strings.Contains(a116Metrics(s), `llmodelrouter_discovery_invalid{backend="http://b/v1"`) {
			t.Errorf("%s: no discovery_invalid series", bad)
		}
		if view, err := s.configView(); err != nil || view["discovery_invalid"].(map[string]string)["http://b/v1"] == "" {
			t.Errorf("%s: config view: %v %v", bad, view["discovery_invalid"], err)
		}
		// It lists models again: shown fixed.
		bList.Store(`{"data":[{"id":"beta"}]}`)
		s.scraper.discover()
		if strings.Contains(a116Metrics(s), "llmodelrouter_discovery_invalid{") {
			t.Errorf("%s: the series stayed after a good list", bad)
		}
		closeStores(s)
	}
}

// H1 control: a well-formed empty list is still believed (the backend serves
// nothing), as before.
func TestAudit116DiscoveryEmptyListBelieved(t *testing.T) {
	var bList atomic.Value
	bList.Store(`{"data":[{"id":"beta"}]}`)
	s, _ := a15Server(t, `{"models":[{"name":"pool/*","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "a" {
			return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"alpha"}]}`)), nil
		}
		return a14Response(r, "application/json", strings.NewReader(bList.Load().(string))), nil
	})
	defer closeStores(s)
	route := s.router.Load().wildNamed("pool/*")
	s.scraper.discover()
	bList.Store(`{"object":"list","data":[]}`)
	s.scraper.discover()
	if listed, known := s.disc.knows(route, "beta"); listed || !known {
		t.Fatalf("after an empty list: beta listed %v known %v", listed, known)
	}
	if strings.Contains(a116Metrics(s), "llmodelrouter_discovery_invalid{") {
		t.Fatal("an empty list shown as invalid")
	}
}

// H1: checkListed goes by the same rule: a list with an entry without an id
// doesn't show a refused credential accepted.
func TestAudit116CheckListedPartialList(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"m"},{"object":"model"}]}`)), nil
	})
	defer closeStores(s)
	b := s.router.Load().exact["m"].Backends[0].Backend
	b.markAuthFailed(1e9)
	b.authFailedAt.Store(b.authFailedAt.Load() - 1e9)
	s.scraper.checkListed(b)
	if !b.authFailed.Load() || b.listUndecided.Load() == 0 {
		t.Fatalf("refused %v, undecided %d", b.authFailed.Load(), b.listUndecided.Load())
	}
}

// H1: the parser's rule, table-tested.
func TestAudit116ParseModelList(t *testing.T) {
	for body, want := range map[string]string{
		`{"data":[]}`:                        "empty",
		`{"data":[{"id":"a"},{"id":"b"}]}`:   "a,b",
		`{"data":[{"id":"a","aliases":[]}]}`: "a",
		`{}`:                                 "error",
		`{"data":null}`:                      "error",
		`{"data":{}}`:                        "error",
		`{"data":[{}]}`:                      "error",
		`{"data":[{"id":"a"},null]}`:         "error",
		`{"data":[{"id":"a"},{"id":null}]}`:  "error",
		`{"data":[{"ID":"a"}]}`:              "error",
		`{"error":{"code":"x"}}`:             "error",
	} {
		l, err := parseModelList([]byte(body))
		got := strings.Join(l.ids, ",")
		switch {
		case err != nil:
			got = "error"
		case l.empty:
			got = "empty"
		}
		if got != want {
			t.Errorf("%s: %s, want %s (%v)", body, got, want, err)
		}
	}
}

func a116Metrics(s *Server) string {
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	return w.Body.String()
}

// M4: attempt_ttft_ms is timed from the serving attempt's dispatch, so time
// spent queued isn't counted as the backend's; upstream_ttft_ms keeps
// counting from arrival. Both are in the JSON process log.
func TestAudit121AttemptTTFT(t *testing.T) {
	const cfg = `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":1}]}]}`
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	var n atomic.Int32
	entered := make(chan struct{}, 2)
	s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		entered <- struct{}{}
		if n.Add(1) == 1 {
			time.Sleep(300 * time.Millisecond) // holds the only slot
		}
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	defer closeStores(s)
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	done := make(chan struct{})
	go func() { a14Request(s, tok, "/v1/chat/completions", req); close(done) }()
	<-entered
	a14Request(s, tok, "/v1/chat/completions", req) // queued behind it
	<-done
	var rec Record
	for _, r := range s.usage.Recent(2) {
		if r.QueueMs > 100 {
			rec = r
		}
	}
	if rec.UpstreamTTFTMs < 200 || rec.AttemptTTFTMs <= 0 || rec.AttemptTTFTMs > rec.UpstreamTTFTMs-150 {
		t.Fatalf("queued request: upstream_ttft_ms %d, attempt_ttft_ms %d, queue_ms %d", rec.UpstreamTTFTMs, rec.AttemptTTFTMs, rec.QueueMs)
	}
	line := formatRecord(&rec, "json")
	if !strings.Contains(line, `"attempt_ttft_ms":`) || !strings.Contains(line, `"upstream_ttft_ms":`) {
		t.Fatalf("log line: %s", line)
	}
}

// M3: the serving attempt's TTFT is exported by route and backend.
func TestAudit122AttemptTTFTMetric(t *testing.T) {
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	defer closeStores(s)
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec := s.usage.Recent(1)[0]; rec.AttemptTTFTMs <= 0 {
		t.Fatalf("no attempt_ttft_ms: %+v", rec)
	}
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	label := s.router.Load().routes[0].Backends[0].label
	want := `llmodelrouter_attempt_ttft_seconds_count{model="m",backend="` + label + `"} 1`
	if !strings.Contains(w.Body.String(), want) {
		t.Fatalf("no %s in:\n%s", want, grepLines(w.Body.String(), "attempt_ttft"))
	}
}

// M3: /ready's answer is kept for a second per routing snapshot; a drain is
// not ready at once all the same.
func TestAudit125ReadyCached(t *testing.T) {
	defer func(d time.Duration) { readyFor = d }(readyFor)
	readyFor = time.Second
	s, _ := a15Server(t, a125Cfg, a15OK)
	defer closeStores(s)
	get := func() int {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code
	}
	first := get()
	get()
	if n := s.ready.n.Load(); n != 1 {
		t.Fatalf("two calls within a second computed %d answers", n)
	}
	s.draining.Store(true)
	if code := get(); code != http.StatusServiceUnavailable {
		t.Fatalf("draining answered %d", code)
	}
	s.draining.Store(false)
	if code := get(); code != first || s.ready.n.Load() != 1 {
		t.Fatalf("after the drain: %d (was %d), %d answers", code, first, s.ready.n.Load())
	}
	rt := s.router.Load()
	s.readyAnswer(rt, time.Now().Add(2*time.Second))
	if n := s.ready.n.Load(); n != 2 {
		t.Fatalf("a second later: %d answers, want 2", n)
	}
	s.readyAnswer(buildRouter(a14Cfg(t, a125Cfg), rt), time.Now().Add(2*time.Second))
	if n := s.ready.n.Load(); n != 3 {
		t.Fatalf("a new snapshot: %d answers, want 3", n)
	}
}
