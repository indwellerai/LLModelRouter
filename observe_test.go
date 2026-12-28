package main

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// sseUpstream streams n content chunks, then (if finish) a finish chunk and a
// usage chunk, pausing before [DONE] so a client that hangs up early is seen.
func sseUpstream(t *testing.T, n int, gap time.Duration, finish bool) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		send := func(s string) { fmt.Fprintf(w, "data: %s\n\n", s); fl.Flush() }
		send(`{"choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`)
		for i := range n {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(gap):
			}
			send(fmt.Sprintf(`{"choices":[{"index":0,"delta":{"content":"t%d"},"finish_reason":null}]}`, i))
		}
		if !finish {
			return
		}
		send(`{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`)
		send(`{"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18}}`)
		time.Sleep(200 * time.Millisecond)
		send("[DONE]")
	}))
	t.Cleanup(srv.Close)
	return srv
}

// streamUntil posts a streaming request and hangs up once stop(event) is true.
func streamUntil(t *testing.T, e *testEnv, stop func(event string, n int) bool) {
	t.Helper()
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hello there"}]}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(resp.Body)
	n := 0
	for sc.Scan() {
		if line := sc.Text(); strings.HasPrefix(line, "data:") {
			n++
			if stop(line, n) {
				break
			}
		}
	}
	resp.Body.Close()
}

func lastRecord(t *testing.T, e *testEnv) Record {
	t.Helper()
	e.waitUsage(t, "alice", 1)
	return e.s.usage.Recent(1)[0]
}

func TestClientLeavingAfterFinishIsNotAnError(t *testing.T) {
	up := sseUpstream(t, 3, time.Millisecond, true)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	streamUntil(t, e, func(ev string, _ int) bool { return strings.Contains(ev, `"finish_reason":"stop"`) })
	r := lastRecord(t, e)
	if r.Error != "" || r.Status != 200 {
		t.Fatalf("a completed stream the client closed early should be a success: %+v", r)
	}
	if r.Estimated {
		t.Fatalf("usage arrived, tokens should not be estimated: %+v", r)
	}
}

func TestClientLeavingMidStreamEstimatesTokens(t *testing.T) {
	up := sseUpstream(t, 200, 10*time.Millisecond, false)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	streamUntil(t, e, func(_ string, n int) bool { return n >= 6 })
	r := lastRecord(t, e)
	if r.Error != "client disconnected" {
		t.Fatalf("expected client disconnected: %+v", r)
	}
	if !r.Estimated || r.CompletionTokens < 5 || r.CompletionTokens > 50 || r.PromptTokens == 0 || r.TotalTokens != r.PromptTokens+r.CompletionTokens {
		t.Fatalf("tokens should be estimated from the streamed deltas: %+v", r)
	}
}

func TestFastFailWhenAllBackendsDown(t *testing.T) {
	dead := deadURL(t)
	e := newTestEnv(t, oneBackend("m", dead, "m"))
	e.s.scraper.tick(true)
	t0 := time.Now()
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
	if resp.StatusCode != 503 || !strings.Contains(body, `"code":"backend_down"`) || !strings.Contains(body, "connection refused") || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("expected fast 503 backend_down: %d %s", resp.StatusCode, body)
	}
	if d := time.Since(t0); d > time.Second {
		t.Fatalf("fast fail took %s", d)
	}
	if n := e.s.router.Load().routes[0].Backends[0].requests.Load(); n != 0 {
		t.Fatalf("a down backend should not be tried when nothing else is left: %d attempts", n)
	}
	// A fallback that is up is still used.
	live := mockUpstream(t)
	e2 := newTestEnv(t, []ModelConfig{
		{Name: "m", Backends: []BackendConfig{{URL: dead + "/v1", Model: "m"}}, Fallbacks: []string{"f"}},
		{Name: "f", Backends: []BackendConfig{{URL: live.URL + "/v1", Model: "up-model"}}},
	})
	e2.s.scraper.tick(true)
	if resp, body := e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("fallback should serve while the primary is down: %d %s", resp.StatusCode, body)
	}
}

func TestSoftFailureNeedsTwoChecks(t *testing.T) {
	eng, down := flakyEngine(t)
	e := newTestEnv(t, oneBackend("m", eng.URL, "m"))
	e.s.scraper.tick(true)
	st := e.s.router.Load().routes[0].Backends[0].eng.Load()
	down.Store(true)
	e.s.scraper.tick(true)
	if st.isDown() {
		t.Fatal("one failed scrape (not a refused connection) should not mark the backend down")
	}
	if snap, _, _, _ := st.snapshot(); snap.Health != "up" || snap.Engine != "vllm" {
		t.Fatalf("snapshot should be kept through a single blip: %+v", snap)
	}
	e.s.scraper.tick(true)
	if !st.isDown() {
		t.Fatal("two failed scrapes in a row should mark the backend down")
	}
	down.Store(false)
	e.s.scraper.tick(true)
	if !st.isDown() {
		t.Fatal("one good check after an outage isn't enough to bring it back")
	}
	e.s.scraper.tick(true)
	if st.isDown() {
		t.Fatal("two good checks in a row bring it back")
	}
	down.Store(true)
	e.s.scraper.tick(true)
	if st.isDown() {
		t.Fatal("the failure count should reset after a good scrape")
	}
}

func TestLlamaCppPrefixCacheAndSlots(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			fmt.Fprint(w, "llamacpp:prompt_tokens_total 100\nllamacpp:prompt_tokens_cached_total 900\nllamacpp:tokens_predicted_total 50\nllamacpp:requests_processing 1\nllamacpp:requests_deferred 0\nllamacpp:n_busy_slots_per_decode 1.04\n")
		case "/props":
			fmt.Fprint(w, `{"total_slots":4,"chat_template":"..."}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	e := newTestEnv(t, oneBackend("m", srv.URL, "m"))
	e.s.scraper.tick(true)
	snap, _, _, _ := e.s.router.Load().routes[0].Backends[0].eng.Load().snapshot()
	if snap.PrefixHit == nil || *snap.PrefixHit != 0.9 {
		t.Fatalf("prefix hit should be cached/(cached+processed) = 0.9: %v", snap.PrefixHit)
	}
	if snap.Slots == nil || *snap.Slots != 4 {
		t.Fatalf("slots should come from /props: %v", snap.Slots)
	}
}

func TestIdleServersAreScrapedLessOften(t *testing.T) {
	var hits atomic.Int64
	mb := newMockBackend([]string{"m"}, 0, "vllm").handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			hits.Add(1)
		}
		mb.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	e := newTestEnv(t, oneBackend("m", srv.URL, "m"))
	e.s.scraper.tick(true)
	before := hits.Load()
	st := e.s.router.Load().routes[0].Backends[0].eng.Load()
	e.s.scraper.tick(false)
	time.Sleep(50 * time.Millisecond)
	if hits.Load() != before {
		t.Fatal("an idle, healthy server should not be scraped again before idleEvery")
	}
	st.active.Store(true) // router traffic in flight makes it due every tick
	e.s.router.Load().routes[0].Backends[0].inflight.Add(1)
	e.s.scraper.tick(false)
	deadline := time.Now().Add(2 * time.Second)
	for hits.Load() == before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if hits.Load() == before {
		t.Fatal("a server with requests in flight should be scraped every tick")
	}
	e.s.router.Load().routes[0].Backends[0].inflight.Add(-1)
}

// Health, request accounting and history regressions.

func setStreamIdle(e *testEnv, secs int) {
	cfg := *e.s.cfg.Load()
	cfg.StreamIdleSecs = secs
	e.s.storeConfig(&cfg)
}

func TestStalledStreamIsAborted(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done() // frozen backend: never sends another byte
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	setStreamIdle(e, 1)
	t0 := time.Now()
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true,"messages":[]}`)
	if d := time.Since(t0); d > 3*time.Second {
		t.Fatalf("stalled stream should be cut after ~1s, took %s", d)
	}
	if resp.StatusCode != 200 || !strings.Contains(body, `"code":"upstream_stalled"`) {
		t.Fatalf("client should get an in-band error event: %s", body)
	}
	r := lastRecord(t, e)
	if !strings.HasPrefix(r.Error, "upstream stalled") {
		t.Fatalf("record should say upstream stalled: %+v", r)
	}
	if !e.s.router.Load().routes[0].Backends[0].coolingAt(time.Now().UnixNano()) {
		t.Fatal("a stalled backend should go into cooldown")
	}
}

func TestStreamEndingEarlyIsAnError(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"half an ans\"},\"finish_reason\":null}]}\n\n")
		// then the engine crashes: connection closes with no finish_reason or [DONE]
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true,"messages":[]}`)
	if r := lastRecord(t, e); r.Error != "upstream ended the stream before finishing" {
		t.Fatalf("truncated stream should be flagged: %+v", r)
	}
}

func TestMetricsOutageDoesNotBlockWorkingAPI(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model", MetricsURL: deadURL(t) + "/metrics"}}}})
	e.s.scraper.tick(true)
	st := e.s.router.Load().routes[0].Backends[0].eng.Load()
	if st.isDown() {
		t.Fatal("backend whose API answers must not be marked down because /metrics fails")
	}
	if snap, _, _, _ := st.snapshot(); snap.Health != "up" || !strings.Contains(snap.Error, "metrics:") {
		t.Fatalf("snapshot should be up with a metrics warning: %+v", snap)
	}
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("request should be served: %d %s", resp.StatusCode, body)
	}
}

func TestHealthReportsInflight(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "sleep"))
	done := make(chan struct{})
	go func() { e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`); close(done) }()
	deadline := time.Now().Add(2 * time.Second)
	for e.s.active.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if _, body := e.do(t, "GET", "/health", "", ""); !strings.Contains(body, `"inflight":1`) || !strings.Contains(body, `"version"`) {
		t.Fatalf("health should report the open request: %s", body)
	}
	<-done
	e.s.draining.Store(true)
	if resp, body := e.do(t, "GET", "/health", "", ""); resp.StatusCode != 503 || !strings.Contains(body, "draining") {
		t.Fatalf("draining router should report 503: %d %s", resp.StatusCode, body)
	}
}

// TestHealthBehindProxy: through a reverse proxy (a forwarding header,
// whatever the peer) /health says only its status; asked directly (gw,
// llmodelrouter healthcheck) it keeps every field.
func TestHealthBehindProxy(t *testing.T) {
	e := newTestEnv(t, nil)
	get := func(header, value string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest("GET", e.url+"/health", nil)
		if header != "" {
			req.Header[header] = []string{value}
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(b))
	}
	code, body := get("", "")
	for _, f := range []string{`"version":"` + version + `"`, `"instance":"`, `"inflight":`, `"max_inflight":`, `"buffered_mb":`, `"overload_rejections":`} {
		if code != 200 || !strings.Contains(body, f) {
			t.Fatalf("direct: %d %s, want %s", code, body, f)
		}
	}
	for _, h := range [][2]string{{"X-Forwarded-For", "203.0.113.7"}, {"Forwarded", "for=203.0.113.7"}, {"X-Real-Ip", "203.0.113.7"}, {"X-Forwarded-For", ""}} {
		if code, body := get(h[0], h[1]); code != 200 || body != `{"status":"ok"}` {
			t.Fatalf("%s %q: %d %s", h[0], h[1], code, body)
		}
	}
	e.s.draining.Store(true)
	if code, body := get("X-Forwarded-For", "203.0.113.7"); code != 503 || body != `{"status":"draining"}` {
		t.Fatalf("draining behind a proxy: %d %s", code, body)
	}
	if code, body := get("", ""); code != 503 || !strings.Contains(body, `"inflight":`) {
		t.Fatalf("draining, direct: %d %s", code, body)
	}
}

func TestSearchFindsLastEveningOfMonth(t *testing.T) {
	la, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Skip(err)
	}
	old := time.Local
	time.Local = la
	t.Cleanup(func() { time.Local = old })
	e := newTestEnv(t, nil)
	// 2026-10-01 03:00 UTC is 2026-09-30 20:00 in Los Angeles: written to the October file.
	rec := Record{Time: time.Date(2026, 10, 1, 3, 0, 0, 0, time.UTC), User: "alice", Model: "m", Endpoint: "/chat/completions", Status: 200}
	e.s.usage.Record(rec)
	e.s.usage.flush(t.Context())
	got, _ := e.s.usage.Search(searchQuery{From: "2026-09-30", To: "2026-09-30", Limit: 10})
	if len(got) != 1 {
		t.Fatalf("search for Sep 30 should find the evening record stored in the October file: %v", got)
	}
	if shiftMonth("2026-01", -1) != "2025-12" || shiftMonth("2026-12", 1) != "2027-01" {
		t.Fatal("shiftMonth")
	}
}
