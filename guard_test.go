package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Prompt limits and ending requests when their backend goes down.

func TestPromptChars(t *testing.T) {
	var req map[string]json.RawMessage
	json.Unmarshal([]byte(`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hello world"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]}],"tools":[{"type":"function","function":{"name":"f"}}]}`), &req)
	got := promptChars("/chat/completions", req)
	// "user" + "hello world" + "text" + "image_url" + media + "function" + "f"
	if got < mediaChars || got > mediaChars+100 {
		t.Fatalf("promptChars = %d (media should count as %d, not its base64 length)", got, mediaChars)
	}
	var c promptCalibration
	if c.estimate("m", 40000) != 10000 {
		t.Fatalf("default 4 chars/token: %d", c.estimate("m", 40000))
	}
	for range 30 {
		c.learn("m", 40000, 13333) // this model's tokenizer: 3 chars/token
	}
	if e := c.estimate("m", 40000); e < 13000 || e > 13400 {
		t.Fatalf("calibration should converge on the backend's real counts: %d", e)
	}
}

func TestPromptLimit(t *testing.T) {
	small, big := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "m", MaxPromptTokens: 1000, Backends: []BackendConfig{{URL: small.URL + "/v1", Model: "up-model"}}, Fallbacks: []string{"big"}},
		{Name: "tight", MaxPromptTokens: 1000, Backends: []BackendConfig{{URL: small.URL + "/v1", Model: "up-model"}}},
		{Name: "big", Backends: []BackendConfig{{URL: big.URL + "/v1", Model: "up-model"}}},
	})
	long := strings.Repeat("lorem ipsum ", 1000) // ~12k chars -> ~3k tokens
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"tight","messages":[{"role":"user","content":"`+long+`"}]}`)
	if resp.StatusCode != 400 || !strings.Contains(body, `"code":"context_length_exceeded"`) || !strings.Contains(body, "maximum context length is 1000 tokens") {
		t.Fatalf("want 400 context_length_exceeded: %d %s", resp.StatusCode, body)
	}
	e.waitUsage(t, "alice", 1)
	if r := e.s.usage.Recent(1)[0]; !strings.HasPrefix(r.Error, "prompt too large") || r.RequestedTokens < 2000 || r.PromptTokens != 0 { // not usage
		t.Fatalf("record: %+v", r)
	}
	// A fallback without the limit takes the big prompt instead.
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[{"role":"user","content":"`+long+`"}]}`); resp.StatusCode != 200 {
		t.Fatalf("fallback should serve: %d %s", resp.StatusCode, body)
	}
	if n := backendByURL(t, e, "m", small.URL).requests.Load(); n != 0 {
		t.Fatalf("the limited backend must not see the oversized prompt: %d", n)
	}
	// Small prompts pass.
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"tight","messages":[{"role":"user","content":"hi"}]}`); resp.StatusCode != 200 {
		t.Fatalf("small prompt: %d", resp.StatusCode)
	}
}

// hangingStream sends one chunk, then nothing (a host that froze mid-answer).
func hangingStream(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			http.NotFound(w, r)
			return
		case "/v1/models":
			w.Write([]byte(`{"object":"list","data":[]}`))
			return
		}
		io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

func fastDownWatch(t *testing.T) {
	oq, oc := quietOnDown, quietCheck
	quietOnDown, quietCheck = 200*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { quietOnDown, quietCheck = oq, oc })
}

func TestStreamEndedWhenBackendGoesDown(t *testing.T) {
	fastDownWatch(t)
	up := hangingStream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	e.s.scraper.tick(true)
	st := e.s.router.Load().routes[0].Backends[0].eng.Load()
	go func() {
		time.Sleep(300 * time.Millisecond)
		e.s.scraper.markDown(st, time.Now(), "connection refused")
	}()
	t0 := time.Now()
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[]}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var sawErr bool
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		sawErr = sawErr || strings.Contains(sc.Text(), `"code":"upstream_down"`)
	}
	resp.Body.Close()
	if d := time.Since(t0); d > 3*time.Second {
		t.Fatalf("stream should end soon after the backend is marked down, took %s", d)
	}
	if !sawErr {
		t.Fatal("client should get an in-band upstream_down error")
	}
	e.waitUsage(t, "alice", 1)
	if r := e.s.usage.Recent(1)[0]; !strings.HasPrefix(r.Error, "upstream down") {
		t.Fatalf("record: %+v", r)
	}
}

func TestFlowingStreamSurvivesDownSignal(t *testing.T) {
	fastDownWatch(t)
	up := sseUpstream(t, 40, 25*time.Millisecond, true) // data every 25ms for ~1s
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "m", Metrics: "off"}}}})
	e.s.scraper.attach()
	st := e.s.router.Load().routes[0].Backends[0].eng.Load()
	go func() {
		time.Sleep(200 * time.Millisecond)
		e.s.scraper.markDown(st, time.Now(), "connection refused") // a wrong health verdict
	}()
	streamUntil(t, e, func(string, int) bool { return false })
	if r := lastRecord(t, e); r.Error != "" {
		t.Fatalf("a stream still receiving data must not be cut: %+v", r)
	}
}

func TestWaitingRequestFailsOverWhenBackendGoesDown(t *testing.T) {
	fastDownWatch(t)
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Write([]byte(`{"object":"list","data":[]}`))
			return
		}
		io.ReadAll(r.Body) // like a real engine; the server only notices a hang-up after the body is read
		<-r.Context().Done()
	}))
	t.Cleanup(hang.Close)
	other := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: hang.URL + "/v1", Metrics: "off"}, {URL: other.URL + "/v1", Priority: 1}}}})
	e.s.scraper.tick(true)
	st := backendByURL(t, e, "m", hang.URL).eng.Load()
	go func() {
		time.Sleep(300 * time.Millisecond)
		e.s.scraper.markDown(st, time.Now(), "connection refused")
	}()
	t0 := time.Now()
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
	if resp.StatusCode != 200 || time.Since(t0) > 3*time.Second {
		t.Fatalf("should fail over to the other backend right after the down signal: %d %s after %s", resp.StatusCode, body, time.Since(t0))
	}
}

func TestBigPromptOutagesRule(t *testing.T) {
	now := time.Now()
	d1, d2 := now.Add(-3*time.Hour), now.Add(-time.Hour)
	recs := []Record{
		rec("orca", "omp", func(r *Record) { r.Time, r.PromptTokens = d1.Add(-2*time.Minute), 75149 }),
		rec("orca", "omp", func(r *Record) { r.Time, r.PromptTokens = d2.Add(-30*time.Second), 86150 }),
		rec("orca", "omp", func(r *Record) { r.Time, r.PromptTokens = now.Add(-2*time.Hour), 90000 }), // no outage after it
	}
	engs := map[string][]engineFacts{"orca": {{Downs: []time.Time{d1}}}}
	// The second outage is only known from a fast-fail record (e.g. from before a restart).
	recs = append(recs, rec("orca", "omp", func(r *Record) {
		r.Time, r.Status = d2.Add(4*time.Minute), 503
		r.Error = "backend 192.0.2.49:9000 is down since " + d2.Local().Format("15:04:05") + " (context deadline exceeded)"
	}))
	got := findInsight(advise(adviceInput{now: now, models: []ModelConfig{{Name: "orca"}}, records: recs, engines: engs}), "big_prompt_outages")
	if got == nil || got.Action == nil {
		t.Fatalf("two outages after big prompts should fire: %+v", got)
	}
	// 0.8 x 75,149 = 60,119 -> rounded down to 4,096s = 57,344
	if got.Action.Patch["max_prompt_tokens"] != int64(57344) || len(got.Evidence) != 2 {
		t.Fatalf("suggested limit/evidence: %+v %v", got.Action, got.Evidence)
	}
	// Quiet once a limit at or below the suggestion is set.
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{{Name: "orca", MaxPromptTokens: 50000}}, records: recs, engines: engs}), "big_prompt_outages") != nil {
		t.Fatal("should be quiet with a prompt limit in place")
	}
	// One outage alone isn't a pattern.
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{{Name: "orca"}}, records: recs[:3], engines: engs}), "big_prompt_outages") != nil {
		t.Fatal("a single outage should not fire")
	}
	// Rejections by the limit are reported.
	rej := rec("orca", "omp", func(r *Record) {
		r.Status, r.Error, r.PromptTokens = 400, "prompt too large: ~86150 tokens > max_prompt_tokens 57344", 86150
	})
	if g := findInsight(advise(adviceInput{now: now, models: []ModelConfig{{Name: "orca", MaxPromptTokens: 57344}}, records: []Record{rej}}), "prompt_limit"); g == nil || !strings.Contains(g.Detail, "57,344") {
		t.Fatalf("prompt_limit insight: %+v", g)
	}
}

func TestRefusedConnectionMarksBackendDownAtOnce(t *testing.T) {
	up := httptest.NewServer(newMockHandler([]string{"up-model"}, 0))
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model", Metrics: "off"}}}})
	e.s.scraper.tick(true)
	st := e.s.router.Load().routes[0].Backends[0].eng.Load()
	if st.isDown() {
		t.Fatal("backend should start healthy")
	}
	up.Close() // the engine dies between health checks
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`); resp.StatusCode != 502 {
		t.Fatalf("first request after the crash discovers it: %d", resp.StatusCode)
	}
	if !st.isDown() {
		t.Fatal("a refused connection on a real request should mark the backend down immediately")
	}
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
	if resp.StatusCode != 503 || !strings.Contains(body, "backend_down") {
		t.Fatalf("the next request should fail fast without waiting for a health check: %d %s", resp.StatusCode, body)
	}
}

func TestWallTimeUsesMonotonicClock(t *testing.T) {
	if !wallTime(time.Time{}).IsZero() {
		t.Fatal("zero stays zero")
	}
	t0 := time.Now()
	time.Sleep(20 * time.Millisecond)
	if d := wallTime(t0).Sub(t0); d < -5*time.Millisecond || d > 5*time.Millisecond {
		t.Fatalf("without a clock jump wallTime is the original time: off by %s", d)
	}
	// A real wall-clock jump can't be staged in-process; what matters is that
	// wallTime is anchored to the monotonic elapsed time, which a jump can't move.
	if got := time.Since(wallTime(t0)); got < 15*time.Millisecond || got > time.Second {
		t.Fatalf("elapsed since wallTime(t) should be the real elapsed time: %s", got)
	}
}
