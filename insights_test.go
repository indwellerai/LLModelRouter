package main

import (
	"context"
	"encoding/json"
	"fmt"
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
	"unsafe"
)

func findInsight(ins []Insight, rule string) *Insight {
	for i := range ins {
		if ins[i].Rule == rule {
			return &ins[i]
		}
	}
	return nil
}

func rec(model, user string, mut func(*Record)) Record {
	r := Record{Time: time.Now().Add(-time.Hour), Model: model, User: user, Endpoint: "/chat/completions", Status: 200, Stream: true, Backend: "http://b/v1"}
	if mut != nil {
		mut(&r)
	}
	return r
}

func repeat(n int, r Record) []Record {
	out := make([]Record, n)
	for i := range out {
		out[i] = r
	}
	return out
}

func TestAdvisorRules(t *testing.T) {
	now := time.Now()
	m := ModelConfig{Name: "orca"}
	ctx := 160000.0
	waiting, idle := 2.0, 0.0
	cases := []struct {
		name    string
		in      adviceInput
		rule    string
		want    bool
		check   func(t *testing.T, ins *Insight)
		comment string
	}{
		{name: "runaway uncapped", rule: "runaway", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: append(repeat(3, rec("orca", "demo-app", func(r *Record) { r.CompletionTokens, r.LatencyMs = 31874, 1337520 })), rec("orca", "demo-app", nil))},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "crit" || ins.Action == nil || ins.Action.Kind != "model" || ins.Action.Patch["max_output_tokens"] != suggestedCap {
					t.Fatalf("want crit + ceiling action: %+v %+v", ins, ins.Action)
				}
			}},
		{name: "runaway suppressed when model caps", rule: "runaway", want: false,
			in: adviceInput{models: []ModelConfig{{Name: "orca", Defaults: map[string]json.RawMessage{"max_tokens": json.RawMessage("8192")}}}, records: repeat(3, rec("orca", "u", func(r *Record) { r.CompletionTokens = 30000 }))}},
		{name: "runaway counts large client caps despite a default", rule: "runaway", want: true,
			in: adviceInput{models: []ModelConfig{{Name: "orca", Defaults: map[string]json.RawMessage{"max_tokens": json.RawMessage("8192")}}}, records: []Record{rec("orca", "omp", func(r *Record) { r.MaxTokens, r.CompletionTokens = 32768, 25171 })}}},
		{name: "runaway suppressed by a ceiling", rule: "runaway", want: false,
			in: adviceInput{models: []ModelConfig{{Name: "orca", MaxOutputTokens: 8192}}, records: []Record{rec("orca", "omp", func(r *Record) { r.MaxTokens, r.CompletionTokens = 32768, 25171 })}}},
		{name: "timeouts (legacy transport error)", rule: "timeouts", want: true,
			in: adviceInput{models: []ModelConfig{{Name: "flash"}}, records: repeat(3, rec("flash", "demo-app", func(r *Record) {
				r.Model, r.Status, r.Stream, r.LatencyMs = "flash", 502, false, 600004
				r.Error = `Post "http://192.0.2.10:8000/v1/chat/completions": net/http: timeout awaiting response headers`
			}))},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "crit" || ins.Action == nil || ins.Action.Kind != "model" || !strings.Contains(strings.Join(ins.Evidence, " "), "3 of 3 non-streamed") {
					t.Fatalf("timeouts insight: %+v", ins)
				}
			}},
		{name: "timeouts suppressed by a ceiling", rule: "timeouts", want: false,
			in: adviceInput{models: []ModelConfig{{Name: "flash", MaxOutputTokens: 4096}}, records: []Record{rec("flash", "u", func(r *Record) {
				r.Status, r.Error, r.TokensUnknown = 504, "upstream timeout: no response within 10m0s", true
			})}}},
		{name: "runaway ignores capped requests", rule: "runaway", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: repeat(3, rec("orca", "u", func(r *Record) { r.MaxTokens, r.LatencyMs = 4096, 900000 }))}},
		{name: "length share from records", rule: "length", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: append(repeat(8, rec("orca", "u", func(r *Record) { r.Finish = "stop" })), repeat(3, rec("orca", "u", func(r *Record) { r.Finish, r.MaxTokens = "length", 2048 }))...)},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(strings.Join(ins.Evidence, " "), "3 of 11") || !strings.Contains(strings.Join(ins.Evidence, " "), "2,048") {
					t.Fatalf("evidence: %v", ins.Evidence)
				}
			}},
		{name: "length share from vLLM engine", rule: "length", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: map[string][]engineFacts{"orca": {{Snap: EngineSnapshot{Engine: "vllm", Finished: map[string]float64{"stop": 17, "length": 5}}}}}}},
		{name: "length below threshold", rule: "length", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: append(repeat(19, rec("orca", "u", func(r *Record) { r.Finish = "stop" })), rec("orca", "u", func(r *Record) { r.Finish = "length" }))}},
		{name: "repetition from engine", rule: "repetition", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: map[string][]engineFacts{"orca": {{Snap: EngineSnapshot{Engine: "llamacpp", Finished: map[string]float64{"repetition": 2}}}}}},
			check: func(t *testing.T, ins *Insight) {
				if ins.Action == nil || ins.Action.Patch["repeat_penalty"] == nil {
					t.Fatalf("llama.cpp should get repeat_penalty: %+v", ins.Action)
				}
			}},
		{name: "context near full", rule: "context", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: []Record{rec("orca", "demo-app", func(r *Record) { r.PromptTokens, r.CompletionTokens = 101005, 26905 })},
				engines: map[string][]engineFacts{"orca": {{Snap: EngineSnapshot{Engine: "llamacpp", ContextLen: &ctx}}}}},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "warn" || ins.User != "demo-app" {
					t.Fatalf("127,910/160,000 = 80%% should warn: %+v", ins)
				}
			}},
		{name: "context fine", rule: "context", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: []Record{rec("orca", "u", func(r *Record) { r.PromptTokens = 40000 })},
				engines: map[string][]engineFacts{"orca": {{Snap: EngineSnapshot{ContextLen: &ctx}}}}}},
		{name: "client timeout cluster", rule: "client_timeout", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: []Record{
				rec("orca", "demo-app", func(r *Record) { r.Error, r.LatencyMs = "client disconnected", 600100 }),
				rec("orca", "demo-app", func(r *Record) { r.Error, r.LatencyMs = "client disconnected", 615515 }),
				rec("orca", "demo-app", func(r *Record) { r.Error, r.LatencyMs = "client disconnected", 601000 }),
				rec("orca", "demo-app", func(r *Record) { r.Error, r.LatencyMs = "client disconnected", 5000 }),
			}},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Detail, "3 times after about 10m0s") {
					t.Fatalf("detail: %s", ins.Detail)
				}
			}},
		{name: "scattered disconnects are not a timeout", rule: "client_timeout", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: []Record{
				rec("orca", "u", func(r *Record) { r.Error, r.LatencyMs = "client disconnected", 40000 }),
				rec("orca", "u", func(r *Record) { r.Error, r.LatencyMs = "client disconnected", 90000 }),
				rec("orca", "u", func(r *Record) { r.Error, r.LatencyMs = "client disconnected", 300000 }),
			}}},
		{name: "slow non-streamed", rule: "slow_nonstream", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: repeat(3, rec("orca", "u", func(r *Record) { r.Stream, r.LatencyMs = false, 79097 }))}},
		{name: "backend tool-call errors", rule: "backend_errors", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: repeat(2, rec("orca", "demo-app", func(r *Record) {
				r.Status, r.Error = 400, `{"error":{"message":"tool_choice=\"required\" requires --tool-call-parser to be set","type":"BadRequestError","param":nu…`
			}))},
			check: func(t *testing.T, ins *Insight) {
				if ins.Title != "Tool calling isn't enabled on the backend" || !strings.Contains(ins.Detail, `tool_choice="required" requires --tool-call-parser`) {
					t.Fatalf("hint/message: %+v", ins)
				}
			}},
		{name: "router-made 4xx are not backend errors", rule: "backend_errors", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: repeat(3, rec("orca", "u", func(r *Record) { r.Status, r.Backend, r.Error = 429, "", "quota" }))}},
		{name: "outage without fallback", rule: "no_fallback", want: true,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: map[string][]engineFacts{"orca": {{LastDown: now.Add(-time.Hour)}}}}},
		{name: "fallback configured", rule: "no_fallback", want: false,
			in: adviceInput{now: now, models: []ModelConfig{{Name: "orca", Fallbacks: []string{"x"}}}, engines: map[string][]engineFacts{"orca": {{LastDown: now.Add(-time.Hour)}}}}},
		{name: "outage without alerts", rule: "no_alerts", want: true,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: map[string][]engineFacts{"orca": {{Snap: EngineSnapshot{Health: "down"}}}}}},
		{name: "alerts configured", rule: "no_alerts", want: false,
			in: adviceInput{now: now, alerts: true, models: []ModelConfig{m}, engines: map[string][]engineFacts{"orca": {{Snap: EngineSnapshot{Health: "down"}}}}}},
		{name: "llama.cpp slots saturated", rule: "slots", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: map[string][]engineFacts{"orca": {{URL: "http://h:9000", Snap: EngineSnapshot{Engine: "llamacpp"},
				Hist: append(repeat2(10, HistPoint{Waiting: &waiting}), repeat2(20, HistPoint{Waiting: &idle})...)}}}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.in.now.IsZero() {
				c.in.now = now
			}
			got := findInsight(advise(c.in), c.rule)
			if (got != nil) != c.want {
				t.Fatalf("rule %s fired=%v, want %v: %+v", c.rule, got != nil, c.want, got)
			}
			if got != nil && c.check != nil {
				c.check(t, got)
			}
		})
	}
}

func repeat2(n int, p HistPoint) []HistPoint {
	out := make([]HistPoint, n)
	for i := range out {
		out[i] = p
	}
	return out
}

func TestFinishAndMaxTokensRecorded(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model"}},
		Defaults: map[string]json.RawMessage{"max_tokens": json.RawMessage("3")}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[{"role":"user","content":"a fairly long question here"}]}`)
	e.waitUsage(t, "alice", 1)
	if r := e.s.usage.Recent(1)[0]; r.Finish != "length" || r.MaxTokens != 3 {
		t.Fatalf("non-stream: want finish=length max_tokens=3: %+v", r)
	}
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true,"max_tokens":500,"messages":[{"role":"user","content":"hi"}]}`)
	e.waitUsage(t, "alice", 2)
	if r := e.s.usage.Recent(1)[0]; r.Finish != "stop" || r.MaxTokens != 500 {
		t.Fatalf("stream: want finish=stop max_tokens=500: %+v", r)
	}
	if len(e.s.usage.fullWindow()) != 2 {
		t.Fatalf("window should hold today's records: %d", len(e.s.usage.fullWindow()))
	}
}

func TestContextLenScraped(t *testing.T) {
	for _, engine := range []string{"vllm", "llamacpp"} {
		_, srv := startMockEngine(t, engine)
		e := newTestEnv(t, oneBackend("m", srv.URL, "up-model"))
		e.s.scraper.tick(true)
		snap, _, _, _ := e.s.router.Load().routes[0].Backends[0].eng.Load().snapshot()
		if snap.ContextLen == nil || *snap.ContextLen != 32768 {
			t.Fatalf("%s: context_len should be scraped: %v", engine, snap.ContextLen)
		}
	}
}

func TestInsightsAPIAndDismiss(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "up-model"))
	for range 3 {
		e.s.usage.Record(rec("m", "alice", func(r *Record) { r.CompletionTokens, r.KeyID = 20000, "k" }))
	}
	_, body := e.do(t, "GET", "/admin/insights", adminKey, "")
	var res struct {
		Insights []Insight `json:"insights"`
		Snoozed  []Insight `json:"snoozed"`
	}
	json.Unmarshal([]byte(body), &res)
	ins := findInsight(res.Insights, "runaway")
	if ins == nil || ins.ID != "runaway:m" {
		t.Fatalf("runaway insight expected: %s", body)
	}
	if resp, b := e.do(t, "POST", "/admin/insights/runaway:m/dismiss", adminKey, ""); resp.StatusCode != 200 {
		t.Fatalf("dismiss: %d %s", resp.StatusCode, b)
	}
	_, body = e.do(t, "GET", "/admin/insights", adminKey, "")
	res.Insights, res.Snoozed = nil, nil
	json.Unmarshal([]byte(body), &res)
	if findInsight(res.Insights, "runaway") != nil || findInsight(res.Snoozed, "runaway") == nil {
		t.Fatalf("dismissed insight should move to snoozed: %s", body)
	}
	// Persisted: a fresh store reads it back; restore brings it back.
	if !newInsightStore(e.s.cfg.Load().DataDir).dismissed("runaway:m", time.Now()) {
		t.Fatal("dismissal should be saved to disk")
	}
	e.do(t, "POST", "/admin/insights/runaway:m/dismiss", adminKey, `{"restore":true}`)
	_, body = e.do(t, "GET", "/admin/insights", adminKey, "")
	res.Insights = nil
	json.Unmarshal([]byte(body), &res)
	if findInsight(res.Insights, "runaway") == nil {
		t.Fatalf("restored insight should be active again: %s", body)
	}
	if resp, _ := e.do(t, "GET", "/admin/insights", "", ""); resp.StatusCode != 401 {
		t.Fatal("insights must require admin auth")
	}
}

func TestAdviceAlertIsOptIn(t *testing.T) {
	if err := validateAlerts(&AlertsConfig{URL: "http://x/hook", Events: []string{"advice"}}); err != nil {
		t.Fatalf("advice should be a valid event: %v", err)
	}
	hook := &hookRecorder{}
	hs := httptestServer(t, hook)
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "up-model"))
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","alerts":{"url":"`+hs+`/hook"},"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1"}]}]}`)
	for range 3 {
		e.s.usage.Record(rec("m", "alice", func(r *Record) { r.CompletionTokens = 20000 }))
	}
	e.s.adviceAlerts()
	time.Sleep(100 * time.Millisecond)
	if n := hook.count(); n != 0 {
		t.Fatalf("advice alerts must be opt-in; got %d", n)
	}
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","alerts":{"url":"`+hs+`/hook","events":["advice"]},"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1"}]}]}`)
	e.s.adviceAlerts()
	// Other advice can fire too on the machine running the tests (a nearly
	// full disk on a CI box), so look for this one among whatever arrives.
	deadline := time.Now().Add(2 * time.Second)
	for {
		got := hook.wait(t, 1)
		if slices.ContainsFunc(got, func(b string) bool { return strings.Contains(b, "Runaway answers") }) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no runaway advice alert among: %v", got)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (h *hookRecorder) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.bodies)
}

func httptestServer(t *testing.T, h *hookRecorder) string {
	hs := httptest.NewServer(http.HandlerFunc(h.handler))
	t.Cleanup(hs.Close)
	return hs.URL
}

func TestOutputCeiling(t *testing.T) {
	var got []map[string]any
	var mu sync.Mutex
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b map[string]any
		json.NewDecoder(r.Body).Decode(&b)
		mu.Lock()
		got = append(got, b)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", MaxOutputTokens: 8192, Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "x"}}}})
	for _, body := range []string{
		`{"model":"m","max_tokens":32768,"messages":[]}`,
		`{"model":"m","max_completion_tokens":1024,"messages":[]}`,
		`{"model":"m","messages":[]}`,
	} {
		if resp, b := e.do(t, "POST", "/v1/chat/completions", e.token, body); resp.StatusCode != 200 {
			t.Fatalf("%d %s", resp.StatusCode, b)
		}
	}
	e.do(t, "POST", "/v1/responses", e.token, `{"model":"m","input":"hi"}`)
	e.waitUsage(t, "alice", 4)
	mu.Lock()
	defer mu.Unlock()
	if got[0]["max_tokens"] != 8192.0 {
		t.Fatalf("a larger client cap should be lowered to the ceiling: %v", got[0])
	}
	if got[1]["max_completion_tokens"] != nil || got[1]["max_tokens"] != 1024.0 {
		// Kept, in the field the backend reads (cap_field).
		t.Fatalf("a smaller client cap should be kept: %v", got[1])
	}
	if got[2]["max_tokens"] != 8192.0 {
		t.Fatalf("a request without a cap should get the ceiling: %v", got[2])
	}
	if got[3]["max_output_tokens"] != 8192.0 {
		t.Fatalf("Responses API should get max_output_tokens: %v", got[3])
	}
	recs := e.s.usage.Recent(4)
	var applied []string
	for _, r := range recs {
		applied = append(applied, r.Applied)
	}
	if !strings.Contains(strings.Join(applied, "|"), "ceiling max_tokens 32768→8192") || recs[len(recs)-1].MaxTokens != 8192 {
		t.Fatalf("records should show the ceiling: %v", applied)
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"a","max_output_tokens":-1,"backends":[{"url":"http://x/v1"}]}]}`)); err == nil {
		t.Fatal("negative ceiling accepted")
	}
}

func TestResponseHeaderTimeout(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done(): // the router cancels the request upstream
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(slow.Close)
	other := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: slow.URL + "/v1"}, {URL: other.URL + "/v1", Priority: 1}}}})
	cfg := *e.s.cfg.Load()
	cfg.HeaderSecs = 1
	e.s.storeConfig(&cfg)
	t0 := time.Now()
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
	if d := time.Since(t0); d > 3*time.Second {
		t.Fatalf("should give up after ~1s, took %s", d)
	}
	if resp.StatusCode != 504 || !strings.Contains(body, `"code":"upstream_timeout"`) || !strings.Contains(body, "stream: true") {
		t.Fatalf("want 504 upstream_timeout with a hint: %d %s", resp.StatusCode, body)
	}
	e.waitUsage(t, "alice", 1)
	r := e.s.usage.Recent(1)[0]
	if !r.TokensUnknown || !strings.HasPrefix(r.Error, "upstream timeout:") || r.Backend == "" {
		t.Fatalf("record should mark unknown tokens: %+v", r)
	}
	if n := backendByURL(t, e, "m", other.URL).requests.Load(); n != 0 {
		t.Fatalf("a timeout must not be retried on another backend (it would repeat the runaway): %d", n)
	}
}

// flashRecs replays the live example-chat pattern: complete answers of 6-12k
// tokens at ~47 tok/s before the ceiling, then two answers cut at 8,192.
func flashRecs(cuts int) []Record {
	var out []Record
	for _, ct := range []int64{5745, 5976, 8033, 10921, 12218, 12454, 709, 1522} {
		out = append(out, rec("flash", "demo-app", func(r *Record) {
			r.Stream, r.CompletionTokens, r.LatencyMs, r.Finish = false, ct, ct*1000/47, "stop"
		}))
	}
	for range cuts {
		out = append(out, rec("flash", "demo-app", func(r *Record) {
			r.Stream, r.CompletionTokens, r.LatencyMs, r.Finish, r.MaxTokens, r.Applied = false, 8192, 163903, "length", 8192, "ceiling max_tokens 8192"
		}))
	}
	return out
}

func TestCeilingTightRule(t *testing.T) {
	now := time.Now()
	flash := ModelConfig{Name: "flash", MaxOutputTokens: 8192}
	got := findInsight(advise(adviceInput{now: now, headerSecs: 600, models: []ModelConfig{flash}, records: flashRecs(2)}), "ceiling_tight")
	if got == nil || got.Action == nil || got.Action.Patch["max_output_tokens"] != int64(16384) || got.Action.Kind != "model" {
		t.Fatalf("want a raise-to-16,384 suggestion: %+v", got)
	}
	if !strings.Contains(strings.Join(got.Evidence, " "), "12,454") {
		t.Fatalf("evidence should cite the longest complete answer: %v", got.Evidence)
	}
	// One cut-off alone may be a loop the ceiling rightly stopped.
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{flash}, records: flashRecs(1)}), "ceiling_tight") != nil {
		t.Fatal("a single cut-off should not fire")
	}
	// Cut-offs with no long complete answers are loops: the ceiling is doing its job.
	loops := repeat(3, rec("flash", "u", func(r *Record) {
		r.Finish, r.MaxTokens, r.CompletionTokens, r.Applied = "length", 8192, 8192, "ceiling max_tokens 8192"
	}))
	loops = append(loops, repeat(5, rec("flash", "u", func(r *Record) { r.Finish, r.CompletionTokens, r.LatencyMs = "stop", 900, 20000 }))...)
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{flash}, records: loops}), "ceiling_tight") != nil {
		t.Fatal("cut-offs without long complete answers should not fire")
	}
	// A raise must finish before the response timeout (speed x 0.8 x 600s): at 30 tok/s
	// that's 14,400, so 12,288; at 12 tok/s it's 5,760, below the current ceiling, so
	// the advice is to stream instead.
	speed := func(tps int64) []Record {
		rs := flashRecs(2)
		for i := range rs {
			rs[i].LatencyMs = rs[i].CompletionTokens * 1000 / tps
		}
		return rs
	}
	if g := findInsight(advise(adviceInput{now: now, headerSecs: 600, models: []ModelConfig{flash}, records: speed(30)}), "ceiling_tight"); g == nil || g.Action == nil || g.Action.Patch["max_output_tokens"] != int64(12288) || !strings.Contains(g.Suggestion, "need the client to stream") {
		t.Fatalf("30 tok/s should get the largest step that ends in time (12,288): %+v", g)
	}
	if g := findInsight(advise(adviceInput{now: now, headerSecs: 600, models: []ModelConfig{flash}, records: speed(12)}), "ceiling_tight"); g == nil || g.Action != nil || !strings.Contains(g.Suggestion, "stream") {
		t.Fatalf("12 tok/s can't fit more than the ceiling in 10 min: want streaming advice, no action: %+v", g)
	}
	// Ceiling-caused cut-offs don't also raise the generic token-limit advice.
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{flash}, records: flashRecs(12)}), "length") != nil {
		t.Fatal("length rule should ignore the router's own ceiling cut-offs")
	}
}

func TestRaisedCeilingKeepsRunawayAdviceQuiet(t *testing.T) {
	// After raising to 16,384 (> the 16,000 runaway size), old uncapped
	// timeouts in the window must not bring the runaway/timeout advice back:
	// at ~47 tok/s, 16,384 tokens end well within the 10-minute timeout.
	recs := flashRecs(2)
	recs = append(recs, rec("flash", "demo-app", func(r *Record) {
		r.Status, r.Stream, r.LatencyMs, r.Error = 502, false, 600004, "net/http: timeout awaiting response headers"
	}), rec("flash", "demo-app", func(r *Record) { r.CompletionTokens, r.LatencyMs = 31874, 1337520 }))
	ins := advise(adviceInput{now: time.Now(), headerSecs: 600, models: []ModelConfig{{Name: "flash", MaxOutputTokens: 16384}}, records: recs})
	for _, rule := range []string{"runaway", "timeouts", "ceiling_tight"} {
		if findInsight(ins, rule) != nil {
			t.Fatalf("%s should be quiet with a safe 16,384 ceiling: %+v", rule, findInsight(ins, rule))
		}
	}
	if safeCeiling(47, 600) != 22560 || safeCeiling(0, 600) != runawayTokens {
		t.Fatalf("safeCeiling: %d %d", safeCeiling(47, 600), safeCeiling(0, 600))
	}
}

// liveTail replays the live non-streamed example-chat distribution at a 16,384
// ceiling: lengths thin out (51 at 8-12k, 10 at 12-14k, 5 at 14-16k) while
// cut-offs pile up at the ceiling.
func liveTail(cuts int, extraNear int) []Record {
	var out []Record
	add := func(n int, tokens int64) {
		for range n {
			out = append(out, rec("flash", "demo-app", func(r *Record) {
				r.Stream, r.CompletionTokens, r.LatencyMs, r.Finish = false, tokens, tokens*1000/50, "stop"
			}))
		}
	}
	add(30, 5000)
	add(20, 10000)
	add(10, 13000)
	add(1, 14355)
	add(4, 15600)
	add(extraNear, 16000)
	for range cuts {
		out = append(out, rec("flash", "demo-app", func(r *Record) {
			r.Stream, r.CompletionTokens, r.LatencyMs, r.Finish, r.MaxTokens, r.Applied = false, 16384, 290000, "length", 16384, "ceiling max_tokens 16384"
		}))
	}
	return out
}

func TestCeilingLoopsVersusLongAnswers(t *testing.T) {
	now := time.Now()
	flash := ModelConfig{Name: "flash", MaxOutputTokens: 16384}
	engs := map[string][]engineFacts{"flash": {{Snap: EngineSnapshot{Engine: "vllm"}}}}
	// Live case: 24 cut-offs vs 5 finishes in the top 15% -> loops.
	ins := advise(adviceInput{now: now, headerSecs: 600, models: []ModelConfig{flash}, records: liveTail(24, 0), engines: engs})
	loops := findInsight(ins, "ceiling_loops")
	if loops == nil || findInsight(ins, "ceiling_tight") != nil {
		t.Fatalf("24 cut-offs against 5 near-ceiling finishes should be called loops, not a tight ceiling: %+v", ins)
	}
	if loops.Action == nil || loops.Action.Kind != "defaults" || loops.Action.Patch["repetition_penalty"] != 1.05 || !strings.Contains(loops.Suggestion, "Keep the ceiling") {
		t.Fatalf("loops advice should keep the ceiling and add a repetition penalty: %+v %+v", loops, loops.Action)
	}
	if !strings.Contains(strings.Join(loops.Evidence, " "), "5 finished between 13,926 and 16,384") {
		t.Fatalf("evidence: %v", loops.Evidence)
	}
	// Many answers finishing just below the ceiling -> a real tail: raise-path advice instead.
	tail := advise(adviceInput{now: now, headerSecs: 600, models: []ModelConfig{flash}, records: liveTail(6, 10), engines: engs})
	if findInsight(tail, "ceiling_loops") != nil || findInsight(tail, "ceiling_tight") == nil {
		t.Fatalf("6 cut-offs against 15 near-ceiling finishes is a tail of long answers: %+v", tail)
	}
	// llama.cpp gets its own parameter; an existing penalty means no action.
	ll := map[string][]engineFacts{"flash": {{Snap: EngineSnapshot{Engine: "llamacpp"}}}}
	if g := findInsight(advise(adviceInput{now: now, models: []ModelConfig{flash}, records: liveTail(24, 0), engines: ll}), "ceiling_loops"); g == nil || g.Action.Patch["repeat_penalty"] != 1.1 {
		t.Fatalf("llama.cpp should get repeat_penalty: %+v", g)
	}
	withPen := ModelConfig{Name: "flash", MaxOutputTokens: 16384, Defaults: map[string]json.RawMessage{"repetition_penalty": json.RawMessage("1.05")}}
	if g := findInsight(advise(adviceInput{now: now, models: []ModelConfig{withPen}, records: liveTail(24, 0), engines: engs}), "ceiling_loops"); g == nil || g.Action != nil || !strings.Contains(g.Suggestion, "thinking off") {
		t.Fatalf("with a penalty already set, advise thinking off/temperature and offer no action: %+v", g)
	}
}

func TestLengthRuleIgnoresEngineCounterWithCeiling(t *testing.T) {
	engs := map[string][]engineFacts{"flash": {{Snap: EngineSnapshot{Engine: "vllm", Finished: map[string]float64{"stop": 15, "length": 2}}}}}
	if findInsight(advise(adviceInput{now: time.Now(), models: []ModelConfig{{Name: "flash", MaxOutputTokens: 16384}}, engines: engs}), "length") != nil {
		t.Fatal("with a ceiling, the engine's length counter (which includes ceiling cut-offs) must not raise length advice")
	}
	if findInsight(advise(adviceInput{now: time.Now(), models: []ModelConfig{{Name: "flash"}}, engines: engs}), "length") == nil {
		t.Fatal("without a ceiling the engine counter still counts")
	}
}

func TestAdvisorWindowCapped(t *testing.T) {
	old := maxWindow
	maxWindow = 100
	t.Cleanup(func() { maxWindow = old })
	u, _ := openUsage(t.TempDir())
	defer u.Close()
	for range 500 {
		u.Record(Record{Time: time.Now(), User: "x"})
	}
	if n := len(u.Window()); n > 100+100/8 {
		t.Fatalf("window holds %d records, cap 100", n)
	}
}

func TestRequestFacts(t *testing.T) {
	var req map[string]json.RawMessage
	json.Unmarshal([]byte(`{"model":"m","temperature":0,"tools":[{"type":"function"}],"tool_choice":"required","messages":[{"role":"user","content":"hi"}]}`), &req)
	var a, b Record
	requestFacts(req, &a)
	if !a.Tools || !a.ToolRequired || !a.Greedy || a.ReqHash == "" {
		t.Fatalf("request facts: %+v", a)
	}
	req = nil
	json.Unmarshal([]byte(`{"model":"other","temperature":0.7,"tool_choice":{"type":"function","function":{"name":"f"}},"messages":[{"role":"user","content":"hi"}]}`), &req)
	requestFacts(req, &b)
	if b.Greedy || !b.ToolRequired || b.Tools || b.ReqHash != a.ReqHash {
		t.Fatalf("same messages should hash the same, named tool_choice is required: %+v vs %+v", b, a)
	}
	var c Record
	req = nil
	json.Unmarshal([]byte(`{"model":"m","tool_choice":"auto","tools":[],"messages":[{"role":"user","content":"hello"}]}`), &req)
	requestFacts(req, &c)
	if c.Tools || c.ToolRequired || c.ReqHash == a.ReqHash {
		t.Fatalf("empty tools/auto choice/different messages: %+v", c)
	}
}

func TestAnswerTally(t *testing.T) {
	cases := []struct {
		name   string
		events []string
		check  func(r Record) bool
	}{
		{"text", []string{`data: {"choices":[{"delta":{"content":""}}]}`, `data: {"choices":[{"delta":{"content":"hi"}}]}`},
			func(r Record) bool { return !r.NoContent && r.ReasoningTokens == 0 }},
		{"reasoning only", []string{`data: {"choices":[{"delta":{"reasoning_content":"hmm"}}]}`, `data: {"choices":[{"delta":{"reasoning_content":"ok"}}]}`, `data: {"choices":[{"delta":{"content":""},"finish_reason":"stop"}]}`},
			func(r Record) bool { return r.NoContent && r.ReasoningTokens == 2 }},
		{"tool call", []string{`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f"}}]}}]}`},
			func(r Record) bool { return !r.NoContent && !r.ToolText }},
		{"tool text", []string{`data: {"choices":[{"delta":{"content":"<tool_call>"}}]}`, `data: {"choices":[{"delta":{"content":"{\"name\":\"f\"}"}}]}`},
			func(r Record) bool { return !r.NoContent && r.ToolText }},
		{"tool text, JSON-escaped", []string{"data: {\"choices\":[{\"delta\":{\"content\":\"\\u003ctool_call\\u003e\"}}]}"},
			func(r Record) bool { return r.ToolText }},
		{"responses reasoning delta", []string{`data: {"type":"response.reasoning_text.delta","delta":"think"}`},
			func(r Record) bool { return r.NoContent && r.ReasoningTokens == 1 }},
	}
	for _, c := range cases {
		var a answerTally
		for _, ev := range c.events {
			a.event([]byte(ev + "\n\n"))
		}
		r := Record{CompletionTokens: 10}
		a.apply(&r)
		if !c.check(r) {
			t.Errorf("%s: %+v (tally %+v)", c.name, r, a)
		}
	}
}

func TestAnswerFactsNonStream(t *testing.T) {
	var r Record
	answerFacts([]byte(`{"choices":[{"message":{"content":"","reasoning_content":"`+strings.Repeat("x", 400)+`"},"finish_reason":"length"}]}`), &r)
	if !r.NoContent || r.ReasoningTokens != 100 {
		t.Fatalf("reasoning-only: %+v", r)
	}
	r = Record{}
	answerFacts([]byte(`{"choices":[{"message":{"content":null,"tool_calls":[{"id":"1"}]},"finish_reason":"tool_calls"}]}`), &r)
	if r.NoContent {
		t.Fatalf("tool call is an answer: %+v", r)
	}
	r = Record{}
	answerFacts([]byte(`{"output":[{"type":"reasoning","content":[{"text":"abcd"}]},{"type":"message","content":[{"text":"<tool_call>{}</tool_call>"}]}]}`), &r)
	if r.NoContent || !r.ToolText || r.ReasoningTokens != 1 {
		t.Fatalf("responses output: %+v", r)
	}
}

func TestUsageDetailsAndTimings(t *testing.T) {
	var r Record
	inspectEvent([]byte(`data: {"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":50,"total_tokens":150,"prompt_tokens_details":{"cached_tokens":0},"completion_tokens_details":{"reasoning_tokens":30}}}`+"\n\n"), &r, false)
	if r.CachedTokens == nil || *r.CachedTokens != 0 || r.ReasoningTokens != 30 {
		t.Fatalf("usage details (cached 0 is still reported): %+v", r)
	}
	r = Record{}
	inspectEvent([]byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":5,"total_tokens":105},"timings":{"cache_n":80}}`+"\n\n"), &r, false)
	if r.CachedTokens == nil || *r.CachedTokens != 80 {
		t.Fatalf("llama.cpp timings.cache_n: %+v", r)
	}
}

func TestProxyRecordsAnswerFacts(t *testing.T) {
	_, v := startMockEngine(t, "vllm")
	e := newTestEnv(t, []ModelConfig{
		{Name: "think-empty", Backends: []BackendConfig{{URL: v.URL + "/v1", Model: "think-empty"}}},
		{Name: "tooltext", Backends: []BackendConfig{{URL: v.URL + "/v1", Model: "tooltext"}}},
	})
	for i, stream := range []bool{false, true} {
		e.do(t, "POST", "/v1/chat/completions", e.token, fmt.Sprintf(`{"model":"think-empty","stream":%v,"temperature":0,"messages":[{"role":"user","content":"a b c d e"}]}`, stream))
		e.waitUsage(t, "alice", int64(2*i+1))
		r := e.s.usage.Recent(1)[0]
		if !r.NoContent || r.ReasoningTokens == 0 || r.CachedTokens == nil || *r.CachedTokens != 2 || !r.Greedy || r.ReqHash == "" {
			t.Fatalf("stream=%v empty reasoning answer: %+v", stream, r)
		}
		e.do(t, "POST", "/v1/chat/completions", e.token, fmt.Sprintf(`{"model":"tooltext","stream":%v,"tools":[{"type":"function","function":{"name":"lookup"}}],"messages":[{"role":"user","content":"x"}]}`, stream))
		e.waitUsage(t, "alice", int64(2*i+2))
		r = e.s.usage.Recent(1)[0]
		if !r.ToolText || !r.Tools || r.NoContent {
			t.Fatalf("stream=%v tool text: %+v", stream, r)
		}
	}
}

func TestOutageLogPersistsAndMerges(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "outages.jsonl")
	l := openOutageLog(path)
	t0 := time.Now().Add(-3 * time.Hour)
	o := &openOutage{start: t0, cause: "refused"}
	o.see("connection refused", t0)
	o.see("connection refused", t0.Add(time.Hour))
	l.add(o.close("http://a/v1", t0.Add(time.Hour), true)) // router stopped while it was down
	o2 := &openOutage{start: t0.Add(time.Hour + 5*time.Minute), cause: "refused"}
	o2.see("connection refused", o2.start)
	o2.see("loading model", o2.start.Add(time.Minute))
	l.add(o2.close("http://a/v1", t0.Add(2*time.Hour), false))
	l.add(Outage{Backend: "http://a/v1", Start: time.Now().Add(-10 * 24 * time.Hour), End: time.Now().Add(-9 * 24 * time.Hour), Cause: "timeout"})
	l.flush() // written by the log's own goroutine

	l2 := openOutageLog(path)
	list := l2.forBackend("http://a/v1")
	if len(list) != 2 {
		t.Fatalf("old outage should be pruned on load: %+v", list)
	}
	m := mergeOutages(list)
	if len(m) != 1 || m[0].Open || !m[0].Loading || m[0].Duration() < 2*time.Hour-time.Second {
		t.Fatalf("open outage should join the next one: %+v", m)
	}
	if m[0].LoadingMs != (54 * time.Minute).Milliseconds() {
		t.Fatalf("loading time is from the first loading answer to up: %v", time.Duration(m[0].LoadingMs)*time.Millisecond)
	}
	if ref := time.Duration(m[0].RefusedMs) * time.Millisecond; ref < 2*time.Hour-time.Second {
		t.Fatalf("refused across the router restart: %v", ref)
	}
	l2.flush()
	data, _ := os.ReadFile(path)
	if strings.Count(string(data), "\n") != 2 {
		t.Fatalf("file should be rewritten without the old entry: %s", data)
	}
}

func TestScraperRecordsOutagesLoadingAndSkew(t *testing.T) {
	var loading, skewed bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if skewed {
			w.Header().Set("Date", time.Now().Add(2*time.Minute).UTC().Format(http.TimeFormat))
		}
		if loading {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"error":{"code":503,"message":"Loading model","type":"unavailable_error"}}`)
			return
		}
		if r.URL.Path == "/metrics" {
			fmt.Fprint(w, "vllm:num_requests_running 0\nvllm:num_requests_waiting 0\nvllm:num_preemptions_total 7\n")
			return
		}
		fmt.Fprint(w, `{"data":[]}`)
	}))
	defer srv.Close()
	e := newTestEnv(t, oneBackend("m", srv.URL, "x"))
	sc := e.s.scraper
	sc.tick(true)
	st := sc.attach()[0]
	snap, _, _, _ := st.facts()
	if snap.Health != "up" || snap.Preemptions == nil || *snap.Preemptions != 7 {
		t.Fatalf("up with preemptions: %+v", snap)
	}
	loading = true
	sc.tick(true)
	snap, _, _, _ = st.facts()
	if snap.Health != "down" || snap.Error != "loading model" {
		t.Fatalf("loading should be down: %+v", snap)
	}
	if kind := st.kind; kind != "vllm" {
		t.Fatalf("a loading server must keep its engine kind, got %q", kind)
	}
	loading, skewed = false, true
	sc.tick(true)
	sc.tick(true) // two good checks bring a down server back
	snap, _, _, _ = st.facts()
	if snap.Health != "up" || snap.ClockSkew == nil || *snap.ClockSkew < 100 {
		t.Fatalf("skew: %+v", snap)
	}
	list := e.s.outages.forBackend(st.apiURL)
	if len(list) != 1 || list[0].Cause != "loading" || !list[0].Loading || list[0].Open {
		t.Fatalf("outage log: %+v", list)
	}
}

func TestRateBaseline(t *testing.T) {
	u := &Usage{days: map[aggKey]*Agg{}, lastUsed: map[string]time.Time{}, keyDays: map[string]map[string]int64{}}
	now := time.Now()
	add := func(ago time.Duration, rate float64, prompt int64) {
		r := Record{Time: now.Add(-ago), Model: "m", Status: 200, Stream: true, TTFTMs: 500, CompletionTokens: 1000, PromptTokens: prompt}
		r.LatencyMs = r.TTFTMs + int64(1000/rate*1000)
		u.add(&r)
	}
	for d := 1; d <= 5; d++ {
		for i := 0; i < 10; i++ {
			add(time.Duration(d)*24*time.Hour+time.Hour, 47, 3000)
		}
	}
	for i := 0; i < 25; i++ {
		add(time.Hour, 38, 3100)
	}
	b := u.RateBaseline("m", now)
	if b.BeforeDays < 4 || b.BeforeN != 50 || b.RecentN != 25 || b.Recent > 39 || b.Before < 46 || b.Largest != 4100 {
		t.Fatalf("baseline: %+v", b)
	}
	in := adviceInput{now: now, models: []ModelConfig{{Name: "m"}}, baselines: map[string]rateBaseline{"m": b}}
	if ins := findInsight(advise(in), "decode_drift"); ins == nil || ins.Severity != "warn" {
		t.Fatalf("drift: %+v", ins)
	}
	b.RecentPrompt = 9000 // longer contexts explain it
	in.baselines["m"] = b
	if ins := findInsight(advise(in), "decode_drift"); ins == nil || ins.Severity != "info" || !strings.Contains(ins.Detail, "prompts also got much longer") {
		t.Fatalf("drift with grown prompts: %+v", ins)
	}
}

func TestOpsFacts(t *testing.T) {
	dir := t.TempDir()
	var o opsState
	o.startWall = time.Now()
	f := o.facts(dir)
	if !f.BackupAt.IsZero() || f.ClockJump != 0 {
		t.Fatalf("fresh: %+v", f)
	}
	if _, _, ok := diskSpace(dir); ok && f.DiskTotal == 0 {
		t.Fatalf("disk: %+v", f)
	}
	os.WriteFile(filepath.Join(dir, "last-backup.json"), []byte(`{"time":"2026-10-01T03:00:00Z","file":"/b/x.tgz"}`), 0o600)
	f = o.facts(dir)
	if f.BackupAt.IsZero() || f.BackupFile != "/b/x.tgz" {
		t.Fatalf("backup marker: %+v", f)
	}
}

func TestAdvisorRules013(t *testing.T) {
	now := time.Now()
	m := ModelConfig{Name: "flash"}
	big := func(cached *int64) Record {
		return rec("flash", "omp", func(r *Record) { r.PromptTokens, r.TTFTMs, r.CachedTokens = 40000, 18000, cached })
	}
	vllm := func(mut func(e *engineFacts)) map[string][]engineFacts {
		e := engineFacts{URL: "http://192.0.2.25:8000/v1", Snap: EngineSnapshot{Engine: "vllm", Health: "up"}}
		if mut != nil {
			mut(&e)
		}
		return map[string][]engineFacts{"flash": {e}}
	}
	refused := func(start time.Time, d time.Duration, open bool) Outage {
		return Outage{Backend: "http://192.0.2.25:8000/v1", Start: start, End: start.Add(d), Cause: "refused", RefusedMs: d.Milliseconds(), Open: open}
	}
	ok := func(n int, mut func(i int, r *Record)) []Record {
		out := make([]Record, n)
		for i := range out {
			out[i] = rec("flash", "omp", func(r *Record) { r.Finish = "stop"; r.CompletionTokens = 200 })
			if mut != nil {
				mut(i, &out[i])
			}
		}
		return out
	}
	cases := []struct {
		name  string
		in    adviceInput
		rule  string
		want  bool
		check func(t *testing.T, ins *Insight)
	}{
		{name: "cache misses from per-request numbers", rule: "cache_miss", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(nil), records: repeat(6, big(i64(512)))},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Evidence[0], "1%") || strings.Contains(ins.Suggestion, "enable-prompt-tokens-details") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "cache hits are fine", rule: "cache_miss", want: false,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(nil), records: repeat(6, big(i64(36000)))}},
		{name: "cache misses from engine history, hint prompt details", rule: "cache_miss", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: repeat(6, big(nil)), engines: vllm(func(e *engineFacts) {
				e.Hist = hist(30, func(_ int, p *HistPoint) { p.Prefix, p.Prompt = f64(0.05), f64(2000) })
			})},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Suggestion, "enable-prompt-tokens-details") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "cache misses across two backends: affinity fix", rule: "cache_miss", want: true,
			in: adviceInput{models: []ModelConfig{func() ModelConfig {
				two := m
				two.Backends = []BackendConfig{{URL: "http://192.0.2.25:8000/v1"}, {URL: "http://192.0.2.26:8000/v1"}}
				return two
			}()}, engines: vllm(nil), records: repeat(6, big(i64(512)))},
			check: func(t *testing.T, ins *Insight) {
				if ins.Action == nil || ins.Action.Kind != "model" || ins.Action.Patch["affinity"] != "prefix" || !strings.Contains(ins.Suggestion, "prefix affinity") {
					t.Fatalf("%+v %+v", ins, ins.Action)
				}
			}},
		{name: "cache misses with affinity on: no affinity fix", rule: "cache_miss", want: true,
			in: adviceInput{models: []ModelConfig{func() ModelConfig {
				two := m
				two.Affinity = "prefix"
				two.Backends = []BackendConfig{{URL: "http://192.0.2.25:8000/v1"}, {URL: "http://192.0.2.26:8000/v1"}}
				return two
			}()}, engines: vllm(nil), records: repeat(6, big(i64(512)))},
			check: func(t *testing.T, ins *Insight) {
				if ins.Action != nil {
					t.Fatalf("%+v", ins.Action)
				}
			}},
		{name: "few big prompts: no verdict", rule: "cache_miss", want: false,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(nil), records: repeat(4, big(i64(0)))}},
		{name: "preemptions rising", rule: "preemption", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Hist = hist(30, func(i int, p *HistPoint) { p.Preempt, p.KVCache = f64(float64(100+i)), f64(0.5) })
			})},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "crit" || !strings.Contains(ins.Suggestion, "max_concurrent") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "kv nearly full", rule: "preemption", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.MaxLoad = 4
				e.Hist = hist(30, func(i int, p *HistPoint) { p.Preempt, p.KVCache = f64(3), f64(0.95) })
			})},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "info" || strings.Contains(ins.Suggestion, "max_load") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "kv fine", rule: "preemption", want: false,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Hist = hist(30, func(i int, p *HistPoint) { p.Preempt, p.KVCache = f64(3), f64(0.6) })
			})}},
		{name: "vllm queueing", rule: "queueing", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Hist = hist(30, func(i int, p *HistPoint) { p.Waiting = f64(float64(i % 2)) })
			})}},
		{name: "server down for hours with nothing restarting it", rule: "unsupervised", want: true,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Outages = []Outage{refused(now.Add(-60*time.Hour), 51*time.Hour, false)}
			}), records: []Record{rec("flash", "omp", func(r *Record) {
				r.Time, r.Backend, r.Error = now.Add(-60*time.Hour-time.Minute), "http://192.0.2.25:8000/v1", "upstream stream: unexpected EOF"
			})}},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "crit" || ins.ID != "unsupervised:192.0.2.25:8000" || !strings.Contains(strings.Join(ins.Evidence, "|"), "crashed") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "down right now", rule: "unsupervised", want: true,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Outages = []Outage{refused(now.Add(-20*time.Minute), 20*time.Minute, true)}
			})},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "crit" || !strings.Contains(ins.Detail, "down right now") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "quick restart is fine", rule: "unsupervised", want: false,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Outages = []Outage{refused(now.Add(-time.Hour), 3*time.Minute, false)}
			})}},
		{name: "drained backend is deliberate", rule: "unsupervised", want: false,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Disabled = true
				e.Outages = []Outage{refused(now.Add(-60*time.Hour), 51*time.Hour, false)}
			})}},
		{name: "slow restarts without a fallback", rule: "cold_start", want: true,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				e.Outages = []Outage{refused(now.Add(-48*time.Hour), 23*time.Minute, false), {Start: now.Add(-24 * time.Hour), End: now.Add(-24*time.Hour + 21*time.Minute), Cause: "timeout", Loading: true, LoadingMs: (21 * time.Minute).Milliseconds()}}
			})},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Title, "min") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "only the loading time counts, not hours with nothing running", rule: "cold_start", want: false,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				o := refused(now.Add(-3*time.Hour), 136*time.Minute, false)
				o.Loading, o.LoadingMs = true, (90 * time.Second).Milliseconds()
				e.Outages = []Outage{o}
			})}},
		{name: "loading outage logged before loading_ms is skipped", rule: "cold_start", want: false,
			in: adviceInput{now: now, models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) {
				o := refused(now.Add(-3*time.Hour), 136*time.Minute, false)
				o.Loading = true
				e.Outages = []Outage{o}
			})}},
		{name: "slow restarts with a fallback", rule: "cold_start", want: false,
			in: adviceInput{now: now, models: []ModelConfig{{Name: "flash", Fallbacks: []string{"orca"}}}, engines: vllm(func(e *engineFacts) {
				e.Outages = []Outage{refused(now.Add(-48*time.Hour), 23*time.Minute, false)}
			})}},
		{name: "context far bigger than use", rule: "context_oversized", want: true,
			in: adviceInput{now: now, models: []ModelConfig{m}, records: ok(60, func(_ int, r *Record) { r.PromptTokens = 9000 }), engines: vllm(func(e *engineFacts) {
				e.Snap.ContextLen = f64(262144)
			})},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Suggestion, "--max-model-len 24576") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "week's largest request counts", rule: "context_oversized", want: false,
			in: adviceInput{now: now, models: []ModelConfig{m}, records: ok(60, func(_ int, r *Record) { r.PromptTokens = 9000 }), baselines: map[string]rateBaseline{"flash": {Largest: 90000}},
				engines: vllm(func(e *engineFacts) { e.Snap.ContextLen = f64(262144) })}},
		{name: "llama.cpp context per slot", rule: "context_oversized", want: true,
			in: adviceInput{now: now, models: []ModelConfig{m}, records: ok(60, func(_ int, r *Record) { r.PromptTokens = 9000 }), engines: map[string][]engineFacts{"flash": {{URL: "http://192.0.2.10:9000/v1",
				Snap:    EngineSnapshot{Engine: "llamacpp", ContextLen: f64(131072), Slots: f64(4)},
				Outages: []Outage{{Start: now.Add(-time.Hour), End: now.Add(-50 * time.Minute), Cause: "timeout"}}}}}},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "warn" || !strings.Contains(ins.Suggestion, "-c 98304 with --parallel 4") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "empty answers: thinking ate the budget", rule: "empty_answers", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: ok(20, func(i int, r *Record) {
				if i < 4 {
					r.NoContent, r.ReasoningTokens, r.Finish = true, 200, "length"
				}
			})},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Detail, "whole token budget") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "empty answers: broken template", rule: "empty_answers", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(nil), records: ok(20, func(i int, r *Record) {
				if i < 4 {
					r.NoContent, r.CompletionTokens = true, 1
				}
			})},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Detail, "chat template") || !strings.Contains(ins.Suggestion, "--chat-template") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "a rare empty answer", rule: "empty_answers", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: ok(100, func(i int, r *Record) { r.NoContent = i < 3 })}},
		{name: "thinking dwarfs short answers", rule: "reasoning_share", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: ok(25, func(_ int, r *Record) { r.CompletionTokens, r.ReasoningTokens = 2000, 1900 }),
				engines: map[string][]engineFacts{m.Name: {{Snap: EngineSnapshot{Engine: "vllm"}}}}}, // the one-click action needs a local engine
			check: func(t *testing.T, ins *Insight) {
				if ins.Action == nil || ins.Action.Kind != "defaults" || ins.Action.Patch["chat_template_kwargs"] == nil {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "thinking already configured", rule: "reasoning_share", want: false,
			in: adviceInput{models: []ModelConfig{{Name: "flash", Defaults: map[string]json.RawMessage{"chat_template_kwargs": json.RawMessage(`{"enable_thinking":true}`)}}},
				records: ok(25, func(_ int, r *Record) { r.CompletionTokens, r.ReasoningTokens = 2000, 1900 })}},
		{name: "tool calls as text", rule: "tool_calls", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(nil), records: ok(3, func(_ int, r *Record) { r.Tools, r.ToolText = true, true })},
			check: func(t *testing.T, ins *Insight) {
				if !strings.Contains(ins.Suggestion, "--tool-call-parser") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "tool call followed by the identical request", rule: "tool_calls", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: ok(4, func(i int, r *Record) {
				r.KeyID, r.ReqHash, r.Time = "k1", fmt.Sprint(i/2), now.Add(time.Duration(i)*10*time.Second)
				if i%2 == 0 {
					r.Finish = "tool_calls"
				}
			})}},
		{name: "working tool loop", rule: "tool_calls", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: ok(4, func(i int, r *Record) {
				r.KeyID, r.ReqHash, r.Time, r.Finish = "k1", fmt.Sprint(i), now.Add(time.Duration(i)*10*time.Second), "tool_calls"
			})}},
		{name: "retry storm", rule: "retry_storm", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: ok(7, func(i int, r *Record) {
				r.User, r.ReqHash, r.Time, r.Status, r.Error = "demo-app", "h", now.Add(time.Duration(i)*time.Second), 503, "backend down"
			})}},
		{name: "sdk retries are fine", rule: "retry_storm", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: ok(3, func(i int, r *Record) {
				r.ReqHash, r.Time, r.Status = "h", now.Add(time.Duration(i)*time.Second), 503
			})}},
		{name: "greedy on a looping model", rule: "sampling", want: true,
			in: adviceInput{models: []ModelConfig{m}, records: ok(12, func(i int, r *Record) {
				r.Greedy, r.ReqHash = true, fmt.Sprint(i)
				if i < 2 {
					r.Finish = "repetition"
				}
			})}},
		{name: "greedy without loops", rule: "sampling", want: false,
			in: adviceInput{models: []ModelConfig{m}, records: ok(12, func(i int, r *Record) { r.Greedy, r.ReqHash = true, fmt.Sprint(i) })}},
		{name: "no backup", rule: "no_backup", want: true, in: adviceInput{now: now, records: ok(1, nil)}},
		{name: "recent backup", rule: "no_backup", want: false, in: adviceInput{now: now, records: ok(1, nil), ops: opsFacts{BackupAt: now.Add(-24 * time.Hour)}}},
		{name: "backend clock skew", rule: "clock", want: true,
			in: adviceInput{models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) { e.Snap.ClockSkew = f64(-95) })},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "warn" || !strings.Contains(ins.Evidence[0], "-95s") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "router clock jumped", rule: "clock", want: true, in: adviceInput{ops: opsFacts{ClockJump: 7 * time.Minute}}},
		{name: "clocks fine", rule: "clock", want: false, in: adviceInput{models: []ModelConfig{m}, engines: vllm(func(e *engineFacts) { e.Snap.ClockSkew = f64(1) })}},
		{name: "disk nearly full", rule: "disk", want: true,
			in: adviceInput{ops: opsFacts{DiskOK: true, DiskFree: 2 << 30, DiskTotal: 100 << 30}, bodyKeys: []string{"demo-app"}, logDays: 7},
			check: func(t *testing.T, ins *Insight) {
				if ins.Severity != "crit" || !strings.Contains(ins.Suggestion, "demo-app") {
					t.Fatalf("%+v", ins)
				}
			}},
		{name: "disk filling soon", rule: "disk", want: true,
			in: adviceInput{ops: opsFacts{DiskOK: true, DiskFree: 50 << 30, DiskTotal: 200 << 30, GrowthPerDay: 5 << 30}}},
		{name: "disk fine", rule: "disk", want: false,
			in: adviceInput{ops: opsFacts{DiskOK: true, DiskFree: 150 << 30, DiskTotal: 200 << 30, GrowthPerDay: 1 << 20}}},
		{name: "one unlimited key hogs everything", rule: "key_limits", want: true,
			in: adviceInput{keys: []Key{{ID: "k1", Name: "demo-app"}, {ID: "k2", Name: "omp"}}, records: []Record{
				rec("flash", "demo-app", func(r *Record) { r.KeyID, r.TotalTokens = "k1", 950000 }),
				rec("flash", "omp", func(r *Record) { r.KeyID, r.TotalTokens = "k2", 20000 })}}},
		{name: "hog with limits", rule: "key_limits", want: false,
			in: adviceInput{keys: []Key{{ID: "k1", Name: "demo-app", MaxConcurrent: 2}, {ID: "k2", Name: "omp"}}, records: []Record{
				rec("flash", "demo-app", func(r *Record) { r.KeyID, r.TotalTokens = "k1", 950000 }),
				rec("flash", "omp", func(r *Record) { r.KeyID, r.TotalTokens = "k2", 20000 })}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.in.now.IsZero() {
				c.in.now = now
			}
			ins := findInsight(advise(c.in), c.rule)
			if (ins != nil) != c.want {
				t.Fatalf("want %v, got %+v", c.want, ins)
			}
			if ins != nil && c.check != nil {
				c.check(t, ins)
			}
		})
	}
}

func TestServerLevelAdviceAppearsOnce(t *testing.T) {
	now := time.Now()
	e := engineFacts{URL: "http://h:8000/v1", Snap: EngineSnapshot{Engine: "vllm"}, Outages: []Outage{{Backend: "http://h:8000/v1", Start: now.Add(-5 * time.Hour), End: now.Add(-time.Hour), Cause: "refused", RefusedMs: (4 * time.Hour).Milliseconds()}}}
	in := adviceInput{now: now, models: []ModelConfig{{Name: "a"}, {Name: "b"}}, engines: map[string][]engineFacts{"a": {e}, "b": {e}}}
	n := 0
	for _, ins := range advise(in) {
		if ins.Rule == "unsupervised" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("shared server should be reported once, got %d", n)
	}
}

func f64(v float64) *float64 { return &v }

func i64(v int64) *int64 { return &v }

// A context overflow llama.cpp reports in-band, after a 200, is advice-worthy
// like a 400 with the same message.
func TestInBandBackendErrorsAdvised(t *testing.T) {
	var recs []Record
	for range errorRepeat {
		recs = append(recs, Record{Time: time.Now(), User: "omp", Model: "m", Backend: "http://x:9000", Status: 200,
			Error: "upstream error: Context size has been exceeded."})
	}
	recs = append(recs, Record{Time: time.Now(), Model: "m", Backend: "http://x:9000", Status: 200, Error: "client disconnected"})
	out := ruleBackendErrors(ModelConfig{Name: "m"}, advRecs(recs))
	if len(out) != 1 || out[0].Title != "Requests exceed the context window" || !strings.Contains(out[0].Suggestion, "unified KV") {
		t.Fatalf("got %+v", out)
	}
}

// H11: concurrent dashboards share one Advisor computation; a snooze or a
// config change makes the next request recompute.
func TestInsightsCached(t *testing.T) {
	var c insightCache
	var runs atomic.Int32
	compute := func() ([]Insight, []Insight) { runs.Add(1); time.Sleep(20 * time.Millisecond); return nil, nil }
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() { defer wg.Done(); c.get(compute) }()
	}
	wg.Wait()
	if runs.Load() != 1 {
		t.Fatalf("computed %d times for 10 concurrent requests", runs.Load())
	}
	c.invalidate()
	c.get(compute)
	if runs.Load() != 2 {
		t.Fatal("invalidate should force a recompute")
	}
}

// M4: the Advisor points out a shared model whose server nothing limits.
func TestUnboundedAdvice(t *testing.T) {
	now := time.Now()
	var recs []Record
	for i := range 30 {
		recs = append(recs, Record{Time: now.Add(-time.Duration(i) * time.Minute), Model: "m", User: []string{"a", "b"}[i%2], Status: 200, LatencyMs: 1000})
	}
	m := ModelConfig{Name: "m", Backends: []BackendConfig{{URL: "http://gpu:8000/v1"}}}
	engs := func(hard int64) map[string][]engineFacts {
		return map[string][]engineFacts{"m": {{URL: "http://gpu:8000/v1", HardMax: hard}}}
	}
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{m}, records: recs, engines: engs(0)}), "unbounded") == nil {
		t.Fatal("no unbounded advice for a shared model without limits")
	}
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{m}, records: recs, engines: engs(4)}), "unbounded") != nil {
		t.Fatal("max_concurrent is set")
	}
	if findInsight(advise(adviceInput{now: now, models: []ModelConfig{m}, records: recs, engines: engs(0), genSecs: 600}), "unbounded") != nil {
		t.Fatal("max_generation_seconds is set")
	}
}

// L3: a snooze that couldn't be saved isn't applied either.
func TestA14DismissSaveFailure(t *testing.T) {
	dir := t.TempDir()
	st := newInsightStore(dir)
	if err := st.dismiss("a", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	ro := t.TempDir()
	if err := os.Chmod(ro, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(ro, 0o700) })
	st.path = filepath.Join(ro, "insights.json")
	if err := st.dismiss("b", time.Now().Add(time.Hour)); err == nil {
		t.Skip("the directory is writable anyway (running as root?)")
	}
	if _, ok := st.Dismissed["b"]; ok {
		t.Fatal("the unsaved snooze is applied")
	}
	if _, ok := st.Dismissed["a"]; !ok {
		t.Fatal("the saved snooze was lost")
	}
}

// M6: the advisor groups the window in place; it doesn't copy records per
// model, per client or per rule.
func TestA19AdviseDoesNotCopyRecords(t *testing.T) {
	now := time.Now()
	recs := make([]Record, 20000)
	for i := range recs {
		recs[i] = Record{Time: now.Add(-time.Duration(len(recs)-i) * time.Second), User: fmt.Sprintf("u%d", i%10), KeyID: "k", Model: "m",
			Status: 200, ReqHash: fmt.Sprintf("h%d", i%50), Finish: "stop"}
	}
	in := adviceInput{now: now, recs: advRecs(recs), models: []ModelConfig{{Name: "m"}}, engines: map[string][]engineFacts{}}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	advise(in)
	runtime.ReadMemStats(&after)
	if got, window := after.TotalAlloc-before.TotalAlloc, uint64(len(recs))*uint64(unsafe.Sizeof(advRec{})); got > window/2 {
		t.Fatalf("advice over a %d-byte window allocated %d bytes", window, got)
	}
}

// M7: requests to a discovered name under a prefix route count for that
// route's advice, before and after Record.Route existed.
func TestA19AdviceForDiscoveredNames(t *testing.T) {
	now := time.Now()
	for _, route := range []string{"local/*", ""} { // "": records from earlier builds
		var recs []Record
		for i := range 3 {
			recs = append(recs, Record{Time: now.Add(-time.Duration(i) * time.Minute), User: "u", Model: "local/qwen", Route: route,
				Status: 200, CompletionTokens: 25000, Finish: "length"})
		}
		if findInsight(advise(adviceInput{now: now, models: []ModelConfig{{Name: "local/*"}}, records: recs, engines: map[string][]engineFacts{}}), "runaway") == nil {
			t.Errorf("route %q: no runaway advice for local/*", route)
		}
	}
	// And the proxy records the route for a discovered name.
	s, tok := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			return a14Response(r, "application/json", strings.NewReader(`{"data":[{"id":"qwen"}]}`)), nil
		}
		return a15OK(r)
	})
	s.scraper.discover()
	a14Request(s, tok, "/v1/chat/completions", `{"model":"local/qwen"}`)
	if rec := s.usage.fullWindow()[0]; rec.Model != "local/qwen" || rec.Route != "local/*" {
		t.Fatalf("recorded model %q route %q", rec.Model, rec.Route)
	}
}

// M7: context advice for vLLM doesn't promise freed memory.
func TestA28ContextAdviceVLLM(t *testing.T) {
	ctx := 131072.0
	recs := make([]Record, oversizedMinReqs)
	for i := range recs {
		recs[i] = Record{PromptTokens: 1000, CompletionTokens: 500, Status: 200}
	}
	for engine, wantFree := range map[string]bool{"vllm": false, "llamacpp": true} {
		ins := ruleContextOversized(ModelConfig{Name: "m"}, advRecs(recs), []engineFacts{{Snap: EngineSnapshot{Engine: engine, ContextLen: &ctx}}}, ruleCtx{now: time.Now()})
		if ins == nil {
			t.Fatalf("%s: no advice", engine)
		}
		if free := strings.Contains(ins.Suggestion, "freed memory"); free != wantFree {
			t.Errorf("%s: %q", engine, ins.Suggestion)
		}
	}
}

// H3: a snooze stuck writing its file holds up neither the Advisor nor a
// config reload (which key-file revocations wait on).
func TestA37InsightSaveDoesNotBlockReload(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	block := make(chan struct{})
	entered := make(chan struct{})
	s.insightStore.beforeWrite = func() { close(entered); <-block }
	saved := make(chan struct{})
	defer func() {
		// Let the blocked save finish, and wait for it: it writes into the
		// test's directory, which is removed when the test returns.
		close(block)
		<-saved
	}()
	go func() { s.insightStore.dismiss("x", time.Now().Add(time.Hour)); close(saved) }()
	<-entered
	got := make(chan struct{})
	go func() {
		s.insightCache.invalidate()
		s.insightCache.get(func() ([]Insight, []Insight) {
			s.insightStore.dismissed("x", time.Now())
			return nil, nil
		})
		close(got)
	}()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("the Advisor waited for a snooze being saved")
	}
	done := make(chan error, 1)
	go func() { done <- s.reload() }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reload waited for a snooze being saved")
	}
}

// M6: an engine-specific default is offered as a one-click action only when
// every backend of the model reads it.
func TestA39AdvisorEngineGate(t *testing.T) {
	m := ModelConfig{Name: "m"}
	rec := func() []Record {
		r := make([]Record, 0, 3)
		for range 3 {
			r = append(r, Record{Model: "m", Status: 200, Finish: "repetition"})
		}
		return r
	}()
	for name, c := range map[string]struct {
		engs []engineFacts
		key  string
	}{
		"llama.cpp only": {[]engineFacts{{Snap: EngineSnapshot{Engine: "llamacpp"}}}, "repeat_penalty"},
		"vLLM only":      {[]engineFacts{{Snap: EngineSnapshot{Engine: "vllm"}}, {Snap: EngineSnapshot{Engine: "vllm"}}}, "repetition_penalty"},
		"mixed":          {[]engineFacts{{Snap: EngineSnapshot{Engine: "llamacpp"}}, {Snap: EngineSnapshot{Engine: "none"}}}, ""},
		"disabled cloud": {[]engineFacts{{Snap: EngineSnapshot{Engine: "llamacpp"}}, {Disabled: true, Snap: EngineSnapshot{Engine: "none"}}}, "repeat_penalty"},
	} {
		ins := ruleRepetition(m, advRecs(rec), c.engs, ruleCtx{})
		if ins == nil {
			t.Fatalf("%s: no insight", name)
		}
		switch {
		case c.key == "" && ins.Action != nil:
			t.Errorf("%s: one-click action %v offered", name, ins.Action.Patch)
		case c.key != "" && (ins.Action == nil || ins.Action.Patch[c.key] == nil):
			t.Errorf("%s: want %s, got %+v", name, c.key, ins.Action)
		}
	}
}

// L2: an Advisor window cut short by its record cap says so: the span it
// covers, and its rules' wording.
func TestAudit82AdvisorCoverage(t *testing.T) {
	old := maxWindow
	maxWindow = 8
	t.Cleanup(func() { maxWindow = old })
	u, _ := openUsage(t.TempDir())
	defer u.Close()
	now := time.Now()
	for i := range 3 {
		u.Record(Record{Time: now.Add(-time.Duration(20-i) * time.Hour), User: "x"})
	}
	if c := u.WindowCoverage(now); c.Truncated || c.Hours != 24 || c.Records != 3 || c.span() != "in 24h" {
		t.Fatalf("uncapped: %+v %q", c, c.span())
	}
	for i := range 10 {
		u.Record(Record{Time: now.Add(-time.Duration(10-i) * time.Hour), User: "x"})
	}
	c := u.WindowCoverage(now)
	if !c.Truncated || c.Records > 8+8/8 || c.Hours >= 24 || c.Hours <= 0 || !strings.HasPrefix(c.span(), "in the last ") {
		t.Fatalf("capped: %+v %q", c, c.span())
	}
	ins := Insight{Title: "t", Detail: "5 of 9 answers in 24h were empty", Evidence: []string{"3 prompts over 1k tokens in 24h"}}
	spanned(&ins, c.span())
	if strings.Contains(ins.Detail, "24h") || strings.Contains(ins.Evidence[0], "24h") || !strings.Contains(ins.Detail, c.span()) {
		t.Fatalf("%+v", ins)
	}
	if (windowCoverage{Truncated: true, Hours: 0.5}).span() != "in the last 30 min" || (windowCoverage{Truncated: true, Hours: 2.5}).span() != "in the last 2.5 h" {
		t.Fatal("span wording")
	}
	// The API carries it.
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	w := httptest.NewRecorder()
	s.handleInsights(w, httptest.NewRequest("GET", "/admin/insights", nil))
	var got struct {
		WindowHours int             `json:"window_hours"`
		Coverage    *windowCoverage `json:"coverage"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.WindowHours != 24 || got.Coverage == nil || got.Coverage.Truncated {
		t.Fatalf("%v %s", err, w.Body.String())
	}
	// The UI's subtitle.
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	script := a57JS(t, src, "function adviceSubtitle(") + `
process.stdout.write(JSON.stringify([
  adviceSubtitle(null),
  adviceSubtitle({truncated: false, hours: 24, records: 5}),
  adviceSubtitle({truncated: true, hours: 2.25, records: 200000}),
  adviceSubtitle({truncated: true, hours: 0.5, records: 200000}),
]));`
	out, err := exec.Command(node, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	var subs []string
	if err := json.Unmarshal(out, &subs); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if !strings.Contains(subs[0], "24 hours") || !strings.Contains(subs[1], "24 hours") ||
		!strings.Contains(subs[2], "last 2.3 hours (its newest 200,000 requests)") || !strings.Contains(subs[3], "last 30 minutes") {
		t.Fatalf("%q", subs)
	}
}

// ---- the usage report

// rptWrite appends records to the usage files of dir, each in its start's
// UTC month file, as the router writes them.
func rptWrite(t *testing.T, dir string, recs []Record, extra ...string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	files := map[string]*os.File{}
	for _, r := range recs {
		name := filepath.Join(dir, "usage-"+r.Time.UTC().Format("2006-01")+".jsonl")
		f := files[name]
		if f == nil {
			var err error
			if f, err = os.OpenFile(name, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err != nil {
				t.Fatal(err)
			}
			files[name] = f
		}
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		f.Write(append(data, '\n'))
	}
	for _, f := range files {
		for _, line := range extra {
			f.WriteString(line + "\n")
		}
		f.Close()
	}
}

// rptScenario is modelled on a real router's month: two agent keys on one
// GPU server with 4 slots, a second server down for weeks, a client still
// calling a disabled model, and one that gives up on its requests.
func rptScenario(now time.Time) (*Config, []Key, []Record) {
	cfg := &Config{QueueSecs: 30, Models: []ModelConfig{
		{Name: "orca", Backends: []BackendConfig{{URL: "http://10.0.0.10:9000", MaxConcurrent: 4}}},
		{Name: "glm", Backends: []BackendConfig{{URL: "http://10.0.0.2:8000/v1", MaxConcurrent: 4}}},
		{Name: "unc", Backends: []BackendConfig{{URL: "http://10.0.0.10:9000", MaxConcurrent: 4, Disabled: true}}},
		{Name: "idle", Backends: []BackendConfig{{URL: "http://10.0.0.3:8000/v1", MaxConcurrent: 2}}},
	}}
	keys := []Key{{ID: "k1", Name: "hermes"}, {ID: "k2", Name: "trad"}, {ID: "k3", Name: "omp"}}
	var recs []Record
	day := now.Add(-3 * 24 * time.Hour)
	// hermes: 4 at a time on orca for hours, 90 s each, every slot taken.
	for i := 0; i < 400; i++ {
		start := day.Add(time.Duration(i/4) * 90 * time.Second)
		recs = append(recs, Record{Time: start, KeyID: "k1", User: "hermes", Model: "orca", Backend: "http://10.0.0.10:9000", Endpoint: "/chat/completions",
			Status: 200, TotalTokens: 20000, LatencyMs: 90_000, TTFTMs: 2000, AttemptTTFTMs: 1800, SlotMs: 90_000})
	}
	// ... and the requests that found every slot taken.
	for i := 0; i < 120; i++ {
		recs = append(recs, Record{Time: day.Add(time.Duration(i) * 60 * time.Second), KeyID: "k1", User: "hermes", Model: "orca", Endpoint: "/chat/completions",
			Status: 503, LatencyMs: 30_000, Error: "all backends busy: max_concurrent reached, waited 30s", Fail: failRefused})
	}
	// omp shares orca a little, and gives up on a third of its requests.
	for i := 0; i < 90; i++ {
		r := Record{Time: day.Add(time.Duration(i)*7*time.Minute + 30*time.Second), KeyID: "k3", User: "omp", Model: "orca", Backend: "http://10.0.0.10:9000",
			Endpoint: "/chat/completions", Status: 200, TotalTokens: 500, LatencyMs: 20_000, SlotMs: 20_000}
		if i%3 == 0 {
			r.Status, r.Error, r.Fail = 499, "client disconnected", failClientGone
		}
		recs = append(recs, r)
	}
	// glm answered 20 days ago, and has refused everything since.
	recs = append(recs, Record{Time: now.Add(-20 * 24 * time.Hour), KeyID: "k3", User: "omp", Model: "glm", Backend: "http://10.0.0.2:8000/v1", Endpoint: "/chat/completions", Status: 200, LatencyMs: 5000, SlotMs: 5000})
	for i := 0; i < 30; i++ {
		recs = append(recs, Record{Time: now.Add(-time.Duration(19*24-i) * time.Hour), KeyID: "k3", User: "omp", Model: "glm", Endpoint: "/chat/completions",
			Status: 503, Error: "backend 10.0.0.2:8000 is down since 10:00:00 (connection refused)", Fail: failRefused})
	}
	// idle answered 3 days ago and nobody has asked since: idle, not silent.
	recs = append(recs, Record{Time: now.Add(-3 * 24 * time.Hour), KeyID: "k2", User: "trad", Model: "idle", Backend: "http://10.0.0.3:8000/v1", Endpoint: "/chat/completions", Status: 200, LatencyMs: 1000, SlotMs: 1000})
	// trad keeps calling the disabled model.
	for i := 0; i < 40; i++ {
		recs = append(recs, Record{Time: now.Add(-time.Duration(i) * time.Hour), KeyID: "k2", User: "trad", Model: "unc", Endpoint: "/chat/completions",
			Status: 503, Error: "all backends disabled", Fail: failRefused})
	}
	return cfg, keys, recs
}

func TestReportFailCategory(t *testing.T) {
	for _, c := range []struct {
		r    Record
		want string
	}{
		{Record{Status: 200}, ""},
		{Record{Status: 503, Error: "all backends busy: max_concurrent reached, waited 30s"}, catCapacity},
		{Record{Status: 503, Error: "all backends busy: 64 requests already waiting for each server"}, catCapacity},
		{Record{Status: 503, Error: "backend 10.0.0.10:9000 is down since 12:01:02 (connection refused)"}, catBackendDown},
		{Record{Status: 503, Error: "backend cooling down after failures; it is being re-checked"}, catCooling},
		{Record{Status: 503, Error: "all backends disabled"}, catDisabled},
		{Record{Status: 499, Error: "client disconnected", Fail: failClientGone}, catClientGone},
		{Record{Status: 429, Error: "token quota exceeded"}, catLimits},
		{Record{Status: 400, Error: "prompt too long", Fail: failPromptLimit}, catPromptLimit},
		{Record{Status: 200, Error: "upstream stalled: no data for 5m0s", Fail: failStalled}, catTimeout},
		{Record{Status: 502, Error: "upstream: bad gateway", Fail: failUpstream}, catUpstream},
		{Record{Status: 500, Error: "engine crashed"}, catUpstream},
		{Record{Status: 404, Error: "model not found"}, catRefused},
	} {
		if got := failCategory(&c.r); got != c.want {
			t.Errorf("%d %q: %q, want %q", c.r.Status, c.r.Error, got, c.want)
		}
	}
}

func TestReportHistogram(t *testing.T) {
	var h reportHist
	for v := int64(1); v <= 10_000; v++ {
		h.add(v)
	}
	for _, p := range []float64{50, 95, 99} {
		want := p / 100 * 10_000
		if got := float64(h.pct(p)); got < want*0.94 || got > want*1.06 {
			t.Errorf("p%.0f = %.0f, want %.0f ±6%%", p, got, want)
		}
	}
	var empty reportHist
	if empty.pct(50) != 0 {
		t.Error("an empty histogram has a percentile")
	}
}

// Short requests one after the other in the same step aren't counted as
// running at once.
func TestReportShortRequestsPeak(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	cfg := &Config{Models: []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://10.0.0.1:8000/v1", MaxConcurrent: 4}}}}}
	var recs []Record
	for i := 0; i < 100; i++ {
		recs = append(recs, Record{Time: now.Add(-time.Hour + time.Duration(i)*1200*time.Millisecond), KeyID: "k", User: "k", Model: "m", Backend: "http://10.0.0.1:8000/v1", Status: 200, LatencyMs: 1000})
	}
	dir := filepath.Join(t.TempDir(), "usage")
	rptWrite(t, dir, recs)
	rep, err := buildReport(t.Context(), reportInput{dir: dir, cfg: cfg, days: 30, now: now})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Scan.StepSecs != 5 || rep.All.Peak > 1 {
		t.Fatalf("step %d, peak %d (one request at a time)", rep.Scan.StepSecs, rep.All.Peak)
	}
}

func TestReportConcurrency(t *testing.T) {
	// 10 steps: 2 in flight for 4, 4 (the limit) for 2, nothing for 4.
	series := make([]int32, 12)
	series[0] += 2
	series[4] += 2
	series[6] -= 4
	c := concOf(series, 4, 1000, 10*time.Second)
	if c.Peak != 4 || c.P95Busy != 4 || c.BusyShare != 0.6 || c.AtLimit != 2.0/6 || c.AvgBusy != 2.7 {
		t.Fatalf("%+v", c)
	}
	if c := concOf(make([]int32, 5), 4, 1000, 5*time.Second); c.Peak != 0 || c.BusyShare != 0 {
		t.Fatalf("idle: %+v", c)
	}
}

func TestReportScenario(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	cfg, keys, recs := rptScenario(now)
	dir := filepath.Join(t.TempDir(), "usage")
	// A shadow copy isn't a client request; a priced record written twice
	// (a retried sync) counts once; an unreadable row is counted as skipped.
	recs = append(recs, Record{Time: now.Add(-time.Hour), KeyID: "k1", User: "hermes", Model: "orca", Status: 200, Variant: "shadow"})
	dup := Record{Time: now.Add(-2 * time.Hour), KeyID: "k2", User: "trad", Model: "orca", Backend: "http://10.0.0.10:9000", Status: 200, LatencyMs: 1000, Tx: "tx-1"}
	recs = append(recs, dup, dup)
	// Outside the range: ignored.
	recs = append(recs, Record{Time: now.Add(-40 * 24 * time.Hour), KeyID: "k1", User: "hermes", Model: "orca", Status: 200})
	rptWrite(t, dir, recs, "not json")
	rep, err := buildReport(t.Context(), reportInput{dir: dir, cfg: cfg, keys: keys, days: 30, now: now})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Scan.Shadow != 1 || rep.Scan.Skipped == 0 {
		t.Fatalf("scan %+v", rep.Scan)
	}
	if want := int64(400 + 120 + 90 + 1 + 30 + 1 + 40 + 1); rep.Summary.Requests != want {
		t.Fatalf("requests %d, want %d", rep.Summary.Requests, want)
	}
	cat := map[string]int64{}
	for _, c := range rep.Categories {
		cat[c.Category] = c.Count
	}
	if cat[catCapacity] != 120 || cat[catBackendDown] != 30 || cat[catDisabled] != 40 || cat[catClientGone] != 30 {
		t.Fatalf("categories %v", cat)
	}
	if rep.Keys[0].Name != "hermes" || rep.Keys[0].Share < 0.7 {
		t.Fatalf("top key %+v", rep.Keys[0])
	}
	var orca, glm *reportBackend
	for _, b := range rep.Backends {
		switch b.URL {
		case "http://10.0.0.10:9000":
			orca = b
		case "http://10.0.0.2:8000/v1":
			glm = b
		}
	}
	if orca == nil || orca.MaxConcurrent != 4 || orca.Conc.Peak < 4 || orca.Conc.AtLimit < 0.5 {
		t.Fatalf("orca %+v", orca)
	}
	if glm == nil || glm.DownFailures != 30 || glm.LastOK == "" {
		t.Fatalf("glm %+v", glm)
	}
	if len(rep.Daily) != 31 && len(rep.Daily) != 32 {
		t.Fatalf("%d days", len(rep.Daily))
	}
	got := map[string]Insight{}
	for _, f := range rep.Findings {
		got[f.ID] = f
	}
	for _, id := range []string{"report_backend_silent:http://10.0.0.2:8000/v1", "report_capacity:orca", "report_key_dominates:k1:orca",
		"report_disabled_model:k2:unc", "report_queue_short:orca", "report_client_gone:k3", "report_no_key_limits"} {
		if _, ok := got[id]; !ok {
			t.Errorf("no %s; findings: %v", id, slices.Collect(func(yield func(string) bool) {
				for id := range got {
					if !yield(id) {
						return
					}
				}
			}))
		}
	}
	// A disabled model shares its server's figures, not its slots; an idle
	// server isn't a silent one.
	for id := range got {
		if strings.HasPrefix(id, "report_capacity:unc") || strings.HasSuffix(id, ":unc") && strings.HasPrefix(id, "report_key_dominates") || strings.Contains(id, "10.0.0.3") {
			t.Errorf("false finding %s", id)
		}
	}
	a := got["report_key_dominates:k1:orca"].Action
	if a == nil || a.Kind != "key" || a.Key != "k1" || a.Patch["max_concurrent"] != 2 || a.Patch["priority"] != "batch" {
		t.Fatalf("action %+v", a)
	}
	if got["report_backend_silent:http://10.0.0.2:8000/v1"].Severity != "crit" {
		t.Error("a silent backend isn't critical")
	}
	// The text form names the same things.
	text := reportText(rep)
	for _, want := range []string{"hermes", "capacity", "Not enough slots", "10.0.0.2:8000"} {
		if !strings.Contains(text, want) {
			t.Errorf("text report lacks %q", want)
		}
	}
}

// A healthy router gets numbers and no findings.
func TestReportHealthy(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	cfg := &Config{QueueSecs: 30, Models: []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://10.0.0.1:8000/v1", MaxConcurrent: 8}}}}}
	var recs []Record
	for i := 0; i < 200; i++ {
		recs = append(recs, Record{Time: now.Add(-time.Duration(i) * 10 * time.Minute), KeyID: "k1", User: "alice", Model: "m", Backend: "http://10.0.0.1:8000/v1",
			Status: 200, TotalTokens: 800, LatencyMs: 4000, TTFTMs: 300, SlotMs: 4000})
	}
	dir := filepath.Join(t.TempDir(), "usage")
	rptWrite(t, dir, recs)
	rep, err := buildReport(t.Context(), reportInput{dir: dir, cfg: cfg, keys: []Key{{ID: "k1", Name: "alice", MaxConcurrent: 2}}, days: 7, now: now})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Summary.Requests != 200 || rep.Summary.SuccessRate != 1 || len(rep.Findings) != 0 {
		t.Fatalf("%+v findings %+v", rep.Summary, rep.Findings)
	}
	if m := rep.Models[0]; m.LatencyP50 < 3700 || m.LatencyP50 > 4300 || m.Slots != 8 {
		t.Fatalf("model %+v", m)
	}
	if rep.Keys[0].Limits == nil || rep.Keys[0].Limits.MaxConcurrent != 2 {
		t.Fatalf("key limits %+v", rep.Keys[0].Limits)
	}
	// A cancelled scan stops with its context's error.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for i := 0; i < 2000; i++ {
		recs = append(recs, recs[0])
	}
	rptWrite(t, dir, recs)
	if _, err := buildReport(ctx, reportInput{dir: dir, cfg: cfg, days: 7, now: now}); err == nil {
		t.Error("a cancelled report finished")
	}
}

func TestReportEndpoints(t *testing.T) {
	raw := `{"admin_key":"` + adminKey + `","viewer_key":"` + viewerKey + `",` + a123Limits + `"models":[{"name":"m","backends":[{"url":"http://10.0.0.1:8000/v1","max_concurrent":4}]}]}`
	s, _ := a14Server(t, raw, func(r *http.Request) (*http.Response, error) { return nil, fmt.Errorf("no backend in this test") })
	now := time.Now()
	var recs []Record
	for i := 0; i < 50; i++ {
		recs = append(recs, Record{Time: now.Add(-time.Duration(i) * time.Hour), KeyID: "k1", User: "alice", Model: "m", Backend: "http://10.0.0.1:8000/v1", Status: 200, LatencyMs: 1000})
	}
	rptWrite(t, filepath.Join(s.cfg.Load().DataDir, "usage"), recs)
	call := func(method, path, token, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		return w
	}
	if w := call("GET", "/admin/reports/usage?days=30", adminKey, ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"report":null`) {
		t.Fatalf("before a run: %d %s", w.Code, w.Body)
	}
	if w := call("GET", "/admin/reports/usage?days=14", adminKey, ""); w.Code != 400 {
		t.Fatalf("days=14: %d", w.Code)
	}
	if w := call("POST", "/admin/reports/usage", adminKey, `{"days":3}`); w.Code != 400 {
		t.Fatalf("POST days 3: %d", w.Code)
	}
	if w := call("POST", "/admin/reports/usage", viewerKey, `{"days":30}`); w.Code != 403 {
		t.Fatalf("viewer POST: %d", w.Code)
	}
	// One run at a time.
	if !s.reports.start(7) {
		t.Fatal("claim")
	}
	if w := call("POST", "/admin/reports/usage", adminKey, `{"days":30}`); w.Code != 409 || !strings.Contains(w.Body.String(), "report_running") {
		t.Fatalf("while running: %d %s", w.Code, w.Body)
	}
	s.reports.finish(7, nil, fmt.Errorf("test"))
	if w := call("POST", "/admin/reports/usage", adminKey, `{"days":30}`); w.Code != 202 {
		t.Fatalf("run: %d %s", w.Code, w.Body)
	}
	var out struct {
		Report  *usageReport `json:"report"`
		Running bool         `json:"running"`
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		w := call("GET", "/admin/reports/usage?days=30", viewerKey, "")
		if w.Code != 200 {
			t.Fatalf("viewer GET: %d", w.Code)
		}
		out.Report = nil
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if !out.Running && out.Report != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the report never finished")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if out.Report.Summary.Requests != 50 || out.Report.Days != 30 {
		t.Fatalf("report %+v", out.Report.Summary)
	}
	// Kept on disk: a new store (a restart) still has it.
	s.reports = newReportStore(s.cfg.Load().DataDir)
	if w := call("GET", "/admin/reports/usage?days=30", adminKey, ""); !strings.Contains(w.Body.String(), `"requests":50`) {
		t.Fatalf("after a restart: %s", w.Body)
	}
	if st, err := os.Stat(s.reports.path(30)); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("report file: %v %v", st, err)
	}
	// The CLI reads the same files offline and gives the same report.
	var buf strings.Builder
	if err := cmdReport(&buf, s.cfgPath, 30, true); err != nil {
		t.Fatal(err)
	}
	var cli usageReport
	if err := json.Unmarshal([]byte(buf.String()), &cli); err != nil {
		t.Fatal(err)
	}
	if cli.Summary != out.Report.Summary || len(cli.Backends) != len(out.Report.Backends) {
		t.Fatalf("CLI %+v, endpoint %+v", cli.Summary, out.Report.Summary)
	}
	if err := cmdReport(&buf, s.cfgPath, 14, false); err == nil {
		t.Error("the CLI took -days 14")
	}
	// A damaged saved report isn't shown as "no report yet".
	os.WriteFile(s.reports.path(30), []byte(`{"version":1,`), 0o600)
	if w := call("GET", "/admin/reports/usage?days=30", viewerKey, ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"saved_error":"The saved 30-day report is damaged`) || !strings.Contains(w.Body.String(), `"report":null`) {
		t.Fatalf("damaged: %d %s", w.Code, w.Body)
	}
}

// ---- The v1 review of the usage report

// rptBuild writes recs and builds a 1-day report over them.
func rptBuild(t *testing.T, cfg *Config, keys []Key, now time.Time, recs []Record) *usageReport {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "usage")
	rptWrite(t, dir, recs)
	rep, err := buildReport(t.Context(), reportInput{dir: dir, cfg: cfg, keys: keys, days: 1, now: now})
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

// Slots are the router's pools: a server (or resource group) shared by
// several models counts once, at the strictest max_concurrent set for it,
// and the one-click key limit is half of that.
func TestReportSlotsArePools(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	const u = "http://10.0.0.1:8000/v1"
	be := func(url string, n int) BackendConfig { return BackendConfig{URL: url, MaxConcurrent: n} }
	model := func(name string, bs ...BackendConfig) ModelConfig { return ModelConfig{Name: name, Backends: bs} }
	off := be(u, 2)
	off.Disabled = true
	g1, g2 := be("http://10.0.0.5:8000/v1", 3), be("http://10.0.0.6:8000/v1", 3)
	g1.ResourceGroup, g2.ResourceGroup = "rack", "rack"
	for _, c := range []struct {
		name  string
		cfg   []ModelConfig
		slots int // m's
		patch any // the proposed max_concurrent (nil: none)
	}{
		{"alias with a lower cap", []ModelConfig{model("m", be(u, 8)), model("small", be(u, 2))}, 2, 1},
		{"reversed order", []ModelConfig{model("small", be(u, 2)), model("m", be(u, 8))}, 2, 1},
		{"disabled alias still caps the server", []ModelConfig{model("m", be(u, 8)), model("small", off)}, 2, 1},
		{"one pool twice in a model", []ModelConfig{model("m", be(u, 4), be("http://10.0.0.1:8000/v2", 4))}, 4, 2},
		{"resource group across servers", []ModelConfig{model("m", g1, g2)}, 3, 1},
		{"independent pools add up", []ModelConfig{model("m", be(u, 4), be("http://10.0.0.2:8000/v1", 4))}, 8, 4},
		{"one slot: priority only", []ModelConfig{model("m", be(u, 1))}, 1, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := &Config{QueueSecs: 30, Models: c.cfg}
			var recs []Record
			for i := 0; i < 20; i++ {
				recs = append(recs, Record{Time: now.Add(-time.Hour), KeyID: "k1", User: "alice", Model: "m", Status: 503, Error: "all backends busy: max_concurrent reached", Fail: failRefused})
			}
			recs = append(recs, Record{Time: now.Add(-time.Hour), KeyID: "k1", User: "alice", Model: "m", Backend: c.cfg[0].Backends[0].URL, Status: 200, LatencyMs: 4000, SlotMs: 4000})
			rep := rptBuild(t, cfg, []Key{{ID: "k1", Name: "alice"}}, now, recs)
			var m *reportModel
			for _, rm := range rep.Models {
				if rm.Name == "m" {
					m = rm
				}
			}
			if m == nil || m.Slots != c.slots {
				t.Fatalf("slots %+v, want %d", m, c.slots)
			}
			for _, b := range rep.Backends {
				if b.URL == u && b.MaxConcurrent != int(hardLimits(cfg)[poolKey(BackendConfig{URL: u})]) {
					t.Errorf("backend %s shows %d slots, the router enforces %d", u, b.MaxConcurrent, hardLimits(cfg)[poolKey(BackendConfig{URL: u})])
				}
			}
			f := findInsight(rep.Findings, "report_key_dominates")
			if f == nil || f.Action == nil {
				t.Fatalf("no key limit finding: %+v", f)
			}
			if got := f.Action.Patch["max_concurrent"]; got != c.patch || f.Action.Patch["priority"] != "batch" {
				t.Errorf("patch %v, want max_concurrent %v", f.Action.Patch, c.patch)
			}
		})
	}
	// A server with no limit: no slot count, so no limit to propose.
	cfg := &Config{Models: []ModelConfig{model("m", be(u, 4), be("http://10.0.0.2:8000/v1", 0))}}
	rep := rptBuild(t, cfg, nil, now, []Record{{Time: now.Add(-time.Hour), Model: "m", Status: 200}})
	if rep.Models[0].Slots != 0 {
		t.Errorf("with an unlimited server: %d slots", rep.Models[0].Slots)
	}
}

// Each key is warned about its own failures on a model that can't answer,
// on every model it called, not the model's total.
func TestReportDisabledModelPerKey(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	off := BackendConfig{URL: "http://10.0.0.1:8000/v1", Disabled: true}
	cfg := &Config{Models: []ModelConfig{{Name: "gone", Backends: []BackendConfig{off}}}}
	var recs []Record
	add := func(n int, key, model string, r Record) {
		for i := 0; i < n; i++ {
			r.Time, r.KeyID, r.User, r.Model = now.Add(-time.Hour), key, key, model
			recs = append(recs, r)
		}
	}
	disabled := Record{Status: 503, Error: "all backends disabled", Fail: failRefused}
	add(20, "alice", "gone", disabled)
	add(19, "bob", "gone", disabled)
	// carol calls five busier models first: the sixth is the broken one.
	for i := range 5 {
		add(30, "carol", fmt.Sprintf("m%d", i), Record{Status: 200})
	}
	add(20, "carol", "unknown", Record{Status: 404, Error: "model not found", Fail: failRefused})
	rep := rptBuild(t, cfg, nil, now, recs)
	var got []string
	for _, f := range rep.Findings {
		if f.Rule == "report_disabled_model" {
			got = append(got, f.User+":"+f.Model)
			if f.User == "alice" && !strings.Contains(f.Detail, " 20 of them") {
				t.Errorf("alice: %s", f.Detail)
			}
		}
	}
	slices.Sort(got)
	if want := []string{"alice:gone", "carol:unknown"}; !slices.Equal(got, want) {
		t.Errorf("warned %v, want %v", got, want)
	}
}

func TestReportFailCategoryOrigin(t *testing.T) {
	for _, c := range []struct {
		r    Record
		want string
	}{
		// The provider's 429, relayed: the backend's limit, not the key's.
		{Record{Status: 429, Attempts: 1, Error: "upstream error: busy", Fail: failUpstream}, catUpstream},
		{Record{Status: 429, Attempts: 1, Error: "upstream error: busy"}, catUpstream}, // before Record.Fail
		// The key's own limits and quota.
		{Record{Status: 429, Error: "Rate limit reached for this key (10 requests per minute). Retry in 3s."}, catLimits},
		{Record{Status: 429, Error: "token quota exceeded"}, catLimits},
		{Record{Status: 429, Attempts: 1, Error: "upstream error: bad gateway (no retry: the key's token quota doesn't cover another attempt)", Fail: failUpstream}, catLimits},
		// Every server down names none of them alone.
		{Record{Status: 503, Error: "all 2 backends are down (first: 127.0.0.1:8181) since 09:00:00 (connection refused)"}, catBackendDown},
	} {
		if got := failCategory(&c.r); got != c.want {
			t.Errorf("%d %q: %q, want %q", c.r.Status, c.r.Error, got, c.want)
		}
	}
}

// A fast refusal is counted against the configured server it names, from
// the first one on, by its exact host:port.
func TestReportDownRefusalHost(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	cfg := &Config{Models: []ModelConfig{
		{Name: "a", Backends: []BackendConfig{{URL: "http://10.0.0.1:80/v1"}}},
		{Name: "b", Backends: []BackendConfig{{URL: "http://10.0.0.1:8000/v1"}}},
		{Name: "c", Backends: []BackendConfig{{URL: "http://10.0.0.9:8000/v1"}, {URL: "http://10.0.0.9:8000/v2"}}},
	}}
	down := func(host string) Record {
		return Record{Time: now.Add(-time.Hour), Model: "b", Status: 503, Error: "backend " + host + " is down since 09:00:00 (connection refused)", Fail: failRefused}
	}
	rep := rptBuild(t, cfg, nil, now, []Record{down("10.0.0.1:8000"), down("10.0.0.9:8000"),
		{Time: now.Add(-time.Hour), Model: "b", Status: 503, Error: "all 3 backends are down (first: 10.0.0.1:8000) since 09:00:00"}})
	for _, b := range rep.Backends {
		want := map[string]int64{"http://10.0.0.1:8000/v1": 1}[b.URL] // 10.0.0.9:8000 is two backends: neither
		if b.DownFailures != want {
			t.Errorf("%s: %d down refusals, want %d", b.URL, b.DownFailures, want)
		}
	}
}

// The scan stops when its context is done (before reading anything, and in
// the middle of a file), and a retried priced record counts once.
func TestReportScanCancelAndRetries(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	cfg := &Config{Models: []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: "http://10.0.0.1:8000/v1"}}}}}
	dir := filepath.Join(t.TempDir(), "usage")
	var recs []Record
	for i := range 20_000 {
		recs = append(recs, Record{Time: now.Add(-time.Hour), Model: "m", Status: 200, Tx: fmt.Sprintf("tx-%d", i)})
	}
	// A sync retried 10,000 records later: still the same transaction.
	recs = append(recs, recs[0], recs[9_999])
	rptWrite(t, dir, recs)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := buildReport(ctx, reportInput{dir: dir, cfg: cfg, days: 1, now: now}); err != context.Canceled {
		t.Errorf("cancelled before it started: %v", err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	var st reportScan
	n := 0
	err := scanUsage(ctx, dir, now.Add(-24*time.Hour), now, &st, nil, func(*Record) {
		if n++; n == 1000 {
			cancel()
		}
	})
	if err != context.Canceled || st.Rows > 1000+256 {
		t.Errorf("cancelled mid-file: %v after %d rows", err, st.Rows)
	}

	rep, err := buildReport(t.Context(), reportInput{dir: dir, cfg: cfg, days: 1, now: now})
	if err != nil || rep.Summary.Requests != 20_000 {
		t.Fatalf("%v: %d requests, want 20000", err, rep.Summary.Requests)
	}
}

// A saved report that can't be used says so; one that was never made
// doesn't; the next good run clears it.
func TestReportSavedDamaged(t *testing.T) {
	st := newReportStore(t.TempDir())
	if rep, why := st.load(1); rep != nil || why != "" {
		t.Fatalf("none saved: %s %q", rep, why)
	}
	if err := os.MkdirAll(st.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"cut off": `{"version":1,"days":1,`, "another range": `{"version":1,"days":30}`, "null": `null`} {
		os.WriteFile(st.path(1), []byte(data), 0o600)
		if rep, why := st.load(1); rep != nil || !strings.Contains(why, "damaged") {
			t.Errorf("%s: %s %q", name, rep, why)
		}
	}
	os.Remove(st.path(1))
	os.Mkdir(st.path(1), 0o700) // unreadable as a file
	if rep, why := st.load(1); rep != nil || !strings.Contains(why, "can't be read") {
		t.Errorf("unreadable: %s %q", rep, why)
	}
	// Saving over it fails, and says so; the next good save clears both.
	st.finish(1, &usageReport{Version: 1, Days: 1}, nil)
	if st.lastErr[1] == "" {
		t.Error("a failed save isn't reported")
	}
	os.Remove(st.path(1))
	st.finish(1, &usageReport{Version: 1, Days: 1}, nil)
	if rep, why := st.load(1); rep == nil || why != "" || st.lastErr[1] != "" {
		t.Errorf("after a good run: %s %q %q", rep, why, st.lastErr[1])
	}
}

// ---- The follow-up review

// Past 12 backends, each still has its own requests and last success (only
// the in-flight figures are left out), whatever order the records come in:
// a healthy server isn't reported silent.
func TestReportManyBackends(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	cfg := &Config{}
	var base []Record
	url := func(i int) string { return fmt.Sprintf("http://10.0.1.%d:8000/v1", i) }
	for i := range 13 {
		name := fmt.Sprintf("m%02d", i)
		cfg.Models = append(cfg.Models, ModelConfig{Name: name, Backends: []BackendConfig{{URL: url(i), MaxConcurrent: 2}}})
		base = append(base, Record{Time: now.Add(-2 * time.Hour), Model: name, KeyID: "k", Backend: url(i), Status: 200, LatencyMs: 2000})
	}
	// Two servers since removed from the config, still in the range.
	for i := range 2 {
		base = append(base, Record{Time: now.Add(-3 * time.Hour), Model: "old", KeyID: "k", Backend: fmt.Sprintf("http://10.0.9.%d:8000/v1", i), Status: 200, LatencyMs: 100})
	}
	// The last one in URL order (10.0.1.9: past the 12 series) is asked for
	// and answers.
	target, model := url(9), "m09"
	for range 5 {
		base = append(base, Record{Time: now.Add(-time.Minute), KeyID: "k", Model: model, Status: 503, Error: "all backends busy: max_concurrent reached", Fail: failRefused})
	}
	base = append(base, Record{Time: now.Add(-time.Second), KeyID: "k", Model: model, Backend: target, Status: 200, LatencyMs: 20})
	var first *usageReport
	for _, order := range []string{"as is", "reversed"} {
		recs := slices.Clone(base)
		if order == "reversed" {
			slices.Reverse(recs)
		}
		rep := rptBuild(t, cfg, nil, now, recs)
		if first == nil {
			first = rep
		} else if rep.Summary != first.Summary {
			t.Errorf("%s: summary %+v, was %+v", order, rep.Summary, first.Summary)
		}
		series := 0
		for _, b := range rep.Backends {
			if !b.NoConc {
				series++
			}
			if b.URL == target && (b.OK != 2 || b.LastOK == "" || !b.NoConc) {
				t.Errorf("%s: target %+v", order, b)
			}
			if b.URL == "(other)" {
				t.Errorf("%s: a row went to (other): %+v", order, b)
			}
		}
		if series > reportMaxBackends || len(rep.Backends) != 15 {
			t.Errorf("%s: %d rows, %d with concurrency", order, len(rep.Backends), series)
		}
		if f := findInsight(rep.Findings, "report_backend_silent"); f != nil {
			t.Errorf("%s: %s", order, f.Detail)
		}
	}
	// A real outage past the 12th still is one.
	var down []Record
	for i := range 13 {
		if url(i) != target {
			down = append(down, Record{Time: now.Add(-20 * time.Hour), Model: fmt.Sprintf("m%02d", i), KeyID: "k", Backend: url(i), Status: 200})
		}
	}
	for i := range 6 {
		down = append(down, Record{Time: now.Add(-time.Duration(i+1) * time.Hour), Model: model, KeyID: "k", Backend: target, Status: 502,
			Error: "reading upstream: connection reset by peer", Fail: failTransport})
	}
	rep := rptBuild(t, cfg, nil, now, down)
	if f := findInsight(rep.Findings, "report_backend_silent"); f == nil || f.Severity != "crit" || !strings.Contains(f.Detail, hostOf(target)) {
		t.Errorf("the silent server isn't reported: %+v", f)
	}
}

// A saved report missing what the page reads is damaged, not shown.
func TestReportSavedShape(t *testing.T) {
	st := newReportStore(t.TempDir())
	os.MkdirAll(st.dir, 0o700)
	for name, data := range map[string]string{
		"scan null":       `{"version":1,"days":1,"scan":null,"summary":{},"concurrency":{}}`,
		"no summary":      `{"version":1,"days":1,"scan":{},"concurrency":{}}`,
		"summary string":  `{"version":1,"days":1,"scan":{},"summary":"x","concurrency":{}}`,
		"a null key row":  `{"version":1,"days":1,"scan":{},"summary":{},"concurrency":{},"keys":[null]}`,
		"another version": `{"version":2,"days":1,"scan":{},"summary":{},"concurrency":{}}`,
	} {
		os.WriteFile(st.path(1), []byte(data), 0o600)
		if rep, why := st.load(1); rep != nil || !strings.Contains(why, "damaged") {
			t.Errorf("%s: %s %q", name, rep, why)
		}
	}
	// A real one, an empty range's included, loads.
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)
	cfg, keys, recs := rptScenario(now)
	for _, rs := range [][]Record{recs, nil} {
		st.finish(1, rptBuild(t, cfg, keys, now, rs), nil)
		if rep, why := st.load(1); rep == nil || why != "" {
			t.Errorf("a built report: %q", why)
		}
	}
}
