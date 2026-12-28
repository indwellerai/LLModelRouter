package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"llmodelrouter/internal/prom"
)

// sglangSample is SGLang's /metrics as its docs show it (--enable-metrics),
// with two data-parallel ranks reporting under the same model.
const sglangSample = `# HELP sglang:prompt_tokens_total Number of prefill tokens processed.
# TYPE sglang:prompt_tokens_total counter
sglang:prompt_tokens_total{model_name="qwen"} 1000.0
sglang:prompt_tokens_total{model_name="qwen",dp="1"} 1000.0
# TYPE sglang:generation_tokens_total counter
sglang:generation_tokens_total{model_name="qwen"} 500.0
sglang:generation_tokens_total{model_name="qwen",dp="1"} 500.0
# TYPE sglang:token_usage gauge
sglang:token_usage{model_name="qwen"} 0.28
# TYPE sglang:cache_hit_rate gauge
sglang:cache_hit_rate{model_name="qwen"} 0.6
sglang:cache_hit_rate{model_name="qwen",dp="1"} 0.8
# TYPE sglang:num_running_reqs gauge
sglang:num_running_reqs{model_name="qwen"} 5.0
sglang:num_running_reqs{model_name="qwen",dp="1"} 3.0
# TYPE sglang:num_queue_reqs gauge
sglang:num_queue_reqs{model_name="qwen"} 2.0
# TYPE sglang:gen_throughput gauge
sglang:gen_throughput{model_name="qwen"} 86.5
# TYPE sglang:time_to_first_token_seconds histogram
sglang:time_to_first_token_seconds_bucket{le="0.1",model_name="qwen"} 10.0
sglang:time_to_first_token_seconds_bucket{le="0.5",model_name="qwen"} 20.0
sglang:time_to_first_token_seconds_bucket{le="+Inf",model_name="qwen"} 20.0
sglang:time_to_first_token_seconds_sum{model_name="qwen"} 3.0
sglang:time_to_first_token_seconds_count{model_name="qwen"} 20.0
# TYPE sglang:func_latency_seconds histogram
sglang:func_latency_seconds_bucket{le="0.1",name="generate_request"} 4.0
`

// TestComputeSGLang: running and waiting add up across ranks, the KV cache
// is token_usage, rates come from the counters, the radix-cache hit rate is
// the ranks' mean, and the first-token percentiles come from the histogram.
func TestComputeSGLang(t *testing.T) {
	samples, err := prom.ParseFor([]byte(sglangSample), engineFamily)
	if err != nil {
		t.Fatal(err)
	}
	st := &engineState{kind: "sglang"}
	t0 := time.Now()
	st.compute(prom.Index(samples), t0)
	s := st.snap
	if s.Engine != "sglang" || *s.Running != 8 || *s.Waiting != 2 || *s.KVCache != 0.28 {
		t.Fatalf("gauges: %+v", s)
	}
	if s.PrefixHit == nil || *s.PrefixHit < 0.699 || *s.PrefixHit > 0.701 {
		t.Fatalf("prefix hit (mean of 0.6 and 0.8): %v", s.PrefixHit)
	}
	if strings.Join(s.Models, ",") != "qwen" {
		t.Fatalf("models: %v", s.Models)
	}
	next := strings.NewReplacer("} 1000.0", "} 1200.0", "} 500.0", "} 600.0",
		`le="0.1",model_name="qwen"} 10.0`, `le="0.1",model_name="qwen"} 30.0`,
		`le="0.5",model_name="qwen"} 20.0`, `le="0.5",model_name="qwen"} 40.0`,
		`le="+Inf",model_name="qwen"} 20.0`, `le="+Inf",model_name="qwen"} 40.0`).Replace(sglangSample)
	samples, _ = prom.ParseFor([]byte(next), engineFamily)
	st.compute(prom.Index(samples), t0.Add(2*time.Second))
	s = st.snap
	if s.PromptTPS == nil || *s.PromptTPS != 200 || *s.GenTPS != 100 {
		t.Fatalf("rates: %v %v", s.PromptTPS, s.GenTPS)
	}
	if s.TTFTp50 == nil || *s.TTFTp50 > 100 {
		t.Fatalf("first token p50 (all 20 new requests under 0.1 s): %v", s.TTFTp50)
	}
}

// TestScrapeSGLang: the scraper recognizes an SGLang server, reads its load
// and context window (from /models, like vLLM), and routing counts its queue.
func TestScrapeSGLang(t *testing.T) {
	mb, srv := startMockEngine(t, "sglang")
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: srv.URL + "/v1", Model: "up-model"}}}})
	for range 3 {
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[{"role":"user","content":"a b c d"}]}`)
	}
	mb.mu.Lock()
	mb.extraWaiting = 3
	mb.mu.Unlock()
	e.s.scraper.tick(true)

	_, body := e.do(t, "GET", "/admin/metrics", adminKey, "")
	var res struct {
		Servers []struct {
			Snapshot EngineSnapshot `json:"snapshot"`
		} `json:"servers"`
	}
	if err := json.Unmarshal([]byte(body), &res); err != nil || len(res.Servers) != 1 {
		t.Fatalf("metrics: %v %s", err, body)
	}
	s := res.Servers[0].Snapshot
	if s.Engine != "sglang" || s.Health != "up" || s.Waiting == nil || *s.Waiting != 3 || s.KVCache == nil || s.GenTotal == nil || *s.GenTotal == 0 {
		t.Fatalf("snapshot: %+v", s)
	}
	if s.PrefixHit == nil || s.ContextLen == nil || *s.ContextLen != 32768 {
		t.Fatalf("prefix hit %v, context %v", s.PrefixHit, s.ContextLen)
	}
	// The engine's own queue counts as load (routing reads it like vLLM's).
	b := e.s.router.Load().exact["m"].Backends[0]
	if q := b.eng.Load().queued(time.Now().UnixNano()); q != 3 {
		t.Fatalf("queued for routing: %d", q)
	}
}

// TestSGLangAdvice: the one-click repetition penalty and the queueing advice
// speak SGLang.
func TestSGLangAdvice(t *testing.T) {
	sg := []engineFacts{{Snap: EngineSnapshot{Engine: "sglang"}}}
	if oneEngine(sg) != "sglang" {
		t.Fatal("SGLang isn't one engine")
	}
	if oneEngine(append(sg, engineFacts{Snap: EngineSnapshot{Engine: "vllm"}})) != "" {
		t.Fatal("mixed engines")
	}
}
