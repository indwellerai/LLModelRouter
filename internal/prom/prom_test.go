package prom

import (
	"math"
	"testing"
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

func mustParse(t *testing.T, s string) []Sample {
	t.Helper()
	ss, err := Parse([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return ss
}

func TestParseProm(t *testing.T) {
	m := Index(mustParse(t, vllmSample))
	if v, _ := m.Sum("vllm:num_requests_running"); v != 3 {
		t.Fatalf("running %v", v)
	}
	if v, ok := m.Sum("vllm:gpu_cache_usage_perc", "vllm:kv_cache_usage_perc"); !ok || v != 0.42 {
		t.Fatalf("kv fallback name: %v %v", v, ok)
	}
	if f := m.SumBy("finished_reason", "vllm:request_success_total"); f["stop"] != 9 || f["length"] != 1 {
		t.Fatalf("finished %v", f)
	}
	h := m.Hist("vllm:time_to_first_token_seconds")
	if h[0.1] != 2 || h[math.Inf(1)] != 10 {
		t.Fatalf("hist %v", h)
	}
	w := m["weird_label"]
	if len(w) != 1 || w[0].Labels["a"] != `x"y,z}` || w[0].Value != 7 {
		t.Fatalf("escaped labels/timestamp: %+v", w)
	}
	if got := m.LabelValues("model_name"); len(got) != 1 || got[0] != "qwopus" {
		t.Fatalf("models %v", got)
	}
}

func TestQuantile(t *testing.T) {
	b := map[float64]float64{0.1: 2, 0.5: 8, math.Inf(1): 10}
	if v, _ := Quantile(0.5, b); math.Abs(v-0.3) > 1e-9 { // rank 5 lies 3/6 of the way through (0.1, 0.5]
		t.Fatalf("p50 %v", v)
	}
	if v, _ := Quantile(0.95, b); v != 0.5 { // falls in +Inf bucket -> highest finite bound
		t.Fatalf("p95 %v", v)
	}
	if _, ok := Quantile(0.5, map[float64]float64{math.Inf(1): 0}); ok {
		t.Fatal("empty histogram should report no value")
	}
	if _, ok := HistDelta(map[float64]float64{1: 3}, map[float64]float64{1: 5}); ok {
		t.Fatal("decreasing buckets must be treated as a reset")
	}
}

func FuzzParseProm(f *testing.F) {
	f.Add([]byte("vllm:num_requests_running{model_name=\"m\"} 3\n# HELP x y\nvllm:x_bucket{le=\"+Inf\"} 5 1700000000\n"))
	f.Add([]byte("a{b=\"c\\\"d\"} NaN\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		ss, _ := Parse(data)
		Index(ss)
	})
}

// ParseFor keeps only the samples whose name keep accepts, label sets and
// histogram series included; nil keeps all.
func TestParseForKeep(t *testing.T) {
	keep := func(name []byte) bool { return string(name) == "vllm:num_requests_running" }
	ss, err := ParseFor([]byte(vllmSample), keep)
	if err != nil || len(ss) != 1 || ss[0].Value != 3 || ss[0].Labels["model_name"] != "qwopus" {
		t.Fatalf("%+v %v", ss, err)
	}
	all, _ := ParseFor([]byte(vllmSample), nil)
	if len(all) != 12 {
		t.Fatalf("nil keep kept %d of 12", len(all))
	}
}
