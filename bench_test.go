package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// BenchmarkProxyLargePrompt measures router overhead for a ~400 KB
// (~100k-token) chat request: parsing, facts, prompt estimate and re-marshal.
func BenchmarkProxyLargePrompt(b *testing.B) {
	log.SetOutput(io.Discard)
	defer log.SetOutput(os.Stderr)
	up := httptest.NewServer(newMockHandler([]string{"up-model"}, 0))
	defer up.Close()
	e := newTestEnvB(b, []ModelConfig{{Name: "mock", MaxPromptTokens: 200000, Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model"}}}})
	body := `{"model":"mock","messages":[{"role":"system","content":"` + strings.Repeat("lorem ipsum ", 17000) + `"},{"role":"user","content":"` + strings.Repeat("dolor sit ", 20000) + `"}]}`
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for range b.N {
		req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+e.token)
		if err := benchAnswered(client.Do(req)); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUsageWindowFull times Record-path adds into a full advisor window
// (they hold the usage lock, so every request waits on the slowest one).
func BenchmarkUsageWindowFull(b *testing.B) {
	u, err := openUsage(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer u.Close()
	now := time.Now().UTC()
	rec := Record{ID: "req-0123456789abcdef", Time: now, KeyID: "k1", User: "demo-app", Model: "example-chat", Backend: "http://192.0.2.25:8000/v1", Endpoint: "/chat/completions", Status: 200}
	for range maxWindow + maxWindow/4 {
		u.add(&rec)
	}
	var worst time.Duration
	b.ResetTimer()
	for range b.N {
		t0 := time.Now()
		u.mu.Lock()
		u.add(&rec)
		u.mu.Unlock()
		worst = max(worst, time.Since(t0))
	}
	b.ReportMetric(float64(worst.Microseconds())/1000, "worst-ms")
}

// BenchmarkAdvisorClientRules runs the per-client rules over 200,000 records
// of one failing client (the worst case for the timeout and retry rules).
func BenchmarkAdvisorClientRules(b *testing.B) {
	now := time.Now()
	recs := make([]Record, 200_000)
	for i := range recs {
		recs[i] = Record{Time: now.Add(-time.Duration(i) * 400 * time.Millisecond), User: "u", Status: 200,
			Error: "client disconnected", LatencyMs: int64(30_000 + i%60_000), ReqHash: fmt.Sprintf("h%d", i%500)}
		if i%3 == 0 {
			recs[i].Status = 429
		}
	}
	ar := advRecs(recs)
	b.ResetTimer()
	for range b.N {
		ruleClientTimeout("u", ar)
		ruleRetryStorm("u", ar)
	}
}

// BenchmarkAdvise runs the whole advisor over a full 200,000-record window:
// four models, twenty clients, some failing.
func BenchmarkAdvise(b *testing.B) {
	now := time.Now()
	recs := make([]Record, 200_000)
	models := []string{"a", "b", "c", "local/x"}
	for i := range recs {
		recs[i] = Record{Time: now.Add(-time.Duration(len(recs)-i) * 400 * time.Millisecond), User: fmt.Sprintf("u%d", i%20),
			Model: models[i%4], Status: 200, LatencyMs: int64(1000 + i%60_000), CompletionTokens: int64(i % 4000), PromptTokens: 1000,
			ReqHash: fmt.Sprintf("h%d", i%500)}
		if i%7 == 0 {
			recs[i].Status, recs[i].Error = 499, "client disconnected"
		}
	}
	var cfg []ModelConfig
	for _, m := range []string{"a", "b", "c", "local/*"} {
		cfg = append(cfg, ModelConfig{Name: m, Backends: []BackendConfig{{URL: "http://gpu/v1"}}})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer() // the window copy is Usage.Window's, not the advisor's
		in := adviceInput{now: now, records: append([]Record(nil), recs...), models: cfg, engines: map[string][]engineFacts{}}
		b.StartTimer()
		advise(in)
	}
}

// BenchmarkWideRequest measures a request at the top-level field limit.
func BenchmarkWideRequest(b *testing.B) {
	var body strings.Builder
	body.WriteString(`{"model":"m"`)
	for i := range maxRequestFields - 1 {
		fmt.Fprintf(&body, `,"f%d":0`, i)
	}
	body.WriteString("}")
	data := []byte(body.String())
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		var req map[string]json.RawMessage
		if err := json.Unmarshal(data, &req); err != nil {
			b.Fatal(err)
		}
		attempt := make(map[string]json.RawMessage, len(req)+2)
		for k, v := range req {
			attempt[k] = v
		}
		if _, err := json.Marshal(attempt); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEventTextsWideDelta(b *testing.B) {
	for _, n := range []int{100, 1000, 4000} {
		ev := wideDelta(n)
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for range b.N {
				eventTexts(ev)
			}
		})
	}
}

func BenchmarkSafeLogLine(b *testing.B) {
	for _, n := range []int{1, 1024} {
		b.Run(fmt.Sprint(n, "keys"), func(b *testing.B) {
			var keys []string
			for i := range n {
				keys = append(keys, a117Key(i))
			}
			l := newSafeLog(writerFunc(func(p []byte) (int, error) { return len(p), nil }))
			l.learn(a117Keys(keys...))
			line := []byte("2026/10/23 12:00:00 http: TLS handshake error from 10.0.0.1:5000: EOF\n")
			b.ReportAllocs()
			for b.Loop() {
				l.Write(line)
			}
		})
	}
}
