package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"time"
)

func TestCostTracking(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "cloud", Backends: []BackendConfig{{URL: up.URL + "/v1"}}, Pricing: &Pricing{Input: 2, Output: 10}, MaxOutputTokens: 4096},
		{Name: "local", Backends: []BackendConfig{{URL: deadURL(t) + "/v1"}}, Fallbacks: []string{"cloud"}},
	})
	// 3 prompt words, reply "echo: a b c" = 4 completion words.
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"cloud","messages":[{"role":"user","content":"a b c"}]}`)
	a := e.waitUsage(t, "alice", 1)
	want := (3*2.0 + 4*10.0) / 1e6
	if math.Abs(a.Cost-want) > 1e-12 {
		t.Fatalf("cost %v want %v", a.Cost, want)
	}
	// A fallback is charged at the serving model's price.
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"local","messages":[{"role":"user","content":"a b c"}]}`)
	a = e.waitUsage(t, "alice", 2)
	if math.Abs(a.Cost-2*want) > 1e-12 {
		t.Fatalf("fallback cost: %v", a.Cost)
	}
	_, keys := e.do(t, "GET", "/admin/keys", adminKey, "")
	if !strings.Contains(keys, `"cost_30d":`) {
		t.Fatal("key view should include cost")
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"pricing":{"input":-1,"output":1}}]}`)); err == nil {
		t.Fatal("negative price accepted")
	}
}

// H10: a request that outlives shutdown can't crash the process.
func TestUsageRecordAfterClose(t *testing.T) {
	u, err := openUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	u.Close()
	u.Record(Record{Time: time.Now(), User: "late"}) // must not panic
	if h := u.health(); h.Dropped != 1 {
		t.Fatalf("late record should count as dropped: %+v", h)
	}
	u.Close() // idempotent
}

// H13: write failures are counted and reported.
func TestUsageWriteErrorsReported(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores permissions")
	}
	dir := t.TempDir()
	u, _ := openUsage(dir)
	defer u.Close()
	os.Chmod(dir, 0o500)
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	u.Record(Record{Time: time.Now(), User: "x", TotalTokens: 5})
	if err := u.flush(t.Context()); err == nil {
		t.Fatal("flush should report the failed write")
	}
	h := u.health()
	if h.WriteErrors == 0 || h.LastError == "" {
		t.Fatalf("write errors not counted: %+v", h)
	}
	ins := ruleStorage(adviceInput{ops: opsFacts{Storage: h}})
	if ins == nil || ins.Severity != "crit" {
		t.Fatalf("advisor should flag it: %+v", ins)
	}
}

// M2: impossible token counts are ignored, not added to quotas.
func TestInvalidUsageIgnored(t *testing.T) {
	var r Record
	u := usageJSON{PromptTokens: -5, CompletionTokens: 10}
	u.apply(&r)
	if r.TotalTokens != 0 || !r.TokensUnknown {
		t.Fatalf("negative usage applied: %+v", r)
	}
	u = usageJSON{PromptTokens: 1, CompletionTokens: 5e9}
	r = Record{}
	u.apply(&r)
	if r.CompletionTokens != 0 {
		t.Fatal("absurd usage applied")
	}
}

func TestRetryBudget(t *testing.T) {
	var rb retryBudget
	n := 0
	for rb.spend() {
		n++
		if n > 100 {
			break
		}
	}
	if n != 20 {
		t.Fatalf("budget allowed %d retries, cap 20", n)
	}
	for range 10 {
		rb.earn()
	}
	if !rb.spend() {
		t.Fatal("ten requests earn two retries")
	}
}

// Record never waits: a full queue drops (and counts) at once.
func TestUsageRecordNeverBlocks(t *testing.T) {
	u := &Usage{ch: make(chan Record, 1), days: map[aggKey]*Agg{}, lastUsed: map[string]time.Time{}, keyDays: map[string]map[string]int64{}}
	u.Record(Record{Time: time.Now()})
	t0 := time.Now()
	u.Record(Record{Time: time.Now()}) // nobody drains the queue
	if d := time.Since(t0); d > 50*time.Millisecond {
		t.Fatalf("Record waited %s", d)
	}
	if u.dropped.Load() != 1 {
		t.Fatalf("dropped %d", u.dropped.Load())
	}
}

// Records say why their backend was chosen and how long failed attempts took.
func TestPickedAndFailedTime(t *testing.T) {
	slowFail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(120 * time.Millisecond)
		w.WriteHeader(503)
	}))
	t.Cleanup(slowFail.Close)
	a, b := mockUpstream(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "one", Backends: []BackendConfig{{URL: a.URL + "/v1", Model: "up-model"}}},
		{Name: "two", Backends: []BackendConfig{{URL: a.URL + "/v1", Model: "up-model"}, {URL: b.URL + "/v1", Model: "up-model"}}},
		{Name: "fo", Backends: []BackendConfig{{URL: slowFail.URL + "/v1", Metrics: "off"}, {URL: b.URL + "/v1", Model: "up-model", Priority: 1}}},
	})
	pick := func(model string) Record {
		t.Helper()
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"`+model+`","messages":[]}`)
		e.s.usage.flush(t.Context())
		return e.s.usage.Recent(1)[0]
	}
	if r := pick("one"); r.Picked != "only backend" {
		t.Fatalf("one: %q", r.Picked)
	}
	if r := pick("two"); !strings.HasPrefix(r.Picked, "least loaded of 2") {
		t.Fatalf("two: %q", r.Picked)
	}
	if r := pick("fo"); r.Picked != "failover (attempt 2)" || r.FailedMs < 100 {
		t.Fatalf("failover: %q, failed %d ms", r.Picked, r.FailedMs)
	}
}

// C1: one oversized usage line must not stop the router from starting.
func TestOversizedUsageLineDoesNotBlockStartup(t *testing.T) {
	dir := t.TempDir()
	rec := func(id string) string {
		b, _ := json.Marshal(Record{ID: id, Time: time.Now().UTC(), User: "u", Model: "m", Status: 200})
		return string(b) + "\n"
	}
	huge := `{"id":"x","model":"` + strings.Repeat("a", 5<<20) + `"}` + "\n"
	path := filepath.Join(dir, "usage-"+time.Now().Format("2006-01")+".jsonl")
	if err := os.WriteFile(path, []byte(rec("a")+huge+rec("b")+"not json\n"+rec("c")), 0o600); err != nil {
		t.Fatal(err)
	}
	u, err := openUsage(dir)
	if err != nil {
		t.Fatalf("startup failed on an oversized record: %v", err)
	}
	defer u.Close()
	if a := u.Totals(daysAgo(0), byUser)["u"]; a == nil || a.Requests != 3 {
		t.Fatalf("records around the bad lines should load: %+v", a)
	}
}

func TestUsageRecordTooLargeNotWritten(t *testing.T) {
	dir := t.TempDir()
	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	u.Record(Record{ID: "big", Time: time.Now().UTC(), Error: strings.Repeat("e", maxRecordBytes)})
	u.Record(Record{ID: "ok", Time: time.Now().UTC()})
	u.Close()
	files, _ := filepath.Glob(filepath.Join(dir, "usage-*.jsonl"))
	if len(files) != 1 {
		t.Fatalf("files %v", files)
	}
	data, _ := os.ReadFile(files[0])
	// A record's strings are capped before it's kept
	// (boundRecord), so the huge error is written short, not dropped.
	if !strings.Contains(string(data), `"big"`) || !strings.Contains(string(data), `"ok"`) || len(data) > 4096 {
		t.Fatalf("records with capped fields should be kept: %d bytes", len(data))
	}
	if st, _ := os.Stat(files[0]); st.Mode().Perm() != 0o600 {
		t.Fatalf("usage file mode %v, want 0600", st.Mode().Perm())
	}
}

// M3: timestamps recorded out of order still expire.
func TestRPMOutOfOrder(t *testing.T) {
	ks := &KeyStore{rpm: map[string][]time.Time{}}
	k := &Key{ID: "k", RPM: 2}
	t0 := time.Now()
	ks.allowRate(k, t0.Add(40*time.Second))
	ks.allowRate(k, t0)
	if ok, _ := ks.allowRate(k, t0.Add(70*time.Second)); !ok {
		t.Fatal("the t0 entry expired; one slot should be free")
	}
}

// H12: a generated answer without usage isn't a known zero (it
// is estimated, so quotas count it).
func TestMissingUsageIsUnknown(t *testing.T) {
	up, _ := slowUpstream(t, 0)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if r := lastRecord(t, e); !r.Estimated || r.TokensUnknown || r.CompletionTokens == 0 {
		t.Fatalf("record should carry an estimate: %+v", r)
	}
}

// M1: a stream the client abandons is estimated like max_prompt_tokens does,
// so an inline image counts ~1k tokens, not its base64 length / 4.
func TestAbandonedStreamEstimateIgnoresMediaSize(t *testing.T) {
	up := sseUpstream(t, 200, 10*time.Millisecond, false)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	img := "data:image/png;base64," + strings.Repeat("A", 1<<20)
	body, _ := json.Marshal(map[string]any{"model": "m", "stream": true, "messages": []any{map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "text", "text": "what is this?"},
		map[string]any{"type": "image_url", "image_url": map[string]any{"url": img}},
	}}}})
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(resp.Body)
	for n := 0; sc.Scan() && n < 6; {
		if strings.HasPrefix(sc.Text(), "data:") {
			n++
		}
	}
	resp.Body.Close()
	r := lastRecord(t, e)
	if !r.Estimated || r.PromptTokens == 0 || r.PromptTokens > 2000 {
		t.Fatalf("a 1 MB image should be estimated at ~1k prompt tokens, got %d (%+v)", r.PromptTokens, r)
	}
}

// H7: after a write error the usage writer reopens its file and keeps going.
func TestUsageWriterRecovers(t *testing.T) {
	var mu sync.Mutex
	var broken atomic.Bool
	got := &strings.Builder{}
	oldOpen, oldRetry := openUsageFile, usageRetry
	openUsageFile = func(string) (io.WriteCloser, error) { return flakySink{&mu, &broken, got}, nil }
	usageRetry = 50 * time.Millisecond
	t.Cleanup(func() { openUsageFile, usageRetry = oldOpen, oldRetry })
	u, err := openUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	broken.Store(true)
	u.Record(Record{ID: "lost", Time: time.Now()})
	if err := u.flush(t.Context()); err == nil {
		t.Fatal("the failed write should be reported")
	}
	broken.Store(false)
	time.Sleep(80 * time.Millisecond)
	u.Record(Record{ID: "kept", Time: time.Now()})
	if err := u.flush(t.Context()); err != nil {
		t.Fatalf("writing should work again: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(got.String(), `"kept"`) {
		t.Fatalf("the record after recovery should reach the file: %q", got.String())
	}
	if h := u.health(); h.LastError != "" || h.WriteErrors == 0 {
		t.Fatalf("recovery clears the last error but keeps the count: %+v", h)
	}
}

// flakySink fails its writes while broken is set.
type flakySink struct {
	mu     *sync.Mutex
	broken *atomic.Bool
	got    *strings.Builder
}

func (f flakySink) Write(p []byte) (int, error) {
	if f.broken.Load() {
		return 0, errors.New("no space left on device")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.got.Write(p)
}

func (f flakySink) Close() error { return nil }

// H6: an empty usage block isn't a known zero (it's estimated),
// and a total below its parts is corrected.
func TestUsageValidation(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"message":{"content":"hi"},"finish_reason":"stop"}],"usage":{}}`))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[{"role":"user","content":"`+strings.Repeat("word ", 200)+`"}]}`)
	if r := lastRecord(t, e); !r.Estimated || r.TokensUnknown || r.PromptTokens == 0 || r.CompletionTokens == 0 {
		t.Fatalf("usage {} should be estimated: %+v", r)
	}
	var rec Record
	(&usageJSON{PromptTokens: 100, CompletionTokens: 100, TotalTokens: 1}).apply(&rec)
	if rec.TotalTokens != 200 {
		t.Fatalf("total below its parts: got %d, want 200", rec.TotalTokens)
	}
}

// M3: impossible cache counts are dropped.
func TestCacheCountsValidated(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":1},"timings":{"cache_n":-500}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if r := lastRecord(t, e); r.CachedTokens != nil {
		t.Fatalf("cache_n -500 recorded as %d", *r.CachedTokens)
	}
	rec := Record{PromptTokens: 10, CompletionTokens: 5, ReasoningTokens: 50}
	c := int64(99)
	rec.CachedTokens = &c
	checkDetails(&rec)
	if rec.CachedTokens != nil || rec.ReasoningTokens != 0 {
		t.Fatalf("details above their totals kept: %+v", rec)
	}
}

// M9: early answers are counted in /metrics.
func TestRejectionsCounted(t *testing.T) {
	e := newTestEnv(t, nil)
	e.do(t, "POST", "/v1/chat/completions", "sk-mr-wrong", `{"model":"m"}`)
	e.do(t, "POST", "/v1/chat/completions", e.token, `not json`)
	_, body := e.do(t, "GET", "/metrics", adminKey, "")
	for _, want := range []string{`llmodelrouter_rejections_total{reason="auth"} 1`, `llmodelrouter_rejections_total{reason="bad_request"} 1`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %s", want)
		}
	}
}

// H5: without usage, every choice and Responses function-call arguments are
// counted.
func TestNonStreamEstimateCountsEverything(t *testing.T) {
	var rec Record
	two := `{"choices":[{"message":{"content":"abcd"}},{"message":{"content":"` + strings.Repeat("x", 4000) + `"}}]}`
	if n := answerFacts([]byte(two), &rec); n < 4004 {
		t.Fatalf("two choices counted as %d bytes", n)
	}
	fn := `{"output":[{"type":"function_call","name":"f","arguments":"` + strings.Repeat("y", 4000) + `"}]}`
	if n := answerFacts([]byte(fn), &rec); n < 4000 {
		t.Fatalf("function call arguments counted as %d bytes", n)
	}
}

// M5: token quotas count requests in flight by what they may use.
func TestQuotaCountsInFlight(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	got := make(chan struct{}, 4)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- struct{}{}
		<-release
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	tok, k, _ := e.s.keys.AddWith(Key{Name: "capped", DailyTokens: 100})
	done := make(chan int)
	go func() {
		resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","max_tokens":100}`)
		done <- resp.StatusCode
	}()
	<-got
	if h := e.s.holds.get(k.ID); h < 100 {
		t.Fatalf("held %d tokens for a request capped at 100", h)
	}
	// A client timeout: without the reservation the request would wait on
	// the stalled backend.
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","max_tokens":10}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("a second request while the first may use the whole quota was sent upstream: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 429 {
		t.Fatalf("a second request while the first may use the whole quota: %d", resp.StatusCode)
	}
	once.Do(func() { close(release) })
	if code := <-done; code != 200 {
		t.Fatalf("first: %d", code)
	}
	if h := e.s.holds.get(k.ID); h != 0 {
		t.Fatalf("%d tokens still held after the request finished", h)
	}
}

// M5: cached prompt tokens are priced at cached_input.
func TestCachedInputPricing(t *testing.T) {
	cached := int64(800)
	r := Record{PromptTokens: 1000, CompletionTokens: 100, CachedTokens: &cached}
	half := 0.5
	p := Pricing{Input: 2, Output: 8, CachedInput: &half}
	if got, want := p.cost(&r), (200*2+800*0.5+100*8)/1e6; got != want {
		t.Fatalf("cost %v, want %v", got, want)
	}
	if got := (&Pricing{Input: 2, Output: 8}).cost(&r); got != (1000*2+100*8)/1e6 {
		t.Fatalf("without cached_input: %v", got)
	}
}

// H2: an out-of-range cap is refused before accounting; a reservation uses
// the model's default cap; concurrent requests can't pass on the same quota.
func TestQuotaReservations(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	var reached atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		<-release
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{
		{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}},
		{Name: "d", Defaults: map[string]json.RawMessage{"max_tokens": json.RawMessage("50000")}, Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}},
	})
	t.Cleanup(func() { once.Do(func() { close(release) }) }) // runs before the servers close
	tok, k, _ := e.s.keys.AddWith(Key{Name: "q", DailyTokens: 1000})
	client := &http.Client{Timeout: 5 * time.Second}
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","max_tokens":1e30}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := client.Do(req) // a timeout: it was sent upstream
	if err != nil {
		t.Fatalf("max_tokens 1e30 was sent upstream: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Fatalf("max_tokens 1e30: %d", resp.StatusCode)
	}

	big, kb, _ := e.s.keys.AddWith(Key{Name: "big", DailyTokens: 1 << 40})
	done := make(chan struct{})
	go func() { e.do(t, "POST", "/v1/chat/completions", big, `{"model":"d"}`); close(done) }()
	for reached.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if h := e.s.holds.get(kb.ID); h < 50000 {
		t.Fatalf("a request whose model defaults max_tokens to 50000 held %d", h)
	}

	var wg sync.WaitGroup
	var admitted atomic.Int32
	start := make(chan struct{})
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","max_tokens":600}`))
			req.Header.Set("Authorization", "Bearer "+tok)
			if resp, err := client.Do(req); err == nil {
				resp.Body.Close()
			}
		}()
	}
	before := reached.Load()
	close(start)
	time.Sleep(500 * time.Millisecond)
	admitted.Store(reached.Load() - before)
	once.Do(func() { close(release) })
	wg.Wait()
	<-done
	if n := admitted.Load(); n > 2 {
		t.Fatalf("%d requests of up to 600 tokens admitted on a 1000-token quota at once", n)
	}
	if h := e.s.holds.get(k.ID); h != 0 {
		t.Fatalf("%d still held", h)
	}
}

// A closed month's totals come from its summary, which is rewritten when the
// file changes; retention deletes old months.
func TestMonthSummaries(t *testing.T) {
	dir := t.TempDir()
	month := time.Now().UTC().AddDate(0, -3, 0)
	path := filepath.Join(dir, "usage-"+month.Format("2006-01")+".jsonl")
	var b strings.Builder
	for i := range 50 {
		r := Record{Time: month.Add(time.Duration(i) * time.Hour), KeyID: "k", User: "u", Model: "m", Status: 200, TotalTokens: 10, PromptTokens: 4, CompletionTokens: 6}
		line, _ := json.Marshal(r)
		b.Write(line)
		b.WriteString("\n")
	}
	os.WriteFile(path, []byte(b.String()), 0o600)
	total := func(u *Usage) int64 {
		var n int64
		for _, a := range u.Totals("0000-00-00", func(aggKey) string { return "" }) {
			n += a.TotalTokens
		}
		return n
	}
	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if n := total(u); n != 500 {
		t.Fatalf("first start: %d tokens", n)
	}
	u.Close()
	if _, err := os.Stat(sumPath(path)); err != nil {
		t.Fatal("no summary written for a closed month")
	}
	u, _ = openUsage(dir)
	if n := total(u); n != 500 {
		t.Fatalf("from the summary: %d tokens", n)
	}
	u.Close()
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	line, _ := json.Marshal(Record{Time: month.Add(time.Hour), User: "u", Model: "m", Status: 200, TotalTokens: 7})
	f.Write(append(line, '\n'))
	f.Close()
	u, _ = openUsage(dir)
	if n := total(u); n != 507 {
		t.Fatalf("after the file changed: %d tokens (stale summary used?)", n)
	}
	if n, err := u.pruneFiles(2, time.Now(), time.Time{}); err != nil || n != 1 {
		t.Fatalf("retention removed %d (%v)", n, err)
	}
	u.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("old month still there")
	}
	if _, err := os.Stat(sumPath(path)); !os.IsNotExist(err) {
		t.Fatal("its summary still there")
	}
}

// M9: holds saturate instead of wrapping negative.
func TestHoldsSaturate(t *testing.T) {
	var q quotaHolds
	for range 40 {
		q.reserve("k", time.Now(), satMul(1e15, 256), func(int64, int64) bool { return true })
	}
	if h := q.get("k"); h <= 0 {
		t.Fatalf("hold wrapped to %d", h)
	}
}

// L1: valid usage after a broken block makes the tokens known again.
func TestA14UsageClearsUnknown(t *testing.T) {
	rec := Record{}
	(&usageJSON{PromptTokens: -1}).apply(&rec)
	if !rec.TokensUnknown {
		t.Fatal("broken usage not flagged")
	}
	(&usageJSON{PromptTokens: 5, CompletionTokens: 2, TotalTokens: 7}).apply(&rec)
	if rec.TotalTokens != 7 || rec.TokensUnknown {
		t.Fatalf("%+v", rec)
	}
}

// M4: a summary cache with a null or nonsense entry is ignored (the month is
// replayed from its records), and merging one never panics.
func TestA15BadSummaryCache(t *testing.T) {
	for _, js := range []string{
		`{"key_aggs":{"k":{"2026-01-01":null}}}`,
		`{"key_days":{"k":{"not a day":5}}}`,
		`{"days":[{"day":"2026-01-01","agg":{"requests":-3}}]}`,
		`{"key_aggs":{"k":{"2026-01-01":{"cost":-1}}}}`,
	} {
		var sum monthSum
		if err := json.Unmarshal([]byte(js), &sum); err != nil {
			t.Fatal(err)
		}
		if sum.valid() {
			t.Errorf("accepted %s", js)
		}
		u := &Usage{days: map[aggKey]*Agg{}, lastUsed: map[string]time.Time{}, keyDays: map[string]map[string]int64{}}
		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("%s: merge panicked: %v", js, p)
				}
			}()
			u.mergeSum(&sum)
		}()
	}
	// End to end: a month whose summary is broken still loads its records.
	s, _ := a15Server(t, `{"models":[]}`, nil)
	dir := s.usage.dir
	s.usage.Close()
	month := time.Now().UTC().AddDate(0, -1, 0)
	path := filepath.Join(dir, "usage-"+month.Format("2006-01")+".jsonl")
	rec, _ := json.Marshal(Record{Time: month, ID: "r1", KeyID: "k1", User: "u", Model: "m", Status: 200, PromptTokens: 5, TotalTokens: 5})
	if err := os.WriteFile(path, append(rec, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	st, _ := os.Stat(path)
	bad, _ := json.Marshal(map[string]any{"size": st.Size(), "mtime": st.ModTime().UnixNano(), "key_aggs": map[string]any{"k1": map[string]any{month.Format("2006-01-02"): nil}}})
	if err := os.WriteFile(sumPath(path), bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := readMonthSum(path, st); ok {
		t.Fatal("the broken summary was used")
	}
}

// H8: rerank and score inputs count, and without usage from the backend they
// are estimated, so token quotas see them.
func TestA15RerankCountsForQuota(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"results":[{"index":0,"relevance_score":0.9}]}`)), nil
	})
	// A quota two of them fit (each request's own estimate counts at
	// admission one larger than the whole quota is a 400).
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 12000, MonthlyTokens: 12000})
	if err != nil {
		t.Fatal(err)
	}
	payload := `{"model":"m","query":"` + strings.Repeat("q", 10000) + `","documents":["` + strings.Repeat("d", 10000) + `"]}`
	codes := []int{}
	for range 3 {
		codes = append(codes, a14Request(s, tok, "/v1/rerank", payload).Code)
	}
	today, _ := s.usage.KeyTokens(k.ID, time.Now())
	if today < 4000 {
		t.Fatalf("20,000 characters of rerank input charged %d tokens (codes %v)", today, codes)
	}
	if codes[2] != 429 {
		t.Fatalf("a 12,000-token daily quota let three 5,000-token reranks through: %v", codes)
	}
	if rs := s.usage.Recent(3); !rs[len(rs)-1].Estimated && !rs[0].Estimated {
		t.Fatal("the estimate isn't marked estimated")
	}
	if n := promptChars("/score", map[string]json.RawMessage{"text_1": json.RawMessage(`"abcd"`), "text_2": json.RawMessage(`["efgh","ijkl"]`)}); n != 16 { // text_1 is read with each of text_2's
		t.Fatalf("score inputs counted as %d characters", n)
	}
}

// M1: tool schema property names count toward the prompt.
func TestA16SchemaKeysCounted(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100,"backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a15OK(r)
	})
	raw := `{"model":"m","messages":[{"role":"user","content":"hello"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"` + strings.Repeat("propertyname", 10000) + `":{"type":"string"}}}}}]}`
	if w := a14Request(s, tok, "/v1/chat/completions", raw); w.Code != 400 || calls.Load() != 0 {
		t.Fatalf("a 120,000-character property name under a 100-token limit: %d", w.Code)
	}
	var req map[string]json.RawMessage
	json.Unmarshal([]byte(`{"messages":[{"role":"user","content":"hi"}]}`), &req)
	if n := promptChars("/chat/completions", req); n != len("user")+len("hi") {
		t.Fatalf("message structure keys counted: %d", n)
	}
}

// L1: answer facts don't depend on JSON spacing.
func TestA16WhitespaceTally(t *testing.T) {
	var tally answerTally
	tally.event([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\" :\t \"hello\"}}]}\n\n"))
	tally.event([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\" : [ {\"id\":\"x\"}]}}]}\n\n"))
	rec := Record{}
	tally.apply(&rec)
	if rec.NoContent || !tally.tools {
		t.Fatalf("NoContent %v, tools %v", rec.NoContent, tally.tools)
	}
}

// H6: token IDs count as tokens, whatever the learned text ratio.
func TestA17TokenIDsExact(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":500,"backends":[{"url":"http://gpu/v1","context_tokens":500}]}]}`, a15OK)
	s.promptCal.learn(soleCalKey(s, "m"), 20000, 1000) // a ratio of 0.05 tokens per character
	body := `{"model":"m","max_tokens":1,"prompt":[` + strings.TrimSuffix(strings.Repeat("1,", 1000), ",") + `]}`
	if w := a14Request(s, tok, "/v1/completions", body); w.Code != 400 {
		t.Fatalf("1,000 token IDs under a 500-token limit: %d", w.Code)
	}
	m := measurePrompt("/completions", map[string]json.RawMessage{"prompt": json.RawMessage(`[[1,2,3],[4,5]]`)})
	if m.tokens != 5 || m.chars != 0 {
		t.Fatalf("%+v", m)
	}
}

// M7: outage writes that fail are counted.
func TestA17OutageWriteErrorsCounted(t *testing.T) {
	l := openOutageLog(t.TempDir()) // a directory: every write fails
	now := time.Now()
	l.add(Outage{Start: now, End: now, Cause: "refused"})
	l.flush()
	if l.writeErrs.Load() == 0 {
		t.Fatal("failed write not counted")
	}
	l.close()
}

// M3: a usage chunk asked for that comes after the finish (but within
// usageGrace) is still received and counted, not replaced by an estimate.
func TestA18LateUsageKept(t *testing.T) {
	oldDone, oldUsage := doneGrace, usageGrace
	doneGrace, usageGrace = 50*time.Millisecond, 3*time.Second
	defer func() { doneGrace, usageGrace = oldDone, oldUsage }()
	for _, client := range []bool{false, true} {
		t.Run(fmt.Sprintf("client_asked_%v", client), func(t *testing.T) {
			s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
				pr, pw := io.Pipe()
				// Like a real transport: the attempt's end closes the body.
				go func() { <-r.Context().Done(); pw.CloseWithError(r.Context().Err()) }()
				go func() {
					io.WriteString(pw, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n")
					io.WriteString(pw, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
					time.Sleep(300 * time.Millisecond) // the backend counts
					io.WriteString(pw, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":900,\"completion_tokens\":100,\"total_tokens\":1000}}\n\n")
					io.WriteString(pw, "data: [DONE]\n\n")
					pw.Close()
				}()
				return a14Response(r, "text/event-stream", pr), nil
			})
			body := `{"model":"m","stream":true}`
			if client {
				body = `{"model":"m","stream":true,"stream_options":{"include_usage":true}}`
			}
			w := a14Request(s, tok, "/v1/chat/completions", body)
			if w.Code != 200 {
				t.Fatalf("%d", w.Code)
			}
			if client != strings.Contains(w.Body.String(), `"total_tokens":1000`) {
				t.Fatalf("client asked %v, got usage %v", client, !client)
			}
			rec := s.usage.fullWindow()[0]
			if rec.TotalTokens != 1000 || rec.Estimated || rec.TokensUnknown {
				t.Fatalf("recorded %d tokens (estimated %v, unknown %v)", rec.TotalTokens, rec.Estimated, rec.TokensUnknown)
			}
		})
	}
}

// M2: past the scan limits, token IDs already counted are kept and the rest
// is bounded from above: never fewer tokens than the input holds.
func TestA19TokenIDsPastScanLimit(t *testing.T) {
	for _, n := range []int{scanMaxElems - 10, scanMaxElems + 10, 3 * scanMaxElems / 2} {
		raw := []byte("[" + strings.TrimSuffix(strings.Repeat("0,", n), ",") + "]")
		ps := scanPrompt(raw, "input")
		if est := (&promptCalibration{}).estimateSize("m", promptMeasure{chars: ps.chars, tokens: ps.tokens}, defaultMediaTokens); est < int64(n) {
			t.Errorf("%d token IDs estimated as %d", n, est)
		}
	}
}

// L1: a request refused while being prepared made no upstream call, and
// says so.
func TestA19AttemptsCountCalls(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a15OK(r)
	})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n":0}`); w.Code != 400 {
		t.Fatalf("n 0: %d", w.Code)
	}
	if rec := s.usage.fullWindow()[0]; calls.Load() != 0 || rec.Attempts != 0 {
		t.Fatalf("%d upstream calls, recorded %d attempts", calls.Load(), rec.Attempts)
	}
}

// H2: usage or timings of the wrong type don't make a generated answer a
// known zero: what's valid is kept, the rest is unknown and estimated.
func TestA20MalformedUsageMetadata(t *testing.T) {
	choices := `"choices":[{"index":0,"message":{"role":"assistant","content":"hello there"},"finish_reason":"stop"}]`
	for name, c := range map[string]struct {
		extra     string
		total     int64
		estimated bool
	}{
		"bad count":            {`"usage":{"prompt_tokens":"wrong"}`, 0, true},
		"usage not an object":  {`"usage":"lots"`, 0, true},
		"bad timings":          {`"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3},"timings":{"cache_n":"wrong"}`, 3, false},
		"bad details":          {`"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3,"prompt_tokens_details":"x"}`, 3, false},
		"one bad count of two": {`"usage":{"prompt_tokens":5,"completion_tokens":"two"}`, 0, true}, // the completion is estimated (audit22)
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{`+choices+`,`+c.extra+`}`)), nil
		})
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`); w.Code != 200 {
			t.Fatalf("%s: %d", name, w.Code)
		}
		rec := s.usage.fullWindow()[0]
		if c.estimated {
			// Estimated like an answer without usage (an estimate replaces
			// "unknown"), never a known zero.
			if !rec.Estimated || rec.TotalTokens == 0 {
				t.Errorf("%s: recorded %d tokens, unknown %v, estimated %v", name, rec.TotalTokens, rec.TokensUnknown, rec.Estimated)
			}
		} else if rec.TotalTokens != c.total || rec.TokensUnknown {
			t.Errorf("%s: recorded %d tokens (want %d), unknown %v", name, rec.TotalTokens, c.total, rec.TokensUnknown)
		}
	}
}

// Usage with fields of the wrong type is flagged on the record and counted,
// buffered or streamed; valid usage isn't.
func TestA21UsageUnreadable(t *testing.T) {
	choices := `"choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]`
	for name, c := range map[string]struct {
		stream bool
		body   string
		bad    bool
	}{
		"bad count":   {false, `{` + choices + `,"usage":{"prompt_tokens":"x","completion_tokens":1}}`, true},
		"bad timings": {false, `{` + choices + `,"usage":{"prompt_tokens":1,"completion_tokens":1},"timings":{"cache_n":"x"}}`, true},
		"good":        {false, `{` + choices + `,"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, false},
		"stream bad":  {true, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":\"x\"}}\n\ndata: [DONE]\n\n", true},
		"stream good": {true, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n", false},
	} {
		s, tok := a15Server(t, `{"admin_key":"sk-admin-a21-123456","models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			ctype := "application/json"
			if c.stream {
				ctype = "text/event-stream"
			}
			return a14Response(r, ctype, strings.NewReader(c.body)), nil
		})
		s.scraper = nil
		a14Request(s, tok, "/v1/chat/completions", fmt.Sprintf(`{"model":"m","stream":%v}`, c.stream))
		if rec := s.usage.fullWindow()[0]; rec.UsageUnreadable != c.bad {
			t.Errorf("%s: usage_unreadable %v", name, rec.UsageUnreadable)
		}
		w := httptest.NewRecorder()
		s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
		if got := strings.Contains(w.Body.String(), `llmodelrouter_usage_uncertain_total{model="m",kind="unreadable"} 1`); got != c.bad {
			t.Errorf("%s: unreadable counted %v", name, got)
		}
	}
}

// H3: a usage count that can't be read is derived from the total when it
// can be, else estimated; the readable counts are kept.
func TestA22PartialUsage(t *testing.T) {
	text := strings.Repeat("word ", 8000) // 40,000 characters
	for name, c := range map[string]struct {
		usage          string
		prompt         int64
		minOut, maxOut int64
		estimated      bool
	}{
		"broken completion":      {`{"prompt_tokens":5,"completion_tokens":"broken"}`, 5, 9000, 11000, true},
		"derived from the total": {`{"prompt_tokens":5,"completion_tokens":"x","total_tokens":105}`, 5, 100, 100, false},
		"broken prompt":          {`{"prompt_tokens":"x","completion_tokens":7}`, 1, 7, 7, true},
		"all readable":           {`{"prompt_tokens":5,"completion_tokens":7,"total_tokens":12}`, 5, 7, 7, false},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"`+text+`"},"finish_reason":"stop"}],"usage":`+c.usage+`}`)), nil
		})
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
			t.Fatalf("%s: %d", name, w.Code)
		}
		rec := s.usage.fullWindow()[0]
		if (c.prompt == 1 && rec.PromptTokens < 1) || (c.prompt != 1 && rec.PromptTokens != c.prompt) ||
			rec.CompletionTokens < c.minOut || rec.CompletionTokens > c.maxOut || rec.Estimated != c.estimated || rec.TokensUnknown ||
			rec.TotalTokens != rec.PromptTokens+rec.CompletionTokens {
			t.Errorf("%s: prompt %d, completion %d, total %d, estimated %v, unknown %v", name, rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens, rec.Estimated, rec.TokensUnknown)
		}
	}
	// Streamed: the usage chunk's broken completion is replaced by what was streamed.
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\""+text+"\"}}]}\n\n"+
			"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"+
			"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":\"x\"}}\n\ndata: [DONE]\n\n")), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if rec := s.usage.fullWindow()[0]; rec.PromptTokens != 5 || rec.CompletionTokens < 9000 || !rec.Estimated {
		t.Fatalf("stream: prompt %d, completion %d, estimated %v", rec.PromptTokens, rec.CompletionTokens, rec.Estimated)
	}
}

// H1: a count the backend left out (or sent as null) is unknown on an
// endpoint that generates, not a known zero; a readable total fills it in.
func TestA23AbsentUsage(t *testing.T) {
	text := strings.Repeat("word ", 8000) // 40,000 characters
	for name, c := range map[string]struct {
		usage          string
		minOut, maxOut int64
		estimated      bool
	}{
		"absent completion":  {`{"prompt_tokens":5}`, 9000, 11000, true},
		"null completion":    {`{"prompt_tokens":5,"completion_tokens":null}`, 9000, 11000, true},
		"from the total":     {`{"prompt_tokens":5,"total_tokens":105}`, 100, 100, false},
		"known zero is kept": {`{"prompt_tokens":5,"completion_tokens":0,"total_tokens":5}`, 0, 0, false},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"`+text+`"},"finish_reason":"stop"}],"usage":`+c.usage+`}`)), nil
		})
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
			t.Fatalf("%s: %d", name, w.Code)
		}
		rec := s.usage.fullWindow()[0]
		if rec.PromptTokens != 5 || rec.CompletionTokens < c.minOut || rec.CompletionTokens > c.maxOut || rec.Estimated != c.estimated ||
			rec.TokensUnknown || rec.TotalTokens != rec.PromptTokens+rec.CompletionTokens {
			t.Errorf("%s: prompt %d, completion %d, total %d, estimated %v, unknown %v", name, rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens, rec.Estimated, rec.TokensUnknown)
		}
	}
	// Embeddings generate nothing: no completion count is a known zero there.
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]}],"usage":{"prompt_tokens":5,"total_tokens":5}}`)), nil
	})
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":"hi"}`); w.Code != 200 {
		t.Fatalf("embeddings: %d %s", w.Code, w.Body)
	}
	if rec := s.usage.fullWindow()[0]; rec.PromptTokens != 5 || rec.CompletionTokens != 0 || rec.Estimated || rec.TokensUnknown {
		t.Errorf("embeddings: %+v", rec)
	}
}

// M1: a usage key written escaped is still usage: counted, and the chunk we
// asked for on the client's behalf is still dropped.
func TestA23EscapedUsageKey(t *testing.T) {
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"choices\":[],\"us\\u0061ge\":{\"prompt_tokens\":500,\"completion_tokens\":1000,\"total_tokens\":1500}}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec := s.usage.fullWindow()[0]; rec.TotalTokens != 1500 || rec.Estimated {
		t.Errorf("escaped usage: total %d, estimated %v", rec.TotalTokens, rec.Estimated)
	}
	if strings.Contains(w.Body.String(), `u0061ge`) {
		t.Errorf("injected usage chunk reached the client: %s", w.Body)
	}
}

// M6: a month summary made in another time zone is replayed, not reused.
func TestA28SummaryZone(t *testing.T) {
	dir := t.TempDir()
	m := time.Now().UTC().AddDate(0, -3, 0) // old enough to be summarised, recent enough to be loaded
	mid := time.Date(m.Year(), m.Month(), 15, 12, 0, 0, 0, time.UTC)
	b, _ := json.Marshal(Record{ID: "r1", Time: mid, User: "x", Model: "m", Status: 200, PromptTokens: 4, CompletionTokens: 6, TotalTokens: 10})
	path := filepath.Join(dir, "usage-"+mid.Format("2006-01")+".jsonl")
	if err := os.WriteFile(path, append(b, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	u, err := openUsage(dir) // writes the month's summary
	if err != nil {
		t.Fatal(err)
	}
	u.Close()
	// The summary as another zone would have made it (other totals, to tell).
	data, err := os.ReadFile(sumPath(path))
	if err != nil {
		t.Fatal(err)
	}
	doctored := strings.ReplaceAll(string(data), `"total_tokens":10`, `"total_tokens":999`)
	doctored = strings.Replace(doctored, `"zone":"`, `"zone":"Elsewhere+50400 `, 1)
	if !strings.Contains(doctored, `"zone":"Elsewhere`) {
		doctored = strings.Replace(doctored, `{`, `{"zone":"Elsewhere",`, 1) // a summary without a zone (legacy format)
	}
	os.WriteFile(sumPath(path), []byte(doctored), 0o600)
	u2, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer u2.Close()
	var total int64
	for k, a := range u2.days {
		if k.User == "x" {
			total += a.TotalTokens
		}
	}
	if total != 10 {
		t.Fatalf("total %d: the other zone's summary was used", total)
	}
}

// M5: a buffered Responses answer whose output is a custom tool call is
// counted (and isn't "no content").
func TestA34CustomToolCounted(t *testing.T) {
	input := strings.Repeat("x", 8192)
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_x","object":"response","status":"completed","output":[{"type":"custom_tool_call","id":"ctc_1","call_id":"c1","name":"run","input":"`+input+`"}]}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if rec := s.usage.fullWindow()[0]; rec.NoContent || rec.CompletionTokens < 2000 {
		t.Fatalf("no content %v, %d completion tokens", rec.NoContent, rec.CompletionTokens)
	}
}

// M2: when the retry budget stops failover after a 429, the client gets
// the 429 and its Retry-After, not a generic 502.
func TestA35BudgetKeeps429(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","priority":1,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.URL.Host == "a" {
			resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"rate limited","type":"rate_limit_error"}}`))
			resp.StatusCode = 429
			resp.Header.Set("Retry-After", "120")
			return resp, nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	s.retries.mu.Lock()
	s.retries.tokens, s.retries.last = 0, time.Now().Add(time.Hour) // spent, and not refilling during the test
	s.retries.mu.Unlock()
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 429 || w.Header().Get("Retry-After") != "120" || calls.Load() != 1 {
		t.Fatalf("%d, Retry-After %q, %d calls: %s", w.Code, w.Header().Get("Retry-After"), calls.Load(), w.Body)
	}
}

// M2: a request is admitted only if what it may use fits what's left of
// the quota; one larger than the whole quota is a 400, not a 429 forever.
func TestA38QuotaCountsRequest(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 1000})
	if err != nil {
		t.Fatal(err)
	}
	req := func(maxTokens int) *httptest.ResponseRecorder {
		return a14Request(s, tok, "/v1/chat/completions", fmt.Sprintf(`{"model":"m","max_tokens":%d,"messages":[{"role":"user","content":"hi"}]}`, maxTokens))
	}
	if w := req(1000000); w.Code != 400 || !strings.Contains(w.Body.String(), "quota_too_small") {
		t.Fatalf("a 1,000,000-token request on a 1,000-token quota: %d %s", w.Code, w.Body)
	}
	s.holds.add(k.ID, 600) // 600 held by requests in flight
	if w := req(500); w.Code != 429 {
		t.Fatalf("600 held + a 500-token request on a 1,000-token quota: %d %s", w.Code, w.Body)
	}
	if w := req(100); w.Code != 200 {
		t.Fatalf("600 held + a 100-token request: %d %s", w.Code, w.Body)
	}
}

// M3: the prompt ratio is learned per deployment: another model on the same
// route starts from the default, and changing a route's upstream model
// forgets the old one's.
func TestA38CalibrationPerDeployment(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","model":"small-vocab","metrics":"off"},{"url":"http://b/v1","model":"big-vocab","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	r := s.router.Load().exact["m"]
	a1 := attempt{route: r, backend: r.Backends[0], upstream: "small-vocab"}
	a2 := attempt{route: r, backend: r.Backends[1], upstream: "big-vocab"}
	def := s.promptCal.estimate(calKey(a2), 40000)
	s.promptCal.learn(calKey(a1), 40000, 20000) // 2 chars a token
	if got := s.promptCal.estimate(calKey(a1), 40000); got != 20000 {
		t.Fatalf("learned estimate %d", got)
	}
	if got := s.promptCal.estimate(calKey(a2), 40000); got != def {
		t.Fatalf("the other deployment's estimate moved: %d, default %d", got, def)
	}
	if err := os.WriteFile(s.cfgPath, []byte(`{"models":[{"name":"m","backends":[{"url":"http://a/v1","model":"new-model","metrics":"off"},{"url":"http://b/v1","model":"big-vocab","metrics":"off"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.reload(); err != nil {
		t.Fatal(err)
	}
	s.promptCal.mu.Lock()
	_, kept := s.promptCal.ratio[calKey(a1)]
	s.promptCal.mu.Unlock()
	if kept {
		t.Fatal("the replaced model's ratio was kept")
	}
}

// H2: learned prompt ratios are bounded, the oldest forgotten first.
func TestA40CalibrationBounded(t *testing.T) {
	var c promptCalibration
	for i := range 10000 {
		c.learn(fmt.Sprintf("r\x00http://x\x00model-%d", i), 4000, 1000)
	}
	if n := c.size(); n > maxCalibrations {
		t.Fatalf("%d ratios kept", n)
	}
	c.mu.Lock()
	_, oldest := c.ratio["r\x00http://x\x00model-0"]
	_, newest := c.ratio["r\x00http://x\x00model-9999"]
	c.mu.Unlock()
	if oldest || !newest {
		t.Fatal("not the oldest forgotten")
	}
}

// M1: stream_options.include_usage is read by its exact key everywhere.
func TestA40IncludeUsageExact(t *testing.T) {
	req := map[string]json.RawMessage{"stream_options": json.RawMessage(`{"include_usage":true,"Include_Usage":false}`)}
	if !includesUsage(req) {
		t.Fatal("the client's include_usage:true not seen")
	}
	if ensureStreamUsage(req) {
		t.Fatal("injected over the client's own")
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"x\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n")), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}],"stream_options":{"include_usage":true,"Include_Usage":"x"}}`); w.Code != 200 {
		t.Fatalf("a wrong-typed variant refused: %d %s", w.Code, w.Body)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}],"stream_options":{"include_usage":"x"}}`); w.Code != 400 {
		t.Fatalf("a wrong-typed include_usage accepted: %d", w.Code)
	}
}

// M5: ids forgotten to stay under the cap are counted.
func TestA40OwnerEvictionsCounted(t *testing.T) {
	o := openStateOwners(t.TempDir() + "/owners.json")
	defer o.Close()
	for i := range maxStateOwners + 5 {
		o.add("d", fmt.Sprintf("id%d", i), "k")
	}
	if n := o.evicted.Load(); n != 5 {
		t.Fatalf("%d evictions counted", n)
	}
}

// H3: a sent request whose usage never came back is charged its hold on a
// key with token quotas.
func TestA41UnknownUsageChargesHold(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done() // never answers: the client gives up
		return nil, r.Context().Err()
	})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","max_tokens":500,"messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", "application/json")
	s.routes().ServeHTTP(httptest.NewRecorder(), r)
	today, _ := s.usage.KeyTokens(k.ID, time.Now())
	if today < 500 {
		t.Fatalf("charged %d tokens for an abandoned 500-token request", today)
	}
	recs := s.usage.fullWindow()
	if !recs[len(recs)-1].ChargedHold {
		t.Fatal("record not marked charged_hold")
	}
	if s.holds.get(k.ID) != 0 {
		t.Fatal("hold not released")
	}
}

// H1: a replay-safe request whose connection failed after it was sent, with
// no other attempt to answer, is charged its hold like a lost answer.
func TestA42AmbiguousFailureCharged(t *testing.T) {
	s, _ := a15Server(t, `{"max_attempts":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		io.ReadAll(r.Body) // the whole request reached the backend
		return nil, errors.New("connection reset by peer")
	})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":300,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 502 {
		t.Fatalf("status %d", w.Code)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today < 300 {
		t.Fatalf("charged %d", today)
	}
	recs := s.usage.fullWindow()
	if r := recs[len(recs)-1]; !r.ChargedHold || r.Uncounted != 1 {
		t.Fatalf("record %+v", r)
	}
}

// M4: a partial answer is a failure in every count, not a success.
func TestA48PartialCountsAsFailed(t *testing.T) {
	r := Record{Status: 200, Fail: failPartial, MissingChoices: 1, Model: "m"}
	var a Agg
	a.addRecord(&r)
	var m routerMetrics
	m.observe("m", &r)
	if a.Errors != 1 || m.errors["m"] != 1 {
		t.Fatalf("errors: agg %d, metrics %d", a.Errors, m.errors["m"])
	}
	if (&searchQuery{Status: "ok"}).match(&r) || !(&searchQuery{Status: "errors"}).match(&r) {
		t.Fatal("search: a partial answer listed as ok")
	}
	ar := project(&r)
	ar.Finish, ar.Endpoint = "stop", "/chat/completions"
	if answered(ar) {
		t.Fatal("advisor: a partial answer counted as answered")
	}
}

// M9: expensive admin work waits for room in its budget, then gets 503.
func TestA48AdminBudget(t *testing.T) {
	g := newGate(1)
	oldWait := adminWait
	defer func() { adminWait = oldWait }()
	adminWait = 50 * time.Millisecond
	release := make(chan struct{})
	h := adminLimit(g, func(w http.ResponseWriter, r *http.Request) { <-release; w.WriteHeader(200) })
	first := make(chan int)
	go func() {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest("GET", "/admin/requests", nil))
		first <- w.Code
	}()
	time.Sleep(10 * time.Millisecond)
	w := httptest.NewRecorder()
	h(w, httptest.NewRequest("GET", "/admin/requests", nil))
	if w.Code != 503 || !strings.Contains(w.Body.String(), "admin_busy") || w.Header().Get("Retry-After") == "" {
		t.Fatalf("second: %d %s", w.Code, w.Body)
	}
	close(release)
	if c := <-first; c != 200 {
		t.Fatalf("first: %d", c)
	}
}

// M4: a usage block accounting can't read isn't the usage a stream waits for.
func TestAudit49UnreadableUsageIsNotFinal(t *testing.T) {
	for usage, want := range map[string]bool{
		`{"total_tokens":null}`:                    false,
		`{"prompt_tokens":null}`:                   false,
		`{"completion_tokens":0.5}`:                false,
		`{"total_tokens":"12"}`:                    false,
		`{"total_tokens":-1}`:                      false,
		`{"total_tokens":1e12}`:                    false,
		`{}`:                                       false,
		`{"total_tokens":0}`:                       true,
		`{"prompt_tokens":null,"total_tokens":12}`: true,
		`{"input_tokens":5,"output_tokens":7}`:     true,
	} {
		o := streamObserver{endpoint: "/chat/completions", expect: 1}
		o.event([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"))
		o.event([]byte(`data: {"choices":[],"usage":` + usage + "}\n\n"))
		if o.usageEnd != want {
			t.Errorf("usage %s: final %v, want %v", usage, o.usageEnd, want)
		}
	}
}

func TestAudit49LateUsageAfterUnreadableOneCounts(t *testing.T) {
	oldD, oldU := doneGrace, usageGrace
	doneGrace, usageGrace = 10*time.Millisecond, 5*time.Second
	defer func() { doneGrace, usageGrace = oldD, oldU }()
	done := make(chan struct{})
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		pr, pw := io.Pipe()
		stop := context.AfterFunc(r.Context(), func() { pr.CloseWithError(context.Cause(r.Context())) })
		go func() {
			defer close(done)
			defer pw.Close()
			defer stop()
			if _, err := io.WriteString(pw, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n"); err != nil {
				return
			}
			if _, err := io.WriteString(pw, "data: {\"choices\":[],\"usage\":{\"total_tokens\":null}}\n\n"); err != nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
			io.WriteString(pw, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":900,\"completion_tokens\":100,\"total_tokens\":1000}}\n\ndata: [DONE]\n\n")
		}()
		return a14Response(r, "text/event-stream", pr), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hello"}]}`)
	<-done
	recent := s.usage.Recent(1)
	if recent[0].TotalTokens != 1000 || recent[0].Estimated {
		t.Fatalf("accounted total=%d estimated=%v applied=%q; wire: %s", recent[0].TotalTokens, recent[0].Estimated, recent[0].Applied, w.Body.String())
	}
}

// M7: a failed attempt that may have run is charged its hold against the
// key's quota, beside what the answer used.
func TestAudit50UncountedAttemptCharged(t *testing.T) {
	s, _ := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "first" {
			return a50Gateway(r), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 200 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	rec := s.usage.Recent(1)[0]
	if rec.Uncounted != 1 || rec.TotalTokens != 2 || rec.TokensUnknown || rec.ChargedHold {
		t.Fatalf("record: uncounted=%d total=%d unknown=%v charged_hold=%v", rec.Uncounted, rec.TotalTokens, rec.TokensUnknown, rec.ChargedHold)
	}
	if rec.UncountedTokens < 100 {
		t.Fatalf("uncounted_tokens %d, want the hold (prompt estimate + 100)", rec.UncountedTokens)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != rec.TotalTokens+rec.UncountedTokens {
		t.Fatalf("quota counts %d, want %d + %d", today, rec.TotalTokens, rec.UncountedTokens)
	}
	if held := s.holds.get(k.ID); held != 0 {
		t.Fatalf("%d tokens still held", held)
	}
}

// M7: a gateway error relayed as the answer may have run too: it is charged
// its hold, and the failed attempt before it another.
func TestAudit50FinalGatewayErrorCharged(t *testing.T) {
	s, _ := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) { return a50Gateway(r), nil })
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 502 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	rec := s.usage.Recent(1)[0]
	if rec.Uncounted != 1 || !rec.TokensUnknown || !rec.ChargedHold {
		t.Fatalf("record: uncounted=%d unknown=%v charged_hold=%v", rec.Uncounted, rec.TokensUnknown, rec.ChargedHold)
	}
	if rec.TotalTokens < 100 || rec.UncountedTokens != rec.TotalTokens {
		t.Fatalf("total %d, uncounted_tokens %d: want one hold each", rec.TotalTokens, rec.UncountedTokens)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != 2*rec.TotalTokens {
		t.Fatalf("quota counts %d, want %d", today, 2*rec.TotalTokens)
	}

	// One backend, one 504: charged as well, with nothing uncounted before it.
	s, _ = a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://only/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a50Gateway(r)
		resp.StatusCode = http.StatusGatewayTimeout
		return resp, nil
	})
	s.scraper = nil
	tok, k, _ = s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 504 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	rec = s.usage.Recent(1)[0]
	if rec.Uncounted != 0 || !rec.ChargedHold || rec.TotalTokens < 100 || rec.UncountedTokens != 0 {
		t.Fatalf("record: uncounted=%d charged_hold=%v total=%d uncounted_tokens=%d", rec.Uncounted, rec.ChargedHold, rec.TotalTokens, rec.UncountedTokens)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != rec.TotalTokens {
		t.Fatalf("quota counts %d, want %d", today, rec.TotalTokens)
	}
}

// M7: when the answer after it is a refusal that did no work (a 400), the
// attempt that may have run is charged once: the hold stands for it.
func TestAudit50UncountedAttemptNotChargedTwice(t *testing.T) {
	s, _ := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
		resp := a50Gateway(r)
		if r.URL.Host != "first" {
			resp.StatusCode = http.StatusBadRequest
		}
		return resp, nil
	})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 400 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	rec := s.usage.Recent(1)[0]
	if rec.Uncounted != 1 || !rec.TokensUnknown || !rec.ChargedHold {
		t.Fatalf("record: uncounted=%d unknown=%v charged_hold=%v", rec.Uncounted, rec.TokensUnknown, rec.ChargedHold)
	}
	if rec.TotalTokens < 100 || rec.UncountedTokens != 0 {
		t.Fatalf("total %d, uncounted_tokens %d: want one hold", rec.TotalTokens, rec.UncountedTokens)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != rec.TotalTokens {
		t.Fatalf("quota counts %d, want %d", today, rec.TotalTokens)
	}
}

// M7: a key without token quotas holds nothing, and is charged nothing.
func TestAudit50UncountedWithoutQuota(t *testing.T) {
	s, tok := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "first" {
			return a50Gateway(r), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 200 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	if rec := s.usage.Recent(1)[0]; rec.Uncounted != 1 || rec.UncountedTokens != 0 || rec.TotalTokens != 2 {
		t.Fatalf("record: uncounted=%d uncounted_tokens=%d total=%d", rec.Uncounted, rec.UncountedTokens, rec.TotalTokens)
	}
}

// M3: quota totals stop at the top instead of wrapping to negative.
func TestAudit51QuotaTotalsSaturate(t *testing.T) {
	u, err := openUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	const hold int64 = 256 * 1_000_000_000_000_000
	for range 3 {
		u.Record(Record{Time: time.Now(), KeyID: "quota", User: "quota", Model: "m", Status: 502, TotalTokens: 1, UncountedTokens: satMul(hold, 19)})
	}
	today, month := u.KeyTokens("quota", time.Now())
	if today != math.MaxInt64 || month != math.MaxInt64 {
		t.Fatalf("today=%d month=%d", today, month)
	}
	s := &Server{usage: u}
	if msg, _ := s.tokenQuotaAt(&Key{ID: "quota", DailyTokens: math.MaxInt64}, time.Now(), time.Now(), 0, 0, 1); msg == "" {
		t.Fatal("a key at the top of its quota was let through")
	}
	// Several days of a month, each near the top, don't wrap the month.
	u2 := &Usage{keyDays: map[string]map[string]int64{"k": {}}}
	now := time.Now()
	u2.keyDays["k"][dayOf(now)] = math.MaxInt64 - 5
	u2.keyDays["k"][now.Local().Format("2006-01")+"-00"] = math.MaxInt64 - 5 // another day of the month
	if _, month := u2.KeyTokens("k", now); month != math.MaxInt64 {
		t.Fatalf("month=%d", month)
	}
}

// M4: a request whose client left before anything was sent isn't charged.
func TestAudit51CancelledBeforeSendNotCharged(t *testing.T) {
	var calls atomic.Int64
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://only/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, context.Canceled
	})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 10000})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(a50Body))
	r.Header.Set("Authorization", "Bearer "+tok)
	ctx, cancel := context.WithCancel(r.Context())
	cancel()
	s.handleV1(httptest.NewRecorder(), r.WithContext(ctx))
	rec := s.usage.Recent(1)[0]
	today, _ := s.usage.KeyTokens(k.ID, time.Now())
	if rec.Status != 499 || rec.ChargedHold || rec.TokensUnknown || rec.Attempts != 0 || today != 0 || calls.Load() != 0 {
		t.Fatalf("status=%d charged_hold=%v unknown=%v attempts=%d charged=%d upstream calls=%d", rec.Status, rec.ChargedHold, rec.TokensUnknown, rec.Attempts, today, calls.Load())
	}
	if held := s.holds.get(k.ID); held != 0 {
		t.Fatalf("%d tokens still held", held)
	}
}

// M4: a client that leaves after the request was sent is still charged.
func TestAudit51CancelledAfterSendCharged(t *testing.T) {
	var cancel context.CancelFunc
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://only/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		cancel() // the client leaves while the backend works
		return nil, context.Canceled
	})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 10000})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(a50Body))
	r.Header.Set("Authorization", "Bearer "+tok)
	var ctx context.Context
	ctx, cancel = context.WithCancel(r.Context())
	defer cancel()
	s.handleV1(httptest.NewRecorder(), r.WithContext(ctx))
	rec := s.usage.Recent(1)[0]
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); rec.Status != 499 || !rec.ChargedHold || today < 100 {
		t.Fatalf("status=%d charged_hold=%v charged=%d", rec.Status, rec.ChargedHold, today)
	}
}

// M6: a failover after an attempt that may have run needs room in the key's
// quota for both; without it the request stops there.
func TestAudit51RetryNeedsQuotaForBoth(t *testing.T) {
	answer := `{"choices":[{"index":0,"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":100,"total_tokens":102}}`
	run := func(quota int64) (int, Record, int64, int64, *Server, Key) {
		var s *Server
		var key Key
		var second, heldAtRetry int64
		s, _ = a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "first" {
				return a50Gateway(r), nil
			}
			second++
			heldAtRetry = s.holds.get(key.ID)
			return a14Response(r, "application/json", strings.NewReader(answer)), nil
		})
		s.scraper = nil
		tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: quota})
		if err != nil {
			t.Fatal(err)
		}
		key = k
		w := a14Request(s, tok, "/v1/chat/completions", a50Body)
		return w.Code, s.usage.Recent(1)[0], second, heldAtRetry, s, k
	}

	// Room for one hold only: the fallback isn't tried, and the quota holds.
	code, rec, second, _, s, k := run(120)
	total, _ := s.usage.KeyTokens(k.ID, time.Now())
	if code != http.StatusTooManyRequests || second != 0 || rec.Attempts != 1 || total > 120 {
		t.Fatalf("small quota: status=%d fallback calls=%d attempts=%d charged=%d", code, second, rec.Attempts, total)
	}
	if !rec.ChargedHold || rec.Uncounted != 1 {
		t.Fatalf("small quota: charged_hold=%v uncounted=%d", rec.ChargedHold, rec.Uncounted)
	}
	if held := s.holds.get(k.ID); held != 0 {
		t.Fatalf("small quota: %d tokens still held", held)
	}

	// Room for both: the fallback runs with two holds reserved, and both are charged.
	code, rec, second, heldAtRetry, s, k := run(1000)
	total, _ = s.usage.KeyTokens(k.ID, time.Now())
	if code != 200 || second != 1 || rec.UncountedTokens < 100 || heldAtRetry != 2*rec.UncountedTokens {
		t.Fatalf("large quota: status=%d fallback calls=%d uncounted_tokens=%d held at retry=%d", code, second, rec.UncountedTokens, heldAtRetry)
	}
	if total != rec.TotalTokens+rec.UncountedTokens {
		t.Fatalf("large quota: charged %d, want %d + %d", total, rec.TotalTokens, rec.UncountedTokens)
	}
	if held := s.holds.get(k.ID); held != 0 {
		t.Fatalf("large quota: %d tokens still held", held)
	}
}

// M3 through the proxy: 20 gateway errors with enormous caps saturate.
func TestAudit51HugeChargesSaturate(t *testing.T) {
	var backends []BackendConfig
	for i := range 20 {
		backends = append(backends, BackendConfig{URL: fmt.Sprintf("http://backend%d/v1", i), Metrics: "off", MaxConcurrent: 256})
	}
	raw, _ := json.Marshal(Config{MaxAttempts: 20, CooldownSeconds: 1, MaxGenerationSecs: 30, MaxRequestSecs: 60, Models: []ModelConfig{{Name: "m", Backends: backends}}})
	s, _ := a15Server(t, string(raw), func(r *http.Request) (*http.Response, error) { return a50Gateway(r), nil })
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "huge-quota", DailyTokens: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	const body = `{"model":"m","n":256,"max_tokens":1000000000000000,"messages":[{"role":"user","content":"hello"}]}`
	if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code < 400 {
		t.Fatalf("status %d", w.Code)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today <= 0 {
		t.Fatalf("usage=%d", today)
	}
	if held := s.holds.get(k.ID); held != 0 {
		t.Fatalf("%d tokens still held", held)
	}
}

// L1: a buffered Responses reasoning summary is generated output.
func TestAudit51ReasoningSummaryCounted(t *testing.T) {
	rec := Record{Endpoint: "/responses"}
	n := answerFactsAt([]byte(`{"status":"completed","output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"a useful reasoning summary"}]}]}`), "/responses", &rec)
	if n != len("a useful reasoning summary") || rec.ReasoningTokens == 0 || !rec.ReasoningEstimated {
		t.Fatalf("n=%d reasoning=%d estimated=%v", n, rec.ReasoningTokens, rec.ReasoningEstimated)
	}
	if !rec.NoContent {
		t.Fatal("a reasoning-only answer has no content")
	}
	// A message's text is still text, not reasoning.
	rec = Record{Endpoint: "/responses"}
	answerFactsAt([]byte(`{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"hello"}],"summary":[{"text":"ignored"}]}]}`), "/responses", &rec)
	if rec.ReasoningTokens != 0 || rec.NoContent {
		t.Fatalf("message: reasoning=%d no_content=%v", rec.ReasoningTokens, rec.NoContent)
	}
}

func TestAudit52PricedModelsRefusedWhileUsageIsLost(t *testing.T) {
	oldOpen, oldRetry, oldWindow := openUsageFile, usageRetry, usageLossWindow
	usageRetry, usageLossWindow = 10*time.Millisecond, 50*time.Millisecond
	var diskBroken atomic.Bool
	openUsageFile = func(path string) (io.WriteCloser, error) {
		if diskBroken.Load() {
			return a52Broken{}, nil
		}
		return oldOpen(path)
	}
	t.Cleanup(func() { openUsageFile, usageRetry, usageLossWindow = oldOpen, oldRetry, oldWindow })
	// A settlement caught by the broken disk stops priced work until the
	// ledger's next retry: retried quickly here. Restored
	// after the server's writers stop (cleanups run last-registered first).
	oldLedgerRetry := ledgerRetry
	ledgerRetry = 20 * time.Millisecond
	t.Cleanup(func() { ledgerRetry = oldLedgerRetry })
	var calls int
	s, tok := a15Server(t, `{"models":[
		{"name":"cloud","pricing":{"input":2,"output":8},"max_output_tokens":4096,"backends":[{"url":"http://cloud/v1","metrics":"off"}]},
		{"name":"embed","pricing":{"input":0.02,"output":0},"backends":[{"url":"http://cloud/v1","metrics":"off"}]},
		{"name":"local","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			calls++
			return a15OK(r)
		})
	s.scraper = nil
	chat := func(model string) int {
		return a14Request(s, tok, "/v1/chat/completions", `{"model":"`+model+`","max_tokens":10,"messages":[{"role":"user","content":"hello"}]}`).Code
	}
	if code := chat("cloud"); code != 200 {
		t.Fatalf("healthy storage: cloud %d", code)
	}
	if err := s.usage.flush(t.Context()); err != nil || s.usage.losing() {
		t.Fatalf("healthy storage: flush %v, losing %v", err, s.usage.losing())
	}

	// The priced request's record is written by the ledger's settlement, after
	// the answer. Wait for settlement before simulating the disk failure.
	a52Wait(t, "the priced request to settle", func() bool { h := s.ledger.health(); return h.Open == 0 && h.SettlePending == 0 })
	// The disk stops taking usage records.
	diskBroken.Store(true)
	a52Reopen(t, s)
	if code := chat("local"); code != 200 {
		t.Fatalf("local while failing: %d", code)
	}
	a52Wait(t, "usage to be reported lost", s.usage.losing)

	before := calls
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"cloud","max_tokens":10,"messages":[{"role":"user","content":"hello"}]}`)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "usage_storage_failing") || w.Header().Get("Retry-After") == "" {
		t.Fatalf("priced model while usage is lost: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"embed","input":"hello"}`); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("priced embeddings while usage is lost: %d", w.Code)
	}
	if calls != before {
		t.Fatalf("a refused request reached a backend (%d calls)", calls-before)
	}
	if code := chat("local"); code != 200 {
		t.Fatalf("free model while usage is lost: %d", code)
	}

	// The disk recovers: the next record is written, and priced models are served again.
	diskBroken.Store(false)
	a52Wait(t, "usage to be written again", func() bool {
		chat("local")
		s.usage.flush(t.Context())
		return !s.usage.losing() && !s.ledger.failingNow()
	})
	if code := chat("cloud"); code != 200 {
		t.Fatalf("after recovery: cloud %d", code)
	}
}

func a52Wait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// a52Broken is a usage file every write to fails (a full disk).
type a52Broken struct{}

func (a52Broken) Write([]byte) (int, error) { return 0, errors.New("no space left on device") }

func (a52Broken) Close() error { return nil }

// a52Reopen makes the usage writer open its file again (through
// openUsageFile), as it does at the start of a month: a record dated another
// month closes the current one.
func a52Reopen(t *testing.T, s *Server) {
	t.Helper()
	s.usage.ch <- Record{Time: time.Now().AddDate(0, -2, 0), Model: "rotate"}
	s.usage.flush(t.Context())
}

// H2: speech answers with audio and no usage; its input is charged.
func TestAudit53SpeechCharged(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"tts","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "audio/mpeg", strings.NewReader("ID3-not-really-audio")), nil
		})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 1000})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"tts","voice":"alloy","input":"twenty characters!!!"}`); w.Code != 200 {
			t.Fatalf("speech %d: %d", i, w.Code)
		}
		rec := s.usage.Recent(1)[0]
		if rec.PromptTokens <= 0 || !rec.Estimated {
			t.Fatalf("speech %d: prompt=%d estimated=%v", i, rec.PromptTokens, rec.Estimated)
		}
	}
	if total, _ := s.usage.KeyTokens(k.ID, time.Now()); total <= 0 {
		t.Fatalf("three speech requests charged %d tokens", total)
	}
}

// M3: a priced request with failed attempts that may have run has a
// partial cost.
func TestAudit53CostPartial(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","pricing":{"input":2,"output":8},"max_output_tokens":4096,"backends":[
		{"url":"http://first/v1","metrics":"off"},{"url":"http://second/v1","priority":1,"metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "first" {
				return a50Gateway(r), nil
			}
			return a15OK(r)
		})
	s.scraper = nil
	tok, _, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 200 {
		t.Fatalf("status %d", w.Code)
	}
	if rec := s.usage.Recent(1)[0]; rec.UncountedTokens == 0 || !rec.CostPartial || rec.Cost <= 0 {
		t.Fatalf("uncounted=%d cost=%v partial=%v", rec.UncountedTokens, rec.Cost, rec.CostPartial)
	}
	// A clean answer's cost is complete.
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","pricing":{"input":2,"output":8},"max_output_tokens":4096,"backends":[{"url":"http://only/v1","metrics":"off"}]}]}`, a15OK)
	s2.scraper = nil
	a14Request(s2, tok2, "/v1/chat/completions", a50Body)
	if rec := s2.usage.Recent(1)[0]; rec.CostPartial {
		t.Fatal("a clean answer marked partial")
	}
}

// H2: a continuation of a stored response counts that response's size
// toward its hold, its quota check and its context check.
func TestAudit54StoredHistoryCounted(t *testing.T) {
	const big = `{"id":"resp_big","object":"response","status":"completed","output":[{"type":"message","id":"msg_big","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":5000,"output_tokens":1,"total_tokens":5001}}`
	var s *Server
	var held []int64
	var keyID string
	var mu sync.Mutex
	s, _ = a15Server(t, `{"models":[
		{"name":"m","max_output_tokens":32,"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"small","max_output_tokens":32,"backends":[{"url":"http://gpu/v1","metrics":"off","context_tokens":3000}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			held = append(held, s.holds.get(keyID))
			mu.Unlock()
			return a14Response(r, "application/json", strings.NewReader(big)), nil
		})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	keyID = k.ID
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != 200 {
		t.Fatalf("first turn: %d %s", w.Code, w.Body.String())
	}
	if n := s.owners.sizeOf(s.router.Load().exact["m"].Backends[0].stateID(), "resp_big"); n != 5001 {
		t.Fatalf("stored size %d, want 5001", n)
	}
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","previous_response_id":"resp_big","input":"go"}`); w.Code != 200 {
		t.Fatalf("continuation: %d %s", w.Code, w.Body.String())
	}
	if h := held[len(held)-1]; h < 5001 {
		t.Fatalf("continuation held %d tokens; the stored history alone is 5001", h)
	}

	// The context check sees it too: 5001 + 32 doesn't fit 3000.
	calls := len(held)
	if w := a14Request(s, tok, "/v1/responses", `{"model":"small","previous_response_id":"resp_big","input":"go"}`); w.Code != 400 {
		t.Fatalf("continuation past the context: %d %s", w.Code, w.Body.String())
	}
	// And a key whose whole quota is smaller than the history is told so.
	tok2, k2, err := s.keys.AddWith(Key{Name: "small", DailyTokens: 1000})
	if err != nil {
		t.Fatal(err)
	}
	s.owners.add(s.router.Load().exact["m"].Backends[0].stateID(), "resp_small", k2.ID)
	s.owners.setSize(s.router.Load().exact["m"].Backends[0].stateID(), "resp_small", 5001)
	if w := a14Request(s, tok2, "/v1/responses", `{"model":"m","previous_response_id":"resp_small","input":"go"}`); w.Code != 400 || !strings.Contains(w.Body.String(), "quota_too_small") {
		t.Fatalf("small quota: %d %s", w.Code, w.Body.String())
	}
	if len(held) != calls {
		t.Fatalf("a refused continuation reached the backend")
	}
}

// M1: a 503 refuses work before starting it; other gateway errors may
// come after it ran, so they are charged.
func TestAudit54Charged5xx(t *testing.T) {
	for code, want := range map[int]int{503: 0, 502: 1, 520: 1, 524: 1} {
		s, _ := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "first" {
				resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"x"}}`))
				resp.StatusCode = code
				return resp, nil
			}
			return a15OK(r)
		})
		s.scraper = nil
		tok, _, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
		if err != nil {
			t.Fatal(err)
		}
		if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 200 {
			t.Fatalf("%d then ok: %d", code, w.Code)
		}
		if rec := s.usage.Recent(1)[0]; rec.Uncounted != want || (want > 0) != (rec.UncountedTokens > 0) {
			t.Errorf("%d: uncounted=%d tokens=%d, want %d", code, rec.Uncounted, rec.UncountedTokens, want)
		}
	}
}

// M2: a priced cost is partial whatever the key's quotas, and when nothing
// answered.
func TestAudit54CostPartialWithoutQuota(t *testing.T) {
	const priced = `{"models":[{"name":"m","pricing":{"input":2,"output":8},"max_output_tokens":4096,"backends":[
		{"url":"http://first/v1","metrics":"off"},{"url":"http://second/v1","priority":1,"metrics":"off"}]}]}`
	s, tok := a15Server(t, priced, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "first" {
			return a50Gateway(r), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 200 {
		t.Fatalf("status %d", w.Code)
	}
	if rec := s.usage.Recent(1)[0]; rec.Uncounted != 1 || !rec.CostPartial {
		t.Fatalf("unlimited key, 502 then ok: uncounted=%d partial=%v", rec.Uncounted, rec.CostPartial)
	}
	// Every attempt failed after sending: no answer, no known cost.
	s2, tok2 := a15Server(t, priced, func(r *http.Request) (*http.Response, error) { return nil, errors.New("connection reset") })
	s2.scraper = nil
	a14Request(s2, tok2, "/v1/chat/completions", a50Body)
	if rec := s2.usage.Recent(1)[0]; !rec.CostPartial || rec.Cost != 0 {
		t.Fatalf("no answer: cost=%v partial=%v", rec.Cost, rec.CostPartial)
	}
	// A free model's records are never partial.
	s3, tok3 := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "first" {
			return a50Gateway(r), nil
		}
		return a15OK(r)
	})
	s3.scraper = nil
	a14Request(s3, tok3, "/v1/chat/completions", a50Body)
	if rec := s3.usage.Recent(1)[0]; rec.CostPartial {
		t.Fatal("a free model's record is partial")
	}
}

// M5: an image answer that reports usage is counted.
func TestAudit54ImageUsageCounted(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"img","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"aGk="}],"usage":{"input_tokens":12,"output_tokens":4160,"total_tokens":4172}}`)), nil
		})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/images/generations", `{"model":"img","prompt":"a cat"}`); w.Code != 200 {
		t.Fatalf("status %d", w.Code)
	}
	if rec := s.usage.Recent(1)[0]; rec.TotalTokens != 4172 {
		t.Fatalf("image usage: %d tokens", rec.TotalTokens)
	}
}

// M6: a priced request is on disk before it is sent; one a crash left
// unfinished is charged at the next start.
func TestAudit55LedgerChargesUnfinished(t *testing.T) {
	dir := t.TempDir()
	journal := filepath.Join(dir, "data", "ledger.jsonl")
	var sawHold bool
	s := a55Server(t, dir, func(r *http.Request) (*http.Response, error) {
		open, _, _ := readLedger(journal)
		sawHold = len(open) == 1 // the request's own hold, keyed by its transaction
		return a15OK(r)
	})
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"cloud","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("priced: %d %s", w.Code, w.Body.String())
	}
	if !sawHold {
		t.Fatal("the hold wasn't on disk when the request was sent")
	}
	// A free model writes nothing.
	a14Request(s, tok, "/v1/chat/completions", `{"model":"local","messages":[{"role":"user","content":"hi"}]}`)

	// A priced request in flight when the process dies: its hold is on
	// disk, nothing else.
	if err := s.ledger.hold(t.Context(), ledgerEntry{Tx: "tx-crashed", ID: "req-crashed", KeyID: k.ID, User: "quota", Model: "cloud", Tokens: 777, Time: time.Now()}, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	closeStores(s)
	open, _, err := readLedger(journal)
	if err != nil || len(open) != 1 {
		t.Fatalf("journal after the run: %v open, %v", len(open), err)
	}

	s2 := a55Server(t, dir, a15OK)
	defer closeStores(s2)
	var found *Record
	for _, r := range s2.usage.Recent(10) {
		if r.ID == "req-crashed" {
			found = &r
		}
	}
	if found == nil || found.TotalTokens != 777 || !found.ChargedHold {
		t.Fatalf("unfinished request after restart: %+v", found)
	}
	if open, _, _ := readLedger(journal); len(open) != 0 {
		t.Fatalf("journal still holds %d after recovery", len(open))
	}
	// Recovery happens once.
	closeStores(s2)
	s3 := a55Server(t, dir, a15OK)
	defer closeStores(s3)
	n := 0
	for _, r := range s3.usage.Recent(50) {
		if r.ID == "req-crashed" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("charged %d times", n)
	}
}

// M6: while holds can't be written, priced models aren't served.
func TestAudit55LedgerFailingRefusesPriced(t *testing.T) {
	var calls int
	s := a55Server(t, t.TempDir(), func(r *http.Request) (*http.Response, error) { calls++; return a15OK(r) })
	defer closeStores(s)
	tok, _, _ := s.keys.AddWith(Key{Name: "k"})
	s.ledger.failing.Store(true)
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"cloud","messages":[{"role":"user","content":"hi"}]}`); w.Code != 503 || calls != 0 {
		t.Fatalf("priced with the ledger failing: %d (%d calls)", w.Code, calls)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"local","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("free model: %d", w.Code)
	}
}

// M7: a model's failures spend its own retry budget first, leaving the
// router's for the others.
func TestAudit55ModelRetryBudget(t *testing.T) {
	var router retryBudget
	a, b := newModelRetries(), newModelRetries()
	n := 0
	for spendBoth(a, &router) {
		n++
	}
	if n != int(modelRetryCap) {
		t.Fatalf("model A retried %d times, want %d", n, int(modelRetryCap))
	}
	if !spendBoth(b, &router) {
		t.Fatal("model B found no retry left after A's outage")
	}
}

// H2: a priced record reaches the disk (synced) before its hold is settled,
// even when the best-effort usage queue would drop it.
func TestAudit56PricedRecordDurable(t *testing.T) {
	dir := t.TempDir()
	s := a55Server(t, dir, a15OK)
	defer closeStores(s)
	tok, _, _ := s.keys.AddWith(Key{Name: "a"})
	// The fast path drops everything (as with a full queue).
	setDropping := func(on bool) {
		s.usage.chMu.Lock()
		s.usage.closed = on
		s.usage.chMu.Unlock()
	}
	setDropping(true)
	defer setDropping(false) // before closeStores: Close waits for a writer it stops itself
	a14Request(s, tok, "/v1/chat/completions", `{"model":"cloud","messages":[{"role":"user","content":"hi"}]}`)
	tx := s.usage.Recent(1)[0].Tx
	a52Wait(t, "the hold to be settled", func() bool { return s.ledger.health().Open == 0 })
	data, _ := os.ReadFile(filepath.Join(dir, "data", "usage", "usage-"+time.Now().UTC().Format("2006-01")+".jsonl"))
	if !strings.Contains(string(data), tx) {
		t.Fatal("the hold was settled without its record on disk")
	}
	if open, _, _ := readLedger(filepath.Join(dir, "data", "ledger.jsonl")); len(open) != 0 {
		t.Fatalf("%d holds left open", len(open))
	}
}

// H3: queuing a hold is bounded by its deadline and the client, and holds
// nothing that Close needs.
func TestAudit56HoldBounded(t *testing.T) {
	l := &ledger{ch: make(chan ledgerReq), quit: make(chan struct{}), stopped: make(chan struct{})} // nobody reads: a stuck writer
	start := time.Now()
	if err := l.hold(context.Background(), ledgerEntry{Tx: "tx-1"}, time.Now().Add(100*time.Millisecond)); err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("deadline: %v after %v", err, time.Since(start))
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	start = time.Now()
	if err := l.hold(ctx, ledgerEntry{Tx: "tx-2"}, time.Now().Add(time.Minute)); err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("client gone: %v after %v", err, time.Since(start))
	}
	go func() { l.hold(context.Background(), ledgerEntry{Tx: "tx-3"}, time.Now().Add(time.Minute)) }()
	time.Sleep(20 * time.Millisecond)
	close(l.stopped)
	done := make(chan struct{})
	go func() { l.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close waited on a blocked sender")
	}
}

// H4: a ledger that failed recovers on its own once the disk works again.
func TestAudit56LedgerRecoversOnItsOwn(t *testing.T) {
	old := ledgerRetry
	ledgerRetry = 20 * time.Millisecond
	defer func() { ledgerRetry = old }()
	l, _, dir := a56Ledger(t)
	os.Remove(filepath.Join(dir, "ledger.jsonl"))
	os.Chmod(dir, 0o500) // the journal can't be created
	err := l.hold(t.Context(), ledgerEntry{Tx: "tx-1", Time: time.Now()}, time.Now().Add(time.Second))
	os.Chmod(dir, 0o700)
	if err == nil {
		t.Skip("the directory stayed writable (running as root?)")
	}
	if !l.failingNow() {
		t.Fatal("not failing after a failed hold")
	}
	a52Wait(t, "the ledger to recover without new holds", func() bool { return !l.failingNow() })
}

// H5: a hold written after a write that was cut off is still readable; a
// broken line in the middle is reported, and the file kept.
func TestAudit56TornJournal(t *testing.T) {
	l, _, dir := a56Ledger(t)
	journal := filepath.Join(dir, "ledger.jsonl")
	os.WriteFile(journal, []byte(`{"op":"hold","tx":"tx-cut","tok`), 0o600) // a write cut off
	a56Hold(t, l, "tx-after", time.Now())
	open, corrupt, err := readLedger(journal)
	if err != nil || len(open) != 1 || open["tx-after"].Tx == "" {
		t.Fatalf("after a torn tail: %v open (%v), %v", len(open), corrupt, err)
	}
	if corrupt != 1 {
		t.Fatalf("the cut-off line, now in the middle, counted %d", corrupt)
	}
	// At the next start: the readable hold is charged and the file kept.
	l.Close()
	l2 := openLedger(journal, l.u)
	defer l2.Close()
	if l2.health().CorruptLines != 1 {
		t.Fatalf("health: %+v", l2.health())
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "ledger-corrupt-*.jsonl")); len(m) != 1 {
		t.Fatalf("kept files: %v", m)
	}
}

// M1: a hold withdrawn because its attempt wasn't sent doesn't stay open.
func TestAudit56AbortedHoldClosed(t *testing.T) {
	l, _, dir := a56Ledger(t)
	l.noteQueued("tx-late", 1)                                                     // as hold() does
	l.ch <- ledgerReq{e: ledgerEntry{Op: "hold", Tx: "tx-late", Time: time.Now()}} // its waiter gave up
	l.abort("tx-late")
	l.Close()
	if open, _, _ := readLedger(filepath.Join(dir, "ledger.jsonl")); len(open) != 0 {
		t.Fatalf("withdrawn hold still open: %v", open)
	}
}

// M2: a hold is looked for in its own month's file, whenever the restart;
// a file that can't be read leaves recovery pending rather than charging.
func TestAudit56RecoveryMonths(t *testing.T) {
	dir := t.TempDir()
	u, _ := openUsage(filepath.Join(dir, "usage"))
	defer u.Close()
	sept := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)
	os.WriteFile(filepath.Join(dir, "usage", "usage-2026-09.jsonl"), []byte(`{"id":"r","tx":"tx-sept","ts":"2026-09-15T12:00:00Z"}`+"\n"), 0o600)
	found, err := u.recordedTx(map[string]ledgerEntry{"tx-sept": {Tx: "tx-sept", Time: sept}, "tx-may": {Tx: "tx-may", Time: sept.AddDate(0, -4, 0)}})
	if err != nil || !found["tx-sept"] || found["tx-may"] {
		t.Fatalf("found %v, %v", found, err)
	}
	// An unreadable month file: recovery waits.
	os.Mkdir(filepath.Join(dir, "usage", "usage-2026-08.jsonl"), 0o700)
	journal := filepath.Join(dir, "ledger.jsonl")
	line, _ := json.Marshal(ledgerEntry{Op: "hold", Tx: "tx-aug", Tokens: 10, Time: time.Date(2026, 8, 31, 23, 0, 0, 0, time.UTC)})
	os.WriteFile(journal, append(line, '\n'), 0o600)
	l := openLedger(journal, u)
	defer l.Close()
	if !l.health().RecoveryPending || !l.failingNow() {
		t.Fatalf("unreadable usage file: %+v", l.health())
	}
	if open, _, _ := readLedger(journal); len(open) != 1 {
		t.Fatal("the journal was emptied without charging")
	}
}

// M8: on a priced model, a failover after a 503 counts as possibly run; on a
// free one it doesn't.
func TestAudit56Priced503Charged(t *testing.T) {
	for priced, want := range map[bool]int{true: 1, false: 0} {
		price := ""
		if priced {
			price = `"pricing":{"input":2,"output":8},"max_output_tokens":100,`
		}
		s, tok := a15Server(t, `{"models":[{"name":"m",`+price+`"backends":[{"url":"http://first/v1","metrics":"off"},{"url":"http://second/v1","priority":1,"metrics":"off"}]}]}`,
			func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "first" {
					resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"busy"}}`))
					resp.StatusCode = 503
					return resp, nil
				}
				return a15OK(r)
			})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 200 {
			t.Fatalf("priced=%v: %d", priced, w.Code)
		}
		if rec := s.usage.Recent(1)[0]; rec.Uncounted != want {
			t.Errorf("priced=%v: uncounted %d, want %d", priced, rec.Uncounted, want)
		}
	}
}

// H2: a priced record is on disk once per transaction: a retry doesn't
// append it again, and a file holding it twice is counted once.
func TestAudit57SettlementIdempotent(t *testing.T) {
	dir := t.TempDir()
	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	rec := Record{ID: "r", Tx: "tx-1", Time: time.Now().UTC(), KeyID: "k", Model: "m", TotalTokens: 100}
	if err := u.writeDurable([]Record{rec}); err != nil {
		t.Fatal(err)
	}
	if err := u.writeDurable([]Record{rec}); err != nil { // a retry after an answer that came too late
		t.Fatal(err)
	}
	u.Close()
	file := filepath.Join(dir, "usage-"+rec.Time.Format("2006-01")+".jsonl")
	data, _ := os.ReadFile(file)
	if n := bytes.Count(data, []byte(`"tx-1"`)); n != 1 {
		t.Fatalf("written %d times", n)
	}
	// A file holding it twice (a sync that failed after writing, then a
	// retry) counts it once.
	os.WriteFile(file, append(data, data...), 0o600)
	u2, _ := openUsage(dir)
	defer u2.Close()
	if total, _ := u2.KeyTokens("k", time.Now()); total != 100 {
		t.Fatalf("replayed total %d, want 100", total)
	}
}

// L1: a requests-per-minute limit says so.
func TestAudit57RPMCode(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	tok, _, _ := s.keys.AddWith(Key{Name: "r", RPM: 1})
	a14Request(s, tok, "/v1/chat/completions", a50Body)
	w := a14Request(s, tok, "/v1/chat/completions", a50Body)
	if w.Code != 429 || !strings.Contains(w.Body.String(), "rate_limit_exceeded") {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

// H1: an image whose answer breaks off (or is too large) after the backend
// accepted it is charged its request_tokens, not nothing.
func TestAudit58MediaBodyLossCharged(t *testing.T) {
	for name, body := range map[string]func() io.Reader{
		"cut off": func() io.Reader {
			return io.MultiReader(strings.NewReader(`{"data":[`), iotest.ErrReader(io.ErrUnexpectedEOF))
		},
		"too large": func() io.Reader { return bytes.NewReader(bytes.Repeat([]byte(" "), 2<<20)) },
	} {
		s, _ := a15Server(t, `{"max_response_mb":1,"models":[{"name":"img","request_tokens":1000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
			func(r *http.Request) (*http.Response, error) { return a14Response(r, "application/json", body()), nil })
		s.scraper = nil
		tok, k, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
		w := a14Request(s, tok, "/v1/images/generations", `{"model":"img","prompt":"a cat"}`)
		if w.Code < 500 {
			t.Fatalf("%s: answered %d", name, w.Code)
		}
		if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today < 1000 {
			t.Fatalf("%s: charged %d, want the model's 1000", name, today)
		}
	}
}

// M1: a key without quotas holds the same media charge on a priced model
// as one with them: a crash charges what the images were declared to cost.
func TestAudit58NoQuotaHoldIncludesMedia(t *testing.T) {
	var held atomic.Int64
	var journal string
	s, _ := a15Server(t, `{"models":[{"name":"img","pricing":{"input":2,"output":8},"max_output_tokens":100,"request_tokens":1000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			data, _ := os.ReadFile(journal) // the hold is on disk before the request is sent
			for _, line := range bytes.Split(data, []byte("\n")) {
				var e ledgerEntry
				if json.Unmarshal(line, &e) == nil && e.Op == "hold" {
					held.Store(e.Tokens)
				}
			}
			return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"url":"http://x/1"},{"url":"http://x/2"}]}`)), nil
		})
	s.scraper = nil
	journal = s.ledger.path
	tok, _, _ := s.keys.AddWith(Key{Name: "free"})
	a14Request(s, tok, "/v1/images/generations", `{"model":"img","prompt":"two cats","n":2}`)
	if held.Load() < 2000 {
		t.Fatalf("hold %d, want at least 2 × 1000", held.Load())
	}
}

// H2: a usage file that doesn't take a settlement in time stops priced
// work, until a write goes through; settlements waiting are bounded.
func TestAudit58SettleTimeoutFailsClosed(t *testing.T) {
	release := a58BlockUsage(t)
	l, _, _ := a56Ledger(t)
	// Released before the ledger's stores close, should the test stop early:
	// cleanups run newest first, and a58BlockUsage's own release was
	// registered before a56Ledger's close (which would wait on the blocked
	// file for ever: the Linux suite once hung there for its whole timeout).
	t.Cleanup(release)
	a56Hold(t, l, "tx-1", time.Now())
	l.settle("tx-1", Record{ID: "r", Tx: "tx-1", Time: time.Now().UTC(), KeyID: "k", TotalTokens: 100})
	a58Until(t, "a settlement that timed out didn't stop priced work", l.failingNow)
	// The health fields are set as the writer goes: waited for, not read once.
	a58Until(t, "settle_failing with the one settlement pending", func() bool {
		h := l.health()
		return h.SettleFailing && h.SettlePending == 1 && h.SettleOldestSecs > 0
	})
	release()
	a58Until(t, "a usage file writing again didn't resume priced work", func() bool { return !l.failingNow() })
	a58Until(t, "the hold wasn't settled", func() bool { return l.health().Open == 0 })
}

func TestAudit58SettlePendingBounded(t *testing.T) {
	defer a58BlockUsage(t)() // released before the stores close
	old := maxLedgerPending
	maxLedgerPending = 2
	t.Cleanup(func() { maxLedgerPending = old })
	l, _, _ := a56Ledger(t)
	for i := range 5 {
		l.settle("tx", Record{ID: "r", Tx: "tx-" + string(rune('a'+i)), Time: time.Now().UTC()})
	}
	a58Until(t, "settlements weren't processed", func() bool { return l.health().SettleFailing })
	time.Sleep(100 * time.Millisecond)
	if n := l.health().SettlePending; n > 2 {
		t.Fatalf("%d settlements held, past the cap of 2", n)
	}
}

// H3: a hold whose write failed may be on disk anyway: withdrawing it
// writes its abort, so a restart doesn't charge work never sent.
func TestAudit58AbortAfterAmbiguousWrite(t *testing.T) {
	dir := t.TempDir()
	u, _ := openUsage(filepath.Join(dir, "usage"))
	defer u.Close()
	path := filepath.Join(dir, "ledger.jsonl")
	l := &ledger{path: path, u: u, ch: make(chan ledgerReq, 1), quit: make(chan struct{}), stopped: make(chan struct{}),
		open: map[string]ledgerEntry{}, withdrawn: map[string]time.Time{}, wake: make(chan struct{}, 1), unapplied: map[string]Record{}}
	// The hold's line reached the file, then the write reported an error
	// (here: a handle that can't write).
	hold := ledgerEntry{Op: "hold", Tx: "tx-a", KeyID: "k", Tokens: 50, Time: time.Now()}
	line, _ := json.Marshal(hold)
	os.WriteFile(path, append(line, '\n'), 0o600)
	l.f, _ = os.Open(path)
	done := make(chan error, 1)
	l.process([]ledgerReq{{e: hold, done: done}})
	if err := <-done; err == nil {
		t.Fatal("the write should have failed")
	}
	l.abort("tx-a") // the caller doesn't send it
	l.process(nil)  // the journal writes again
	if open, _, _ := readLedger(path); len(open) != 0 {
		t.Fatalf("withdrawn hold left open on disk: %v", open)
	}
	if l.f != nil {
		l.f.Close()
	}
}

// H5: a recovery charge whose write landed after recovery gave up on it is
// counted in the live totals when a later recovery finds it, once.
func TestAudit58LateRecoveryCounted(t *testing.T) {
	release := a58BlockUsage(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")
	line, _ := json.Marshal(ledgerEntry{Op: "hold", Tx: "tx-crash", KeyID: "k", Tokens: 777, Time: time.Now()})
	os.WriteFile(path, append(line, '\n'), 0o600)
	u, err := openUsage(filepath.Join(dir, "usage"))
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	defer release() // before the close (defers run newest first), should the test stop early
	l := &ledger{path: path, u: u, open: map[string]ledgerEntry{}, withdrawn: map[string]time.Time{}, unapplied: map[string]Record{}}
	if err := l.recover(); err == nil {
		t.Fatal("recovery should have timed out on the stuck usage file")
	}
	release()
	file := filepath.Join(dir, "usage", "usage-"+time.Now().UTC().Format("2006-01")+".jsonl")
	a58Until(t, "the late write didn't land", func() bool {
		data, _ := os.ReadFile(file)
		return bytes.Contains(data, []byte("tx-crash"))
	})
	if err := l.recover(); err != nil {
		t.Fatal(err)
	}
	if total, _ := u.KeyTokens("k", time.Now()); total != 777 {
		t.Fatalf("live quota total %d, want the recovered 777", total)
	}
	if open, _, _ := readLedger(path); len(open) != 0 {
		t.Fatalf("journal not cleared: %v", open)
	}
}

// a58BlockUsage makes the usage writer's next file open wait until the
// returned func is called (a stuck disk), and durable waits short.
func a58BlockUsage(t *testing.T) (release func()) {
	t.Helper()
	oldOpen, oldWait, oldRetry := openUsageFile, usageDurableWait, ledgerRetry
	gate := make(chan struct{})
	openUsageFile = func(p string) (io.WriteCloser, error) { <-gate; return oldOpen(p) }
	usageDurableWait, ledgerRetry = 50*time.Millisecond, 20*time.Millisecond
	// Registered first, so it runs after the stores the test opens are closed.
	t.Cleanup(func() { openUsageFile, usageDurableWait, ledgerRetry = oldOpen, oldWait, oldRetry })
	var once atomic.Bool
	release = func() {
		if once.CompareAndSwap(false, true) {
			close(gate)
		}
	}
	t.Cleanup(release)
	return release
}

// H3: a usage row that names a hold's transaction but can't be replayed (a
// broken timestamp), or is another key's, doesn't free the hold: it is
// charged, and the live totals have it.
func TestAudit59UnusableRowDoesNotFreeHold(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	var journal bytes.Buffer
	for _, tx := range []string{"tx-broken", "tx-other"} {
		line, _ := json.Marshal(ledgerEntry{Op: "hold", Tx: tx, KeyID: "k", Tokens: 777, Time: now})
		journal.Write(append(line, '\n'))
	}
	path := filepath.Join(dir, "ledger.jsonl")
	os.WriteFile(path, journal.Bytes(), 0o600)
	os.MkdirAll(filepath.Join(dir, "usage"), 0o755)
	rows := `{"tx":"tx-broken","ts":"broken","key_id":"k","total_tokens":777}` + "\n" +
		`{"tx":"tx-other","ts":"` + now.Format(time.RFC3339) + `","key_id":"someone-else","total_tokens":5}` + "\n"
	os.WriteFile(filepath.Join(dir, "usage", "usage-"+now.Format("2006-01")+".jsonl"), []byte(rows), 0o600)
	u, err := openUsage(filepath.Join(dir, "usage"))
	if err != nil {
		t.Fatal(err)
	}
	l := openLedger(path, u)
	defer func() { l.Close(); u.Close() }()
	if total, _ := u.KeyTokens("k", time.Now()); total != 2*777 {
		t.Fatalf("live total %d, want both holds (%d) charged", total, 2*777)
	}
	if open, _, _ := readLedger(path); len(open) != 0 {
		t.Fatalf("journal not cleared after charging: %v", open)
	}
}

// M1: an embedding answer reporting only total_tokens is input, priced as
// such, not a known zero input.
func TestAudit59TotalOnlyEmbeddingUsage(t *testing.T) {
	e, ok := bufferedUsage([]byte(`{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]}],"usage":{"total_tokens":1000}}`))
	if !ok || e.usageFor("/embeddings", false) == nil {
		t.Fatal("usage not read")
	}
	rec := Record{Endpoint: "/embeddings"}
	e.usageFor("/embeddings", false).apply(&rec)
	if rec.PromptTokens != 1000 || rec.TotalTokens != 1000 || rec.TokensUnknown {
		t.Fatalf("prompt %d total %d unknown %v", rec.PromptTokens, rec.TotalTokens, rec.TokensUnknown)
	}
	if c := (&Pricing{Input: 100}).cost(&rec); c <= 0 {
		t.Fatalf("cost %v", c)
	}
}

// M2: a key with token quotas must cap a request to a model without
// max_output_tokens; keys without quotas, and capped requests, are fine.
func TestAudit59QuotaKeyNeedsCap(t *testing.T) {
	s, free := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	tok, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 100})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 || !strings.Contains(w.Body.String(), "max_tokens_required") {
		t.Fatalf("uncapped with quotas: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("capped with quotas: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, free, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("uncapped without quotas: %d", w.Code)
	}
}

// L1: a streamed custom tool call is a tool call, not an empty answer.
func TestAudit59CustomToolCallCounted(t *testing.T) {
	var a answerTally
	a.event([]byte(`{"type":"response.output_item.done","item":{"type":"custom_tool_call","name":"run","input":"ls"}}`))
	var rec Record
	a.apply(&rec)
	if rec.NoContent {
		t.Fatal("a custom tool call was reported as an empty answer")
	}
}

// H2: a stored item the input references counts as much as its response's
// output; one the router can't size is refused for a key with quotas.
func TestAudit60ItemReferencesCounted(t *testing.T) {
	var n atomic.Int64
	s, free := a15Server(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off","context_tokens":2000}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			i := n.Add(1)
			usage := `,"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}`
			switch {
			case bytes.Contains(body, []byte("make-big")):
				usage = `,"usage":{"input_tokens":1,"output_tokens":5000,"total_tokens":5001}`
			case bytes.Contains(body, []byte("make-unsized")):
				usage = ""
			}
			return a14Response(r, "application/json", strings.NewReader(fmt.Sprintf(
				`{"id":"resp_%d","object":"response","status":"completed","output":[{"id":"item_%d","type":"message","role":"assistant","content":[{"type":"output_text","text":"x"}]}]%s}`, i, i, usage))), nil
		})
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	mk := func(tok, what string) string {
		w := a14Request(s, tok, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"`+what+`"}`)
		if w.Code != 200 {
			t.Fatalf("%s: %d %s", what, w.Code, w.Body.String())
		}
		return fmt.Sprintf("item_%d", n.Load())
	}
	ref := func(tok, id string) *httptest.ResponseRecorder {
		return a14Request(s, tok, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":[{"type":"item_reference","id":"`+id+`"}]}`)
	}
	big := mk(free, "make-big")
	if w := ref(free, big); w.Code != 400 || !strings.Contains(w.Body.String(), "context") {
		t.Fatalf("a 5000-token item in a 2000-token context: %d %s", w.Code, w.Body.String())
	}
	small := mk(free, "make-small")
	if w := ref(free, small); w.Code != 200 {
		t.Fatalf("a small item: %d %s", w.Code, w.Body.String())
	}
	unsized := mk(quota, "make-unsized")
	if w := ref(quota, unsized); w.Code != 400 || !strings.Contains(w.Body.String(), "item_size_unknown") {
		t.Fatalf("an unsized item, quota key: %d %s", w.Code, w.Body.String())
	}
	// A model with context_tokens refuses it for any key: it
	// can't be shown to fit (audit62 tests the no-limit case).
	freeUnsized := mk(free, "make-unsized")
	if w := ref(free, freeUnsized); w.Code != 400 || !strings.Contains(w.Body.String(), "item_size_unknown") {
		t.Fatalf("an unsized item, no quotas, context_tokens set: %d %s", w.Code, w.Body.String())
	}
}

// H3: a journal past its size limit is checkpointed down to the open holds
// while one stays open, and each of them is still charged once after a crash.
func TestAudit60JournalCheckpointed(t *testing.T) {
	l, u, dir := a56Ledger(t)
	path := filepath.Join(dir, "ledger.jsonl")
	a56Hold(t, l, "tx-keep", time.Now())
	// Settled history from a busy day, past 1 MiB.
	var junk bytes.Buffer
	for i := 0; junk.Len() <= ledgerCompactBytes; i++ {
		fmt.Fprintf(&junk, `{"op":"hold","tx":"tx-old-%d","key":"k","tokens":100}`+"\n"+`{"op":"done","tx":"tx-old-%d"}`+"\n", i, i)
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	f.Write(junk.Bytes())
	f.Close()
	a56Hold(t, l, "tx-new", time.Now()) // a write: compaction runs after it
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() > 4096 {
		t.Fatalf("journal still %d bytes with two holds open", st.Size())
	}
	open, _, _ := readLedger(path)
	if len(open) != 2 {
		t.Fatalf("checkpoint holds %v, want tx-keep and tx-new", open)
	}
	// A crash now: the next start charges both holds, once each.
	l.Close()
	l2 := openLedger(path, u)
	defer l2.Close()
	if total, _ := u.KeyTokens("k", time.Now()); total != 200 {
		t.Fatalf("charged %d, want 2 × 100", total)
	}
}

// H2: a turn that can't be journaled isn't sent where its size protects
// something, and the size stays as it was.
func TestAudit64JournalFailureRefuses(t *testing.T) {
	var calls atomic.Int64
	s, _ := a15Server(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_j","object":"response","status":"completed","output":[]}`)), nil
		})
	s.scraper = nil
	quota, k, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	domain := s.router.Load().exact["r"].Backends[0].stateID()
	s.owners.add(domain, "conv_j", k.ID)
	s.owners.setSize(domain, "conv_j", 20)
	s.owners.journalFail = func() error { return errors.New("disk full") }
	w := a14Request(s, quota, "/v1/responses", `{"model":"r","max_output_tokens":10,"conversation":"conv_j","input":"hi"}`)
	if w.Code != 503 || !strings.Contains(w.Body.String(), "storage_unavailable") || calls.Load() != 0 {
		t.Fatalf("%d %s (sent %d)", w.Code, w.Body.String(), calls.Load())
	}
	if n, ok := s.owners.sizeKnown(domain, "conv_j"); !ok || n != 20 {
		t.Fatalf("size after the refusal: %d %v", n, ok)
	}
}

// H1: with the journal's queue full, a turn is refused at once; and a key without quotas or limits is refused too when its turn
// can't be journaled.
func TestAudit65JournalFullOrFailing(t *testing.T) {
	ok := func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_x","object":"response","status":"completed","output":[]}`)), nil
	}
	s, tok := a65Conv(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, false, ok)
	s.owners.journalFail = func() error { return errors.New("disk full") }
	if w := a14Request(s, tok, "/v1/responses", a65Turn); w.Code != 503 || !strings.Contains(w.Body.String(), "storage_unavailable") {
		t.Fatalf("unprotected, failing journal: %d %s", w.Code, w.Body.String())
	}

	// A full queue: the writer is stuck (it has entered the write and
	// holds its batch: nothing it takes later can make room), and the
	// queue filled behind it. (The test waits for that
	// before filling: the writer used to take a batch after.)
	var sent atomic.Int64
	s2, tok2 := a65Conv(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, false,
		func(r *http.Request) (*http.Response, error) { sent.Add(1); return ok(r) })
	stuck, entered := make(chan struct{}), make(chan struct{}, 1)
	s2.owners.journalFail = func() error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-stuck
		return nil
	}
	defer close(stuck)
	s2.owners.jch <- journalReq{line: []byte(`{"d":"x","i":"y"}`), done: make(chan error, 1)}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the journal writer never took its first entry")
	}
	for len(s2.owners.jch) < journalQueue {
		s2.owners.jch <- journalReq{line: []byte(`{"d":"x","i":"y"}`), done: make(chan error, 1)}
	}
	start := time.Now()
	if w := a14Request(s2, tok2, "/v1/responses", a65Turn); w.Code != 503 || sent.Load() != 0 || time.Since(start) > time.Second {
		t.Fatalf("full queue: %d after %v (sent %d)", w.Code, time.Since(start), sent.Load())
	}
}

// H2: replaying the journal. A fragment followed by an acknowledged entry
// (the append repaired it) drops that entry's size; a read failure or a
// corrupt middle line drops every conversation's size (not responses');
// a torn last line alone is ignored.
func TestAudit65JournalReplay(t *testing.T) {
	cases := []struct {
		name     string
		journal  string
		dir      bool
		legacy   bool
		conv, rs bool // sizes still known after
		errs     bool // reported
	}{
		{"none", "", false, false, true, true, false},
		{"entry", "{\"d\":\"d\",\"i\":\"c\"}\n", false, false, false, true, false},
		{"torn last line only", "{\"d\":\"pri", false, false, true, true, false},
		{"corrupt middle", "garbage\n{\"d\":\"d\",\"i\":\"other\"}\n", false, false, false, true, true},
		{"too long", strings.Repeat("x", 5000) + "\n", false, false, false, true, true},
		{"unreadable", "", true, false, false, true, true},
		{"unreadable, old file", "", true, true, false, false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := a65Journal(t, c.journal, c.dir, c.legacy)
			if _, ok := o.sizeKnown("d", "c"); ok != c.conv {
				t.Errorf("conversation known: %v", ok)
			}
			if _, ok := o.sizeKnown("d", "r"); ok != c.rs {
				t.Errorf("response known: %v", ok)
			}
			if got := o.loadErrs.Load() > 0; got != c.errs {
				t.Errorf("reported: %v", got)
			}
		})
	}
}

// M1: a save whose directory sync failed keeps the journal; once a save is
// durable, it goes.
func TestAudit65JournalKeptUntilDurable(t *testing.T) {
	old := ownersSaveDelay
	ownersSaveDelay = time.Hour
	t.Cleanup(func() { ownersSaveDelay = old })
	path := filepath.Join(t.TempDir(), "state-owners.json")
	o := openStateOwners(path)
	defer o.Close()
	o.add("d", "c", "k")
	o.setSize("d", "c", 100)
	o.save()
	ref, _, _ := o.claimTurn("d", "c", o.convState("d", "c"), true)
	if err := o.journalTurn(context.Background(), ref, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	oldSync := syncDir
	syncDir = func(string) error { return errors.New("input/output error") }
	t.Cleanup(func() { syncDir = oldSync; retryOwedDirSyncs() })
	o.save()
	if _, err := os.Stat(o.journalPath()); err != nil {
		t.Fatalf("the journal went before the snapshot was durable: %v", err)
	}
	syncDir = oldSync
	o.endTurn(ref)
	o.add("d", "c2", "k") // a change: saved again
	o.save()
	if _, err := os.Stat(o.journalPath()); !os.IsNotExist(err) {
		t.Fatalf("the journal outlived a durable save: %v", err)
	}
}

// M1: a nonempty input is at least one token: an embedding answered
// without usage is charged, and a one-token quota stops the next.
func TestAudit68ShortInputCharged(t *testing.T) {
	for _, chars := range []int{1, 2, 3} {
		if n := (&promptCalibration{}).estimate("x", chars); n < 1 {
			t.Errorf("%d characters estimated %d tokens", chars, n)
		}
	}
	if n := (&promptCalibration{}).estimate("x", 0); n != 0 {
		t.Errorf("nothing estimated %d tokens", n)
	}
	var sent atomic.Int64
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"object":"list","model":"m","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}]}`)), nil
		})
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1, MonthlyTokens: 1})
	if w := a14Request(s, quota, "/v1/embeddings", `{"model":"m","input":"a"}`); w.Code != 200 {
		t.Fatalf("first: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, quota, "/v1/embeddings", `{"model":"m","input":"a"}`); w.Code != 429 || sent.Load() != 1 {
		t.Fatalf("second, quota spent: %d (sent %d) %s", w.Code, sent.Load(), w.Body.String())
	}
}

// H2: nothing is appended (and acknowledged as durable) to a file whose
// directory still owes a sync: a checkpoint replaced there, or a journal
// whose creation sync failed. Once a sync works, appends go through.
func TestAudit69DirectoryDebtBlocksAppends(t *testing.T) {
	old := syncDir
	var calls atomic.Int64
	failing := atomic.Bool{}
	failing.Store(true)
	syncDir = func(dir string) error {
		calls.Add(1)
		if failing.Load() {
			return errors.New("input/output error")
		}
		return nil
	}
	t.Cleanup(func() { syncDir = old; retryOwedDirSyncs() })

	// The ledger's checkpoint: replaced, its directory sync failed.
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")
	if err := atomicWriteDurable(path, []byte("{}\n"), 0o600); !errors.Is(err, errNotDurable) {
		t.Fatalf("checkpoint: %v", err)
	}
	if f, _, err := openAppendDurable(path); err == nil {
		f.Close()
		t.Fatal("appended after a checkpoint whose directory sync is owed")
	}
	failing.Store(false)
	f, _, err := openAppendDurable(path)
	if err != nil {
		t.Fatalf("once syncs work: %v", err)
	}
	f.Close()
	if dirSyncOwedFor(dir) || dirSyncOwed(path) {
		t.Fatal("the debt outlived a successful sync")
	}

	// The turn journal: its creation sync failed, then a later append.
	failing.Store(true)
	ownersOld := ownersSaveDelay
	ownersSaveDelay = time.Hour
	t.Cleanup(func() { ownersSaveDelay = ownersOld })
	o := openStateOwners(filepath.Join(t.TempDir(), "state-owners.json"))
	defer o.Close()
	o.add("d", "c", "k")
	o.setSize("d", "c", 100)
	journal := func() error {
		ref, _, _ := o.claimTurn("d", "c", o.convState("d", "c"), true)
		err := o.journalTurn(context.Background(), ref, time.Now().Add(5*time.Second))
		o.abandonTurn(ref)
		return err
	}
	if err := journal(); err == nil {
		t.Fatal("the journal's creation sync failed, but the entry was acknowledged")
	}
	before := calls.Load()
	if err := journal(); err == nil || calls.Load() == before {
		t.Fatalf("a later append: err %v, directory syncs tried %d", err, calls.Load()-before)
	}
	failing.Store(false)
	if err := journal(); err != nil {
		t.Fatalf("once syncs work: %v", err)
	}
}

// H1: planning stops once the request is over (its client gone, its
// max_request_seconds spent), before any route is prepared; and a fallback
// chain of models with equal parameters merges a large request once, not
// several times per route.
func TestAudit70PlanningStops(t *testing.T) {
	s, _ := a15Server(t, a70Fallbacks(40), func(r *http.Request) (*http.Response, error) { return a15OK(r) })
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1 << 40})
	big := `{"model":"m0","store":false,"input":"hi","extra_body":{"blob":"` + strings.Repeat("x", 8<<20) + `"}}`

	ctx, cancel := context.WithCancel(context.Background())
	c := a70Call(t, s, quota, ctx, big)
	cancel()
	if c.plan() || c.rec.Status != 499 || len(c.prepOf) != 0 || len(c.promptOf) != 0 {
		t.Fatalf("client gone: status %d, %d routes prepared, %d measured", c.rec.Status, len(c.prepOf), len(c.promptOf))
	}

	c = a70Call(t, s, quota, context.Background(), big)
	c.requestBy = time.Now().Add(-time.Second)
	c.cfg = &Config{MaxRequestSecs: 1}
	if c.plan() || c.rec.Status != http.StatusGatewayTimeout || len(c.prepOf) != 0 {
		t.Fatalf("time spent: status %d, %d routes prepared", c.rec.Status, len(c.prepOf))
	}
	if w := c.w.(*httptest.ResponseRecorder); !strings.Contains(w.Body.String(), "request_timeout") {
		t.Fatalf("time spent: %s", w.Body.String())
	}

	c = a70Call(t, s, quota, context.Background(), big)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	ok := c.plan()
	runtime.ReadMemStats(&after)
	if !ok || len(c.attempts) != 40 {
		t.Fatalf("planned %v, %d attempts: %d %s", ok, len(c.attempts), c.rec.Status, c.rec.Error)
	}
	got := after.TotalAlloc - before.TotalAlloc
	t.Logf("planning 40 routes over 8 MiB allocated %d MB", got>>20)
	if got > 64<<20 {
		t.Fatalf("planning 40 routes over an 8 MiB request allocated %d MB", got>>20)
	}
	if c.planBody.body != nil {
		t.Fatal("a merged body outlived the plan")
	}
}

// a70Fallbacks is a model m0 with n-1 fallbacks, each model with the same
// extra_body default.
func a70Fallbacks(n int) string {
	var models, fallbacks []string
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
	return `{"max_buffered_mb":1024,"models":[` + strings.Join(models, ",") + `]}`
}

// a70Call is a request read and parsed, ready to plan.
func a70Call(t *testing.T, s *Server, tok string, ctx context.Context, body string) *proxyCall {
	t.Helper()
	r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", "application/json")
	c := s.newCall(httptest.NewRecorder(), r, s.keys.Lookup(tok), s.router.Load(), false)
	t.Cleanup(c.close)
	if !c.admit() || !c.readBody() || !c.parse() {
		t.Fatalf("not parsed: %d %s %s", c.rec.Status, c.rec.Error, c.w.(*httptest.ResponseRecorder).Body.String())
	}
	return c
}

// H2: moderation without usage is counted like embeddings (its input,
// estimated), so a key's quota runs out; reported usage is used as is.
func TestAudit71ModerationCounted(t *testing.T) {
	var usage atomic.Bool
	s, _ := a15Server(t, `{"models":[{"name":"m","pricing":{"input":1},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			body := `{"id":"x","model":"m","results":[{"flagged":false,"categories":{}}]`
			if usage.Load() {
				body += `,"usage":{"prompt_tokens":7,"total_tokens":7}`
			}
			return a14Response(r, "application/json", strings.NewReader(body+"}")), nil
		})
	s.scraper = nil
	tok, _, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"model":"m","input":"` + strings.Repeat("word ", 48) + `"}`
	if w := a14Request(s, tok, "/v1/moderations", body); w.Code != 200 {
		t.Fatalf("first: %d %s", w.Code, w.Body.String())
	}
	rec := s.usage.Recent(1)[0]
	if rec.TotalTokens == 0 || !rec.Estimated || rec.TokensUnknown || rec.Cost == 0 {
		t.Fatalf("no usage: total=%d estimated=%v unknown=%v cost=%v", rec.TotalTokens, rec.Estimated, rec.TokensUnknown, rec.Cost)
	}
	if !countsWork("/moderations", nil) {
		t.Fatal("moderation work not counted")
	}
	codes := []int{}
	for range 3 {
		codes = append(codes, a14Request(s, tok, "/v1/moderations", body).Code)
	}
	if codes[len(codes)-1] != 429 {
		t.Fatalf("repeated moderation never ran out of quota: %v", codes)
	}
	usage.Store(true)
	tok2, _, _ := s.keys.AddWith(Key{Name: "reported"})
	if w := a14Request(s, tok2, "/v1/moderations", body); w.Code != 200 {
		t.Fatalf("with usage: %d", w.Code)
	}
	if rec := s.usage.Recent(1)[0]; rec.TotalTokens != 7 || rec.Estimated {
		t.Fatalf("reported usage: total=%d estimated=%v", rec.TotalTokens, rec.Estimated)
	}
}

// M1: the usage that counts is the endpoint's own; an empty or extra
// envelope can't hide it.
func TestAudit73UsageEnvelope(t *testing.T) {
	full := `{"input_tokens":100,"output_tokens":900,"total_tokens":1000}`
	for _, c := range []struct {
		endpoint, data string
		total          int64
	}{
		{"/responses", `{"type":"response.completed","usage":{},"response":{"usage":` + full + `}}`, 1000},
		{"/responses", `{"type":"response.completed","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2},"response":{"usage":` + full + `}}`, 1000},
		{"/responses", `{"id":"r","object":"response","usage":` + full + `}`, 1000},
		{"/chat/completions", `{"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7},"response":{"usage":` + full + `}}`, 7},
		{"/chat/completions", `{"usage":{},"response":{"usage":` + full + `}}`, 1000},
	} {
		e, ok := bufferedUsage([]byte(c.data))
		u := e.usageFor(c.endpoint, true)
		if !ok || u == nil {
			t.Fatalf("%s %s: no usage", c.endpoint, c.data)
		}
		rec := Record{Endpoint: c.endpoint}
		u.apply(&rec)
		if rec.TotalTokens != c.total {
			t.Errorf("%s %s: total %d, want %d", c.endpoint, c.data, rec.TotalTokens, c.total)
		}
	}
	resp := `{"id":"resp_1","object":"response","created_at":1,"model":"m","status":"completed","output":[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hi","annotations":[]}]}],"usage":` + full + `}`
	stream := `data: {"type":"response.output_text.delta","item_id":"msg","output_index":0,"content_index":0,"delta":"hi","sequence_number":1}` + "\n\n" +
		`data: {"type":"response.completed","sequence_number":2,"usage":{},"response":` + resp + "}\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","stream":true,"store":false}`); w.Code != 200 {
		t.Fatalf("stream: %d %s", w.Code, w.Body.String())
	}
	if rec := s.usage.Recent(1)[0]; rec.TotalTokens != 1000 || rec.Estimated || rec.Error != "" {
		t.Fatalf("usage:{} beside the response's: total=%d estimated=%v err=%q", rec.TotalTokens, rec.Estimated, rec.Error)
	}
}

// M1: a whole Responses answer is the response: its own (top-level) usage
// counts, whatever a response field beside it says; a stream event's
// response.usage still does.
func TestAudit74BufferedResponsesUsage(t *testing.T) {
	full := `{"input_tokens":100,"output_tokens":900,"total_tokens":1000}`
	e, _ := bufferedUsage([]byte(`{"usage":` + full + `,"response":{"usage":{"input_tokens":1,"output_tokens":0,"total_tokens":1}}}`))
	if u := e.usageFor("/responses", false); u == nil || u.TotalTokens != 1000 {
		t.Fatal("a buffered answer's usage lost to a response field")
	}
	if u := e.usageFor("/responses", true); u == nil || u.TotalTokens != 1 {
		t.Fatal("an event's response.usage not preferred")
	}
	answer := `{"id":"resp_1","object":"response","created_at":1,"model":"m","status":"completed","output":[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hi","annotations":[]}]}],"usage":` + full + `,"response":{"usage":{"input_tokens":1,"output_tokens":0,"total_tokens":1}}}`
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","store":false}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if rec := s.usage.Recent(1)[0]; rec.TotalTokens != 1000 || rec.Estimated {
		t.Fatalf("recorded %d (estimated %v), want 1000", rec.TotalTokens, rec.Estimated)
	}
}

// M5: a journal line with an operation this router doesn't write is kept
// (the journal set aside, counted), not read as nothing and erased.
func TestAudit74UnknownLedgerOp(t *testing.T) {
	dir := t.TempDir()
	u, err := openUsage(filepath.Join(dir, "usage"))
	if err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(dir, "ledger.jsonl")
	line, _ := json.Marshal(ledgerEntry{Op: "holx", Tx: "tx-1", Tokens: 500, Time: time.Now().UTC()})
	os.WriteFile(journal, append(line, '\n'), 0o600)
	if _, corrupt, _ := readLedger(journal); corrupt != 1 {
		t.Fatalf("unknown op: corrupt %d", corrupt)
	}
	l := openLedger(journal, u)
	t.Cleanup(func() { l.Close(); u.Close() })
	if l.corrupt.Load() != 1 || l.failingNow() {
		t.Fatalf("corrupt %d failing %v", l.corrupt.Load(), l.failingNow())
	}
	aside, _ := filepath.Glob(filepath.Join(dir, "ledger-corrupt-*.jsonl"))
	if len(aside) != 1 {
		t.Fatalf("journal not set aside: %v", aside)
	}
	if b, _ := os.ReadFile(aside[0]); !strings.Contains(string(b), "holx") {
		t.Fatalf("the entry wasn't kept: %q", b)
	}
}

// M2: a total that isn't input plus output is flagged; quotas take the
// larger, and the cost (the parts priced) is partial.
func TestAudit75UsageMismatch(t *testing.T) {
	for _, c := range []struct {
		endpoint, usage string
		total           int64
		mismatch        bool
	}{
		{"/chat/completions", `{"prompt_tokens":1,"completion_tokens":1,"total_tokens":1000}`, 1000, true},
		{"/chat/completions", `{"prompt_tokens":5,"completion_tokens":5,"total_tokens":3}`, 10, true},
		{"/chat/completions", `{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}`, 2, false},
		{"/chat/completions", `{"prompt_tokens":4,"completion_tokens":6}`, 10, false},
		{"/chat/completions", `{"prompt_tokens":4,"total_tokens":10}`, 10, false}, // output follows from the total
		{"/embeddings", `{"total_tokens":8}`, 8, false},
		{"/embeddings", `{"prompt_tokens":8,"total_tokens":8}`, 8, false},
		{"/responses", `{"input_tokens":3,"output_tokens":4,"total_tokens":9}`, 9, true},
	} {
		e, ok := bufferedUsage([]byte(`{"usage":` + c.usage + `}`))
		u := e.usageFor(c.endpoint, false)
		if !ok || u == nil {
			t.Fatalf("%s: no usage", c.usage)
		}
		rec := Record{Endpoint: c.endpoint, UsageMismatch: true} // a later consistent block clears it
		u.apply(&rec)
		if rec.TotalTokens != c.total || rec.UsageMismatch != c.mismatch {
			t.Errorf("%s %s: total %d mismatch %v", c.endpoint, c.usage, rec.TotalTokens, rec.UsageMismatch)
		}
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","pricing":{"input":1,"output":1},"max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"id":"c","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":1000}}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if rec := s.usage.Recent(1)[0]; rec.TotalTokens != 1000 || !rec.UsageMismatch || !rec.CostPartial || rec.PromptTokens != 1 || rec.CompletionTokens != 1 {
		t.Fatalf("total=%d mismatch=%v cost_partial=%v in=%d out=%d", rec.TotalTokens, rec.UsageMismatch, rec.CostPartial, rec.PromptTokens, rec.CompletionTokens)
	}
}

// H1: a priced request whose ledger hold waited is checked again before it
// is sent: a key revoked, or a backend drained, meanwhile stops it, and its
// hold is withdrawn.
func TestAudit77CheckedAfterHold(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(s *Server)
		code   int
	}{
		{"revoked", func(s *Server) {
			if _, err := s.keys.Revoke(s.keys.List()[0].ID); err != nil {
				t.Fatal(err)
			}
		}, 401},
		{"drained", func(s *Server) {
			s.storeConfig(a14Cfg(t, `{"models":[{"name":"m","pricing":{"input":1,"output":1},"max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off","disabled":true}]}]}`))
		}, 503},
	} {
		t.Run(c.name, func(t *testing.T) {
			orig := syncJournal
			t.Cleanup(func() { syncJournal = orig })
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			syncJournal = func(f *os.File) error {
				once.Do(func() { close(entered); <-release })
				return f.Sync()
			}
			var calls atomic.Int64
			s, tok := a15Server(t, `{"models":[{"name":"m","pricing":{"input":1,"output":1},"max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				return a15OK(r)
			})
			s.scraper = nil
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				done <- a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the hold never reached the journal")
			}
			c.change(s)
			close(release)
			w := <-done
			if w.Code != c.code || calls.Load() != 0 {
				t.Fatalf("%d calls=%d %s", w.Code, calls.Load(), w.Body.String())
			}
			deadline := time.Now().Add(5 * time.Second)
			for s.ledger.health().Open != 0 {
				if time.Now().After(deadline) {
					t.Fatalf("%d holds still open", s.ledger.health().Open)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// M1: a total reported without its split is a floor for the estimates.
func TestAudit77TotalOnlyUsage(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","pricing":{"input":1,"output":1},"max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"id":"c","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"total_tokens":1000}}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if r := s.usage.Recent(1)[0]; r.TotalTokens != 1000 || !r.Estimated || !r.UsageMismatch || !r.CostPartial {
		t.Fatalf("total=%d estimated=%v mismatch=%v cost_partial=%v", r.TotalTokens, r.Estimated, r.UsageMismatch, r.CostPartial)
	}
}

// H2: an extra endpoint charges the model's request_tokens; a key with
// token quotas is refused one whose model has none.
func TestAudit78ExtraEndpointCharged(t *testing.T) {
	for _, c := range []struct {
		reqTokens string
		codes     []int
	}{
		{"", []int{403}},
		{`,"request_tokens":50`, []int{200, 200, 429}},
	} {
		s, tok := a15Server(t, `{"extra_endpoints":["/generate"],"models":[{"name":"m","max_output_tokens":20`+c.reqTokens+`,"backends":[{"url":"http://gpu/v1","max_concurrent":2,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"text":"generated answer"}`)), nil
		})
		s.scraper = nil
		if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100; return nil }); err != nil {
			t.Fatal(err)
		}
		for i, want := range c.codes {
			if w := a14Request(s, tok, "/v1/generate", `{"model":"m","prompt":"hello","max_tokens":80}`); w.Code != want {
				t.Fatalf("%q call %d: %d %s", c.reqTokens, i, w.Code, w.Body.String())
			}
		}
		if c.reqTokens != "" {
			if r := s.usage.Recent(3)[1]; r.TotalTokens != 50 || !r.RequestCharged {
				t.Fatalf("%+v", r)
			}
		}
	}
}

// M2: what failed attempts were charged to a key's quotas is in its totals.
func TestAudit78UncountedInTotals(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	k := s.keys.List()[0]
	s.usage.addMemory(Record{Time: time.Now(), KeyID: k.ID, Model: "m", Endpoint: "/chat/completions", TotalTokens: 2, UncountedTokens: 100})
	var v keyView
	for _, kv := range s.keyViews() {
		if kv.ID == k.ID {
			v = kv
		}
	}
	if v.Tokens30d != 2 || v.Uncounted30d != 100 || v.TokensToday != 102 {
		t.Fatalf("%+v", v)
	}
	var a Agg
	a.addRecord(&Record{TotalTokens: 2, UncountedTokens: 100})
	var b Agg
	b.merge(&a)
	if b.UncountedTokens != 100 {
		t.Fatalf("%+v", b)
	}
}

// M4: a full settlement queue isn't waited for.
func TestAudit78SettleDoesNotWait(t *testing.T) {
	l := &ledger{ch: make(chan ledgerReq, 1), quit: make(chan struct{})}
	l.ch <- ledgerReq{}
	start := time.Now()
	if l.settle("tx", Record{}) {
		t.Fatal("queued past a full queue")
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("waited %v", d)
	}
	if l.health().SettleDeferred != 1 {
		t.Fatalf("%+v", l.health())
	}
}

// M5: a key with token quotas is held in the ledger on an unpriced model.
func TestAudit79QuotaKeysJournaled(t *testing.T) {
	orig := syncJournal
	t.Cleanup(func() { syncJournal = orig })
	var syncs atomic.Int64
	syncJournal = func(f *os.File) error { syncs.Add(1); return f.Sync() }
	s, tok := a15Server(t, `{"models":[{"name":"m","max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if syncs.Load() != 0 {
		t.Fatalf("a key without quotas was journaled (%d syncs)", syncs.Load())
	}
	if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if syncs.Load() == 0 || s.usage.Recent(1)[0].Tx == "" {
		t.Fatalf("not journaled: %d syncs", syncs.Load())
	}
	deadline := time.Now().Add(5 * time.Second)
	for s.ledger.health().Open != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d holds open", s.ledger.health().Open)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// L2: the URL policy reads no media field the estimate doesn't.
func TestAudit81MediaFieldsEstimated(t *testing.T) {
	for ep := range inferenceEndpoints {
		read := promptFields
		if f, ok := endpointPromptFields[ep]; ok {
			read = f
		}
		for _, f := range mediaFields(ep) {
			if !slices.Contains(read, f) {
				t.Errorf("%s: %s is checked for media links but not counted", ep, f)
			}
		}
	}
}

// M1: a request is checked against its arrival's day and month, the period
// it's settled into; holds are dated by arrival, and Retry-After counts from
// now.
func TestAudit82QuotaArrivalPeriod(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	k := s.keys.List()[0]
	k.DailyTokens = 10
	now := time.Now()
	y := now.Local()
	yesterday := time.Date(y.Year(), y.Month(), y.Day(), 0, 0, 0, 0, y.Location()).Add(-time.Second) // 23:59:59
	s.usage.Record(Record{Time: yesterday.UTC(), KeyID: k.ID, User: k.Name, Model: "m", Status: 200, TotalTokens: 9})
	// The audit's case: a request that arrived yesterday, with 1 left there,
	// needing 3. Checked against today it passed; against its own day, no.
	if msg, retry := s.tokenQuotaAt(&k, yesterday, now, 0, 0, 3); msg == "" || retry != time.Second {
		t.Fatalf("arrival period: %q retry %v", msg, retry)
	}
	if msg, _ := s.tokenQuotaAt(&k, now, now, 0, 0, 3); msg != "" {
		t.Fatalf("today: %q", msg)
	}
	// Dated holds: yesterday's don't count against today.
	var q quotaHolds
	if !q.reserve(k.ID, yesterday, 7, func(int64, int64) bool { return true }) {
		t.Fatal("reserve")
	}
	if day, _ := q.held(k.ID, now); day != 0 {
		t.Fatalf("yesterday's hold counted today: %d", day)
	}
	if day, month := q.held(k.ID, yesterday); day != 7 || month != 7 {
		t.Fatalf("yesterday: %d %d", day, month)
	}
	_, month := q.held(k.ID, now)
	sameMonth := yesterday.Local().Month() == now.Local().Month()
	if (month == 7) != sameMonth {
		t.Fatalf("month hold %d (same month %v)", month, sameMonth)
	}
	q.addOn(k.ID, dayOf(yesterday), -7)
	if q.get(k.ID) != 0 || len(q.m) != 0 {
		t.Fatalf("release left %v", q.m)
	}
	// Through the handler: the plan's reservation goes on the arrival day.
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","max_output_tokens":5,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a15OK(r)
	})
	s2.scraper = nil
	if _, err := s2.keys.Update(s2.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s2, tok2, "/v1/chat/completions", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if h := s2.holds.get(s2.keys.List()[0].ID); h != 0 {
		t.Fatalf("hold left %d", h)
	}
}

// M1: a turn that provably never reached the backend (a refused dial) gives
// the conversation back its size; one that may have (a connection reset
// after the write) leaves it unknown.
func TestAudit83UnsentTurnKeepsSize(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		next int // the next turn's status, quota key
	}{
		{"dial refused", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, 200},
		{"reset after write", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			var mode, calls atomic.Int64 // mode 1: fail
			s, _ := a15Server(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
				func(r *http.Request) (*http.Response, error) {
					if mode.Load() == 1 {
						return nil, c.err
					}
					i := calls.Add(1)
					return a14Response(r, "application/json", strings.NewReader(fmt.Sprintf(
						`{"id":"resp_%d","object":"response","status":"completed","conversation":{"id":"conv_u"},"output":[],"usage":{"input_tokens":50,"output_tokens":50,"total_tokens":100}}`, i))), nil
				})
			s.scraper = nil
			quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
			b := s.router.Load().exact["r"].Backends[0]
			send := func(input string) (int, string) {
				w := a14Request(s, quota, "/v1/responses", `{"model":"r","max_output_tokens":10,"conversation":"conv_u","input":"`+input+`"}`)
				return w.Code, w.Body.String()
			}
			if w := a14Request(s, quota, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"first"}`); w.Code != 200 {
				t.Fatalf("first: %d %s", w.Code, w.Body.String())
			}
			if n, ok := s.owners.sizeKnown(b.stateID(), "conv_u"); !ok || n != 100 {
				t.Fatalf("seeded size %d %v", n, ok)
			}
			mode.Store(1)
			if code, body := send("fails"); code != 502 {
				t.Fatalf("failing turn: %d %s", code, body)
			}
			mode.Store(0)
			b.cooldownUntil.Store(0)
			before := calls.Load()
			code, body := send("after")
			if code != c.next {
				t.Fatalf("next turn: %d %s", code, body)
			}
			if c.next == 400 && (!strings.Contains(body, "item_size_unknown") || calls.Load() != before) {
				t.Fatalf("ambiguous: %s, %d calls", body, calls.Load()-before)
			}
		})
	}
	if !notSent(&net.OpError{Op: "dial", Err: errors.New("x")}) || notSent(&net.OpError{Op: "read", Err: syscall.ECONNRESET}) {
		t.Fatal("notSent")
	}
}

// H1 and M1: a ledger writer stuck in a sync is a stall: priced work is
// refused before it queues (no withdrawal per request), readiness says so,
// and both clear once the writer makes progress.
func TestAudit85LedgerStall(t *testing.T) {
	oldWait, oldSync := ledgerWait, syncJournal
	ledgerWait = 100 * time.Millisecond
	t.Cleanup(func() { ledgerWait, syncJournal = oldWait, oldSync })
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	syncJournal = func(f *os.File) error {
		once.Do(func() { close(entered); <-release })
		return f.Sync()
	}
	var calls atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","pricing":{"input":1,"output":1},"max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a15OK(r)
	})
	s.scraper = nil
	var released sync.Once
	unblock := func() { released.Do(func() { close(release) }) }
	t.Cleanup(unblock) // runs before the server's own cleanup, which waits for the writer
	e := &engineState{}
	e.healthy.Store(1)
	s.router.Load().exact["m"].Backends[0].eng.Store(e)
	ready := func() int {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
		return w.Code
	}
	if c := ready(); c != 200 {
		t.Fatalf("before: /ready %d", c)
	}
	req := func() int {
		return a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`).Code
	}
	first := make(chan int, 1)
	go func() { first <- req() }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the hold never reached the journal")
	}
	if c := <-first; c != 503 {
		t.Fatalf("the held request: %d", c)
	}
	time.Sleep(2 * ledgerWait)
	if !s.ledger.failingNow() || !s.ledger.health().Stalled || s.ledger.health().StalledSecs <= 0 {
		t.Fatalf("stall not seen: %+v", s.ledger.health())
	}
	if c := ready(); c == 200 {
		t.Fatal("/ready 200 with the ledger stuck")
	}
	// Many more priced requests: refused before queueing, leaving no
	// withdrawal behind each.
	for i := range 300 {
		if c := req(); c != 503 {
			t.Fatalf("request %d during the stall: %d", i, c)
		}
	}
	s.ledger.wmu.Lock()
	tombstones, queued := len(s.ledger.withdrawn), len(s.ledger.ch)
	s.ledger.wmu.Unlock()
	if tombstones > 1 || queued > 0 {
		t.Fatalf("%d withdrawals, %d queued during the stall", tombstones, queued)
	}
	if calls.Load() != 0 {
		t.Fatalf("%d sent", calls.Load())
	}
	// Progress clears it.
	unblock()
	deadline := time.Now().Add(5 * time.Second)
	for s.ledger.failingNow() {
		if time.Now().After(deadline) {
			t.Fatalf("still failing: %+v", s.ledger.health())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c := req(); c != 200 {
		t.Fatalf("after: %d", c)
	}
	if c := ready(); c != 200 {
		t.Fatalf("after: /ready %d", c)
	}
}

// H1: a hold that never reached the queue says so, and leaves nothing to
// withdraw.
func TestAudit85HoldNotQueued(t *testing.T) {
	l := &ledger{ch: make(chan ledgerReq), quit: make(chan struct{}), withdrawn: map[string]time.Time{}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := l.hold(ctx, ledgerEntry{Tx: "tx-1"}, time.Now()); err != errHoldNotQueued {
		t.Fatalf("err %v", err)
	}
	if len(l.queued) != 0 || len(l.withdrawn) != 0 {
		t.Fatalf("queued %v withdrawn %v", l.queued, l.withdrawn)
	}
}

// H1: a request waiting out a server's 429 holds one of its
// max_queue_per_server places: more are refused at once, and a healthy model
// keeps its share of max_inflight. Leaving gives the place back.
func TestAudit86BusyWaitCounted(t *testing.T) {
	s, tok := a15Server(t, `{"max_inflight":4,"max_queue_per_server":1,"queue_seconds":30,"models":[
		{"name":"busy","backends":[{"url":"http://busy/v1","max_concurrent":2,"metrics":"off"}]},
		{"name":"ok","backends":[{"url":"http://ok/v1","max_concurrent":2,"metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	b := s.router.Load().exact["busy"].Backends[0]
	b.busyUntil.Store(time.Now().Add(5 * time.Second).UnixNano())
	p := b.pool()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan int, 1)
	go func() {
		r := httptest.NewRequestWithContext(ctx, "POST", "/v1/chat/completions", strings.NewReader(`{"model":"busy","messages":[{"role":"user","content":"hi"}]}`))
		r.Header.Set("Authorization", "Bearer "+tok)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		first <- w.Code
	}()
	deadline := time.Now().Add(5 * time.Second)
	for p.waiting.Load() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("the busy wait isn't counted: waiting %d", p.waiting.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if p.parkedN.Load() != 1 {
		t.Fatalf("parked %d", p.parkedN.Load())
	}
	start := time.Now()
	for range 3 {
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"busy","messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != 503 || !strings.Contains(w.Body.String(), "backends_busy") {
			t.Fatalf("past the queue limit: %d %s", w.Code, w.Body.String())
		}
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("refusals took %v", d)
	}
	for range 4 {
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"ok","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
			t.Fatalf("the healthy model: %d %s", w.Code, w.Body.String())
		}
	}
	cancel()
	if c := <-first; c != 499 && c != 200 {
		t.Fatalf("the cancelled waiter: %d", c)
	}
	if p.waiting.Load() != 0 || p.parkedN.Load() != 0 {
		t.Fatalf("after leaving: waiting %d parked %d", p.waiting.Load(), p.parkedN.Load())
	}
}

// H1: a pool's places: parked and queued tickets share the limit, move
// between the two without a new place, and a parked one never holds up the
// queue's order.
func TestAudit86PoolHold(t *testing.T) {
	var p pool
	if !p.hold(1, 2, true) || !p.hold(2, 2, false) {
		t.Fatal("two places")
	}
	if p.hold(3, 2, false) || p.hold(3, 2, true) {
		t.Fatal("a third place past the limit")
	}
	if p.waiting.Load() != 2 || p.parkedN.Load() != 1 {
		t.Fatalf("waiting %d parked %d", p.waiting.Load(), p.parkedN.Load())
	}
	if !p.mayTake(2) || p.mayTake(1) {
		t.Fatal("a parked ticket held up the queue, or took a slot")
	}
	if !p.hold(1, 2, false) || p.parkedN.Load() != 0 || p.waiting.Load() != 2 || !p.mayTake(2) {
		t.Fatal("unparking: to the back of the queue, in its own place")
	}
	if !p.hold(2, 2, true) || !p.mayTake(1) || p.parkedN.Load() != 1 {
		t.Fatal("parking the head lets the next one go")
	}
	p.dequeue(1)
	p.dequeue(2)
	if p.waiting.Load() != 0 || p.parkedN.Load() != 0 || len(p.queue) != 0 || len(p.parked) != 0 {
		t.Fatal("not emptied")
	}
}

// M2: each account (key, organization, project) behind one URL and model
// learns its own prompt ratio; prune keeps exact and prefix routes' ratios.
func TestAudit88CalibrationScope(t *testing.T) {
	route := &Route{Name: "m"}
	at := func(b *Backend, up string) attempt {
		return attempt{route: route, backend: &binding{Backend: b}, upstream: up}
	}
	mk := func(url, key, org, project string) *Backend {
		return &Backend{URL: url, APIKey: key, Org: org, Project: project}
	}
	base := mk("http://gpu/v1", "k1", "o1", "p1")
	a := at(base, "up")
	for name, b := range map[string]attempt{
		"key":     at(mk("http://gpu/v1", "k2", "o1", "p1"), "up"),
		"org":     at(mk("http://gpu/v1", "k1", "o2", "p1"), "up"),
		"project": at(mk("http://gpu/v1", "k1", "o1", "p2"), "up"),
		"url":     at(mk("http://gpu2/v1", "k1", "o1", "p1"), "up"),
		"model":   at(base, "up2"),
	} {
		if calKey(a) == calKey(b) {
			t.Fatalf("%s: one calibration key", name)
		}
	}
	if strings.Contains(calKey(a), "k1") {
		t.Fatal("the key is in the calibration key")
	}
	var c promptCalibration
	b := at(mk("http://gpu/v1", "k1", "o1", "p2"), "up")
	c.learn(calKey(a), 10000, 500)
	if got := c.estimate(calKey(b), 10000); got != 2500 {
		t.Fatalf("the other project's estimate: %d, want the default 2500", got)
	}
	if got := c.estimate(calKey(a), 10000); got != 500 {
		t.Fatalf("the learned estimate: %d", got)
	}
	c.learn(calKey(b), 10000, 5000)
	c.prune(map[string]bool{calKey(a): true, "m\x00" + b.backend.calScope() + "\x00": true})
	if len(c.ratio) != 2 {
		t.Fatalf("pruned: %v", c.ratio)
	}
	c.prune(map[string]bool{calKey(a): true})
	if len(c.ratio) != 1 {
		t.Fatalf("pruned: %v", c.ratio)
	}
}

// H2: a usage file that couldn't be opened is reopened by the writer on
// its own once storage works again: readiness for priced models doesn't
// wait for a record only traffic would bring.
func TestAudit94UsageRecoversWithoutTraffic(t *testing.T) {
	var broken atomic.Bool
	oldOpen, oldRetry, oldWindow := openUsageFile, usageRetry, usageLossWindow
	openUsageFile = func(p string) (io.WriteCloser, error) {
		if broken.Load() {
			return nil, errors.New("disk full")
		}
		return oldOpen(p)
	}
	usageRetry, usageLossWindow = 30*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { openUsageFile, usageRetry, usageLossWindow = oldOpen, oldRetry, oldWindow })
	dir := t.TempDir()
	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	broken.Store(true)
	u.Record(Record{ID: "lost", Time: time.Now()})
	u.flush(t.Context())
	if !u.losing() {
		t.Fatal("a failed usage file isn't reported")
	}
	broken.Store(false)
	deadline := time.Now().Add(3 * time.Second)
	for u.losing() {
		if time.Now().After(deadline) {
			t.Fatal("storage works again, but the usage file stays down until a record comes")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(filepath.Join(dir, "usage-"+time.Now().Format("2006-01")+".jsonl")); err != nil {
		t.Fatalf("not reopened: %v", err)
	}
}

// H1: the key and backend are checked again before each tokenizer POST: a
// key revoked, or its model taken away, while the count waits for its gate
// has nothing sent; one revoked between llama.cpp's template and count
// calls has no count sent.
func TestAudit98TokenizeFencedPerPost(t *testing.T) {
	for _, change := range []string{"revoke", "model removed"} {
		t.Run(change, func(t *testing.T) {
			var counted atomic.Int64
			s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]},{"name":"other","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/tokenize" {
					counted.Add(1)
					return a14Response(r, "application/json", strings.NewReader(`{"count":3}`)), nil
				}
				return a15OK(r)
			})
			s.scraper = nil
			gate := s.tokenizeGate(originOf("http://gpu/v1"))
			for range maxTokenizeAt {
				gate <- struct{}{} // both counts taken: the request waits
			}
			done := make(chan int)
			go func() { done <- a14Request(s, tok, "/v1/chat/completions", a97Chat).Code }()
			time.Sleep(200 * time.Millisecond)
			id := s.keys.List()[0].ID
			if change == "revoke" {
				s.keys.Revoke(id)
			} else if _, err := s.keys.Update(id, func(k *Key) error { k.Models = []string{"other"}; return nil }); err != nil {
				t.Fatal(err)
			}
			<-gate
			<-gate
			code := <-done
			if counted.Load() != 0 {
				t.Fatalf("the prompt was sent to the tokenizer after the key changed (answer %d)", code)
			}
			if code == 200 {
				t.Fatal("the request was answered")
			}
		})
	}
	var counted atomic.Int64
	var s *Server
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"llamacpp"}]}]}`, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/apply-template":
			s.keys.Revoke(s.keys.List()[0].ID)
			return a14Response(r, "application/json", strings.NewReader(`{"prompt":"<|user|>hi"}`)), nil
		case "/tokenize":
			counted.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"tokens":[1]}`)), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", a97Chat); w.Code != 401 || counted.Load() != 0 {
		t.Fatalf("revoked between llama.cpp's calls: %d, %d counts sent", w.Code, counted.Load())
	}
}

// H1: a key's name is at most maxKeyName bytes (made, renamed or loaded),
// and a hold too large to be read back is refused rather than acknowledged.
func TestAudit99BoundedHolds(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	long := strings.Repeat("n", maxKeyName+1)
	if _, _, err := s.keys.Add(long, nil, 0); err == nil {
		t.Fatal("a key named over the limit was made")
	}
	if _, _, err := s.keys.Add(strings.Repeat("n", maxKeyName), nil, 0); err != nil {
		t.Fatalf("a key named at the limit: %v", err)
	}
	if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.Name = long; return nil }); err == nil {
		t.Fatal("a key was renamed over the limit")
	}
	hash := strings.Repeat("ab", 32)
	if err := validateKeys([]*Key{{ID: "k1", Name: long, Hash: hash}}); err == nil {
		t.Fatal("a keys file with a name over the limit loaded")
	}
	ctx := context.Background()
	err := s.ledger.hold(ctx, ledgerEntry{Tx: "tx-big", KeyID: "k1", User: "u", Model: strings.Repeat("m", maxLedgerLine), Tokens: 10, Time: time.Now()}, time.Now().Add(5*time.Second))
	if err != errHoldTooLarge {
		t.Fatalf("a hold over maxLedgerLine: %v", err)
	}
	if data, _ := os.ReadFile(s.ledger.path); strings.Contains(string(data), "tx-big") {
		t.Fatal("the oversized hold was journaled")
	}
	if err := s.ledger.hold(ctx, ledgerEntry{Tx: "tx-ok", KeyID: "k1", User: "u", Model: "m", Tokens: 10, Time: time.Now()}, time.Now().Add(5*time.Second)); err != nil {
		t.Fatalf("an ordinary hold: %v", err)
	}
}

// M2: comments don't hold off the down watch: a stream from a server that
// went down, sending only keep-alives, ends soon after it does.
func TestAudit99CommentsDontHoldOffDownWatch(t *testing.T) {
	fastDownWatch(t)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			http.NotFound(w, r)
			return
		case "/v1/models":
			w.Write([]byte(`{"object":"list","data":[]}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n")
		w.(http.Flusher).Flush()
		tk := time.NewTicker(20 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tk.C:
				fmt.Fprint(w, ": keep-alive\n\n")
				w.(http.Flusher).Flush()
			}
		}
	}))
	t.Cleanup(up.Close)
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
	resp, err := (&http.Client{Timeout: 4 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var sawErr bool
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		sawErr = sawErr || strings.Contains(sc.Text(), `"code":"upstream_down"`)
	}
	resp.Body.Close()
	if d := time.Since(t0); d > 2*time.Second || !sawErr {
		t.Fatalf("a keep-alive-only stream from a down server ran %s (upstream_down sent: %v)", d, sawErr)
	}
}

// M2: a hold says whether its work is priced, and a recovered charge for
// priced (or unmarked, older) work has an unknown cost.
func TestAudit103RecoveredCostPartial(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")
	var lines []byte
	for _, e := range []ledgerEntry{
		{Op: "hold", Tx: "tx-priced", KeyID: "k", Tokens: 10, Time: time.Now(), Cost: "priced"},
		{Op: "hold", Tx: "tx-free", KeyID: "k", Tokens: 10, Time: time.Now(), Cost: "free"},
		{Op: "hold", Tx: "tx-old", KeyID: "k", Tokens: 10, Time: time.Now()},
	} {
		line, _ := json.Marshal(e)
		lines = append(append(lines, line...), '\n')
	}
	os.WriteFile(path, lines, 0o600)
	u, err := openUsage(filepath.Join(dir, "usage"))
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	l := &ledger{path: path, u: u, open: map[string]ledgerEntry{}, withdrawn: map[string]time.Time{}, unapplied: map[string]Record{}}
	if err := l.recover(); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"tx-priced": true, "tx-free": false, "tx-old": true}
	for _, r := range u.Recent(10) {
		if p, ok := want[r.Tx]; ok {
			if r.CostPartial != p || !r.ChargedHold {
				t.Fatalf("%s: cost_partial %v (want %v), charged_hold %v", r.Tx, r.CostPartial, p, r.ChargedHold)
			}
			delete(want, r.Tx)
		}
	}
	if len(want) != 0 {
		t.Fatalf("not recovered: %v", want)
	}
	// A priced request's hold says so on disk, before it is sent.
	var journaled atomic.Value
	s := a55Server(t, t.TempDir(), func(r *http.Request) (*http.Response, error) { return a15OK(r) })
	defer closeStores(s)
	s.client = &http.Client{Transport: a14Transport(func(r *http.Request) (*http.Response, error) {
		data, _ := os.ReadFile(s.ledger.path)
		journaled.Store(string(data))
		return a15OK(r)
	})}
	tok, _, _ := s.keys.AddWith(Key{Name: "k"})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"cloud","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("priced request: %d %s", w.Code, w.Body.String())
	}
	if j, _ := journaled.Load().(string); !strings.Contains(j, `"cost":"priced"`) {
		t.Fatalf("hold journaled as %q", j)
	}
}

// M3: totals count the requests whose cost is a lower bound, through merges
// and month summaries; a summary from before that count is replayed.
func TestAudit103AggregateCostPartial(t *testing.T) {
	var a, b Agg
	a.addRecord(&Record{Status: 200, Cost: 1, CostPartial: true})
	a.addRecord(&Record{Status: 200, Cost: 2})
	b.addRecord(&Record{Status: 200, Cost: 3, CostPartial: true})
	a.merge(&b)
	if a.CostPartial != 2 || a.Cost != 6 {
		t.Fatalf("cost %v, partial %d", a.Cost, a.CostPartial)
	}
	if data, _ := json.Marshal(a); !strings.Contains(string(data), `"cost_partial":2`) {
		t.Fatalf("not in the API's rows: %s", data)
	}
	dir := t.TempDir()
	usageFile := filepath.Join(dir, "usage-2026-01.jsonl")
	os.WriteFile(usageFile, []byte("{}\n"), 0o600)
	st, _ := os.Stat(usageFile)
	u := &Usage{days: map[aggKey]*Agg{{"2026-01-02", "u", "m", ""}: &a}, lastUsed: map[string]time.Time{}, keyDays: map[string]map[string]int64{}}
	sum := u.toSum(st)
	writeMonthSum(usageFile, sum)
	got, ok := readMonthSum(usageFile, st)
	if !ok || len(got.Days) != 1 || got.Days[0].Agg.CostPartial != 2 {
		t.Fatalf("summary round trip: ok %v %+v", ok, got)
	}
	sum.Version = 1 // written before cost_partial was summarized
	writeMonthSum(usageFile, sum)
	if _, ok := readMonthSum(usageFile, st); ok {
		t.Fatal("an older summary was used: its months would lose cost_partial")
	}
}

// M1: usage rows the start couldn't read are reported (status, metric,
// Advisor), not only logged: their usage is in no total or quota.
func TestAudit104ReplaySkippedReported(t *testing.T) {
	month := "usage-" + time.Now().UTC().Format("2006-01") + ".jsonl"
	open := func(rows string) *Usage {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, month), []byte(rows), 0o600); err != nil {
			t.Fatal(err)
		}
		u, err := openUsage(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { u.Close() })
		return u
	}
	good := `{"ts":"` + time.Now().UTC().Format(time.RFC3339) + `","key":"k","model":"m","status":200,"total_tokens":90}` + "\n"
	if h := open(good).health(); len(h.ReplaySkipped) != 0 {
		t.Fatalf("a clean file reported skipped rows: %v", h.ReplaySkipped)
	}
	u := open(good + "\x00{damaged\n")
	h := u.health()
	if h.ReplaySkipped[month] != 1 {
		t.Fatalf("skipped rows: %v", h.ReplaySkipped)
	}
	if ins := ruleReplaySkipped(adviceInput{ops: opsFacts{Storage: h}}); ins == nil || !strings.Contains(ins.Detail, month) {
		t.Fatalf("advisor: %+v", ins)
	}
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	s.usage.replaySkipped = map[string]int64{month: 1}
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "\nllmodelrouter_usage_replay_skipped 1\n") {
		t.Fatalf("metric: %q", grepLines(w.Body.String(), "replay_skipped"))
	}
}

// M1: a hold whose record took the ordinary writer (settle couldn't queue)
// is closed at the next ledger write, whatever the journal's size; and
// retention keeps the month of the oldest open hold.
func TestAudit107SyncedHoldClosedAndKept(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	ctx := context.Background()
	if err := s.ledger.hold(ctx, ledgerEntry{Tx: "tx-fallback", KeyID: "k", Tokens: 100, Time: time.Now()}, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	s.usage.noteSynced("tx-fallback") // its record went the usual way, and is on disk
	// Any later write runs the writer's compaction step.
	if err := s.ledger.hold(ctx, ledgerEntry{Tx: "tx-other", KeyID: "k", Tokens: 5, Time: time.Now()}, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if h := s.ledger.health(); h.Open != 1 {
		t.Fatalf("open holds %d, want 1 (the synced one closed)", h.Open)
	}
	if open, _, _ := readLedger(s.ledger.path); open["tx-fallback"].Tx != "" || open["tx-other"].Tx == "" {
		t.Fatalf("journal open holds: %v", open)
	}

	dir := t.TempDir()
	u := &Usage{dir: dir}
	old := time.Now().UTC().AddDate(0, -5, 0)
	f := filepath.Join(dir, "usage-"+old.Format("2006-01")+".jsonl")
	if err := os.WriteFile(f, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if n, _ := u.pruneFiles(2, time.Now(), old); n != 0 {
		t.Fatal("retention deleted the month an open hold's recovery reads")
	}
	if n, _ := u.pruneFiles(2, time.Now(), time.Time{}); n != 1 {
		t.Fatal("without an open hold, the old month should go")
	}
}

// M2: rows a month's replay couldn't read stay reported when the month is
// read from its summary at a later start.
func TestAudit107SkippedRowsSurviveSummary(t *testing.T) {
	dir := t.TempDir()
	month := time.Now().UTC().AddDate(0, -3, 0)
	name := "usage-" + month.Format("2006-01") + ".jsonl"
	row := `{"ts":"` + month.Format(time.RFC3339) + `","key":"k","model":"m","status":200,"total_tokens":10}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, name), []byte(row+"\x00{damaged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		u, err := openUsage(dir)
		if err != nil {
			t.Fatal(err)
		}
		got := u.health().ReplaySkipped[name]
		u.Close()
		if got != 1 {
			t.Fatalf("start %d: replay_skipped %v, want 1", i, u.health().ReplaySkipped)
		}
	}
	if _, err := os.Stat(sumPath(filepath.Join(dir, name))); err != nil {
		t.Fatal("no summary was written: the second start didn't read one")
	}
}

// H1: llama.cpp's n_predict is the output cap the router counts, and isn't
// sent on: it can't lift the cap the router reserved and checked.
func TestAudit108NPredictCounted(t *testing.T) {
	var sent atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"d","defaults":{"n_predict":20},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a108Sent(&sent))
	s.scraper = nil
	ask := func(model, extra string) (int, map[string]json.RawMessage) {
		sent.Store(map[string]json.RawMessage(nil))
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"`+model+`",`+extra+`"messages":[{"role":"user","content":"hi"}]}`)
		return w.Code, sent.Load().(map[string]json.RawMessage)
	}
	for _, c := range []struct {
		model, extra, wantCap string
	}{
		{"m", `"max_tokens":1,"n_predict":-1,`, "1"},
		{"m", `"n_predict":50,`, "50"},
		{"m", `"n_predict":5000,`, "100"}, // the ceiling still lowers it
		{"d", ``, "20"},                   // a route default in llama.cpp's spelling
	} {
		code, m := ask(c.model, c.extra)
		if code != 200 || m == nil {
			t.Fatalf("%s %s: %d", c.model, c.extra, code)
		}
		if _, ok := m["n_predict"]; ok {
			t.Fatalf("%s %s: n_predict was sent on: %s", c.model, c.extra, m["n_predict"])
		}
		capRaw := m["max_tokens"]
		if capRaw == nil {
			capRaw = m["max_completion_tokens"]
		}
		if string(capRaw) != c.wantCap {
			t.Fatalf("%s %s: cap sent %s, want %s", c.model, c.extra, capRaw, c.wantCap)
		}
		if r := s.usage.Recent(1)[0]; r.MaxTokens != mustInt(c.wantCap) {
			t.Fatalf("%s %s: recorded max_tokens %d, want %s", c.model, c.extra, r.MaxTokens, c.wantCap)
		}
	}
	if code, m := ask("m", `"max_tokens":1,"n_predict":50,`); code != 400 || m != nil {
		t.Fatalf("disagreeing caps: %d (sent %v)", code, m)
	}
	if err := validateParams("x", "defaults", map[string]json.RawMessage{"n_predict": json.RawMessage(`10`), "max_tokens": json.RawMessage(`20`)}); err == nil {
		t.Fatal("a config setting n_predict and max_tokens apart was accepted")
	}
}

// H2: llama.cpp's n_cmpl is the number of sequences the router counts (slots
// held, quota holds), and isn't sent on.
func TestAudit108NCmplCounted(t *testing.T) {
	var sent atomic.Value
	release := make(chan struct{})
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":8}]}]}`, func(r *http.Request) (*http.Response, error) {
		data, _ := io.ReadAll(r.Body)
		var m map[string]json.RawMessage
		json.Unmarshal(data, &m)
		sent.Store(m)
		<-release
		return a15OK(r)
	})
	s.scraper = nil
	done := make(chan int, 1)
	go func() {
		done <- a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n_cmpl":4,"messages":[{"role":"user","content":"hi"}]}`).Code
	}()
	pool := s.router.Load().exact["m"].Backends[0].pool()
	waitFor(t, func() bool { return sent.Load() != nil })
	if n := pool.inflight.Load(); n != 4 {
		t.Fatalf("slots held %d, want 4 (n_cmpl 4)", n)
	}
	m := sent.Load().(map[string]json.RawMessage)
	if _, ok := m["n_cmpl"]; ok || string(m["n"]) != "4" {
		t.Fatalf("sent n=%s n_cmpl=%s", m["n"], m["n_cmpl"])
	}
	close(release)
	<-done
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n":1,"n_cmpl":16,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 || !strings.Contains(w.Body.String(), "conflicting_parameters") {
		t.Fatalf("disagreeing counts: %d %s", w.Code, w.Body.String())
	}
}

func mustInt(s string) int64 {
	var n int64
	json.Unmarshal([]byte(s), &n)
	return n
}

// H1: best_of on chat is counted like on legacy completions: every
// candidate holds a slot, and it is validated.
func TestAudit109ChatBestOfCounted(t *testing.T) {
	var sent atomic.Value
	release := make(chan struct{})
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":8}]}]}`, func(r *http.Request) (*http.Response, error) {
		data, _ := io.ReadAll(r.Body)
		var m map[string]json.RawMessage
		json.Unmarshal(data, &m)
		sent.Store(m)
		<-release
		return a15OK(r)
	})
	s.scraper = nil
	done := make(chan int, 1)
	go func() {
		done <- a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n":1,"best_of":4,"messages":[{"role":"user","content":"hi"}]}`).Code
	}()
	waitFor(t, func() bool { return sent.Load() != nil })
	if n := s.router.Load().exact["m"].Backends[0].pool().inflight.Load(); n != 4 {
		t.Fatalf("slots held %d, want 4 (best_of 4)", n)
	}
	if m := sent.Load().(map[string]json.RawMessage); string(m["best_of"]) != "4" {
		t.Fatalf("best_of sent %s", m["best_of"])
	}
	close(release)
	if code := <-done; code != 200 {
		t.Fatalf("best_of 4: %d", code)
	}
	for _, extra := range []string{`"best_of":0`, `"n":3,"best_of":2`, `"best_of":1.5`} {
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m",`+extra+`,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 {
			t.Fatalf("%s: %d", extra, w.Code)
		}
	}
}

// min_tokens (vLLM) is a floor on output: refused above the cap the request
// is sent with, and counted by the context check when uncapped.
func TestAudit110MinTokensCounted(t *testing.T) {
	var calls atomic.Int64
	s, tok := a15Server(t, `{"models":[
		{"name":"m","max_output_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"w","backends":[{"url":"http://gpu2/v1","metrics":"off","context_tokens":12}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a15OK(r)
	})
	s.scraper = nil
	for _, c := range []struct {
		model, extra string
		want         int
	}{
		{"m", `"max_tokens":10,"min_tokens":50,`, 400}, // above the client's cap
		{"m", `"min_tokens":30,`, 400},                 // above the ceiling (the cap it's sent with)
		{"m", `"max_tokens":10,"min_tokens":5,`, 200},
	} {
		before := calls.Load()
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"`+c.model+`",`+c.extra+`"messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != c.want || (c.want == 400 && calls.Load() != before) {
			t.Fatalf("%s %s: %d (%d sent)", c.model, c.extra, w.Code, calls.Load()-before)
		}
	}
	// A 9-token prompt (token IDs) in a 12-token window: 1 token of output
	// fits, min_tokens 5 doesn't.
	prompt := `[1,2,3,4,5,6,7,8,9]`
	if w := a14Request(s, tok, "/v1/completions", `{"model":"w","prompt":`+prompt+`}`); w.Code == 400 {
		t.Fatalf("uncapped, room for 1: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/completions", `{"model":"w","prompt":`+prompt+`,"min_tokens":5}`); w.Code != 400 || !strings.Contains(w.Body.String(), "context_length_exceeded") {
		t.Fatalf("uncapped with min_tokens past the window: %d %s", w.Code, w.Body.String())
	}
}

// The Record's request facts describe what the serving model was asked: a
// model's defaults and overrides count.
func TestAudit113RecordFactsAsSent(t *testing.T) {
	msgs := `"messages":[{"role":"user","content":"hi"}]`
	tools := `[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}]`
	for _, c := range []struct {
		name, params, body string
		tools, required    bool
		greedy             bool
	}{
		{"override temperature 0", `"overrides":{"temperature":0}`, `{"model":"m","temperature":0.7,` + msgs + `}`, false, false, true},
		{"override temperature 0.7", `"overrides":{"temperature":0.7}`, `{"model":"m","temperature":0,` + msgs + `}`, false, false, false},
		{"default tools", `"defaults":{"tools":` + tools + `}`, `{"model":"m",` + msgs + `}`, true, false, false},
		{"override tool_choice", `"defaults":{"tools":` + tools + `},"overrides":{"tool_choice":"required"}`, `{"model":"m",` + msgs + `}`, true, true, false},
		{"client's own", ``, `{"model":"m","temperature":0,"tools":` + tools + `,"tool_choice":"required",` + msgs + `}`, true, true, true},
	} {
		params := c.params
		if params != "" {
			params += ","
		}
		s, tok := a15Server(t, `{"models":[{"name":"m",`+params+`"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", c.body); w.Code != 200 {
			t.Fatalf("%s: %d %s", c.name, w.Code, w.Body.String())
		}
		rec := s.usage.Recent(1)[0]
		if rec.Tools != c.tools || rec.ToolRequired != c.required || rec.Greedy != c.greedy || rec.ReqHash == "" {
			t.Errorf("%s: tools %v required %v greedy %v hash %q, want %v %v %v", c.name, rec.Tools, rec.ToolRequired, rec.Greedy, rec.ReqHash, c.tools, c.required, c.greedy)
		}
	}
}

// H1: a panic while serving still records the request, as a failure of
// unknown usage once sent (its hold charged), and goes on to net/http.
func TestAudit115PanicRecorded(t *testing.T) {
	s, tok := a15Server(t, a115Cfg, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "text/event-stream", nil)
		resp.Body = a115PanicBody{}
		return resp, nil
	})
	s.scraper = nil
	a115Quota(t, s, tok)
	var p any
	func() {
		defer func() { p = recover() }()
		a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	}()
	if p != "a115: boom" {
		t.Fatalf("panic %v didn't go on", p)
	}
	r := s.usage.Recent(1)[0]
	if r.Status != 500 || r.Fail != failRouter || !r.TokensUnknown || !r.ChargedHold {
		t.Fatalf("record %+v", r)
	}
}

// a115PanicBody panics when the relay reads it.
type a115PanicBody struct{}

func (a115PanicBody) Read([]byte) (int, error) { panic("a115: boom") }

func (a115PanicBody) Close() error { return nil }

// M1: each attempt that may have run is charged its hold once. A terminal
// redirect or invalid status was charged twice (as the answer's unknown usage
// and again as an uncounted attempt); a relayed 502 is the control.
func TestAudit117OneHoldPerAttempt(t *testing.T) {
	control, hold, _ := a117Charge(t, 502) // one relayed gateway error: one hold
	if hold <= 0 || control.Uncounted != 0 {
		t.Fatalf("control: %+v (charged %d)", control, hold)
	}
	for _, c := range []struct {
		statuses []int // one attempt each; the last one ends the request
		holds    int64
	}{
		{[]int{302}, 1}, {[]int{700}, 1}, {[]int{0}, 1},
		{[]int{502, 502}, 2}, {[]int{502, 302}, 2}, {[]int{502, 700}, 2}, {[]int{502, 0}, 2},
	} {
		rec, charged, day := a117Charge(t, c.statuses...)
		if charged != c.holds*hold || day != charged {
			t.Errorf("%v: charged %d (key day %d), want %d holds of %d; total %d uncounted %d (%d attempts may have run)",
				c.statuses, charged, day, c.holds, hold, rec.TotalTokens, rec.UncountedTokens, rec.Uncounted)
		}
	}
}

const a117Cfg = `{"require_limits":true,"media_urls":"public","max_attempts":%d,"max_generation_seconds":60,"max_request_seconds":90,"models":[{"name":"m","max_output_tokens":16,"backends":[{"url":"http://one/v1","metrics":"off","max_concurrent":4},{"url":"http://two/v1","metrics":"off","max_concurrent":4}]}]}`

// a117Charge sends one chat request whose attempts answer the given
// statuses in order (one deployment each) and returns what the key was
// charged: the record's total plus uncounted tokens, and the key's day total.
func a117Charge(t *testing.T, statuses ...int) (rec Record, charged, keyDay int64) {
	t.Helper()
	n := 0
	s, tok := a15Server(t, fmt.Sprintf(a117Cfg, len(statuses)), func(r *http.Request) (*http.Response, error) {
		code := statuses[min(n, len(statuses)-1)]
		n++
		resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"down","type":"server_error"}}`))
		resp.StatusCode = code
		return resp, nil
	})
	s.scraper = nil
	defer closeStores(s)
	a115Quota(t, s, tok)
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hello there"}]}`)
	if w.Code < 400 {
		t.Fatalf("%v: %d %s", statuses, w.Code, w.Body)
	}
	if n != len(statuses) {
		t.Fatalf("%v: %d attempts sent", statuses, n)
	}
	rec = s.usage.Recent(1)[0]
	day, _ := s.usage.KeyTokens(s.keys.Lookup(tok).ID, time.Now())
	return rec, rec.TotalTokens + rec.UncountedTokens, day
}

// L2: every branch marks an attempt that may have run the same way
// (possiblyRan): a connection lost after sending, then a terminal redirect,
// is charged two holds, and a lost connection then a good answer one hold
// beside the answer's usage.
func TestAudit118SettlementWiring(t *testing.T) {
	charge := func(second func(r *http.Request) (*http.Response, error)) (Record, int64) {
		n := 0
		s, tok := a15Server(t, fmt.Sprintf(a117Cfg, 2), func(r *http.Request) (*http.Response, error) {
			n++
			if n == 1 {
				return nil, errors.New("connection reset by peer") // sent: may have run
			}
			return second(r)
		})
		s.scraper = nil
		defer closeStores(s)
		a115Quota(t, s, tok)
		a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hello there"}]}`)
		rec := s.usage.Recent(1)[0]
		day, _ := s.usage.KeyTokens(s.keys.Lookup(tok).ID, time.Now())
		return rec, day
	}
	_, hold, _ := a117Charge(t, 502) // one hold, for scale
	rec, day := charge(func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "application/json", strings.NewReader(`{}`))
		resp.StatusCode = 302
		return resp, nil
	})
	if day != 2*hold || rec.Uncounted != 2 {
		t.Fatalf("lost then redirect: charged %d, want %d (%+v)", day, 2*hold, rec)
	}
	rec, day = charge(a15OK)
	if day != rec.PromptTokens+rec.CompletionTokens+hold || rec.Uncounted != 1 || rec.ChargedHold {
		t.Fatalf("lost then answered: charged %d, want usage + %d (%+v)", day, hold, rec)
	}
}

// M1: a token quota changed while a request waits applies when it is sent:
// lowered below it, 429; raised, served. One added to a key that had none
// sends nothing (audit122: 429 quota_changed, to be sent again
// and admitted in full). An unchanged key isn't affected.
func TestAudit121QuotaAtDispatch(t *testing.T) {
	const cfg = `{"models":[{"name":"m","max_output_tokens":16,"backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":1}]}]}`
	for _, c := range []struct {
		name          string
		before, after int64 // the daily quota at admission, and set while the request waits
		code          int
		why           string // the error code, when refused
	}{
		{"quota added, exceeded", 0, 1, 429, "quota_changed"},
		{"quota added, room", 0, 100000, 429, "quota_changed"},
		{"quota lowered", 100000, 1, 429, "quota_exceeded"},
		{"quota raised", 100000, 200000, 200, ""},
		{"unchanged", 0, 0, 200, ""},
	} {
		release, entered := make(chan struct{}), make(chan struct{}, 4)
		var n atomic.Int32
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			entered <- struct{}{}
			if n.Add(1) == 1 {
				<-release
			}
			return a15OK(r)
		})
		s.scraper = nil
		setQuota := func(q int64) {
			k := s.keys.Lookup(tok)
			if _, err := s.keys.Update(k.ID, func(k *Key) error { k.DailyTokens = q; return nil }); err != nil {
				t.Fatal(err)
			}
		}
		if c.before > 0 {
			setQuota(c.before)
		}
		req := `{"model":"m","messages":[{"role":"user","content":"hello"}]}`
		first := make(chan struct{})
		go func() { a14Request(s, tok, "/v1/chat/completions", req); close(first) }()
		<-entered
		second := make(chan *httptest.ResponseRecorder)
		go func() { second <- a14Request(s, tok, "/v1/chat/completions", req) }()
		time.Sleep(200 * time.Millisecond) // queued behind the first
		if c.after != c.before {
			setQuota(c.after)
		}
		close(release)
		<-first
		w := <-second
		if w.Code != c.code || (c.why != "" && !strings.Contains(w.Body.String(), c.why)) {
			t.Errorf("%s: %d: %s", c.name, w.Code, w.Body)
		}
		if c.code != 200 && n.Load() != 1 {
			t.Errorf("%s: the refused request reached the backend", c.name)
		}
		closeStores(s)
	}
}

// H1: a token quota added to a key while its request waits sends nothing:
// 429 quota_changed, and the resend is admitted in full (an uncapped answer,
// an unmetered image, a costlier fallback are refused as for any fresh
// request). An earlier build held the current attempt's count and sent them.
func TestAudit122QuotaAddedWhileWaiting(t *testing.T) {
	const limits = `"require_limits":true,"max_generation_seconds":10,"max_request_seconds":20,"media_urls":"none",`
	for _, c := range []struct {
		name, cfg, path, body, answer string
		fresh                         int
	}{
		{"uncapped chat",
			`{` + limits + `"models":[{"name":"m","backends":[{"url":"http://a/v1","max_concurrent":1,"metrics":"off"}]}]}`,
			"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hello"}]}`,
			`{"id":"c1","object":"chat.completion","model":"m","created":1,"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
			400},
		{"unmetered image",
			`{` + limits + `"models":[{"name":"m","backends":[{"url":"http://a/v1","max_concurrent":1,"metrics":"off"}]}]}`,
			"/v1/images/generations", `{"model":"m","prompt":"hello"}`,
			`{"created":1,"data":[{"url":"https://cdn.example/image.png"}]}`,
			403},
		{"costlier fallback",
			`{` + limits + `"models":[{"name":"m","max_output_tokens":8,"fallbacks":["n"],"backends":[{"url":"http://a/v1","max_concurrent":1,"metrics":"off"}]},{"name":"n","max_output_tokens":2000,"backends":[{"url":"http://b/v1","max_concurrent":1,"metrics":"off"}]}]}`,
			"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			`{"error":{"message":"loading"}}`,
			400},
	} {
		var calls atomic.Int32
		s, tok := a15Server(t, c.cfg, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			resp := a14Response(r, "application/json", strings.NewReader(c.answer))
			if strings.Contains(c.answer, `"error"`) {
				resp.StatusCode = 503
			}
			return resp, nil
		})
		s.scraper = nil
		var held []*binding
		for _, r := range s.router.Load().routes {
			b := r.Backends[0]
			if !b.tryAcquire() {
				t.Fatal("occupy")
			}
			held = append(held, b)
		}
		primary := s.router.Load().exact["m"].Backends[0]
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- a14Request(s, tok, c.path, c.body) }()
		for until := time.Now().Add(3 * time.Second); primary.pool().waiting.Load() == 0 && time.Now().Before(until); {
			time.Sleep(time.Millisecond)
		}
		if primary.pool().waiting.Load() == 0 {
			t.Fatalf("%s: never queued", c.name)
		}
		k := s.keys.Lookup(tok)
		if _, err := s.keys.Update(k.ID, func(k *Key) error { k.DailyTokens = 1000; return nil }); err != nil {
			t.Fatal(err)
		}
		for _, b := range held {
			b.release()
		}
		w := <-done
		if w.Code != 429 || !strings.Contains(w.Body.String(), "quota_changed") || w.Header().Get("Retry-After") != "1" || calls.Load() != 0 {
			t.Errorf("%s: queued request %d (Retry-After %q), %d upstream call(s): %s", c.name, w.Code, w.Header().Get("Retry-After"), calls.Load(), w.Body)
		}
		if fresh := a14Request(s, tok, c.path, c.body); fresh.Code != c.fresh || calls.Load() != 0 {
			t.Errorf("%s: resend %d, want %d (%d upstream call(s)): %s", c.name, fresh.Code, c.fresh, calls.Load(), fresh.Body)
		}
		closeStores(s)
	}
}

// M2: while a finished request is settled, quota admission sees either its
// hold or its record, never both (120 of 100 for a moment, a false
// quota_exceeded).
func TestAudit124SettleIsAtomic(t *testing.T) {
	s, tok := a15Server(t, `{`+a123Limits+`"models":[{"name":"m","max_output_tokens":1,"backends":[{"url":"http://one/v1","max_concurrent":4}]}]}`, a15OK)
	defer closeStores(s)
	k := s.keys.Lookup(tok)
	k.DailyTokens = 100
	s.holds.addOn(k.ID, dayOf(time.Now()), 60)
	c := s.newCall(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/chat/completions", nil), k, s.router.Load(), false)
	c.route = c.rt.exact["m"]
	c.quotaHeld = 60
	c.rec = Record{Time: c.start, KeyID: k.ID, Model: "m", Status: 200, TotalTokens: 60}
	// The disk queue is held, so finish stops at its disk step with the
	// record counted in memory.
	s.usage.chMu.Lock()
	done := make(chan struct{})
	go func() { defer close(done); c.finish() }()
	for by := time.Now().Add(2 * time.Second); ; runtime.Gosched() {
		if n, _ := s.usage.KeyTokens(k.ID, c.start); n == 60 {
			break
		}
		if time.Now().After(by) {
			s.usage.chMu.Unlock()
			t.Fatal("finish never counted the record")
		}
	}
	during, _, _ := s.overQuota(k, time.Now())
	s.usage.chMu.Unlock()
	<-done
	after, _, _ := s.overQuota(k, time.Now())
	if during != "" || after != "" {
		t.Fatalf("60 used of 100 refused: during settlement %q, after %q", during, after)
	}
}

// USAGE-002: an acknowledgement that couldn't be saved leaves the fence up;
// one that could lifts it, and a restart reads it so.
func TestA128AckWriteFailureKeepsFence(t *testing.T) {
	dir := t.TempDir()
	s, token := a128Server(t, dir)
	s.integrity.check(nil, 1, time.Now())
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 503 {
		t.Fatalf("before: %d", w.Code)
	}
	path := filepath.Join(dir, "accounting.json")
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil { // can't be replaced
		t.Fatal(err)
	}
	if w := a14Request(s, adminKey, "/admin/accounting/ack", "{}"); w.Code != 500 {
		t.Fatalf("failed ack: %d", w.Code)
	}
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 503 || !s.integrity.unsound() {
		t.Fatalf("after a failed ack: paid=%d degraded=%t", w.Code, s.integrity.unsound())
	}
	if v := s.integrity.view(); !v.Degraded || len(v.Reasons) == 0 {
		t.Fatalf("the finding's explanation went: %+v", v)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, adminKey, "/admin/accounting/ack", "{}"); w.Code != 200 {
		t.Fatalf("ack: %d %s", w.Code, w.Body)
	}
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 200 {
		t.Fatalf("after the ack: %d", w.Code)
	}
	if openIntegrity(path).unsound() {
		t.Fatal("a restart would read the finding as unacknowledged")
	}
}

// USAGE-001: a recovery the writer retries (the journal unreadable at the
// start) that finds unreadable lines raises the fence, and keeps it on disk.
func TestA128DelayedRecoveryFences(t *testing.T) {
	a128FastLedgerRetry(t)
	dir := t.TempDir()
	journal := filepath.Join(dir, "ledger.jsonl")
	if err := os.Mkdir(journal, 0o700); err != nil { // unreadable as a journal
		t.Fatal(err)
	}
	s, token := a128Server(t, dir)
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 503 {
		t.Fatalf("while failing: %d", w.Code)
	}
	if err := os.Remove(journal); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(journal, []byte("unreadable fixture row\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	a128WaitLedger(t, s)
	if n := s.ledger.corrupt.Load(); n != 1 {
		t.Fatalf("corrupt lines: %d", n)
	}
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 503 || !s.integrity.unsound() {
		t.Fatalf("after recovery: paid=%d degraded=%t", w.Code, s.integrity.unsound())
	}
	if !openIntegrity(filepath.Join(dir, "accounting.json")).unsound() {
		t.Fatal("a restart would lose the finding")
	}
	if w := a14Request(s, adminKey, "/admin/accounting/ack", "{}"); w.Code != 200 {
		t.Fatalf("ack: %d", w.Code)
	}
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 200 {
		t.Fatalf("after the ack: %d", w.Code)
	}
}

// USAGE-001: the finding is saved before the journal is moved aside; while it
// can't be, the journal stays where the next recovery (or start) finds it.
func TestA128JournalFindingSavedBeforeMove(t *testing.T) {
	a128FastLedgerRetry(t)
	dir := t.TempDir()
	journal := filepath.Join(dir, "ledger.jsonl")
	if err := os.WriteFile(journal, []byte("unreadable fixture row\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "accounting.json")
	if err := os.Mkdir(state, 0o700); err != nil { // can't be written
		t.Fatal(err)
	}
	s, token := a128Server(t, dir)
	if !s.ledger.failingNow() {
		t.Fatal("the journal was recovered without its finding saved")
	}
	if _, err := os.Stat(journal); err != nil {
		t.Fatalf("the journal was moved: %v", err)
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "ledger-corrupt-*.jsonl")); len(m) != 0 {
		t.Fatalf("moved aside before the finding was saved: %v", m)
	}
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 503 {
		t.Fatalf("paid while unrecovered: %d", w.Code)
	}
	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	a128WaitLedger(t, s)
	if m, _ := filepath.Glob(filepath.Join(dir, "ledger-corrupt-*.jsonl")); len(m) != 1 {
		t.Fatalf("moved aside: %v", m)
	}
	g := openIntegrity(state)
	v := g.view()
	n := 0
	for _, r := range v.Reasons {
		if r == journalReason(1) {
			n++
		}
	}
	if !g.unsound() || n != 1 {
		t.Fatalf("saved finding: %+v", v)
	}
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 503 {
		t.Fatalf("paid after recovery: %d", w.Code)
	}
}

// ROUTE-001: strict_token_count counts each candidate only for a key with
// token quotas; any other key keeps the one count.
func TestA128StrictCountOnlyForQuotaKeys(t *testing.T) {
	raw := "{" + a123Limits + `"models":[{"name":"m","strict_token_count":true,"max_prompt_tokens":100,"max_output_tokens":10,"backends":[{"url":"http://first.invalid/v1","tokenizer":"vllm","max_concurrent":4},{"url":"http://second.invalid/v1","tokenizer":"vllm","max_concurrent":4}]}]}`
	var counts, generates atomic.Int32
	s, token := a14Server(t, raw, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			counts.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"count":5}`)), nil
		}
		generates.Add(1)
		return a15OK(r)
	})
	if w := a14Request(s, token, "/v1/chat/completions", a128Question); w.Code != 200 || counts.Load() != 1 || generates.Load() != 1 {
		t.Fatalf("no quota: status=%d counts=%d generations=%d", w.Code, counts.Load(), generates.Load())
	}
	quota, _, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	counts.Store(0)
	generates.Store(0)
	if w := a14Request(s, quota, "/v1/chat/completions", a128Question); w.Code != 200 || counts.Load() != 2 || generates.Load() != 1 {
		t.Fatalf("quota: status=%d counts=%d generations=%d", w.Code, counts.Load(), generates.Load())
	}
}

func a128FastLedgerRetry(t *testing.T) {
	old := ledgerRetry
	ledgerRetry = 20 * time.Millisecond
	t.Cleanup(func() { ledgerRetry = old })
}

func a128WaitLedger(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for s.ledger.failingNow() {
		if time.Now().After(deadline) {
			t.Fatal("the ledger never recovered")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// STORAGE-002: the partial results of a batch whose record is gone are
// deleted.
func TestFix0773UnfinishedSpoolRetention(t *testing.T) {
	d := t.TempDir()
	s := &Server{files: newFileStore(d)}
	s.cfg.Store(&Config{})
	if err := s.files.ensure(); err != nil {
		t.Fatal(err)
	}
	m := newBatchManager(s, d)
	id := "batch_" + strings.Repeat("c", 24)
	name := filepath.Join(s.files.dir, id+".output.partial")
	if err := os.WriteFile(name, []byte("{\"custom_id\":\"fixture\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	b := &batchRec{ID: id, KeyID: "fixture", Status: "in_progress", InputFileID: "file-" + strings.Repeat("d", 24)}
	m.recs[id] = b
	m.start(b, true) // its input is gone: it fails
	if b.Status != "failed" {
		t.Fatalf("got status %s", b.Status)
	}
	m.janitor()
	if _, err := os.Stat(name); err != nil {
		t.Fatal("removed while its batch is still kept")
	}
	m.now = func() time.Time { return time.Now().AddDate(0, 0, 20) }
	m.janitor()
	if _, ok := m.get(id); ok {
		t.Fatal("record kept past retention")
	}
	if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial kept after its batch: %v", err)
	}
}
