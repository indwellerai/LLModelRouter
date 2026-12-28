package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"llmodelrouter/internal/rawjson"
	"llmodelrouter/internal/sse"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// H9: unlimited sentinels can't slip past a ceiling.
func TestCeilingNormalizesSentinels(t *testing.T) {
	up, last := captureUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", MaxOutputTokens: 100, Backends: []BackendConfig{{URL: up.URL + "/v1"}}}})
	for _, v := range []string{"-1", "0", "1e9"} {
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","max_tokens":`+v+`}`); resp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", v, resp.StatusCode, body)
		}
		if got := last()["max_tokens"]; got != float64(100) {
			t.Fatalf("max_tokens %s forwarded as %v, want 100", v, got)
		}
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","max_tokens":"lots"}`); resp.StatusCode != 400 {
		t.Fatalf("non-numeric cap should be 400, got %d", resp.StatusCode)
	}
}

func TestNoRedirectFollow(t *testing.T) {
	var target atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { target.Add(1) }))
	t.Cleanup(dst.Close)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, dst.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := noFollow.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	// Not followed, and not relayed without its Location: a gateway error
	// (see audit18).
	if target.Load() != 0 || resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("redirect followed: target hits %d, status %d", target.Load(), resp.StatusCode)
	}
}

func TestUpstreamErrorText(t *testing.T) {
	got := upstreamErrorText([]byte(`{"error":{"message":"tool_choice=\"required\" requires --tool-call-parser to be set","type":"BadRequestError"},"prompt":"private stuff"}`))
	if !strings.Contains(got, "tool-call-parser") || strings.Contains(got, "private") {
		t.Fatal(got)
	}
	if got := upstreamErrorText([]byte(strings.Repeat("x", 500))); len(got) > 125 {
		t.Fatalf("non-JSON excerpt too long: %d", len(got))
	}
}

// The CLI and the server each hold their own KeyStore on the same file.
func TestKeyStoresShareFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	a, _ := openKeyStore(path)
	b, _ := openKeyStore(path)
	var wg sync.WaitGroup
	for i, ks := range []*KeyStore{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 10 {
				if _, _, err := ks.AddWith(Key{Name: string(rune('a'+i)) + string(rune('0'+j))}); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	c, _ := openKeyStore(path)
	if n := c.Count(); n != 20 {
		t.Fatalf("lost updates: %d keys on disk, want 20", n)
	}
}

// H10: a stream cut by shutdown tells the client and the record why.
func TestShutdownCancelsStreamsWithReason(t *testing.T) {
	up := hangingStream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	base, cancel := context.WithCancelCause(context.Background())
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel(errShutdown)
	}()
	req, _ := http.NewRequestWithContext(context.Background(), "POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	// Simulate the server's base context by wrapping the handler call directly.
	rec := httptest.NewRecorder()
	req.Header.Set("Authorization", "Bearer "+e.token)
	e.s.routes().ServeHTTP(rec, req.WithContext(base))
	if !strings.Contains(rec.Body.String(), "router_shutdown") {
		t.Fatalf("client should be told: %s", rec.Body.String())
	}
	if r := lastRecord(t, e); !strings.Contains(r.Error, "shutting down") {
		t.Fatalf("record: %q", r.Error)
	}
}

// C2: a client that stops sending its body is answered 408.
func TestSlowRequestBodyTimesOut(t *testing.T) {
	old := bodyIdle
	bodyIdle = 200 * time.Millisecond
	t.Cleanup(func() { bodyIdle = old })
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	conn, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"model\"", e.token)
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("got %d, want 408", resp.StatusCode)
	}
}

func TestEachLine(t *testing.T) {
	in := "one\r\n" + strings.Repeat("x", 100) + "\n\ntwo\n" + strings.Repeat("y", 200<<10) + "\nthree"
	var got []string
	skipped, err := eachLine(strings.NewReader(in), 150<<10, func(l []byte) { got = append(got, string(l)) })
	if err != nil || skipped != 1 {
		t.Fatalf("skipped %d, err %v", skipped, err)
	}
	if want := []string{"one", strings.Repeat("x", 100), "two", "three"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("lines %q", got)
	}
}

// C1: requested model names are bounded before routing and recording.
func TestModelNameTooLong(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "p/*", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"p/`+strings.Repeat("a", 300)+`"}`)
	if resp.StatusCode != 400 || !strings.Contains(body, "invalid_value") {
		t.Fatalf("got %d %s", resp.StatusCode, body)
	}
}

// M10: exactly one JSON object.
func TestStrictJSON(t *testing.T) {
	for _, in := range []string{`null`, `{"admin_key":"x"}]`, `{"admin_key":"x"}}`, `{"admin_key":"x"} {}`, `[]`} {
		if _, err := parseConfig([]byte(in)); err == nil {
			t.Errorf("%s: accepted", in)
		}
	}
	if _, err := parseConfig([]byte("{\"admin_key\":\"x\"}\n\n")); err != nil {
		t.Errorf("trailing whitespace: %v", err)
	}
	e := newTestEnv(t, nil)
	resp, _ := e.do(t, "POST", "/admin/session", "", `{"key":"`+adminKey+`"}]`)
	if resp.StatusCode != 400 {
		t.Fatalf("admin body with trailing ]: %d", resp.StatusCode)
	}
}

// H5: an unauthenticated login that never sends its body is cut off.
func TestAdminBodyDeadline(t *testing.T) {
	old := bodyIdle
	bodyIdle = 200 * time.Millisecond
	t.Cleanup(func() { bodyIdle = old })
	e := newTestEnv(t, nil)
	conn, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "POST /admin/session HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"key\"")
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("got %d, want 408", resp.StatusCode)
	}
}

// H2: behind a trusted reverse proxy, failures count per real client.
func TestClientIPTrustedProxies(t *testing.T) {
	trusted, err := parseTrustedProxies([]string{"10.0.0.0/8", "192.168.1.5"})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{}
	s.cfg.Store(&Config{trusted: trusted})
	ip := func(remote string, xff ...string) string {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = remote
		for _, v := range xff {
			r.Header.Add("X-Forwarded-For", v)
		}
		return s.clientIP(r)
	}
	cases := []struct{ got, want string }{
		{ip("203.0.113.9:5000", "1.2.3.4"), "203.0.113.9"},           // untrusted peer: header ignored
		{ip("10.1.2.3:5000", "1.2.3.4"), "1.2.3.4"},                  // trusted proxy
		{ip("10.1.2.3:5000", "6.6.6.6, 1.2.3.4"), "1.2.3.4"},         // left-most hop is client-supplied
		{ip("10.1.2.3:5000", "1.2.3.4, 10.9.9.9"), "1.2.3.4"},        // chain of trusted proxies
		{ip("192.168.1.5:5000", "1.2.3.4", "10.0.0.7"), "1.2.3.4"},   // several header lines
		{ip("10.1.2.3:5000", "not-an-ip"), "10.1.2.3"},               // malformed: peer
		{ip("10.1.2.3:5000"), "10.1.2.3"},                            // no header
		{ip("[::ffff:10.1.2.3]:5000", "2001:db8::1"), "2001:db8::1"}, // v4-mapped peer
	}
	for i, c := range cases {
		if c.got != c.want {
			t.Errorf("case %d: got %s, want %s", i, c.got, c.want)
		}
	}
	if _, err := parseConfig([]byte(`{"trusted_proxies":["nope"],"models":[]}`)); err == nil {
		t.Fatal("an invalid trusted_proxies entry should be rejected")
	}
}

// L3: shutdown waits on the active-request counter.
func TestWaitIdle(t *testing.T) {
	var n atomic.Int64
	n.Store(1)
	if waitIdle(&n, 30*time.Millisecond) {
		t.Fatal("should time out while a request is active")
	}
	go func() { time.Sleep(20 * time.Millisecond); n.Add(-1) }()
	if !waitIdle(&n, time.Second) {
		t.Fatal("should return once idle")
	}
}

// L1: a header timeout racing the first byte isn't blamed on the client.
func TestHeaderTimeoutIsNotClientGone(t *testing.T) {
	ctx, cancel := contextWithCause(errHeaderTimeout)
	defer cancel()
	if clientGone(ctx) {
		t.Fatal("errHeaderTimeout is not a client disconnect")
	}
}

// M9, L4, L5, L8, L9: what the client sees and what reaches the backend.
func TestClientFacingProtocolFixes(t *testing.T) {
	var gotQuery atomic.Value
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery.Store(r.URL.RawQuery)
		h := w.Header()
		h.Set("Content-Type", "application/json")
		h.Set("Set-Cookie", "backend=1")
		h.Set("Server", "vllm")
		h.Set("X-Request-Id", "upstream-id")
		h.Set("Access-Control-Allow-Origin", "https://evil.example")
		h.Set("X-Ratelimit-Remaining-Requests", "7")
		w.Write([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", MaxOutputTokens: 100, Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions?api-version=x", strings.NewReader(`{"model":"m","max_tokens":5000}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("X-Request-Id", "mine-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	h := resp.Header
	if got := h.Get("X-LLModelRouter-Applied"); got != "ceiling max_tokens 5000->100, ignored query string" { // (query: not forwarded, said so)
		t.Fatalf("applied header %q", got)
	}
	if h.Get("Set-Cookie") != "" || h.Get("Server") == "vllm" || h.Get("Access-Control-Allow-Origin") != "*" || h.Get("X-Request-Id") != "mine-1" {
		t.Fatalf("upstream headers leaked: %v", h)
	}
	if h.Get("X-Ratelimit-Remaining-Requests") != "7" {
		t.Fatal("rate-limit headers should pass")
	}
	if q := gotQuery.Load(); q != "" {
		t.Fatalf("an inference call must not forward the query string: %q", q)
	}

	resp2, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":"true"}`)
	if resp2.StatusCode != 400 || !strings.Contains(body, "invalid_type") || !strings.Contains(body, `"param":null`) {
		t.Fatalf("a non-boolean stream should be rejected OpenAI-style: %d %s", resp2.StatusCode, body)
	}
}

func contextWithCause(cause error) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(cause)
	return ctx, func() {}
}

// C1: a request rejected before its body is read is answered at once, even
// when the client stops sending the body; and no body can hang forever.
func TestStalledBodyIsAnsweredAtOnce(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	for _, c := range []struct{ path, auth string }{
		{"/v1/chat/completions", "sk-mr-wrong"}, // bad API key
		{"/v1/not-an-endpoint", e.token},        // unknown endpoint, before the body
		{"/admin/keys", "wrong-admin"},          // bad admin key
		{"/admin/reload", ""},                   // no credentials
	} {
		if code, d := rawPost(t, e.url, c.path, c.auth); code == 0 || d > time.Second {
			t.Fatalf("%s: no answer within %s (got %d)", c.path, d, code)
		}
	}
	// A handler that answers without reading the body and without rejectEarly
	// still finishes within the body deadline.
	old := bodyIdle
	bodyIdle = 300 * time.Millisecond
	t.Cleanup(func() { bodyIdle = old })
	if code, d := rawPost(t, e.url, "/admin/reload", adminKey); code == 0 || d > 2*time.Second {
		t.Fatalf("a stalled body should be cut off by the body deadline: %d after %s", code, d)
	}
}

// H2: the ceiling is enforced on the field the endpoint reads; a foreign
// spelling doesn't count as a cap.
func TestCeilingUsesTheEndpointsField(t *testing.T) {
	cases := []struct {
		endpoint, body, want, wantAbsent string
	}{
		{"/responses", `{"max_tokens":1}`, "max_output_tokens", ""},
		{"/chat/completions", `{"max_output_tokens":5}`, "max_tokens", ""},
		{"/chat/completions", `{"max_completion_tokens":5}`, "max_tokens", "max_completion_tokens"}, // moved to the backend's cap_field
		{"/completions", `{"max_tokens":50000}`, "max_tokens", ""},
	}
	for _, c := range cases {
		var body map[string]json.RawMessage
		mustUnmarshal(t, c.body, &body)
		if _, err := applyCeiling(body, c.endpoint, 100, "max_tokens"); err != nil {
			t.Fatal(err)
		}
		if got := string(body[c.want]); got != "100" && got != "5" {
			t.Fatalf("%s %s: %s = %q, want the ceiling", c.endpoint, c.body, c.want, got)
		}
		if c.wantAbsent != "" {
			if _, ok := body[c.wantAbsent]; ok {
				t.Fatalf("%s %s: %s should not be added", c.endpoint, c.body, c.wantAbsent)
			}
		}
	}
	var body map[string]json.RawMessage
	mustUnmarshal(t, `{"max_tokens":10.5}`, &body)
	if _, err := applyCeiling(body, "/chat/completions", 100, "max_tokens"); err == nil {
		t.Fatal("a fractional cap should be rejected")
	}
}

// H9: backend error messages are reduced before ordinary telemetry keeps them.
func TestUpstreamErrorsAreSanitized(t *testing.T) {
	secret := "sk-live-abcdefghijklmnop1234"
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400)
		w.Write([]byte(`{"error":{"message":"Invalid tool_choice \"required\": prompt \"my bank password is hunter2 and my SSN is 123\" rejected (key ` + secret + `, api_key=backend-key-xyz)"}}`))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: "backend-key-xyz", Metrics: "off"}}}})
	useSummary(e)
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	r := lastRecord(t, e)
	for _, leak := range []string{"hunter2", secret, "backend-key-xyz"} {
		if strings.Contains(r.Error, leak) {
			t.Fatalf("record error leaks %q: %s", leak, r.Error)
		}
	}
	if !strings.Contains(r.Error, `"required"`) || !strings.Contains(r.Error, "Invalid tool_choice") {
		t.Fatalf("the useful part of the message should stay: %s", r.Error)
	}
}

// M6: a hung store close doesn't hold shutdown forever.
func TestCloseWithinGivesUp(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	if closeWithin("test", 50*time.Millisecond, func() { <-block }) {
		t.Fatal("should give up")
	}
	if !closeWithin("test", time.Second, func() {}) {
		t.Fatal("should finish")
	}
}

// H11: the clustering rule finds the same cluster as before, in one pass.
func TestClientTimeoutClusterLinear(t *testing.T) {
	var recs []Record
	for _, ms := range []int64{31_000, 60_000, 60_500, 61_000, 62_000, 65_900, 120_000} {
		recs = append(recs, Record{Error: "client disconnected", LatencyMs: ms})
	}
	ins := ruleClientTimeout("u", advRecs(recs))
	if ins == nil || strings.Join(ins.Evidence, " ") != "5 disconnects between 1m0s and 1m6s" {
		t.Fatalf("expected the ~60 s cluster: %+v", ins)
	}
}

// H13: listing logged bodies reads only the newest entries it returns.
func TestBodyListBounded(t *testing.T) {
	e := newTestEnv(t, nil)
	dir := e.s.bodies.dir
	os.MkdirAll(dir, 0o700)
	var sb strings.Builder
	base := time.Now().Add(-time.Hour)
	for i := range 2000 {
		fmt.Fprintf(&sb, `{"id":"b-%d","ts":%q,"user":"u","model":"m","response":%q}`+"\n", i, base.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano), strings.Repeat("r", 1000))
	}
	os.WriteFile(filepath.Join(dir, time.Now().Format("2006-01-02")+".jsonl"), []byte(sb.String()), 0o600)
	_, body := e.do(t, "GET", "/admin/bodies", adminKey, "")
	var res struct {
		Entries []struct {
			ID string `json:"id"`
		} `json:"entries"`
	}
	json.Unmarshal([]byte(body), &res)
	if len(res.Entries) != maxBodyList || res.Entries[0].ID != "b-1999" {
		t.Fatalf("want the %d newest, got %d starting %v", maxBodyList, len(res.Entries), res.Entries[:min(1, len(res.Entries))])
	}
}

// H10: only recent months are replayed into memory, old days are pruned, and
// unlisted names on a prefix route are refused without a record.
func TestBoundedHistoryAndPrefixNames(t *testing.T) {
	dir := t.TempDir()
	old := time.Now().UTC().AddDate(-2, 0, 0)
	line, _ := json.Marshal(Record{Time: old, User: "ancient", Model: "m", TotalTokens: 5})
	os.WriteFile(filepath.Join(dir, "usage-"+old.Format("2006-01")+".jsonl"), append(line, '\n'), 0o600)
	u, _ := openUsage(dir)
	if a := u.Totals("2000-01-01", byUser)["ancient"]; a != nil {
		t.Fatal("months beyond usageMemoryMonths should not be loaded")
	}
	u.Record(Record{Time: time.Now().AddDate(0, 0, -400), User: "stale", Model: "m"})
	u.pruneBefore(dayOf(time.Now().AddDate(0, -usageMemoryMonths, 0)))
	if a := u.Totals("2000-01-01", byUser)["stale"]; a != nil {
		t.Fatal("pruneBefore should drop old days")
	}
	u.Close()

	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "p/*", Backends: []BackendConfig{{URL: up.URL + "/v1"}}}})
	e.s.scraper.tick(true)
	e.s.disc.dirty.Store(false)
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"p/no-such-model"}`); resp.StatusCode != 404 || !strings.Contains(body, "model_not_found") {
		t.Fatalf("unlisted name: %d %s", resp.StatusCode, body)
	}
	if !e.s.disc.dirty.Load() {
		t.Fatal("an unknown name should ask for a discovery refresh")
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"p/up-model"}`); resp.StatusCode != 200 {
		t.Fatalf("a listed name works: %d", resp.StatusCode)
	}
	e.waitUsage(t, "alice", 1)
	for _, r := range e.s.usage.Recent(10) {
		if r.Model == "p/no-such-model" {
			t.Fatal("refused names must not create usage records")
		}
	}
}

// M1: prompt limits check what is actually sent (an override can make the
// prompt bigger), and token-ID prompts count.
func TestPromptLimitOnEffectivePayload(t *testing.T) {
	up := mockUpstream(t)
	big, _ := json.Marshal(strings.Repeat("word ", 4000)) // ~20k chars, ~5k tokens
	e := newTestEnv(t, []ModelConfig{{Name: "m", MaxPromptTokens: 1000,
		Overrides: map[string]json.RawMessage{"instructions": big},
		Backends:  []BackendConfig{{URL: up.URL + "/v1", Model: "up-model"}}}})
	if resp, body := e.do(t, "POST", "/v1/responses", e.token, `{"model":"m","input":"hi"}`); resp.StatusCode != 400 || !strings.Contains(body, "context_length_exceeded") {
		t.Fatalf("the override makes the prompt too big: %d %s", resp.StatusCode, body)
	}
	ids := make([]string, 6000)
	for i := range ids {
		ids[i] = "42"
	}
	if n := promptChars("/chat/completions", map[string]json.RawMessage{"prompt": json.RawMessage("[" + strings.Join(ids, ",") + "]")}); n != 24000 {
		t.Fatalf("6000 token IDs should count as ~6000 tokens (24000 chars), got %d chars", n)
	}
}

func mustUnmarshal(t *testing.T, s string, v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(s), v); err != nil {
		t.Fatal(err)
	}
}

// C2: a backend that echoes its credential doesn't hand it to the client,
// in a JSON error or in an SSE error event.
func TestBackendKeyNotEchoedToClient(t *testing.T) {
	secret := "backend/key-0123456789"
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Accept"), "event-stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Write([]byte(`data: {"error":{"message":"bad key ` + secret + `"}}` + "\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400) // relayed as is (a 401 is answered 502)
		w.Write([]byte(`{"error":{"message":"Incorrect API key: ` + secret + ` (` + strings.ReplaceAll(secret, "/", `\/`) + `)"}}`))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: secret, Metrics: "off"}}}})
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if resp.StatusCode != 400 || strings.Contains(body, "0123456789") || !strings.Contains(body, "Incorrect API key") {
		t.Fatalf("JSON error: %d %s", resp.StatusCode, body)
	}
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	buf.ReadFrom(resp.Body)
	resp.Body.Close()
	if strings.Contains(buf.String(), "0123456789") || !strings.Contains(buf.String(), "bad key") {
		t.Fatalf("SSE error: %s", buf.String())
	}
}

// C1: a non-streamed answer counts against max_buffered_mb, and the budget
// is whole again afterwards.
func TestResponseBufferingIsBudgeted(t *testing.T) {
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"data":[{"embedding":"`+strings.Repeat("x", 2<<20)+`"}]}`)
	}))
	t.Cleanup(big.Close)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","max_buffered_mb":1,"models":[{"name":"m","backends":[{"url":"`+big.URL+`/v1","metrics":"off"}]}]}`)
	resp, body := e.do(t, "POST", "/v1/embeddings", e.token, `{"model":"m","input":"hi"}`)
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, "router_overloaded") {
		t.Fatalf("a 2 MB answer under a 1 MB budget: %d %.200s", resp.StatusCode, body)
	}
	if n := e.s.adm.buffered.Load(); n != 0 {
		t.Fatalf("%d bytes still reserved after the request", n)
	}
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","max_response_mb":1,"models":[{"name":"m","backends":[{"url":"`+big.URL+`/v1","metrics":"off"}]}]}`)
	if resp, body := e.do(t, "POST", "/v1/embeddings", e.token, `{"model":"m","input":"hi"}`); resp.StatusCode != http.StatusBadGateway || !strings.Contains(body, "max_response_mb") {
		t.Fatalf("max_response_mb: %d %.200s", resp.StatusCode, body)
	}
}

// H10: personal data shapes are masked in stored errors, and
// error_detail "class" keeps no backend text at all.
func TestErrorTextPrivacy(t *testing.T) {
	got := safeSummary("patient jane.doe@example.com SSN 123-45-6789 card 4111 1111 1111 1111 phone (555) 123-4567 needs 163840 tokens")
	for _, leak := range []string{"jane.doe", "123-45-6789", "4111", "555"} {
		if strings.Contains(got, leak) {
			t.Fatalf("%q survived: %s", leak, got)
		}
	}
	if !strings.Contains(got, "163840 tokens") {
		t.Fatalf("plain numbers must stay (the Advisor reads them): %s", got)
	}
	if c := errDetail("class", "Context size has been exceeded for patient John Smith"); c != "[class] context size exceeded" {
		t.Fatalf("class: %q", c)
	}
	if title, _ := backendErrorHint(errDetail("class", "The model `x` does not exist")); !strings.Contains(title, "model name") {
		t.Fatalf("the Advisor must still recognise a class: %q", title)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400)
		io.WriteString(w, `{"error":{"message":"bad request for John Smith, diagnosis flu"}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","error_detail":"class","models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","metrics":"off"}]}]}`)
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if r := lastRecord(t, e); strings.Contains(r.Error, "John") || !strings.Contains(r.Error, "[class]") {
		t.Fatalf("error_detail class kept backend text: %q", r.Error)
	}
}

// H11: chat ceilings use the field the backend reads.
func TestCeilingCapField(t *testing.T) {
	if f := capFieldFor(ModelConfig{}, BackendConfig{URL: "https://api.openai.com/v1"}); f != "max_completion_tokens" {
		t.Fatalf("OpenAI: %s", f)
	}
	if f := capFieldFor(ModelConfig{}, BackendConfig{URL: "http://192.0.2.10:9000"}); f != "max_tokens" {
		t.Fatalf("local engine: %s", f)
	}
	body := map[string]json.RawMessage{}
	applyCeiling(body, "/chat/completions", 100, "max_completion_tokens")
	if _, ok := body["max_tokens"]; ok || string(body["max_completion_tokens"]) != "100" {
		t.Fatalf("injected %v", body)
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"m","cap_field":"n_predict","backends":[{"url":"http://x:1/v1"}]}]}`)); err == nil {
		t.Fatal("an unknown cap_field should be rejected")
	}
}

// Moderation requests may omit model when moderation_model is set, and
// stream_usage false stops the router adding include_usage.
func TestModerationModelAndStreamUsage(t *testing.T) {
	var seen atomic.Value
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.Method == http.MethodPost {
			seen.Store(string(b)) // not the health checker's GET /models, which may land in between
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"results":[{"flagged":false,"categories":{}}]}`) // one per input
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","moderation_model":"mod","models":[{"name":"mod","stream_usage":false,"backends":[{"url":"`+up.URL+`/v1","metrics":"off"}]}]}`)
	if resp, body := e.do(t, "POST", "/v1/moderations", e.token, `{"input":"hello"}`); resp.StatusCode != 200 || !strings.Contains(seen.Load().(string), `"model":"mod"`) {
		t.Fatalf("moderation without model: %d %s / sent %s", resp.StatusCode, body, seen.Load())
	}
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"mod","stream":true}`)
	if s := seen.Load().(string); strings.Contains(s, "include_usage") {
		t.Fatalf("stream_usage false, but the router added include_usage: %s", s)
	}
	if _, err := parseConfig([]byte(`{"moderation_model":"nope","models":[]}`)); err == nil {
		t.Fatal("an unknown moderation_model should be rejected")
	}
}

// H6: on a route mixing a local engine and OpenAI, the local one gets the
// field it reads.
func TestCapFieldPerBackend(t *testing.T) {
	var got atomic.Value
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.Store(string(b))
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(local.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", MaxOutputTokens: 10, Backends: []BackendConfig{
		{URL: local.URL + "/v1", Metrics: "off"}, {URL: "https://api.openai.com/v1", Metrics: "off", Priority: 1},
	}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if s, _ := got.Load().(string); !strings.Contains(s, `"max_tokens":10`) || strings.Contains(s, "max_completion_tokens") {
		t.Fatalf("the local backend got: %s", s)
	}
}

// M6: a request keeps the config it started with, even if a reload lands
// before its answer arrives.
func TestRequestKeepsItsConfig(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r) // health checks
			return
		}
		close(started)
		<-release
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400)
		io.WriteString(w, `{"error":{"message":"bad request about Zebra"}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, nil)
	cfg := func(detail string) string {
		return `{"admin_key":"` + adminKey + `","error_detail":"` + detail + `","models":[{"name":"m","backends":[{"url":"` + up.URL + `/v1","metrics":"off"}]}]}`
	}
	writeConfig(t, e, cfg("summary"))
	done := make(chan struct{})
	go func() { e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); close(done) }()
	<-started
	writeConfig(t, e, cfg("class"))
	close(release)
	<-done
	if r := lastRecord(t, e); !strings.Contains(r.Error, "Zebra") {
		t.Fatalf("the request started under summary but was recorded under the new config: %q", r.Error)
	}
}

// M8: max_generation_seconds ends an answer that keeps streaming.
func TestGenerationLimit(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r) // health checks
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for {
			if _, err := io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"loop "}}]}`+"\n\n"); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","max_generation_seconds":1,"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","metrics":"off"}]}]}`)
	t0 := time.Now()
	_, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true}`)
	if d := time.Since(t0); d > 3*time.Second || !strings.Contains(body, "generation_timeout") {
		t.Fatalf("after %s: %.200q", d, body[max(0, len(body)-200):])
	}
	if backendByURL(t, e, "m", up.URL).coolingAt(time.Now().UnixNano()) {
		t.Fatal("the request's own time limit isn't the backend's fault")
	}
}

// H1: thousands of tiny fields or form parts are refused, not held.
func TestFieldAndPartCaps(t *testing.T) {
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: mockUpstream(t).URL + "/v1", Metrics: "off"}}}})
	var b strings.Builder
	b.WriteString(`{"model":"m"`)
	for i := range 5000 {
		fmt.Fprintf(&b, `,"f%d":0`, i)
	}
	b.WriteString("}")
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, b.String()); resp.StatusCode != 400 {
		t.Fatalf("5000 fields: %d %s", resp.StatusCode, body)
	}

	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	for i := range maxFormParts + 1 {
		mw.WriteField(fmt.Sprintf("p%d", i), "x")
	}
	mw.Close()
	if _, err := parseMultipartForm(form.Bytes(), mw.Boundary()); err == nil {
		t.Fatal("a form with too many parts was accepted")
	}
}

// H2: a client cap in the other spelling also reaches the field the backend
// reads, so the ceiling can't be sidestepped.
func TestCeilingReachesCapField(t *testing.T) {
	cases := []struct {
		body, capField string
		want           map[string]string
	}{
		// Only the backend's spelling is sent (findings.md H4).
		{`{"max_completion_tokens":5}`, "max_tokens", map[string]string{"max_tokens": "5", "max_completion_tokens": ""}},
		{`{"max_completion_tokens":50}`, "max_tokens", map[string]string{"max_tokens": "10", "max_completion_tokens": ""}},
		{`{"max_tokens":50}`, "max_completion_tokens", map[string]string{"max_tokens": "", "max_completion_tokens": "10"}},
		{`{"max_tokens":3,"max_completion_tokens":8}`, "max_completion_tokens", map[string]string{"max_tokens": "", "max_completion_tokens": "3"}},
		{`{"max_tokens":4}`, "max_tokens", map[string]string{"max_tokens": "4", "max_completion_tokens": ""}},
	}
	for _, c := range cases {
		var body map[string]json.RawMessage
		mustUnmarshal(t, c.body, &body)
		if _, err := applyCeiling(body, "/chat/completions", 10, c.capField); err != nil {
			t.Fatal(err)
		}
		for k, v := range c.want {
			if string(body[k]) != v {
				t.Errorf("%s cap_field %s: %s = %s, want %s", c.body, c.capField, k, body[k], v)
			}
		}
	}
}

// H6 and M3: a success that isn't a JSON object (an HTML page, null) from a
// JSON endpoint is an upstream error, and isn't passed on.
func TestNonJSONSuccessRejected(t *testing.T) {
	const secret = "sk-upstream-secret-1234567890"
	for _, c := range []struct{ ctype, body string }{
		{"text/html", "<html>proxy says " + secret + "</html>"},
		{"text/plain", "token " + secret},
		{"application/json", "null"},
		{"application/json", "[1,2]"},
	} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", c.ctype)
			io.WriteString(w, c.body)
		}))
		e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off", APIKey: secret}}}})
		resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
		up.Close()
		if resp.StatusCode != 502 || strings.Contains(body, secret) || strings.Contains(body, "proxy says") {
			t.Fatalf("%s %q: %d %s", c.ctype, c.body, resp.StatusCode, body)
		}
		if r := lastRecord(t, e); r.Status != 502 || !r.TokensUnknown {
			t.Fatalf("%s %q recorded as %+v", c.ctype, c.body, r)
		}
	}
}

// H8: the client can't pick the upstream organization or project billed
// with the router's credential.
func TestOrgHeadersNotForwarded(t *testing.T) {
	var got atomic.Value
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.Header.Get("OpenAI-Organization") + "|" + r.Header.Get("OpenAI-Project"))
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("OpenAI-Organization", "org-client")
	req.Header.Set("OpenAI-Project", "proj-client")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if s, _ := got.Load().(string); s != "|" {
		t.Fatalf("upstream got org|project %q", s)
	}
}

// M5: an attempt that failed after it was sent is flagged as possibly
// billed work the totals don't include.
func TestUncountedAttempt(t *testing.T) {
	var calls atomic.Int32
	bad, good := hangUp(t, &calls), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: bad.URL + "/v1", Metrics: "off"}, {URL: good.URL + "/v1", Metrics: "off", Priority: 1}}}})
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
		t.Fatalf("%d", resp.StatusCode)
	}
	if r := lastRecord(t, e); r.Uncounted != 1 {
		t.Fatalf("uncounted_attempts %d", r.Uncounted)
	}
}

// H1: requests held at a stalled backend take no more live heap than the
// body budget has reserved for them (plus fixed overhead).
func TestHeldRequestsWithinReservation(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	var arrived atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		arrived.Add(1)
		<-release
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	var body strings.Builder
	body.WriteString(`{"model":"m"`)
	for i := range maxRequestFields - 1 {
		fmt.Fprintf(&body, `,"f%d":"%s"`, i, strings.Repeat("v", 1000))
	}
	body.WriteString("}")
	const n = 8
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, body.String())
			if resp.StatusCode != 200 {
				t.Errorf("%d", resp.StatusCode)
			}
		}()
	}
	for arrived.Load() < n {
		time.Sleep(5 * time.Millisecond)
	}
	runtime.GC()
	var during runtime.MemStats
	runtime.ReadMemStats(&during)
	reserved := e.s.adm.buffered.Load()
	live := int64(during.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("%d requests of %d KB: %d MB reserved, %d MB live", n, body.Len()>>10, reserved>>20, live>>20)
	if live > reserved+8<<20 {
		t.Errorf("held requests use %d MB of heap, but only %d MB are reserved", live>>20, reserved>>20)
	}
	once.Do(func() { close(release) })
	wg.Wait()
}

// H4: a backend reading max_completion_tokens never gets max_tokens.
func TestOneCapSpelling(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		json.NewDecoder(r.Body).Decode(&req)
		if _, bad := req["max_tokens"]; bad {
			w.WriteHeader(400)
			io.WriteString(w, `{"error":{"message":"Unsupported parameter: 'max_tokens'"}}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(up.Close)
	for _, ceiling := range []int{0, 50} {
		e := newTestEnv(t, []ModelConfig{{Name: "m", MaxOutputTokens: ceiling, Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off", CapField: "max_completion_tokens"}}}})
		if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","max_tokens":100}`); resp.StatusCode != 200 {
			t.Fatalf("ceiling %d: %d %s", ceiling, resp.StatusCode, body)
		}
	}
}

// H6: model lists count against the key's concurrency.
func TestModelListAdmitted(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	var reached atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		<-release
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	t.Cleanup(func() { once.Do(func() { close(release) }) }) // runs before the servers close
	tok, _, _ := e.s.keys.AddWith(Key{Name: "one", MaxConcurrent: 1})
	done := make(chan struct{})
	go func() { e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m"}`); close(done) }()
	for reached.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if resp, _ := e.do(t, "GET", "/v1/models", tok, ""); resp.StatusCode != 429 {
		t.Fatalf("a key at its concurrency limit listed models: %d", resp.StatusCode)
	}
	once.Do(func() { close(release) })
	<-done
	if resp, _ := e.do(t, "GET", "/v1/models", tok, ""); resp.StatusCode != 200 {
		t.Fatalf("after the request ended: %d", resp.StatusCode)
	}
}

// M2: a 200 that is only an error body is an upstream error.
func TestErrorBodyIsNotSuccess(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"error":{"message":"generation failed"}}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 502 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if r := lastRecord(t, e); r.Error == "" || !backendByURL(t, e, "m", up.URL).coolingAt(time.Now().UnixNano()) {
		t.Fatalf("recorded as %+v", r)
	}
}

// A request using a feature a backend lacks skips it; with none left the
// client is told which feature.
func TestCapabilityConstraints(t *testing.T) {
	var plainCalls, fullCalls atomic.Int32
	srv := func(calls *atomic.Int32) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/chat/completions" { // not the health checks
				calls.Add(1)
			}
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
		}))
		t.Cleanup(s.Close)
		return s
	}
	plain, full := srv(&plainCalls), srv(&fullCalls)
	e := newTestEnv(t, []ModelConfig{
		{Name: "m", Backends: []BackendConfig{{URL: plain.URL + "/v1", Metrics: "off", Unsupported: []string{"tools", "vision"}, ContextTokens: 100}, {URL: full.URL + "/v1", Metrics: "off", Priority: 1}}},
		{Name: "p", Backends: []BackendConfig{{URL: plain.URL + "/v1", Metrics: "off", Unsupported: []string{"tools"}, ContextTokens: 100}}},
	})
	tools := `"tools":[{"type":"function","function":{"name":"f","parameters":{}}}]`
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m",`+tools+`}`); resp.StatusCode != 200 || fullCalls.Load() != 1 || plainCalls.Load() != 0 {
		t.Fatalf("tools: %d %s (plain %d, full %d)", resp.StatusCode, body, plainCalls.Load(), fullCalls.Load())
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","max_tokens":500}`); resp.StatusCode != 200 || fullCalls.Load() != 2 {
		t.Fatalf("over the plain backend's context: %d (full %d)", resp.StatusCode, fullCalls.Load())
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","max_tokens":10}`); resp.StatusCode != 200 || plainCalls.Load() != 1 {
		t.Fatalf("a request that fits goes to the preferred backend: %d (plain %d)", resp.StatusCode, plainCalls.Load())
	}
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"p",`+tools+`}`); resp.StatusCode != 400 || !strings.Contains(body, "unsupported_feature") {
		t.Fatalf("no backend with tools: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"p","max_tokens":500}`); resp.StatusCode != 400 || !strings.Contains(body, "context_length_exceeded") {
		t.Fatalf("nothing fits: %d %s", resp.StatusCode, body)
	}
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(`{"models":[{"name":"m","backends":[{"url":"http://x:1/v1","unsupported":["teleport"]}]}]}`)); err == nil {
		t.Fatal("an unknown feature was accepted")
	}
}

// H2: capabilities are judged on what is sent (defaults can add tools,
// overrides remove them), and a cooling backend that can serve the request
// is probed rather than refusing the request because a healthy one can't.
func TestCapabilitiesOfEffectiveRequest(t *testing.T) {
	var lacking, capable atomic.Int32
	srv := func(c *atomic.Int32) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c.Add(1)
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
		}))
		t.Cleanup(s.Close)
		return s
	}
	a, c := srv(&lacking), srv(&capable)
	tools := json.RawMessage(`[{"type":"function","function":{"name":"f","parameters":{}}}]`)
	e := newTestEnv(t, []ModelConfig{
		{Name: "adds", Defaults: map[string]json.RawMessage{"tools": tools}, Backends: []BackendConfig{
			{URL: a.URL + "/v1", Metrics: "off", Unsupported: []string{"tools"}}, {URL: c.URL + "/v1", Metrics: "off", Priority: 1}}},
		{Name: "strips", Overrides: map[string]json.RawMessage{"tools": json.RawMessage("null")}, Backends: []BackendConfig{
			{URL: a.URL + "/v1", Metrics: "off", Unsupported: []string{"tools"}}}},
	})
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"adds"}`); resp.StatusCode != 200 || lacking.Load() != 0 || capable.Load() != 1 {
		t.Fatalf("defaults add tools: %d %s (lacking %d, capable %d)", resp.StatusCode, body, lacking.Load(), capable.Load())
	}
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"strips","tools":`+string(tools)+`}`); resp.StatusCode != 200 {
		t.Fatalf("an override removes the tools: %d %s", resp.StatusCode, body)
	}
	backendByURL(t, e, "adds", c.URL).markFailed("x", time.Minute) // the capable one cools down
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"adds"}`); resp.StatusCode != 200 || capable.Load() != 2 {
		t.Fatalf("a cooling capable backend should be probed: %d %s (capable %d)", resp.StatusCode, body, capable.Load())
	}
}

// M1: a router-managed parameter of the wrong type is refused at load.
func TestManagedParamTypes(t *testing.T) {
	for _, d := range []string{`{"max_tokens":"many"}`, `{"n":0}`, `{"n":2.5}`, `{"store":"yes"}`, `{"max_completion_tokens":-1}`} {
		raw := `{"models":[{"name":"m","defaults":` + d + `,"backends":[{"url":"http://x:1/v1"}]}]}`
		if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(raw)); err == nil {
			t.Errorf("defaults %s accepted", d)
		}
	}
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(`{"models":[{"name":"m","overrides":{"max_tokens":null,"n":2},"backends":[{"url":"http://x:1/v1"}]}]}`)); err != nil {
		t.Fatal(err)
	}
}

// M5: a client leaving while a buffered answer is read is a 499, not a 502.
func TestBufferedCancelIs499(t *testing.T) {
	sent := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		io.WriteString(w, `{"choices":[`)
		w.(http.Flusher).Flush()
		close(sent)
		<-r.Context().Done()
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	tr := &http.Transport{}
	go func() {
		<-sent
		time.Sleep(50 * time.Millisecond)
		tr.CloseIdleConnections()
	}()
	client := &http.Client{Transport: tr, Timeout: 300 * time.Millisecond}
	if resp, err := client.Do(req); err == nil {
		resp.Body.Close()
	}
	if r := lastRecord(t, e); r.Status != 499 {
		t.Fatalf("recorded %d (%s)", r.Status, r.Error)
	}
}

// L1: the request log reads an event whose JSON spans several data: lines.
func TestCaptureMultilineData(t *testing.T) {
	var c bodyCapture
	c.event([]byte("data: {\"choices\":[{\"delta\":\ndata: {\"content\":\"hello\"}}]}\n\n"))
	if c.response() != "hello" {
		t.Fatalf("captured %q", c.response())
	}
}

// H5: a stream whose worker reports a server error in-band counts against
// the backend like an HTTP 500: a few in a row cool it, and traffic moves to
// the backup. A client-error event doesn't.
func TestA14InbandServerErrorCools(t *testing.T) {
	var primary, backup atomic.Int32
	kind := atomic.Value{}
	kind.Store(`"code":"server_error"`)
	s, tok := a14Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"},{"url":"http://backup/v1","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "backup" {
			backup.Add(1)
			return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), nil
		}
		primary.Add(1)
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"error\":{\"message\":\"GPU worker unavailable\","+kind.Load().(string)+"}}\n\n")), nil
	})
	s.scraper = nil
	kind.Store(`"code":400,"type":"BadRequestError"`)
	for range 4 {
		a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	}
	if primary.Load() != 4 || backup.Load() != 0 {
		t.Fatalf("client errors moved traffic: primary %d backup %d", primary.Load(), backup.Load())
	}
	kind.Store(`"code":"server_error"`)
	for range 3 {
		a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	}
	b := s.router.Load().exact["m"].Backends[0]
	if !b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("three in-band server errors in a row left the backend in rotation")
	}
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if backup.Load() != 1 || streamText(w.Body.String()) != "hi" {
		t.Fatalf("backup not used: %d %s", backup.Load(), w.Body.String())
	}
}

func TestA14ErrorKinds(t *testing.T) {
	for raw, want := range map[string]string{
		`{"code":500,"message":"x"}`:                        errServer,
		`{"code":"503"}`:                                    errServer,
		`{"type":"server_error"}`:                           errServer,
		`{"type":"InternalServerError","message":"x"}`:      errServer,
		`{"code":"rate_limit_exceeded"}`:                    errRateLimit,
		`{"code":429}`:                                      errRateLimit,
		`{"code":400,"type":"BadRequestError"}`:             errClient,
		`{"type":"invalid_request_error"}`:                  errClient,
		`{"code":"context_length_exceeded"}`:                errClient,
		`{"message":"something odd"}`:                       "",
		`"just a string"`:                                   "",
		`{"code":null,"type":"server_error","message":"x"}`: errServer,
	} {
		if got := errorKind(json.RawMessage(raw)); got != want {
			t.Errorf("%s: %q, want %q", raw, got, want)
		}
	}
}

// M4: a cap below 1 is refused, or replaced by the ceiling, never dropped.
func TestA14NonPositiveCap(t *testing.T) {
	c := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]},{"name":"c","max_output_tokens":500,"backends":[{"url":"http://gpu/v1","cap_field":"max_tokens"}]}]}`)
	rt := buildRouter(c, nil)
	for _, k := range []string{"max_completion_tokens", "max_tokens"} {
		for _, v := range []string{"-1", "0"} {
			r := rt.exact["m"]
			req := map[string]json.RawMessage{k: json.RawMessage(v)}
			if _, perr := prepareAttempt(req, nil, "/chat/completions", r, r.Backends[0], "m", false, 0, true); perr == nil || perr.status != 400 {
				t.Fatalf("%s %s accepted without a ceiling", k, v)
			}
		}
	}
	r := rt.exact["c"]
	req := map[string]json.RawMessage{"max_completion_tokens": json.RawMessage("-1")}
	p, perr := prepareAttempt(req, nil, "/chat/completions", r, r.Backends[0], "c", false, 0, true)
	if perr != nil || !strings.Contains(string(p.payload), `"max_tokens":500`) {
		t.Fatalf("with a ceiling: %v %s", perr, p.payload)
	}
}

// M3: streams that never get their headers count against the backend (a
// few in a row cool it); a slow non-streamed answer doesn't.
func TestA14StreamHeaderTimeoutsCool(t *testing.T) {
	var fast atomic.Int32
	s, tok := a14Server(t, `{"response_header_seconds":1,"models":[{"name":"m","backends":[{"url":"http://slow/v1"},{"url":"http://fast/v1","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "slow" {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		fast.Add(1)
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), nil
	})
	s.scraper = nil
	for range 3 {
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[],"stream":false}`); w.Code != 504 {
			t.Fatalf("status %d", w.Code)
		}
	}
	slow := s.router.Load().exact["m"].Backends[0]
	if slow.coolingAt(time.Now().UnixNano()) {
		t.Fatal("slow non-streamed answers cooled the backend")
	}
	for range 3 {
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[],"stream":true}`); w.Code != 504 {
			t.Fatalf("status %d", w.Code)
		}
	}
	if !slow.coolingAt(time.Now().UnixNano()) {
		t.Fatal("three streams without headers left the backend in rotation")
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[],"stream":true}`); w.Code != 200 || fast.Load() != 1 {
		t.Fatalf("backup not used: %d", w.Code)
	}
}

// M5: a last warning to a stuck log can't hold up exit.
func TestA15WriteWithin(t *testing.T) {
	rd, wr, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	defer wr.Close()
	go func() { wr.Write(bytes.Repeat([]byte("x"), 4<<20)) }() // fills the pipe; nobody reads
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	writeWithin(wr, "shutdown: log lines still queued were not written\n", 100*time.Millisecond)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("writeWithin waited %s on a full pipe", d)
	}
}

// M7: legacy completions may ask for 0 tokens (echo and logprobs score the
// prompt); other endpoints may not, and nothing raises it to a ceiling.
func TestA15ZeroCapCompletions(t *testing.T) {
	c := a14Cfg(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]},{"name":"c","max_output_tokens":500,"backends":[{"url":"http://gpu/v1"}]}]}`)
	rt := buildRouter(c, nil)
	for _, name := range []string{"m", "c"} {
		r := rt.exact[name]
		req := map[string]json.RawMessage{"prompt": json.RawMessage(`"hi"`), "max_tokens": json.RawMessage("0"), "echo": json.RawMessage("true"), "logprobs": json.RawMessage("1")}
		p, perr := prepareAttempt(req, nil, "/completions", r, r.Backends[0], name, false, 0, true)
		if perr != nil || !strings.Contains(string(p.payload), `"max_tokens":0`) {
			t.Fatalf("%s: /completions max_tokens 0: %v %s", name, perr, p.payload)
		}
		req = map[string]json.RawMessage{"prompt": json.RawMessage(`"hi"`), "max_tokens": json.RawMessage("-1")}
		if name == "m" {
			if _, perr := prepareAttempt(req, nil, "/completions", r, r.Backends[0], name, false, 0, true); perr == nil {
				t.Fatal("/completions max_tokens -1 accepted without a ceiling")
			}
		}
		req = map[string]json.RawMessage{"messages": json.RawMessage(`[]`), "max_tokens": json.RawMessage("0")}
		if name == "m" {
			if _, perr := prepareAttempt(req, nil, "/chat/completions", r, r.Backends[0], name, false, 0, true); perr == nil {
				t.Fatal("chat max_tokens 0 accepted")
			}
		}
	}
}

// M6: in-band errors are recorded as the kind the backend said they were.
func TestA15InbandOutcomes(t *testing.T) {
	for kind, want := range map[string]attemptOutcome{errServer: outcomeServerError, errRateLimit: outcomeRateLimited, errClient: outcomeClientError, "": outcomeProtocol} {
		rec := Record{Error: "upstream error: x", inband: kind}
		if got := servedOutcome(200, &rec, false); got != want {
			t.Errorf("%q: %s, want %s", kind, got, want)
		}
	}
}

// H7: a client that asks for the dashboard and stops reading loses its
// connection after writeIdle instead of holding it for ever.
func TestA15PublicWriteDeadline(t *testing.T) {
	old := writeIdle
	writeIdle = 200 * time.Millisecond
	defer func() { writeIdle = old }()
	s, _ := a15Server(t, `{"models":[]}`, nil)
	var started, finished atomic.Int32
	h := s.routes()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started.Add(1)
		h.ServeHTTP(w, r)
		finished.Add(1)
	}))
	defer srv.Close()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetReadBuffer(4096)
	}
	var reqs bytes.Buffer
	for range 400 {
		reqs.WriteString("GET /ui/app.js HTTP/1.1\r\nHost: x\r\n\r\n")
	}
	conn.Write(reqs.Bytes())
	// The buffers fill within moments and a handler blocks writing; with the
	// deadline it gives up, and no handler stays stuck.
	time.Sleep(time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for started.Load() == 0 || started.Load() != finished.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("%d handlers still blocked writing to a client that stopped reading", started.Load()-finished.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The connection was dropped: reading now ends with an error or EOF, not
	// an endless stream of app.js.
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err = io.Copy(io.Discard, conn)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("the connection stayed open")
	}
}

// H7: at most max_connections are open; Close ends a waiting Accept.
func TestA15LimitListener(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := newLimitListener(inner, 2)
	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				close(accepted)
				return
			}
			accepted <- c
		}
	}()
	var clients []net.Conn
	for range 3 {
		c, err := net.Dial("tcp", inner.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
		defer c.Close()
	}
	a, b := <-accepted, <-accepted
	select {
	case <-accepted:
		t.Fatal("a third connection was accepted with max 2")
	case <-time.After(100 * time.Millisecond):
	}
	a.Close()
	a.Close() // twice: the place is given back once
	select {
	case c := <-accepted:
		c.Close()
	case <-time.After(time.Second):
		t.Fatal("closing one didn't let the next in")
	}
	b.Close()
	ln.Close()
	select {
	case _, ok := <-accepted:
		if ok {
			t.Fatal("accepted after close")
		}
	case <-time.After(time.Second):
		t.Fatal("Accept still waiting after Close")
	}
	if c := a14Cfg(t, `{"models":[]}`); c.MaxConnections != 1024 {
		t.Fatalf("default max_connections %d", c.MaxConnections)
	}
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(`{"max_connections":4,"models":[]}`)); err == nil {
		t.Fatal("max_connections 4 accepted")
	}
}

// H2: stream_options and merged parameter objects are bounded before decoding.
func TestA16NestedObjectsBounded(t *testing.T) {
	var sb strings.Builder
	sb.WriteString(`{"include_usage":false`)
	for i := range 30000 {
		fmt.Fprintf(&sb, `,"k%d":null`, i)
	}
	sb.WriteByte('}')
	raw := sb.String()
	req := map[string]json.RawMessage{"stream_options": json.RawMessage(raw)}
	if got := a16Allocs(func() { ensureStreamUsage(req) }); got > uint64(len(raw)) {
		t.Fatalf("a %d-byte stream_options allocated %d", len(raw), got)
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","defaults":{"chat_template_kwargs":{"enable_thinking":false}},"backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"stream_options":`+raw+`}`); w.Code != 400 {
		t.Fatalf("huge stream_options: %d", w.Code)
	}
	body := map[string]json.RawMessage{"chat_template_kwargs": json.RawMessage(strings.Replace(raw, "include_usage", "x", 1))}
	var applied string
	got := a16Allocs(func() {
		applied = applyParams(body, "/chat/completions", map[string]json.RawMessage{"chat_template_kwargs": json.RawMessage(`{"enable_thinking":false}`)}, nil)
	})
	if !strings.Contains(applied, "not merged") || got > 2*uint64(len(raw)) {
		t.Fatalf("merging into a 30,000-member object: %q, %d bytes allocated", applied, got)
	}
}

// H3: what net/http writes after the handler returns (a small answer, an
// early 401) is bounded by the write deadline too.
func TestA16FinalFlushDeadline(t *testing.T) {
	old := writeIdle
	writeIdle = 25 * time.Millisecond
	defer func() { writeIdle = old }()
	for _, kind := range []string{"inference", "unauthorized"} {
		t.Run(kind, func(t *testing.T) {
			s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
			serverSide, clientSide := net.Pipe()
			defer clientSide.Close()
			ln := &a16PipeListener{c: serverSide, done: make(chan struct{})}
			closed := make(chan struct{})
			var once sync.Once
			srv := &http.Server{Handler: s.routes(), ConnState: func(c net.Conn, st http.ConnState) {
				if st == http.StateClosed {
					once.Do(func() { close(closed) })
				}
			}}
			defer srv.Close()
			go srv.Serve(ln)
			auth := "Authorization: Bearer " + tok + "\r\n"
			if kind == "unauthorized" {
				auth = ""
			}
			body := `{"model":"m"}`
			go fmt.Fprintf(clientSide, "POST /v1/chat/completions HTTP/1.1\r\nHost: r\r\n%sContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", auth, len(body), body)
			select {
			case <-closed:
			case <-time.After(2 * time.Second):
				t.Fatal("a client that never reads kept the connection past the write deadline")
			}
		})
	}
}

// M3: the client's correlation ID is passed on; the account scope comes
// from the config, and a client's own scope headers are reported as ignored.
func TestA16UpstreamHeaders(t *testing.T) {
	var got http.Header
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","organization":"org-cfg","project":"proj-cfg"}]}]}`, func(r *http.Request) (*http.Response, error) {
		got = r.Header.Clone()
		return a15OK(r)
	})
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("OpenAI-Organization", "org-client")
	r.Header.Set("OpenAI-Project", "proj-client")
	r.Header.Set("X-Client-Request-Id", "client-id-1")
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if got.Get("X-Client-Request-Id") != "client-id-1" || got.Get("OpenAI-Organization") != "org-cfg" || got.Get("OpenAI-Project") != "proj-cfg" {
		t.Fatalf("upstream headers: %v", got)
	}
	if a := w.Header().Get("X-LLModelRouter-Applied"); !strings.Contains(a, "ignored OpenAI-Organization") || !strings.Contains(a, "ignored OpenAI-Project") {
		t.Fatalf("applied %q", a)
	}
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte("{\"models\":[{\"name\":\"m\",\"backends\":[{\"url\":\"http://x/v1\",\"organization\":\"a\\nb\"}]}]}")); err == nil {
		t.Fatal("an organization with a newline was accepted")
	}
}

// L2: early errors carry the request ID; browsers may read it.
func TestA16RequestIDEarly(t *testing.T) {
	s, _ := a15Server(t, `{"models":[]}`, nil)
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{}`))
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if w.Code != 401 || w.Header().Get("X-Request-Id") == "" {
		t.Fatalf("401 without X-Request-Id: %d %v", w.Code, w.Header())
	}
	if !strings.Contains(w.Header().Get("Access-Control-Expose-Headers"), "X-Request-Id") {
		t.Fatal("X-Request-Id not exposed to browsers")
	}
}

// M4: the model form keeps each backend's hidden settings for that backend,
// not for the first one at the same URL.
func TestA16UIKeptFields(t *testing.T) {
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(src, []byte("existing.backends.find((x) => x.url === b.url)")) {
		t.Fatal("hidden settings are still looked up by URL")
	}
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	i := bytes.Index(src, []byte("function keptFields("))
	j := bytes.Index(src[i:], []byte("\n}\n"))
	fn := string(src[i : i+j+2])
	script := fn + `
const a = { url: "http://gpu/v1", model: "a", cap_field: "max_tokens", unsupported: ["vision"], context_tokens: 4096, metrics_url: "http://gpu/m" };
const b = { url: "http://gpu/v1", model: "b", cap_field: "max_completion_tokens", unsupported: ["tools"], context_tokens: 131072 };
const out = [keptFields(b, "http://gpu/v1"), keptFields(a, "http://other/v1"), keptFields(null, "x")];
process.stdout.write(JSON.stringify(out));`
	out, err := exec.Command(node, "-e", script).Output()
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"cap_field":"max_completion_tokens","unsupported":["tools"],"context_tokens":131072},{"cap_field":"max_tokens","unsupported":["vision"],"context_tokens":4096},{}]`
	if string(out) != want {
		t.Fatalf("got  %s\nwant %s", out, want)
	}
}

type a16PipeListener struct {
	c    net.Conn
	mu   sync.Mutex
	used bool
	done chan struct{}
	once sync.Once
}

func (l *a16PipeListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if !l.used {
		l.used = true
		l.mu.Unlock()
		return l.c, nil
	}
	l.mu.Unlock()
	<-l.done
	return nil, net.ErrClosed
}

func (l *a16PipeListener) Close() error { l.once.Do(func() { close(l.done) }); return nil }

func (l *a16PipeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

// H1: a request asking for more generations at once than a server's
// max_concurrent is refused (or goes to a fallback that can take it).
func TestA17OversizedGenerationsRefused(t *testing.T) {
	var calls atomic.Int32
	var big atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","fallbacks":["big"],"backends":[{"url":"http://gpu/v1","max_concurrent":4}]},{"name":"small","backends":[{"url":"http://gpu2/v1","max_concurrent":4}]},{"name":"big","backends":[{"url":"http://bigbox/v1","max_concurrent":300}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.URL.Host == "bigbox" {
			big.Add(1)
		}
		return a15OK(r)
	})
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"small","n":256}`)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "too_many_generations") || calls.Load() != 0 {
		t.Fatalf("n 256 on max_concurrent 4: %d %s (upstream calls %d)", w.Code, w.Body.String(), calls.Load())
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"small","n":4}`); w.Code != 200 {
		t.Fatalf("n 4: %d", w.Code)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n":256}`); w.Code != 200 || big.Load() != 1 {
		t.Fatalf("n 256 with a fallback that can take it: %d, big %d", w.Code, big.Load())
	}
}

// H5: an upstream request ID holding the backend's key isn't recorded.
func TestA17UpstreamIDFiltered(t *testing.T) {
	secret := "sk-provider-SECRET-0123456789"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp, _ := a15OK(r)
		resp.Header.Set("X-Request-Id", "id-"+secret)
		return resp, nil
	})
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`)
	if recs := s.usage.fullWindow(); len(recs) != 1 || strings.Contains(recs[0].UpstreamID, "SECRET") {
		t.Fatalf("%+v", recs)
	}
}

// H3: a Responses answer with 100,000 content parts is refused before it's
// decoded; request tool lists are counted before they're decoded.
func TestA17NestedStructuresBounded(t *testing.T) {
	answer := `{"status":"completed","output":[{"type":"message","content":[` + strings.TrimSuffix(strings.Repeat(`{},`, 100000), ",") + `]}]}`
	s, tok := a15Server(t, `{"max_buffered_mb":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":"warm"}`) // set up the usage window first
	var w *httptest.ResponseRecorder
	got := a16Allocs(func() { w = a14Request(s, tok, "/v1/responses", `{"model":"m","store":false}`) })
	if w.Code != 502 || got > 8*uint64(len(answer)) {
		t.Fatalf("100,000 content parts: %d, %d bytes allocated", w.Code, got)
	}
	tools := json.RawMessage("[" + strings.TrimSuffix(strings.Repeat(`{},`, 100000), ",") + "]")
	req := map[string]json.RawMessage{"store": json.RawMessage("false"), "tools": tools}
	if got := a16Allocs(func() { replaySafe("/responses", req, false) }); got > uint64(len(tools)) {
		t.Fatalf("replay check of 100,000 tools allocated %d", got)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","tools":`+string(tools)+`}`); w.Code != 400 {
		t.Fatalf("100,000 tools: %d", w.Code)
	}
}

// M3: a 200 Responses object with status "failed" is recorded as an error
// (and relayed as it is).
func TestA17FailedResponseRecorded(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_test","object":"response","status":"failed","output":[],"error":{"code":"server_error","message":"generation failed"},"usage":null}`)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","store":false}`)
	rec := s.usage.fullWindow()[0]
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"failed"`) || rec.Error == "" {
		t.Fatalf("status %d, recorded error %q", w.Code, rec.Error)
	}
	if b := s.router.Load().exact["m"].Backends[0]; b.streak500.Load() != 1 {
		t.Fatalf("not held against the backend (500 streak %d)", b.streak500.Load())
	}
}

// M8: a query string on a built-in endpoint is reported, not dropped unseen.
func TestA17QueryStringReported(t *testing.T) {
	var gotQuery string
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		gotQuery = r.URL.RawQuery
		return a15OK(r)
	})
	w := a14Request(s, tok, "/v1/chat/completions?api-version=1", `{"model":"m"}`)
	if gotQuery != "" || !strings.Contains(w.Header().Get("X-LLModelRouter-Applied"), "ignored query string") {
		t.Fatalf("query %q, applied %q", gotQuery, w.Header().Get("X-LLModelRouter-Applied"))
	}
}

// H4: sign-ins are bounded: none read when the admin API is off, small
// bodies only, and only so many at once.
func TestA18LoginBounded(t *testing.T) {
	login := func(s *Server, body string) (*httptest.ResponseRecorder, int64) {
		var n atomic.Int64
		r := httptest.NewRequest("POST", "/admin/session", countingBody{strings.NewReader(body), &n})
		r.ContentLength = int64(len(body))
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		return w, n.Load()
	}
	off, _ := a15Server(t, `{"models":[]}`, nil)
	if w, n := login(off, `{"key":"`+strings.Repeat("k", 4000)+`"}`); w.Code != 403 || n != 0 {
		t.Fatalf("admin disabled: %d, read %d bytes", w.Code, n)
	}
	s, _ := a15Server(t, `{"admin_key":"sk-admin-a18-123456","models":[]}`, nil)
	if w, _ := login(s, `{"key":"`+strings.Repeat("k", 9000)+`"}`); w.Code != 413 {
		t.Fatalf("9 KB sign-in: %d", w.Code)
	}
	if w, _ := login(s, `{"key":"sk-admin-a18-123456"}`); w.Code != 201 {
		t.Fatalf("sign-in: %d %s", w.Code, w.Body.String())
	}
	old := loginGate
	loginGate = newGate(1)
	defer func() { loginGate = old }()
	loginGate.enter() // another sign-in is being read
	if w, n := login(s, `{"key":"sk-admin-a18-123456"}`); w.Code != 429 || n != 0 {
		t.Fatalf("gate full: %d, read %d bytes", w.Code, n)
	}
	loginGate.leave()
}

// M4: a redirect is a gateway error, failed over and never relayed without
// its Location.
func TestA18RedirectNotRelayed(t *testing.T) {
	redirect := func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "text/plain", strings.NewReader("moved"))
		resp.StatusCode = http.StatusTemporaryRedirect
		resp.Header.Set("Location", "http://elsewhere/v1/chat/completions")
		return resp, nil
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, redirect)
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`)
	if w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_redirect") || w.Header().Get("Location") != "" {
		t.Fatalf("only backend redirects: %d %s", w.Code, w.Body.String())
	}
	s, tok = a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"},{"url":"http://gpu2/v1","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "gpu" {
			return redirect(r)
		}
		return a15OK(r)
	})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`); w.Code != 200 {
		t.Fatalf("failover after a redirect: %d %s", w.Code, w.Body.String())
	}
	if statusOutcome(307) != outcomeGateway {
		t.Fatal("redirect counted as ok")
	}
}

// M6: a backend that lists its endpoints gets only those.
func TestA18BackendEndpoints(t *testing.T) {
	var hosts atomic.Value
	hosts.Store("")
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://chatonly/v1","endpoints":["/chat/completions"]},{"url":"http://full/v1","priority":1}]},{"name":"c","backends":[{"url":"http://chatonly/v1","endpoints":["/chat/completions"]}]}]}`, func(r *http.Request) (*http.Response, error) {
		hosts.Store(hosts.Load().(string) + r.URL.Host + " ")
		if strings.HasSuffix(r.URL.Path, "/responses") {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"r","object":"response","status":"completed","output":[]}`)), nil
		}
		return a15OK(r)
	})
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != 200 || hosts.Load() != "full " {
		t.Fatalf("responses: %d, sent to %q", w.Code, hosts.Load())
	}
	hosts.Store("")
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`); w.Code != 200 || hosts.Load() != "chatonly " {
		t.Fatalf("chat: %d, sent to %q", w.Code, hosts.Load())
	}
	if w := a14Request(s, tok, "/v1/responses", `{"model":"c","input":"hi"}`); w.Code != 400 || !strings.Contains(w.Body.String(), "unsupported_endpoint") {
		t.Fatalf("no backend serves it: %d %s", w.Code, w.Body.String())
	}
	if _, err := loadConfigData(t.TempDir()+"/config.json", []byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","endpoints":["/admin"]}]}]}`)); err == nil {
		t.Fatal("endpoints /admin accepted")
	}
}

// countingBody counts what the handler read of a request body.
type countingBody struct {
	r io.Reader
	n *atomic.Int64
}

func (c countingBody) Read(p []byte) (int, error) {
	k, err := c.r.Read(p)
	c.n.Add(int64(k))
	return k, err
}

// A route's backends together list at most maxDiscovered names (and the list
// then refuses nothing); a model list stops at maxListedModels and says so.
func TestA21ModelListCaps(t *testing.T) {
	list := func(prefix string, n int) string {
		ids := make([]string, n)
		for i := range ids {
			ids[i] = fmt.Sprintf(`{"id":"%s%05d"}`, prefix, i)
		}
		return `{"data":[` + strings.Join(ids, ",") + `]}`
	}
	s, tok := a15Server(t, `{"models":[{"name":"local/*","backends":[{"url":"http://a/v1"},{"url":"http://b/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(list(r.URL.Host+"-", 6000))), nil
	})
	s.scraper.discover()
	route := s.router.Load().wildNamed("local/*")
	if ids := s.disc.get(route); len(ids) != maxDiscovered {
		t.Fatalf("listed %d", len(ids))
	}
	if _, known := s.disc.knows(route, "b-05999"); known {
		t.Fatal("a trimmed list still refuses names")
	}

	var models []string
	for i := range 6 {
		models = append(models, fmt.Sprintf(`{"name":"p%d/*","backends":[{"url":"http://h%d/v1"}]}`, i, i))
	}
	big, tok2 := a15Server(t, `{"models":[`+strings.Join(models, ",")+`]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(list("m", maxDiscovered))), nil
	})
	big.scraper.discover()
	w := a20Get(big, tok2, "/v1/models")
	var got struct{ Data []modelInfo }
	json.Unmarshal(w.Body.Bytes(), &got)
	if w.Code != 200 || len(got.Data) != maxListedModels || w.Header().Get("X-LLModelRouter-Truncated") != "60000" {
		t.Fatalf("%d, %d listed, header %q", w.Code, len(got.Data), w.Header().Get("X-LLModelRouter-Truncated"))
	}
	_ = tok
}

// L1: a cached-input price of 0 is free, not "the input price".
func TestA22FreeCachedInput(t *testing.T) {
	c := a14Cfg(t, `{"models":[{"name":"m","pricing":{"input":2,"output":8,"cached_input":0},"max_output_tokens":4096,"backends":[{"url":"http://gpu/v1"}]}]}`)
	cached := int64(1_000_000)
	r := Record{PromptTokens: 1_000_000, CachedTokens: &cached}
	if got := c.Models[0].Pricing.cost(&r); got != 0 {
		t.Fatalf("all-cached prompt cost %v", got)
	}
}

// M3: an upstream URL needs a host name and a valid port.
func TestA24URLNeedsHost(t *testing.T) {
	for u, ok := range map[string]bool{
		"http://:8000/v1": false, "http://h:0/v1": false, "http://h:99999/v1": false, "http://h:abc/v1": false, "http:///v1": false,
		"http://[::1]:8000/v1": true, "https://h/v1": true, "http://192.0.2.25:8000/v1": true, "http://h:65535": true,
	} {
		if err := checkURL(u); (err == nil) != ok {
			t.Errorf("%s: %v", u, err)
		}
	}
}

// M3: only a whole "data" field name is progress: "database: ping" isn't,
// however the reads split the line.
func TestA25DataFieldName(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for {
			io.WriteString(w, "database: ping\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	setStreamIdle(e, 1)
	t0 := time.Now()
	body, rec := streamOnce(t, e, "/v1/chat/completions")
	if time.Since(t0) > 3*time.Second || !strings.Contains(body, "upstream_stalled") {
		t.Fatalf("database: lines held off the stall: %v %q", time.Since(t0), rec.Error)
	}
}

// H1b: a key escaped inside a tool call's JSON arguments (JSON in a JSON
// string) never reaches the client.
func TestA27NestedArgumentsKey(t *testing.T) {
	secret := "sk-provider-secret-123456"
	args := `{"value":"\u0073` + secret[1:] + `","n":1}`
	enc, _ := json.Marshal(args)
	answer := `{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":` + string(enc) + `}}]},"finish_reason":"tool_calls"}]}`
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	// a whole answer with the key in its tool arguments is refused
	// (as a stream is), not masked: masking changed what the tool is
	// called with.
	if w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_credential_in_output") || strings.Contains(w.Body.String(), secret[1:]) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// L1: a client's error doesn't name the backend's address; the record does.
func TestA27ErrorHidesBackend(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu-internal.lan:8123/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code < 500 || strings.Contains(w.Body.String(), "gpu-internal") || strings.Contains(w.Body.String(), "8123") {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if rec := s.usage.fullWindow()[0]; !strings.Contains(rec.Error+rec.Backend, "gpu-internal") {
		t.Fatalf("record lost the backend: %+v", rec.Error)
	}
}

// M6: two backends of one route on one URL (other keys) have their own
// metrics names; a lone backend keeps its URL.
func TestA30BackendLabels(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"key-one-12345"},{"url":"http://gpu/v1","api_key":"key-two-12345"}]},{"name":"n","backends":[{"url":"http://other/v1"}]}]}`, a15OK)
	rt := s.router.Load()
	a, b := rt.exact["m"].Backends[0].label, rt.exact["m"].Backends[1].label
	if a == b || !strings.HasPrefix(a, "http://gpu/v1") || strings.Contains(a+b, "key-") {
		t.Fatalf("labels %q %q", a, b)
	}
	if l := rt.exact["n"].Backends[0].label; l != "http://other/v1" {
		t.Fatalf("lone backend label %q", l)
	}
}

// L1: model names can't hold control characters.
func TestA30ModelNameControls(t *testing.T) {
	for _, name := range []string{`a\rb`, `a\u0000b`, `a\u007fb`} {
		if _, err := parseConfig([]byte(`{"models":[{"name":"` + name + `","backends":[{"url":"http://gpu/v1"}]}]}`)); err == nil {
			t.Errorf("model name %s accepted", name)
		}
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"ok-name_1.2/x","backends":[{"url":"http://gpu/v1"}]}]}`)); err != nil {
		t.Fatal(err)
	}
}

// L2: the mock stops generating when its client leaves.
func TestA31MockStopsOnCancel(t *testing.T) {
	mb := newMockBackend([]string{"m"}, 200*time.Millisecond, "vllm")
	srv := httptest.NewServer(mb.handler())
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"one two three four five six seven eight nine ten"}]}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	cancel()
	resp.Body.Close()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mb.mu.Lock()
		n := mb.inflight
		mb.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the mock kept generating after the client left")
}

// H2: a client that reads a binary answer slowly doesn't make the backend
// look stalled.
func TestA32SlowBinaryClientNotStall(t *testing.T) {
	audio := strings.Repeat("ID3audio", 64) // several reads (ctxReader hands out 64 bytes at a time)
	s, tok := a15Server(t, `{"stream_idle_seconds":1,"models":[{"name":"tts","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "audio/mpeg", ctxReader{r.Context(), strings.NewReader(audio)}), nil
	})
	s.scraper = nil
	r := httptest.NewRequest("POST", "/v1/audio/speech", strings.NewReader(`{"model":"tts","input":"hello","voice":"alloy"}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	w := &slowWriter{ResponseRecorder: httptest.NewRecorder(), delay: 1500 * time.Millisecond}
	func() {
		defer func() { recover() }() // a cut-off transfer aborts the handler (http.ErrAbortHandler)
		s.routes().ServeHTTP(w, r)
	}()
	if rec := s.usage.fullWindow()[0]; rec.Error != "" {
		t.Fatalf("slow client counted as a backend failure: %q", rec.Error)
	}
	if w.Body.String() != audio {
		t.Fatalf("got %d of %d bytes", w.Body.Len(), len(audio))
	}
	if b := s.router.Load().routes[0].Backends[0]; b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("the backend was cooled down")
	}
}

// M2: an escaped "failed" status is a failed response like the plain one.
func TestA32EscapedFailedStatus(t *testing.T) {
	for _, status := range []string{`"failed"`, `"\u0066ailed"`, `"fail\u0065d"`} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_x","object":"response","status":`+status+`,"output":[],"error":{"code":"server_error","message":"boom"}}`)), nil
		})
		s.scraper = nil
		a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`)
		if rec := s.usage.fullWindow()[0]; rec.Error == "" || rec.inband != errServer {
			t.Errorf("status %s: error %q, kind %q", status, rec.Error, rec.inband)
		}
	}
}

// M5: max_request_seconds bounds the whole request, failovers included: a
// third backend doesn't get a fresh allowance once it's spent.
func TestA32RequestDeadline(t *testing.T) {
	var calls atomic.Int64
	s, tok := a15Server(t, `{"max_request_seconds":1,"models":[{"name":"m","backends":[{"url":"http://gpu-1/v1","metrics":"off"},{"url":"http://gpu-2/v1","metrics":"off"},{"url":"http://gpu-3/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		select {
		case <-time.After(600 * time.Millisecond):
		case <-r.Context().Done():
			return nil, context.Cause(r.Context())
		}
		resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"bad gateway"}}`))
		resp.StatusCode = http.StatusBadGateway
		return resp, nil
	})
	s.scraper = nil
	t0 := time.Now()
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != http.StatusGatewayTimeout || !strings.Contains(w.Body.String(), "request_timeout") {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if n := calls.Load(); n > 2 {
		t.Fatalf("%d upstream calls within a 1s request limit of 600ms attempts", n)
	}
	if el := time.Since(t0); el > 1500*time.Millisecond {
		t.Fatalf("took %s", el)
	}
	// The backend that answered 502 cools down; the one the request's own
	// limit cut off doesn't.
	cooling := 0
	for _, b := range s.router.Load().routes[0].Backends {
		if b.coolingAt(time.Now().UnixNano()) {
			cooling++
		}
	}
	if cooling > 1 {
		t.Fatalf("%d backends cooled: the request's own limit counted against one", cooling)
	}
}

// M1: max_request_seconds also bounds a slowly arriving request body.
func TestA33RequestDeadlineCoversUpload(t *testing.T) {
	s, tok := a15Server(t, `{"max_request_seconds":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	srv := httptest.NewServer(s.routes())
	defer srv.Close()
	c, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	fmt.Fprintf(c, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", tok, len(body), body[:10])
	// A few bytes now and then (each within the idle allowance), never all of it.
	go func() {
		for i := 10; i < len(body)-1; i++ {
			time.Sleep(200 * time.Millisecond)
			if _, err := c.Write([]byte{body[i]}); err != nil {
				return
			}
		}
	}()
	t0 := time.Now()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	var e struct {
		Error struct{ Code string } `json:"error"`
	}
	json.NewDecoder(resp.Body).Decode(&e)
	if resp.StatusCode != http.StatusGatewayTimeout || e.Error.Code != "request_timeout" {
		t.Fatalf("%d %q", resp.StatusCode, e.Error.Code)
	}
	if el := time.Since(t0); el > 2*time.Second {
		t.Fatalf("answered after %s", el)
	}
}

// M7: an upstream error that isn't JSON reaches the client as an OpenAI
// error with the same status.
func TestA33ErrorEnvelope(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "text/html", strings.NewReader("<html><body>Internal Server Error at /srv/app.py line 12</body></html>"))
		resp.StatusCode = http.StatusInternalServerError
		return resp, nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	var e struct {
		Error struct{ Code, Message string } `json:"error"`
	}
	if w.Code != 500 || !strings.Contains(w.Header().Get("Content-Type"), "json") || json.Unmarshal(w.Body.Bytes(), &e) != nil || e.Error.Code == "" || strings.Contains(w.Body.String(), "<html>") {
		t.Fatalf("%d %s: %s", w.Code, w.Header().Get("Content-Type"), w.Body)
	}
	// A JSON error from the backend is relayed as it is.
	s, tok = a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"context too long","type":"invalid_request_error","code":"context_length_exceeded"}}`))
		resp.StatusCode = http.StatusBadRequest
		return resp, nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 || !strings.Contains(w.Body.String(), "context_length_exceeded") {
		t.Fatalf("JSON error: %d %s", w.Code, w.Body)
	}
}

// H2: the dashboard's model editor keeps every backend setting it doesn't
// show, state_domain included (checked against BackendConfig itself, so a
// field added later can't be forgotten either).
func TestA34KeptFieldsAllBackendFields(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(src, []byte("function keptFields("))
	j := bytes.Index(src[i:], []byte("\n}\n"))
	fn := string(src[i : i+j+2])
	shown := map[string]bool{"url": true, "api_key": true, "model": true, "priority": true, "max_load": true, "max_concurrent": true, "disabled": true}
	prev := map[string]any{"url": "http://gpu/v1"}
	var want []string
	rt := reflect.TypeOf(BackendConfig{})
	for k := range rt.NumField() {
		name, _, _ := strings.Cut(rt.Field(k).Tag.Get("json"), ",")
		if name == "" || name == "-" || shown[name] {
			continue
		}
		switch rt.Field(k).Type.Kind() {
		case reflect.Slice:
			prev[name] = []string{"x"}
		case reflect.Int, reflect.Int64:
			prev[name] = 7
		default:
			prev[name] = "x"
		}
		want = append(want, name)
	}
	pj, _ := json.Marshal(prev)
	out, err := exec.Command(node, "-e", fn+`process.stdout.write(JSON.stringify(keptFields(`+string(pj)+`, "http://gpu/v1")));`).Output()
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	json.Unmarshal(out, &got)
	for _, name := range want {
		if _, ok := got[name]; !ok {
			t.Errorf("saving a model drops %s", name)
		}
	}
}

// M6: a JSON error that isn't OpenAI's shape ({"detail": ...}) reaches the
// client in that shape, with the same status.
func TestA34JSONErrorNormalized(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "application/json", strings.NewReader(`{"detail":"invalid parameter"}`))
		resp.StatusCode = http.StatusBadRequest
		return resp, nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	var e struct {
		Error *struct{ Code, Message string } `json:"error"`
	}
	if w.Code != 400 || json.Unmarshal(w.Body.Bytes(), &e) != nil || e.Error == nil || e.Error.Code == "" {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// M4: a stream cut off by max_request_seconds is a timeout, and no error on
// a 200 is ever an "ok" attempt.
func TestA36ServedOutcome(t *testing.T) {
	for e, want := range map[string]attemptOutcome{
		"request time limit: the answer was cut off 5s into the request (max_request_seconds)": outcomeTimeout,
		"upstream cancelled the response": outcomeProtocol,
		"upstream sent the backend's credential in structured output (tool-call arguments or JSON); the answer was ended": outcomeProtocol,
		"something new": outcomeProtocol,
		"":              outcomeOK,
	} {
		if got := servedOutcome(200, &Record{Error: e}, false); got != want {
			t.Errorf("%q: %s, want %s", e, got, want)
		}
	}
}

// H4: the Idempotency-Key reaching the provider is the client's, kept per
// router key: the same key gets the same value on every attempt, another
// key a different one.
func TestA37IdempotencyKeyPerKey(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	s, tokA := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		seen = append(seen, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		return a15OK(r)
	})
	s.scraper = nil
	tokB, _, err := s.keys.Add("other", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	send := func(tok string) {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		r.Header.Set("Authorization", "Bearer "+tok)
		r.Header.Set("Idempotency-Key", "submission-1")
		s.routes().ServeHTTP(httptest.NewRecorder(), r)
	}
	send(tokA)
	send(tokA)
	send(tokB)
	if len(seen) != 3 || seen[0] == "" || seen[0] == "submission-1" || seen[0] != seen[1] || seen[0] == seen[2] {
		t.Fatalf("upstream Idempotency-Keys %q: want one value per router key, not the client's", seen)
	}
}

// M4: a cap default meant for one API isn't sent to another: max_tokens
// reaches chat, not /responses.
func TestA37CapDefaultsPerEndpoint(t *testing.T) {
	var mu sync.Mutex
	bodies := map[string]map[string]json.RawMessage{}
	s, tok := a15Server(t, `{"models":[{"name":"m","defaults":{"max_tokens":100,"max_output_tokens":200},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		var b map[string]json.RawMessage
		data, _ := io.ReadAll(r.Body)
		json.Unmarshal(data, &b)
		mu.Lock()
		bodies[r.URL.Path] = b
		mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/responses") {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[]}`)), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","store":false}`)
	chat, resp := bodies["/v1/chat/completions"], bodies["/v1/responses"]
	if string(chat["max_tokens"]) != "100" || chat["max_output_tokens"] != nil {
		t.Errorf("chat body caps: max_tokens %s, max_output_tokens %s", chat["max_tokens"], chat["max_output_tokens"])
	}
	if resp["max_tokens"] != nil || string(resp["max_output_tokens"]) != "200" {
		t.Errorf("responses body caps: max_tokens %s, max_output_tokens %s", resp["max_tokens"], resp["max_output_tokens"])
	}
	if !strings.Contains(w.Header().Get("X-LLModelRouter-Applied"), "skipped default max_tokens") {
		t.Errorf("applied: %q", w.Header().Get("X-LLModelRouter-Applied"))
	}
}

// C1: an admin body that fails to decode before its end is answered at once
// and the connection closed, not drained with no read deadline.
func TestA38MalformedBodyNotDrained(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	for name, req := range map[string]string{
		"login, fixed length": "POST /admin/session HTTP/1.1\r\nHost: r\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n@",
		"login, chunked":      "POST /admin/session HTTP/1.1\r\nHost: r\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n@\r\n",
		"key create":          "POST /admin/keys HTTP/1.1\r\nHost: r\r\nAuthorization: Bearer " + adminKey + "\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"name\":@",
	} {
		t.Run(name, func(t *testing.T) {
			conn, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err := io.WriteString(conn, req); err != nil {
				t.Fatal(err)
			}
			// The rest of the body never comes.
			conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			br := bufio.NewReader(conn)
			resp, err := http.ReadResponse(br, nil)
			if err != nil {
				t.Fatalf("no answer to a stalled malformed body: %v", err)
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 400 || !resp.Close {
				t.Fatalf("%d, close=%v; want 400 and the connection closed", resp.StatusCode, resp.Close)
			}
			if _, err := br.ReadByte(); err != io.EOF {
				t.Fatalf("the connection stayed open: %v", err)
			}
		})
	}
}

// M1: defaults and overrides only go to endpoints that read them.
func TestA38ParamsPerEndpoint(t *testing.T) {
	defaults := map[string]json.RawMessage{"max_completion_tokens": json.RawMessage(`10`), "max_output_tokens": json.RawMessage(`20`), "max_tokens": json.RawMessage(`30`), "n": json.RawMessage(`2`)}
	want := map[string][]string{
		"/chat/completions": {"max_completion_tokens", "max_tokens", "n"},
		"/completions":      {"max_tokens", "n"},
		"/responses":        {"max_output_tokens"},
	}
	for endpoint, keys := range want {
		for _, overrides := range []bool{false, true} {
			req := map[string]json.RawMessage{"model": json.RawMessage(`"m"`)}
			if overrides {
				applyParams(req, endpoint, nil, defaults)
			} else {
				applyParams(req, endpoint, defaults, nil)
			}
			got := []string{}
			for _, k := range []string{"max_completion_tokens", "max_output_tokens", "max_tokens", "n"} {
				if _, ok := req[k]; ok {
					got = append(got, k)
				}
			}
			if endpoint == "/chat/completions" {
				// Chat's two spellings are one cap: a
				// default's first (sorted) spelling fills it and the other
				// yields; an override's last replaces the first.
				keys = map[bool][]string{false: {"max_completion_tokens", "n"}, true: {"max_tokens", "n"}}[overrides]
			}
			if strings.Join(got, ",") != strings.Join(keys, ",") {
				t.Errorf("%s (overrides=%v): sent %v, want %v", endpoint, overrides, got, keys)
			}
		}
	}
	// The model's ceiling still caps legacy completions, in max_tokens.
	s, tok := a15Server(t, `{"models":[{"name":"m","max_output_tokens":50,"defaults":{"max_completion_tokens":10},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "max_completion_tokens") || !strings.Contains(string(b), `"max_tokens":50`) {
			return nil, fmt.Errorf("sent %s", b)
		}
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"text":"ok","finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":"hi"}`); w.Code != 200 {
		t.Fatalf("completions: %d %s", w.Code, w.Body)
	}
}

// M5: a request a forced shutdown cancels is recorded and answered as the
// router's doing (503), not the client's (499): waiting for headers, and
// waiting in the queue.
func TestA38ShutdownNotClientGone(t *testing.T) {
	block := func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	run := func(s *Server, tok string) *httptest.ResponseRecorder {
		ctx, cancel := context.WithCancelCause(context.Background())
		time.AfterFunc(100*time.Millisecond, func() { cancel(errShutdown) })
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
		r.Header.Set("Authorization", "Bearer "+tok)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		return w
	}
	t.Run("waiting for headers", func(t *testing.T) {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, block)
		s.scraper = nil
		if w := run(s, tok); w.Code != 503 || !strings.Contains(w.Body.String(), "router_shutting_down") {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
	})
	t.Run("queued", func(t *testing.T) {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":1}]}]}`, block)
		s.scraper = nil
		// One request holds the only slot until the test ends.
		hold, release := context.WithCancel(context.Background())
		defer release()
		started := make(chan struct{})
		go func() {
			r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)).WithContext(hold)
			r.Header.Set("Authorization", "Bearer "+tok)
			r.Header.Set("Content-Type", "application/json")
			close(started)
			s.routes().ServeHTTP(httptest.NewRecorder(), r)
		}()
		<-started
		deadline := time.Now().Add(2 * time.Second)
		for s.active.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		if w := run(s, tok); w.Code != 503 || !strings.Contains(w.Body.String(), "router_shutting_down") {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
	})
}

// M6: a key or config change that couldn't be saved is a 500, not a 400 or
// a 404 (a failed revocation leaves the key working).
func TestA38StorageErrorsAre500(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	if r, b := e.do(t, "POST", "/admin/keys", adminKey, `{"name":"bob"}`); r.StatusCode != 201 {
		t.Fatalf("create: %d %s", r.StatusCode, b)
	}
	keysDir := filepath.Dir(e.s.keys.path)
	cfgDir := filepath.Dir(e.s.cfgPath)
	for _, d := range []string{keysDir, cfgDir} {
		if err := os.Chmod(d, 0o500); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { os.Chmod(keysDir, 0o700); os.Chmod(cfgDir, 0o700) })
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"DELETE", "/admin/keys/bob", "", 500},
		{"DELETE", "/admin/keys/nobody", "", 404},
		{"PATCH", "/admin/keys/bob", `{"rpm":5}`, 500},
		{"PATCH", "/admin/keys/bob", `{"rpm":-1}`, 400},
		{"POST", "/admin/keys", `{"name":"carol"}`, 500},
		{"PUT", "/admin/config", `{"cooldown_seconds":45}`, 500},
	} {
		r, b := e.do(t, c.method, c.path, adminKey, c.body)
		if r.StatusCode != c.want {
			t.Errorf("%s %s %s: %d, want %d: %s", c.method, c.path, c.body, r.StatusCode, c.want, b)
		}
	}
	if len(e.s.keys.List()) != 2 {
		t.Fatalf("the failed revocation changed the live keys: %d", len(e.s.keys.List()))
	}
}

// M7: upstream response headers are bounded.
func TestA38UpstreamHeaderLimit(t *testing.T) {
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Big", strings.Repeat("a", 2<<20))
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(big.Close)
	e := newTestEnv(t, oneBackend("m", big.URL, ""))
	if r, b := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); r.StatusCode == 200 {
		t.Fatalf("a 2 MB response header was accepted: %s", b)
	}
}

// H1: two exact routes on one server and key that don't pin a model serve
// different models: one's missing model doesn't mark, cool or un-ready the
// other, and the other's success doesn't clear it.
func TestA40ModelStatePerDeployment(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"deleted","backends":[{"url":"http://gpu/v1"}]},{"name":"working","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" {
			return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"id":"working"}]}`)), nil
		}
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), `"deleted"`) {
			resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"The model `+"`deleted`"+` does not exist","code":"model_not_found"}}`))
			resp.StatusCode = 404
			return resp, nil
		}
		return a15OK(r)
	})
	s.scraper.tick(true)
	chat := func(m string) int {
		return a14Request(s, tok, "/v1/chat/completions", `{"model":"`+m+`","messages":[{"role":"user","content":"hi"}]}`).Code
	}
	if chat("working") != 200 || chat("deleted") != 404 {
		t.Fatal("setup")
	}
	rt := s.router.Load()
	w, d := rt.exact["working"].Backends[0], rt.exact["deleted"].Backends[0]
	if w.Backend == d.Backend {
		t.Fatal("two models share one deployment")
	}
	if w.modelMissing.Load() || w.coolingAt(time.Now().UnixNano()) {
		t.Fatal("the working model was marked by the other's 404")
	}
	if chat("working") != 200 || !d.modelMissing.Load() {
		t.Fatal("the working model's success cleared the other's mark")
	}
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, httptest.NewRequest("GET", "/ready", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"models_ready":1`) {
		t.Fatalf("ready: %d %s", rec.Code, rec.Body)
	}
	// The server's health and capacity stay shared.
	if w.eng.Load() != d.eng.Load() || w.seat != d.seat {
		t.Fatal("server state split")
	}
}

// M2: rechecking many deployments runs a bounded number of workers, not one
// goroutine per deployment.
func TestA40RecheckBounded(t *testing.T) {
	var models []string
	for i := range 100 {
		models = append(models, fmt.Sprintf(`{"name":"m%d","backends":[{"url":"http://gpu/v1","model":"u%d","check_model":false}]}`, i, i))
	}
	release := make(chan struct{})
	s, _ := a15Server(t, `{"models":[`+strings.Join(models, ",")+`]}`, func(r *http.Request) (*http.Response, error) {
		<-release
		return a14Response(r, "application/json", strings.NewReader(`{"data":[]}`)), nil
	})
	for _, r := range s.router.Load().routes {
		r.Backends[0].modelMissing.Store(true)
	}
	s.scraper.recheckMissing(false)
	time.Sleep(100 * time.Millisecond)
	buf := make([]byte, 1<<22)
	n := runtime.Stack(buf, true)
	running := strings.Count(string(buf[:n]), "(*Scraper).checkListed(")
	close(release)
	if running > cap(checkGate) {
		t.Fatalf("%d checks running at once", running)
	}
	s.scraper.recheckMissing(true) // the next round waits for nothing stuck
}

// H3: a repeated control field ("response" twice) is invalid, not merged
// into a false terminal event.
func TestA42RepeatedFieldInvalid(t *testing.T) {
	var o streamObserver
	o.endpoint = "/responses"
	o.event([]byte("data: " + `{"type":"response.completed","response":{"status":"completed","output":[]},"response":{}}` + "\n\n"))
	if o.done || o.terminal || o.invalid != 1 {
		t.Fatalf("done=%v terminal=%v invalid=%d", o.done, o.terminal, o.invalid)
	}
	var c sseChunk
	if !rawjson.Inexact([]byte(`{"type":"a","type":"b"}`), &c) {
		t.Fatal("a repeated type accepted")
	}
	if rawjson.Inexact([]byte(`{"type":"a","extension":1,"extension":2}`), &c) {
		t.Fatal("a repeated unknown field refused")
	}
}

// M2: Window copies outside the usage lock; Record and Window run together
// (meaningful under -race).
func TestA42WindowConcurrent(t *testing.T) {
	u, err := openUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 2000 {
				u.Record(Record{ID: string(rune('a' + g)), Time: time.Now().UTC(), Model: "m", TotalTokens: int64(i)})
			}
		}()
	}
	for range 50 {
		if w := u.Window(); len(w) > 8000 {
			t.Fatalf("%d records", len(w))
		}
	}
	wg.Wait()
	if n := len(u.Window()); n != 8000 {
		t.Fatalf("window has %d records, want 8000", n)
	}
}

// L1: a chunked dismiss body (restore) is read, not ignored.
func TestA43ChunkedDismissBody(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	post := func(body string, length int64) int {
		req := httptest.NewRequest("POST", "/admin/insights/x/dismiss", strings.NewReader(body))
		req.ContentLength = length
		req.Header.Set("Authorization", "Bearer "+adminKey)
		w := httptest.NewRecorder()
		e.s.routes().ServeHTTP(w, req)
		return w.Code
	}
	if c := post("", 0); c != 200 || !e.s.insightStore.dismissed("x", time.Now()) {
		t.Fatalf("snooze: %d", c)
	}
	if c := post(`{"restore":true}`, -1); c != 200 || e.s.insightStore.dismissed("x", time.Now()) {
		t.Fatalf("chunked restore: %d, still snoozed=%v", c, e.s.insightStore.dismissed("x", time.Now()))
	}
	if c := post(`{bad`, -1); c != 400 {
		t.Fatalf("chunked invalid body: %d", c)
	}
}

// L1: outcomes and advice follow the failure class, not the wording; old
// records without one are still read by their wording.
func TestA44TypedFailureClass(t *testing.T) {
	for _, c := range []struct {
		class string
		want  attemptOutcome
	}{
		{failClientGone, outcomeClientGone}, {failTimeout, outcomeTimeout}, {failHeaderTimeout, outcomeTimeout},
		{failRouter, outcomeRouter}, {failTransport, outcomeTransport}, {failProtocol, outcomeProtocol},
	} {
		rec := &Record{}
		rec.failed(c.class, "reworded: something else entirely")
		if got := servedOutcome(200, rec, false); got != c.want {
			t.Errorf("%s: %v, want %v", c.class, got, c.want)
		}
	}
	rec := &Record{}
	rec.failed(failStalled, "reworded")
	if got := servedOutcome(200, rec, true); got != outcomeStalled {
		t.Errorf("stalled: %v", got)
	}
	if !isHeaderTimeout(project(&Record{Error: "the backend took too long", Fail: failHeaderTimeout})) {
		t.Error("typed header timeout missed")
	}
	// Records from earlier builds.
	for msg, want := range map[string]string{
		"client disconnected":                               failClientGone,
		"upstream timeout: no response within 10m":          failHeaderTimeout,
		"timeout awaiting response headers":                 failHeaderTimeout,
		"upstream error: boom":                              failUpstream,
		"upstream stalled: no data for 5m0s":                failStalled,
		"prompt too large: ~9 tokens > max_prompt_tokens 8": failPromptLimit,
	} {
		if got := (&Record{Error: msg}).failClass(); got != want {
			t.Errorf("legacy %q: %q, want %q", msg, got, want)
		}
	}
	// A class without an error isn't kept; an unknown one isn't stored.
	r := Record{Fail: failTimeout}
	boundRecord(&r)
	if r.Fail != "" {
		t.Error("class kept without an error")
	}
	r = Record{Error: "x", Fail: "made-up"}
	boundRecord(&r)
	if r.Fail != "" {
		t.Error("unknown class stored")
	}
}

// H1: a key written with JSON escapes inside tool arguments (or JSON-mode
// content), split at any point across fragments, never reaches the client
// whole: the answer is ended instead.
func TestA45EscapedFragmentKey(t *testing.T) {
	const secret = "sk-provider-secret-123456"
	esc := func(s string) string { // every character as a 4-digit escape
		var b strings.Builder
		for _, r := range s {
			fmt.Fprintf(&b, "BSu%04x", r)
		}
		return strings.ReplaceAll(b.String(), "BS", "BACKSLASH")
	}
	inner := map[string]string{
		"first char":  `{"value":"BACKSLASHu0073` + secret[1:] + `","n":1}`,
		"middle char": `{"value":"sk-provider-BACKSLASHu0073ecret-123456"}`,
		"all escaped": `{"value":"` + esc(secret) + `"}`,
		"nested json": `{"a":"{BACKSLASH"vBACKSLASH":BACKSLASH"BACKSLASHBACKSLASHu0073` + secret[1:] + `BACKSLASH"}"}`,
	}
	for name, args := range inner {
		args = strings.ReplaceAll(args, "BACKSLASH", "BS1")
		args = strings.ReplaceAll(args, "BS1", string(rune(92)))
		for split := 1; split < len(args); split++ {
			stream := a45ToolEvent(0, args[:split]) + a45ToolEvent(0, args[split:]) +
				"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
			s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
				return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
			})
			s.scraper = nil
			w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
			if a45Leaked(w.Body.String(), secret) {
				t.Fatalf("%s, split %d: the client decoded the key: %s", name, split, w.Body)
			}
		}
	}
	// Two tool calls interleaved, each holding half its own escaped text:
	// only the one with the key is cut, and the answer ends.
	key2 := "sk-other-key-abcdefghij"
	g := newSplitGuard(key2)
	a := `{"x":"` + string(rune(92)) + `u0073k-other-`
	b := `key-abcdefghij"}`
	for _, ev := range []string{a45ToolEvent(0, a), a45ToolEvent(1, `{"y":"sk-`), a45ToolEvent(0, b)} {
		data, _ := sse.Data([]byte(ev))
		if _, drop := g.check(data); drop {
			if !structured(g.cutIn) {
				t.Fatalf("cut in %q", g.cutIn)
			}
			return
		}
	}
	t.Fatal("interleaved escaped key not caught")
}

// H2: a stream accepted (200) and then abandoned before any content is
// charged its prompt, estimated, not recorded as zero work.
func TestA45PrefillCancelCharged(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	role := `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}` + "\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","max_output_tokens":100,"backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", &a45CancelReader{strings.NewReader(role), cancel}), nil
	})
	s.scraper = nil
	k := s.keys.Lookup(tok)
	if _, err := s.keys.Update(k.ID, func(k *Key) error { k.DailyTokens = 1000; return nil }); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"`+strings.Repeat("x", 800)+`"}]}`)).WithContext(ctx)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+tok)
	s.routes().ServeHTTP(httptest.NewRecorder(), r)
	rec := s.usage.Recent(1)[0]
	used, _ := s.usage.KeyTokens(k.ID, time.Now())
	if rec.TotalTokens < 100 || !rec.Estimated || used < 100 {
		t.Fatalf("abandoned stream not charged: total=%d estimated=%v used=%d", rec.TotalTokens, rec.Estimated, used)
	}
	if left := s.holds.get(k.ID); left != 0 {
		t.Fatalf("hold left: %d", left)
	}
}

// M4: the advisor's copy of the window is compact (well under half a full
// record each), and gives the same advice (the advisor tests run on it).
func TestA45CompactWindow(t *testing.T) {
	if full, compact := unsafe.Sizeof(Record{}), unsafe.Sizeof(advRec{}); compact*2 > full {
		t.Fatalf("advRec is %d bytes, Record %d", compact, full)
	}
	u := &Usage{}
	now := time.Now()
	for range 1000 {
		u.window.push(Record{Time: now, KeyID: "k", Model: "m", User: "u", Error: "e", Fail: failTimeout, Status: 504}, now.Add(-windowSpan))
	}
	w := u.Window()
	if len(w) != 1000 || w[0].failClass() != failTimeout || w[0].Status != 504 {
		t.Fatalf("%d records, %+v", len(w), w[0])
	}
}

// a45ToolEvent is a chat chunk carrying one fragment of tool call idx's
// arguments.
func a45ToolEvent(idx int, args string) string {
	fn := map[string]any{"arguments": args}
	tc := map[string]any{"index": idx, "function": fn}
	b, _ := json.Marshal(map[string]any{"id": "c", "object": "chat.completion.chunk", "created": 1800000000, "model": "up",
		"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"tool_calls": []any{tc}}}}})
	return "data: " + string(b) + "\n\n"
}

type a45CancelReader struct {
	src    *strings.Reader
	cancel context.CancelFunc
}

func (a *a45CancelReader) Read(p []byte) (int, error) {
	n, err := a.src.Read(p)
	if n == 0 {
		a.cancel()
		return 0, context.Canceled
	}
	return n, err
}

// M4: a 500 that says the request was at fault doesn't cool the
// deployment; plain 500s still do.
func TestA46RequestFault500(t *testing.T) {
	for _, c := range []struct {
		body  string
		cools bool
	}{
		{`{"error":{"type":"invalid_request_error","code":"unsupported_tool","message":"The tool schema is not supported."}}`, false},
		{`{"object":"error","type":"BadRequestError","message":"bad template","code":400}`, false},
		{`{"error":{"type":"server_error","message":"engine crashed"}}`, true},
		{`Internal Server Error`, true},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up"}]}]}`, func(r *http.Request) (*http.Response, error) {
			rsp := a14Response(r, "application/json", strings.NewReader(c.body))
			rsp.StatusCode = 500
			return rsp, nil
		})
		s.scraper = nil
		for range int(fiveHundredRun) {
			a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		}
		b := s.router.Load().exact["m"].Backends[0]
		if cooling := b.coolingAt(time.Now().UnixNano()); cooling != c.cools {
			t.Errorf("%s: cooling %v, want %v", c.body, cooling, c.cools)
		}
	}
}

// L2: a key hash written in uppercase still matches its token, and case
// variants of one hash are duplicates.
func TestA48UppercaseKeyHash(t *testing.T) {
	const token = "sk-mr-fictional-token"
	k := &Key{ID: "k", Name: "probe", Hash: strings.ToUpper(hashToken(token))}
	if err := validateKeys([]*Key{k}); err != nil {
		t.Fatal(err)
	}
	ks := &KeyStore{}
	ks.publish([]*Key{k}, time.Now(), [32]byte{})
	if ks.Lookup(token) == nil {
		t.Fatal("uppercase hash doesn't authenticate")
	}
	k2 := &Key{ID: "k2", Name: "probe2", Hash: hashToken(token)}
	if err := validateKeys([]*Key{k, k2}); err == nil {
		t.Fatal("case variants of one hash accepted as two keys")
	}
}

// M7: output that costs money needs a ceiling, so no request is unbounded.
func TestAudit50PricedModelNeedsCeiling(t *testing.T) {
	model := func(extra string) []byte {
		return []byte(`{"models":[{"name":"m",` + extra + `"backends":[{"url":"http://gpu/v1"}]}]}`)
	}
	_, err := parseConfig(model(`"pricing":{"input":2,"output":8},`))
	if err == nil || !strings.Contains(err.Error(), "max_output_tokens") {
		t.Fatalf("priced model without a ceiling: %v", err)
	}
	for _, ok := range []string{
		`"pricing":{"input":2,"output":8},"max_output_tokens":4096,`,
		`"pricing":{"input":0.02,"output":0},`, // embeddings: no output to bound
		``,
	} {
		if _, err := parseConfig(model(ok)); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
}

func TestAudit52ErrorClassNamesTheParameter(t *testing.T) {
	for msg, want := range map[string]string{
		"Unsupported value: 'reasoning_effort' does not support 'minimal' with this model.": "[class] parameter not supported: reasoning_effort",
		"reasoning_effort must be one of low, medium, high for patient John Smith":          "[class] backend error naming reasoning_effort (text withheld: error_detail class)",
		"thinking budget out of range: chat_template_kwargs.enable_thinking":                "[class] backend error naming enable_thinking, chat_template_kwargs, thinking (text withheld: error_detail class)",
		"Extra inputs are not permitted: top_k":                                             "[class] parameter not supported: top_k",
		"this model doesn't support tools and tool_choice":                                  "[class] parameter not supported: tool_choice, tools",
		"my stools and retools are fine, Alice":                                             "[class] backend error (text withheld: error_detail class)",
		"something broke for alice@example.com":                                             "[class] backend error (text withheld: error_detail class)",
		"Context size has been exceeded (max_tokens 9000)":                                  "[class] context size exceeded",
		"": "",
	} {
		if got := errDetail("class", msg); got != want {
			t.Errorf("%q:\n got %q\nwant %q", msg, got, want)
		}
	}
	if got := errDetail("summary", "reasoning_effort bad"); got != "reasoning_effort bad" {
		t.Errorf("summary mode changed the text: %q", got)
	}
	// Whatever the text, a class holds only fixed words and listed names.
	got := errDetail("class", "unsupported: reasoning_effort=SECRET-PROMPT-TEXT temperature top_p seed logprobs")
	if strings.Contains(got, "SECRET") || strings.Count(got, ",") > 2 {
		t.Errorf("class leaks or lists too much: %q", got)
	}
	if title, _ := backendErrorHint(errDetail("class", "Unsupported value: reasoning_effort")); !strings.Contains(title, "parameter") {
		t.Errorf("the Advisor no longer recognises the class: %q", title)
	}
}

// H3: a client that stops reading holds the request (and its backend's
// slot) only until the request's time limit and a short grace, not a
// minute past it.
func TestAudit54BlockedWriteEndsWithRequest(t *testing.T) {
	s, tok := a15Server(t, `{"max_request_seconds":1,"max_generation_seconds":30,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":1}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			pr, pw := io.Pipe()
			go func() {
				pw.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"))
				<-r.Context().Done()
				pw.CloseWithError(r.Context().Err())
			}()
			return a14Response(r, "text/event-stream", pr), nil
		})
	s.scraper = nil
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", "application/json")
	start := time.Now()
	s.routes().ServeHTTP(&slowClient{header: http.Header{}}, r)
	if d := time.Since(start); d > 8*time.Second {
		t.Fatalf("the handler was held %v by a client that stopped reading", d)
	}
	if n := s.router.Load().exact["m"].Backends[0].inflight.Load(); n != 0 {
		t.Fatalf("%d slots still held", n)
	}
}

// L3: a body-log listing that skips rows says so.
func TestAudit54BodyListPartial(t *testing.T) {
	const admin = "sk-admin-a54-1234567890"
	s, _ := a15Server(t, `{"admin_key":"`+admin+`","models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	os.MkdirAll(s.bodies.dir, 0o700)
	day := filepath.Join(s.bodies.dir, time.Now().UTC().Format("2006-01-02")+".jsonl")
	if err := os.WriteFile(day, []byte(`{"id":"b1","ts":"2026-10-14T00:00:00Z","user":"u","model":"m"}`+"\n{broken\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	list := func() map[string]any {
		r := httptest.NewRequest("GET", "/admin/bodies", nil)
		r.Header.Set("Authorization", "Bearer "+admin)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		var res map[string]any
		json.Unmarshal(w.Body.Bytes(), &res)
		return res
	}
	if res := list(); res["partial"] != true || len(res["entries"].([]any)) != 1 {
		t.Fatalf("broken row: %v", res)
	}
	os.WriteFile(day, []byte(`{"id":"b1","ts":"2026-10-14T00:00:00Z","user":"u","model":"m"}`+"\n"), 0o600)
	if res := list(); res["partial"] != nil {
		t.Fatalf("clean file: %v", res)
	}
}

// slowClient is a client that stops reading: a write blocks until its
// write deadline passes, as on a real connection.
type slowClient struct {
	header http.Header
	mu     sync.Mutex
	dl     time.Time
	code   int
}

func (c *slowClient) Header() http.Header { return c.header }

func (c *slowClient) WriteHeader(code int) { c.code = code }

func (c *slowClient) Flush() {}

func (c *slowClient) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.dl = t
	c.mu.Unlock()
	return nil
}

func (c *slowClient) Write(p []byte) (int, error) {
	for {
		c.mu.Lock()
		dl := c.dl
		c.mu.Unlock()
		if !dl.IsZero() && time.Now().After(dl) {
			return 0, os.ErrDeadlineExceeded
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// M5: images and transcriptions count the model's request_tokens when the
// backend reports no usage; keys with quotas can't use them without it.
func TestAudit55RequestTokens(t *testing.T) {
	var calls int
	usage := ""
	s, free := a15Server(t, `{"models":[
		{"name":"img","request_tokens":1000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"raw","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			calls++
			return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"aGk="},{"b64_json":"aGk="}]`+usage+`}`)), nil
		})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	// No request_tokens: refused for a quota key, before anything is sent.
	if w := a14Request(s, tok, "/v1/images/generations", `{"model":"raw","prompt":"a cat"}`); w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "quota_unmetered") || calls != 0 {
		t.Fatalf("unmetered model, quota key: %d %s (%d calls)", w.Code, w.Body.String(), calls)
	}
	// A key without quotas is unaffected. (The backend answers two images:
	// asked for, an image count is checked against n.)
	if w := a14Request(s, free, "/v1/images/generations", `{"model":"raw","prompt":"a cat","n":2}`); w.Code != 200 {
		t.Fatalf("unmetered model, free key: %d", w.Code)
	}
	// request_tokens per image, when no usage comes back.
	if w := a14Request(s, tok, "/v1/images/generations", `{"model":"img","prompt":"a cat","n":2}`); w.Code != 200 {
		t.Fatalf("metered: %d %s", w.Code, w.Body.String())
	}
	rec := s.usage.Recent(1)[0]
	if rec.TotalTokens != 2000 || !rec.RequestCharged || !rec.Estimated {
		t.Fatalf("2 images at 1000: total=%d request_charged=%v", rec.TotalTokens, rec.RequestCharged)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != 2000 {
		t.Fatalf("quota charged %d", today)
	}
	// Reported usage wins.
	usage = `,"usage":{"input_tokens":10,"output_tokens":300,"total_tokens":310}`
	a14Request(s, tok, "/v1/images/generations", `{"model":"img","prompt":"a cat","n":2}`)
	if rec := s.usage.Recent(1)[0]; rec.TotalTokens != 310 || rec.RequestCharged {
		t.Fatalf("reported usage: total=%d request_charged=%v", rec.TotalTokens, rec.RequestCharged)
	}
	// A quota smaller than the charge is told so.
	tok2, _, _ := s.keys.AddWith(Key{Name: "tiny", DailyTokens: 500})
	if w := a14Request(s, tok2, "/v1/images/generations", `{"model":"img","prompt":"a cat"}`); w.Code != 400 || !strings.Contains(w.Body.String(), "quota_too_small") {
		t.Fatalf("tiny quota: %d %s", w.Code, w.Body.String())
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"m","request_tokens":-1,"backends":[{"url":"http://gpu/v1"}]}]}`)); err == nil {
		t.Fatal("negative request_tokens accepted")
	}
}

// M5: stored sizes survive a restart, and a conversation is sized too.
func TestAudit56StoredSizesSaved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state-owners.json")
	o := openStateOwners(path)
	// The backend created conv_1 for this request: its turn there (only a turn's own answer sizes a conversation).
	var turn turnRef
	o.recordResponse([]byte(`{"id":"resp_1","conversation":{"id":"conv_1"},"usage":{"total_tokens":4000}}`), "d", "k", &turn)
	o.endTurn(turn)
	o.Close()
	o2 := openStateOwners(path)
	defer o2.Close()
	if o2.sizeOf("d", "resp_1") != 4000 || o2.sizeOf("d", "conv_1") != 4000 {
		t.Fatalf("after restart: response %d, conversation %d", o2.sizeOf("d", "resp_1"), o2.sizeOf("d", "conv_1"))
	}
}

// L1: the request detail names its timings for what they are.
func TestAudit58TimingLabels(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	script := "const fmtMs = (ms) => ms + \"ms\";\n" + a57JS(t, src, "function timingText(") +
		`process.stdout.write(timingText({ first_byte_ms: 10, ttft_ms: 5000, latency_ms: 6000, queue_ms: 3 }));`
	out, err := exec.Command(node, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if want := "first event 10ms · first token 5000ms · total 6000ms · queued 3ms"; string(out) != want {
		t.Fatalf("got %q, want %q", out, want)
	}
}

// M3: common completion fields of the wrong type make a broken answer.
func TestAudit59CompletionFieldTypes(t *testing.T) {
	good := `{"id":"c1","object":"chat.completion","created":1,"choices":[{"index":0,"message":{"content":"x"},"finish_reason":"stop"}]}`
	if !answerShape([]byte(good), "/chat/completions", false, 0) {
		t.Fatal("a good answer refused")
	}
	for _, bad := range []string{
		`{"id":5,"choices":[{"index":0,"message":{"content":"x"}}]}`,
		`{"object":7,"choices":[{"index":0,"message":{"content":"x"}}]}`,
		`{"created":"yesterday","choices":[{"index":0,"message":{"content":"x"}}]}`,
		`{"choices":[{"index":0,"message":{"content":"x"},"finish_reason":7}]}`,
	} {
		if answerShape([]byte(bad), "/chat/completions", false, 0) {
			t.Errorf("accepted %s", bad)
		}
	}
	if !answerShape([]byte(`{"choices":[{"index":0,"message":{"content":"x"},"finish_reason":null}]}`), "/chat/completions", false, 0) {
		t.Error("a null finish_reason refused")
	}
}

// M4: replay remembers a bounded window of transactions, and still counts a
// retried record once.
func TestAudit59TxWindowBounded(t *testing.T) {
	w := newTxWindow(3)
	for _, tx := range []string{"a", "b", "c", "d"} {
		if !w.add(tx) {
			t.Fatalf("%s seen as a repeat", tx)
		}
	}
	if w.add("d") {
		t.Fatal("a repeat within the window counted twice")
	}
	if len(w.set) != 3 || len(w.ring) != 3 {
		t.Fatalf("window holds %d/%d, want 3", len(w.set), len(w.ring))
	}
	if !w.add("a") {
		t.Fatal("the oldest wasn't forgotten")
	}
}

// L2: a model outside the key's allowlist is answered exactly like one
// that doesn't exist.
func TestAudit59ForbiddenModelLooksUnknown(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"public","backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"secret","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	tok, _, _ := s.keys.AddWith(Key{Name: "narrow", Models: []string{"public"}})
	answer := func(model string) (int, string) {
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"`+model+`","messages":[]}`)
		return w.Code, strings.ReplaceAll(w.Body.String(), model, "X")
	}
	c1, b1 := answer("secret")
	c2, b2 := answer("nonexistent")
	if c1 != http.StatusNotFound || c1 != c2 || b1 != b2 {
		t.Fatalf("forbidden %d %s; unknown %d %s", c1, b1, c2, b2)
	}
}

// H1: a transport error quoting what the backend sent (a malformed status
// line) keeps those bytes out of the answer and the record under the
// default error_detail "class"; "summary" keeps them, by choice.
func TestAudit60TransportErrorPrivacy(t *testing.T) {
	const sentinel = "PATIENT_RECORD_PRIVATE_SENTINEL"
	for _, mode := range []string{"", "summary"} {
		cfg := `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`
		if mode != "" {
			cfg = `{"error_detail":"` + mode + `",` + cfg[1:]
		}
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("malformed HTTP response %q", sentinel)
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`)
		s.usage.flush(t.Context())
		recs, _, _ := s.usage.SearchErr(searchQuery{Limit: 5})
		var stored string
		for _, r := range recs {
			stored += r.Error
			for _, at := range r.AttemptLog {
				stored += at.Error
			}
		}
		leaked := strings.Contains(w.Body.String(), sentinel) || strings.Contains(stored, sentinel)
		switch {
		case mode == "" && leaked:
			t.Fatalf("class mode leaked the backend's bytes: answer %s; record %q", w.Body.String(), stored)
		case mode == "" && !strings.Contains(stored, "malformed or broken HTTP response"):
			t.Fatalf("class mode lost the kind of failure: %q", stored)
		case mode == "summary" && !strings.Contains(stored, sentinel):
			t.Fatalf("summary mode dropped the detail it opts into: %q", stored)
		}
	}
	// The kind is read from the error's type, not its text.
	if got := upstreamErr("class", &url.Error{Op: "Post", URL: "http://gpu/v1/chat/completions?x=1", Err: io.ErrUnexpectedEOF}); got != "Post http://gpu/v1/chat/completions: connection closed early" {
		t.Fatalf("got %q", got)
	}
}

// M1: wrong types in common completion fields make a broken answer.
func TestAudit60MoreCompletionFieldTypes(t *testing.T) {
	for _, bad := range []string{
		`{"model":{},"choices":[{"index":0,"message":{"content":"ok"}}]}`,
		`{"choices":[{"index":0,"message":{"role":7,"content":"ok"}}]}`,
		`{"choices":[{"index":0,"message":{"content":"ok","refusal":{}}}]}`,
	} {
		if answerShape([]byte(bad), "/chat/completions", false, 0) {
			t.Errorf("accepted %s", bad)
		}
	}
	if !answerShape([]byte(`{"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok","refusal":null}}]}`), "/chat/completions", false, 0) {
		t.Error("a good answer refused")
	}
}

// L1: a model id no request could name doesn't exist for /v1/models either.
func TestAudit61LongModelID(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"alias/*","backends":[{"url":"http://gpu/v1","model":"fixed","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	id := "alias/" + strings.Repeat("x", 300)
	r, _ := http.NewRequest("GET", "/v1/models/"+id, nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	w := a61Record(s, r)
	if w != 404 {
		t.Fatalf("a %d-byte id: %d", len(id), w)
	}
	r, _ = http.NewRequest("GET", "/v1/models/alias/short", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	if w := a61Record(s, r); w != 200 {
		t.Fatalf("a short id: %d", w)
	}
}

func a61Record(s *Server, r *http.Request) int {
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w.Code
}

// M1: a request error (400, 422) answering a cooling backend's probe shows
// the server reachable, not generation working: it stays cooling. A success
// ends it.
func TestAudit62RequestErrorKeepsCooldown(t *testing.T) {
	for _, code := range []int{400, 404, 422} {
		b := &Backend{}
		b.markFailed("stalled", 30*time.Second)
		b.noteAnswer(code, "", 30*time.Second, b.epoch.Load())
		if !b.coolingAt(time.Now().UnixNano()) {
			t.Errorf("a %d ended the cooldown", code)
		}
		b.noteAnswer(200, "", 30*time.Second, b.epoch.Load())
		if b.coolingAt(time.Now().UnixNano()) {
			t.Errorf("a success after the %d didn't end it", code)
		}
	}
}

// M2: a Responses answer, or the response a terminal event carries, with an
// id, object, model or created_at of the wrong type is broken.
func TestAudit62ResponseIdentity(t *testing.T) {
	for _, bad := range []string{
		`{"id":{},"status":"completed","output":[]}`,
		`{"model":42,"status":"completed","output":[]}`,
		`{"object":7,"status":"completed","output":[]}`,
		`{"created_at":"today","status":"completed","output":[]}`,
	} {
		if answerShape([]byte(bad), "/responses", false, 0) {
			t.Errorf("buffered: accepted %s", bad)
		}
		o := streamObserver{endpoint: "/responses"}
		o.event([]byte(`data: {"type":"response.completed","response":` + bad + "}\n\n"))
		if o.invalid == 0 || o.done {
			t.Errorf("stream: %s invalid=%d done=%v", bad, o.invalid, o.done)
		}
	}
	good := `{"id":"resp_1","object":"response","created_at":1,"model":"m","status":"completed","output":[]}`
	if !answerShape([]byte(good), "/responses", false, 0) {
		t.Error("a good answer refused")
	}
	o := streamObserver{endpoint: "/responses"}
	o.event([]byte(`data: {"type":"response.completed","response":` + good + "}\n\n"))
	if o.invalid != 0 || !o.done {
		t.Errorf("a good terminal event: invalid=%d done=%v", o.invalid, o.done)
	}
}

// H1, at dispatch: claimTurn refuses a busy or changed conversation when
// its size protects something; unprotected, it claims it anyway.
func TestAudit64ClaimTurn(t *testing.T) {
	o := openStateOwners(filepath.Join(t.TempDir(), "state-owners.json"))
	defer o.Close()
	o.add("d", "c", "k")
	o.setSize("d", "c", 100)
	want := o.convState("d", "c")
	first, _, res := o.claimTurn("d", "c", want, true)
	if res != claimOK || !first.dropped {
		t.Fatalf("first claim: %v %+v", res, first)
	}
	if _, _, res := o.claimTurn("d", "c", want, true); res != claimBusy {
		t.Fatalf("while busy: %v", res)
	}
	free, _, res := o.claimTurn("d", "c", want, false)
	if res != claimOK {
		t.Fatalf("unprotected: %v", res)
	}
	o.endTurn(free)
	o.recordResponse([]byte(`{"id":"r1","conversation":"c","usage":{"input_tokens":101,"output_tokens":80,"total_tokens":181}}`), "d", "k", &first)
	o.endTurn(first)
	_, now, res := o.claimTurn("d", "c", want, true)
	if res != claimChanged || now.known {
		// The free turn overlapped the first: the size is unknown now.
		t.Fatalf("after overlapping turns: %v %+v", res, now)
	}
}

// H1: a turn claimed but never sent (a later check refused it) gives back
// the size it dropped.
func TestAudit64AbandonedTurnKeepsSize(t *testing.T) {
	o := openStateOwners(filepath.Join(t.TempDir(), "state-owners.json"))
	defer o.Close()
	o.add("d", "c", "k")
	o.setSize("d", "c", 100)
	ref, _, _ := o.claimTurn("d", "c", o.convState("d", "c"), true)
	o.abandonTurn(ref)
	if n, ok := o.sizeKnown("d", "c"); !ok || n != 100 {
		t.Fatalf("after an abandoned turn: %d %v", n, ok)
	}
	if len(o.turns) != 0 {
		t.Fatalf("turns left: %d", len(o.turns))
	}
}

// H2: a crash after a turn began (nothing saved, Close never ran) doesn't
// bring the conversation's old size back: the journal says it changed.
// A save that covers it removes the journal.
func TestAudit64CrashMidTurn(t *testing.T) {
	old := ownersSaveDelay
	ownersSaveDelay = time.Hour // no save runs by itself here
	t.Cleanup(func() { ownersSaveDelay = old })
	path := filepath.Join(t.TempDir(), "state-owners.json")
	o := openStateOwners(path)
	o.add("d", "c", "k")
	o.setSize("d", "c", 100)
	o.save()
	ref, _, _ := o.claimTurn("d", "c", o.convState("d", "c"), true)
	if err := o.journalTurn(context.Background(), ref, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	// The process dies here: reopened as found on disk.
	o2 := openStateOwners(path)
	if n, ok := o2.sizeKnown("d", "c"); ok {
		t.Fatalf("after a crash mid-turn: %d", n)
	}
	o2.save()
	if _, err := os.Stat(o2.journalPath()); !os.IsNotExist(err) {
		t.Fatalf("the journal outlived a save covering it: %v", err)
	}
	o3 := openStateOwners(path)
	defer o3.Close()
	if n, ok := o3.sizeKnown("d", "c"); ok {
		t.Fatalf("after the journal went: %d", n)
	}
	o2.Close()
	o.endTurn(ref)
}

// M2: a state_domain set while a turn runs: the turn follows its
// conversation, and its answer still sizes it. Two turns that meet under
// the new name overlapped: neither sizes it.
func TestAudit64RekeyMovesTurns(t *testing.T) {
	o := openStateOwners(filepath.Join(t.TempDir(), "state-owners.json"))
	defer o.Close()
	o.add("old", "c", "k")
	ref := o.beginTurn("old", "c")
	o.rekey("old", "name:new")
	o.recordResponse([]byte(`{"id":"r1","conversation":"c","usage":{"input_tokens":200,"output_tokens":100,"total_tokens":300}}`), "old", "k", &ref)
	o.endTurn(ref)
	if n, ok := o.sizeKnown("name:new", "c"); !ok || n != 300 {
		t.Fatalf("after a rename mid-turn: %d %v", n, ok)
	}
	if len(o.turns) != 0 {
		t.Fatalf("turns left: %d", len(o.turns))
	}

	p := openStateOwners(filepath.Join(t.TempDir(), "state-owners.json"))
	defer p.Close()
	p.add("a", "c", "k")
	p.add("b", "c", "k")
	ra := p.beginTurn("a", "c")
	rb := p.beginTurn("b", "c")
	p.rekey("a", "b")
	p.recordResponse([]byte(`{"id":"r2","conversation":"c","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`), "a", "k", &ra)
	p.recordResponse([]byte(`{"id":"r3","conversation":"c","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`), "b", "k", &rb)
	p.endTurn(ra)
	p.endTurn(rb)
	if n, ok := p.sizeKnown("b", "c"); ok {
		t.Fatalf("merged turns sized it at %d", n)
	}
	if len(p.turns) != 0 {
		t.Fatalf("turns left after a merge: %d", len(p.turns))
	}
}

// M4: an error the router adds to a Responses stream is the API's typed
// error event, numbered after the backend's last event; Chat keeps its own.
func TestAudit64ResponsesStreamError(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/responses") {
				return a14Response(r, "text/event-stream", strings.NewReader(
					"event: response.output_text.delta\n"+`data: {"type":"response.output_text.delta","delta":"hi","sequence_number":3}`+"\n\n"+
						"data: not json\n\n")), nil
			}
			return a14Response(r, "text/event-stream", strings.NewReader(
				`data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"hi"}}]}`+"\n\n"+
					"data: not json\n\n")), nil
		})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","stream":true,"max_output_tokens":5,"store":false,"input":"hi"}`)
	body := w.Body.String()
	want := `event: error` + "\n" + `data: {"code":"upstream_invalid_event","message":`
	if !strings.Contains(body, want) || !strings.Contains(body, `"type":"error"`) || !strings.Contains(body, `"sequence_number":4`) || !strings.Contains(body, `"param":null`) {
		t.Fatalf("responses stream: %q", body)
	}
	w = a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`)
	if b := w.Body.String(); !strings.Contains(b, `data: {"error":{"code":"upstream_invalid_event"`) || strings.Contains(b, "event: error") {
		t.Fatalf("chat stream: %q", b)
	}
}

// H1: a turn waiting on a stuck journal is released by its client leaving
// and by max_request_seconds: the handler returns, its slot is freed, and
// the size it dropped comes back (it was never sent).
func TestAudit65JournalWaitBounded(t *testing.T) {
	var sent atomic.Int64
	s, tok := a65Conv(t, `{"max_request_seconds":1,"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":4}]}]}`, false,
		func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_x","object":"response","status":"completed","output":[]}`)), nil
		})
	stuck := make(chan struct{})
	s.owners.journalFail = func() error { <-stuck; return nil }
	defer close(stuck)
	b := s.router.Load().exact["r"].Backends[0]
	domain := b.stateID()

	// The client leaves.
	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(a65Turn)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", "application/json")
	done := make(chan struct{})
	go func() { s.routes().ServeHTTP(httptest.NewRecorder(), r); close(done) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the handler stayed on the journal after its client left")
	}

	// The request's time limit.
	start := time.Now()
	w := a14Request(s, tok, "/v1/responses", a65Turn)
	if el := time.Since(start); el > 1500*time.Millisecond || w.Code != 504 {
		t.Fatalf("max_request_seconds: %d after %v %s", w.Code, el, w.Body.String())
	}
	if n := b.inflight.Load(); n != 0 || sent.Load() != 0 {
		t.Fatalf("inflight %d, sent %d", n, sent.Load())
	}
	if n, ok := s.owners.sizeKnown(domain, "conv_j"); !ok || n != 20 {
		t.Fatalf("size after turns never sent: %d %v", n, ok)
	}
}

// M2: an escaped spelling of output_text is output_text: its text is
// checked. Another type (case differs) isn't.
func TestAudit65EscapedOutputText(t *testing.T) {
	for _, c := range []struct {
		part string
		ok   bool
	}{
		{`{"type":"output_text","text":42}`, false},
		{`{"type":"output_text","text":null}`, false},
		{`{"type":"output_text","text":{}}`, false},
		{`{"type":"output_text"}`, false},
		{`{"type":"output_text","text":"hi"}`, true},
		{`{"type":"Output_text","text":42}`, true},
	} {
		resp := `{"id":"resp_1","object":"response","created_at":1,"model":"m","status":"completed","output":[{"type":"message","content":[` + c.part + `]}]}`
		if got := answerShape([]byte(resp), "/responses", false, 0); got != c.ok {
			t.Errorf("buffered %s: %v", c.part, got)
		}
		o := streamObserver{endpoint: "/responses"}
		o.event([]byte(`data: {"type":"response.completed","response":` + resp + "}\n\n"))
		if (o.invalid == 0 && o.done) != c.ok {
			t.Errorf("streamed %s: invalid=%d done=%v", c.part, o.invalid, o.done)
		}
	}
}

// M3: max_tokens 0 on legacy completions (prompt scoring) is a cap: a quota
// key may send it. No cap is still refused, and 0 elsewhere is invalid.
func TestAudit66ZeroCapScoring(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/completions") && !strings.Contains(r.URL.Path, "chat") {
				return a14Response(r, "application/json", strings.NewReader(`{"id":"c","object":"text_completion","created":1,"model":"m","choices":[{"index":0,"text":"hello","finish_reason":"length","logprobs":null}],"usage":{"prompt_tokens":1,"completion_tokens":0,"total_tokens":1}}`)), nil
			}
			return a15OK(r)
		})
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	if w := a14Request(s, quota, "/v1/completions", `{"model":"m","prompt":"hello","max_tokens":0,"echo":true,"logprobs":1}`); w.Code != 200 {
		t.Fatalf("scoring with max_tokens 0: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, quota, "/v1/completions", `{"model":"m","prompt":"hello"}`); w.Code != 400 || !strings.Contains(w.Body.String(), "max_tokens_required") {
		t.Fatalf("no cap: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, quota, "/v1/chat/completions", `{"model":"m","max_tokens":0,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_value") {
		t.Fatalf("0 on chat: %d %s", w.Code, w.Body.String())
	}
}

// L1: a huge line in the turn journal or the ledger isn't held whole: the
// readers stay within their bounds, and classify it.
func TestAudit66BoundedLineReads(t *testing.T) {
	huge := strings.Repeat("x", 8<<20)
	measure := func(fn func()) uint64 {
		runtime.GC()
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		fn()
		runtime.ReadMemStats(&b)
		return b.TotalAlloc - a.TotalAlloc
	}

	// The reader itself: a terminated over-long line, then a good one.
	br := bufio.NewReader(strings.NewReader(huge + "\n" + `{"ok":1}` + "\n" + "torn"))
	got := measure(func() {
		if _, over, torn, err := readBoundedLine(br, 4096); !over || torn || err != nil {
			t.Errorf("long line: over %v torn %v err %v", over, torn, err)
		}
	})
	if got > 1<<20 {
		t.Errorf("reading an 8 MiB line allocated %d bytes", got)
	}
	if line, over, _, _ := readBoundedLine(br, 4096); over || string(line) != "{\"ok\":1}\n" {
		t.Errorf("the line after it: %q", line)
	}
	if line, _, torn, _ := readBoundedLine(br, 4096); !torn || string(line) != "torn" {
		t.Errorf("a torn last line: %q %v", line, torn)
	}
	if _, _, _, err := readBoundedLine(br, 4096); !errors.Is(err, io.EOF) {
		t.Errorf("after the last line: %v", err)
	}

	// The ledger: an over-long line is corrupt, the holds around it read.
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	os.WriteFile(path, []byte(`{"op":"hold","tx":"a","tokens":1}`+"\n"+huge+"\n"+`{"op":"hold","tx":"b","tokens":1}`+"\n"), 0o600)
	var open map[string]ledgerEntry
	var corrupt int
	got = measure(func() { open, corrupt, _ = readLedger(path) })
	if len(open) != 2 || corrupt != 1 || got > 2<<20 {
		t.Errorf("ledger: open %d corrupt %d allocated %d", len(open), corrupt, got)
	}

	// The journal: an over-long line makes the replay untrustworthy.
	o := a65Journal(t, huge+"\n", false, false)
	if _, ok := o.sizeKnown("d", "c"); ok || o.loadErrs.Load() == 0 {
		t.Errorf("journal with an over-long line: conversation known %v, errors %d", ok, o.loadErrs.Load())
	}
}

// M1: a null cap is no cap, on legacy completions too (where 0 is one): a
// quota key is refused rather than holding the prompt alone. A model
// ceiling still caps it.
func TestAudit67NullCapIsNoCap(t *testing.T) {
	for _, c := range []struct {
		raw    string
		n      int64
		capped bool
	}{
		{`null`, 0, false}, {` null `, 0, false}, {`0`, 0, true}, {`5`, 5, true},
	} {
		n, capped := outputCap(map[string]json.RawMessage{"max_tokens": json.RawMessage(c.raw)}, "/completions")
		if n != c.n || capped != c.capped {
			t.Errorf("max_tokens %s: %d %v", c.raw, n, capped)
		}
	}
	if _, capped := outputCap(map[string]json.RawMessage{}, "/completions"); capped {
		t.Error("absent: capped")
	}

	var sent atomic.Int64
	answer := func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"id":"c","object":"text_completion","created":1,"model":"m","choices":[{"index":0,"text":"x","finish_reason":"length","logprobs":null}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
	}
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"capped","max_output_tokens":8,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, answer)
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000})
	if w := a14Request(s, quota, "/v1/completions", `{"model":"m","prompt":"hello","max_tokens":null}`); w.Code != 400 || !strings.Contains(w.Body.String(), "max_tokens_required") || sent.Load() != 0 {
		t.Fatalf("null cap: %d (sent %d) %s", w.Code, sent.Load(), w.Body.String())
	}
	if w := a14Request(s, quota, "/v1/completions", `{"model":"capped","prompt":"hello","max_tokens":null}`); w.Code != 200 {
		t.Fatalf("null cap under a model ceiling: %d %s", w.Code, w.Body.String())
	}
}

// M2: an audio endpoint answering HTTP 200 with only an error is an upstream
// error, not a result: 502, and the backend isn't verified by it. A JSON
// transcription is still an answer.
func TestAudit68AudioErrorBody(t *testing.T) {
	var answer atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(answer.Load().(string))), nil
		})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	answer.Store(`{"error":{"message":"GPU failed","type":"server_error","code":500}}`)
	if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hi","voice":"v"}`); w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_error") {
		t.Fatalf("speech: %d %s", w.Code, w.Body.String())
	}
	transcribe := func() *httptest.ResponseRecorder {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		mw.WriteField("model", "m")
		fw, _ := mw.CreateFormFile("file", "a.wav")
		fw.Write([]byte("RIFF"))
		mw.Close()
		req := httptest.NewRequest("POST", "/v1/audio/transcriptions", &buf)
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, req)
		return w
	}
	if w := transcribe(); w.Code != 502 {
		t.Fatalf("transcription: %d %s", w.Code, w.Body.String())
	}
	if b.okAt.Load() != 0 {
		t.Fatal("an error body verified the backend")
	}
	answer.Store(`{"text":"hi"}`)
	b.cooldownUntil.Store(0) // the error bodies cooled it (protocol failures)
	if w := transcribe(); w.Code != 200 {
		t.Fatalf("a transcription: %d %s", w.Code, w.Body.String())
	}
}

// M1: a default or override nests objects at most maxMergeDepth levels (a
// merge's work grows with how deep both sides match; arrays
// don't count, see TestAudit70ParamLimits).
func TestAudit69ParamDepthLimited(t *testing.T) {
	nest := func(d int) json.RawMessage {
		v := `true`
		for range d {
			v = `{"a":` + v + `}`
		}
		return json.RawMessage(v)
	}
	if err := validateParams("m", "defaults", map[string]json.RawMessage{"extra_body": nest(maxMergeDepth)}); err != nil {
		t.Fatalf("%d levels: %v", maxMergeDepth, err)
	}
	if err := validateParams("m", "overrides", map[string]json.RawMessage{"extra_body": nest(maxMergeDepth + 1)}); err == nil || !strings.Contains(err.Error(), "merged") {
		t.Fatalf("%d levels: %v", maxMergeDepth+1, err)
	}
	if d := rawjson.Depth([]byte(`{"s":"{[{[","a":[1,{"b":[]}]}`)); d != 4 {
		t.Fatalf("depth %d", d)
	}
}

// H1: the shortcut that skips a merge adding nothing agrees with comparing
// the merge to the request's canonical form; equal parameters share a key.
func TestAudit70MergeAddsAndParamsKey(t *testing.T) {
	for _, c := range [][2]string{
		{`{}`, `{}`},
		{`{"a":1}`, `{"b":2}`},
		{`{"a":1}`, `{"a":2}`},
		{`{"a":{"x":1}}`, `{"a":{"x":2,"y":3}}`},
		{`{"a":{"x":1,"z":1}}`, `{"a":{"x":2}}`},
		{`{"a":{"x":1}}`, `{"a":3}`},
		{`{"a":3}`, `{"a":{"x":1}}`},
		{`{"a":1,"a":{"z":true}}`, `{"a":{"q":1}}`},
		{`{"a":1}`, `{"a":2}`},
		{`{"a":null}`, `{"a":1}`},
		{`{"a":1}`, `{"a":null}`},
		{`{"k":{"a":{"b":{"c":1}}}}`, `{"k":{"a":{"b":{"c":2,"d":"<&>"}}}}`},
		{`{"k":{"a":{"b":{"e":1}}}}`, `{"k":{"a":{"b":{"c":2}}}}`},
	} {
		def, cur := json.RawMessage(c[0]), json.RawMessage(c[1])
		want := !bytes.Equal(mergeObjects(def, cur), mergeObjects(json.RawMessage("{}"), cur))
		if got := mergeAdds(def, cur); got != want {
			t.Errorf("mergeAdds(%s, %s) = %v, the merge %v", c[0], c[1], got, want)
		}
	}

	rt := mustRouter(t, `{"models":[
		{"name":"a","defaults":{"extra_body":{"x":1,"y":[1, 2]}},"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"b","defaults":{"extra_body":{ "y":[1,2], "x":1 }},"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"c","defaults":{"extra_body":{"x":2}},"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"d","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`)
	a, b, c, d := rt.exact["a"].paramsKey(), rt.exact["b"].paramsKey(), rt.exact["c"].paramsKey(), rt.exact["d"].paramsKey()
	if a == "" || a != b || a == c || d != "" {
		t.Fatalf("keys: %q %q %q %q", a, b, c, d)
	}
	built := &Route{Defaults: map[string]json.RawMessage{"extra_body": json.RawMessage(`{"x":2}`)}}
	if built.paramsKey() != c {
		t.Fatalf("a route built elsewhere: %q, %q", built.paramsKey(), c)
	}
}

// L1: a default's arrays (tools) aren't merged, so they don't count toward
// the merge depth; objects in objects do, and any value's overall nesting
// is bounded by what the hosted-reference scan reads.
func TestAudit70ParamLimits(t *testing.T) {
	tools := `[{"type":"function","function":{"name":"save","parameters":{"type":"object","properties":{"profile":{"type":"object","properties":{"address":{"type":"object","properties":{"city":{"type":"string"}}}}}}}}}]`
	if err := validateParams("m", "defaults", map[string]json.RawMessage{"tools": json.RawMessage(tools)}); err != nil {
		t.Fatalf("a nested tool: %v", err)
	}
	if d := rawjson.ObjectDepth([]byte(tools)); d != 0 {
		t.Fatalf("a tool list's merge depth: %d", d)
	}
	chain := func(d int) string {
		v := `true`
		for range d {
			v = `{"a":` + v + `}`
		}
		return v
	}
	if err := validateParams("m", "defaults", map[string]json.RawMessage{"response_format": json.RawMessage(chain(maxMergeDepth))}); err != nil {
		t.Fatalf("%d objects deep: %v", maxMergeDepth, err)
	}
	if err := validateParams("m", "defaults", map[string]json.RawMessage{"response_format": json.RawMessage(chain(maxMergeDepth + 1))}); err == nil || !strings.Contains(err.Error(), "merged") {
		t.Fatalf("%d objects deep: %v", maxMergeDepth+1, err)
	}
	deep := `[` + chain(maxHostedDepth) + `]`
	if err := validateParams("m", "defaults", map[string]json.RawMessage{"tools": json.RawMessage(deep)}); err == nil || !strings.Contains(err.Error(), "nested") {
		t.Fatalf("%d levels in an array: %v", maxHostedDepth+1, err)
	}
	if d := rawjson.ObjectDepth([]byte(`{"s":"{{{","a":{"b":[{"c":{}}]},"d":{"e":{}}}`)); d != 3 {
		t.Fatalf("merge depth %d", d)
	}
}

// H1: a redirect doesn't prove nothing ran (a 303 can point at the result
// of work done): it fails over only when replaying is safe, and the attempt
// counts as possibly run, first or last.
func TestAudit71RedirectNotReplayed(t *testing.T) {
	const images = `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://first/v1","metrics":"off"},{"url":"http://second/v1","priority":1,"metrics":"off"}]}]}`
	for _, code := range []int{301, 302, 303, 307, 308} {
		if !retryable(code, &Route{}, true) || retryable(code, &Route{}, false) || !mayHaveRun(code, false) || !mayHaveRun(code, true) {
			t.Fatalf("%d: retryable %v/%v, mayHaveRun %v", code, retryable(code, &Route{}, true), retryable(code, &Route{}, false), mayHaveRun(code, false))
		}
		var second atomic.Int64
		redirectFirst := func(ok func(*http.Request) (*http.Response, error)) a14Transport {
			return func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "first" {
					resp := a14Response(r, "text/html", strings.NewReader("moved"))
					resp.StatusCode = code
					resp.Header.Set("Location", "http://elsewhere/result")
					return resp, nil
				}
				second.Add(1)
				return ok(r)
			}
		}
		// Image generation isn't replay-safe: no second generation.
		s, tok := a15Server(t, images, redirectFirst(func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"aGk="}]}`)), nil
		}))
		s.scraper = nil
		noFollow(s)
		w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat"}`)
		if w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_redirect") || second.Load() != 0 {
			t.Fatalf("%d on an image: %d %s, %d replays", code, w.Code, w.Body.String(), second.Load())
		}
		if rec := s.usage.Recent(1)[0]; rec.Uncounted != 1 || !rec.TokensUnknown {
			t.Fatalf("%d on an image: uncounted=%d unknown=%v", code, rec.Uncounted, rec.TokensUnknown)
		}
		// Chat is replay-safe: it fails over, and the first attempt counts
		// as possibly run.
		second.Store(0)
		s2, tok2 := a15Server(t, a50Config, redirectFirst(a15OK))
		s2.scraper = nil
		noFollow(s2)
		if w := a14Request(s2, tok2, "/v1/chat/completions", a50Body); w.Code != 200 || second.Load() != 1 {
			t.Fatalf("%d on chat: %d %s", code, w.Code, w.Body.String())
		}
		if rec := s2.usage.Recent(1)[0]; rec.Uncounted != 1 {
			t.Fatalf("%d on chat: uncounted=%d", code, rec.Uncounted)
		}
	}
}

// noFollow gives a test server's client the production redirect policy
// (newClient): a redirect is answered, never followed.
func noFollow(s *Server) {
	s.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
}

// H1: a directory sync that succeeded can't clear the debt of a rename made
// after it whose own sync failed: rename, sync and debt are one step per
// directory.
func TestAudit73DirDebtKept(t *testing.T) {
	dir := t.TempDir()
	orig := syncDir
	t.Cleanup(func() {
		syncDir = orig
		owedDirSyncs.Delete(dir)
	})
	inA, releaseA := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	syncDir = func(d string) error {
		if d != dir {
			return orig(d)
		}
		if calls.Add(1) == 1 {
			close(inA) // A's sync: succeeds, but only once released
			<-releaseA
			return nil
		}
		return errors.New("injected directory sync failure") // B's
	}
	aDone, bDone := make(chan error, 1), make(chan error, 1)
	go func() { aDone <- atomicWriteDurable(filepath.Join(dir, "a.json"), []byte("a"), 0o600) }()
	select {
	case <-inA:
	case <-time.After(10 * time.Second):
		t.Fatal("A never synced")
	}
	go func() { bDone <- atomicWriteDurable(filepath.Join(dir, "b.json"), []byte("b"), 0o600) }()
	// Without the ordering B would rename, fail and owe its sync here,
	// before A clears the debt; with it, B waits for A.
	select {
	case <-bDone:
		t.Fatal("B renamed into the directory while A's sync was in progress")
	case <-time.After(200 * time.Millisecond):
	}
	close(releaseA)
	for _, c := range []struct {
		ch   chan error
		name string
	}{{aDone, "A"}, {bDone, "B"}} {
		select {
		case err := <-c.ch:
			if (c.name == "B") != errors.Is(err, errNotDurable) {
				t.Fatalf("%s: %v", c.name, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s never finished", c.name)
		}
	}
	if !dirSyncOwedFor(dir) {
		t.Fatal("B's failed sync is no longer owed")
	}
	syncDir = orig
	retryOwedDirSyncs()
	if dirSyncOwedFor(dir) {
		t.Fatal("a successful retry left the debt")
	}
}

// L1: the Advisor's request facts read tools as routing does, and a null
// temperature as the default, not greedy.
func TestAudit73RequestFacts(t *testing.T) {
	for body, want := range map[string][2]bool{
		`{"tools":[ ]}`:                    {false, false},
		`{"tools":[]}`:                     {false, false},
		`{"functions":[{"name":"f"}]}`:     {true, false},
		`{"tools":[{"type":"function"}]}`:  {true, false},
		`{"temperature":null}`:             {false, false},
		`{"temperature":0}`:                {false, true},
		`{"temperature":0.7,"tools":null}`: {false, false},
	} {
		var req map[string]json.RawMessage
		if err := json.Unmarshal([]byte(body), &req); err != nil {
			t.Fatal(err)
		}
		var rec Record
		requestFacts(req, &rec)
		if rec.Tools != want[0] || rec.Greedy != want[1] {
			t.Errorf("%s: tools %v greedy %v, want %v", body, rec.Tools, rec.Greedy, want)
		}
	}
}

// M1: a deadline computed before a cut can't be set after it.
func TestAudit76CutNotUndone(t *testing.T) {
	orig := setWriteDeadline
	t.Cleanup(func() { setWriteDeadline = orig })
	var mu sync.Mutex
	var last time.Time
	entered, resume := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	setWriteDeadline = func(_ *http.ResponseController, t time.Time) {
		if calls.Add(1) == 1 {
			close(entered) // the write's deadline, computed: held here
			<-resume
		}
		mu.Lock()
		last = t
		mu.Unlock()
	}
	d := &deadlineWriter{ResponseWriter: httptest.NewRecorder()}
	d.rc = http.NewResponseController(d.ResponseWriter)
	wrote := make(chan struct{})
	go func() { d.Write([]byte("x")); close(wrote) }()
	<-entered
	cutDone := make(chan struct{})
	cutAt := time.Now().Add(time.Second)
	go func() { d.cut(cutAt); close(cutDone) }()
	time.Sleep(50 * time.Millisecond)
	close(resume)
	<-wrote
	<-cutDone
	mu.Lock()
	defer mu.Unlock()
	if last.After(cutAt) {
		t.Fatalf("the write's stale deadline (%v after the cut) was set last", last.Sub(cutAt))
	}
}

// L2: a request refused for its size records what it needed apart from the
// tokens used (none).
func TestAudit77RequestedTokens(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":10,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"`+strings.Repeat("word ", 200)+`"}]}`); w.Code != 400 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	r := s.usage.Recent(1)[0]
	if r.PromptTokens != 0 || r.RequestedTokens <= 10 {
		t.Fatalf("prompt=%d requested=%d", r.PromptTokens, r.RequestedTokens)
	}
	var a Agg
	a.addRecord(&r)
	if a.PromptTokens != 0 {
		t.Fatal("a refused request counted as input")
	}
}

// H3: a cross-encoder reads the query with each document, and a text scored
// against a list with each of its items.
func TestAudit78BroadcastWork(t *testing.T) {
	raw := func(v any) json.RawMessage { b, _ := json.Marshal(v); return b }
	docs := []string{"d", "d", "d", "d", "d", "d", "d", "d", "d", "d"}
	q := strings.Repeat("q", 4000)
	for _, key := range []string{"documents", "texts"} {
		if m := measurePrompt("/rerank", map[string]json.RawMessage{"query": raw(q), key: raw(docs)}); m.chars != 40010 {
			t.Fatalf("%s: %+v", key, m)
		}
	}
	for _, c := range []struct {
		req  map[string]json.RawMessage
		want int
	}{
		{map[string]json.RawMessage{"text_1": raw("abcd"), "text_2": raw([]string{"ef", "gh", "ij"})}, 18},
		{map[string]json.RawMessage{"text_1": raw([]string{"abcd"}), "text_2": raw([]string{"ef", "gh", "ij"})}, 18},
		{map[string]json.RawMessage{"text_1": raw([]string{"ef", "gh", "ij"}), "text_2": raw("abcd")}, 18},
		{map[string]json.RawMessage{"text_1": raw([]string{"ab", "cd"}), "text_2": raw([]string{"ef", "gh"})}, 8},
		{map[string]json.RawMessage{"queries": raw("abcd"), "documents": raw([]string{"ef", "gh"})}, 12},
	} {
		if m := measurePrompt("/score", c.req); m.chars != c.want {
			t.Errorf("%v: %d chars, want %d", c.req, m.chars, c.want)
		}
	}
	// The context check is still per pair.
	if m := largestMeasure("/rerank", map[string]json.RawMessage{"query": raw(q), "documents": raw(docs)}); m.chars != 4001 {
		t.Fatalf("largest %+v", m)
	}
}

// H1: the payload sent is no larger than the request (nothing HTML-escaped),
// and it is reserved before it is built.
func TestAudit79PayloadNotEscaped(t *testing.T) {
	var sent atomic.Int64
	var body atomic.Value
	s, tok := a15Server(t, `{"max_buffered_mb":20,"models":[{"name":"m","defaults":{"metadata":{"note":"<a & b>"}},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(r.Body)
		sent.Store(int64(len(b)))
		body.Store(string(b))
		return a15OK(r)
	})
	s.scraper = nil
	req := `{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("<", 4<<20) + `"}]}`
	if w := a14Request(s, tok, "/v1/chat/completions", req); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if n := sent.Load(); n > int64(len(req))+1024 {
		t.Fatalf("a %d-byte request became a %d-byte payload", len(req), n)
	}
	if b := body.Load().(string); !strings.Contains(b, `"note":"<a & b>"`) || strings.Contains(b, "\\u003c") {
		t.Fatalf("merged defaults escaped: %.200s", b[strings.Index(b, `"metadata"`):])
	}
	// rawjson.EncodedSize is never under what rawjson.Encode writes, whatever the keys.
	for _, b := range []map[string]json.RawMessage{
		{"\x01\x02<>& ": json.RawMessage(`"<>& "`), "k": json.RawMessage(" [1, 2,  3] ")},
		{"model": nil, strings.Repeat("\x00", 100): json.RawMessage(`{"a" : "b"}`)},
	} {
		out, ok := rawjson.Encode(b)
		if !ok || int64(len(out)) > rawjson.EncodedSize(b) || !json.Valid(out) {
			t.Fatalf("%v: %d > %d (%s)", ok, len(out), rawjson.EncodedSize(b), out)
		}
	}
}

// H1: a payload the budget can't take is refused before it is encoded.
func TestAudit79PayloadReservedFirst(t *testing.T) {
	s, tok := a15Server(t, `{"max_buffered_mb":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	// Within max_body_mb, but the request (parsed) and its payload don't
	// both fit the body budget.
	s.adm.buffered.Add(900 << 10)
	defer s.adm.buffered.Add(-(900 << 10))
	req := `{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("<", 200<<10) + `"}]}`
	if w := a14Request(s, tok, "/v1/chat/completions", req); w.Code != 503 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

// L1: every inference endpoint says how its work is counted.
func TestAudit79EndpointsAccounted(t *testing.T) {
	for ep := range inferenceEndpoints {
		if !paramEndpoints[ep] && !tokenEndpoints[ep] && !unmeteredEndpoints[ep] && ep != "/audio/speech" {
			t.Errorf("%s: no accounting rule (paramEndpoints, tokenEndpoints, unmeteredEndpoints or speech)", ep)
		}
	}
	if !unmetered("/tokenize") {
		t.Fatal("an extra endpoint isn't unmetered")
	}
}

// M1: saving a model from the editor keeps the settings it doesn't show.
func TestAudit80EditorKeepsSettings(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	script := a57JS(t, src, "function modelFromForm(") + `
const form = { name: "m2", backends: [{ url: "http://b/v1" }], max_prompt_tokens: 9 };
const out = [
  modelFromForm({ name: "m", backends: [{ url: "http://a/v1" }], media_tokens: 0, stream_usage: false, future_field: { x: 1 }, pricing: { input: 1, output: 2 }, max_output_tokens: 50 }, form),
  modelFromForm({ name: "m", backends: [], media_tokens: 30000 }, form),
  modelFromForm(null, form),
];
process.stdout.write(JSON.stringify(out));`
	out, err := exec.Command(node, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	var got []map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	a, b, c := got[0], got[1], got[2]
	if a["media_tokens"] != float64(0) || a["stream_usage"] != false || a["future_field"] == nil {
		t.Errorf("hidden settings lost: %v", a)
	}
	if _, ok := a["pricing"]; ok {
		t.Errorf("a cleared pricing was kept: %v", a)
	}
	if _, ok := a["max_output_tokens"]; ok {
		t.Errorf("a cleared max_output_tokens was kept: %v", a)
	}
	if a["name"] != "m2" || a["max_prompt_tokens"] != float64(9) || a["backends"].([]any)[0].(map[string]any)["url"] != "http://b/v1" {
		t.Errorf("edited fields not applied: %v", a)
	}
	if b["media_tokens"] != float64(30000) {
		t.Errorf("media_tokens 30000 lost: %v", b)
	}
	if len(c) != 3 {
		t.Errorf("new model: %v", c)
	}
}

// L1: every inference endpoint with JSON media input has its media fields
// scanned by the URL policy (and the media count reads the same link keys).
func TestAudit80MediaFieldsCovered(t *testing.T) {
	media := map[string][]string{
		"/chat/completions": {"messages"},
		"/completions":      {"prompt"},
		"/responses":        {"input", "instructions"},
		"/embeddings":       {"input"},
		"/moderations":      {"input"},
		"/images/edits":     {"images", "mask"},
	}
	noMedia := map[string]bool{"/rerank": true, "/score": true, "/images/generations": true, "/images/variations": true,
		"/audio/speech": true, "/audio/transcriptions": true, "/audio/translations": true}
	for ep := range inferenceEndpoints {
		want, ok := media[ep]
		if !ok {
			if !noMedia[ep] {
				t.Errorf("%s: say which fields carry its media (or that it takes none)", ep)
			}
			continue
		}
		fields := strings.Join(mediaFields(ep), ",")
		for _, f := range want {
			if !strings.Contains(","+fields+",", ","+f+",") {
				t.Errorf("%s: %s not scanned (%s)", ep, f, fields)
			}
		}
	}
	for _, k := range []string{"image_url", "file_url", "video_url", "audio_url"} {
		if !mediaLinkKey(k, "") || !mediaLink(k, "", "https://example.com/x") {
			t.Errorf("%s: the URL policy and the media count disagree", k)
		}
	}
	for _, in := range []string{"image_url", "video_url", "audio_url"} {
		if !mediaLinkKey("url", in) || !mediaLink("url", in, "https://example.com/x") {
			t.Errorf("%s.url: the URL policy and the media count disagree", in)
		}
	}
}

// H1: the payload's allocation is what's reserved (the sizing itself:
// internal/rawjson TestEncodedSize).
func TestAudit81PayloadCapacityReserved(t *testing.T) {
	// Through the handler: the hold covers the payload's capacity while
	// the attempt runs.
	var held, capacity atomic.Int64
	var s *Server
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		held.Store(s.adm.buffered.Load())
		capacity.Store(r.ContentLength)
		return a15OK(r)
	})
	s.scraper = nil
	name := strings.Repeat("f", maxFieldName)
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","`+name+`":1,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if held.Load() < capacity.Load() {
		t.Fatalf("held %d < payload %d", held.Load(), capacity.Load())
	}
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","`+name+`x":1,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "field_name_too_long") {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

// H1: a chat stream's id and model are read and kept only up to 256 bytes:
// a longer one is an invalid event, and the observer holds none of it.
func TestAudit84IdentityBounded(t *testing.T) {
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	for _, c := range []struct {
		name, fields string
		bad          bool
	}{
		{"256-byte id", `"id":"` + strings.Repeat("a", 256) + `",`, false},
		{"257-byte id", `"id":"` + strings.Repeat("a", 257) + `",`, true},
		{"300 KB model", `"model":"` + strings.Repeat("m", 300<<10) + `",`, true},
		{"escaped id", `"id":"` + strings.Repeat(`a`, 257) + `",`, true},
	} {
		got, _ := a83Stream(t, "/v1/chat/completions", req, a84Chunk(c.fields, "x", "stop")+"data: [DONE]\n\n")
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %.300s", c.name, got)
		}
	}
	// Many open streams: none keeps an oversized identity.
	for range 16 {
		o := streamObserver{endpoint: "/chat/completions"}
		o.event([]byte(a84Chunk(`"id":"`+strings.Repeat("x", 128<<10)+`",`, "x", "")))
		if o.invalid != 1 || o.id != "" {
			t.Fatalf("invalid %d, kept %d bytes", o.invalid, len(o.id))
		}
	}
	if _, present, ok := identityString([]byte(`"` + strings.Repeat("a", 8<<20) + `"`)); !present || ok {
		t.Fatal("identityString")
	}
	if _, present, _ := identityString([]byte(`null`)); present {
		t.Fatal("null is absent")
	}
}

// M1: the identity-change error names the field, never the value: with the
// default error_detail it reaches neither the record, the logs, nor the
// client.
func TestAudit84IdentityErrorPrivate(t *testing.T) {
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	stream := a84Chunk(`"id":"secret-prompt-fragment-123",`, "x", "") + a84Chunk(`"id":"other",`, "y", "stop") + "data: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", req)
	rec := s.usage.Recent(1)[0]
	body := w.Body.String()
	errEvent := body[strings.LastIndex(body, "data: "):] // the first chunk was the answer's, relayed before the switch
	texts := []string{errEvent, rec.Error, formatRecord(&rec, "text"), formatRecord(&rec, "json")}
	for i, txt := range texts {
		if strings.Contains(txt, "secret-prompt-fragment") {
			t.Fatalf("text %d holds the upstream value: %s", i, txt)
		}
	}
	if !strings.Contains(rec.Error, "changed the completion's id") || !strings.Contains(w.Body.String(), "upstream_invalid_event") {
		t.Fatalf("%q %s", rec.Error, w.Body.String())
	}
}

// M2: a known Responses delta's item_id and indices have their types, and a
// stream's lifecycle events name one response.
func TestAudit84ResponsesFields(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	completed := func(id string) string {
		return `data: {"type":"response.completed","response":{"id":"` + id + `","object":"response","status":"completed","output":[]}}` + "\n\n"
	}
	const full = `,"item_id":"i","output_index":0,"content_index":0`
	delta := func(place string) string {
		return `data: {"type":"response.output_text.delta"` + place + `,"delta":"hi"}` + "\n\n"
	}
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"all fields", delta(`,"item_id":"i","output_index":0,"content_index":2`) + completed("A"), false},
		{"no fields", delta(``) + completed("A"), true}, // required (principal audit M2)
		{"item_id object", delta(`,"item_id":{}`) + completed("A"), true},
		{"item_id null", delta(`,"item_id":null`) + completed("A"), true},
		{"negative index", delta(`,"item_id":"i","output_index":-1,"content_index":0`) + completed("A"), true},
		{"string index", delta(`,"item_id":"i","output_index":0,"content_index":"bad"`) + completed("A"), true},
		{"same response", `data: {"type":"response.created","response":{"id":"A","object":"response","status":"in_progress","output":[]}}` + "\n\n" + delta(full) + completed("A"), false},
		{"switched response", `data: {"type":"response.created","response":{"id":"A","object":"response","status":"in_progress","output":[]}}` + "\n\n" + delta(full) + completed("B"), true},
	} {
		got, b := a83Stream(t, "/v1/responses", req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
		if c.bad && strings.Contains(got, `"response.completed"`) {
			t.Fatalf("%s: the event after the invalid one was passed on", c.name)
		}
		if c.bad && !b.coolingAt(time.Now().UnixNano()) {
			t.Fatalf("%s: backend not cooled", c.name)
		}
	}
}

// a84Chunk is a chat chunk with the given leading fields.
func a84Chunk(fields, content, finish string) string {
	f := "null"
	if finish != "" {
		f = `"` + finish + `"`
	}
	return `data: {` + fields + `"object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"` + content + `"},"finish_reason":` + f + `}]}` + "\n\n"
}

// L2: a slow request's record, added late with its early start, doesn't
// expire the recent records around it.
func TestAudit85WindowOutOfOrder(t *testing.T) {
	old := maxWindow
	maxWindow = 200_000
	t.Cleanup(func() { maxWindow = old })
	var q recordRing
	now := time.Now()
	cut := now.Add(-windowSpan)
	size := ringChunk()
	for range size - 1 {
		q.push(Record{Time: now}, cut)
	}
	q.push(Record{Time: now.Add(-25 * time.Hour)}, cut) // a stale start, added last
	q.push(Record{Time: now}, cut)
	recent := 0
	q.each(func(r *Record) {
		if r.Time.After(cut) {
			recent++
		}
	})
	if recent != size {
		t.Fatalf("%d recent records kept, want %d", recent, size)
	}
}

// L1: a known zero total is a total: details above it go; details of a
// count still unknown stay.
func TestAudit88ZeroParentDetails(t *testing.T) {
	cached := int64(900)
	rec := Record{CachedTokens: &cached, ReasoningTokens: 800}
	checkDetails(&rec)
	if rec.CachedTokens != nil || rec.ReasoningTokens != 0 {
		t.Fatalf("known zero totals kept details: %v %d", rec.CachedTokens, rec.ReasoningTokens)
	}
	rec = Record{CachedTokens: &cached, ReasoningTokens: 800, TokensUnknown: true}
	checkDetails(&rec)
	if rec.CachedTokens == nil || rec.ReasoningTokens != 800 {
		t.Fatal("unknown totals lost their details")
	}
	rec = Record{ReasoningTokens: 800, ReasoningEstimated: true}
	checkDetails(&rec)
	if rec.ReasoningTokens != 800 {
		t.Fatal("the router's own reasoning estimate dropped")
	}
	rec = Record{PromptTokens: 1000, CompletionTokens: 1000, CachedTokens: &cached, ReasoningTokens: 800}
	checkDetails(&rec)
	if rec.CachedTokens == nil || rec.ReasoningTokens != 800 {
		t.Fatal("valid details dropped")
	}
}

// H2: reading an error out of events allocates what one event needs, not
// a multiple of the body; only the start of the body is read, and an event
// larger than an error is skipped.
func TestAudit89SSEErrorBounded(t *testing.T) {
	empty := bytes.Repeat([]byte("\n\n"), 512<<10) // 1 MiB of empty events
	if n := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sseErrorEnvelope(empty)
		}
	}).AllocedBytesPerOp(); n > 64<<10 {
		t.Fatalf("1 MiB of empty events: %d bytes allocated", n)
	}
	rate := `data: {"error":{"message":"slow down","type":"rate_limit_error"}}` + "\n\n"
	if sseErrorEnvelope(append(bytes.Repeat([]byte(": pad\n"), maxSSEErrorScan/6+1), rate...)) != nil {
		t.Fatal("an error past the scan limit was read")
	}
	big := "data: " + `{"error":{"message":"` + strings.Repeat("x", maxSSEErrorEvent) + `"}}` + "\n\n"
	if env := sseErrorEnvelope([]byte(big + rate)); !strings.Contains(string(env), "slow down") {
		t.Fatalf("after an oversized event: %s", env)
	}
}

// M1: a backend's own API error is JSON whatever it was labelled.
func TestAudit89ErrorJSONType(t *testing.T) {
	body := `{"error":{"message":"rejected","type":"invalid_request_error","code":"bad_input"}}`
	for _, ctype := range []string{"text/html", "text/plain", ""} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a89Error(400, ctype, body))
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != 400 || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") || !strings.Contains(w.Body.String(), `"bad_input"`) {
			t.Fatalf("%q: %d %q %s", ctype, w.Code, w.Header().Get("Content-Type"), w.Body.String())
		}
	}
}

// H1: a limit lowered between a request's read of it and its taking slots
// binds that request too: the audit's order (limit 20; A reads it and
// pauses; the limit drops to 5; B takes 3; A goes on for 10) ends with 3 in
// flight, not 13.
func TestAudit91LimitLoweredMidAcquire(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":20,"metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	p := b.pool()
	paused, resume := make(chan struct{}), make(chan struct{})
	var first atomic.Bool // only A pauses (a sync.Once would hold B up behind it)
	afterLimitRead = func() {
		if first.CompareAndSwap(false, true) {
			close(paused)
			<-resume
		}
	}
	t.Cleanup(func() { afterLimitRead = nil })
	done := make(chan bool, 1)
	go func() {
		_, _, ok := b.acquireN(10)
		done <- ok
	}()
	<-paused
	p.limit.Store(5 + 1) // a reload publishes max_concurrent 5
	if _, units, ok := b.acquireN(3); !ok || units != 3 {
		t.Fatal("B under the new limit")
	}
	close(resume)
	select {
	case ok := <-done:
		if ok {
			t.Fatalf("A took 10 slots under a limit of 5: %d in flight", p.inflight.Load())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("A never finished")
	}
	if n := p.inflight.Load(); n != 3 {
		t.Fatalf("in flight: %d, want 3", n)
	}
	afterLimitRead = nil
	// Raised again: room as before.
	p.limit.Store(20 + 1)
	if _, _, ok := b.acquireN(10); !ok || p.inflight.Load() != 13 {
		t.Fatalf("after raising: %d in flight", p.inflight.Load())
	}
}

// H1: a tokenizer's answer is read for its count only, within the body
// budget: a count beside 262,144 listed tokens is the count; an answer over
// max_buffered_mb isn't read, and the estimate is used.
func TestAudit97TokenizeAnswerBounded(t *testing.T) {
	var tokens strings.Builder
	tokens.WriteString(`{"count":5,"tokens":[`)
	for i := range 262144 {
		if i > 0 {
			tokens.WriteString(",")
		}
		tokens.WriteString("7")
	}
	tokens.WriteString("]}")
	for _, c := range []struct {
		name, cfg string
		code      int
		failed    bool
	}{
		{"count read in place", `{"models":[{"name":"m","max_prompt_tokens":10,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, 200, false},
		{"answer over the budget", `{"max_buffered_mb":1,"models":[{"name":"m","max_prompt_tokens":10,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, 400, true},
	} {
		answer := tokens.String()
		if c.failed {
			answer = strings.Replace(answer, "]}", strings.Repeat(",7", 300000)+"]}", 1) // over 1 MiB
		}
		s, tok := a15Server(t, c.cfg, func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/tokenize" {
				return a14Response(r, "application/json", strings.NewReader(answer)), nil
			}
			return a15OK(r)
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", a97Chat); w.Code != c.code {
			t.Fatalf("%s: %d %s", c.name, w.Code, w.Body.String())
		}
		if r := s.usage.Recent(1)[0]; r.Tokenized != 1 || r.TokenizeFailed != c.failed {
			t.Fatalf("%s: tokenized %d failed %v", c.name, r.Tokenized, r.TokenizeFailed)
		}
		if s.adm.buffered.Load() != 0 {
			t.Fatalf("%s: %d bytes still reserved", c.name, s.adm.buffered.Load())
		}
	}
}

// H2: one count per request, for the first candidate that can serve, sent
// only for a key still valid, and at most maxTokenizeAt at a time per
// server.
func TestAudit97TokenizeOncePerRequest(t *testing.T) {
	var mu sync.Mutex
	var counted []string
	tr := func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			mu.Lock()
			counted = append(counted, r.URL.Host)
			mu.Unlock()
			return a14Response(r, "application/json", strings.NewReader(`{"count":3}`)), nil
		}
		return a15OK(r)
	}
	cfg := `{"max_attempts":1,"models":[
		{"name":"m","max_prompt_tokens":100000,"fallbacks":["n","o"],"backends":[{"url":"http://a/v1","metrics":"off","tokenizer":"vllm"}]},
		{"name":"n","max_prompt_tokens":100000,"backends":[{"url":"http://b/v1","metrics":"off","tokenizer":"vllm"}]},
		{"name":"o","max_prompt_tokens":100000,"backends":[{"url":"http://c/v1","metrics":"off","tokenizer":"vllm"}]}]}`
	s, tok := a15Server(t, cfg, tr)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", a97Chat); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if strings.Join(counted, ",") != "a" || s.usage.Recent(1)[0].Tokenized != 1 {
		t.Fatalf("counted at %v, record %d", counted, s.usage.Recent(1)[0].Tokenized)
	}
	// The first backend down: the next that can serve is counted.
	counted = nil
	e := &engineState{}
	e.healthy.Store(2)
	s.router.Load().exact["m"].Backends[0].eng.Store(e)
	a14Request(s, tok, "/v1/chat/completions", a97Chat)
	if strings.Join(counted, ",") != "b" {
		t.Fatalf("with the first down, counted at %v", counted)
	}
	// A key revoked while its request uploads: its prompt isn't counted.
	counted = nil
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://a/v1","metrics":"off","tokenizer":"vllm"}]}]}`, tr)
	s2.scraper = nil
	id := s2.keys.List()[0].ID
	r := httptest.NewRequest("POST", "/v1/chat/completions", &a97RevokeOnRead{r: strings.NewReader(a97Chat), revoke: func() { s2.keys.Revoke(id) }})
	r.Header.Set("Authorization", "Bearer "+tok2)
	w := httptest.NewRecorder()
	s2.routes().ServeHTTP(w, r)
	if w.Code != 401 || len(counted) != 0 {
		t.Fatalf("revoked key: %d, counted at %v", w.Code, counted)
	}
	// Concurrent requests: at most maxTokenizeAt counts at once per server.
	var inFlight, most atomic.Int64
	release := make(chan struct{})
	s3, tok3 := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://a/v1","metrics":"off","tokenizer":"vllm"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			n := inFlight.Add(1)
			for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
			}
			<-release
			inFlight.Add(-1)
			return a14Response(r, "application/json", strings.NewReader(`{"count":3}`)), nil
		}
		return a15OK(r)
	})
	s3.scraper = nil
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); a14Request(s3, tok3, "/v1/chat/completions", a97Chat) }()
	}
	time.Sleep(200 * time.Millisecond)
	close(release)
	wg.Wait()
	if most.Load() > maxTokenizeAt {
		t.Fatalf("%d counts at once to one server", most.Load())
	}
}

// M1: a count stays within the request's time limit, and is cancelled at it.
func TestAudit97TokenizeWithinRequestLimit(t *testing.T) {
	var cancelled atomic.Bool
	s, tok := a15Server(t, `{"max_request_seconds":1,"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			select {
			case <-r.Context().Done():
				cancelled.Store(true)
				return nil, r.Context().Err()
			case <-time.After(1500 * time.Millisecond):
			}
			return a14Response(r, "application/json", strings.NewReader(`{"count":3}`)), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	start := time.Now()
	a14Request(s, tok, "/v1/chat/completions", a97Chat)
	if took := time.Since(start); took > 1300*time.Millisecond || !cancelled.Load() {
		t.Fatalf("took %v, count cancelled %v", took, cancelled.Load())
	}
}

// M3: the auth probe spells the cap as the backend does, and a backend that
// doesn't serve chat can't set auth_probe.
func TestAudit97AuthProbeCapField(t *testing.T) {
	old := authProbeEvery
	authProbeEvery = 0
	t.Cleanup(func() { authProbeEvery = old })
	var body atomic.Value
	body.Store("")
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://cloud/v1","model":"up","api_key":"sk-provider-0123456789","metrics":"off","auth_probe":true,"cap_field":"max_completion_tokens"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/v1/models" {
			resp := a14Response(r, "application/json", strings.NewReader(`{}`))
			resp.StatusCode = 403
			return resp, nil
		}
		b, _ := io.ReadAll(r.Body)
		body.Store(string(b))
		return a15OK(r)
	})
	b := s.router.Load().exact["m"].Backends[0]
	e := &engineState{}
	e.healthy.Store(1)
	b.eng.Store(e)
	b.noteAnswer(401, "", time.Second, b.epoch.Load())
	for range 2 {
		b.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano())
		b.missingCheck.Store(0)
		s.scraper.recheckMissing(true)
	}
	deadline := time.Now().Add(2 * time.Second)
	for body.Load() == "" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := body.Load().(string); !strings.Contains(got, `"max_completion_tokens":1`) || strings.Contains(got, `"max_tokens"`) {
		t.Fatalf("probe body %s", got)
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://e/v1","endpoints":["/embeddings"],"auth_probe":true}]}]}`)); err == nil {
		t.Fatal("auth_probe on a backend without chat loaded")
	}
}

// a97RevokeOnRead revokes the key as the request's body is first read.
type a97RevokeOnRead struct {
	r      io.Reader
	revoke func()
	once   sync.Once
}

func (a *a97RevokeOnRead) Read(p []byte) (int, error) {
	a.once.Do(a.revoke)
	return a.r.Read(p)
}

// M2: a response-header timeout before any connection proves nothing was
// sent: no hold is charged, and another backend may take the request. One
// after a connection is still charged (the backend may be generating).
func TestAudit101UnsentHeaderTimeoutNotCharged(t *testing.T) {
	const cfgOne = `{"response_header_seconds":1,"models":[{"name":"m","max_output_tokens":100,"backends":[{"url":"http://hang/v1","metrics":"off"}]}]}`
	chat := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	quota := func(s *Server) (string, string) {
		tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
		if err != nil {
			t.Fatal(err)
		}
		return tok, k.ID
	}
	// Unsent, nowhere else to go.
	s, _ := a15Server(t, cfgOne, a101NoConn)
	s.scraper = nil
	tok, id := quota(s)
	w := a14Request(s, tok, "/v1/chat/completions", chat)
	rec := s.usage.Recent(1)[0]
	if w.Code < 500 || rec.ChargedHold || rec.TokensUnknown || rec.Uncounted != 0 {
		t.Fatalf("unsent: %d charged_hold=%v unknown=%v uncounted=%d %s", w.Code, rec.ChargedHold, rec.TokensUnknown, rec.Uncounted, w.Body.String())
	}
	if used, _ := s.usage.KeyTokens(id, time.Now()); used != 0 {
		t.Fatalf("unsent: %d tokens charged", used)
	}
	// Unsent, then another backend answers.
	s, _ = a15Server(t, `{"response_header_seconds":1,"models":[{"name":"m","max_output_tokens":100,"backends":[
		{"url":"http://hang/v1","metrics":"off"},{"url":"http://ok/v1","metrics":"off","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "hang" {
			return a101NoConn(r)
		}
		return a15OK(r)
	})
	s.scraper = nil
	tok, _ = quota(s)
	if w := a14Request(s, tok, "/v1/chat/completions", chat); w.Code != 200 {
		t.Fatalf("unsent, with another backend: %d %s", w.Code, w.Body.String())
	}
	if rec := s.usage.Recent(1)[0]; rec.ChargedHold || rec.Uncounted != 0 || rec.UncountedTokens != 0 {
		t.Fatalf("failed over: charged_hold=%v uncounted=%d (%d tokens)", rec.ChargedHold, rec.Uncounted, rec.UncountedTokens)
	}
	// Sent (a connection was handed over), no answer: charged as before.
	s, _ = a15Server(t, cfgOne, func(r *http.Request) (*http.Response, error) {
		if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
			tr.GetConn(r.URL.Host)
			tr.GotConn(httptrace.GotConnInfo{})
		}
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	s.scraper = nil
	tok, id = quota(s)
	if w := a14Request(s, tok, "/v1/chat/completions", chat); w.Code != 504 {
		t.Fatalf("sent: %d %s", w.Code, w.Body.String())
	}
	if rec := s.usage.Recent(1)[0]; !rec.ChargedHold || !rec.TokensUnknown {
		t.Fatalf("sent: charged_hold=%v unknown=%v", rec.ChargedHold, rec.TokensUnknown)
	}
	if used, _ := s.usage.KeyTokens(id, time.Now()); used == 0 {
		t.Fatal("sent: its hold wasn't charged")
	}
}

// M3: an answer that isn't valid UTF-8 is no answer: a buffered one is a
// 502, a stream ends with an in-band error, keyed backend or not. A valid
// character split across reads is fine.
func TestAudit101InvalidUTF8Refused(t *testing.T) {
	chunk := func(text string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"` + text + `"},"finish_reason":null}]}` + "\n\n"
	}
	end := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	for _, key := range []string{"", `,"api_key":"sk-provider-0123456789abcdef"`} {
		var body atomic.Value
		var s *Server
		var tok string
		fresh := func() { // a refused answer cools the backend: each case gets its own
			s, tok = a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"`+key+`}]}]}`, func(r *http.Request) (*http.Response, error) {
				parts := body.Load().([]string)
				ctype := "application/json"
				if strings.HasPrefix(parts[0], "data:") {
					ctype = "text/event-stream"
				}
				resp := a14Response(r, ctype, strings.NewReader(""))
				resp.Body = io.NopCloser(&a101Chunks{parts: append([]string(nil), parts...)})
				return resp, nil
			})
			s.scraper = nil
		}
		fresh()
		body.Store([]string{"{\"id\":\"c\",\"object\":\"chat.completion\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"bad \xff\"},\"finish_reason\":\"stop\"}]}"})
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 502 {
			t.Fatalf("key=%v buffered \\xff: %d %q", key != "", w.Code, w.Body.String())
		}
		stream := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
		fresh()
		body.Store([]string{chunk("ok"), chunk("bad \xff"), end})
		w := a14Request(s, tok, "/v1/chat/completions", stream)
		if strings.Contains(w.Body.String(), "\xff") || !strings.Contains(w.Body.String(), "upstream_invalid_event") {
			t.Fatalf("key=%v stream \\xff: %d %q", key != "", w.Code, w.Body.String())
		}
		if r := s.usage.Recent(1)[0]; r.Fail != failProtocol {
			t.Fatalf("key=%v stream \\xff recorded %q (%s)", key != "", r.Fail, r.Error)
		}
		// "é" is \xc3\xa9: split between two reads.
		e := chunk("caf\xc3\xa9")
		cut := strings.Index(e, "\xa9")
		fresh()
		body.Store([]string{e[:cut], e[cut:], end})
		w = a14Request(s, tok, "/v1/chat/completions", stream)
		if w.Code != 200 || !strings.Contains(w.Body.String(), "café") || strings.Contains(w.Body.String(), `"error"`) {
			t.Fatalf("key=%v split é: %d %q", key != "", w.Code, w.Body.String())
		}
		if r := s.usage.Recent(1)[0]; r.incomplete() {
			t.Fatalf("key=%v split é recorded failed: %s", key != "", r.Error)
		}
	}
}

// M4: models with a context window but no output ceiling are named at startup.
func TestAudit101OutputCeilingNote(t *testing.T) {
	cfg := &Config{Models: []ModelConfig{
		{Name: "windowed", Backends: []BackendConfig{{URL: "http://a/v1", ContextTokens: 8192}}},
		{Name: "capped", MaxOutputTokens: 512, Backends: []BackendConfig{{URL: "http://b/v1", ContextTokens: 8192}}},
		{Name: "plain", Backends: []BackendConfig{{URL: "http://c/v1"}}},
	}}
	note, _, _ := strings.Cut(outputCeilingNote(cfg), " set context_tokens")
	if note != "windowed" {
		t.Fatalf("note: %q", note)
	}
	cfg.Models[0].MaxOutputTokens = 512
	if note := outputCeilingNote(cfg); note != "" {
		t.Fatalf("every windowed model has a ceiling: %q", note)
	}
}

// a101NoConn is a transport that asks for a connection and never gets one
// (a dial or TLS handshake that hangs), until the request is cancelled.
func a101NoConn(r *http.Request) (*http.Response, error) {
	if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
		tr.GetConn(r.URL.Host)
	}
	<-r.Context().Done()
	return nil, r.Context().Err()
}

// a101Chunks is a body that comes in separate reads, so a character can be
// split between two of them.
type a101Chunks struct{ parts []string }

func (c *a101Chunks) Read(p []byte) (int, error) {
	if len(c.parts) == 0 {
		return 0, io.EOF
	}
	n := copy(p, c.parts[0])
	c.parts[0] = c.parts[0][n:]
	if c.parts[0] == "" {
		c.parts = c.parts[1:]
	}
	return n, nil
}

// M1: a route's defaults and overrides in llama.cpp's spellings follow the
// same precedence as the OpenAI ones (a default yields, an override wins),
// and a default n_cmpl doesn't break the Responses API.
func TestAudit109NativeParamsPrecedence(t *testing.T) {
	var sent atomic.Value
	s, tok := a15Server(t, `{"models":[
		{"name":"dflt","defaults":{"n_predict":8,"n_cmpl":2},"backends":[{"url":"http://gpu/v1","metrics":"off"}]},
		{"name":"ovr","overrides":{"n_predict":8},"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a108Sent(&sent))
	s.scraper = nil
	ask := func(path, body string) (int, map[string]json.RawMessage) {
		sent.Store(map[string]json.RawMessage(nil))
		w := a14Request(s, tok, path, body)
		return w.Code, sent.Load().(map[string]json.RawMessage)
	}
	chat := func(model, extra string) string {
		return `{"model":"` + model + `",` + extra + `"messages":[{"role":"user","content":"hi"}]}`
	}
	if code, m := ask("/v1/chat/completions", chat("dflt", `"max_tokens":1,`)); code != 200 || string(m["max_tokens"]) != "1" || string(m["n"]) != "2" {
		t.Fatalf("default n_predict under a client max_tokens: %d max_tokens=%s n=%s", code, m["max_tokens"], m["n"])
	}
	if code, m := ask("/v1/chat/completions", chat("ovr", `"max_tokens":1,`)); code != 200 || string(m["max_tokens"]) != "8" {
		t.Fatalf("override n_predict over a client max_tokens: %d max_tokens=%s", code, m["max_tokens"])
	}
	if code, m := ask("/v1/chat/completions", chat("dflt", ``)); code != 200 || string(m["max_tokens"]) != "8" {
		t.Fatalf("default n_predict alone: %d max_tokens=%s", code, m["max_tokens"])
	}
	// (The fake backend answers in chat's shape, so the router's answer is a
	// 502; what matters is that it was sent, not refused, and how.)
	code, m := ask("/v1/responses", `{"model":"dflt","input":"hi"}`)
	if code == 400 || m == nil {
		t.Fatalf("a default n_cmpl broke Responses: %d (sent %v)", code, m != nil)
	}
	for _, k := range []string{"n", "n_cmpl", "n_predict"} {
		if _, ok := m[k]; ok {
			t.Fatalf("Responses sent %s", k)
		}
	}
}

// Every engine-only field is removed from what a backend is sent, from any
// endpoint, unless the backend allows it (engine_fields); what was removed
// is said in applied.
func TestAudit110EngineFieldsStripped(t *testing.T) {
	var sent atomic.Value
	var s *Server
	var tok string
	fresh := func() { // the fake backend answers in chat's shape: other endpoints' answers fail, and cool it
		s, tok = a15Server(t, `{"models":[
			{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]},
			{"name":"trusted","backends":[{"url":"http://gpu2/v1","metrics":"off","engine_fields":["priority","chat_template"]}]}]}`, a108Sent(&sent))
		s.scraper = nil
	}
	var extra strings.Builder
	for _, k := range engineFieldNames() {
		extra.WriteString(`"` + k + `":1,`)
	}
	for _, c := range []struct{ path, body string }{
		{"/v1/chat/completions", `{"model":"m",` + extra.String() + `"messages":[{"role":"user","content":"hi"}]}`},
		{"/v1/completions", `{"model":"m",` + extra.String() + `"prompt":"hi"}`},
		{"/v1/embeddings", `{"model":"m",` + extra.String() + `"input":"hi"}`},
		{"/v1/responses", `{"model":"m",` + extra.String() + `"input":"hi"}`},
	} {
		fresh()
		sent.Store(map[string]json.RawMessage(nil))
		w := a14Request(s, tok, c.path, c.body)
		m := sent.Load().(map[string]json.RawMessage)
		if m == nil {
			t.Fatalf("%s: nothing sent (%d %s)", c.path, w.Code, w.Body.String())
		}
		for _, k := range engineFieldNames() {
			if _, ok := m[k]; ok {
				t.Fatalf("%s: %s was sent", c.path, k)
			}
		}
		if r := s.usage.Recent(1)[0]; !strings.Contains(r.Applied, "priority") {
			t.Fatalf("%s: applied %q doesn't say what was removed", c.path, r.Applied)
		}
	}
	// The template inside chat_template_kwargs too; the other kwargs pass.
	fresh()
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","chat_template_kwargs":{"chat_template":"{{x}}","enable_thinking":false},"messages":[{"role":"user","content":"hi"}]}`)
	if kw := string(sent.Load().(map[string]json.RawMessage)["chat_template_kwargs"]); strings.Contains(kw, "chat_template") || !strings.Contains(kw, "enable_thinking") {
		t.Fatalf("chat_template_kwargs sent %s", kw)
	}
	// A backend that allows them gets them; the rest are still removed.
	a14Request(s, tok, "/v1/chat/completions", `{"model":"trusted","priority":5,"chat_template":"{{x}}","lora":[1],"messages":[{"role":"user","content":"hi"}]}`)
	m := sent.Load().(map[string]json.RawMessage)
	if string(m["priority"]) != "5" || m["chat_template"] == nil || m["lora"] != nil {
		t.Fatalf("trusted backend sent priority=%s chat_template=%s lora=%s", m["priority"], m["chat_template"], m["lora"])
	}
}

// M2: chat's cap spellings are one field for defaults and overrides: a
// default yields to the client's cap in either spelling, an override (or its
// null, n_predict's included) replaces it in either, and the ceiling applies
// after.
func TestAudit111CapPrecedenceOneField(t *testing.T) {
	for _, c := range []struct {
		name, params, capField, client string
		want                           string // the cap sent, in whichever spelling
	}{
		{"default yields to the other spelling", `"defaults":{"max_tokens":8}`, "", `"max_completion_tokens":32,`, "32"},
		{"override replaces the other spelling", `"overrides":{"max_tokens":8}`, "", `"max_completion_tokens":2,`, "8"},
		{"override n_predict replaces the other spelling", `"overrides":{"n_predict":8}`, "", `"max_completion_tokens":2,`, "8"},
		{"null override n_predict removes the cap", `"overrides":{"n_predict":null}`, "", `"max_tokens":2,`, "64"},
		{"null override removes the other spelling", `"overrides":{"max_tokens":null}`, "", `"max_completion_tokens":2,`, "64"},
		{"override with cap_field", `"overrides":{"max_tokens":8}`, `,"cap_field":"max_completion_tokens"`, `"max_completion_tokens":2,`, "8"},
		{"default with cap_field", `"defaults":{"max_completion_tokens":8}`, `,"cap_field":"max_tokens"`, `"max_tokens":32,`, "32"},
	} {
		var sent atomic.Value
		s, tok := a15Server(t, `{"models":[{"name":"m","max_output_tokens":64,`+c.params+`,"backends":[{"url":"http://gpu/v1","metrics":"off"`+c.capField+`}]}]}`, a108Sent(&sent))
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m",`+c.client+`"messages":[{"role":"user","content":"hi"}]}`)
		m, _ := sent.Load().(map[string]json.RawMessage)
		if w.Code != http.StatusOK || m == nil {
			t.Fatalf("%s: %d %s", c.name, w.Code, w.Body.String())
		}
		mt, mct := string(m["max_tokens"]), string(m["max_completion_tokens"])
		if mt != "" && mct != "" {
			t.Fatalf("%s: both spellings sent (max_tokens=%s max_completion_tokens=%s)", c.name, mt, mct)
		}
		if got := mt + mct; got != c.want {
			t.Fatalf("%s: cap sent %q, want %s (applied %q)", c.name, got, c.want, s.usage.Recent(1)[0].Applied)
		}
	}
}

// M2: one source giving both chat spellings, disagreeing, is refused at load.
func TestAudit111CapSpellingsConflictInOneSource(t *testing.T) {
	load := func(raw string) error {
		_, err := loadConfigData(filepath.Join(t.TempDir(), "config.json"), []byte(raw))
		return err
	}
	if load(`{"models":[{"name":"m","defaults":{"max_tokens":8,"max_completion_tokens":16},"backends":[{"url":"http://gpu/v1"}]}]}`) == nil {
		t.Fatal("defaults with two different caps were accepted")
	}
	if err := load(`{"models":[{"name":"m","overrides":{"max_tokens":8,"max_completion_tokens":8},"backends":[{"url":"http://gpu/v1"}]}]}`); err != nil {
		t.Fatalf("the same cap in both spellings: %v", err)
	}
}

// H1: the template is cut out of chat_template_kwargs in place, without a
// map of every member: at most one copy of the object, nothing when there
// is no template to remove.
func TestAudit114WideKwargs(t *testing.T) {
	for _, template := range []bool{false, true} {
		kw := a114WideKwargs(200000, template)
		body := map[string]json.RawMessage{"chat_template_kwargs": json.RawMessage(kw)}
		got := allocBytes(func() { stripEngineFields(body, nil) })
		out := body["chat_template_kwargs"]
		limit := uint64(2 * len(kw))
		if !template {
			limit = uint64(len(kw) / 10)
		}
		if got > limit {
			t.Fatalf("template=%v: %d bytes allocated for a %d-byte object (limit %d)", template, got, len(kw), limit)
		}
		if strings.Contains(string(out), "chat_template") || !strings.Contains(string(out), `"k199999":0`) || !json.Valid(out) {
			t.Fatalf("template=%v: kwargs became %.80s…", template, out)
		}
	}
	// Through the handler: removed and said, the other kwargs passed as sent.
	var sent atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a108Sent(&sent))
	s.scraper = nil
	kw := a114WideKwargs(20000, true)
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","chat_template_kwargs":`+kw+`,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	want := strings.Replace(kw, `,"chat_template":"{{x}}"`, "", 1)
	if got := string(sent.Load().(map[string]json.RawMessage)["chat_template_kwargs"]); got != want {
		t.Fatalf("sent %.80s…", got)
	}
	if r := s.usage.Recent(1)[0]; !strings.Contains(r.Applied, "chat_template_kwargs.chat_template") {
		t.Fatalf("applied %q", r.Applied)
	}
}

// a114WideKwargs is a chat_template_kwargs object of n members, with a
// chat_template last when template.
func a114WideKwargs(n int, template bool) string {
	var b strings.Builder
	b.WriteByte('{')
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"k%d":0`, i)
	}
	if template {
		b.WriteString(`,"chat_template":"{{x}}"`)
	}
	b.WriteByte('}')
	return b.String()
}

// allocBytes is what fn allocates, in bytes.
func allocBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// M4: a part with too many header lines is refused by the parser before
// it builds their map, with the router's message; the limit is the router's.
func TestAudit115MultipartHeadersBounded(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(src, []byte(fmt.Sprintf("//go:debug multipartmaxheaders=%d\n", maxPartHeaders))) {
		t.Fatalf("main.go's multipartmaxheaders isn't maxPartHeaders (%d)", maxPartHeaders)
	}
	data := a115Headers(9000)
	var perr error
	got := allocBytes(func() { _, perr = parseMultipartForm(data, "audit") })
	if perr == nil || !strings.Contains(perr.Error(), "header lines") {
		t.Fatalf("error %v", perr)
	}
	if got > uint64(2*len(data)) {
		t.Fatalf("%d bytes allocated refusing a %d-byte form", got, len(data))
	}
	// a115Headers(n) has n+1 lines (Content-Disposition too): 32 pass, 33 don't.
	if _, err := parseMultipartForm(a115Headers(maxPartHeaders-1), "audit"); err != nil {
		t.Fatalf("%d header lines: %v", maxPartHeaders, err)
	}
	if _, err := parseMultipartForm(a115Headers(maxPartHeaders), "audit"); err == nil || !strings.Contains(err.Error(), "header lines") {
		t.Fatalf("%d header lines: %v", maxPartHeaders+1, err)
	}
}

// M5: the backend's first output is timed when it arrives, not after a
// slow client took it; ttft_ms is still when the client got it.
func TestAudit115UpstreamTTFTBeforeWrite(t *testing.T) {
	for _, key := range []string{"", `,"api_key":"sk-provider-0123456789abcdef"`} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"`+key+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), nil
		})
		s.scraper = nil
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		w := &a115SlowFirst{ResponseRecorder: httptest.NewRecorder()}
		s.routes().ServeHTTP(w, req)
		r := s.usage.Recent(1)[0]
		if !w.slowed || r.UpstreamTTFTMs <= 0 || r.UpstreamTTFTMs >= 100 || r.TTFTMs < 200 {
			t.Fatalf("key=%q: upstream %d ms, client %d ms (slowed %v)", key, r.UpstreamTTFTMs, r.TTFTMs, w.slowed)
		}
	}
}

// a115Headers is a form whose one part has n header lines.
func a115Headers(n int) []byte {
	var b strings.Builder
	b.WriteString("--audit\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x\"\r\n")
	for i := range n {
		fmt.Fprintf(&b, "X-%d: a\r\n", i)
	}
	b.WriteString("\r\nx\r\n--audit--\r\n")
	return []byte(b.String())
}

// a115SlowFirst blocks its first write of generated output.
type a115SlowFirst struct {
	*httptest.ResponseRecorder
	slowed bool
}

func (w *a115SlowFirst) Write(p []byte) (int, error) {
	if !w.slowed && bytes.Contains(p, []byte(`"content":"hello`)) {
		w.slowed = true
		time.Sleep(250 * time.Millisecond)
	}
	return w.ResponseRecorder.Write(p)
}

// M5: under require_limits, a model whose backends declare context_tokens
// needs max_output_tokens; one that can't generate doesn't.
func TestAudit118CeilingRequired(t *testing.T) {
	const limits = `"require_limits":true,"media_urls":"public","max_generation_seconds":60,"max_request_seconds":90,`
	for cfg, refused := range map[string]bool{
		`{` + limits + `"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":2,"context_tokens":8192}]}]}`:                                   true,
		`{` + limits + `"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":2,"context_tokens":8192,"endpoints":["/chat/completions"]}]}]}`: true,
		`{` + limits + `"models":[{"name":"m","max_output_tokens":16384,"backends":[{"url":"http://gpu/v1","max_concurrent":2,"context_tokens":8192}]}]}`:         false,
		`{` + limits + `"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":2}]}]}`:                                                         false,
		`{` + limits + `"models":[{"name":"e","backends":[{"url":"http://gpu/v1","max_concurrent":2,"context_tokens":8192,"endpoints":["/embeddings"]}]}]}`:       false,
		`{"require_limits":false,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","context_tokens":8192}]}]}`:                                             false,
	} {
		_, err := loadConfigData("", []byte(cfg))
		if got := err != nil && strings.Contains(err.Error(), "context_tokens without max_output_tokens"); got != refused {
			t.Errorf("%s: %v", cfg, err)
		}
	}
	// Without require_limits, the startup note still names it.
	cfg, err := loadConfigData("", []byte(`{"require_limits":false,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","context_tokens":8192}]}]}`))
	if err != nil || !strings.Contains(outputCeilingNote(cfg), "m set context_tokens") {
		t.Fatalf("note: %q %v", outputCeilingNote(cfg), err)
	}
}

// ROUTE-002: a backend that can't serve the request (unsupported) gets no
// prompt to count; the one that can does, for a key without quotas too (one
// count per request).
func TestA130CapabilityBeforeCount(t *testing.T) {
	raw := "{" + a123Limits + `"models":[{"name":"m","max_prompt_tokens":1000,"max_output_tokens":10,"backends":[` +
		`{"url":"http://plain.invalid/v1","tokenizer":"vllm","max_concurrent":4,"unsupported":["tools"]},` +
		`{"url":"http://tools.invalid/v1","tokenizer":"vllm","max_concurrent":4,"priority":1}]}]}`
	var mu sync.Mutex
	seen := map[string]int{}
	s, token := a14Server(t, raw, func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		seen[r.URL.Host+" "+r.URL.Path]++
		mu.Unlock()
		if r.URL.Path == "/tokenize" {
			return a14Response(r, "application/json", strings.NewReader(`{"count":7}`)), nil
		}
		return a15OK(r)
	})
	body := `{"model":"m","messages":[{"role":"user","content":"hello"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}]}`
	if w := a14Request(s, token, "/v1/chat/completions", body); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	mu.Lock()
	defer mu.Unlock()
	for k, n := range seen {
		if strings.HasPrefix(k, "plain.invalid ") {
			t.Errorf("the backend without tools got %d %s", n, k)
		}
	}
	if seen["tools.invalid /tokenize"] != 1 || seen["tools.invalid /v1/chat/completions"] != 1 {
		t.Fatalf("the backend with tools: %v", seen)
	}
	if r := s.usage.Recent(1)[0]; r.Tokenized != 1 || r.Estimated {
		t.Fatalf("tokenized=%d estimated=%t", r.Tokenized, r.Estimated)
	}
}

// While the Caddy waiver for GO-2026-6859 (MaxBytesReader, in Caddy's Go
// 1.27.3) stands, the Caddy template has no request_body limit, the code
// that reaches it; the router bounds bodies itself (max_body_mb).
func TestA131CaddyNoRequestBody(t *testing.T) {
	waivers, err := os.ReadFile("deploy/caddy-waivers.txt")
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`(?m)^GO-2026-6859 `).Match(waivers) {
		t.Skip("GO-2026-6859 is no longer waived: request_body may be used again")
	}
	src, err := os.ReadFile("deploy/Caddyfile.example")
	if err != nil {
		t.Fatal(err)
	}
	for i, line := range strings.Split(string(src), "\n") {
		code, _, _ := strings.Cut(line, "#")
		if strings.Contains(code, "request_body") || strings.Contains(code, "max_size") {
			t.Fatalf("deploy/Caddyfile.example:%d: %s (GO-2026-6859 is waived: Caddy must not wrap bodies in MaxBytesReader)", i+1, strings.TrimSpace(line))
		}
	}
}

// LIFE-001: cancelling a batch that already stopped on a storage failure
// keeps storage_error.
func TestFix0773CancelKeepsStorageError(t *testing.T) {
	be := &f76Backend{block: make(chan struct{})}
	s, _ := f76Server(t, "", be)
	tok, _, _ := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	id := f76Batch(t, s, tok, f76Lines(1, func(int) string { return "m" }))
	deadline := time.Now().Add(3 * time.Second)
	for be.inside.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	s.batches.mu.Lock()
	r := s.batches.runs[id]
	if r == nil {
		s.batches.mu.Unlock()
		close(be.block)
		t.Fatal("no run")
	}
	s.batches.storageFailed(r, errors.New("disk failed"))
	s.batches.mu.Unlock()
	if _, ok, _ := s.batches.cancel(id); !ok {
		t.Fatal("cancel")
	}
	close(be.block)
	b := f76Wait(t, s, tok, id, terminalStatus)
	if b.Status != "failed" || b.Errors == nil || b.Errors.Data[0].Code != "storage_error" {
		t.Fatalf("after a storage failure and a cancel: %s %+v", b.Status, b.Errors)
	}
}
