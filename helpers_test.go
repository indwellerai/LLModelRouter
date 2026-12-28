package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"llmodelrouter/internal/sse"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// listingUpstream serves /v1/models with the given ids and counts chat calls;
// models it doesn't list get a 404 like a real server.
func listingUpstream(t *testing.T, ids ...string) (*httptest.Server, *atomic.Int32) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			var data []map[string]string
			for _, id := range ids {
				data = append(data, map[string]string{"id": id})
			}
			json.NewEncoder(w).Encode(map[string]any{"data": data})
		case "/v1/chat/completions":
			calls.Add(1)
			var req struct{ Model string }
			json.NewDecoder(r.Body).Decode(&req)
			for _, id := range ids {
				if id == req.Model {
					w.Header().Set("Content-Type", "application/json")
					io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
					return
				}
			}
			w.WriteHeader(404)
			io.WriteString(w, `{"error":{"message":"model not found"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

// slowUpstream answers after delay and tracks the highest concurrency seen.
func slowUpstream(t *testing.T, delay time.Duration) (*httptest.Server, *atomic.Int32) {
	var cur, peak atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		n := cur.Add(1)
		defer cur.Add(-1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(delay)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(srv.Close)
	return srv, &peak
}

// scriptedSSE answers every chat request with the given raw SSE text, then
// closes the connection (or hangs while hold is set).
func scriptedSSE(t *testing.T, raw string, hold bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" && r.URL.Path != "/v1/responses" {
			http.NotFound(w, r)
			return
		}
		io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, raw)
		w.(http.Flusher).Flush()
		if hold {
			<-r.Context().Done()
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func streamOnce(t *testing.T, e *testEnv, path string) (string, Record) {
	t.Helper()
	return streamOnceN(t, e, path, 1)
}

// streamOnceN is streamOnce asking for n choices (a backend may only send
// indices below n).
func streamOnceN(t *testing.T, e *testEnv, path string, n int) (string, Record) {
	t.Helper()
	resp, body := e.do(t, "POST", path, e.token, fmt.Sprintf(`{"model":"m","stream":true,"messages":[],"n":%d}`, n))
	if resp.StatusCode != 200 {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	return body, lastRecord(t, e)
}

// benchAnswered checks that a benchmarked request was answered: a 200 whose
// body reads to the end and has choices. An error response or a cut-off body
// is not completed work (before, the proxy benchmarks counted
// any response).
func benchAnswered(resp *http.Response, err error) error {
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	switch {
	case err != nil:
		return fmt.Errorf("reading the answer: %w", err)
	case resp.StatusCode != http.StatusOK:
		return fmt.Errorf("status %d: %.200s", resp.StatusCode, body)
	case !strings.Contains(string(body), `"choices"`):
		return fmt.Errorf("no choices in the answer: %.200s", body)
	}
	return nil
}

func hist(n int, fn func(i int, p *HistPoint)) []HistPoint {
	out := make([]HistPoint, n)
	for i := range out {
		fn(i, &out[i])
	}
	return out
}

func lastRecordWhere(t *testing.T, e *testEnv, ok func(Record) bool) Record {
	t.Helper()
	for _, r := range e.s.usage.Recent(20) {
		if ok(r) {
			return r
		}
	}
	t.Fatal("no matching record")
	return Record{}
}

// rawPost sends a request that declares a 100-byte body but delivers only one
// byte, then waits for the status line.
func rawPost(t *testing.T, base, path, auth string) (int, time.Duration) {
	t.Helper()
	c, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	req := "POST " + path + " HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 100\r\n"
	if auth != "" {
		req += "Authorization: Bearer " + auth + "\r\n"
	}
	c.Write([]byte(req + "\r\n{"))
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	t0 := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		return 0, time.Since(t0)
	}
	resp.Body.Close()
	return resp.StatusCode, time.Since(t0)
}

// hangUp accepts a request, reads it, and closes the connection without an
// answer: the backend may have done the work.
func hangUp(t *testing.T, calls *atomic.Int32) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.Copy(io.Discard, r.Body)
		c, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			c.Close()
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// fixedSSE answers every request with the given SSE body.
func fixedSSE(t *testing.T, body string) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// useSummary switches a test router to error_detail "summary" (the default
// is "class"), for tests that check the backend's error text.
func useSummary(e *testEnv) {
	cfg := *e.s.cfg.Load()
	cfg.ErrorDetail = "summary"
	e.s.storeConfig(&cfg)
}

func sseChunkText(s string) string {
	b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]string{"content": s}}}})
	return "data: " + string(b) + "\n\n"
}

// streamedText joins the content deltas a client received.
func streamedText(t *testing.T, body string) string {
	var out strings.Builder
	for line := range strings.Lines(body) {
		d, ok := strings.CutPrefix(strings.TrimSpace(line), "data: ")
		if !ok || d == "[DONE]" {
			continue
		}
		var c struct {
			Choices []struct {
				Delta struct{ Content string } `json:"delta"`
			} `json:"choices"`
		}
		json.Unmarshal([]byte(d), &c)
		for _, ch := range c.Choices {
			out.WriteString(ch.Delta.Content)
		}
	}
	return out.String()
}

const auditKey = "sk-SPLITKEY-0123456789abcdef"

func metricsBody(t *testing.T, e *testEnv) string {
	t.Helper()
	_, body := e.do(t, "GET", "/metrics", adminKey, "")
	return body
}

type a14Transport func(*http.Request) (*http.Response, error)

func (f a14Transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func a14Cfg(t *testing.T, raw string) *Config {
	t.Helper()
	c, err := loadConfigData(t.TempDir()+"/config.json", []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func a14Server(t *testing.T, raw string, tr a14Transport) (*Server, string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := newServer(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeStores(s) })
	s.client = &http.Client{Transport: tr}
	token, _, err := s.keys.Add("audit", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s, token
}

func a14Request(s *Server, token, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}

func a14Response(r *http.Request, ctype string, body io.Reader) *http.Response {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{ctype}}, Body: io.NopCloser(body), Request: r}
}

// streamText joins the content deltas a client of a chat stream sees.
func streamText(body string) string {
	var text string
	for _, event := range strings.Split(body, "\n\n") {
		var ch struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		data, _ := sse.Data([]byte(event))
		if json.Unmarshal(data, &ch) == nil {
			for _, c := range ch.Choices {
				text += c.Delta.Content
			}
		}
	}
	return text
}

func a15Server(t *testing.T, raw string, tr a14Transport) (*Server, string) {
	t.Helper()
	return a14Server(t, raw, tr)
}

func a15OK(r *http.Request) (*http.Response, error) {
	return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
}

func a16Allocs(f func()) uint64 {
	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	f()
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc
}

var _ = context.Background

func must(b []byte, _ bool) []byte { return b }

func a20Get(s *Server, tok, path string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}

// failingBody returns part of an answer, then an unexpected EOF.
type failingBody struct{ r io.Reader }

func (f *failingBody) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	if err == io.EOF {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (f *failingBody) Close() error { return nil }

// respServer answers /responses with a stored response whose id (and first
// output item) is per backend host, or streams one when asked.
func respServer(t *testing.T, cfg string, calls *atomic.Int32) (*Server, string) {
	return a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		if calls != nil {
			calls.Add(1)
		}
		var body struct {
			Stream bool `json:"stream"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		if body.Stream {
			return a14Response(r, "text/event-stream", strings.NewReader(
				"data: {\"type\":\"response.\\u0063reated\",\"response\":{\"id\":\"resp_E\",\"status\":\"in_progress\",\"output\":[]}}\n\n"+
					"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_E\",\"status\":\"completed\",\"output\":[]}}\n\n")), nil
		}
		return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[{"id":"msg_`+r.URL.Host+`","type":"message","role":"assistant","content":[]}]}`)), nil
	})
}

// slowWriter blocks one write (the second) for a while, like a client that
// reads slowly.
type slowWriter struct {
	*httptest.ResponseRecorder
	n     int
	delay time.Duration
}

func (s *slowWriter) Write(b []byte) (int, error) {
	if s.n++; s.n == 2 {
		time.Sleep(s.delay)
	}
	return s.ResponseRecorder.Write(b)
}

// ctxReader fails its reads once ctx is done.
type ctxReader struct {
	ctx context.Context
	r   *strings.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) > 64 {
		p = p[:64] // a few events per read, as off a network
	}
	return c.r.Read(p)
}

// soleCalKey is the calibration key of model name's only backend.
func soleCalKey(s *Server, name string) string {
	r := s.router.Load().exact[name]
	b := r.Backends[0]
	up := b.Model
	if up == "" {
		up = r.Name
	}
	return calKey(attempt{route: r, backend: b, upstream: up})
}

var _ = errors.New

var _ atomic.Bool

// within fails the test if fn doesn't return in d (a parser that loops).
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { fn(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s didn't return within %s", what, d)
	}
}

// wideDelta is a Responses object delta with n fields.
func wideDelta(n int) []byte {
	var b strings.Builder
	b.WriteString(`{"type":"response.shell_call_output_content.delta","item_id":"i","output_index":0,"delta":{`)
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"f%d":"v"`, i)
	}
	b.WriteString(`}}`)
	return []byte(b.String())
}

// deepStrings collects every string a client could get by decoding v,
// decoding again any string that is itself JSON (up to depth levels).
func deepStrings(raw string, depth int) []string {
	var v any
	if json.Unmarshal([]byte(raw), &v) != nil {
		return []string{raw}
	}
	var out []string
	var walk func(any)
	walk = func(v any) {
		switch x := v.(type) {
		case string:
			out = append(out, x)
			if depth > 0 {
				out = append(out, deepStrings(x, depth-1)...)
			}
		case map[string]any:
			for k, e := range x {
				out = append(out, k)
				walk(e)
			}
		case []any:
			for _, e := range x {
				walk(e)
			}
		}
	}
	walk(v)
	return out
}

// a45Leaked reports whether what the client got holds secret: joined per
// field and decoded as a client would (a46Assemble, independent of the
// router's own readers).
func a45Leaked(body, secret string) bool { return a46Leaked(body, secret) }

// a46Assemble joins a stream the way a client does, independently of the
// router's own readers (eventTexts): each event decoded with encoding/json,
// every string field of a choice's delta joined by its path, tool calls by
// their index; Responses deltas by event type and item. Returns path -> text.
func a46Assemble(body string) map[string]string {
	out := map[string]*strings.Builder{}
	add := func(k, v string) {
		if out[k] == nil {
			out[k] = &strings.Builder{}
		}
		out[k].WriteString(v)
	}
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		switch x := v.(type) {
		case string:
			add(prefix, x)
		case map[string]any:
			keys := make([]string, 0, len(x))
			for k := range x {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				walk(prefix+"."+k, x[k])
			}
		case []any:
			for i, e := range x {
				id := fmt.Sprint(i)
				if m, ok := e.(map[string]any); ok {
					if ix, ok := m["index"]; ok {
						id = fmt.Sprint(ix) // tool calls and choices join by their index
					}
				}
				walk(prefix+"["+id+"]", e)
			}
		}
	}
	for _, ev := range strings.Split(strings.ReplaceAll(body, "\r\n", "\n"), "\n\n") {
		var data strings.Builder
		for _, line := range strings.Split(ev, "\n") {
			if rest, ok := strings.CutPrefix(line, "data:"); ok {
				data.WriteString(strings.TrimPrefix(rest, " "))
			}
		}
		var m map[string]any
		if json.Unmarshal([]byte(data.String()), &m) != nil {
			continue
		}
		if chs, ok := m["choices"].([]any); ok {
			for i, c := range chs {
				cm, _ := c.(map[string]any)
				id := fmt.Sprint(i)
				if ix, ok := cm["index"]; ok {
					id = fmt.Sprint(ix)
				}
				walk("choice["+id+"].delta", cm["delta"])
				walk("choice["+id+"].text", cm["text"])
			}
		}
		if d, ok := m["delta"]; ok {
			walk(fmt.Sprint("r:", m["type"], ":", m["item_id"], ":", m["output_index"], ":", m["content_index"]), d)
		}
	}
	res := map[string]string{}
	for k, b := range out {
		res[k] = b.String()
	}
	return res
}

// a46Leaked reports whether a client assembling body (and decoding what it
// assembled, JSON inside strings included) gets secret.
func a46Leaked(body, secret string) bool {
	for _, v := range a46Assemble(body) {
		if strings.Contains(v, secret) {
			return true
		}
		for _, s := range deepStrings(v, 3) {
			if strings.Contains(s, secret) {
				return true
			}
		}
	}
	return false
}

func a46Relay(t *testing.T, wire, endpoint, secret string, choices int, stream bool) (*httptest.ResponseRecorder, Record) {
	t.Helper()
	s := &Server{}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	ct := "application/json"
	if stream {
		ct = "text/event-stream"
	}
	resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {ct}}, Body: io.NopCloser(strings.NewReader(wire))}
	r := Record{Endpoint: endpoint, Stream: stream, choices: choices, wantChoices: choices}
	w := httptest.NewRecorder()
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	s.relay(w, resp, &r, false, false, time.Now(), nil, time.Minute, ctx, cancel, &last, secret,
		&Config{MaxResponseMB: 64, MaxBufferedMB: 512, ErrorDetail: "class"}, nil)
	return w, r
}

func a50Gateway(r *http.Request) *http.Response {
	resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"bad gateway"}}`))
	resp.StatusCode = http.StatusBadGateway
	return resp
}

const a50Config = `{"models":[{"name":"m","backends":[{"url":"http://first/v1","metrics":"off"},{"url":"http://second/v1","priority":1,"metrics":"off"}]}]}`

const a50Body = `{"model":"m","max_tokens":100,"messages":[{"role":"user","content":"hello"}]}`

const a55Priced = `{"models":[{"name":"cloud","pricing":{"input":2,"output":8},"max_output_tokens":100,"backends":[{"url":"http://cloud/v1","metrics":"off"}]},
	{"name":"local","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`

// a55Server starts a router on its own config in dir (so a second one can
// start on the same data, as after a crash).
func a55Server(t *testing.T, dir string, tr a14Transport) *Server {
	t.Helper()
	p := filepath.Join(dir, "config.json")
	if err := os.WriteFile(p, []byte(a55Priced), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := newServer(p)
	if err != nil {
		t.Fatal(err)
	}
	s.client = &http.Client{Transport: tr}
	s.scraper = nil
	return s
}

func a56Ledger(t *testing.T) (*ledger, *Usage, string) {
	t.Helper()
	dir := t.TempDir()
	u, err := openUsage(filepath.Join(dir, "usage"))
	if err != nil {
		t.Fatal(err)
	}
	l := openLedger(filepath.Join(dir, "ledger.jsonl"), u)
	t.Cleanup(func() { l.Close(); u.Close() })
	return l, u, dir
}

func a56Hold(t *testing.T, l *ledger, tx string, at time.Time) {
	t.Helper()
	if err := l.hold(t.Context(), ledgerEntry{Tx: tx, ID: "shared", KeyID: "k", Tokens: 100, Time: at}, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
}

// a57JS extracts a top-level JS function (or statement) starting with
// prefix from web/app.js.
func a57JS(t *testing.T, src []byte, prefix string) string {
	t.Helper()
	i := bytes.Index(src, []byte(prefix))
	if i < 0 {
		t.Fatalf("%q not in app.js", prefix)
	}
	j := bytes.Index(src[i:], []byte("\n}\n"))
	if strings.HasPrefix(prefix, "let ") || strings.HasPrefix(prefix, "const ") {
		j = bytes.IndexByte(src[i:], '\n') - 1
	}
	return string(src[i:i+j+2]) + "\n"
}

func a58Until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(3 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal(what)
		}
	}
}

// a65Conv is a server with one model and a conversation of known size 20,
// owned by a new key (with quotas if quota).
func a65Conv(t *testing.T, cfg string, quota bool, tr a14Transport) (*Server, string) {
	t.Helper()
	s, _ := a15Server(t, cfg, tr)
	s.scraper = nil
	tpl := Key{Name: "k"}
	if quota {
		tpl.DailyTokens = 1000000
	}
	tok, k, _ := s.keys.AddWith(tpl)
	domain := s.router.Load().exact["r"].Backends[0].stateID()
	s.owners.add(domain, "conv_j", k.ID)
	s.owners.setSize(domain, "conv_j", 20)
	return s, tok
}

const a65Turn = `{"model":"r","max_output_tokens":10,"conversation":"conv_j","input":"hi"}`

// a65Journal sets up a saved owners file (conversation c of size 100,
// response r of size 50; as older builds wrote it if legacy) and a journal with
// the given content (a directory where it should be if dir), then opens it
// again as a restart would.
func a65Journal(t *testing.T, journal string, dir, legacy bool) *stateOwners {
	t.Helper()
	old := ownersSaveDelay
	ownersSaveDelay = time.Hour
	t.Cleanup(func() { ownersSaveDelay = old })
	path := filepath.Join(t.TempDir(), "state-owners.json")
	o := openStateOwners(path)
	o.add("d", "c", "k")
	o.add("d", "r", "k")
	o.setSize("d", "r", 50)
	ref := o.beginTurn("d", "c")
	o.recordResponse([]byte(`{"id":"r0","conversation":"c","usage":{"input_tokens":50,"output_tokens":50,"total_tokens":100}}`), "d", "k", &ref)
	o.endTurn(ref)
	o.Close()
	if legacy {
		data, _ := os.ReadFile(path)
		var f map[string]any
		json.Unmarshal(data, &f)
		delete(f, "conv_flags")
		for _, s := range f["sizes"].([]any) {
			delete(s.(map[string]any), "c")
		}
		data, _ = json.Marshal(f)
		os.WriteFile(path, data, 0o600)
	}
	jpath := strings.TrimSuffix(path, ".json") + ".turns"
	switch {
	case dir:
		os.Mkdir(jpath, 0o700)
	case journal != "":
		os.WriteFile(jpath, []byte(journal), 0o600)
	}
	o2 := openStateOwners(path)
	t.Cleanup(o2.Close)
	return o2
}

// mustRouter builds a router from a config.
func mustRouter(t *testing.T, conf string) *Router {
	t.Helper()
	s, _ := a15Server(t, conf, func(r *http.Request) (*http.Response, error) { return a15OK(r) })
	s.scraper = nil
	return s.router.Load()
}

var inputs atomic.Int64

// queued runs a second request behind a first that holds the only slot
// (max_concurrent 1), applies change while it waits, then lets the first
// finish: what happens to the waiting one is the test.
func queued(t *testing.T, cfg string, change func(s *Server)) (*httptest.ResponseRecorder, int64) {
	t.Helper()
	release := make(chan struct{})
	var calls atomic.Int64
	s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			<-release
		}
		return a15OK(r)
	})
	s.scraper = nil
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- a14Request(s, tok, "/v1/chat/completions", body) }()
	for calls.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() { second <- a14Request(s, tok, "/v1/chat/completions", body) }()
	time.Sleep(300 * time.Millisecond) // planned, and waiting for the slot
	change(s)
	close(release)
	if w := <-first; w.Code != 200 {
		t.Fatalf("first: %d %s", w.Code, w.Body.String())
	}
	select {
	case w := <-second:
		return w, calls.Load()
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting request never finished")
		return nil, 0
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

const a78Key = "sk-proj-ABC0123456789SECRET"

func a78Stream(t *testing.T, stream string) (*Server, string, Record) {
	t.Helper()
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+a78Key+`","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hello"}],"stream":true}`)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	return s, w.Body.String(), s.usage.Recent(1)[0]
}

// a80Config is a complete production config (require_limits) with extra
// top-level fields (L2: these tests run with the production default).
func a80Config(t *testing.T, top, model string) string {
	t.Helper()
	requireLimitsDefault = true
	t.Cleanup(func() { requireLimitsDefault = false })
	if !strings.Contains(top, `"media_urls"`) {
		top += `"media_urls":"public",` // the default when implicit
	}
	return `{` + top + `"max_generation_seconds":600,"max_request_seconds":900,"models":[{"name":"m"` + model + `,"backends":[{"url":"http://gpu/v1","max_concurrent":4,"metrics":"off"}]}]}`
}

// a83Stream relays body as a chat or Responses stream and returns what the
// client got and the backend.
func a83Stream(t *testing.T, endpoint, req, body string) (string, *Backend) {
	t.Helper()
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(body)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, endpoint, req)
	return w.Body.String(), s.router.Load().exact["m"].Backends[0].Backend
}

// a89Error answers every request with status and body labelled ctype.
func a89Error(status int, ctype, body string) func(*http.Request) (*http.Response, error) {
	return func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, ctype, strings.NewReader(body))
		resp.StatusCode = status
		if ctype == "" {
			resp.Header.Del("Content-Type")
		}
		return resp, nil
	}
}

const a93Key = "sk-test-only-split-stream-12345"

func a93Chunk(s string) string {
	j, _ := json.Marshal(s)
	return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%s},\"finish_reason\":null}]}\n\n", j)
}

func a93Stream(t *testing.T, mode, stream string) (string, Record) {
	t.Helper()
	cfg := `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"` + a93Key + `","metrics":"off"}]}]}`
	if mode != "" {
		cfg = `{"withheld_text":"` + mode + `",` + cfg[1:]
	}
	s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"repeat"}],"stream":true}`)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	return w.Body.String(), s.usage.Recent(1)[0]
}

// a97Chat is a chat request whose text the estimate puts at about 3,000
// tokens.
var a97Chat = func() string {
	b, _ := json.Marshal(map[string]any{"model": "m", "messages": []map[string]string{{"role": "user", "content": strings.Repeat("token ", 2000)}}})
	return string(b)
}()

func grepLines(s, sub string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal("condition not reached")
}

// a108Sent records the JSON body of each request sent upstream.
func a108Sent(sent *atomic.Value) a14Transport {
	return func(r *http.Request) (*http.Response, error) {
		data, _ := io.ReadAll(r.Body)
		var m map[string]json.RawMessage
		json.Unmarshal(data, &m)
		sent.Store(m)
		return a15OK(r)
	}
}

// a115Wire makes s's backend calls go through a real http.Transport to a
// fake backend that reads the request and writes raw (status line and all).
func a115Wire(t *testing.T, s *Server, raw string) *http.Transport {
	t.Helper()
	s.client = newClient()
	tr := s.client.Transport.(*http.Transport)
	tr.Proxy = nil
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			req, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				return
			}
			io.Copy(io.Discard, req.Body)
			req.Body.Close()
			io.WriteString(server, raw)
		}()
		return client, nil
	}
	t.Cleanup(tr.CloseIdleConnections)
	return tr
}

// a115Quota gives the server's key a daily token quota: its requests hold
// tokens, which a lost answer must charge.
func a115Quota(t *testing.T, s *Server, tok string) {
	t.Helper()
	k := s.keys.Lookup(tok)
	if _, err := s.keys.Update(k.ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
		t.Fatal(err)
	}
}

const a115Cfg = `{"require_limits":true,"media_urls":"public","max_generation_seconds":60,"max_request_seconds":90,"models":[{"name":"m","max_output_tokens":16,"backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":4}]}]}`

// a117Keys is a config with one backend per key.
func a117Keys(keys ...string) *Config {
	cfg := &Config{}
	for i, k := range keys {
		cfg.Models = append(cfg.Models, ModelConfig{Name: fmt.Sprint("m", i), Backends: []BackendConfig{{URL: "http://gpu/v1", APIKey: k}}})
	}
	return cfg
}

func a117Key(i int) string { return fmt.Sprintf("sk-a117-%08d-abcdefghijklmnop", i) }

func a119OK(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.URL.Path, "/completions") && !strings.HasSuffix(r.URL.Path, "/chat/completions") {
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"text":"ok","finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
	}
	return a15OK(r)
}

const a123Limits = `"require_limits":true,"max_generation_seconds":10,"max_request_seconds":20,"media_urls":"none",`

const a125Cfg = `{` + a123Limits + `"models":[{"name":"m","max_output_tokens":8,"backends":[{"url":"http://one/v1","max_concurrent":4}]}]}`

const a128Question = `{"model":"m","messages":[{"role":"user","content":"hello"}]}`

const a128Paid = `"models":[{"name":"m","max_output_tokens":16,"pricing":{"input":1,"output":1},"backends":[{"url":"http://mock.invalid/v1","max_concurrent":4}]}]`

func a128Server(t *testing.T, dir string) (*Server, string) {
	t.Helper()
	raw := "{" + a123Limits + `"accounting":"strict","admin_key":"` + adminKey + `","data_dir":` + jsonString(dir) + "," + a128Paid + "}"
	return a14Server(t, raw, a15OK)
}

const a132MinTokens = `{"model":"m","messages":[{"role":"user","content":"synthetic prompt"}],"min_tokens":6}`

// a132Calls records each POST a test transport receives (host and path)
// and the body of each generation request.
type a132Calls struct {
	mu     sync.Mutex
	posts  []string
	bodies []map[string]any
}

func (c *a132Calls) transport(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPost {
		c.mu.Lock()
		c.posts = append(c.posts, r.URL.Host+" "+r.URL.Path)
		if strings.HasSuffix(r.URL.Path, "/chat/completions") {
			var v map[string]any
			b, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(b, &v)
			c.bodies = append(c.bodies, v)
		}
		c.mu.Unlock()
	}
	if r.URL.Path == "/tokenize" {
		return a14Response(r, "application/json", strings.NewReader(`{"count":3}`)), nil
	}
	return a15OK(r)
}

func (c *a132Calls) generations() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, p := range c.posts {
		if strings.HasSuffix(p, "/chat/completions") {
			n++
		}
	}
	return n
}

func jsonNum(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func a132Shell(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("a shell script")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not found")
	}
	if out, err := exec.Command("python3", "-c", "import zoneinfo; zoneinfo.ZoneInfo('America/Los_Angeles')").CombinedOutput(); err != nil {
		t.Skipf("python3 has no zoneinfo data: %s", out)
	}
	return "/bin/bash"
}

// f74Do sends one request through the router's handler from addr
// (host:port), with token as the bearer credential.
func f74Do(s *Server, method, path, token, body, addr string, hdr ...string) *httptest.ResponseRecorder {
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	r := httptest.NewRequest(method, path, rd)
	if addr != "" {
		r.RemoteAddr = addr
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}

func f74Actions(t *testing.T, s *Server, query string) []actionEntry {
	t.Helper()
	w := f74Do(s, "GET", "/admin/actions"+query, adminKey, "", "")
	if w.Code != 200 {
		t.Fatalf("GET /admin/actions%s: %d %s", query, w.Code, w.Body)
	}
	var out struct {
		Actions []actionEntry `json:"actions"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out.Actions
}

const f75Stream = "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
	"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n" +
	"data: [DONE]\n\n"

// f75Backends answers as two hosts: primary.invalid serves "m" and
// next.invalid serves "m2"; it counts requests per host and keeps the
// generation bodies, and next.invalid can be made to fail or be slow.
type f75Backends struct {
	mu       sync.Mutex
	hosts    map[string]int
	bodies   map[string][]map[string]any
	nextFail atomic.Bool
	nextWait atomic.Int64 // ms
}

func (f *f75Backends) rt(r *http.Request) (*http.Response, error) {
	var body map[string]any
	if r.Body != nil {
		b, _ := io.ReadAll(r.Body)
		json.Unmarshal(b, &body)
	}
	if r.Method == http.MethodPost {
		f.mu.Lock()
		if f.hosts == nil {
			f.hosts, f.bodies = map[string]int{}, map[string][]map[string]any{}
		}
		f.hosts[r.URL.Host]++
		f.bodies[r.URL.Host] = append(f.bodies[r.URL.Host], body)
		f.mu.Unlock()
	}
	if r.URL.Host == "next.invalid" {
		if ms := f.nextWait.Load(); ms > 0 {
			select {
			case <-time.After(time.Duration(ms) * time.Millisecond):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		if f.nextFail.Load() {
			return &http.Response{StatusCode: 503, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"boom"}}`)), Request: r}, nil
		}
	}
	if body["stream"] == true {
		return a14Response(r, "text/event-stream", strings.NewReader(f75Stream)), nil
	}
	if strings.HasSuffix(r.URL.Path, "/embeddings") {
		return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":1,"total_tokens":1}}`)), nil
	}
	return a15OK(r)
}

func (f *f75Backends) count(host string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hosts[host]
}

func (f *f75Backends) last(host string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	b := f.bodies[host]
	if len(b) == 0 {
		return nil
	}
	return b[len(b)-1]
}

// f75Config: model m on primary.invalid with variants (JSON for "canary"
// and "shadow", "" for none), model m2 on next.invalid.
func f75Config(canary, shadow, extra string) string {
	v := ""
	if canary != "" {
		v += `"canary":` + canary + `,`
	}
	if shadow != "" {
		v += `"shadow":` + shadow + `,`
	}
	return `{"admin_key":"` + adminKey + `",` + a123Limits + extra + `"models":[` +
		`{"name":"m",` + v + `"backends":[{"url":"http://primary.invalid/v1","max_concurrent":64}]},` +
		`{"name":"m2","max_output_tokens":7,"backends":[{"url":"http://next.invalid/v1","max_concurrent":64}]}]}`
}

func promText(t *testing.T, s *Server) string {
	t.Helper()
	w := f74Do(s, "GET", "/metrics", adminKey, "", "")
	return w.Body.String()
}

func f75WaitRecords(t *testing.T, s *Server, want func([]Record) bool) []Record {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		recs := s.usage.Recent(50)
		if want(recs) {
			return recs
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out; records %+v", recs)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func shadowRecs(recs []Record) []Record {
	var out []Record
	for _, r := range recs {
		if r.Variant == "shadow" {
			out = append(out, r)
		}
	}
	return out
}

func f75Lines(text, sub string) string {
	var out []string
	for _, l := range strings.Split(text, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

// f76Backend answers chat requests; hooks can make them fail, block or
// report more tokens.
type f76Backend struct {
	mu     sync.Mutex
	calls  map[string]int // by custom content ("line-3")
	fail   func(content string, n int) int
	block  chan struct{}
	tokens int
	inside atomic.Int32
}

func (f *f76Backend) rt(r *http.Request) (*http.Response, error) {
	var body struct {
		Messages []struct {
			Content string `json:"content"`
		} `json:"messages"`
	}
	b, _ := io.ReadAll(r.Body)
	json.Unmarshal(b, &body)
	content := ""
	if len(body.Messages) > 0 {
		content = body.Messages[0].Content
	}
	f.mu.Lock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[content]++
	n := f.calls[content]
	fail, block, tokens := f.fail, f.block, f.tokens
	f.mu.Unlock()
	f.inside.Add(1)
	defer f.inside.Add(-1)
	if block != nil {
		select {
		case <-block:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	}
	if fail != nil {
		if st := fail(content, n); st != 0 {
			return &http.Response{StatusCode: st, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"busy"}}`)), Request: r}, nil
		}
	}
	if tokens == 0 {
		tokens = 2
	}
	return a14Response(r, "application/json", strings.NewReader(fmt.Sprintf(`{"id":"x","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"echo %s"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":%d,"total_tokens":%d}}`, content, tokens-1, tokens))), nil
}

func (f *f76Backend) count(content string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[content]
}

// f76Server starts a router (models m and m2) with its batch scheduler and a
// test clock (offset added to the real one).
func f76Server(t *testing.T, extra string, be *f76Backend) (*Server, *atomic.Int64) {
	t.Helper()
	raw := `{"admin_key":"` + adminKey + `",` + a123Limits + extra +
		`"models":[{"name":"m","backends":[{"url":"http://gpu.invalid/v1","max_concurrent":8}]},{"name":"m2","backends":[{"url":"http://gpu2.invalid/v1","max_concurrent":8}]}]}`
	s, _ := a14Server(t, raw, be.rt)
	off := f76Start(t, s)
	return s, off
}

func f76Start(t *testing.T, s *Server) *atomic.Int64 {
	off := &atomic.Int64{}
	s.batches.now = func() time.Time { return time.Now().Add(time.Duration(off.Load())) }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.batches.run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		deadline := time.Now().Add(5 * time.Second)
		for {
			s.batches.mu.Lock()
			n := s.batches.inflight
			s.batches.mu.Unlock()
			if n == 0 || time.Now().After(deadline) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	return off
}

func f76Upload(t *testing.T, s *Server, token, purpose, content string) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if purpose != "" {
		mw.WriteField("purpose", purpose)
	}
	fw, _ := mw.CreateFormFile("file", "input.jsonl")
	io.WriteString(fw, content)
	mw.Close()
	r := httptest.NewRequest("POST", "/v1/files", &buf)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}

func f76Lines(n int, model func(i int) string) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, `{"custom_id":"c-%d","method":"POST","url":"/v1/chat/completions","body":{"model":%q,"max_tokens":5,"messages":[{"role":"user","content":"line-%d"}]}}`+"\n", i, model(i), i)
	}
	return b.String()
}

func f76JSON(t *testing.T, w *httptest.ResponseRecorder, v any) {
	t.Helper()
	if err := json.Unmarshal(w.Body.Bytes(), v); err != nil {
		t.Fatalf("%d %s: %v", w.Code, w.Body, err)
	}
}

// f76Batch uploads lines and creates a batch of them, returning its id.
func f76Batch(t *testing.T, s *Server, token, lines string) string {
	t.Helper()
	w := f76Upload(t, s, token, "batch", lines)
	if w.Code != 200 {
		t.Fatalf("upload: %d %s", w.Code, w.Body)
	}
	var f fileObj
	f76JSON(t, w, &f)
	w = f74Do(s, "POST", "/v1/batches", token, `{"input_file_id":"`+f.ID+`","endpoint":"/v1/chat/completions","completion_window":"24h","metadata":{"job":"t"}}`, "")
	if w.Code != 200 {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	var b batchRec
	f76JSON(t, w, &b)
	return b.ID
}

func f76Wait(t *testing.T, s *Server, token, id string, done func(batchRec) bool) batchRec {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var b batchRec
		f76JSON(t, f74Do(s, "GET", "/v1/batches/"+id, token, "", ""), &b)
		if done(b) {
			return b
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out; batch %+v", b)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func terminalStatus(b batchRec) bool { return b.terminal() }

func f77Chat(content string, stream bool) string {
	return fmt.Sprintf(`{"model":"m","stream":%v,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":%q}]}`, stream, content)
}

func f774OK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
