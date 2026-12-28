package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"llmodelrouter/internal/rawjson"
	"math"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

// C2: binary answers are streamed through, not buffered.
func TestBinaryPassthrough(t *testing.T) {
	payload := strings.Repeat("\x01\x02audio", 100000)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		io.WriteString(w, payload)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	resp, body := e.do(t, "POST", "/v1/audio/speech", e.token, `{"model":"m","input":"hi"}`)
	if resp.StatusCode != 200 || body != payload || resp.Header.Get("Content-Type") != "audio/mpeg" {
		t.Fatalf("binary: %d, %d bytes", resp.StatusCode, len(body))
	}
}

// H7: background responses are rejected, not forwarded.
func TestBackgroundResponsesRejected(t *testing.T) {
	up := scriptedSSE(t, "data: {\"type\":\"response.completed\"}\n\n", false)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	resp, body := e.do(t, "POST", "/v1/responses", e.token, `{"model":"m","background":true,"input":"hi"}`)
	if resp.StatusCode != 400 || !strings.Contains(body, "unsupported_parameter") {
		t.Fatalf("got %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "POST", "/v1/responses", e.token, `{"model":"m","background":false,"stream":true,"input":"hi"}`); resp.StatusCode != 200 {
		t.Fatalf("background:false should pass: %d %s", resp.StatusCode, body)
	}
}

// H3: background mode can't come in through model defaults or overrides.
func TestBackgroundIsReserved(t *testing.T) {
	_, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}],"defaults":{"background":true}}]}`))
	if err == nil || !strings.Contains(err.Error(), "background") {
		t.Fatalf("background in defaults should be rejected: %v", err)
	}
}

// H6: stateful Responses requests are refused when several servers could
// answer them, and forwarded when only one can.
func TestStatefulResponsesNeedOneServer(t *testing.T) {
	a, getA := captureUpstream(t)
	b := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "one", Backends: []BackendConfig{{URL: a.URL + "/v1", Metrics: "off"}}},
		{Name: "two", Backends: []BackendConfig{{URL: a.URL + "/v1", Metrics: "off"}, {URL: b.URL + "/v1", Metrics: "off"}}},
	})
	// Ids made up for routing: not the ownership check's business here.
	c := *e.s.cfg.Load()
	off := false
	c.StrictState = &off
	e.s.storeConfig(&c)
	if resp, body := e.do(t, "POST", "/v1/responses", e.token, `{"model":"two","previous_response_id":"resp_1","input":"x"}`); resp.StatusCode != 400 || !strings.Contains(body, "unsupported_parameter") {
		t.Fatalf("several servers: %d %s", resp.StatusCode, body)
	}
	e.do(t, "POST", "/v1/responses", e.token, `{"model":"one","previous_response_id":"resp_1","input":"x"}`)
	if getA()["previous_response_id"] != "resp_1" {
		t.Fatal("one server: the request should be forwarded")
	}
	if resp, _ := e.do(t, "POST", "/v1/responses", e.token, `{"model":"two","previous_response_id":null,"input":"x"}`); resp.StatusCode == 400 {
		t.Fatal("a null previous_response_id is not state")
	}
}

// M11: a multipart summary is held to the body-log budget.
func TestMultipartSummaryBounded(t *testing.T) {
	var form multipartForm
	for i := range 2000 {
		form.parts = append(form.parts, formPart{name: fmt.Sprintf("f%d", i), data: []byte(strings.Repeat("x", 1000)),
			header: textproto.MIMEHeader{"Content-Disposition": {fmt.Sprintf(`form-data; name="f%d"`, i)}}}) // text fields
	}
	_, txt, trunc := requestForLog(nil, &form)
	if len(txt) > maxBodyLog || !trunc {
		t.Fatalf("summary %d bytes, truncated=%v", len(txt), trunc)
	}
}

// H9: a key over its rate is refused before its body is read; a body has
// max_upload_seconds in total; one key can't take every slot.
func TestUploadAdmission(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	tok, _, err := e.s.keys.AddWith(Key{Name: "slow", RPM: 1})
	if err != nil {
		t.Fatal(err)
	}
	e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m"}`)
	if code, d := rawPost(t, e.url, "/v1/chat/completions", tok); code != 429 || d > time.Second {
		t.Fatalf("over its rate, a stalled body should get 429 at once: %d after %s", code, d)
	}

	writeConfig(t, e, `{"admin_key":"`+adminKey+`","max_upload_seconds":1,"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","metrics":"off"}]}]}`)
	c, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Write([]byte("POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer " + e.token + "\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n{"))
	t0 := time.Now()
	done := make(chan int, 1)
	go func() {
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			done <- 0
			return
		}
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
wait:
	for {
		select {
		case code := <-done:
			if d := time.Since(t0); code != http.StatusRequestTimeout || d > 2500*time.Millisecond {
				t.Fatalf("a trickled upload should end at max_upload_seconds: %d after %s", code, d)
			}
			break wait
		case <-tick.C:
			c.Write([]byte(" "))
		}
	}

	slow, _ := slowUpstream(t, 300*time.Millisecond)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","max_inflight":4,"key_share":0.5,"models":[{"name":"m","backends":[{"url":"`+slow.URL+`/v1","metrics":"off"}]}]}`)
	var wg sync.WaitGroup
	var limited atomic.Int32
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode == 429 && strings.Contains(body, "key_share") {
				limited.Add(1)
			}
		}()
	}
	wg.Wait()
	if limited.Load() != 2 {
		t.Fatalf("one key may hold half of 4 slots: %d of 4 refused, want 2", limited.Load())
	}
}

// M3: embeddings without usage are estimated from their input.
func TestEmbeddingsWithoutUsage(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}]}`)
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.do(t, "POST", "/v1/embeddings", e.token, `{"model":"m","input":"`+strings.Repeat("word ", 400)+`"}`)
	if r := lastRecord(t, e); r.PromptTokens < 100 || !r.Estimated || r.TokensUnknown {
		t.Fatalf("embeddings without usage recorded as %+v", r)
	}
}

// C1: counting a huge token-ID array allocates nothing for its elements,
// and counts the same as the tree walk it replaced.
func TestPromptScanNoTree(t *testing.T) {
	var b strings.Builder
	b.WriteString("[")
	for i := range 200000 {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString("1")
	}
	b.WriteString("]")
	req := map[string]json.RawMessage{"prompt": json.RawMessage(b.String())}
	if n := promptChars("/chat/completions", req); n != 4*200000 {
		t.Fatalf("200000 token IDs counted as %d chars", n)
	}
	if allocs := testing.AllocsPerRun(5, func() { promptChars("/chat/completions", req) }); allocs > 10 {
		t.Fatalf("counting allocated %.0f times (a tree per element?)", allocs)
	}
	deep := strings.Repeat("[", 200) + strings.Repeat("]", 200)
	// Past the scan limits the rest is bounded from its size, never under it
	// (as token IDs, at two bytes each).
	if n := promptChars("/chat/completions", map[string]json.RawMessage{"input": json.RawMessage(deep)}); n < len(deep) {
		t.Fatalf("too deep: counted %d, want at least its size %d", n, len(deep))
	}
}

// C1/H2: an image part is found structurally, escapes included.
func TestVisionDetectionStructural(t *testing.T) {
	for _, msg := range []string{
		`[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://x/y.png"}}]}]`,
		`[{"role":"user","content":[{"type":"\u0069mage_url","\u0069mage_url":{"url":"http://x/y.png"}}]}]`,
		`[{"role":"user","content":[{"type":"input_image","image_url":"http://x/y.png"}]}]`,
	} {
		if needs := requestNeeds(map[string]json.RawMessage{"messages": json.RawMessage(msg)}); !slicesContains(needs, "vision") {
			t.Errorf("no vision need in %s", msg)
		}
	}
	if needs := requestNeeds(map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":"tell me about image_url fields"}]`)}); slicesContains(needs, "vision") {
		t.Error("text mentioning image_url is not an image")
	}
}

// H4: background work is joined and refuses to start after close.
func TestBackgroundJoin(t *testing.T) {
	var bg bgTracker
	release := make(chan struct{})
	bg.goBG(func() { <-release })
	if bg.close(50 * time.Millisecond) {
		t.Fatal("close returned while work was running")
	}
	if bg.goBG(func() {}) {
		t.Fatal("work started after close")
	}
	close(release)
	if !bg.close(time.Second) {
		t.Fatal("close didn't see the work end")
	}
}

func TestA14ResponsesAllocationThroughProxy(t *testing.T) {
	body := `{"output":[` + strings.TrimSuffix(strings.Repeat(`{"type":"message","content":[{"type":"output_text","text":"12345678901234567890123456789012"}]},`, 10000), ",") + `]}`
	s, tok := a14Server(t, `{"max_buffered_mb":2,"max_response_mb":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(body)), nil
	})
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hello"}`)
	runtime.ReadMemStats(&after)
	if w.Code != 200 {
		t.Fatalf("status %d", w.Code)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 40<<20 {
		t.Fatalf("a %d-byte answer allocated %d MB through the proxy", len(body), got>>20)
	}
}

// H2: a legacy completions batch is n completions per prompt, best_of
// generated per prompt.
func TestA15CompletionBatches(t *testing.T) {
	route := &Route{Name: "m"}
	b := &binding{capField: "max_tokens"}
	prep := func(js string) (prepared, *prepError) {
		var req map[string]json.RawMessage
		if err := json.Unmarshal([]byte(js), &req); err != nil {
			t.Fatal(err)
		}
		return prepareAttempt(req, nil, "/completions", route, b, "up", true, 1, false)
	}
	p, perr := prep(`{"prompt":["one","two"],"n":1,"max_tokens":100}`)
	if perr != nil || p.choices != 2 || p.gens != 2 {
		t.Fatalf("two prompts: choices %d gens %d %v", p.choices, p.gens, perr)
	}
	obs := streamObserver{expect: p.choices}
	obs.event([]byte("data: {\"choices\":[{\"index\":0,\"text\":\"ok\",\"finish_reason\":\"stop\"}]}\n\n"))
	if obs.done {
		t.Fatal("the stream was complete after the first of two prompts")
	}
	obs.event([]byte("data: {\"choices\":[{\"index\":1,\"text\":\"ok\",\"finish_reason\":\"stop\"}]}\n\n"))
	if !obs.done {
		t.Fatal("both prompts finished, but the stream isn't complete")
	}
	if p, _ := prep(`{"prompt":["a","b","c"],"n":2,"best_of":3,"max_tokens":10}`); p.choices != 6 || p.gens != 9 {
		t.Fatalf("3 prompts, n 2, best_of 3: choices %d gens %d", p.choices, p.gens)
	}
	if p, _ := prep(`{"prompt":[1,2,3],"max_tokens":10}`); p.choices != 1 {
		t.Fatalf("one token-ID prompt counted as %d", p.choices)
	}
	if p, _ := prep(`{"prompt":[[1,2],[3]],"max_tokens":10}`); p.choices != 2 {
		t.Fatalf("two token-ID prompts counted as %d", p.choices)
	}
	for _, bad := range []string{
		`{"prompt":"x","n":3,"best_of":2}`,
		`{"prompt":"x","best_of":0}`,
		`{"prompt":["` + strings.Repeat(`x","`, 200) + `x"],"best_of":2}`,
	} {
		if _, perr := prep(bad); perr == nil || perr.status != 400 {
			t.Errorf("accepted %.60s", bad)
		}
	}
}

// H2: each prompt of a batch must fit the prompt limit on its own; the
// whole batch counts for quotas.
func TestA15BatchPromptLimit(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":1000,"backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"text":"a","finish_reason":"stop"},{"index":1,"text":"b","finish_reason":"stop"},{"index":2,"text":"c","finish_reason":"stop"}],"usage":{"prompt_tokens":1500,"completion_tokens":3,"total_tokens":1503}}`)), nil
	})
	p := strings.Repeat("y", 2000) // ~500 tokens each
	if w := a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":["`+p+`","`+p+`","`+p+`"],"max_tokens":1}`); w.Code != 200 {
		t.Fatalf("three prompts that each fit were refused: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":"`+p+p+p+`","max_tokens":1}`); w.Code != 400 {
		t.Fatalf("one prompt three times the limit: %d", w.Code)
	}
}

// H2: a multipart request goes through the same checks as JSON: n against
// max_concurrent, its prompt against max_prompt_tokens, and one of each
// control field.
func TestA19MultipartChecked(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":1000,"media_tokens":1,"backends":[{"url":"http://gpu/v1","max_concurrent":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"eA=="}]}`)), nil
	})
	for name, c := range map[string]struct {
		fields [][2]string
		code   int
		want   string
	}{
		"n over max_concurrent": {[][2]string{{"model", "m"}, {"prompt", "a cat"}, {"n", "10"}}, 400, "too_many_generations"},
		"long prompt":           {[][2]string{{"model", "m"}, {"prompt", strings.Repeat("word ", 4000)}}, 400, "context_length_exceeded"},
		"n not a number":        {[][2]string{{"model", "m"}, {"n", "ten"}}, 400, "invalid_value"},
		"two models":            {[][2]string{{"model", "m"}, {"model", "other"}}, 400, "invalid_form"},
		"fine":                  {[][2]string{{"model", "m"}, {"prompt", "a cat"}, {"n", "1"}}, 200, ""},
	} {
		calls.Store(0)
		ctype, body := a19Form(t, c.fields...)
		w := a19Post(s, tok, "/v1/images/edits", ctype, body)
		if w.Code != c.code || !strings.Contains(w.Body.String(), c.want) || (c.code != 200) != (calls.Load() == 0) {
			t.Errorf("%s: %d %.200s (upstream calls %d)", name, w.Code, w.Body.String(), calls.Load())
		}
	}
}

// M1: a form's rebuilt size is known before it's built, and the build
// allocates exactly that.
func TestA19FormSizeReservedFirst(t *testing.T) {
	ctype, body := a19Form(t, [2]string{"model", "m"}, [2]string{"prompt", strings.Repeat("p", 100000)})
	_, params, _ := strings.Cut(ctype, "boundary=")
	f, err := parseMultipartForm(body, params)
	if err != nil {
		t.Fatal(err)
	}
	want := f.size("upstream-model-name")
	got, _, err := f.build("upstream-model-name")
	if err != nil || len(got) != want || cap(got) != want {
		t.Fatalf("size %d, built %d (capacity %d), %v", want, len(got), cap(got), err)
	}
}

// a19Form is a multipart image edit with the given text fields.
func a19Form(t *testing.T, fields ...[2]string) (string, []byte) {
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	for _, f := range fields {
		w.WriteField(f[0], f[1])
	}
	fw, _ := w.CreateFormFile("image", "a.png")
	fw.Write([]byte("PNG-BYTES"))
	w.Close()
	return w.FormDataContentType(), b.Bytes()
}

func a19Post(s *Server, tok, path, ctype string, body []byte) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", path, bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", ctype)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}

// M1: a form's prompt is measured as it's sent: whitespace counts.
func TestA20FormPromptRaw(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":1000,"media_tokens":1,"backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"eA=="}]}`)), nil
	})
	prompt := strings.Repeat("\n", 40000) + "x" + strings.Repeat("\n", 40000)
	ctype, body := a19Form(t, [2]string{"model", "m"}, [2]string{"prompt", prompt})
	if w := a19Post(s, tok, "/v1/images/edits", ctype, body); w.Code != 400 || calls.Load() != 0 {
		t.Fatalf("80,001-byte prompt of whitespace: %d (upstream calls %d)", w.Code, calls.Load())
	}
	// Control fields are still read trimmed.
	ctype, body = a19Form(t, [2]string{"model", " m \n"}, [2]string{"n", " 1 "}, [2]string{"prompt", "a cat"})
	if w := a19Post(s, tok, "/v1/images/edits", ctype, body); w.Code != 200 {
		t.Fatalf("padded model and n: %d %s", w.Code, w.Body.String())
	}
}

// H1: text in a tool schema counts in full, even under "data" or "url".
func TestA25SchemaNotMedia(t *testing.T) {
	example := strings.Repeat("QUJD", 131072/4) // base64-shaped
	tools := `[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"data":{"type":"string","examples":["x"]}},"default":{"data":"` + example + `"}}}}]`
	req := map[string]json.RawMessage{"tools": json.RawMessage(tools)}
	if n := promptChars("/chat/completions", req); n < 100000 {
		t.Fatalf("schema counted as %d characters", n)
	}
	var sent atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":2000,"backends":[{"url":"http://gpu/v1","context_tokens":3000,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		return a15OK(r)
	})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":`+tools+`}`); w.Code != 400 || sent.Load() != 0 {
		t.Fatalf("oversized schema: %d, %d sent", w.Code, sent.Load())
	}
}

// M1: each input of an embeddings batch must fit the context, not their sum.
func TestA25EmbeddingBatchPerInput(t *testing.T) {
	var sent atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"e","backends":[{"url":"http://gpu/v1","context_tokens":12,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]},{"object":"embedding","index":1,"embedding":[0.2]}],"usage":{"prompt_tokens":16,"total_tokens":16}}`)), nil
	})
	w := a14Request(s, tok, "/v1/embeddings", `{"model":"e","input":[[1,2,3,4,5,6,7,8],[1,2,3,4,5,6,7,8]]}`)
	if w.Code != 200 || sent.Load() != 1 {
		t.Fatalf("two 8-token inputs, context 12: %d %s", w.Code, w.Body)
	}
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"e","input":[[1,2,3,4,5,6,7,8,9,10,11,12,13,14],[1]]}`); w.Code != 400 {
		t.Fatalf("one input over the context: %d", w.Code)
	}
}

// H1b: transcription segments are separate streams: text of segment B in
// between doesn't release segment A's held start of the key.
func TestA26TranscriptSegments(t *testing.T) {
	secret := "sk-provider-SECRET-0123456789"
	g := newSplitGuard(secret)
	ev := func(seg, text string) []byte {
		b, _ := json.Marshal(map[string]any{"type": "transcript.text.delta", "segment_id": seg, "delta": text})
		return b
	}
	g.check(ev("A", "the key is "+secret[:12]))
	g.check(ev("B", "unrelated words"))
	if _, drop := g.check(ev("A", secret[12:]+" done")); !drop {
		t.Fatal("segment A completed the key and it wasn't caught")
	}
}

// M2: an image part whose type is written entirely in escapes still needs
// vision.
func TestA28EscapedImageType(t *testing.T) {
	var host atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://text/v1","unsupported":["vision"],"metrics":"off","hosted_resources":true},{"url":"http://vision/v1","priority":1,"metrics":"off","hosted_resources":true}]}]}`, func(r *http.Request) (*http.Response, error) {
		host.Store(r.URL.Host)
		return a14Response(r, "application/json", strings.NewReader(`{"id":"r","object":"response","status":"completed","output":[]}`)), nil
	})
	s.scraper = nil
	body := `{"model":"m","store":false,"input":[{"role":"user","content":[{"type":"\u0069\u006e\u0070\u0075\u0074\u005f\u0069\u006d\u0061\u0067\u0065","file_id":"file_1"}]}]}`
	if w := a14Request(s, tok, "/v1/responses", body); w.Code != 200 || host.Load() != "vision" {
		t.Fatalf("%d, served by %v", w.Code, host.Load())
	}
}

// H1: references past the inspection limit aren't forwarded unchecked.
func TestA30TooManyRefs(t *testing.T) {
	var calls atomic.Int32
	s, tokA := respServer(t, `{"strict_state":false,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, &calls)
	s.scraper = nil
	tokB, _, _ := s.keys.AddWith(Key{Name: "b"})
	a14Request(s, tokB, "/v1/responses", `{"model":"m","input":"hi"}`) // B owns resp_1 and msg_gpu
	var items []string
	for i := range 1024 {
		items = append(items, fmt.Sprintf(`{"type":"item_reference","id":"item_%d"}`, i))
	}
	items = append(items, `{"type":"item_reference","id":"msg_gpu"}`)
	before := calls.Load()
	w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":[`+strings.Join(items, ",")+`]}`)
	if w.Code != 400 || calls.Load() != before {
		t.Fatalf("1,025 references: %d, sent %d", w.Code, calls.Load()-before)
	}
	if w := a14Request(s, tokA, "/v1/responses", `{"model":"m","input":[{"type":"item_reference","id":"item_1"},{"type":"item_reference","id":"item_2"}]}`); w.Code != 200 {
		t.Fatalf("two references: %d", w.Code)
	}
}

// H4: a request whose only stored state is an item reference is refused on
// a model served by several deployments, like previous_response_id.
func TestA30ItemRefSeveralDeployments(t *testing.T) {
	var calls atomic.Int32
	s, tok := respServer(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off"}]}]}`, &calls)
	s.scraper = nil
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":[{"type":"item_reference","id":"msg_a"}]}`)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "unsupported_parameter") || calls.Load() != 0 {
		t.Fatalf("%d, sent %d: %s", w.Code, calls.Load(), w.Body)
	}
}

// H2: a form whose parts carry thousands of headers is refused before they
// pile up in memory.
func TestA31MultipartHeaders(t *testing.T) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for p := range 8 {
		h := textproto.MIMEHeader{"Content-Disposition": {fmt.Sprintf(`form-data; name="f%d"`, p)}}
		for i := range 9000 {
			h[fmt.Sprintf("X-H%d", i)] = []string{"v"}
		}
		w, _ := mw.CreatePart(h)
		w.Write([]byte("x"))
	}
	mw.Close()
	if _, err := parseMultipartForm(body.Bytes(), mw.Boundary()); err == nil {
		t.Fatal("8 parts of 9,000 headers accepted")
	}
	var ok bytes.Buffer
	mw = multipart.NewWriter(&ok)
	mw.WriteField("model", "whisper")
	mw.WriteField("language", "en")
	fw, _ := mw.CreateFormFile("file", "a.wav")
	fw.Write([]byte("RIFF...."))
	mw.Close()
	if _, err := parseMultipartForm(ok.Bytes(), mw.Boundary()); err != nil {
		t.Fatalf("a normal upload refused: %v", err)
	}
}

// M2: an escaped encoding_format is still base64.
func TestA31EscapedEncodingFormat(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"data":[{"index":0,"embedding":"AAAAAA=="}]}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":"hi","encoding_format":"\u0062ase64"}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// H3: a foreground Responses request answered with a response that isn't
// finished (queued, in_progress) or was cancelled isn't a successful answer.
func TestA33NonterminalResponses(t *testing.T) {
	for _, status := range []string{"queued", "in_progress", "cancelled"} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","max_concurrent":1}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_x","object":"response","status":"`+status+`","output":null}`)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`)
		if rec := s.usage.fullWindow()[0]; w.Code == 200 || rec.Error == "" {
			t.Errorf("status %s: %d, error %q", status, w.Code, rec.Error)
		}
	}
}

// H1: a Code Interpreter container named by id belongs to the provider
// account like a file: refused unless the backend allows hosted resources.
// A new container ({"type":"auto"}) is fine.
func TestA37ContainerRefs(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		hosted := ""
		if allowed {
			hosted = `,"hosted_resources":true`
		}
		var calls atomic.Int32
		// provider_tools (principal audit M5): these requests carry provider-run tools; this test is about something else.
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","provider_tools":true`+hosted+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[]}`)), nil
		})
		s.scraper = nil
		for name, body := range map[string]string{
			"tool container id": `{"model":"m","input":"hi","store":false,"tools":[{"type":"code_interpreter","container":"cntr_victim"}]}`,
			"passed-back call":  `{"model":"m","store":false,"input":[{"type":"code_interpreter_call","id":"ci_1","code":"x","container_id":"cntr_victim","status":"completed"}]}`,
		} {
			want := map[bool]int{false: 403, true: 200}[allowed]
			if w := a14Request(s, tok, "/v1/responses", body); w.Code != want {
				t.Errorf("allowed=%v %s: %d, want %d: %s", allowed, name, w.Code, want, w.Body)
			}
		}
		if !allowed && calls.Load() != 0 {
			t.Errorf("%d refused requests reached the backend", calls.Load())
		}
		if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","store":false,"tools":[{"type":"code_interpreter","container":{"type":"auto"}}]}`); w.Code != 200 {
			t.Errorf("allowed=%v, a new container: %d", allowed, w.Code)
		}
	}
}

// H1: a Chat assistant message's kept audio ({"audio":{"id"}}) is the
// provider account's, like a file: refused unless hosted_resources.
func TestA38ChatAudioRefs(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		hosted := ""
		if allowed {
			hosted = `,"hosted_resources":true`
		}
		var calls atomic.Int32
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"`+hosted+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return a15OK(r)
		})
		s.scraper = nil
		body := `{"model":"m","messages":[{"role":"user","content":"say hi"},{"role":"assistant","audio":{"id":"audio_victim"}},{"role":"user","content":"again"}]}`
		want := map[bool]int{false: 403, true: 200}[allowed]
		if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code != want || (!allowed && !strings.Contains(w.Body.String(), "audio_victim")) {
			t.Errorf("allowed=%v: %d, want %d: %s", allowed, w.Code, want, w.Body)
		}
		if !allowed && calls.Load() != 0 {
			t.Errorf("a refused request reached the backend")
		}
		// Audio sent as data has no id: not a reference.
		inline := `{"model":"m","messages":[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"UklGRg==","format":"wav"}}]}]}`
		if w := a14Request(s, tok, "/v1/chat/completions", inline); w.Code != 200 {
			t.Errorf("allowed=%v, inline audio: %d %s", allowed, w.Code, w.Body)
		}
	}
}

// H2: a Responses prompt can't name the account's saved prompts or hosted
// files (in its variables) unless hosted_resources allows it.
func TestA41PromptHostedRefs(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		hosted := ""
		if allowed {
			hosted = `,"hosted_resources":true`
		}
		var calls atomic.Int32
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"`+hosted+`}]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"id":"resp_1","object":"response","status":"completed","output":[]}`)), nil
		})
		s.scraper = nil
		for name, body := range map[string]string{
			"saved prompt": `{"model":"m","store":false,"prompt":{"id":"pmpt_shared"}}`,
			"file in vars": `{"model":"m","store":false,"input":"hi","prompt":{"variables":{"doc":{"type":"input_file","file_id":"file-other"}}}}`,
		} {
			want := map[bool]int{false: 403, true: 200}[allowed]
			if w := a14Request(s, tok, "/v1/responses", body); w.Code != want {
				t.Errorf("allowed=%v %s: %d, want %d", allowed, name, w.Code, want)
			}
		}
		if !allowed && calls.Load() != 0 {
			t.Errorf("%d refused requests reached the backend", calls.Load())
		}
	}
	// A legacy completions prompt is text: untouched.
	if ref, _ := hostedRef(map[string]json.RawMessage{"prompt": json.RawMessage(`["about file_id handling", "x"]`)}); ref != "" {
		t.Fatalf("completions prompt refused: %s", ref)
	}
}

// M1: a prompt too deep to scan in full needs vision (fail closed).
func TestA41IncompleteScanNeedsVision(t *testing.T) {
	deep := strings.Repeat(`{"x":`, 70) + `1` + strings.Repeat(`}`, 70)
	msgs := `[{"role":"user","ext":` + deep + `,"content":[{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]}]`
	needs := requestNeeds(map[string]json.RawMessage{"messages": json.RawMessage(msgs)})
	found := false
	for _, n := range needs {
		found = found || n == "vision"
	}
	if !found {
		t.Fatalf("needs %v", needs)
	}
}

// C1: a kept record never shares memory with a request's buffers, and a
// multipart control field can't be padded to megabytes.
func TestA42RetainedStringsOwnBytes(t *testing.T) {
	big := strings.Repeat(" ", 1<<20) + "m"
	r := Record{Model: strings.TrimSpace(big), Requested: big[len(big)-1:], Error: big[:10] + "x"}
	r.Error = big[1<<20-3:]
	boundRecord(&r)
	for name, v := range map[string]string{"model": r.Model, "requested": r.Requested, "error": r.Error} {
		if sharesMemory(v, big) {
			t.Errorf("%s still points into the request's buffer", name)
		}
	}
	form := multipartForm{parts: []formPart{{name: "model", header: map[string][]string{"Content-Disposition": {`form-data; name="model"`}}, data: []byte(big)}}}
	if v := form.value("model"); v != "m" || sharesMemory(v, string(form.parts[0].data)) {
		t.Fatalf("value %q shares the part", v)
	}
	// Through the handler: an oversized control part is refused.
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"text":"hi"}`)), nil
	})
	s.scraper = nil
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.WriteField("model", strings.Repeat(" ", 64<<10)+"m")
	fw, _ := mw.CreateFormFile("file", "a.wav")
	fw.Write([]byte("RIFF"))
	mw.Close()
	req := httptest.NewRequest("POST", "/v1/audio/transcriptions", &buf)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, req)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_form") {
		t.Fatalf("padded model field: %d %s", w.Code, w.Body)
	}
}

// sharesMemory reports whether s points into big's bytes.
func sharesMemory(s, big string) bool {
	if len(s) == 0 {
		return false
	}
	p, b := uintptr(unsafe.Pointer(unsafe.StringData(s))), uintptr(unsafe.Pointer(unsafe.StringData(big)))
	return p >= b && p < b+uintptr(len(big))
}

// M3: a file part is logged by name and size however its filename is
// spelled; text fields are still logged.
func TestA46MultipartFilesNotLogged(t *testing.T) {
	for _, disposition := range []string{`form-data; name="file"; filename*=UTF-8''secret.txt`, `form-data; name="file"; FILENAME="secret.txt"`,
		`form-data; name="file"; filename = "secret.txt"`, `form-data; name="file"; filename="secret.txt"`} {
		body := "--boundary\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nwhisper\r\n" +
			"--boundary\r\nContent-Disposition: " + disposition + "\r\nContent-Type: application/octet-stream\r\n\r\nPRIVATE_UPLOAD_CONTENT\x00\x01\r\n--boundary--\r\n"
		form, err := parseMultipartForm([]byte(body), "boundary")
		if err != nil {
			t.Fatal(err)
		}
		_, logged, _ := requestForLog([]byte(body), form)
		if strings.Contains(logged, "PRIVATE_UPLOAD_CONTENT") || !strings.Contains(logged, "secret.txt") || !strings.Contains(logged, "model: whisper") {
			t.Fatalf("%s: logged %q", disposition, logged)
		}
	}
}

// H1: a key escaped inside the arguments of any Responses tool family (MCP,
// custom tool input, code interpreter, function call), split at every point,
// never reaches the client whole.
func TestA47ResponsesToolFamilies(t *testing.T) {
	const secret = "sk-provider-private-abcdef123456789"
	inner := `{"value":"\u0073` + secret[1:] + `"}`
	for _, typ := range []string{"response.function_call_arguments.delta", "response.custom_tool_call_input.delta",
		"response.mcp_call_arguments.delta", "response.code_interpreter_call_code.delta"} {
		for split := 1; split < len(inner); split++ {
			var wire strings.Builder
			for _, frag := range []string{inner[:split], inner[split:]} {
				b, _ := json.Marshal(map[string]any{"type": typ, "item_id": "item_0", "output_index": 0, "delta": frag})
				fmt.Fprintf(&wire, "event: %s\ndata: %s\n\n", typ, b)
			}
			wire.WriteString("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_x\",\"status\":\"completed\",\"output\":[]}}\n\n")
			w, _ := a46Relay(t, wire.String(), "/responses", secret, 1, true)
			if a46Leaked(w.Body.String(), secret) {
				t.Fatalf("%s, split %d: the client assembled the key", typ, split)
			}
		}
	}
}

// L2: extra_endpoints under /responses/ can never be served: refused.
func TestA47ResponsesExtraEndpointRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	_, err := loadConfigData(path, []byte(`{"extra_endpoints":["/responses/custom"],"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`))
	if err == nil || !strings.Contains(err.Error(), "/responses/") {
		t.Fatalf("%v", err)
	}
}

// M2: embeddings need a JSON answer with usable vectors and indices.
func TestA48EmbeddingsChecked(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	s := &Server{}
	w := httptest.NewRecorder()
	r := Record{Endpoint: "/embeddings", embedInputs: 1}
	resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: [DONE]\n\n"))}
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	s.relay(w, resp, &r, false, false, time.Now(), nil, time.Second, ctx, cancel, &last, "", &Config{MaxBufferedMB: 64, MaxResponseMB: 16}, nil)
	if w.Code != 502 {
		t.Fatalf("SSE embeddings answer: %d", w.Code)
	}
	for _, c := range []struct {
		wire   string
		base64 bool
		ok     bool
	}{
		{`{"data":[{"index":0,"embedding":[]}]}`, false, false},
		{`{"data":[{"index":0,"embedding":[0.5,-1e-3]}]}`, false, true},
		{`{"data":[{"index":0,"embedding":"not base64"}]}`, true, false},
		{`{"data":[{"index":0,"embedding":"AAAA"}]}`, true, false}, // 3 bytes: not whole floats
		{`{"data":[{"index":0,"embedding":"AAAAAA=="}]}`, true, true},
		{`{"data":[{"embedding":[0.5]}]}`, false, false}, // no index
	} {
		if got := answerShape([]byte(c.wire), "/embeddings", c.base64, 1); got != c.ok {
			t.Errorf("%s (base64 %v): %v", c.wire, c.base64, got)
		}
	}
}

// M2: a null embedding index names no input.
func TestAudit49EmbeddingIndex(t *testing.T) {
	for body, want := range map[string]bool{
		`{"data":[{"index":0,"embedding":[0.5]}]}`:    true,
		`{"data":[{"index":null,"embedding":[0.5]}]}`: false,
		`{"data":[{"embedding":[0.5]}]}`:              false,
		`{"data":[{"index":0.5,"embedding":[0.5]}]}`:  false,
		`{"data":[{"index":-1,"embedding":[0.5]}]}`:   false,
		`{"data":[{"index":1,"embedding":[0.5]}]}`:    false,
	} {
		if got := answerShape([]byte(body), "/embeddings", false, 1); got != want {
			t.Errorf("%s: accepted %v, want %v", body, got, want)
		}
	}
	batch := `{"data":[{"index":null,"embedding":[0.5]},{"index":1,"embedding":[0.5]}]}`
	if answerShape([]byte(batch), "/embeddings", false, 2) {
		t.Error("a null index in a batch accepted")
	}
}

// M5: a vector with a number no float holds is no embedding.
func TestAudit51EmbeddingsFinite(t *testing.T) {
	for vec, want := range map[string]bool{
		`[0.5,-1.25e-3,3]`:                    true,
		`[1e308]`:                             true,
		`[1e999]`:                             false,
		`[0.5,-1e999,3]`:                      false,
		`[0.5, 2E400 ]`:                       false,
		`[1e-999]`:                            true, // underflows to 0: finite
		`[` + strings.Repeat("9", 400) + `]`:  false,
		`[0.` + strings.Repeat("1", 60) + `]`: true,
		`[` + strings.TrimSuffix(strings.Repeat("0.25,", 3000), ",") + `]`: true,
	} {
		body := []byte(`{"data":[{"index":0,"embedding":` + vec + `}]}`)
		if got := answerShape(body, "/embeddings", false, 1); got != want {
			t.Errorf("%.40s: accepted %v, want %v", vec, got, want)
		}
	}
	for b64, want := range map[string]bool{
		`"AAAAAA=="`:     true,  // 0
		`"AACAPw=="`:     true,  // 1
		`"AACAfw=="`:     false, // +Inf
		`"AACA/w=="`:     false, // -Inf
		`"AADAfw=="`:     false, // NaN
		`"AACAPwAAgH8="`: false, // 1, +Inf
		`"//9/fw=="`:     true,  // the largest float32
	} {
		if got := base64Vector([]byte(b64)) > 0; got != want {
			t.Errorf("%s: accepted %v, want %v", b64, got, want)
		}
	}
}

// C1: an image edit's images and mask can name hosted files, and are
// refused like any other reference when hosted_resources is off.
func TestAudit53ImageEditHostedFiles(t *testing.T) {
	var calls int
	s, tok := a15Server(t, `{"models":[{"name":"img","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			calls++
			return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"aGk="}]}`)), nil
		})
	s.scraper = nil
	for _, body := range []string{
		`{"model":"img","prompt":"x","images":[{"file_id":"file-other-tenant"}]}`,
		`{"model":"img","prompt":"x","mask":{"file_id":"file-other-tenant"}}`,
		`{"model":"img","prompt":"x","images":[{"file_id":"file-other-tenant"}]}`,
	} {
		if w := a14Request(s, tok, "/v1/images/edits", body); w.Code < 400 {
			t.Errorf("%s: %d", body, w.Code)
		}
	}
	if calls != 0 {
		t.Fatalf("a refused reference reached the backend (%d calls)", calls)
	}
	// An image given inline is not a reference.
	if w := a14Request(s, tok, "/v1/images/edits", `{"model":"img","prompt":"x","images":[{"image_url":"data:image/png;base64,aGk="}]}`); w.Code != 200 {
		t.Fatalf("inline image: %d %s", w.Code, w.Body.String())
	}
}

// H1: background and store must be booleans; a value a backend could read
// as true is refused before anything is sent.
func TestAudit53ManagedBooleans(t *testing.T) {
	var calls int
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			calls++
			if strings.HasSuffix(r.URL.Path, "/images/generations") {
				return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"aGk="}]}`)), nil
			}
			return a15OK(r)
		})
	s.scraper = nil
	for path, body := range map[string]string{
		"/v1/responses#1":           `{"model":"m","input":"hi","background":1}`,
		"/v1/responses#2":           `{"model":"m","input":"hi","background":"true"}`,
		"/v1/responses#3":           `{"model":"m","input":"hi","store":1}`,
		"/v1/chat/completions#1":    `{"model":"m","messages":[{"role":"user","content":"hi"}],"store":1}`,
		"/v1/chat/completions#2":    `{"model":"m","messages":[{"role":"user","content":"hi"}],"store":"false"}`,
		"/v1/responses#background0": `{"model":"m","input":"hi","background":0}`,
	} {
		path, _, _ = strings.Cut(path, "#")
		if w := a14Request(s, tok, path, body); w.Code != 400 {
			t.Errorf("%s %s: %d", path, body, w.Code)
		}
	}
	if calls != 0 {
		t.Fatalf("a malformed boolean reached the backend (%d calls)", calls)
	}
	// isBackground is what prepare checks on the final body: it fails closed.
	for _, v := range []string{"1", `"true"`, "true", "{}"} {
		if !isBackground(map[string]json.RawMessage{"background": json.RawMessage(v)}) {
			t.Errorf("isBackground(%s) = false", v)
		}
	}
	if !replaySafe("/chat/completions", map[string]json.RawMessage{}, false) || replaySafe("/chat/completions", map[string]json.RawMessage{"store": json.RawMessage("1")}, false) {
		t.Error("replaySafe: chat store must be absent, null or false to replay")
	}
	// Booleans still pass, and an image's background is a string.
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"store":false}`); w.Code != 200 {
		t.Fatalf("store:false: %d", w.Code)
	}
	if w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"x","background":"transparent"}`); w.Code != 200 {
		t.Fatalf("image background: %d %s", w.Code, w.Body.String())
	}
}

// M9: an audio-only chat stream is output.
func TestAudit53AudioOnlyChatIsOutput(t *testing.T) {
	var o streamObserver
	o.event([]byte(`data: {"choices":[{"index":0,"delta":{"audio":{"id":"a1","data":"UklGRg=="}}}]}` + "\n\n"))
	if o.content != 1 {
		t.Fatalf("content %d", o.content)
	}
	if o.bytes != 0 {
		t.Fatalf("base64 audio counted as %d bytes of text", o.bytes)
	}
}

// H1: a custom voice (an object naming a voice kept in the provider
// account) is a hosted resource; a built-in voice (a string) isn't.
func TestAudit54CustomVoiceIsHosted(t *testing.T) {
	var calls int
	s, tok := a15Server(t, `{"models":[{"name":"tts","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			calls++
			if strings.HasSuffix(r.URL.Path, "/audio/speech") {
				return a14Response(r, "audio/mpeg", strings.NewReader("ID3")), nil
			}
			return a15OK(r)
		})
	s.scraper = nil
	for path, body := range map[string]string{
		"/v1/audio/speech":       `{"model":"tts","voice":{"id":"voice_other_tenant"},"input":"hello"}`,
		"/v1/audio/speech#esc":   `{"model":"tts","voice":{"id":"voice_other_tenant"},"input":"hello"}`,
		"/v1/chat/completions":   `{"model":"tts","modalities":["text","audio"],"audio":{"voice":{"id":"voice_x"},"format":"mp3"},"messages":[{"role":"user","content":"hi"}]}`,
		"/v1/chat/completions#2": `{"model":"tts","audio":{"voice":{}},"messages":[{"role":"user","content":"hi"}]}`,
	} {
		path, _, _ = strings.Cut(path, "#")
		if w := a14Request(s, tok, path, body); w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "hosted_resource_not_allowed") {
			t.Errorf("%s %s: %d %s", path, body, w.Code, w.Body.String())
		}
	}
	if calls != 0 {
		t.Fatalf("a custom voice reached the backend (%d calls)", calls)
	}
	if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"tts","voice":"alloy","input":"hello"}`); w.Code != 200 {
		t.Fatalf("built-in voice: %d %s", w.Code, w.Body.String())
	}
}

// H1: media work that may have run is charged its hold when the client
// leaves, or the answer is a gateway error.
func TestAudit57MediaUnknownWorkCharged(t *testing.T) {
	var cancel context.CancelFunc
	s, _ := a15Server(t, `{"models":[{"name":"img","request_tokens":1000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			cancel() // the client leaves while the image is made
			return nil, context.Canceled
		})
	s.scraper = nil
	tok, k, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
	r := httptest.NewRequest("POST", "/v1/images/generations", strings.NewReader(`{"model":"img","prompt":"a cat"}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", "application/json")
	var ctx context.Context
	ctx, cancel = context.WithCancel(r.Context())
	defer cancel()
	s.handleV1(httptest.NewRecorder(), r.WithContext(ctx))
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today < 1000 {
		t.Fatalf("cancelled image: charged %d", today)
	}

	s2, _ := a15Server(t, `{"models":[{"name":"img","request_tokens":1000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) { return a50Gateway(r), nil })
	s2.scraper = nil
	tok2, k2, _ := s2.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
	a14Request(s2, tok2, "/v1/images/generations", `{"model":"img","prompt":"a cat"}`)
	if today, _ := s2.usage.KeyTokens(k2.ID, time.Now()); today < 1000 {
		t.Fatalf("image answered 502: charged %d", today)
	}
}

// M1: null scores and indices that aren't positions are refused.
func TestAudit57ScoreValues(t *testing.T) {
	for _, c := range []struct {
		endpoint, body string
		good           bool
	}{
		{"/rerank", `{"results":[{"index":null,"relevance_score":null}]}`, false},
		{"/rerank", `{"results":[{"index":-1.5,"relevance_score":0.5}]}`, false},
		{"/rerank", `{"results":[{"index":1.5,"relevance_score":0.5}]}`, false},
		{"/rerank", `{"results":[{"index":2,"relevance_score":0.5}]}`, true},
		{"/score", `{"data":[{"index":0,"score":null}]}`, false},
	} {
		if got := answerShape([]byte(c.body), c.endpoint, false, 0); got != c.good {
			t.Errorf("%s %s: usable=%v", c.endpoint, c.body, got)
		}
	}
}

// H1: a late answer can't change a conversation's size, and a turn of
// unknown size makes it unknown (a quota key is then refused); a response's
// size stays its own. (Only a turn's own answer sizes a
// conversation: audit63.)
func TestAudit62ConversationSizes(t *testing.T) {
	o := openStateOwners(filepath.Join(t.TempDir(), "state-owners.json"))
	defer o.Close()
	var first turnRef
	o.recordResponse([]byte(`{"id":"resp_a","conversation":{"id":"conv_1"},"usage":{"input_tokens":9000,"output_tokens":1000,"total_tokens":10000}}`), "d", "k", &first)
	o.endTurn(first)
	o.recordResponse([]byte(`{"id":"resp_old","conversation":"conv_1","usage":{"input_tokens":10,"output_tokens":10,"total_tokens":20}}`), "d", "k", nil)
	if n, ok := o.sizeKnown("d", "conv_1"); !ok || n != 10000 {
		t.Fatalf("after a late, smaller answer: %d %v", n, ok)
	}
	if n, _ := o.sizeKnown("d", "resp_old"); n != 20 {
		t.Fatalf("a response's own size: %d", n)
	}
	turn := o.beginTurn("d", "conv_1")
	o.recordResponse([]byte(`{"id":"resp_b","conversation":{"id":"conv_1"}}`), "d", "k", &turn)
	o.endTurn(turn)
	if n, ok := o.sizeKnown("d", "conv_1"); ok {
		t.Fatalf("a turn of unknown size left the conversation at %d", n)
	}
	if n, ok := o.sizeKnown("d", "resp_a"); !ok || n != 10000 {
		t.Fatalf("an earlier response's size changed: %d %v", n, ok)
	}

	// End to end: a sized conversation grows by a turn without usage.
	var calls atomic.Int64
	s, _ := a15Server(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			i := calls.Add(1)
			usage := `,"usage":{"input_tokens":10,"output_tokens":10,"total_tokens":20}`
			if bytes.Contains(body, []byte("no-usage")) {
				usage = ""
			}
			return a14Response(r, "application/json", strings.NewReader(fmt.Sprintf(
				`{"id":"resp_%d","object":"response","status":"completed","conversation":{"id":"conv_e2e"},"output":[]%s}`, i, usage))), nil
		})
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	send := func(tok, input string) int {
		return a14Request(s, tok, "/v1/responses", `{"model":"r","max_output_tokens":10,"conversation":"conv_e2e","input":"`+input+`"}`).Code
	}
	// The first turn starts it (the backend's answer names conv_e2e).
	if w := a14Request(s, quota, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"first"}`); w.Code != 200 {
		t.Fatalf("first turn: %d %s", w.Code, w.Body.String())
	}
	if c := send(quota, "second"); c != 200 {
		t.Fatalf("a sized conversation: %d", c)
	}
	if c := send(quota, "no-usage"); c != 200 {
		t.Fatalf("the turn without usage: %d", c)
	}
	if c := send(quota, "after"); c != 400 {
		t.Fatalf("after a turn of unknown size, quota key: %d", c)
	}
}

// H1: a conversation is sized only by the answer of a turn that ran alone:
// overlapping turns, or a late answer after another turn began, leave it
// unknown; a restart mid-turn doesn't bring back its old size.
func TestAudit63ConversationTurns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state-owners.json")
	o := openStateOwners(path)
	o.add("d", "conv_1", "k")

	// One turn alone: sized.
	t1 := o.beginTurn("d", "conv_1")
	o.recordResponse(fmt.Appendf(nil, a63Sized, "1", 120), "d", "k", &t1)
	o.endTurn(t1)
	if n, ok := o.sizeKnown("d", "conv_1"); !ok || n != 120 {
		t.Fatalf("a turn alone: %d %v", n, ok)
	}

	// Two overlapping turns: neither answer sizes it.
	a := o.beginTurn("d", "conv_1")
	b := o.beginTurn("d", "conv_1")
	o.recordResponse(fmt.Appendf(nil, a63Sized, "a", 140), "d", "k", &a)
	o.recordResponse(fmt.Appendf(nil, a63Sized, "b", 140), "d", "k", &b)
	o.endTurn(a)
	o.endTurn(b)
	if n, ok := o.sizeKnown("d", "conv_1"); ok {
		t.Fatalf("overlapping turns sized it at %d", n)
	}

	// A late answer: its turn began, then another began (and finished)
	// before the first one's answer came.
	early := o.beginTurn("d", "conv_1")
	o.endTurn(early)
	late := o.beginTurn("d", "conv_1")
	o.recordResponse(fmt.Appendf(nil, a63Sized, "late", 10), "d", "k", &early)
	o.endTurn(late)
	if n, ok := o.sizeKnown("d", "conv_1"); ok {
		t.Fatalf("a late answer sized it at %d", n)
	}

	// A known size, then a restart while a turn is running: unknown after.
	// (Close saves first: a clean stop. A crash without it is audit64's.)
	t2 := o.beginTurn("d", "conv_1")
	o.recordResponse(fmt.Appendf(nil, a63Sized, "2", 200), "d", "k", &t2)
	o.endTurn(t2)
	o.beginTurn("d", "conv_1") // never ends: the process stops
	o.Close()
	o2 := openStateOwners(path)
	defer o2.Close()
	if n, ok := o2.sizeKnown("d", "conv_1"); ok {
		t.Fatalf("after a restart mid-turn: %d", n)
	}
}

const a63Sized = `{"id":"resp_%s","conversation":"conv_1","usage":{"input_tokens":100,"output_tokens":20,"total_tokens":%d}}`

// H1: while a turn on a conversation runs, a protected request on it is told
// to retry (409 conversation_busy), not that its size is unknown.
func TestAudit64BusyConversation409(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	s, _ := a15Server(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "slow") {
				entered <- struct{}{}
				<-release
			}
			return a14Response(r, "application/json", strings.NewReader(
				`{"id":"resp_b","object":"response","status":"completed","conversation":{"id":"conv_b"},"output":[],"usage":{"input_tokens":10,"output_tokens":10,"total_tokens":20}}`)), nil
		})
	s.scraper = nil
	quota, k, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	domain := s.router.Load().exact["r"].Backends[0].stateID()
	s.owners.add(domain, "conv_b", k.ID)
	s.owners.setSize(domain, "conv_b", 20)
	send := func(input string) *httptest.ResponseRecorder {
		return a14Request(s, quota, "/v1/responses", `{"model":"r","max_output_tokens":10,"conversation":"conv_b","input":"`+input+`"}`)
	}
	done := make(chan int, 1)
	go func() { done <- send("slow").Code }()
	<-entered
	w := send("meanwhile")
	if w.Code != 409 || !strings.Contains(w.Body.String(), "conversation_busy") || w.Header().Get("Retry-After") == "" {
		t.Fatalf("while a turn runs: %d %s", w.Code, w.Body.String())
	}
	close(release)
	if c := <-done; c != 200 {
		t.Fatalf("the running turn: %d", c)
	}
	if c := send("after").Code; c != 200 {
		t.Fatalf("after it ended: %d", c)
	}
}

// M3: Responses output of a known kind with the wrong shape is refused,
// buffered and streamed; an unknown kind with extra fields passes.
func TestAudit64ResponsesOutputShape(t *testing.T) {
	for _, c := range []struct {
		output string
		ok     bool
	}{
		{`[{"type":"message","content":42}]`, false},
		{`[{"type":"message","content":[42]}]`, false},
		{`[{"type":"message","content":[{"type":"output_text","text":7}]}]`, false},
		{`[{"type":"function_call","name":"f","arguments":{"a":1}}]`, false},
		{`[{"type":"function_call","arguments":"{}"}]`, false},
		{`[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi","annotations":[]}]}]`, true},
		{`[{"type":"function_call","call_id":"c","name":"f","arguments":"{}"}]`, true},
		{`[{"type":"provider_thing","content":42,"x":{}}]`, true},
	} {
		resp := `{"id":"resp_1","object":"response","created_at":1,"model":"m","status":"completed","output":` + c.output + `}`
		if got := answerShape([]byte(resp), "/responses", false, 0); got != c.ok {
			t.Errorf("buffered %s: %v", c.output, got)
		}
		o := streamObserver{endpoint: "/responses"}
		o.event([]byte(`data: {"type":"response.completed","response":` + resp + "}\n\n"))
		if (o.invalid == 0 && o.done) != c.ok {
			t.Errorf("streamed %s: invalid=%d done=%v", c.output, o.invalid, o.done)
		}
	}
}

// M2: an audio answer that carries no result is an error: a JSON
// transcription without a string text, speech of no bytes. Silence (empty
// text) is still a result.
func TestAudit69AudioResults(t *testing.T) {
	var answer atomic.Value
	var ctype atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, ctype.Load().(string), strings.NewReader(answer.Load().(string))), nil
		})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	transcribe := func(format ...string) int {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		mw.WriteField("model", "m")
		for _, f := range format {
			mw.WriteField("response_format", f) // text is what was asked for, or a 502
		}
		fw, _ := mw.CreateFormFile("file", "a.wav")
		fw.Write([]byte("RIFF"))
		mw.Close()
		req := httptest.NewRequest("POST", "/v1/audio/transcriptions", &buf)
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, req)
		b.cooldownUntil.Store(0) // each failure cools it
		return w.Code
	}
	ctype.Store("application/json")
	for _, bad := range []string{`{}`, `null`, `{"error":{"message":"GPU failed","code":500},"text":null}`, `{"text":5}`} {
		answer.Store(bad)
		if c := transcribe(); c != 502 {
			t.Errorf("transcription %s: %d", bad, c)
		}
	}
	answer.Store(`{"text":""}`)
	if c := transcribe(); c != 200 {
		t.Errorf("silence: %d", c)
	}
	ctype.Store("text/plain")
	answer.Store(``)
	if c := transcribe("text"); c != 200 {
		t.Errorf("an empty text transcription: %d", c)
	}
	ctype.Store("audio/mpeg")
	if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hello","voice":"v"}`); w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_invalid_response") || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("speech of 0 bytes: %d %q %s", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
	b.cooldownUntil.Store(0)
	answer.Store("ID3audio")
	if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hello","voice":"v"}`); w.Code != 200 || w.Body.String() != "ID3audio" {
		t.Fatalf("speech: %d %q", w.Code, w.Body.String())
	}
}

// M1: a JSON answer's Content-Type is JSON in any case and with any
// parameters: an error in APPLICATION/JSON is an error on audio endpoints
// too, not audio relayed as a success.
func TestAudit70JSONTypeAnyCase(t *testing.T) {
	var ctype, answer atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, ctype.Load().(string), strings.NewReader(answer.Load().(string))), nil
		})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	transcribe := func() int {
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
		return w.Code
	}
	answer.Store(`{"error":{"message":"worker failed","type":"server_error"}}`)
	for _, ct := range []string{"APPLICATION/JSON", "Application/Json; charset=utf-8", "application/problem+json"} {
		ctype.Store(ct)
		if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hello","voice":"v"}`); w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_error") {
			t.Errorf("speech, %s: %d %s", ct, w.Code, w.Body.String())
		}
		b.cooldownUntil.Store(0)
		if c := transcribe(); c != 502 {
			t.Errorf("transcription, %s: %d", ct, c)
		}
		b.cooldownUntil.Store(0)
	}
	if !isJSONType("Application/JSON") || isJSONType("audio/mpeg; codec=json") || isJSONType("") {
		t.Fatal("isJSONType")
	}
	ctype.Store("audio/mpeg")
	answer.Store("ID3audio")
	if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hello","voice":"v"}`); w.Code != 200 || w.Body.String() != "ID3audio" {
		t.Fatalf("speech: %d %q", w.Code, w.Body.String())
	}
}

// M2: speech is audio. A JSON success body holds none; a stream that ends
// (speech.audio.done) without any audio delta is no result either.
func TestAudit70SpeechNeedsAudio(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{}`)), nil
		})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hello","voice":"v"}`); w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_invalid_response") {
		t.Fatalf("speech as {}: %d %s", w.Code, w.Body.String())
	}

	o := streamObserver{endpoint: "/audio/speech"}
	o.event([]byte(`data: {"type":"speech.audio.done","usage":{"input_tokens":1,"output_tokens":0,"total_tokens":1}}` + "\n\n"))
	if o.invalid == 0 || o.done || o.finish == "stop" {
		t.Fatalf("done without audio: invalid %d done %v finish %q", o.invalid, o.done, o.finish)
	}
	o = streamObserver{endpoint: "/audio/speech"}
	o.event([]byte(`data: {"type":"speech.audio.delta","audio":"SUQz"}` + "\n\n"))
	o.event([]byte(`data: {"type":"speech.audio.done"}` + "\n\n"))
	if o.invalid != 0 || !o.done || o.finish != "stop" {
		t.Fatalf("audio, then done: invalid %d done %v finish %q", o.invalid, o.done, o.finish)
	}
}

// M2: a media answer must be in the representation asked for, and speech
// must be audio whatever its content type says.
func TestAudit71MediaRepresentation(t *testing.T) {
	var ctype, answer atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, ctype.Load().(string), strings.NewReader(answer.Load().(string))), nil
		})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	transcribe := func(stream string) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		mw.WriteField("model", "m")
		if stream != "" {
			mw.WriteField("stream", stream)
		}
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
	const speech = `{"model":"m","input":"hello","voice":"v"}`
	const sseSpeech = `{"model":"m","input":"hello","voice":"v","stream_format":"sse"}`
	const transcriptSSE = "data: {\"type\":\"transcript.text.done\",\"text\":\"hi\"}\n\n"
	for _, c := range []struct {
		name, ctype, answer string
		send                func() *httptest.ResponseRecorder
		code                int
	}{
		{"speech {} without a content type", "", `{}`, func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", speech) }, 502},
		{"speech of no bytes, as text", "text/plain", ``, func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", speech) }, 502},
		{"speech as text", "text/plain", `hello`, func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", speech) }, 502},
		{"speech of no bytes, no type", "", ``, func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", speech) }, 502},
		{"speech events asked, audio sent", "audio/mpeg", "ID3audio", func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", sseSpeech) }, 502},
		{"speech audio asked, events sent", "text/event-stream", "data: {\"type\":\"speech.audio.delta\",\"audio\":\"SUQz\"}\n\n", func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", speech) }, 502},
		{"image stream asked, JSON sent", "application/json", `{"created":1,"data":[{"b64_json":"aGk="}]}`, func() *httptest.ResponseRecorder {
			return a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat","stream":true}`)
		}, 502},
		{"transcript JSON asked, events sent", "text/event-stream", transcriptSSE, func() *httptest.ResponseRecorder { return transcribe("") }, 502},
		{"transcript events asked (True), JSON sent", "application/json", `{"text":"hi"}`, func() *httptest.ResponseRecorder { return transcribe("True") }, 200}, // stream is ignored by some (whisper-1)
		// What was asked for still passes.
		{"headerless speech audio", "", "\x00\x01\x02\x03", func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", speech) }, 200},
		{"speech audio", "audio/mpeg", "ID3audio", func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", speech) }, 200},
		{"speech events", "text/event-stream", "data: {\"type\":\"speech.audio.delta\",\"audio\":\"SUQz\"}\n\ndata: {\"type\":\"speech.audio.done\"}\n\n", func() *httptest.ResponseRecorder { return a14Request(s, tok, "/v1/audio/speech", sseSpeech) }, 200},
		{"image JSON", "application/json", `{"created":1,"data":[{"b64_json":"aGk="}]}`, func() *httptest.ResponseRecorder {
			return a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat"}`)
		}, 200},
		{"transcript events (1)", "text/event-stream", transcriptSSE, func() *httptest.ResponseRecorder { return transcribe("1") }, 200},
		{"transcript JSON", "application/json", `{"text":"hi"}`, func() *httptest.ResponseRecorder { return transcribe("false") }, 200},
	} {
		ctype.Store(c.ctype)
		answer.Store(c.answer)
		b.cooldownUntil.Store(0)
		w := c.send()
		if w.Code != c.code {
			t.Errorf("%s: %d %s", c.name, w.Code, w.Body.String())
			continue
		}
		if c.code == 502 && !strings.Contains(w.Body.String(), "upstream_invalid_response") {
			t.Errorf("%s: %s", c.name, w.Body.String())
		}
	}
}

// M3: an image answer has as many images as asked for (n): fewer is partial
// and request_tokens charges what was delivered; more is a broken answer.
func TestAudit72ImageCount(t *testing.T) {
	var images atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		items := make([]string, images.Load())
		for i := range items {
			items[i] = `{"b64_json":"aGk="}`
		}
		return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[`+strings.Join(items, ",")+`]}`)), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	for _, c := range []struct {
		got            int64
		code           int
		total, missing int64
		partial        string
	}{
		{1, 200, 20, 2, "images 1/3"},
		{3, 200, 60, 0, ""},
		{4, 502, 0, 0, ""},
	} {
		images.Store(c.got)
		b.cooldownUntil.Store(0)
		w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat","n":3}`)
		if w.Code != c.code || w.Header().Get("X-LLModelRouter-Partial") != c.partial {
			t.Fatalf("%d of 3: %d partial %q %s", c.got, w.Code, w.Header().Get("X-LLModelRouter-Partial"), w.Body.String())
		}
		rec := s.usage.Recent(1)[0]
		if c.code == 200 && (rec.TotalTokens != c.total || int64(rec.MissingChoices) != c.missing || (c.missing > 0) != (rec.Fail == failPartial)) {
			t.Fatalf("%d of 3: total=%d missing=%d fail=%q", c.got, rec.TotalTokens, rec.MissingChoices, rec.Fail)
		}
	}
	// A multipart edit counts its n the same way.
	images.Store(1)
	b.cooldownUntil.Store(0)
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.WriteField("model", "m")
	mw.WriteField("prompt", "a hat")
	mw.WriteField("n", "2")
	fw, _ := mw.CreateFormFile("image", "a.png")
	fw.Write([]byte("\x89PNG"))
	mw.Close()
	req := httptest.NewRequest("POST", "/v1/images/edits", &buf)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, req)
	if w.Code != 200 || w.Header().Get("X-LLModelRouter-Partial") != "images 1/2" {
		t.Fatalf("edit, 1 of 2: %d %q %s", w.Code, w.Header().Get("X-LLModelRouter-Partial"), w.Body.String())
	}
	if rec := s.usage.Recent(1)[0]; rec.TotalTokens != 20 || rec.MissingChoices != 1 {
		t.Fatalf("edit, 1 of 2: %s", fmt.Sprint(rec.TotalTokens, " ", rec.MissingChoices))
	}
}

// M3: a moderation answer has one result per input.
func TestAudit73ModerationResults(t *testing.T) {
	for raw, want := range map[string]int{
		`"one"`: 1, `["one","two"]`: 2, `[{"type":"text","text":"a"},{"type":"image_url","image_url":{"url":"x"}}]`: 1,
		`[]`: 0, `42`: 0, ``: 0,
	} {
		if got := moderationInputs(json.RawMessage(raw)); got != want {
			t.Errorf("%s: %d inputs, want %d", raw, got, want)
		}
	}
	var results atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		items := make([]string, results.Load())
		for i := range items {
			items[i] = `{"flagged":false,"categories":{}}`
		}
		return a14Response(r, "application/json", strings.NewReader(`{"id":"x","model":"m","results":[`+strings.Join(items, ",")+`]}`)), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	for _, c := range []struct {
		input   string
		results int64
		code    int
	}{
		{`["one","two"]`, 0, 502}, {`["one","two"]`, 1, 502}, {`["one","two"]`, 3, 502}, {`["one","two"]`, 2, 200},
		{`"one"`, 1, 200}, {`"one"`, 0, 502},
		{`[{"type":"text","text":"a"},{"type":"image_url","image_url":{"url":"https://example.com/y.png"}}]`, 1, 200},
	} {
		results.Store(c.results)
		b.cooldownUntil.Store(0)
		if w := a14Request(s, tok, "/v1/moderations", `{"model":"m","input":`+c.input+`}`); w.Code != c.code {
			t.Errorf("%s with %d results: %d %s", c.input, c.results, w.Code, w.Body.String())
		}
	}
}

// M3: rerank and score answers are checked against the request: results
// that name documents there were, once each, and as many as asked.
func TestAudit74RerankScoreResults(t *testing.T) {
	var answer atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer.Load().(string))), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	result := func(i int) string { return `{"index":` + string(rune('0'+i)) + `,"relevance_score":0.5}` }
	rerank := `{"model":"m","query":"q","documents":["a","b"],"top_n":2}`
	score := `{"model":"m","text_1":"q","text_2":["a","b"]}`
	for _, c := range []struct {
		name, path, req, answer string
		code                    int
	}{
		{"rerank, none", "/v1/rerank", rerank, `{"results":[]}`, 502},
		{"rerank, index out of range", "/v1/rerank", rerank, `{"results":[{"index":999,"relevance_score":0.5},` + result(0) + `]}`, 502},
		{"rerank, an index twice", "/v1/rerank", rerank, `{"results":[` + result(1) + `,` + result(1) + `]}`, 502},
		{"rerank, more than top_n", "/v1/rerank", `{"model":"m","query":"q","documents":["a","b","c"],"top_n":2}`, `{"results":[` + result(0) + `,` + result(1) + `,` + result(2) + `]}`, 502},
		{"rerank, both", "/v1/rerank", rerank, `{"results":[` + result(1) + `,` + result(0) + `]}`, 200},
		{"rerank, top one", "/v1/rerank", rerank, `{"results":[` + result(1) + `]}`, 200},
		{"rerank, a bare list", "/v1/rerank", rerank, `[` + result(0) + `,` + result(1) + `]`, 200},
		{"score, none", "/v1/score", score, `{"data":[]}`, 502},
		{"score, one of two", "/v1/score", score, `{"data":[{"index":0,"score":0.1}]}`, 502},
		{"score, an index twice", "/v1/score", score, `{"data":[{"index":0,"score":0.1},{"index":0,"score":0.2}]}`, 502},
		{"score, both", "/v1/score", score, `{"data":[{"index":0,"score":0.1},{"index":1,"score":0.2}]}`, 200},
	} {
		answer.Store(c.answer)
		b.cooldownUntil.Store(0)
		if w := a14Request(s, tok, c.path, c.req); w.Code != c.code {
			t.Errorf("%s: %d %s", c.name, w.Code, w.Body.String())
		}
	}
	for req, want := range map[string]int{
		`{"text_1":"q","text_2":"a"}`:                 1,
		`{"text_1":"q","text_2":["a","b","c"]}`:       3,
		`{"text_1":["q","r"],"text_2":["a","b"]}`:     2,
		`{"text_1":["q"],"text_2":["a","b"]}`:         2,
		`{"text_1":["q","r"],"text_2":["a","b","c"]}`: 0,
		`{"queries":"q","documents":["a","b"]}`:       2,
		`{}`:                                          0,
	} {
		var m map[string]json.RawMessage
		json.Unmarshal([]byte(req), &m)
		if got := scorePairs(m); got != want {
			t.Errorf("%s: %d pairs, want %d", req, got, want)
		}
	}
}

// M4: an answer's embeddings all have one length, the dimensions asked
// for when the request asks.
func TestAudit74EmbeddingDimensions(t *testing.T) {
	var answer atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer.Load().(string))), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	vec := func(fs ...float32) string {
		buf := make([]byte, 4*len(fs))
		for i, f := range fs {
			binary.LittleEndian.PutUint32(buf[4*i:], math.Float32bits(f))
		}
		return `"` + base64.StdEncoding.EncodeToString(buf) + `"`
	}
	data := func(a, b string) string {
		return `{"object":"list","data":[{"object":"embedding","index":0,"embedding":` + a + `},{"object":"embedding","index":1,"embedding":` + b + `}]}`
	}
	for _, c := range []struct {
		name, req, answer string
		code              int
	}{
		{"uneven, 2 asked", `{"model":"m","input":["a","b"],"dimensions":2}`, data(`[1,2]`, `[3]`), 502},
		{"even, 2 asked", `{"model":"m","input":["a","b"],"dimensions":2}`, data(`[1,2]`, `[3,4]`), 200},
		{"even, 3 asked", `{"model":"m","input":["a","b"],"dimensions":3}`, data(`[1,2]`, `[3,4]`), 502},
		{"uneven, none asked", `{"model":"m","input":["a","b"]}`, data(`[1,2]`, `[3]`), 502},
		{"base64, uneven", `{"model":"m","input":["a","b"],"encoding_format":"base64"}`, data(vec(1, 2), vec(3)), 502},
		{"base64, even", `{"model":"m","input":["a","b"],"encoding_format":"base64","dimensions":2}`, data(vec(1, 2), vec(3, 4)), 200},
	} {
		answer.Store(c.answer)
		b.cooldownUntil.Store(0)
		if w := a14Request(s, tok, "/v1/embeddings", c.req); w.Code != c.code {
			t.Errorf("%s: %d %s", c.name, w.Code, w.Body.String())
		}
	}
}

// H1: each input of an embeddings, rerank or score batch is a sequence: it
// takes that many of the server's max_concurrent, at most all of them.
func TestAudit76BatchUnits(t *testing.T) {
	var held atomic.Int64
	var b *binding
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":4,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		held.Store(b.limiter(b.pool()).Load())
		var answer string
		switch r.URL.Path {
		case "/v1/embeddings":
			var items []string
			for i := range int(inputs.Load()) {
				items = append(items, `{"object":"embedding","index":`+strconv.Itoa(i)+`,"embedding":[0.1,0.2]}`)
			}
			answer = `{"object":"list","data":[` + strings.Join(items, ",") + `],"model":"m","usage":{"prompt_tokens":1,"total_tokens":1}}`
		case "/v1/rerank":
			answer = `{"results":[{"index":0,"relevance_score":0.5}]}`
		case "/v1/score":
			answer = `{"data":[{"index":0,"score":0.5},{"index":1,"score":0.4}]}`
		}
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	s.scraper = nil
	b = s.router.Load().exact["m"].Backends[0]
	list := func(n int) string {
		items := make([]string, n)
		for i := range items {
			items[i] = `"x"`
		}
		return "[" + strings.Join(items, ",") + "]"
	}
	for _, c := range []struct {
		path, body string
		n          int64
		units      int64
	}{
		{"/v1/embeddings", `{"model":"m","input":"x"}`, 1, 1},
		{"/v1/embeddings", `{"model":"m","input":` + list(2) + `}`, 2, 2},
		{"/v1/embeddings", `{"model":"m","input":` + list(100) + `}`, 100, 4},
		{"/v1/rerank", `{"model":"m","query":"q","documents":` + list(3) + `,"top_n":1}`, 0, 3},
		{"/v1/score", `{"model":"m","text_1":"q","text_2":["a","b"]}`, 0, 2},
	} {
		inputs.Store(c.n)
		b.cooldownUntil.Store(0)
		held.Store(-1)
		if w := a14Request(s, tok, c.path, c.body); w.Code != 200 {
			t.Fatalf("%s %s: %d %s", c.path, c.body[:min(len(c.body), 60)], w.Code, w.Body.String())
		}
		if held.Load() != c.units {
			t.Errorf("%s with %d inputs: held %d units, want %d", c.path, c.n, held.Load(), c.units)
		}
		if n := b.limiter(b.pool()).Load(); n != 0 {
			t.Fatalf("%s: %d units left held", c.path, n)
		}
	}
}

// M3, M4: a transcription is what was asked for: JSON (the default) as
// JSON, text formats as text but never a web page; a JSON answer to
// stream: true (whisper-1 ignores stream) is relayed when it is one.
func TestAudit76TranscriptionFormats(t *testing.T) {
	var ctype, answer atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, ctype.Load().(string), strings.NewReader(answer.Load().(string))), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	transcribe := func(fields ...string) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		mw.WriteField("model", "m")
		for i := 0; i+1 < len(fields); i += 2 {
			mw.WriteField(fields[i], fields[i+1])
		}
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
	const page = "<html><body>502 Bad Gateway</body></html>"
	for _, c := range []struct {
		name, ctype, answer string
		fields              []string
		code                int
	}{
		{"default, an HTML page", "text/html; charset=utf-8", page, nil, 502},
		{"default, plain text", "text/plain", "hello", nil, 502},
		{"default, JSON", "application/json", `{"text":"hello"}`, nil, 200},
		{"json, an HTML page", "text/html", page, []string{"response_format", "json"}, 502},
		{"text, plain", "text/plain", "hello", []string{"response_format", "text"}, 200},
		{"text, untyped", "", "hello", []string{"response_format", "text"}, 200},
		{"srt, an HTML page", "text/html", page, []string{"response_format", "srt"}, 502},
		{"vtt", "text/vtt", "WEBVTT\n\n00:00.000 --> 00:01.000\nhello\n", []string{"response_format", "vtt"}, 200},
		{"stream, a JSON transcription", "application/json", `{"text":"hello"}`, []string{"stream", "true"}, 200},
		{"stream, other JSON", "application/json", `{"x":1}`, []string{"stream", "true"}, 502},
		{"no stream, events", "text/event-stream", "data: {\"type\":\"transcript.text.done\",\"text\":\"hi\"}\n\n", nil, 502},
	} {
		ctype.Store(c.ctype)
		answer.Store(c.answer)
		b.cooldownUntil.Store(0)
		w := transcribe(c.fields...)
		if w.Code != c.code {
			t.Errorf("%s: %d %s", c.name, w.Code, w.Body.String())
		}
		if cooling := b.coolingAt(time.Now().UnixNano()); c.code == 200 && cooling {
			t.Errorf("%s: the backend cools down", c.name)
		}
	}
}

// H2: each text of a moderation batch is a sequence; content parts are one.
func TestAudit77ModerationUnits(t *testing.T) {
	var results atomic.Int64
	s, tok, held := unitsServer(t, func(string) string {
		items := make([]string, results.Load())
		for i := range items {
			items[i] = `{"flagged":false,"categories":{}}`
		}
		return `{"id":"x","model":"m","results":[` + strings.Join(items, ",") + `]}`
	})
	for _, c := range []struct {
		input   string
		results int64
		units   int64
	}{
		{`["a","b","c"]`, 3, 3},
		{`"a"`, 1, 1},
		{`[{"type":"text","text":"a"},{"type":"image_url","image_url":{"url":"https://example.com/y.png"}}]`, 1, 1},
	} {
		results.Store(c.results)
		if w := a14Request(s, tok, "/v1/moderations", `{"model":"m","input":`+c.input+`}`); w.Code != 200 || held.Load() != c.units {
			t.Errorf("%s: %d held %d, want %d %s", c.input, w.Code, held.Load(), c.units, w.Body.String())
		}
	}
}

// H3: TEI's texts are a rerank's documents: counted, measured and checked
// like them; both fields at once are refused.
func TestAudit77RerankTexts(t *testing.T) {
	var answer atomic.Value
	s, tok, held := unitsServer(t, func(string) string { return answer.Load().(string) })
	b := s.router.Load().exact["m"].Backends[0]
	doc := strings.Repeat("d", 80)
	texts := `["` + doc + `","` + doc + `","` + doc + `"]`
	for _, c := range []struct {
		body, answer string
		code         int
		units        int64
	}{
		{`{"model":"m","query":"q","texts":` + texts + `}`, `[{"index":0,"score":0.9},{"index":2,"score":0.1}]`, 200, 3},
		{`{"model":"m","query":"q","texts":` + texts + `}`, `[{"index":5,"score":0.9}]`, 502, -1},
		{`{"model":"m","query":"q","texts":` + texts + `,"documents":["x"]}`, `[]`, 400, -1},
	} {
		answer.Store(c.answer)
		b.cooldownUntil.Store(0)
		held.Store(-1)
		w := a14Request(s, tok, "/v1/rerank", c.body)
		if w.Code != c.code || (c.units >= 0 && held.Load() != c.units) {
			t.Errorf("%s: %d held %d %s", c.answer, w.Code, held.Load(), w.Body.String())
		}
	}
	m := measurePrompt("/rerank", map[string]json.RawMessage{"query": json.RawMessage(`"q"`), "texts": json.RawMessage(texts)})
	if m.chars < 240 {
		t.Fatalf("texts not measured: %+v", m)
	}
}

// M2: a batch's largest sequence is what must fit the context, not the
// batch as one: a rerank's query with one document, a score's pair, one
// moderation text.
func TestAudit77BatchContext(t *testing.T) {
	doc := strings.Repeat("d", 80)
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","context_tokens":40,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		answer := `{"results":[{"index":0,"relevance_score":0.5}]}`
		switch r.URL.Path {
		case "/v1/score":
			answer = `{"data":[{"index":0,"score":0.5},{"index":1,"score":0.4},{"index":2,"score":0.3}]}`
		case "/v1/moderations":
			answer = `{"id":"x","model":"m","results":[{"flagged":false},{"flagged":false},{"flagged":false}]}`
		}
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	s.scraper = nil
	three := `["` + doc + `","` + doc + `","` + doc + `"]`
	for _, c := range []struct {
		path, body string
		code       int
	}{
		{"/v1/rerank", `{"model":"m","query":"q","documents":` + three + `}`, 200},
		{"/v1/score", `{"model":"m","text_1":"q","text_2":` + three + `}`, 200},
		{"/v1/moderations", `{"model":"m","input":` + three + `}`, 200},
		{"/v1/rerank", `{"model":"m","query":"q","documents":["` + strings.Repeat("d", 400) + `"]}`, 400},
	} {
		if w := a14Request(s, tok, c.path, c.body); w.Code != c.code {
			t.Errorf("%s: %d %s", c.path, w.Code, w.Body.String())
		}
	}
}

// unitsServer answers embeddings-family requests and records the units the
// request held while it was being answered.
func unitsServer(t *testing.T, answer func(path string) string) (*Server, string, *atomic.Int64) {
	var held atomic.Int64
	var b *binding
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":4,"metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		held.Store(b.limiter(b.pool()).Load())
		return a14Response(r, "application/json", strings.NewReader(answer(r.URL.Path))), nil
	})
	s.scraper = nil
	b = s.router.Load().exact["m"].Backends[0]
	return s, tok, &held
}

// H1: a held event goes out exactly as the backend sent it.
func TestAudit78ReleaseResponses(t *testing.T) {
	g := newSplitGuard(a78Key)
	data := `{"type":"response.output_text.delta","item_id":"m1","output_index":0,"content_index":0,"delta":"<b>a & b</b> sk-proj-"}`
	if hold, cut := g.check([]byte(data)); !hold || cut {
		t.Fatalf("hold=%v cut=%v", hold, cut)
	}
	ev := "event: response.output_text.delta\ndata: " + data + "\n\n"
	g.push([]byte(ev), false, true)
	if g.next(false) != nil {
		t.Fatal("released before enough text followed it")
	}
	if got := string(g.next(true)); got != ev {
		t.Fatalf("%q", got)
	}
}

// M1: a linked image or file counts as the media allowance, not its URL's
// length; a link that isn't media (a citation) counts as text.
func TestAudit78MediaLinks(t *testing.T) {
	for _, c := range []struct {
		ep, field, raw string
		media          bool
	}{
		{"/chat/completions", "messages", `[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://x/i.png"}}]}]`, true},
		{"/responses", "input", `[{"role":"user","content":[{"type":"input_image","image_url":"https://x/i.png"}]}]`, true},
		{"/responses", "input", `[{"role":"user","content":[{"type":"input_file","file_url":"https://x/a.pdf"}]}]`, true},
		{"/chat/completions", "messages", `[{"role":"assistant","content":"see","annotations":[{"type":"url_citation","url_citation":{"url":"https://x/page"}}]}]`, false},
	} {
		m := measurePrompt(c.ep, map[string]json.RawMessage{c.field: json.RawMessage(c.raw)})
		if (m.media == 1) != c.media || (m.legacy() >= mediaChars) != c.media {
			t.Errorf("%s: %+v", c.raw, m)
		}
	}
}

// M1: media counts as the model's media_tokens; 0 refuses it to quota keys.
func TestAudit79MediaTokens(t *testing.T) {
	two := `{"model":"m","max_tokens":10,"messages":[{"role":"user","content":[{"type":"text","text":"hi"},{"type":"image_url","image_url":{"url":"https://example.com/a.png"}},{"type":"image_url","image_url":{"url":"https://example.com/b.png"}}]}]}`
	for _, c := range []struct {
		media string
		quota bool
		code  int
	}{
		{``, false, 200},                     // 2 x 1,000 fits 5,000
		{`,"media_tokens":3000`, false, 400}, // 2 x 3,000 doesn't
		{`,"media_tokens":0`, true, 400},     // a quota key can't count it
		{`,"media_tokens":0`, false, 200},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":5000`+c.media+`,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
		s.scraper = nil
		if c.quota {
			if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
				t.Fatal(err)
			}
		}
		w := a14Request(s, tok, "/v1/chat/completions", two)
		if w.Code != c.code {
			t.Fatalf("%s quota=%v: %d %s", c.media, c.quota, w.Code, w.Body.String())
		}
		if c.quota && !strings.Contains(w.Body.String(), "media_unmeasured") {
			t.Fatal(w.Body.String())
		}
		if w.Code == 200 {
			if r := s.usage.Recent(1)[0]; r.MediaInputs != 2 {
				t.Fatalf("media_inputs %d", r.MediaInputs)
			}
		}
	}
	m := measurePrompt("/chat/completions", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + strings.Repeat("iVBORw0KGgo", 100) + `"}}]}]`)})
	if m.media != 1 || m.legacy() < mediaChars {
		t.Fatalf("%+v", m)
	}
}

// M2: media links to hosts that aren't public are refused (media_urls).
func TestAudit79MediaURLs(t *testing.T) {
	for link, ok := range map[string]bool{
		"https://example.com/i.png": true, "http://8.8.8.8/i.png": true, "data:image/png;base64,iVBO": true,
		"http://169.254.169.254/latest/meta-data": false, "http://127.0.0.1/x": false, "http://[::1]/x": false,
		"http://10.1.2.3/x": false, "http://192.168.1.5/x": false, "http://100.64.0.1/x": false, "http://[::ffff:127.0.0.1]/x": false,
		"http://localhost:8000/x": false, "http://intranet/x": false, "http://2130706433/x": false, "http://0x7f.1/x": false,
		"http://127.1/x": false, "http://nas.local/x": false, "http://db.internal/x": false, "ftp://example.com/x": false,
		"file:///etc/passwd": false, "http://[fd00::1]/x": false, "http://[fe80::1]/x": false,
	} {
		if got := mediaLinkAllowed(link, "public"); got != ok {
			t.Errorf("%s: %v", link, got)
		}
	}
	if mediaLinkAllowed("https://example.com/i.png", "none") || !mediaLinkAllowed("data:image/png;base64,AA", "none") || !mediaLinkAllowed("http://10.0.0.1/x", "any") {
		t.Fatal("none/any")
	}
	req := func(link string) string {
		return `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"` + link + `"}}]}]}`
	}
	for policy, codes := range map[string][2]int{"": {400, 200}, `"media_urls":"any",`: {200, 200}, `"media_urls":"none",`: {400, 400}} {
		s, tok := a15Server(t, `{`+policy+`"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
		s.scraper = nil
		for i, link := range []string{"http://169.254.169.254/x", "https://example.com/i.png"} {
			if w := a14Request(s, tok, "/v1/chat/completions", req(link)); w.Code != codes[i] {
				t.Errorf("%q %s: %d %s", policy, link, w.Code, w.Body.String())
			}
		}
	}
	// Responses input and file links too; a citation's link isn't media.
	resp := map[string]json.RawMessage{"input": json.RawMessage(`[{"role":"user","content":[{"type":"input_file","file_url":"http://10.0.0.1/a.pdf"}]}]`)}
	if mediaURLRefused("/responses", resp, "public").link == "" {
		t.Fatal("file_url passed")
	}
	cite := map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"assistant","content":"x","annotations":[{"type":"url_citation","url_citation":{"url":"http://10.0.0.1/"}}]}]`)}
	if l := mediaURLRefused("/chat/completions", cite, "public").link; l != "" {
		t.Fatalf("citation refused: %s", l)
	}
}

// M6: an image result must be usable: base64 that decodes, or a link.
func TestAudit79ImageResults(t *testing.T) {
	good := base64.StdEncoding.EncodeToString([]byte("\x89PNG\r\n\x1a\nimage"))
	for answer, code := range map[string]int{
		`{"created":1,"data":[{"b64_json":"!"}]}`:                        502,
		`{"created":1,"data":[{"b64_json":"` + good + `"}]}`:             200,
		`{"created":1,"data":[{"url":"javascript:alert(1)"}]}`:           502,
		`{"created":1,"data":[{"url":"https://cdn.example.com/a.png"}]}`: 200,
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(answer)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat"}`); w.Code != code {
			t.Errorf("%s: %d %s", answer, w.Code, w.Body.String())
		}
	}
	for b64, ok := range map[string]bool{`"!"`: false, `"` + good + `"`: true, `""`: false} {
		if mediaResult(&sseChunk{Type: "image_generation.completed", B64: json.RawMessage(b64)}) != ok {
			t.Errorf("stream b64 %s", b64)
		}
	}
}

// H1: an image edit's images and mask links are checked like any media link.
func TestAudit80ImageEditLinks(t *testing.T) {
	edit := func(image, mask string) string {
		return `{"model":"m","prompt":"edit","images":[{"image_url":"` + image + `"}],"mask":{"image_url":"` + mask + `"}}`
	}
	const pub = "https://example.com/a.png"
	for _, c := range []struct {
		policy      string
		image, mask string
		code        int
	}{
		{"", "http://169.254.169.254/canary.png", pub, 400},
		{"", pub, "http://127.0.0.1/canary.png", 400},
		{`"media_urls":"none",`, "http://169.254.169.254/canary.png", pub, 400},
		{`"media_urls":"none",`, pub, pub, 400},
		{"", pub, pub, 200},
		{`"media_urls":"any",`, "http://169.254.169.254/canary.png", "http://127.0.0.1/c.png", 200},
	} {
		var sent atomic.Int64
		s, tok := a15Server(t, a80Config(t, c.policy, `,"request_tokens":100`), func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"url":"https://cdn.example.com/a.png"}]}`)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/images/edits", edit(c.image, c.mask))
		if w.Code != c.code {
			t.Errorf("%q %s %s: %d %s", c.policy, c.image, c.mask, w.Code, w.Body.String())
		}
		if c.code == 400 && (sent.Load() != 0 || !strings.Contains(w.Body.String(), "media_url_not_allowed")) {
			t.Errorf("%q: sent %d: %s", c.policy, sent.Load(), w.Body.String())
		}
	}
}

// M2: linked video and audio count as media, like images.
func TestAudit80LinkedAudioVideo(t *testing.T) {
	for _, part := range []string{
		`{"type":"video_url","video_url":{"url":"https://example.com/v.mp4"}}`,
		`{"type":"audio_url","audio_url":{"url":"https://example.com/a.wav"}}`,
	} {
		m := measurePrompt("/chat/completions", map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":[` + part + `]}]`)})
		if m.media != 1 {
			t.Errorf("%s: %+v", part, m)
		}
	}
	video := `{"model":"m","max_tokens":10,"messages":[{"role":"user","content":[{"type":"video_url","video_url":{"url":"https://example.com/v.mp4"}}]}]}`
	for _, quota := range []bool{true, false} {
		s, tok := a15Server(t, a80Config(t, "", `,"media_tokens":0`), a15OK)
		s.scraper = nil
		if quota {
			if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
				t.Fatal(err)
			}
		}
		w := a14Request(s, tok, "/v1/chat/completions", video)
		if quota {
			if w.Code != 400 || !strings.Contains(w.Body.String(), "media_unmeasured") {
				t.Fatalf("quota key: %d %s", w.Code, w.Body.String())
			}
			continue
		}
		if w.Code != 200 || s.usage.Recent(1)[0].MediaInputs != 1 {
			t.Fatalf("%d media_inputs %d", w.Code, s.usage.Recent(1)[0].MediaInputs)
		}
	}
}

// M3: base64 that decodes to nothing, or a data: URL with no data, is no
// result.
func TestAudit80EmptyMedia(t *testing.T) {
	for _, c := range [][2]string{{"\n", ""}, {"\r\n", ""}, {"", "data:"}, {"", "data:image/png;base64,"}, {"", "data:,"}} {
		if imageResult(c[0], c[1]) {
			t.Errorf("imageResult(%q, %q)", c[0], c[1])
		}
	}
	if !imageResult("", "data:image/png;base64,iVBO") || !imageResult("iVBO", "") {
		t.Fatal("real results refused")
	}
	s, tok := a15Server(t, a80Config(t, "", `,"request_tokens":100`), func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"b64_json":"\n"}]}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat"}`); w.Code != 502 {
		t.Fatalf("empty image: %d %s", w.Code, w.Body.String())
	}
	stream := "data: {\"type\":\"speech.audio.delta\",\"audio\":\"\\n\"}\n\n" +
		"data: {\"type\":\"speech.audio.done\",\"usage\":{\"input_tokens\":3,\"output_tokens\":40,\"total_tokens\":43}}\n\n"
	s, tok = a15Server(t, a80Config(t, "", ""), func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hi","voice":"alloy","stream_format":"sse"}`)
	if rec := s.usage.Recent(1)[0]; rec.Error == "" {
		t.Fatalf("speech with no audio recorded as complete: %+v", rec)
	}
}

// M1: an image edit's images and mask are media, JSON or form; the charge
// stays request_tokens per image.
func TestAudit81ImageEditMedia(t *testing.T) {
	edit := `{"model":"m","prompt":"edit","images":[{"image_url":"https://example.com/a.png"}],"mask":{"image_url":"https://example.com/m.png"}}`
	var req map[string]json.RawMessage
	json.Unmarshal([]byte(edit), &req)
	if m := measurePrompt("/images/edits", req); m.media != 2 || m.chars != 4 {
		t.Fatalf("%+v", m)
	}
	answer := func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"created":1,"data":[{"url":"https://cdn.example.com/a.png"}]}`)), nil
	}
	for _, c := range []struct {
		media string
		quota bool
		code  int
	}{
		{`,"media_tokens":0`, true, 400},
		{`,"media_tokens":0`, false, 200},
		{``, true, 200},
	} {
		for _, form := range []bool{false, true} {
			s, tok := a15Server(t, a80Config(t, "", `,"request_tokens":100`+c.media), answer)
			s.scraper = nil
			if c.quota {
				if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			var w *httptest.ResponseRecorder
			if form {
				w = a81Edit(t, s, tok)
			} else {
				w = a14Request(s, tok, "/v1/images/edits", edit)
			}
			if w.Code != c.code {
				t.Fatalf("%s quota=%v form=%v: %d %s", c.media, c.quota, form, w.Code, w.Body.String())
			}
			if c.code == 400 && !strings.Contains(w.Body.String(), "media_unmeasured") {
				t.Fatal(w.Body.String())
			}
			if w.Code == 200 {
				rec := s.usage.Recent(1)[0]
				if rec.MediaInputs != 2 {
					t.Fatalf("form=%v media_inputs %d", form, rec.MediaInputs)
				}
				if c.quota && rec.TotalTokens != 100 {
					t.Fatalf("form=%v charged %d, not request_tokens", form, rec.TotalTokens)
				}
			}
		}
	}
}

// M2: a data: URL is media however its scheme is written, and one that
// isn't base64 counts its text too.
func TestAudit81DataURLForms(t *testing.T) {
	part := func(u string) map[string]json.RawMessage {
		b, _ := json.Marshal(u)
		return map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":[{"type":"image_url","image_url":{"url":` + string(b) + `}}]}]`)}
	}
	for u, chars := range map[string]bool{
		"data:image/png;base64,aGk=": false, "DATA:image/png;base64,aGk=": false, " data:image/png;base64,aGk=": false,
		"Data:image/png;BASE64,aGk=": false, "data:text/plain,hi there": true,
	} {
		m := measurePrompt("/chat/completions", part(u))
		if m.media != 1 || (m.chars > len("user")+len("image_url")) != chars {
			t.Errorf("%q: %+v", u, m)
		}
		if !mediaLinkAllowed(u, "none") {
			t.Errorf("%q refused as a link", u)
		}
	}
	if mediaScheme("  HTTPS://x") != "https" || mediaScheme("data") != "" || mediaScheme("1http://x") != "" {
		t.Fatal("mediaScheme")
	}
	s, tok := a15Server(t, a80Config(t, "", `,"media_tokens":0`), a15OK)
	s.scraper = nil
	if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 100000; return nil }); err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"DATA:image/png;base64,aGk=", " data:image/png;base64,aGk=", "data:image/png,raw"} {
		b, _ := json.Marshal(u)
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":`+string(b)+`}}]}]}`)
		if w.Code != 400 || !strings.Contains(w.Body.String(), "media_unmeasured") {
			t.Errorf("%q: %d %s", u, w.Code, w.Body.String())
		}
	}
}

// a81Edit is a multipart image edit with an image and a mask file.
func a81Edit(t *testing.T, s *Server, tok string) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.WriteField("model", "m")
	mw.WriteField("prompt", "edit")
	for _, f := range []string{"image", "mask"} {
		fw, _ := mw.CreateFormFile(f, f+".png")
		fw.Write([]byte("\x89PNG\r\n\x1a\n"))
	}
	mw.Close()
	r := httptest.NewRequest("POST", "/v1/images/edits", &buf)
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}

// H1: media_url_hosts narrows the links clients may send to listed hosts
// and the names under them.
func TestAudit82MediaHostAllowlist(t *testing.T) {
	hosts := []string{"images.example.com"}
	for link, ok := range map[string]bool{
		"https://images.example.com/a.png":          true,
		"https://cdn.images.example.com/a.png":      true,
		"HTTPS://Images.Example.com./a.png":         true,
		"https://images.example.com.evil.net/a.png": false,
		"https://evil.net/a.png":                    false,
		"https://notimages.example.com/":            false,
		"ftp://images.example.com/a.png":            false,
		"data:image/png;base64,aGk=":                true,
	} {
		if got := mediaLinkAllowed(link, "public", hosts...); got != ok {
			t.Errorf("public %q: %v", link, got)
		}
	}
	// With "any", the list alone decides; with "none", nothing passes.
	if mediaLinkAllowed("http://10.0.0.5/a.png", "any", hosts...) || !mediaLinkAllowed("http://10.0.0.5/a.png", "any", "10.0.0.5") {
		t.Fatal("any + allowlist")
	}
	if mediaLinkAllowed("https://images.example.com/a.png", "none", hosts...) {
		t.Fatal("none + allowlist")
	}
	// public still refuses a private literal even when listed.
	if mediaLinkAllowed("http://10.0.0.5/a.png", "public", "10.0.0.5") {
		t.Fatal("public let a listed private address through")
	}
	for _, bad := range []string{`"http://x.com"`, `"x.com:80"`, `"*.x.com"`, `"X.com"`, `"x.com/a"`, `""`, `"x.com","x.com"`} {
		if _, err := parseConfig([]byte(`{"media_url_hosts":[` + bad + `],"models":[]}`)); err == nil || !strings.Contains(err.Error(), "media_url_hosts") {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if _, err := parseConfig([]byte(`{"media_url_hosts":["x.com","10.0.0.5","::1"],"models":[]}`)); err != nil && strings.Contains(err.Error(), "media_url_hosts") {
		t.Fatal(err)
	}
	// Through the handler.
	var calls atomic.Int64
	s, tok := a15Server(t, `{"media_url_hosts":["images.example.com"],"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a15OK(r)
	})
	s.scraper = nil
	req := func(u string) *httptest.ResponseRecorder {
		return a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"`+u+`"}}]}]}`)
	}
	if w := req("https://cdn.images.example.com/a.png"); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	w := req("https://evil.net/a.png")
	if w.Code != 400 || !strings.Contains(w.Body.String(), "media_url_not_allowed") || !strings.Contains(w.Body.String(), "media_url_hosts") {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if calls.Load() != 1 {
		t.Fatalf("%d upstream calls", calls.Load())
	}
	// The startup note: only when links pass without an allowlist.
	if mediaURLNote(&Config{}) == "" || mediaURLNote(&Config{MediaURLs: "any"}) == "" ||
		mediaURLNote(&Config{MediaURLs: "none"}) != "" || mediaURLNote(&Config{MediaURLHosts: hosts}) != "" {
		t.Fatal("mediaURLNote")
	}
}

// M2: response_format and the other representation fields are one each in
// a form, and a form's stream must be a boolean: refused before dispatch,
// the backend untouched.
func TestAudit82FormControlsUnique(t *testing.T) {
	var calls atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		// The audit's backend: it reads the last response_format.
		mr, err := r.MultipartReader()
		if err != nil {
			return nil, err
		}
		format := "json"
		for {
			p, err := mr.NextPart()
			if err != nil {
				break
			}
			if p.FormName() == "response_format" {
				v, _ := io.ReadAll(p)
				format = string(v)
			}
		}
		if format == "text" {
			return a14Response(r, "text/plain", strings.NewReader("hello")), nil
		}
		return a14Response(r, "application/json", strings.NewReader(`{"text":"hello"}`)), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	for _, fields := range [][][2]string{
		{{"response_format", "json"}, {"response_format", "text"}},
		{{"stream_format", "sse"}, {"stream_format", "audio"}},
		{{"timestamp_granularities", "word"}, {"timestamp_granularities", "segment"}},
	} {
		w := a82Transcribe(s, tok, fields...)
		if w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_form") {
			t.Fatalf("%v: %d %s", fields, w.Code, w.Body.String())
		}
	}
	for _, v := range []string{"maybe", "yes", "2"} {
		w := a82Transcribe(s, tok, [2]string{"stream", v})
		if w.Code != 400 || !strings.Contains(w.Body.String(), "`stream`") {
			t.Fatalf("stream=%s: %d %s", v, w.Code, w.Body.String())
		}
	}
	if calls.Load() != 0 || b.coolingAt(time.Now().UnixNano()) {
		t.Fatalf("%d upstream calls; cooling %v", calls.Load(), b.coolingAt(time.Now().UnixNano()))
	}
	// The list form stays repeatable; boolean spellings upstreams read pass.
	if w := a82Transcribe(s, tok, [2]string{"timestamp_granularities[]", "word"}, [2]string{"timestamp_granularities[]", "segment"}, [2]string{"stream", "False"}); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if w := a82Transcribe(s, tok, [2]string{"stream", "0"}, [2]string{"response_format", "text"}); w.Code != 200 || w.Body.String() != "hello" {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

// M3: a text transcription answered with a file (an image, audio, binary
// octet-stream) is a 502, not a charged success; text answers pass,
// labeled or not.
func TestAudit82TextTranscriptFamily(t *testing.T) {
	var ctype, body atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "", strings.NewReader(body.Load().(string)))
		if c := ctype.Load().(string); c != "" {
			resp.Header.Set("Content-Type", c)
		} else {
			resp.Header.Del("Content-Type")
		}
		return resp, nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	binary := "\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\xff\xfe"
	for _, c := range []struct {
		ctype, body string
		code        int
	}{
		{"image/png", binary, 502},
		{"audio/mpeg", "ID3\x04\x00\x00\x00", 502},
		{"application/octet-stream", binary, 502},
		{"video/mp4", "plain words", 502},
		{"", binary, 502},
		{"text/plain; charset=utf-8", "hello there", 200},
		{"text/vtt", "WEBVTT\n\n00:00.000 --> 00:01.000\nhi", 200},
		{"application/octet-stream", "héllo, plain UTF-8", 200},
		{"", "unlabeled text", 200},
	} {
		ctype.Store(c.ctype)
		body.Store(c.body)
		b.cooldownUntil.Store(0)
		w := a82Transcribe(s, tok, [2]string{"response_format", "text"})
		if w.Code != c.code {
			t.Fatalf("%q: %d %s", c.ctype, w.Code, w.Body.String())
		}
		rec := s.usage.Recent(1)[0]
		if c.code == 502 && (rec.Error == "" || !strings.Contains(w.Body.String(), "upstream_invalid_response")) {
			t.Fatalf("%q: recorded %q, %s", c.ctype, rec.Error, w.Body.String())
		}
		if c.code == 200 && (w.Body.String() != c.body || rec.Error != "") {
			t.Fatalf("%q: relayed %q, error %q", c.ctype, w.Body.String(), rec.Error)
		}
	}
	for b, ok := range map[string]bool{"": true, "abc": true, "é漢": true, "\xe6\xbc": true, "a\x00b": false, "\xff\xfe": false, "ab\xe6\xbcc": false} {
		if looksLikeText([]byte(b)) != ok {
			t.Errorf("looksLikeText(%q) != %v", b, ok)
		}
	}
}

// a82Transcribe sends a transcription form with the given text fields.
func a82Transcribe(s *Server, tok string, fields ...[2]string) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.WriteField("model", "m")
	for _, f := range fields {
		mw.WriteField(f[0], f[1])
	}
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

// M2: a known Responses event's payload, when present, has its type.
func TestAudit85ResponsesPayloads(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	done := `data: {"type":"response.completed","response":{"id":"r","object":"response","status":"completed","output":[]}}` + "\n\n"
	for ev, bad := range map[string]bool{
		`{"type":"response.output_item.added","output_index":0,"item":42}`:                 true,
		`{"type":"response.output_item.added","output_index":0,"item":null}`:               true,
		`{"type":"response.content_part.added","item_id":"i","part":42}`:                   true,
		`{"type":"response.output_text.done","item_id":"i","text":42}`:                     true,
		`{"type":"response.function_call_arguments.done","item_id":"i","arguments":{}}`:    true,
		`{"type":"response.refusal.done","item_id":"i","refusal":["no"]}`:                  true,
		`{"type":"response.output_text.done","item_id":{},"text":"hi"}`:                    true,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"message"}}`: false,
		// (principal audit M1) with their placement.
		`{"type":"response.content_part.added","item_id":"i","output_index":0,"content_index":0,"part":{"type":"output_text"}}`: false,
		`{"type":"response.output_text.done","item_id":"i","output_index":0,"content_index":0,"text":"hi"}`:                     false,
		`{"type":"response.function_call_arguments.done","item_id":"i","output_index":0,"arguments":"{}"}`:                      false,
		// (principal audit M1) the payload is required.
		`{"type":"response.output_item.done","output_index":0}`: true,
	} {
		got, _ := a83Stream(t, "/v1/responses", req, "data: "+ev+"\n\n"+done)
		if strings.Contains(got, "upstream_invalid_event") != bad {
			t.Errorf("%s: %s", ev, got)
		}
	}
}

// M3: fewer rerank results than asked are relayed but partial.
func TestAudit86ShortRerank(t *testing.T) {
	result := func(i int) string { return `{"index":` + strconv.Itoa(i) + `,"relevance_score":0.5}` }
	for _, c := range []struct {
		name, req, answer, partial string
	}{
		{"one of three", `{"model":"m","query":"q","documents":["a","b","c"],"top_n":3}`, `{"results":[` + result(1) + `]}`, "results 1/3"},
		{"one of three, no top_n", `{"model":"m","query":"q","documents":["a","b","c"]}`, `[` + result(1) + `]`, "results 1/3"},
		{"top one", `{"model":"m","query":"q","documents":["a","b","c"],"top_n":1}`, `{"results":[` + result(2) + `]}`, ""},
		{"all", `{"model":"m","query":"q","documents":["a","b"]}`, `{"results":[` + result(0) + `,` + result(1) + `]}`, ""},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.answer)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/rerank", c.req)
		if w.Code != 200 || w.Header().Get("X-LLModelRouter-Partial") != c.partial {
			t.Fatalf("%s: %d %q %s", c.name, w.Code, w.Header().Get("X-LLModelRouter-Partial"), w.Body.String())
		}
		rec := s.usage.Recent(1)[0]
		if (rec.Fail == failPartial) != (c.partial != "") {
			t.Fatalf("%s: fail %q", c.name, rec.Fail)
		}
	}
}

// M5: a route's defaults and overrides are held to media_urls and
// media_url_hosts when the config loads.
func TestAudit86TemplateMedia(t *testing.T) {
	model := func(kind, link string) string {
		return `"models":[{"name":"m","` + kind + `":{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"` + link + `"}}]}]},"backends":[{"url":"http://gpu/v1"}]}]`
	}
	for _, c := range []struct {
		name, raw string
		ok        bool
	}{
		{"none, a link in defaults", `{"media_urls":"none",` + model("defaults", "https://example.com/a.png") + `}`, false},
		{"none, a link in overrides", `{"media_urls":"none",` + model("overrides", "https://example.com/a.png") + `}`, false},
		{"public, loopback", `{` + model("defaults", "http://127.0.0.1:9876/private") + `}`, false},
		{"hosts, another host", `{"media_url_hosts":["cdn.example.com"],` + model("defaults", "https://example.com/a.png") + `}`, false},
		{"none, inline data", `{"media_urls":"none",` + model("defaults", "data:image/png;base64,AAAA") + `}`, true},
		{"public, a public link", `{` + model("defaults", "https://example.com/a.png") + `}`, true},
		{"hosts, a listed host", `{"media_url_hosts":["example.com"],` + model("overrides", "https://example.com/a.png") + `}`, true},
	} {
		_, err := parseConfig([]byte(c.raw))
		if (err == nil) != c.ok {
			t.Fatalf("%s: %v", c.name, err)
		}
		if err != nil && !strings.Contains(err.Error(), "media") {
			t.Fatalf("%s: %v", c.name, err)
		}
	}
}

// M2: a Responses function or custom tool call has its name and call_id, in
// a buffered answer, the stream's final output and a finished item.
func TestAudit87ResponsesCallID(t *testing.T) {
	response := func(item string) string {
		return `{"id":"r","object":"response","status":"completed","output":[` + item + `]}`
	}
	for item, code := range map[string]int{
		`{"type":"function_call","name":"f","arguments":"{}"}`:                502,
		`{"type":"function_call","call_id":"","name":"f","arguments":"{}"}`:   502,
		`{"type":"function_call","call_id":"c1","name":"","arguments":"{}"}`:  502,
		`{"type":"function_call","call_id":7,"name":"f","arguments":"{}"}`:    502,
		`{"type":"custom_tool_call","name":"f","input":"x"}`:                  502,
		`{"type":"custom_tool_call","call_id":"c1","name":"f"}`:               502,
		`{"type":"function_call","call_id":"c1","name":"f","arguments":"{}"}`: 200,
		`{"type":"custom_tool_call","call_id":"c1","name":"f","input":"x"}`:   200,
		`{"type":"reasoning","summary":[]}`:                                   200,
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(response(item))), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != code {
			t.Errorf("%s: %d, want %d: %s", item, w.Code, code, w.Body.String())
		}
	}
	req := `{"model":"m","stream":true,"input":"hi"}`
	completed := func(item string) string {
		return `data: {"type":"response.completed","response":` + response(item) + `}` + "\n\n"
	}
	ok := `{"type":"function_call","call_id":"c1","name":"f","arguments":"{}"}`
	noID := `{"type":"function_call","name":"f","arguments":"{}"}`
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"final output without call_id", completed(noID), true},
		{"finished item without call_id", `data: {"type":"response.output_item.done","output_index":0,"item":` + noID + `}` + "\n\n" + completed(ok), true},
		{"added item without call_id", `data: {"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","name":"f","arguments":""}}` + "\n\n" + completed(ok), false},
		{"whole", `data: {"type":"response.output_item.done","output_index":0,"item":` + ok + `}` + "\n\n" + completed(ok), false},
	} {
		got, _ := a83Stream(t, "/v1/responses", req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
	}
}

// M1: a known Responses event carries its payload, and a finished message
// its content (an empty list is one; only an in-progress message may lack it).
func TestAudit88ResponsesPayloads(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	response := func(item string) string {
		return `{"id":"r","object":"response","status":"completed","output":[` + item + `]}`
	}
	completed := func(item string) string {
		return `data: {"type":"response.completed","response":` + response(item) + `}` + "\n\n"
	}
	ev := func(body string) string { return "data: " + body + "\n\n" }
	msg := `{"type":"message","id":"msg","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hi","annotations":[]}]}`
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"output_item.done without item", ev(`{"type":"response.output_item.done","output_index":0}`) + completed(msg), true},
		{"output_text.done without text", ev(`{"type":"response.output_text.done","item_id":"msg","output_index":0,"content_index":0}`) + completed(msg), true},
		{"arguments.done without arguments", ev(`{"type":"response.function_call_arguments.done","item_id":"fc","output_index":0}`) + completed(msg), true},
		{"final message without content", completed(`{"type":"message","id":"msg","role":"assistant","status":"completed"}`), true},
		{"finished item without content", ev(`{"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg","role":"assistant","status":"completed"}}`) + completed(msg), true},
		{"added message without content", ev(`{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg","role":"assistant","status":"in_progress"}}`) + completed(msg), false},
		{"empty content", completed(`{"type":"message","id":"msg","role":"assistant","status":"completed","content":[]}`), false},
		{"whole", ev(`{"type":"response.output_item.done","output_index":0,"item":`+msg+`}`) + completed(msg), false},
	} {
		got, b := a83Stream(t, "/v1/responses", req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
		if c.bad && !b.coolingAt(time.Now().UnixNano()) {
			t.Fatalf("%s: the backend didn't cool", c.name)
		}
	}
	for item, code := range map[string]int{
		`{"type":"message","id":"msg","role":"assistant","status":"completed"}`:              502,
		`{"type":"message","id":"msg","role":"assistant"}`:                                   502,
		`{"type":"message","id":"msg","role":"assistant","status":"completed","content":[]}`: 200,
		`{"type":"message","id":"msg","role":"assistant","status":"in_progress"}`:            502, // a final one needs its content too
		msg: 200,
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(response(item))), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != code {
			t.Errorf("%s: %d, want %d: %s", item, w.Code, code, w.Body.String())
		}
	}
}

// H1: a batch over max_batch_inputs (default 2048, a model's own, 0: none)
// is refused before anything is sent.
func TestAudit90BatchLimit(t *testing.T) {
	for _, c := range []struct {
		name, cfg, path, body string
		refused               bool
	}{
		{"embeddings over the default", ``, "/v1/embeddings", `{"model":"m","input":` + a90List(2049) + `}`, true},
		{"embeddings at the default", ``, "/v1/embeddings", `{"model":"m","input":` + a90List(2048) + `}`, false},
		{"moderations over the default", ``, "/v1/moderations", `{"model":"m","input":` + a90List(2049) + `}`, true},
		{"rerank over the model's", `"max_batch_inputs":10,`, "/v1/rerank", `{"model":"m","query":"q","documents":` + a90List(11) + `}`, true},
		{"rerank at the model's", `"max_batch_inputs":10,`, "/v1/rerank", `{"model":"m","query":"q","documents":` + a90List(10) + `}`, false},
		{"score pairs over", `"max_batch_inputs":10,`, "/v1/score", `{"model":"m","text_1":"q","text_2":` + a90List(11) + `}`, true},
		{"score lists that don't pair", `"max_batch_inputs":10,`, "/v1/score", `{"model":"m","text_1":` + a90List(3) + `,"text_2":` + a90List(11) + `}`, true},
		{"no limit", `"max_batch_inputs":0,`, "/v1/embeddings", `{"model":"m","input":` + a90List(3000) + `}`, false},
	} {
		var calls atomic.Int64
		s, tok := a15Server(t, `{"max_body_mb":64,"models":[{"name":"m",`+c.cfg+`"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"no","type":"invalid_request_error"}}`)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, c.path, c.body)
		refused := w.Code == 400 && strings.Contains(w.Body.String(), "too_many_inputs")
		if refused != c.refused || refused && calls.Load() != 0 || !refused && calls.Load() == 0 {
			t.Fatalf("%s: %d %s (%d calls)", c.name, w.Code, w.Body.String(), calls.Load())
		}
	}
	// The top-level setting applies to every model without its own.
	s, tok := a15Server(t, `{"max_batch_inputs":5,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":`+a90List(6)+`}`); w.Code != 400 {
		t.Fatalf("top-level limit: %d %s", w.Code, w.Body.String())
	}
	// A list past the counters' bound counts as more, never as none.
	if n := embeddingInputs(json.RawMessage(a90List(1<<20 + 5))); n <= maxBatchInputsLimit {
		t.Fatalf("a huge list counted %d", n)
	}
	for _, bad := range []string{`{"max_batch_inputs":-1,"models":[]}`, `{"max_batch_inputs":1000001,"models":[]}`, `{"models":[{"name":"m","max_batch_inputs":-1,"backends":[{"url":"http://gpu/v1"}]}]}`} {
		if _, err := parseConfig([]byte(bad)); err == nil || !strings.Contains(err.Error(), "max_batch_inputs") {
			t.Fatalf("%s: %v", bad, err)
		}
	}
}

// H2: measuring a list's largest item reads it in place: allocations stay
// far under the list's size, and the measure is what it was.
func TestAudit90LargestItemInPlace(t *testing.T) {
	list := json.RawMessage(a90List(100000))
	if n := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			largestItem(list, "documents")
		}
	}).AllocedBytesPerOp(); n > int64(len(list))/10 {
		t.Fatalf("%d bytes allocated for a %d-byte list", n, len(list))
	}
	// The old way, for comparison: decode, re-encode, measure.
	old := func(raw json.RawMessage, key string) promptMeasure {
		var parts []string
		if n, first, _ := rawjson.ArrayLen(raw, 1<<16); n < 2 || first != '"' || json.Unmarshal(raw, &parts) != nil {
			sc := scanPrompt(raw, key)
			return promptMeasure{sc.chars, sc.tokens, sc.media}
		}
		var largest promptMeasure
		for _, p := range parts {
			b, _ := json.Marshal(p)
			sc := scanPrompt(b, key)
			largest.chars, largest.tokens, largest.media = max(largest.chars, sc.chars), max(largest.tokens, sc.tokens), max(largest.media, sc.media)
		}
		return largest
	}
	for _, raw := range []string{
		`["a","bbbb","cc"]`, `["été","x\ny","<&>"]`, `["data:image/png;base64,AAAA","hello"]`,
		`"one"`, `[1,2,3]`, `[["a"],"b"]`, `["only"]`, `[]`,
	} {
		for _, key := range []string{"documents", "query", "text_1"} {
			if got, want := largestItem(json.RawMessage(raw), key), old(json.RawMessage(raw), key); got != want {
				t.Errorf("%s (%s): %+v, was %+v", raw, key, got, want)
			}
		}
	}
	req := map[string]json.RawMessage{"model": json.RawMessage(`"m"`), "input": json.RawMessage(`["a","ééé","bb"]`)}
	if got := largestMeasure("/embeddings", req); got.chars != len("ééé") {
		t.Fatalf("embeddings largest: %+v", got)
	}
}

// a90List is a JSON list of n strings.
func a90List(n int) string {
	return "[" + strings.TrimSuffix(strings.Repeat(`"x",`, n), ",") + "]"
}

// M2: a batch an operator allows past 2048 inputs is sized per input.
func TestAudit95LargeBatchPerInput(t *testing.T) {
	const n = 2049
	var sent atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","max_batch_inputs":3000,"max_prompt_tokens":10,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		var b strings.Builder
		b.WriteString(`{"object":"list","data":[`)
		for i := range n {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, `{"object":"embedding","index":%d,"embedding":[0.5,0.25]}`, i)
		}
		b.WriteString(`],"usage":{"prompt_tokens":2049,"total_tokens":2049}}`)
		return a14Response(r, "application/json", strings.NewReader(b.String())), nil
	})
	s.scraper = nil
	inputs := make([]string, n)
	for i := range inputs {
		inputs[i] = "x"
	}
	body, _ := json.Marshal(map[string]any{"model": "m", "input": inputs})
	if w := a14Request(s, tok, "/v1/embeddings", string(body)); w.Code != 200 || sent.Load() != 1 {
		t.Fatalf("%d one-character inputs: %d %s", n, w.Code, w.Body.String()[:min(w.Body.Len(), 300)])
	}
	// One input over the window is still refused.
	inputs[7] = strings.Repeat("word ", 200)
	body, _ = json.Marshal(map[string]any{"model": "m", "input": inputs})
	if w := a14Request(s, tok, "/v1/embeddings", string(body)); w.Code != 400 {
		t.Fatalf("an input over the window: %d", w.Code)
	}
}

// M4: a backend with a tokenizer has the prompt counted by its engine, and
// the count decides the context check and the quota hold instead of the
// estimate: a short prompt the engine counts as too long is refused, a long
// one it counts as short passes, and a failed count falls back to the
// estimate. Media isn't counted.
func TestAudit96TokenizerCounts(t *testing.T) {
	long := strings.Repeat("token ", 2000) // 12,000 characters: ~3,000 tokens estimated
	for _, c := range []struct {
		name, tokenizer, prompt string
		answer                  string // the tokenizer's answer ("" fails with a 500)
		code                    int
		counted                 bool
	}{
		{"vllm counts a short prompt long", "vllm", "hi", `{"count":9000,"max_model_len":8192,"tokens":[]}`, 400, true},
		{"vllm counts a long prompt short", "vllm", long, `{"count":120,"tokens":[]}`, 200, true},
		{"llamacpp counts tokens", "llamacpp", long, `{"tokens":[1,2,3,4,5]}`, 200, true},
		{"llamacpp counts a short prompt long", "llamacpp", "hi", `{"tokens":[` + strings.TrimSuffix(strings.Repeat("7,", 1100), ",") + `]}`, 400, true},
		{"failed count estimates", "vllm", "hi", "", 200, true},
		{"failed count estimates a long prompt", "vllm", long, "", 400, true},
		{"no tokenizer estimates", "", long, `{"count":1}`, 400, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var calls atomic.Int64
			var templ atomic.Bool
			cfg := `{"models":[{"name":"m","max_prompt_tokens":1000,"backends":[{"url":"http://gpu/v1","model":"qwen","metrics":"off"` +
				map[bool]string{true: `,"tokenizer":"` + c.tokenizer + `"`}[c.tokenizer != ""] + `}]}]}`
			s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/apply-template":
					templ.Store(true)
					var in struct {
						Messages []map[string]any `json:"messages"`
					}
					json.NewDecoder(r.Body).Decode(&in)
					if len(in.Messages) != 1 {
						t.Errorf("apply-template got %+v", in)
					}
					return a14Response(r, "application/json", strings.NewReader(`{"prompt":"<|user|>templated"}`)), nil
				case "/tokenize":
					calls.Add(1)
					body, _ := io.ReadAll(r.Body)
					var in map[string]json.RawMessage
					json.Unmarshal(body, &in)
					switch c.tokenizer {
					case "vllm":
						if string(in["model"]) != `"qwen"` || in["messages"] == nil || string(in["add_generation_prompt"]) != "true" {
							t.Errorf("vllm tokenize got %s", body)
						}
					case "llamacpp":
						if string(in["content"]) != `"<|user|>templated"` {
							t.Errorf("llamacpp tokenize got %s", body)
						}
					}
					if c.answer == "" {
						resp := a14Response(r, "application/json", strings.NewReader(`{"error":"boom"}`))
						resp.StatusCode = 500
						return resp, nil
					}
					return a14Response(r, "application/json", strings.NewReader(c.answer)), nil
				}
				return a15OK(r)
			})
			s.scraper = nil
			body, _ := json.Marshal(map[string]any{"model": "m", "messages": []map[string]string{{"role": "user", "content": c.prompt}}})
			if w := a14Request(s, tok, "/v1/chat/completions", string(body)); w.Code != c.code {
				t.Fatalf("%d, want %d: %s", w.Code, c.code, w.Body.String())
			}
			if got := calls.Load() > 0; got != c.counted {
				t.Fatalf("tokenizer called: %v, want %v", got, c.counted)
			}
			if calls.Load() > 1 {
				t.Fatalf("counted %d times for one request", calls.Load())
			}
			if c.tokenizer == "llamacpp" && !templ.Load() {
				t.Fatal("llama.cpp's template wasn't applied before counting")
			}
		})
	}
	// The count decides the quota hold too: a key with 1,000 tokens a day
	// can't send what the engine counts as 2,000.
	s, tok := a15Server(t, `{"models":[{"name":"m","max_output_tokens":10,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			return a14Response(r, "application/json", strings.NewReader(`{"count":2000}`)), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	if _, err := s.keys.Update(s.keys.List()[0].ID, func(k *Key) error { k.DailyTokens = 1000; return nil }); err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 || !strings.Contains(w.Body.String(), "quota_too_small") {
		t.Fatalf("quota: %d %s", w.Code, w.Body.String())
	}
	// Media isn't counted by the engine: the allowance applies.
	var counted atomic.Int64
	s, tok = a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			counted.Add(1)
		}
		return a15OK(r)
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"what"},{"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}}]}]}`)
	if counted.Load() != 0 {
		t.Fatal("a prompt with media was sent to the tokenizer")
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","tokenizer":"tiktoken"}]}]}`)); err == nil {
		t.Fatal("an unknown tokenizer loaded")
	}
}

// M2: vLLM's count gets the request's template controls; llama.cpp's
// template endpoint can't take them, so such a request is estimated.
func TestAudit97TokenizeTemplateFidelity(t *testing.T) {
	var got map[string]json.RawMessage
	var calls atomic.Int64
	tr := func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/tokenize", "/apply-template":
			calls.Add(1)
			body, _ := io.ReadAll(r.Body)
			json.Unmarshal(body, &got)
			return a14Response(r, "application/json", strings.NewReader(`{"count":3,"prompt":"x","tokens":[1]}`)), nil
		}
		return a15OK(r)
	}
	req := `{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"Sure"}],"tools":[{"type":"function","function":{"name":"f"}}],"chat_template":"{{x}}","chat_template_kwargs":{"enable_thinking":false},"continue_final_message":true,"add_generation_prompt":false,"add_special_tokens":true}`
	// A client's chat_template reaches a backend only through
	// its engine_fields (else it's removed from both the request and the
	// count: audit110): allowed here, so the count's fidelity is what's tested.
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm","engine_fields":["chat_template"]}]}]}`, tr)
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", req)
	for k, want := range map[string]string{"chat_template": `"{{x}}"`, "continue_final_message": "true", "add_generation_prompt": "false", "add_special_tokens": "true", "chat_template_kwargs": `{"enable_thinking":false}`} {
		if string(got[k]) != want {
			t.Errorf("vllm %s: %s, want %s", k, got[k], want)
		}
	}
	if got["tools"] == nil {
		t.Error("vllm: tools not sent")
	}
	calls.Store(0)
	s, tok = a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"llamacpp"}]}]}`, tr)
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", req)
	if calls.Load() != 0 || s.usage.Recent(1)[0].Tokenized != 0 {
		t.Fatalf("llama.cpp counted a request with template controls (%d calls)", calls.Load())
	}
}

// H3: llama.cpp's audio and video sources (url, and data given as a link
// or a path) are held to media_urls and counted as media; base64 data
// stays inline.
func TestAudit97NativeMediaSources(t *testing.T) {
	part := func(kind, field, v string) string {
		return fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"listen"},{"type":%q,%q:{%q:%q,"format":"wav"}}]}]}`, kind, kind, field, v)
	}
	for _, policy := range []string{"none", "public"} {
		var sent atomic.Int64
		s, tok := a15Server(t, `{"media_urls":"`+policy+`","models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			return a15OK(r)
		})
		s.scraper = nil
		for _, kind := range []string{"input_audio", "input_video"} {
			for _, c := range []struct{ field, v string }{
				{"url", "http://169.254.169.254/latest/meta-data/"},
				{"data", "http://169.254.169.254/latest/meta-data/"},
				{"data", "file:///etc/passwd"},
				{"data", "/etc/passwd"},
				{"data", "../secrets/clip.wav"},
			} {
				if w := a14Request(s, tok, "/v1/chat/completions", part(kind, c.field, c.v)); w.Code != 400 {
					t.Errorf("%s: %s.%s %q: %d", policy, kind, c.field, c.v, w.Code)
				}
			}
		}
		if sent.Load() != 0 {
			t.Fatalf("%s: %d requests reached the backend", policy, sent.Load())
		}
		if w := a14Request(s, tok, "/v1/chat/completions", part("input_audio", "data", "UklGRiQAAABXQVZFZm10IBAAAAABAAEAQB8AAIA+AAACABAAZGF0YQAAAAA"+strings.Repeat("AAAA", 64))); w.Code != 200 {
			t.Fatalf("%s: inline audio: %d %s", policy, w.Code, w.Body.String())
		}
		if r := s.usage.Recent(1)[0]; r.MediaInputs != 1 {
			t.Fatalf("%s: inline audio counted %d media", policy, r.MediaInputs)
		}
	}
	// Allowed (media_urls any), a link source is counted as media.
	s, tok := a15Server(t, `{"media_urls":"any","models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", part("input_video", "data", "https://media.example.com/clip.mp4")); w.Code != 200 || s.usage.Recent(1)[0].MediaInputs != 1 {
		t.Fatalf("link source: %d, %d media", w.Code, s.usage.Recent(1)[0].MediaInputs)
	}
}

// H2: every element of an embeddings list is an input (llama.cpp's
// multimodal objects included), so max_batch_inputs, the slots taken and
// the answer's count all see them; only a list of token IDs is one input.
func TestAudit98EmbeddingObjectInputs(t *testing.T) {
	obj := `{"content":[{"type":"text","text":"a"}]}`
	for in, want := range map[string]int{
		`"a"`: 1, `["a","b"]`: 2, `[[1,2],[3]]`: 2, `[1,2,3]`: 1, `[-1,2]`: 1,
		`[` + obj + `,` + obj + `]`: 2, `[1,"a"]`: 2, `[1,[2]]`: 2, obj: 1, `[]`: 0, `null`: 0, `[true,false]`: 2,
	} {
		if got := embeddingInputs(json.RawMessage(in)); got != want {
			t.Errorf("embeddingInputs(%s) = %d, want %d", in, got, want)
		}
	}
	var sent atomic.Int64
	answer := `{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]}],"usage":{"prompt_tokens":2,"total_tokens":2}}`
	s, tok := a15Server(t, `{"models":[{"name":"e","max_batch_inputs":1,"backends":[{"url":"http://gpu/v1","metrics":"off"}]},{"name":"f","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	s.scraper = nil
	two := `[` + obj + `,` + obj + `]`
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"e","input":`+two+`}`); w.Code != 400 || sent.Load() != 0 {
		t.Fatalf("two object inputs over max_batch_inputs 1: %d, %d sent", w.Code, sent.Load())
	}
	// One embedding answered for two inputs isn't a whole answer.
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"f","input":`+two+`}`); w.Code == 200 {
		t.Fatalf("one embedding for two object inputs passed: %s", w.Body.String())
	}
}

// M1: inline base64 audio may start with '/' (an MP3 frame encodes as
// "//uQ"): longer than any path, it is inline under every policy and
// counted as media. A path, however padded, is still refused.
func TestAudit98SlashBase64Audio(t *testing.T) {
	frame := append([]byte{0xff, 0xfb, 0x90, 0x64}, make([]byte, 4000)...)
	mp3 := base64.StdEncoding.EncodeToString(frame)
	// (an earlier build dropped the length rule, maxPathLen: any well-formed base64
	// is inline, a long clip as a short one; audit99 has the short case.)
	if !strings.HasPrefix(mp3, "//uQ") || len(mp3) <= 4096 {
		t.Fatalf("fixture %q... (%d)", mp3[:8], len(mp3))
	}
	part := func(v string) string {
		return fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"listen"},{"type":"input_audio","input_audio":{"data":%q,"format":"mp3"}}]}]}`, v)
	}
	for _, policy := range []string{"none", "public"} {
		var sent atomic.Int64
		s, tok := a15Server(t, `{"media_urls":"`+policy+`","models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			return a15OK(r)
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", part(mp3)); w.Code != 200 || s.usage.Recent(1)[0].MediaInputs != 1 {
			t.Fatalf("%s: inline mp3: %d %s", policy, w.Code, w.Body.String())
		}
		sent.Store(0)
		for _, v := range []string{
			"/uQZAAAAAAA",                                         // short: could be a path
			strings.Repeat("/", 4000) + "etc/passwd",              // a path padded, but not past PATH_MAX
			strings.Repeat("/", 5000) + "etc/ssl/private/key.pem", // past it, but not base64
			"/etc/passwd",
			"file:///etc/passwd",
		} {
			if w := a14Request(s, tok, "/v1/chat/completions", part(v)); w.Code != 400 {
				t.Errorf("%s: %.20q... (%d): %d", policy, v, len(v), w.Code)
			}
		}
		if sent.Load() != 0 {
			t.Fatalf("%s: %d refused sources reached the backend", policy, sent.Load())
		}
	}
	for s, want := range map[string]bool{"QUJD": true, "QQ==": true, "QQ=A": false, "QUJ": false, "Q UJ\nD": true, "a.bc": false, "": false} {
		if wellFormedBase64(s) != want {
			t.Errorf("wellFormedBase64(%q) = %v", s, !want)
		}
	}
}

// M2: the count follows generation's preprocessing: vLLM's completions
// count gets add_special_tokens, truncate_prompt_tokens caps the count (and
// -1, a length the router doesn't know, is estimated), and llama.cpp
// counts with special tokens.
func TestAudit98TokenizePreprocessing(t *testing.T) {
	var got atomic.Value
	var calls atomic.Int64
	tr := func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			calls.Add(1)
			b, _ := io.ReadAll(r.Body)
			got.Store(string(b))
			return a14Response(r, "application/json", strings.NewReader(`{"count":5000,"tokens":[1,2]}`)), nil
		}
		return a15OK(r)
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":1000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, tr)
	s.scraper = nil
	a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":"hi","add_special_tokens":false}`)
	if b, _ := got.Load().(string); !strings.Contains(b, `"add_special_tokens":false`) {
		t.Fatalf("vllm completions count: %s", b)
	}
	if w := a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":"hi","truncate_prompt_tokens":100}`); w.Code == 400 {
		t.Fatalf("truncated to 100, counted 5000: %d %s", w.Code, w.Body.String())
	}
	calls.Store(0)
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"truncate_prompt_tokens":-1}`)
	if calls.Load() != 0 {
		t.Fatal("truncate_prompt_tokens -1 was counted")
	}
	s, tok = a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":1000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"llamacpp"}]}]}`, tr)
	s.scraper = nil
	a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":"hi"}`)
	if b, _ := got.Load().(string); !strings.Contains(b, `"add_special":true`) {
		t.Fatalf("llama.cpp count: %s", b)
	}
}

// L1: a reload drops the tokenizer gates of servers nothing counts on any
// more, except one still in use.
func TestAudit98TokenizeGatesRetired(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off","tokenizer":"vllm"}]}]}`, a15OK)
	s.scraper = nil
	s.tokenizeGate(originOf("http://a/v1"))
	s.tokenizeGate(originOf("http://gone/v1"))
	busy := s.tokenizeGate(originOf("http://busy/v1"))
	busy <- struct{}{}
	s.retireTokenizeGates(s.router.Load())
	gates := map[string]bool{}
	s.tokenizeGates.Range(func(k, _ any) bool { gates[k.(string)] = true; return true })
	if !gates[originOf("http://a/v1")] || gates[originOf("http://gone/v1")] || !gates[originOf("http://busy/v1")] {
		t.Fatalf("gates after retiring: %v", gates)
	}
	<-busy
	s.retireTokenizeGates(s.router.Load())
	if _, ok := s.tokenizeGates.Load(originOf("http://busy/v1")); ok {
		t.Fatal("a gate freed since wasn't retired")
	}
}

// M1: an embeddings list of objects is sized per input against the
// prompt limit, as a list of strings is.
func TestAudit99ObjectBatchSizedPerInput(t *testing.T) {
	var sent atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"e","max_prompt_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]},{"object":"embedding","index":1,"embedding":[0.2]}],"usage":{"prompt_tokens":150,"total_tokens":150}}`)), nil
	})
	s.scraper = nil
	obj := `{"content":[{"type":"text","text":"` + strings.Repeat("word ", 60) + `"}]}` // ~75 tokens each
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"e","input":[`+obj+`,`+obj+`]}`); w.Code != 200 || sent.Load() != 1 {
		t.Fatalf("two object inputs that each fit: %d (%d sent) %s", w.Code, sent.Load(), w.Body.String())
	}
	big := `{"content":[{"type":"text","text":"` + strings.Repeat("word ", 200) + `"}]}`
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"e","input":[`+obj+`,`+big+`]}`); w.Code != 400 {
		t.Fatalf("an object input over the limit: %d", w.Code)
	}
}

// M4: a tokenizer request is reserved before it is serialized (one over the
// budget allocates nothing of it), and the answer's buffer is reserved by
// its capacity.
func TestAudit99TokenizeReservedFirst(t *testing.T) {
	var sent atomic.Int64
	big := map[string]json.RawMessage{"prompt": json.RawMessage(`"` + strings.Repeat("x", 8<<20) + `"`)}
	answer := `{"count":3,"tokens":[` + strings.TrimSuffix(strings.Repeat("7,", 700000), ",") + `]}`
	client := &http.Client{Transport: a14Transport(func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})}
	b := &binding{Backend: &Backend{URL: "http://gpu/v1"}, tokenizer: "vllm"}
	var adm admission
	may := func() error { return nil }
	h := &hold{adm: &adm, limit: 1 << 20}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := countPrompt(context.Background(), client, h, b, may, "m", "/completions", big)
	runtime.ReadMemStats(&after)
	h.release()
	if err == nil || sent.Load() != 0 {
		t.Fatalf("a count over the budget: %v, %d sent", err, sent.Load())
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 4<<20 {
		t.Fatalf("a refused count allocated %d bytes", got)
	}
	h = &hold{adm: &adm, limit: 64 << 20}
	out, err := postJSON(context.Background(), client, h, b, may, "http://gpu/tokenize", map[string]any{"model": "m", "prompt": json.RawMessage(`"hi"`)})
	if err != nil {
		t.Fatal(err)
	}
	if int64(cap(out)) > h.n {
		t.Fatalf("an answer buffer of %d bytes, %d reserved", cap(out), h.n)
	}
	h.release()
	if adm.buffered.Load() != 0 {
		t.Fatalf("%d bytes left reserved", adm.buffered.Load())
	}
	for v, want := range map[string]int64{"ab": 4, `a"b`: 6, "a\x01": 9, "é": 8} {
		if got := stringBound(v); got < int64(len(rawjson.Plain(v))) || got != want {
			t.Errorf("stringBound(%q) = %d, want %d (encoded %d)", v, got, want, len(rawjson.Plain(v)))
		}
	}
}

// M5: short inline audio starting with '/' (five MP3 frames) is inline
// under every policy and counted as media; paths stay refused.
func TestAudit99ShortSlashBase64Audio(t *testing.T) {
	frame := append([]byte{0xff, 0xfb, 0x90, 0x64}, make([]byte, 413)...)
	var clip []byte
	for range 5 {
		clip = append(clip, frame...)
	}
	mp3 := base64.StdEncoding.EncodeToString(clip)
	if !strings.HasPrefix(mp3, "//uQ") || len(mp3) > 4096 {
		t.Fatalf("fixture %q... (%d)", mp3[:8], len(mp3))
	}
	part := func(v string) string {
		return fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"listen"},{"type":"input_audio","input_audio":{"data":%q,"format":"mp3"}}]}]}`, v)
	}
	for _, policy := range []string{"none", "public"} {
		var sent atomic.Int64
		s, tok := a15Server(t, `{"media_urls":"`+policy+`","models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			return a15OK(r)
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", part(mp3)); w.Code != 200 || s.usage.Recent(1)[0].MediaInputs != 1 {
			t.Fatalf("%s: short inline mp3: %d %s", policy, w.Code, w.Body.String())
		}
		sent.Store(0)
		for _, v := range []string{"/etc/passwd", "/tmp/clip.wav", "file:///etc/passwd", "./a", "/etc/shadow."} {
			if w := a14Request(s, tok, "/v1/chat/completions", part(v)); w.Code != 400 {
				t.Errorf("%s: %q: %d", policy, v, w.Code)
			}
		}
		if sent.Load() != 0 {
			t.Fatalf("%s: %d paths reached the backend", policy, sent.Load())
		}
	}
}

// L1: a count that never reached the tokenizer (its gate busy) is skipped,
// not a failed count.
func TestAudit99TokenizeSkippedNotFailed(t *testing.T) {
	old := tokenizeTimeout
	tokenizeTimeout = 100 * time.Millisecond
	t.Cleanup(func() { tokenizeTimeout = old })
	var counted atomic.Int64
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			counted.Add(1)
		}
		return a15OK(r)
	})
	s.scraper = nil
	gate := s.tokenizeGate(originOf("http://gpu/v1"))
	for range maxTokenizeAt {
		gate <- struct{}{}
	}
	if w := a14Request(s, tok, "/v1/chat/completions", a97Chat); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	r := s.usage.Recent(1)[0]
	if counted.Load() != 0 || r.Tokenized != 0 || r.TokenizeFailed || !r.TokenizeSkipped {
		t.Fatalf("%d counts sent; record tokenized %d failed %v skipped %v", counted.Load(), r.Tokenized, r.TokenizeFailed, r.TokenizeSkipped)
	}
	w := httptest.NewRecorder()
	s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
	if body := w.Body.String(); !strings.Contains(body, `llmodelrouter_tokenize_total{model="m",result="skipped"} 1`) || strings.Contains(body, `llmodelrouter_tokenize_total{model="m",result="failed"}`) {
		t.Fatalf("metrics: %d %q", w.Code, grepLines(body, "tokenize"))
	}
}

// M2: with a known context window, a request without an output cap needs
// room for at least one token: a prompt filling the window goes to a larger
// fallback, or is refused before anything is sent. A cap of 0 (scoring) still
// fits exactly.
func TestAudit100UncappedNeedsRoom(t *testing.T) {
	var small, big atomic.Int64
	s, tok := a15Server(t, `{"models":[
		{"name":"m","fallbacks":["b"],"backends":[{"url":"http://small/v1","metrics":"off","context_tokens":10}]},
		{"name":"b","backends":[{"url":"http://big/v1","metrics":"off","context_tokens":100}]},
		{"name":"solo","backends":[{"url":"http://small/v1","model":"m","check_model":false,"metrics":"off","context_tokens":10}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "big" {
			big.Add(1)
		} else {
			small.Add(1)
		}
		return a14Response(r, "application/json", strings.NewReader(`{"id":"c","object":"text_completion","choices":[{"index":0,"text":"a","finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":1,"total_tokens":11}}`)), nil
	})
	s.scraper = nil
	full := `[1,2,3,4,5,6,7,8,9,10]`
	if w := a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":`+full+`}`); w.Code != 200 || small.Load() != 0 || big.Load() != 1 {
		t.Fatalf("a full window, uncapped: %d (small %d, big %d) %s", w.Code, small.Load(), big.Load(), w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/completions", `{"model":"solo","prompt":`+full+`}`); w.Code != 400 || small.Load() != 0 || !strings.Contains(w.Body.String(), "context_length_exceeded") {
		t.Fatalf("a full window, uncapped, no fallback: %d (small %d) %s", w.Code, small.Load(), w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/completions", `{"model":"solo","prompt":`+full+`,"max_tokens":0,"echo":true,"logprobs":1}`); w.Code == 400 || small.Load() != 1 {
		t.Fatalf("scoring a full window (cap 0): %d (small %d) %s", w.Code, small.Load(), w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/completions", `{"model":"solo","prompt":[1,2,3,4,5,6,7,8,9]}`); w.Code != 200 || small.Load() != 2 {
		t.Fatalf("room for one token, uncapped: %d (small %d) %s", w.Code, small.Load(), w.Body.String())
	}
}

// The tokenizer count is made with what the backend is sent: a chat_template
// it isn't sent isn't in its /tokenize request either.
func TestAudit110TokenizeWithoutStrippedTemplate(t *testing.T) {
	var tokenize atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":100000,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			data, _ := io.ReadAll(r.Body)
			tokenize.Store(string(data))
			return a14Response(r, "application/json", strings.NewReader(`{"count":5,"max_model_len":4096,"tokens":[1,2,3,4,5]}`)), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", a97Chat[:len(a97Chat)-1]+`,"chat_template":"{{evil}}"}`)
	got, _ := tokenize.Load().(string)
	if got == "" {
		t.Fatal("no tokenize request was made")
	}
	if strings.Contains(got, "chat_template") {
		t.Fatalf("the tokenize request carried the stripped template: %s", got[:min(len(got), 200)])
	}
}

// M3: a multipart form is taken only where it's an upload (audio, image
// edits) or an extra endpoint; on a JSON endpoint it's 415, never sent past
// the JSON policy.
func TestAudit112FormOnlyWhereUpload(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"extra_endpoints":["/custom"],"models":[{"name":"m","max_output_tokens":8,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if strings.HasPrefix(r.URL.Path, "/v1/audio/") {
			return a14Response(r, "application/json", strings.NewReader(`{"text":"hello"}`)), nil
		}
		return a15OK(r)
	})
	s.scraper = nil
	for _, path := range []string{"/v1/chat/completions", "/v1/completions", "/v1/responses", "/v1/embeddings", "/v1/images/generations"} {
		ctype, body := a19Form(t, [2]string{"model", "m"}, [2]string{"n_predict", "-1"}, [2]string{"max_tokens", "200"}, [2]string{"messages", `[{"role":"user","content":"hi"}]`})
		before := calls.Load()
		if w := a19Post(s, tok, path, ctype, body); w.Code != http.StatusUnsupportedMediaType || !strings.Contains(w.Body.String(), "unsupported_media_type") || calls.Load() != before {
			t.Fatalf("%s as a form: %d (%d sent) %s", path, w.Code, calls.Load()-before, w.Body.String())
		}
	}
	for _, path := range []string{"/v1/audio/transcriptions", "/v1/custom"} {
		ctype, body := a19Form(t, [2]string{"model", "m"})
		before := calls.Load()
		if w := a19Post(s, tok, path, ctype, body); w.Code == http.StatusUnsupportedMediaType || calls.Load() == before {
			t.Fatalf("%s as a form: %d (%d sent) %s", path, w.Code, calls.Load()-before, w.Body.String())
		}
	}
}

// M3: under require_limits, which media links callers may send is stated.
func TestAudit119MediaPolicyRequired(t *testing.T) {
	base := `"require_limits":true,"max_generation_seconds":60,"max_request_seconds":90,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":2}]}]`
	if _, err := loadConfigData("", []byte(`{`+base+`}`)); err == nil || !strings.Contains(err.Error(), "set media_urls") {
		t.Fatalf("no media_urls: %v", err)
	}
	for _, p := range []string{"none", "public", "any"} {
		if _, err := loadConfigData("", []byte(`{"media_urls":"`+p+`",`+base+`}`)); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
	}
	if _, err := loadConfigData("", []byte(`{"require_limits":false,"models":[]}`)); err != nil {
		t.Fatalf("without require_limits: %v", err)
	}
	// What init writes loads under the production default.
	requireLimitsDefault = true
	defer func() { requireLimitsDefault = false }()
	if _, err := loadConfigData("", []byte(fmt.Sprintf(exampleConfig, "sk-admin-example-0123456789"))); err != nil {
		t.Fatalf("init's config: %v", err)
	}
}

// M1: Chat audio data must be base64, buffered and streamed; metadata-only
// deltas and a stream split mid-group are fine.
func TestAudit126ChatAudioBase64(t *testing.T) {
	const req = `{"model":"m","modalities":["text","audio"],"audio":{"voice":"alloy","format":"wav"},"messages":[{"role":"user","content":"hi"}]}`
	buffered := func(data string) string {
		return `{"id":"c","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":null,"audio":{"id":"a","data":"` + data + `","expires_at":1,"transcript":"hi"}},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`
	}
	for _, c := range []struct {
		name, data string
		ok         bool
	}{
		{"impossible", "!!!", false},
		{"valid", "UklGRg==", true},
		{"data after padding", "Ug==Ug==", false},
	} {
		s, tok := a15Server(t, a125Cfg, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(buffered(c.data))), nil
		})
		w := a14Request(s, tok, "/v1/chat/completions", req)
		rec := s.usage.Recent(1)[0]
		if (w.Code == 200 && rec.Error == "") != c.ok {
			t.Errorf("buffered %s: HTTP %d, recorded error %q", c.name, w.Code, rec.Error)
		}
		closeStores(s)
	}

	chunk := func(delta string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":` + delta + `}]}` + "\n\n"
	}
	const finish = `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	for _, c := range []struct {
		name, stream string
		ok           bool
	}{
		{"impossible", chunk(`{"audio":{"id":"a","data":"!!!"}}`) + finish, false},
		{"valid", chunk(`{"audio":{"id":"a","data":"UklGRg=="}}`) + finish, true},
		{"metadata, then data", chunk(`{"audio":{"id":"a","expires_at":1,"transcript":"hi"}}`) + chunk(`{"audio":{"data":"UklGRg=="}}`) + finish, true},
		{"each chunk padded", chunk(`{"audio":{"data":"UklG"}}`) + chunk(`{"audio":{"data":"Rg=="}}`) + finish, true},
		{"split mid-group", chunk(`{"audio":{"data":"Ukl"}}`) + chunk(`{"audio":{"data":"GRg=="}}`) + finish, true},
	} {
		s, tok := a15Server(t, a125Cfg, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.stream)), nil
		})
		w := a14Request(s, tok, "/v1/chat/completions", strings.Replace(req, `"model":"m",`, `"model":"m","stream":true,`, 1))
		rec := s.usage.Recent(1)[0]
		if (rec.Error == "") != c.ok {
			t.Errorf("streamed %s: recorded error %q: %s", c.name, rec.Error, w.Body)
		}
		if !c.ok && !strings.Contains(w.Body.String(), "error") {
			t.Errorf("streamed %s: no in-band error: %s", c.name, w.Body)
		}
		closeStores(s)
	}

	// Each delta alone (judged as part of the choice's audio:
	// "GRg==" after "Ukl", its context; see audit127).
	for s, want := range map[string]bool{
		"UklGRg==": true, "Ukl": true, "a+/9": true, "UklG\nRg==": true,
		"": false, "!!!": false, "=": false, "Ug===": false, "Ug==Ug": false, "Ukl-": false, "Ukl_": false,
	} {
		var tail b64Tail
		if got := tail.feed(s); got != want {
			t.Errorf("feed(%q) = %v, want %v", s, got, want)
		}
	}
	var tail b64Tail
	if !tail.feed("Ukl") || !tail.feed("GRg==") {
		t.Error(`"GRg==" after "Ukl" refused`)
	}
}

// M1: a streamed chat answer's audio must decode as each choice ends (its
// finish_reason, or [DONE]), not only look like base64 a delta at a time.
// Chunks padded each, a stream split anywhere and metadata-only deltas stay
// fine.
func TestAudit127ChatAudioWhole(t *testing.T) {
	const req = `{"model":"m","stream":true,"modalities":["text","audio"],"audio":{"voice":"alloy","format":"wav"},"messages":[{"role":"user","content":"hi"}]}`
	audio := func(index, data string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":` + index + `,"delta":{"audio":{"id":"a","data":"` + data + `"}}}]}` + "\n\n"
	}
	stop := func(index string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":` + index + `,"delta":{},"finish_reason":"stop"}]}` + "\n\n"
	}
	const done = "data: [DONE]\n\n"
	for _, c := range []struct {
		name, body, stream string
		ok                 bool
	}{
		{"one character", req, audio("0", "A") + stop("0") + done, false},
		{"half padded", req, audio("0", "AA=") + stop("0") + done, false},
		{"one character, [DONE] alone", req, audio("0", "A") + done, false},
		{"a space", req, audio("0", "Ukl G") + stop("0") + done, false},
		{"padded", req, audio("0", "Ug==") + stop("0") + done, true},
		{"split mid-group", req, audio("0", "Ukl") + audio("0", "GRg==") + stop("0") + done, true},
		{"each chunk padded", req, audio("0", "UklG") + audio("0", "Rg==") + stop("0") + done, true},
		{"padding split", req, audio("0", "Ug=") + audio("0", "=") + stop("0") + done, true},
		{"unpadded", req, audio("0", "UklGRg") + stop("0") + done, true},
		{"unpadded, [DONE] alone", req, audio("0", "UklGRg") + done, true},
		{"metadata, then data", req,
			`data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"audio":{"id":"a","expires_at":1,"transcript":"hi"}}}]}` + "\n\n" +
				audio("0", "UklGRg==") + stop("0") + done, true},
		{"two choices, the second half a group", strings.Replace(req, `"stream":true,`, `"stream":true,"n":2,`, 1),
			audio("0", "Ug==") + audio("1", "A") + stop("0") + stop("1") + done, false},
		{"two choices, both whole", strings.Replace(req, `"stream":true,`, `"stream":true,"n":2,`, 1),
			audio("0", "Ug==") + audio("1", "UklG") + stop("0") + stop("1") + done, true},
	} {
		s, tok := a15Server(t, a125Cfg, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.stream)), nil
		})
		w := a14Request(s, tok, "/v1/chat/completions", c.body)
		rec := s.usage.Recent(1)[0]
		if (rec.Error == "") != c.ok {
			t.Errorf("%s: recorded error %q: %s", c.name, rec.Error, w.Body)
		}
		if !c.ok && !strings.Contains(w.Body.String(), "error") {
			t.Errorf("%s: no in-band error: %s", c.name, w.Body)
		}
		closeStores(s)
	}

	for _, c := range []struct {
		deltas     []string
		fed, whole bool
	}{
		{[]string{"UklGRg=="}, true, true},
		{[]string{"A"}, true, false},
		{[]string{"AA="}, true, false},
		{[]string{"AA=", "="}, true, true},
		{[]string{"AAA="}, true, true},
		{[]string{"Ukl", "GRg=="}, true, true},
		{[]string{"Ug==", "Ug=="}, true, true}, // chunks padded each
		{[]string{"UklGRg"}, true, true},
		{[]string{"Ukl\r\nG"}, true, true},
		{[]string{"Ukl\tG"}, false, false},
		{[]string{"Ug==", "="}, false, false}, // nothing to close
		{[]string{"A="}, false, false},
		{[]string{"AA=", "A"}, false, false}, // data inside the padding
		{[]string{"\n"}, false, false},
	} {
		var tail b64Tail
		fed := true
		for _, d := range c.deltas {
			fed = fed && tail.feed(d)
		}
		if fed != c.fed || (fed && tail.whole() != c.whole) {
			t.Errorf("%q: fed %v, whole %v; want %v, %v", c.deltas, fed, tail.whole(), c.fed, c.whole)
		}
	}
}

// API-001: an image stream ends only with its own operation's events.
func TestA128ImageOperationEvents(t *testing.T) {
	for _, c := range []struct {
		endpoint, event string
		ok              bool
	}{
		{"/v1/images/generations", "image_generation.completed", true},
		{"/v1/images/generations", "image_edit.completed", false},
		{"/v1/images/edits", "image_generation.completed", false},
	} {
		s, token := a14Server(t, "{"+a123Limits+`"models":[{"name":"m","max_output_tokens":16,"backends":[{"url":"http://mock.invalid/v1","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader("event: "+c.event+"\ndata: "+`{"type":"`+c.event+`","b64_json":"aGk="}`+"\n\n")), nil
		})
		var w *httptest.ResponseRecorder
		if c.endpoint == "/v1/images/edits" {
			w = a128Multipart(s, token, c.endpoint)
		} else {
			w = a14Request(s, token, c.endpoint, `{"model":"m","prompt":"hello","stream":true}`)
		}
		rec := s.usage.Recent(1)[0]
		if c.ok != (rec.Error == "") || (c.ok && w.Code != 200) || (!c.ok && rec.Fail != failProtocol) {
			t.Fatalf("%s with %s: status=%d error=%q fail=%q body=%s", c.endpoint, c.event, w.Code, rec.Error, rec.Fail, w.Body)
		}
	}
}

func a128Multipart(s *Server, token, path string) *httptest.ResponseRecorder {
	const b = "a128boundary"
	body := "--" + b + "\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nm\r\n" +
		"--" + b + "\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nhello\r\n" +
		"--" + b + "\r\nContent-Disposition: form-data; name=\"stream\"\r\n\r\ntrue\r\n" +
		"--" + b + "\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\nPNG\r\n" +
		"--" + b + "--\r\n"
	r := httptest.NewRequest("POST", path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "multipart/form-data; boundary="+b)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}

// OBS-001: each tokenizer count's result is kept, in either order, and the
// metric counts each; an older record (no tokenize_failures) still counts
// its one failure.
func TestA130TokenizerMixedOutcomes(t *testing.T) {
	for _, failFirst := range []bool{true, false} {
		failing := "second.invalid"
		if failFirst {
			failing = "first.invalid"
		}
		raw := "{" + a123Limits + `"models":[{"name":"m","strict_token_count":true,"max_prompt_tokens":100,"max_output_tokens":10,"backends":[` +
			`{"url":"http://first.invalid/v1","tokenizer":"vllm","max_concurrent":4},{"url":"http://second.invalid/v1","tokenizer":"vllm","max_concurrent":4,"priority":1}]}]}`
		var generated atomic.Value
		s, _ := a14Server(t, raw, func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/tokenize" {
				if r.URL.Host == failing {
					return a14Response(r, "application/json", strings.NewReader(`{"error":"down"}`)), errors.New("fixture tokenizer down")
				}
				return a14Response(r, "application/json", strings.NewReader(`{"count":5}`)), nil
			}
			generated.Store(r.URL.Host)
			return a15OK(r)
		})
		quota, _, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
		if err != nil {
			t.Fatal(err)
		}
		if w := a14Request(s, quota, "/v1/chat/completions", a128Question); w.Code != 200 {
			t.Fatalf("failFirst=%t: %d %s", failFirst, w.Code, w.Body)
		}
		r := s.usage.Recent(1)[0]
		if r.Tokenized != 2 || r.TokenizeFailures != 1 || !r.TokenizeFailed || generated.Load() == failing {
			t.Fatalf("failFirst=%t: tokenized=%d failures=%d failed=%t generated on %v", failFirst, r.Tokenized, r.TokenizeFailures, r.TokenizeFailed, generated.Load())
		}
		w := httptest.NewRecorder()
		s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
		body := w.Body.String()
		if !strings.Contains(body, `llmodelrouter_tokenize_total{model="m",result="ok"} 1`) || !strings.Contains(body, `llmodelrouter_tokenize_total{model="m",result="failed"} 1`) {
			t.Fatalf("failFirst=%t: metrics %q", failFirst, grepLines(body, "tokenize"))
		}
	}
	var old Record
	if err := json.Unmarshal([]byte(`{"tokenized":1,"tokenize_failed":true}`), &old); err != nil {
		t.Fatal(err)
	}
	var m routerMetrics
	m.observe("m", &old)
	if m.tokFailed["m"] != 1 || m.tokOK["m"] != 0 {
		t.Fatalf("an older record: failed=%d ok=%d", m.tokFailed["m"], m.tokOK["m"])
	}
}

// ROUTE-004: a primary the request can't be prepared for isn't sent the
// prompt to count; the request's one count goes to the fallback that
// serves it.
func TestA132InvalidPreparationNoTokenize(t *testing.T) {
	for _, tc := range []struct {
		name      string
		backupMax int
		status    int
		want      string
	}{
		{"fallback serves", 12, 200, "backup.invalid /tokenize, backup.invalid /v1/chat/completions"},
		{"none can", 5, 400, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := "{" + a123Limits + `"models":[{"name":"m","max_output_tokens":4,"max_prompt_tokens":100,"fallbacks":["backup"],"backends":[{"url":"http://primary.invalid/v1","tokenizer":"vllm","max_concurrent":4}]},` +
				`{"name":"backup","max_output_tokens":` + jsonNum(tc.backupMax) + `,"max_prompt_tokens":100,"backends":[{"url":"http://backup.invalid/v1","tokenizer":"vllm","max_concurrent":4}]}]}`
			calls := &a132Calls{}
			s, token := a14Server(t, raw, calls.transport)
			w := a14Request(s, token, "/v1/chat/completions", a132MinTokens)
			got := strings.Join(calls.posts, ", ")
			if w.Code != tc.status || got != tc.want {
				t.Fatalf("status %d, posts %q (want %d, %q): %s", w.Code, got, tc.status, tc.want, w.Body)
			}
		})
	}
}
