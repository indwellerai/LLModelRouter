package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"llmodelrouter/internal/rawjson"
	"llmodelrouter/internal/sse"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// H10: a choice that starts after the others finished re-opens the answer.
func TestLateChoiceIsNotComplete(t *testing.T) {
	raw := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"choices\":[{\"index\":1,\"delta\":{\"content\":\"b\"},\"finish_reason\":null}]}\n\n"
	up := scriptedSSE(t, raw, false)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	body, r := streamOnceN(t, e, "/v1/chat/completions", 2)
	if !strings.Contains(r.Error, "before finishing") || !strings.Contains(body, "upstream_incomplete") {
		t.Fatalf("a cut-off second choice should be an error: %q", r.Error)
	}
}

// H12: a 2xx "JSON" answer that isn't JSON is a protocol failure.
func TestInvalidJSONAnswer(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("<html>worker crashed</html>"))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if resp.StatusCode != 502 || !strings.Contains(body, "upstream_invalid_response") {
		t.Fatalf("got %d %s", resp.StatusCode, body)
	}
	r := lastRecord(t, e)
	if !r.TokensUnknown || r.Status != 502 {
		t.Fatalf("record: %+v", r)
	}
	if !backendByURL(t, e, "m", up.URL).coolingAt(time.Now().UnixNano()) {
		t.Fatal("the backend should cool down")
	}
}

// M2: with n=2, a stream that ends after only choice 0 finished is incomplete.
func TestMissingChoiceIsIncomplete(t *testing.T) {
	up := fixedSSE(t, `data: {"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":"stop"}]}`+"\n\n")
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	_, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true,"n":2}`)
	if r := lastRecord(t, e); !strings.Contains(r.Error, "before finishing") || !strings.Contains(body, "upstream_incomplete") {
		t.Fatalf("n=2 with one choice: error %q, body %q", r.Error, body)
	}
}

// H6: a backend key split across stream events doesn't reach the client;
// ordinary text that merely starts like a key passes untouched.
func TestSplitKeyMasked(t *testing.T) {
	const secret = "sk-SPLITKEY-0123456789abcdef"
	raw := sseChunkText("Here: sk-SPLITK") + sseChunkText("EY-0123456789abcdef done") + sseChunkText(" bye") +
		`data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	up := scriptedSSE(t, raw, false)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: secret}}}})
	body, r := streamOnce(t, e, "/v1/chat/completions")
	text := streamedText(t, body)
	if strings.Contains(text, "SPLITK") || strings.Contains(text, "0123456789abcdef") || !strings.Contains(text, " bye") || r.Masked != 1 {
		t.Fatalf("client text %q, masked %d", text, r.Masked)
	}

	benign := sseChunkText("use sk-") + sseChunkText("learn and sk-SPLITKEY-0123 is not it") +
		`data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	up2 := scriptedSSE(t, benign, false)
	e2 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up2.URL + "/v1", APIKey: secret}}}})
	body2, r2 := streamOnce(t, e2, "/v1/chat/completions")
	if text := streamedText(t, body2); text != "use sk-learn and sk-SPLITKEY-0123 is not it" || r2.Masked != 0 || r2.Error != "" {
		t.Fatalf("benign text %q, masked %d, error %q", text, r2.Masked, r2.Error)
	}
}

// H5: legacy streamed function_call arguments count toward the estimate.
func TestLegacyFunctionCallCounted(t *testing.T) {
	var o streamObserver
	o.event([]byte(`data: {"choices":[{"index":0,"delta":{"function_call":{"name":"f","arguments":"` + strings.Repeat("a", 400) + `"}}}]}` + "\n\n"))
	if o.content != 1 || o.bytes < 400 {
		t.Fatalf("content %d, bytes %d", o.content, o.bytes)
	}
}

// H3: a default n counts in the reservation and in what the stream must finish.
func TestEffectiveChoices(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	var reached atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":"stop"}]}`+"\n\n")
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Defaults: map[string]json.RawMessage{"n": json.RawMessage("4")}, Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	tok, k, _ := e.s.keys.AddWith(Key{Name: "q", DailyTokens: 1 << 40})
	done := make(chan Record)
	go func() {
		e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","stream":true,"max_tokens":100}`)
		done <- lastRecordWhere(t, e, func(r Record) bool { return r.User == "q" })
	}()
	for reached.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if h := e.s.holds.get(k.ID); h < 400 {
		t.Fatalf("n 4 × max_tokens 100 held %d", h)
	}
	once.Do(func() { close(release) })
	if r := <-done; !strings.Contains(r.Error, "before finishing") {
		t.Fatalf("a stream ending after 1 of 4 choices: error %q", r.Error)
	}
}

// M4: a 200 without the result an SDK reads is an upstream error.
func TestAnswerWithoutResult(t *testing.T) {
	for ep, body := range map[string]string{"/v1/chat/completions": `{}`, "/v1/embeddings": `{"object":"list"}`, "/v1/responses": `{"id":"r"}`} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, body)
		}))
		e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
		resp, b := e.do(t, "POST", ep, e.token, `{"model":"m","input":"x"}`)
		up.Close()
		if resp.StatusCode != 502 {
			t.Errorf("%s %s: %d %s", ep, body, resp.StatusCode, b)
		}
	}
}

// M8: a legacy function-call answer without usage is estimated, and
// estimated reasoning is labelled so.
func TestLegacyFunctionAnswer(t *testing.T) {
	var rec Record
	n := answerFacts([]byte(`{"choices":[{"message":{"content":null,"function_call":{"name":"f","arguments":"`+strings.Repeat("a", 400)+`"}}}]}`), &rec)
	if n < 400 || rec.NoContent {
		t.Fatalf("function_call counted %d bytes, no_content %v", n, rec.NoContent)
	}
	rec = Record{}
	answerFacts([]byte(`{"choices":[{"message":{"content":"x","reasoning_content":"`+strings.Repeat("r", 400)+`"}}]}`), &rec)
	if rec.ReasoningTokens == 0 || !rec.ReasoningEstimated {
		t.Fatalf("reasoning %d, estimated %v", rec.ReasoningTokens, rec.ReasoningEstimated)
	}
}

// C1: reading a non-streamed answer costs about its size, however many parts
// it has (it was quadratic: 1.6 GB for a 750 KB answer of 10,000 parts).
func TestA14AnswerFactsLinear(t *testing.T) {
	body := []byte(`{"output":[` + strings.TrimSuffix(strings.Repeat(`{"type":"message","content":[{"text":"12345678901234567890123456789012"}]},`, 10000), ",") + `]}`)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	r := Record{}
	n := answerFacts(body, &r)
	runtime.ReadMemStats(&after)
	if n != 320000 {
		t.Fatalf("answer size %d", n)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > uint64(len(body))*10 {
		t.Fatalf("reading a %d-byte answer allocated %d bytes", len(body), got)
	}
}

// H4: a short key (8 bytes) split over two deltas never reaches the client
// whole, and doesn't reach it at all from 4 characters on.
func TestA14ShortKeySplit(t *testing.T) {
	// (keys this weak aren't masked at all, see weakKey; an 8-character
	// key that isn't all letters still exercises the short-key path.)
	secret := "pass1234"
	body := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"my pass\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"1234\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a14Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(body)), nil
	})
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if text := streamText(w.Body.String()); strings.Contains(text, "pass") {
		t.Fatalf("the client saw %q", text)
	}
	// Ordinary text that only starts like the key goes through.
	body = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a pass\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"port\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	w = a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if text := streamText(w.Body.String()); text != "a passport" {
		t.Fatalf("the client saw %q", text)
	}
}

// H3: an event of 100,000 tiny choices is refused before it's decoded.
func TestA15ChoicesCountedFirst(t *testing.T) {
	ev := []byte("data: {\"choices\":[" + strings.TrimSuffix(strings.Repeat("{},", 100000), ",") + "]}\n\n")
	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	var o streamObserver
	o.event(ev)
	runtime.ReadMemStats(&b)
	if o.invalid != 1 {
		t.Fatal("100,000 choices in one event accepted")
	}
	if got := b.TotalAlloc - a.TotalAlloc; got > 4*uint64(len(ev)) {
		t.Fatalf("a %d-byte event allocated %d bytes", len(ev), got)
	}
	// Through the relay (with a key to mask, which decodes JSON with escapes):
	// the stream ends with an invalid-event error and the backend cools.
	big := "data: {\"x\":\"\\u0041\",\"v\":[" + strings.TrimSuffix(strings.Repeat("0,", 70000), ",") + "]}\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"sk-some-backend-key-123"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(big)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if !strings.Contains(w.Body.String(), "upstream_invalid_event") {
		t.Fatalf("an event of 70,000 values: %.200s", w.Body.String())
	}
}

// H1: a buffered answer with 100,000 (empty) choices is refused before
// anything decodes them; a choice without a result is refused too.
func TestA16BufferedChoicesBounded(t *testing.T) {
	answer := atomic.Value{}
	s, tok := a15Server(t, `{"max_buffered_mb":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer.Load().(string))), nil
	})
	s.scraper = nil
	answer.Store(`{"choices":[{"index":0,"message":{"content":"warm"}}]}`)
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`) // the first request sets up the usage window
	big := `{"choices":[` + strings.TrimSuffix(strings.Repeat(`{},`, 100000), ",") + `]}`
	answer.Store(big)
	var w *httptest.ResponseRecorder
	got := a16Allocs(func() { w = a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`) })
	if w.Code != 502 {
		t.Fatalf("100,000 choices: %d", w.Code)
	}
	if got > 6*uint64(len(big)) {
		t.Fatalf("a %d-byte answer allocated %d bytes", len(big), got)
	}
	for body, want := range map[string]int{
		`{"choices":[{}]}`: 502,
		`{"choices":[{"index":999,"message":{"content":"x"}}]}`: 502,
		// (principal audit M1) a whole answer without choices is 502 (before, a partial 200).
		`{"choices":[]}`: 502,
		// (principal audit M1) a tool_calls finish needs a call; with none it's 502.
		`{"choices":[{"index":0,"message":{"content":null,"tool_calls":[]},"finish_reason":"tool_calls"}]}`: 502,
		`{"choices":[{"index":0,"message":{"content":null,"tool_calls":[]},"finish_reason":"stop"}]}`:       200,
	} {
		answer.Store(body)
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(body)), nil
		}) // a fresh backend: an invalid answer cools the last one down
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`); w.Code != want {
			t.Errorf("%s: %d, want %d", body, w.Code, want)
		}
	}
}

// M6: stream choice indices must be ones the request asked for; null data
// is invalid.
func TestA16StreamIndices(t *testing.T) {
	o := streamObserver{expect: 2}
	o.event([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"))
	o.event([]byte("data: {\"choices\":[{\"index\":999,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"))
	if o.invalid != 1 || o.done {
		t.Fatalf("index 999 of n 2: invalid %d done %v", o.invalid, o.done)
	}
	o2 := streamObserver{expect: 1}
	o2.event([]byte("data: null\n\n"))
	if o2.invalid != 1 {
		t.Fatal("null event accepted")
	}
}

// H4: more text streams than can be followed end the stream: the client
// never gets the key back together. (Every text stream counts,
// whatever its text: principal audit C1.)
func TestA17SplitGuardOverflowFailsClosed(t *testing.T) {
	secret := "sk-provider-SECRET-0123456789"
	ev := func(i int, s string) []byte {
		return []byte(fmt.Sprintf(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":%d,"function":{"arguments":%q}}]}}]}`, i, s))
	}
	for _, text := range []string{"sk-", "zz-"} {
		g := newSplitGuard(secret)
		at := -1
		for i := 0; i <= maxGuardStreams; i++ {
			if _, d := g.check(ev(i, text)); d {
				at = i
				break
			}
		}
		if at != maxGuardStreams || !g.overflow {
			t.Fatalf("%q: stopped at stream %d, want %d", text, at, maxGuardStreams)
		}
	}
	// Through the relay: 2 streams a call (the arguments, and the string
	// they open, decoded), so the cap comes before maxToolCalls does.
	var script strings.Builder
	event := func(i int, s string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":%d,\"id\":\"c%d\",\"type\":\"function\",\"function\":{\"name\":\"f\",\"arguments\":%q}}]}}]}\n\n", i, i, s)
	}
	calls := maxGuardStreams/2 + 1
	for i := 0; i < calls; i++ {
		script.WriteString(event(i, `"sk-`))
	}
	script.WriteString(event(calls-1, secret[3:]))
	script.WriteString("data: [DONE]\n\n")
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(script.String())), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	var assembled string
	for _, event := range strings.Split(w.Body.String(), "\n\n") {
		if data, ok := sse.Data([]byte(event)); ok {
			for _, f := range eventTexts(data) {
				if f.stream == fmt.Sprintf("c0.tool%d", calls-1) {
					assembled += f.text
				}
			}
		}
	}
	if strings.Contains(assembled, secret) || !strings.Contains(w.Body.String(), "upstream_credential_in_output") {
		t.Fatalf("assembled %q; body ends %q", assembled, w.Body.String()[max(0, w.Body.Len()-200):])
	}
}

// H3: an answer of many tiny tool calls is refused before it is decoded.
func TestA18ToolCallsBounded(t *testing.T) {
	calls := strings.TrimSuffix(strings.Repeat("{},", 200000), ",")
	answer := `{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[` + calls + `]},"finish_reason":"tool_calls"}]}`
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`)
	if w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_invalid_response") {
		t.Fatalf("200,000 tool calls: %d %.200s", w.Code, w.Body.String())
	}
	ok := `{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"a","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}`
	if !usableChoices([]byte(must(rawjson.Field([]byte(ok), "choices"))), "") {
		t.Fatal("one tool call refused")
	}
}

// M5: a result of the wrong type is an invalid answer, not a success.
func TestA18CoreTypesChecked(t *testing.T) {
	for _, bad := range []string{
		`[{"index":0,"message":"this must be an object"}]`,
		`[{"index":0,"message":{"content":5}}]`,
		`[{"index":0,"message":{"content":"x","tool_calls":{}}}]`,
		`[{"index":0,"message":{"function_call":"f"}}]`,
		`[{"index":0,"text":{"a":1}}]`,
		`[{"index":0,"delta":"x"}]`,
	} {
		if usableChoices([]byte(bad), "") {
			t.Errorf("accepted %s", bad)
		}
	}
	for _, good := range []string{
		`[{"index":0,"message":{"role":"assistant","content":"hi"}}]`,
		`[{"index":0,"message":{"content":[{"type":"text","text":"hi"}]}}]`,
		`[{"index":0,"message":{"content":null,"refusal":"no"}}]`,
		`[{"index":0,"message":null,"text":"hi"}]`,
		`[{"index":0,"text":"hi"}]`,
	} {
		if !usableChoices([]byte(good), "") {
			t.Errorf("refused %s", good)
		}
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":"this must be an object"}]}`)), nil
	})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`); w.Code != 502 {
		t.Fatalf("string message: %d", w.Code)
	}
	if rec := s.usage.fullWindow()[0]; rec.Error == "" {
		t.Fatal("recorded as a success")
	}
	// An extension's reasoning object doesn't stop the answer being measured.
	var rec Record
	if n := answerFacts([]byte(`{"choices":[{"message":{"content":"hello world","reasoning":{"summary":"x"}}}]}`), &rec); n < len("hello world") {
		t.Fatalf("measured %d", n)
	}
}

// H1: a buffered answer costs about its size however it's shaped: fields the
// endpoint doesn't use (a chat answer's 200,000 "output" items) and earlier
// copies of a repeated key are never decoded.
func TestA19AnswerDecodingBounded(t *testing.T) {
	junk := strings.TrimSuffix(strings.Repeat(`{"type":"message","content":[{"text":"x"}]},`, 100000), ",")
	ok := `[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]`
	for name, answer := range map[string]string{
		"other endpoint's field": `{"choices":` + ok + `,"output":[` + junk + `],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
		"repeated key":           `{"choices":[` + strings.TrimSuffix(strings.Repeat(`{"index":0,"message":{"content":"x"}},`, 100000), ",") + `],"choices":` + ok + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			data := []byte(answer)
			var rec Record
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			bufferedUsage(data)
			parseFinish(data)
			answerFactsAt(data, "/chat/completions", &rec)
			runtime.ReadMemStats(&after)
			if got := after.TotalAlloc - before.TotalAlloc; got > uint64(len(data)) {
				t.Fatalf("reading a %d-byte answer allocated %d bytes", len(data), got)
			}
			if rec.NoContent || parseFinish(data) != "stop" {
				t.Fatalf("read the wrong choices: no content %v, finish %q", rec.NoContent, parseFinish(data))
			}
			s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
				return a14Response(r, "application/json", strings.NewReader(answer)), nil
			})
			if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`); w.Code != 200 {
				t.Fatalf("%d", w.Code)
			}
		})
	}
}

// M2: a null override removes the default under it in config validation too.
func TestA20NullOverrideRemovesDefault(t *testing.T) {
	if _, err := loadConfigData(t.TempDir()+"/config.json", []byte(`{"models":[{"name":"m","defaults":{"n":3,"best_of":2},"overrides":{"n":null},"backends":[{"url":"http://gpu/v1"}]}]}`)); err != nil {
		t.Fatalf("n removed by override, best_of 2: %v", err)
	}
	if _, err := loadConfigData(t.TempDir()+"/config.json", []byte(`{"models":[{"name":"m","defaults":{"n":3,"best_of":2},"backends":[{"url":"http://gpu/v1"}]}]}`)); err == nil {
		t.Fatal("n 3, best_of 2 accepted")
	}
}

// H1: a backend key split over refusal chunks is caught like one split over
// content; refusal text counts as generated output.
func TestA22RefusalSplitKey(t *testing.T) {
	secret := "sk-provider-SECRET-0123456789"
	ev := func(s string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"refusal\":%q}}]}\n\n", s)
	}
	stream := ev("I can't share "+secret[:10]) + ev(secret[10:]+" sorry") +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	var assembled string
	for _, event := range strings.Split(w.Body.String(), "\n\n") {
		if data, ok := sse.Data([]byte(event)); ok {
			// Decoded here, not with eventTexts: what a client reads.
			var c struct {
				Choices []struct {
					Delta struct {
						Refusal string `json:"refusal"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if json.Unmarshal(data, &c) == nil && len(c.Choices) > 0 {
				assembled += c.Choices[0].Delta.Refusal
			}
		}
	}
	if strings.Contains(assembled, secret) {
		t.Fatalf("the client put the key back together: %q", assembled)
	}
	var o streamObserver
	o.event([]byte(ev("no.")))
	if o.content != 1 || o.bytes == 0 {
		t.Fatalf("refusal not counted as output: content %d, bytes %d", o.content, o.bytes)
	}
}

// M3: strict function tools are a capability of their own.
func TestA22StrictTools(t *testing.T) {
	for _, tools := range []string{
		`[{"type":"function","function":{"name":"f","strict":true,"parameters":{}}}]`, // Chat
		`[{"type":"function","name":"f","strict":true,"parameters":{}}]`,              // Responses
	} {
		if need := requestNeeds(map[string]json.RawMessage{"tools": json.RawMessage(tools)}); !slicesContains(need, "strict_tools") || !slicesContains(need, "tools") {
			t.Errorf("%s: %v", tools, need)
		}
	}
	if need := requestNeeds(map[string]json.RawMessage{"tools": json.RawMessage(`[{"type":"function","function":{"name":"f"}}]`)}); slicesContains(need, "strict_tools") {
		t.Errorf("plain tools: %v", need)
	}
	var hosts strings.Builder
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://loose/v1","unsupported":["strict_tools"]},{"url":"http://strict/v1","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		hosts.WriteString(r.URL.Host + " ")
		return a15OK(r)
	})
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","tools":[{"type":"function","function":{"name":"f","strict":true,"parameters":{}}}]}`)
	if hosts.String() != "strict " {
		t.Fatalf("sent to %q", hosts.String())
	}
}

// M4: a response schema counts toward the prompt (limits and quotas).
func TestA22SchemaInPrompt(t *testing.T) {
	schema := `{"type":"json_schema","json_schema":{"name":"x","schema":{"type":"object","properties":{"` + strings.Repeat("p", 40000) + `":{"type":"string"}}}}}`
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":1000,"backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"response_format":`+schema+`}`); w.Code != 400 {
		t.Fatalf("a 40,000-character schema under max_prompt_tokens 1000: %d", w.Code)
	}
}

// M2: a whole refusal is generated output: counted, and not "no content".
func TestA23BufferedRefusal(t *testing.T) {
	text := strings.Repeat("no ", 13000) // ~40,000 characters
	for _, c := range []struct{ path, req, resp string }{
		{"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			`{"choices":[{"index":0,"message":{"role":"assistant","content":null,"refusal":"` + text + `"},"finish_reason":"stop"}]}`},
		{"/v1/responses", `{"model":"m","input":"hi"}`,
			`{"id":"resp_1","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"refusal","refusal":"` + text + `"}]}]}`},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.resp)), nil
		})
		if w := a14Request(s, tok, c.path, c.req); w.Code != 200 {
			t.Fatalf("%s: %d %s", c.path, w.Code, w.Body)
		}
		if rec := s.usage.fullWindow()[0]; rec.NoContent || rec.CompletionTokens < 9000 || !rec.Estimated {
			t.Errorf("%s: no content %v, completion %d, estimated %v", c.path, rec.NoContent, rec.CompletionTokens, rec.Estimated)
		}
	}
}

// H1: a backend key split over a custom tool's input chunks never reaches the
// client whole.
func TestA24CustomToolSplitKey(t *testing.T) {
	secret := "sk-provider-SECRET-0123456789"
	ev := func(s string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"type\":\"custom\",\"custom\":{\"input\":%q}}]}}]}\n\n", s)
	}
	stream := ev("run "+secret[:10]) + ev(secret[10:]+" now") +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	var assembled string
	for _, event := range strings.Split(w.Body.String(), "\n\n") {
		if data, ok := sse.Data([]byte(event)); ok {
			// Decoded here, not with eventTexts: what a client reads.
			var c struct {
				Choices []struct {
					Delta struct {
						ToolCalls []struct {
							Custom struct {
								Input string `json:"input"`
							} `json:"custom"`
						} `json:"tool_calls"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if json.Unmarshal(data, &c) == nil && len(c.Choices) > 0 {
				for _, tc := range c.Choices[0].Delta.ToolCalls {
					assembled += tc.Custom.Input
				}
			}
		}
	}
	if strings.Contains(assembled, secret) || strings.Contains(w.Body.String(), secret) {
		t.Fatalf("the client put the key back together: %q", assembled)
	}
}

// C1: a key split over an object delta's stdout, over two fragments of one
// tool in one event, or over interleaved command streams never reaches the
// client whole.
func TestA25SplitKeyStreams(t *testing.T) {
	secret := "sk-provider-SECRET-0123456789"
	a, b := secret[:12], secret[12:]
	resp := func(ev string) string { return "data: " + ev + "\n\n" }
	done := resp(`{"type":"response.completed","response":{"status":"completed","output":[]}}`)
	for name, c := range map[string]struct{ path, req, stream string }{
		"object delta": {"/v1/responses", `{"model":"m","input":"hi","stream":true,"store":false}`,
			resp(`{"type":"response.shell_call_output.delta","item_id":"sh","output_index":0,"delta":{"stdout":"key: `+a+`"}}`) +
				resp(`{"type":"response.shell_call_output.delta","item_id":"sh","output_index":0,"delta":{"stdout":"`+b+` ok"}}`) + done},
		"one tool twice in an event": {"/v1/chat/completions", `{"model":"m","stream":true}`,
			resp(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"k\":\"`+a+`"}},{"index":0,"function":{"arguments":"`+b+`\"}"}}]}}]}`) +
				resp(`{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`) + "data: [DONE]\n\n"},
		"interleaved commands": {"/v1/responses", `{"model":"m","input":"hi","stream":true,"store":false}`,
			resp(`{"type":"response.shell_call_command.delta","item_id":"sh","output_index":0,"command_index":0,"delta":"echo `+a+`"}`) +
				resp(`{"type":"response.shell_call_command.delta","item_id":"sh","output_index":0,"command_index":1,"delta":"ls -la"}`) +
				resp(`{"type":"response.shell_call_command.delta","item_id":"sh","output_index":0,"command_index":0,"delta":"`+b+`"}`) + done},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.stream)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, c.path, c.req)
		for k, v := range clientText(w.Body.String()) {
			if strings.Contains(v, secret) {
				t.Errorf("%s: the client put the key back together in %s: %q", name, k, v)
			}
		}
		if strings.Contains(w.Body.String(), secret) {
			t.Errorf("%s: key sent whole", name)
		}
	}
}

// M2: an answer without its endpoint's result is a gateway error, not a 200.
func TestA25ResultShape(t *testing.T) {
	for _, c := range []struct {
		path, answer string
		code         int
	}{
		{"/v1/chat/completions", `{"choices":[{"index":0,"message":null,"finish_reason":"stop"}]}`, 502},
		{"/v1/chat/completions", `{"choices":[{"index":0,"text":"hi","finish_reason":"stop"}]}`, 502},
		{"/v1/chat/completions", `{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"a","type":"function","function":{"name":"f","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`, 200},
		{"/v1/chat/completions", `{"choices":[]}`, 502}, // (principal audit M1); before, a partial 200
		{"/v1/completions", `{"choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}`, 502},
		{"/v1/completions", `{"choices":[{"index":0,"text":null,"finish_reason":"stop"}]}`, 502},
		{"/v1/completions", `{"choices":[{"index":0,"text":"hi","finish_reason":"stop"}]}`, 200},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.answer)), nil
		})
		if w := a14Request(s, tok, c.path, `{"model":"m","prompt":"hi","messages":[{"role":"user","content":"hi"}]}`); w.Code != c.code {
			t.Errorf("%s %s: %d, want %d", c.path, c.answer, w.Code, c.code)
		}
	}
}

// clientText joins, per stream, the text a client of an SSE answer reads:
// chat tool arguments by tool index, Responses deltas (strings, or each
// string field of an object delta) by command index.
func clientText(body string) map[string]string {
	out := map[string]string{}
	for _, event := range strings.Split(body, "\n\n") {
		data, ok := sse.Data([]byte(event))
		if !ok {
			continue
		}
		var c struct {
			Choices []struct {
				Delta struct {
					ToolCalls []struct {
						Index    int `json:"index"`
						Function struct {
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Delta        json.RawMessage `json:"delta"`
			CommandIndex int             `json:"command_index"`
		}
		if json.Unmarshal(data, &c) != nil {
			continue
		}
		for _, ch := range c.Choices {
			for _, tc := range ch.Delta.ToolCalls {
				out[fmt.Sprint("tool", tc.Index)] += tc.Function.Arguments
			}
		}
		var s string
		var obj map[string]string
		switch {
		case json.Unmarshal(c.Delta, &s) == nil:
			out[fmt.Sprint("cmd", c.CommandIndex)] += s
		case json.Unmarshal(c.Delta, &obj) == nil:
			for k, v := range obj {
				out["obj."+k] += v
			}
		}
	}
	return out
}

// H2: an answer lost mid-body is uncounted work, not a known zero.
func TestA26LostAnswerUnknown(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "application/json", nil)
		resp.Body = &failingBody{strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"part`)}
		return resp, nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	rec := s.usage.fullWindow()[0]
	if w.Code != 502 || !rec.TokensUnknown || rec.TotalTokens != 0 {
		t.Fatalf("lost answer: %d, unknown %v, total %d", w.Code, rec.TokensUnknown, rec.TotalTokens)
	}
}

// M4: a Responses status the API doesn't have, a finished response without
// output, or an embedding that isn't a vector (unless base64 was asked for)
// is a gateway error.
func TestA26AnswerShapes(t *testing.T) {
	for _, c := range []struct {
		path, req, answer string
		code              int
	}{
		{"/v1/responses", `{"model":"m","input":"hi","store":false}`, `{"status":"not-a-status"}`, 502},
		{"/v1/responses", `{"model":"m","input":"hi","store":false}`, `{"id":"r","status":"completed"}`, 502},
		{"/v1/responses", `{"model":"m","input":"hi","store":false}`, `{"id":"r","status":"failed","output":[],"error":{"message":"x"}}`, 200},
		{"/v1/responses", `{"model":"m","input":"hi","store":false}`, `{"id":"r","status":"completed","output":[]}`, 200},
		{"/v1/embeddings", `{"model":"m","input":"hi"}`, `{"data":[{"index":0,"embedding":"garbage"}]}`, 502},
		{"/v1/embeddings", `{"model":"m","input":"hi"}`, `{"data":[{"index":0}]}`, 502},
		{"/v1/embeddings", `{"model":"m","input":"hi","encoding_format":"base64"}`, `{"data":[{"index":0,"embedding":"AAAAAA=="}]}`, 200},
		{"/v1/embeddings", `{"model":"m","input":"hi"}`, `{"data":[{"index":0,"embedding":[0.1,0.2]}]}`, 200},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.answer)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, c.path, c.req); w.Code != c.code {
			t.Errorf("%s %s: %d, want %d", c.path, c.answer, w.Code, c.code)
		}
	}
}

// H1a: a key split over a tool call's name fragments never reaches the
// client whole.
func TestA27ToolNameSplitKey(t *testing.T) {
	secret := "sk-provider-secret-123456"
	ev := func(name string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":%q}}]}}]}\n\n", name)
	}
	stream := ev(secret[:12]) + ev(secret[12:]) + "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	var name string
	for _, event := range strings.Split(w.Body.String(), "\n\n") {
		if data, ok := sse.Data([]byte(event)); ok {
			var c struct {
				Choices []struct {
					Delta struct {
						ToolCalls []struct {
							Function struct{ Name string } `json:"function"`
						} `json:"tool_calls"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if json.Unmarshal(data, &c) == nil && len(c.Choices) > 0 {
				for _, tc := range c.Choices[0].Delta.ToolCalls {
					name += tc.Function.Name
				}
			}
		}
	}
	if strings.Contains(name, secret) {
		t.Fatalf("the client put the key back together: %q", name)
	}
}

// H2: when held events are dropped for a key in the content, a tool call's
// piece among them isn't silently lost: the answer ends in-band instead.
func TestA27HeldToolPieceNotLost(t *testing.T) {
	secret := "sk-provider-secret-123456"
	content := func(s string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", s)
	}
	tool := func(s string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":%q}}]}}]}\n\n", s)
	}
	stream := content("key: "+secret[:12]) + tool(`{"x":`) + content(secret[12:]) + tool(`1}`) +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	body := w.Body.String()
	if !strings.Contains(body, "upstream_credential_in_output") || strings.Contains(body, `"1}"`) {
		t.Fatalf("held tool piece dropped silently: %s", body)
	}
	if rec := s.usage.fullWindow()[0]; rec.Error == "" {
		t.Fatal("no error recorded")
	}
}

// H3: a backend whose answers break off mid-body cools down, so the next
// request goes to the backup.
func TestA27TruncatedAnswerCools(t *testing.T) {
	var toA, toB atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://a/v1","metrics":"off"},{"url":"http://b/v1","metrics":"off","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "a" {
			toA.Add(1)
			resp := a14Response(r, "application/json", nil)
			resp.Body = &failingBody{strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"par`)}
			return resp, nil
		}
		toB.Add(1)
		return a15OK(r)
	})
	s.scraper = nil
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code != 502 {
		t.Fatalf("first: %d", w.Code)
	}
	for range 2 {
		if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code != 200 {
			t.Fatalf("after the broken answer: %d %s", w.Code, w.Body)
		}
	}
	if toA.Load() != 1 || toB.Load() != 2 {
		t.Fatalf("a %d, b %d", toA.Load(), toB.Load())
	}
}

// M2: a stream whose tool_calls aren't the shape SDKs read is invalid.
func TestA27MalformedToolCalls(t *testing.T) {
	for _, tc := range []string{`"invalid-type"`, `[1]`, `[{"index":"0"}]`, `[{"index":0,"function":{"arguments":5}}]`} {
		stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":" + tc + "}}]}\n\n" +
			"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
		if !strings.Contains(w.Body.String(), "upstream_invalid_event") || s.usage.fullWindow()[0].Error == "" {
			t.Errorf("tool_calls %s accepted: %s", tc, w.Body)
		}
	}
	if !validToolDelta(json.RawMessage(`[{"index":0,"id":"c","type":"function","function":{"name":"f","arguments":"{}"},"x_extra":{"a":1}}]`), true, true) {
		t.Error("a valid tool call (with an extension field) refused")
	}
}

// M3: rerank, score and image answers must be JSON with their result.
func TestA28MoreAnswerShapes(t *testing.T) {
	for _, c := range []struct {
		path, ctype, answer string
		code                int
	}{
		{"/v1/rerank", "text/html", `<html>provider error</html>`, 502},
		{"/v1/rerank", "application/json", `{"unrelated":true}`, 502},
		{"/v1/rerank", "application/json", `{"results":[{"index":0,"relevance_score":0.9}]}`, 200},
		{"/v1/rerank", "application/json", `[{"index":0,"score":0.9}]`, 200},
		{"/v1/score", "application/json", `{"unrelated":true}`, 502},
		{"/v1/score", "application/json", `{"data":[{"index":0,"score":0.5}]}`, 200},
		{"/v1/images/generations", "application/json", `{"created":1}`, 502},
		{"/v1/images/generations", "application/json", `{"created":1,"data":[{"url":"http://x/i.png"}]}`, 200},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, c.ctype, strings.NewReader(c.answer)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, c.path, `{"model":"m","query":"q","documents":["a"],"text_1":"a","text_2":"b","prompt":"p"}`); w.Code != c.code {
			t.Errorf("%s %s: %d, want %d", c.path, c.answer, w.Code, c.code)
		}
	}
}

// M4: the answer has the choices asked for (fewer is recorded, more or a
// repeated index is an error), and an embedding is numbers.
func TestA28ChoiceCountAndVectors(t *testing.T) {
	choice := func(i int) string {
		return `{"index":` + string(rune('0'+i)) + `,"message":{"role":"assistant","content":"x"},"finish_reason":"stop"}`
	}
	for _, c := range []struct {
		req, answer string
		code        int
		missing     int
	}{
		{`"n":2`, `{"choices":[` + choice(0) + `]}`, 200, 1},
		{`"n":2`, `{"choices":[` + choice(0) + `,` + choice(1) + `,` + choice(2) + `]}`, 502, 0},
		{`"n":2`, `{"choices":[` + choice(0) + `,` + choice(0) + `]}`, 502, 0},
		{`"n":2`, `{"choices":[` + choice(0) + `,` + choice(1) + `]}`, 200, 0},
		{`"n":1`, `{"choices":[]}`, 502, 0}, // Previously, empty was partial (relayed, missing 1); no answer (principal audit M1)
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.answer)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],`+c.req+`}`)
		if rec := s.usage.fullWindow()[0]; w.Code != c.code || rec.MissingChoices != c.missing {
			t.Errorf("%s / %s: %d (missing %d), want %d (missing %d)", c.req, c.answer, w.Code, rec.MissingChoices, c.code, c.missing)
		}
	}
	for answer, code := range map[string]int{
		`{"data":[{"index":0,"embedding":["invalid",null,{}]}]}`: 502,
		`{"data":[{"index":0,"embedding":[0.1,-2e-3,3]}]}`:       200,
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(answer)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":"hi"}`); w.Code != code {
			t.Errorf("%s: %d, want %d", answer, w.Code, code)
		}
	}
}

// M4: a buffered tool call's known fields have their types.
func TestA31BufferedToolCallTypes(t *testing.T) {
	for answer, code := range map[string]int{
		`{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":9,"arguments":{}}}]},"finish_reason":"tool_calls"}]}`:     502,
		`{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`: 200,
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(answer)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != code {
			t.Errorf("%s: %d, want %d", answer, w.Code, code)
		}
	}
}

// M4: an echoed prompt isn't counted as generated output.
func TestA33EchoNotCounted(t *testing.T) {
	prompt := strings.Repeat("x", 4000)
	for _, c := range []struct {
		answer string
		max    string
		want   int64
	}{
		{prompt, "0", 0},
		{prompt + strings.Repeat("y", 400), "100", 100},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"text":"`+c.answer+`","finish_reason":"length"}]}`)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":"`+prompt+`","echo":true,"max_tokens":`+c.max+`}`); w.Code != 200 {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		if rec := s.usage.fullWindow()[0]; rec.CompletionTokens != c.want {
			t.Errorf("max_tokens %s: %d completion tokens, want %d", c.max, rec.CompletionTokens, c.want)
		}
	}
}

// A JSON answer labelled with another content type is sent as JSON.
func TestA36JSONContentType(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp, _ := a15OK(r)
		resp.Header.Set("Content-Type", "text/html")
		return resp, nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/json" {
		t.Errorf("%d %q", w.Code, w.Header().Get("Content-Type"))
	}
}

// H2: a key split over two events' custom-tool names is never reassembled
// by the client: the stream ends instead.
func TestA37CustomToolNameSplitKey(t *testing.T) {
	secret := "sk-provider-secret-123456"
	ev := func(name string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"type\":\"custom\",\"custom\":{\"name\":%q}}]}}]}\n\n", name)
	}
	stream := ev(secret[:12]) + ev(secret[12:]) + "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	var name string
	for _, event := range strings.Split(w.Body.String(), "\n\n") {
		if data, ok := sse.Data([]byte(event)); ok {
			var c struct {
				Choices []struct {
					Delta struct {
						ToolCalls []struct {
							Custom struct{ Name string } `json:"custom"`
						} `json:"tool_calls"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if json.Unmarshal(data, &c) == nil && len(c.Choices) > 0 {
				for _, tc := range c.Choices[0].Delta.ToolCalls {
					name += tc.Custom.Name
				}
			}
		}
	}
	if strings.Contains(name, secret) {
		t.Fatalf("the client put the key back together: %q", name)
	}
	// Every text field the validator accepts in a tool-call delta is one
	// the guard follows.
	for field, delta := range map[string]string{
		"function.name":      `{"function":{"name":"x"}}`,
		"function.arguments": `{"function":{"arguments":"x"}}`,
		"custom.name":        `{"custom":{"name":"x"}}`,
		"custom.input":       `{"custom":{"input":"x"}}`,
	} {
		data := `{"choices":[{"index":0,"delta":{"tool_calls":[` + strings.Replace(delta, "{", `{"index":0,`, 1) + `]}}]}`
		if !validToolDelta(json.RawMessage(`[`+strings.Replace(delta, "{", `{"index":0,`, 1)+`]`), true, true) {
			t.Errorf("%s: not valid", field)
		}
		if len(eventTexts([]byte(data))) != 1 {
			t.Errorf("%s: accepted, but the guard doesn't follow it", field)
		}
	}
}

// L1: a spoken answer (content null, audio with a transcript) isn't empty.
func TestA38AudioAnswerNotEmpty(t *testing.T) {
	for _, audio := range []string{`{"id":"audio_1","data":"UklGRg==","transcript":"Hello there."}`, `{"id":"audio_1","data":"UklGRg=="}`} {
		var rec Record
		answerFactsAt([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":null,"audio":`+audio+`},"finish_reason":"stop"}]}`), "/chat/completions", &rec)
		if rec.NoContent {
			t.Errorf("audio %s counted as no content", audio)
		}
	}
	var a answerTally
	a.event([]byte(`{"choices":[{"index":0,"delta":{"audio":{"transcript":"Hel"}}}]}`))
	var rec Record
	a.apply(&rec)
	if rec.NoContent {
		t.Error("a streamed transcript counted as no content")
	}
}

// H2: a case variant ("Content":"") can't hide text from the split-key
// guard while the client reads the exact "content".
func TestA39SplitGuardExactFields(t *testing.T) {
	secret := "abcdSECRETxyz"
	for name, frags := range map[string][2]string{
		"content":   {`{"choices":[{"index":0,"delta":{"content":"abcdSEC","Content":""}}]}`, `{"choices":[{"index":0,"delta":{"content":"RETxyz","Content":""}}]}`},
		"reasoning": {`{"choices":[{"index":0,"delta":{"reasoning_content":"abcdSEC","Reasoning_Content":""}}]}`, `{"choices":[{"index":0,"delta":{"reasoning_content":"RETxyz","Reasoning_Content":""}}]}`},
		"index":     {`{"choices":[{"index":0,"Index":1,"delta":{"content":"abcdSEC"}}]}`, `{"choices":[{"index":0,"Index":2,"delta":{"content":"RETxyz"}}]}`},
		"tool args": {`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"abcdSEC","Arguments":""}}]}}]}`, `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"RETxyz","Arguments":""}}]}}]}`},
		"responses": {`{"type":"response.output_text.delta","item_id":"i","output_index":0,"content_index":0,"delta":"abcdSEC","Delta":""}`, `{"type":"response.output_text.delta","item_id":"i","output_index":0,"content_index":0,"delta":"RETxyz","Delta":""}`},
	} {
		endpoint, path := "/chat/completions", "/v1/chat/completions"
		body := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
		final := "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
		if name == "responses" {
			endpoint, path = "/responses", "/v1/responses"
			body = `{"model":"m","stream":true,"store":false,"input":"hi"}`
			final = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\",\"output\":[]}}\n\n"
		}
		_ = endpoint
		stream := "data: " + frags[0] + "\n\ndata: " + frags[1] + "\n\n" + final
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, path, body)
		if strings.Contains(w.Body.String(), "abcdSEC") && strings.Contains(w.Body.String(), "RETxyz") {
			t.Errorf("%s: both halves of the key reached the client: %s", name, w.Body)
		}
	}
}

// M1: a "Type":"text" variant can't hide a JSON-schema request from a
// backend marked unsupported for structured output.
func TestA39StructuredOutputExact(t *testing.T) {
	var calls atomic.Int32
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","unsupported":["structured_output"]}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a15OK(r)
	})
	s.scraper = nil
	for path, body := range map[string]string{
		"/v1/chat/completions": `{"model":"m","messages":[{"role":"user","content":"hi"}],"response_format":{"type":"json_schema","Type":"text","json_schema":{"name":"x","schema":{"type":"object"}}}}`,
		"/v1/responses":        `{"model":"m","input":"hi","store":false,"text":{"format":{"type":"json_schema","Type":"text","name":"x","schema":{"type":"object"}}}}`,
	} {
		if w := a14Request(s, tok, path, body); w.Code != 400 {
			t.Errorf("%s: %d, want 400: %s", path, w.Code, w.Body)
		}
	}
	if calls.Load() != 0 {
		t.Errorf("%d requests reached the unsupported backend", calls.Load())
	}
	if !jsonFormat("/chat/completions", map[string]json.RawMessage{"response_format": json.RawMessage(`{"type":"json_object","Type":"text"}`)}) {
		t.Error("JSON mode hidden by a case variant")
	}
}

// M1: results an SDK can't read aren't successes.
func TestA42ResultShapes(t *testing.T) {
	if answerShape([]byte(`{"status":"completed","output":[null]}`), "/responses", false, 0) {
		t.Error("Responses output [null] accepted")
	}
	if !answerShape([]byte(`{"status":"completed","output":[]}`), "/responses", false, 0) {
		t.Error("empty Responses output refused")
	}
	if usableChoices(json.RawMessage(`[{"index":0,"message":{}}]`), "/chat/completions") {
		t.Error("message {} accepted")
	}
	if !usableChoices(json.RawMessage(`[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[]}}]`), "/chat/completions") {
		t.Error("a tool-call message refused")
	}
	var o streamObserver
	o.endpoint = "/responses"
	o.event([]byte("data: " + `{"type":"response.completed","response":{"status":"completed","output":[null]}}` + "\n\n"))
	if o.done || o.invalid != 1 {
		t.Error("terminal output [null] accepted")
	}
	for in, want := range map[string]int{`"hello"`: 1, `["a","b","c"]`: 3, `[1,2,3]`: 1, `[[1,2],[3]]`: 2, `null`: 0} {
		if got := embeddingInputs(json.RawMessage(in)); got != want {
			t.Errorf("embeddingInputs(%s) = %d, want %d", in, got, want)
		}
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[],"usage":{"prompt_tokens":1,"total_tokens":1}}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":"hello"}`); w.Code != 502 {
		t.Fatalf("no embedding for one input: %d %s", w.Code, w.Body)
	}
	if answerShape([]byte(`{"data":[{"index":0,"embedding":[1]},{"index":0,"embedding":[2]}]}`), "/embeddings", false, 2) {
		t.Error("a repeated index accepted")
	}
}

// M1: chunks that aren't their API's shape are invalid, not a success.
func TestA43ChunkShapes(t *testing.T) {
	for _, c := range []struct {
		endpoint, data string
		valid          bool
	}{
		{"/chat/completions", `{"choices":[null]}`, false},
		{"/chat/completions", `{"choices":[{"index":0,"text":"answer","finish_reason":"stop"}]}`, false},
		{"/chat/completions", `{"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}`, true},
		{"/chat/completions", `{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`, true},
		{"/chat/completions", `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, true},
		{"/completions", `{"choices":[{"index":0,"delta":{"content":"x"}}]}`, false},
		{"/completions", `{"choices":[{"index":0,"text":"x","finish_reason":null}]}`, true},
		{"/responses", `{"type":"response.output_text.delta","item_id":"i","output_index":0,"content_index":0,"delta":null}`, false},
		{"/responses", `{"type":"response.output_text.delta","item_id":"i","output_index":0,"content_index":0,"delta":"x"}`, true},
	} {
		var o streamObserver
		o.endpoint = c.endpoint
		o.event([]byte("data: " + c.data + "\n\n"))
		if (o.invalid == 0) != c.valid {
			t.Errorf("%s %s: invalid=%d, want valid=%v", c.endpoint, c.data, o.invalid, c.valid)
		}
	}
}

// M1: only a success shows a model there: a 400, 404 (not model_not_found),
// 422 or 429 doesn't verify it for /ready or clear model_missing.
func TestA45RejectedAnswerDoesntVerify(t *testing.T) {
	for _, code := range []int{400, 404, 422, 429, 200} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"missing","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			if code == 200 {
				return a15OK(r)
			}
			v := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"bad request","type":"invalid_request_error"}}`))
			v.StatusCode = code
			return v, nil
		})
		s.scraper = nil
		b := s.router.Load().routes[0].Backends[0]
		e := &engineState{}
		e.healthy.Store(1)
		b.eng.Store(e)
		ready := func() int {
			w := httptest.NewRecorder()
			s.routes().ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
			return w.Code
		}
		if c := ready(); c != 503 {
			t.Fatalf("%d: unverified model ready (%d)", code, c)
		}
		a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		if c := ready(); (c == 200) != (code == 200) {
			t.Errorf("after a %d answer: /ready %d", code, c)
		}
		b.markModelMissing("missing", time.Minute)
		b.noteAnswer(code, "answer", time.Minute, b.epoch.Load())
		if b.modelMissing.Load() != (code != 200) {
			t.Errorf("a %d answer: model_missing %v", code, b.modelMissing.Load())
		}
	}
}

// H2: a key split across any streamed field a client joins (tool ids,
// names, arguments, content, refusal, reasoning) never reaches it whole,
// next to a second tool call; checked by the independent assembler.
func TestA46SplitKeyEveryField(t *testing.T) {
	const secret = "sk-provider-private-abcdef123456789"
	delta := func(field, part string) map[string]any {
		switch field {
		case "id":
			return map[string]any{"tool_calls": []any{map[string]any{"index": 0, "id": part, "type": "function", "function": map[string]any{"name": "f", "arguments": ""}}}}
		case "name":
			return map[string]any{"tool_calls": []any{map[string]any{"index": 0, "function": map[string]any{"name": part}}}}
		case "arguments":
			return map[string]any{"tool_calls": []any{map[string]any{"index": 0, "function": map[string]any{"arguments": part}}}}
		}
		return map[string]any{field: part}
	}
	other := `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"g","arguments":"{}"}}]},"finish_reason":null}]}` + "\n\n"
	for _, field := range []string{"id", "name", "arguments", "content", "refusal", "reasoning_content"} {
		for cut := 1; cut < len(secret); cut++ {
			wire := ""
			for i, part := range []string{secret[:cut], secret[cut:]} {
				chunk, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": delta(field, part), "finish_reason": nil}}})
				wire += "data: " + string(chunk) + "\n\n"
				if i == 0 {
					wire += other
				}
			}
			wire += "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
			w, _ := a46Relay(t, wire, "/chat/completions", secret, 1, true)
			if a46Leaked(w.Body.String(), secret) {
				t.Fatalf("%s, cut %d: the client assembled the key", field, cut)
			}
		}
	}
}

// M5: a buffered answer with fewer choices than n asked for is relayed but
// marked partial: the record, the attempt outcome and a client header.
func TestA46MissingChoicesPartial(t *testing.T) {
	w, r := a46Relay(t, `{"choices":[{"index":0,"message":{"role":"assistant","content":"one"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, "/chat/completions", "", 2, false)
	if w.Code != 200 || r.MissingChoices != 1 || r.Fail != failPartial || w.Header().Get("X-LLModelRouter-Partial") != "choices 1/2" {
		t.Fatalf("status %d, missing %d, fail %q, header %q", w.Code, r.MissingChoices, r.Fail, w.Header().Get("X-LLModelRouter-Partial"))
	}
	if o := servedOutcome(200, &r, false); o != outcomePartial {
		t.Fatalf("outcome %s", o)
	}
	boundRecord(&r)
	if r.Fail != failPartial {
		t.Fatal("partial class dropped from the record")
	}
}

// M2: a buffered choice whose index is outside the choices asked for is a
// broken answer (502), as in a stream.
func TestA47BufferedChoiceIndex(t *testing.T) {
	for _, ix := range []int{1, 7, 255, -1} {
		body := fmt.Sprintf(`{"choices":[{"index":%d,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`, ix)
		w, r := a46Relay(t, body, "/chat/completions", "", 1, false)
		if w.Code != 502 || r.Fail != failProtocol {
			t.Errorf("index %d for n=1: %d %q", ix, w.Code, r.Error)
		}
	}
	w, _ := a46Relay(t, `{"choices":[{"index":1,"message":{"role":"assistant","content":"b"},"finish_reason":"stop"},{"index":0,"message":{"role":"assistant","content":"a"},"finish_reason":"stop"}]}`, "/chat/completions", "", 2, false)
	if w.Code != 200 {
		t.Fatalf("indices 1,0 for n=2: %d", w.Code)
	}
}

// An empty choices list must return 502, even if the backend reports token usage.
func TestA47EmptyChoicesPartial(t *testing.T) {
	w, r := a46Relay(t, `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, "/chat/completions", "", 1, false)
	if w.Code != 502 || r.Fail != failProtocol || w.Header().Get("X-LLModelRouter-Partial") != "" || servedOutcome(200, &r, false) == outcomePartial {
		t.Fatalf("status %d fail %q missing %d header %q", w.Code, r.Fail, r.MissingChoices, w.Header().Get("X-LLModelRouter-Partial"))
	}
}

// M4: many parallel tool calls with no trace of the key go through with a
// key configured, as without one.
func TestA47ManyToolCallsWithKey(t *testing.T) {
	var wire strings.Builder
	for i := range 1000 {
		b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"tool_calls": []any{
			map[string]any{"index": i, "id": fmt.Sprintf("call_%d", i), "type": "function", "function": map[string]any{"name": "f", "arguments": "{}"}}}}}}})
		fmt.Fprintf(&wire, "data: %s\n\n", b)
	}
	wire.WriteString("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n")
	for _, key := range []string{"", "sk-provider-private-123456789"} {
		w, r := a46Relay(t, wire.String(), "/chat/completions", key, 1, true)
		if r.Error != "" || !strings.Contains(w.Body.String(), "call_999") {
			t.Fatalf("key %v: %q", key != "", r.Error)
		}
	}
}

// H1: identities no real stream has are refused, and what the guard keeps
// per stream doesn't grow with the provider's ids.
func TestA48GuardIdentityBounded(t *testing.T) {
	g := newSplitGuard("sk-provider-private-123456789")
	b, _ := json.Marshal(map[string]any{"type": "response.function_call_arguments.delta", "output_index": 0, "item_id": strings.Repeat("i", 100<<10), "delta": "{}"})
	if _, cut := g.check(b); !cut || !g.longID {
		t.Fatal("a 100 KiB item_id was followed")
	}
	g = newSplitGuard("sk-provider-private-123456789")
	for i := range 2000 {
		b, _ := json.Marshal(map[string]any{"type": "response.function_call_arguments.delta", "output_index": 0, "item_id": fmt.Sprintf("%0250d", i), "delta": "{}"})
		if hold, cut := g.check(b); hold || cut {
			t.Fatalf("event %d: hold %v cut %v", i, hold, cut)
		}
	}
	for k := range g.decs {
		if len(k) != 16 {
			t.Fatalf("a %d-byte decoder key", len(k))
		}
	}
	// Through the relay: the answer ends in-band, as invalid.
	wire := "data: " + string(b) + "\n\n"
	w, r := a46Relay(t, wire, "/responses", "sk-provider-private-123456789", 1, true)
	if !strings.Contains(w.Body.String(), "upstream_invalid_event") || !strings.Contains(r.Error, "longer than") {
		t.Fatalf("relay: %q %s", r.Error, w.Body)
	}
}

// M1: a streamed tool call without an index (or with a null one) is an
// invalid event; one with an index is fine.
func TestA48StreamToolIndexRequired(t *testing.T) {
	for _, call := range []string{`{"id":"call_a","type":"function","function":{"name":"f","arguments":"{}"}}`,
		`{"index":null,"id":"call_a","type":"function","function":{"name":"f","arguments":"{}"}}`} {
		wire := "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[" + call + "]}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
		_, r := a46Relay(t, wire, "/chat/completions", "", 1, true)
		if r.Error == "" || r.Fail != failProtocol {
			t.Errorf("%s: accepted", call)
		}
	}
	if !validToolDelta(json.RawMessage(`[{"id":"c","function":{"name":"f"}}]`), true, false) {
		t.Fatal("a buffered tool call (no index) was refused")
	}
}

// M6: a whole answer with the key in its tool arguments (or JSON-mode text,
// or Responses call arguments) is refused, not rewritten; prose is masked.
func TestA48BufferedStructuredRefused(t *testing.T) {
	const key = "sk-provider-private-123456789"
	for name, c := range map[string]struct {
		body    string
		jsonOut bool
		refused bool
	}{
		"tool args":   {`{"choices":[{"index":0,"message":{"tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":"{\"token\":\"` + key + `\"}"}}]}}]}`, false, true},
		"json mode":   {`{"choices":[{"index":0,"message":{"content":"{\"token\":\"` + key + `\"}"}}]}`, true, true},
		"responses":   {`{"output":[{"type":"function_call","call_id":"c","name":"f","arguments":"{\"t\":\"` + key + `\"}"}]}`, false, true},
		"mcp":         {`{"output":[{"type":"mcp_call","arguments":"{\"t\":\"` + key + `\"}"}]}`, false, true},
		"prose":       {`{"choices":[{"index":0,"message":{"content":"the key is ` + key + `"}}]}`, false, false},
		"weak-exempt": {`{"choices":[{"index":0,"message":{"tool_calls":[{"function":{"arguments":"{\"t\":\"abcd\"}"}}]}}]}`, false, false},
	} {
		secret := key
		if name == "weak-exempt" {
			secret = maskable("abcd")
		}
		if got := maskBreaksBuffered([]byte(c.body), secret, c.jsonOut); got != c.refused {
			t.Errorf("%s: refused %v", name, got)
		}
	}
}

// H1: the tail the guard keeps is the key's own bytes, not the end of a
// fragment that would stay in memory with it.
func TestAudit49GuardTailsDontRetainFragments(t *testing.T) {
	g := newSplitGuard("sk-provider-private-123456789")
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < 64; i++ {
		if g.follow(fmt.Sprintf("stream-%d", i), strings.Repeat("x", 1<<20)+"s") {
			t.Fatal("unexpected cut")
		}
	}
	for i := 0; i < 32; i++ {
		data, _ := json.Marshal(map[string]any{"type": "response.output_text.delta", "item_id": fmt.Sprintf("item-%d", i), "output_index": i, "delta": strings.Repeat("x", 1<<20) + "s"})
		if held, cut := g.check(data); held || cut {
			t.Fatalf("unexpected held=%v cut=%v", held, cut)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if tail := g.tails[guardKey("stream-0")]; tail != "s" {
		t.Fatalf("tail %q, want \"s\"", tail)
	}
	runtime.KeepAlive(g)
	if grown := int64(after.HeapAlloc) - int64(before.HeapAlloc); grown > 8<<20 {
		t.Fatalf("guard tails kept %d bytes of forwarded fragments", grown)
	}
	// Still followed: the rest of the key completes it.
	if !g.follow("stream-0", "k-provider-private-123456789") {
		t.Fatal("a key split after a kept tail wasn't caught")
	}
}

// M1: a choice's index may be left out only when there is one choice.
func TestAudit49ChoiceIndex(t *testing.T) {
	chunk := func(index string) string {
		return `data: {"choices":[{` + index + `"delta":{"content":"ok"},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	}
	if _, r := a49Relay(t, chunk(""), "/chat/completions", "text/event-stream", true, 1); r.Error != "" {
		t.Fatalf("one streamed choice without an index refused: %s", r.Error)
	}
	if _, r := a49Relay(t, chunk(`"index":null,`), "/chat/completions", "text/event-stream", true, 1); r.Error == "" {
		t.Fatal("streamed choice with a null index accepted")
	}
	if _, r := a49Relay(t, chunk(""), "/chat/completions", "text/event-stream", true, 2); r.Error == "" {
		t.Fatal("streamed choice without an index accepted with n=2")
	}
	two := `data: {"choices":[{"delta":{"content":"a"},"finish_reason":"stop"},{"delta":{"content":"b"},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	if _, r := a49Relay(t, two, "/chat/completions", "text/event-stream", true, 1); r.Error == "" {
		t.Fatal("two streamed choices without indices accepted")
	}

	answer := func(index string) string {
		return `{"choices":[{` + index + `"message":{"content":"ok"},"finish_reason":"stop"}]}`
	}
	if w, r := a49Relay(t, answer(""), "/chat/completions", "application/json", false, 1); w.Code != 200 || r.Error != "" {
		t.Fatalf("one buffered choice without an index refused: %d %s", w.Code, r.Error)
	}
	if w, _ := a49Relay(t, answer(`"index":null,`), "/chat/completions", "application/json", false, 1); w.Code != 502 {
		t.Fatalf("buffered choice with a null index: status %d", w.Code)
	}
	both := `{"choices":[{"message":{"content":"a"}},{"message":{"content":"b"}}]}`
	if w, _ := a49Relay(t, both, "/chat/completions", "application/json", false, 2); w.Code != 502 {
		t.Fatalf("two buffered choices without indices: status %d", w.Code)
	}
}

func a49Relay(t *testing.T, wire, endpoint, ctype string, stream bool, want int) (*httptest.ResponseRecorder, Record) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	s := &Server{}
	w := httptest.NewRecorder()
	rec := Record{Endpoint: endpoint, Stream: stream, choices: want, wantChoices: want, embedInputs: 1}
	resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {ctype}}, Body: io.NopCloser(strings.NewReader(wire))}
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	s.relay(w, resp, &rec, false, false, time.Now(), nil, time.Second, ctx, cancel, &last, "", &Config{MaxBufferedMB: 64, MaxResponseMB: 16}, nil)
	return w, rec
}

// M7: an answer that is lost itself (here: a stream where JSON was asked
// for) is charged its hold, and the failed attempt before it another.
func TestAudit50UncountedAttemptAndLostAnswer(t *testing.T) {
	s, _ := a15Server(t, a50Config, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "first" {
			return a50Gateway(r), nil
		}
		return a14Response(r, "text/event-stream", strings.NewReader("data: [DONE]\n\n")), nil
	})
	s.scraper = nil
	tok, k, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if w := a14Request(s, tok, "/v1/chat/completions", a50Body); w.Code != 502 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	rec := s.usage.Recent(1)[0]
	if rec.Uncounted != 1 || !rec.ChargedHold || rec.TotalTokens < 100 || rec.UncountedTokens != rec.TotalTokens {
		t.Fatalf("record: uncounted=%d charged_hold=%v total=%d uncounted_tokens=%d", rec.Uncounted, rec.ChargedHold, rec.TotalTokens, rec.UncountedTokens)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != 2*rec.TotalTokens {
		t.Fatalf("quota counts %d, want %d", today, 2*rec.TotalTokens)
	}
}

// M4: an answer whose result elements are unusable is a protocol failure,
// not a success.
func TestAudit54ResultElementsChecked(t *testing.T) {
	for _, c := range []struct {
		endpoint, body string
		good           bool
	}{
		{"/images/generations", `{"created":1,"data":[null]}`, false},
		{"/images/generations", `{"created":1,"data":[{"revised_prompt":"x"}]}`, false},
		{"/images/generations", `{"created":1,"data":[{"b64_json":"aGk="}]}`, true},
		{"/images/edits", `{"created":1,"data":[{"url":"https://x/y.png"}]}`, true},
		{"/moderations", `{"id":"m","results":[null]}`, false},
		{"/moderations", `{"id":"m","results":[{"categories":{}}]}`, false},
		{"/moderations", `{"id":"m","results":[{"flagged":false,"categories":{}}]}`, true},
		{"/score", `{"data":[null]}`, false},
		{"/score", `{"data":[{"index":0,"score":0.5}]}`, true},
		{"/rerank", `{"results":[1]}`, false},
		{"/rerank", `{"results":[{"index":0,"relevance_score":0.5}]}`, true},
		{"/rerank", `[{"index":0,"score":0.5}]`, true},
	} {
		if got := answerShape([]byte(c.body), c.endpoint, false, 0); got != c.good {
			t.Errorf("%s %s: usable=%v", c.endpoint, c.body, got)
		}
	}
}

// M4: result elements of the right type and number.
func TestAudit56ResultTypes(t *testing.T) {
	for _, c := range []struct {
		endpoint, body string
		good           bool
	}{
		{"/moderations", `{"results":[{"flagged":"false"}]}`, false},
		{"/moderations", `{"results":[{"flagged":true}]}`, true},
		{"/images/generations", `{"data":[]}`, false},
		{"/rerank", `{"results":[{}]}`, false},
		{"/rerank", `{"results":[{"index":0}]}`, false},
		{"/rerank", `{"results":[{"index":0,"relevance_score":0.9}]}`, true},
		{"/score", `{"data":[{"index":0}]}`, false},
		{"/score", `{"data":[{"index":0,"score":1.5}]}`, true},
	} {
		if got := answerShape([]byte(c.body), c.endpoint, false, 0); got != c.good {
			t.Errorf("%s %s: usable=%v", c.endpoint, c.body, got)
		}
	}
}

// L1: one event naming a choice twice is invalid; the same choice across
// events is how a stream goes.
func TestAudit69DuplicateChoiceIndex(t *testing.T) {
	o := streamObserver{endpoint: "/chat/completions", expect: 1}
	o.event([]byte(`data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"a"},"finish_reason":"stop"},{"index":0,"delta":{"content":"b"},"finish_reason":"length"}]}` + "\n\n"))
	if o.invalid == 0 || o.done {
		t.Fatalf("duplicate index: invalid %d done %v", o.invalid, o.done)
	}
	o = streamObserver{endpoint: "/chat/completions", expect: 1}
	o.event([]byte(`data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"a"}}]}` + "\n\n"))
	o.event([]byte(`data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n"))
	if o.invalid != 0 || !o.done {
		t.Fatalf("across events: invalid %d done %v", o.invalid, o.done)
	}
}

// M3: a deployment whose model is known missing is ranked after one that
// has it (every time, whatever the round-robin), and still listed.
func TestAudit70MissingModelDemoted(t *testing.T) {
	rt := mustRouter(t, `{"models":[{"name":"m","backends":[
		{"url":"http://gpu1/v1","model":"x","metrics":"off"},
		{"url":"http://gpu2/v1","model":"x","metrics":"off"}]}]}`)
	r := rt.exact["m"]
	gone, there := r.Backends[0], r.Backends[1]
	gone.modelMissing.Store(true)
	for range 6 {
		if o := rt.order(r); len(o) != 2 || o[0] != there {
			t.Fatalf("the missing one ranked first (or left out): %d", len(o))
		}
	}
	there.modelUnlisted.Store(true) // check_model is on by default
	for range 4 {
		if o := rt.order(r); len(o) != 2 {
			t.Fatalf("both missing: %d listed", len(o))
		}
	}
}

// M1: a media stream is complete only with its result.
func TestAudit71MediaStreamResults(t *testing.T) {
	run := func(endpoint string, events ...string) streamObserver {
		o := streamObserver{endpoint: endpoint}
		for _, e := range events {
			o.event([]byte("data: " + e + "\n\n"))
		}
		return o
	}
	for _, c := range []struct {
		name, endpoint string
		events         []string
		ok             bool
	}{
		{"speech [DONE] alone", "/audio/speech", []string{`[DONE]`}, false},
		{"speech, invalid audio", "/audio/speech", []string{`{"type":"speech.audio.delta","audio":"!"}`, `{"type":"speech.audio.done"}`}, false},
		{"speech, audio then [DONE]", "/audio/speech", []string{`{"type":"speech.audio.delta","audio":"SUQz"}`, `[DONE]`}, true},
		{"speech, unpadded audio", "/audio/speech", []string{`{"type":"speech.audio.delta","audio":"SUQzBA"}`, `{"type":"speech.audio.done"}`}, true},
		{"image, completed without a result", "/images/generations", []string{`{"type":"image_generation.completed"}`}, false},
		{"image, empty b64_json", "/images/edits", []string{`{"type":"image_edit.completed","b64_json":""}`}, false},
		{"image [DONE] alone", "/images/generations", []string{`[DONE]`}, false},
		{"image, completed", "/images/generations", []string{`{"type":"image_generation.completed","b64_json":"aGk="}`, `[DONE]`}, true},
		{"image, by url", "/images/generations", []string{`{"type":"image_generation.completed","url":"https://x/y.png"}`}, true},
		{"transcript without text", "/audio/transcriptions", []string{`{"type":"transcript.text.done"}`}, false},
		{"transcript, text not a string", "/audio/transcriptions", []string{`{"type":"transcript.text.done","text":4}`}, false},
		{"transcript [DONE] alone", "/audio/translations", []string{`[DONE]`}, false},
		{"transcript, silence", "/audio/transcriptions", []string{`{"type":"transcript.text.done","text":""}`}, true},
		{"chat-shaped transcript", "/audio/transcriptions", []string{`{"choices":[{"index":0,"delta":{"content":"hi"}}]}`, `{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`, `[DONE]`}, true},
	} {
		o := run(c.endpoint, c.events...)
		if o.done != c.ok || (!c.ok && o.finish == "stop") {
			t.Errorf("%s: done %v finish %q invalid %d", c.name, o.done, o.finish, o.invalid)
		}
	}
	if validBase64("!") || !validBase64("SUQz") {
		t.Fatal("validBase64")
	}
}

// M1: whether a request uses tools is read from the list, not its length
// in bytes: [ ] is as empty as [].
func TestAudit72EmptyToolsAnyFormat(t *testing.T) {
	for raw, want := range map[string]bool{
		`[]`: false, `[ ]`: false, "[\n]": false, "\t[ \r\n ]\n": false, `null`: false,
		`[{"type":"function","function":{"name":"f"}}]`: true,
		`{}`: true, `"x"`: true, // not a list: never sent to a backend without tools
	} {
		for _, k := range []string{"tools", "functions"} {
			got := slices.Contains(requestNeeds(map[string]json.RawMessage{k: json.RawMessage(raw)}), "tools")
			if got != want {
				t.Errorf("%s: %s needs tools %v, want %v", k, raw, got, want)
			}
		}
	}
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","unsupported":["tools"],"metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	for _, tools := range []string{`[]`, `[ ]`, "[\n]"} {
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":`+tools+`}`); w.Code != 200 {
			t.Errorf("tools %q on a backend without tools: %d %s", tools, w.Code, w.Body.String())
		}
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`); w.Code != 400 {
		t.Errorf("a real tool on a backend without tools: %d", w.Code)
	}
}

// M2: once the credential is found in structured output, nothing later in
// the answer (a clean tool call, an output list) clears it.
func TestAudit72CredentialGuardMonotonic(t *testing.T) {
	const secret = "sk-provider-secret-123456"
	bad := `{"id":"c1","type":"function","function":{"name":"pay","arguments":"{\"account\":\"` + secret + `\"}"}}`
	clean := `{"id":"c2","type":"function","function":{"name":"other","arguments":"{\"x\":1}"}}`
	safeOut := `"output":[{"type":"function_call","name":"other","arguments":"{\"x\":1}"}]`
	badOut := `"output":[{"type":"function_call","name":"pay","arguments":"{\"k\":\"` + secret + `\"}"}]`
	choices := func(calls ...string) string {
		return `"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[` + strings.Join(calls, ",") + `]},"finish_reason":"tool_calls"}]`
	}
	for name, body := range map[string]string{
		"hit, then a clean output list": `{` + choices(bad) + `,` + safeOut + `}`,
		"hit, then a clean tool call":   `{` + choices(bad, clean) + `}`,
		"clean choices, then a hit":     `{` + choices(clean) + `,` + badOut + `}`,
		"output first, hit in choices":  `{` + safeOut + `,` + choices(clean, bad) + `}`,
	} {
		if !maskBreaksBuffered([]byte(body), secret, false) {
			t.Errorf("%s: guard cleared", name)
		}
	}
	if maskBreaksBuffered([]byte(`{`+choices(clean)+`,`+safeOut+`}`), secret, false) {
		t.Error("a clean answer refused")
	}
	answer := `{"id":"x","object":"chat.completion","created":1,"model":"m",` + choices(bad) + `,` + safeOut + `}`
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_credential_in_output") || strings.Contains(w.Body.String(), secret) {
		t.Fatalf("relayed: %d %s", w.Code, w.Body.String())
	}
}

// M1: null is no string: a required string field that is null is missing.
func TestAudit75NullIsNoString(t *testing.T) {
	for obj, want := range map[string]bool{
		`{}`: false, `{"k":null}`: false, `{"k": null }`: false, `{"k":42}`: false, `{"k":{}}`: false,
		`{"k":""}`: true, `{"k":"x"}`: true,
	} {
		if _, ok := rawjson.String([]byte(obj), "k"); ok != want {
			t.Errorf("%s: string %v, want %v", obj, ok, want)
		}
	}
	if transcriptOK([]byte(`{"text":null}`)) || !transcriptOK([]byte(`{"text":""}`)) {
		t.Fatal("transcriptOK")
	}
	if outputItemsOK([]byte(`[{"type":null}]`)) {
		t.Fatal("an output item typed null accepted")
	}
	o := streamObserver{endpoint: "/audio/transcriptions"}
	o.event([]byte("data: {\"type\":\"transcript.text.done\",\"text\":null}\n\n"))
	if o.done || o.invalid == 0 {
		t.Fatalf("a null transcript ended the stream: done %v invalid %d", o.done, o.invalid)
	}

	var ctype, answer atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, ctype.Load().(string), strings.NewReader(answer.Load().(string))), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	transcribe := func(stream bool) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		mw.WriteField("model", "m")
		if stream {
			mw.WriteField("stream", "true")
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
	responses := func() *httptest.ResponseRecorder {
		return a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","store":false}`)
	}
	for _, c := range []struct {
		name, ctype, answer string
		send                func() *httptest.ResponseRecorder
		code                int
		inband              bool
	}{
		{"transcript null", "application/json", `{"text":null}`, func() *httptest.ResponseRecorder { return transcribe(false) }, 502, false},
		{"transcript silence", "application/json", `{"text":""}`, func() *httptest.ResponseRecorder { return transcribe(false) }, 200, false},
		{"streamed transcript null", "text/event-stream", "data: {\"type\":\"transcript.text.done\",\"text\":null}\n\n", func() *httptest.ResponseRecorder { return transcribe(true) }, 200, true},
		{"streamed transcript", "text/event-stream", "data: {\"type\":\"transcript.text.done\",\"text\":\"hi\"}\n\n", func() *httptest.ResponseRecorder { return transcribe(true) }, 200, false},
		{"response item typed null", "application/json", `{"id":"resp_1","object":"response","status":"completed","output":[{"type":null}]}`, responses, 502, false},
	} {
		ctype.Store(c.ctype)
		answer.Store(c.answer)
		b.cooldownUntil.Store(0)
		w := c.send()
		rec := s.usage.Recent(1)[0]
		if w.Code != c.code || (w.Code == 200 && strings.Contains(w.Body.String(), `"error"`) != c.inband) || (c.inband || c.code != 200) == (rec.Fail == "") {
			t.Errorf("%s: %d fail=%q %s", c.name, w.Code, rec.Fail, w.Body.String())
		}
	}
}

// M4: the status says when a server that is up doesn't have the model.
func TestAudit77ModelMissingStatus(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"x"}]}]}`, a15OK)
	for _, st := range s.scraper.attach() {
		st.healthy.Store(1)
	}
	b := s.router.Load().exact["m"].Backends[0]
	b.modelMissing.Store(true)
	st := s.backendStatuses()
	if len(st) != 1 || !st[0].ModelMissing || st[0].Health == "down" {
		t.Fatalf("%+v", st)
	}
}

// H1: a key start held in tool-call arguments goes out with them (nothing is cut, so nothing corrupts them); a whole key there still
// ends the answer in-band.
func TestAudit78HeldToolPrefixEnds(t *testing.T) {
	tool := func(args string) string {
		j, _ := json.Marshal(args)
		return "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"f\",\"arguments\":" + string(j) + "}}]},\"finish_reason\":null}]}\n\n"
	}
	end := "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
	_, body, rec := a78Stream(t, tool(`{"k":"sk-proj-`)+tool(`x"}`)+end)
	if strings.Contains(body, "upstream_credential_in_output") || rec.Error != "" || !strings.Contains(body, `sk-proj-`) {
		t.Fatalf("%s %q", body, rec.Error)
	}
	_, body, rec = a78Stream(t, tool(`{"k":"sk-proj-ABC0`)+tool(`123456789SECRET"}`)+end)
	if !strings.Contains(body, "upstream_credential_in_output") || rec.Error == "" || strings.Contains(body, "sk-proj-ABC0") {
		t.Fatalf("%s %q", body, rec.Error)
	}
}

// M4: a link in a schema (a default, an example) isn't media; the same
// link as a message image is.
func TestAudit80SchemaLinks(t *testing.T) {
	s, tok := a15Server(t, a80Config(t, "", ""), a15OK)
	s.scraper = nil
	tools := `"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"img":{"type":"object","default":{"image_url":"http://10.0.0.1/example.png"}}}}}}],` +
		`"response_format":{"type":"json_schema","json_schema":{"name":"x","schema":{"examples":[{"image_url":"http://10.0.0.1/e.png"}]}}}`
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],`+tools+`}`); w.Code != 200 {
		t.Fatalf("schema literal refused: %d %s", w.Code, w.Body.String())
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://10.0.0.1/example.png"}}]}]}`); w.Code != 400 {
		t.Fatalf("message image passed: %d", w.Code)
	}
}

// M3: a well-formed empty model list un-verifies a pinned model for
// readiness (not for routing) until a list shows it or a request succeeds;
// a failed or malformed list decides nothing.
func TestAudit84EmptyListUnverifies(t *testing.T) {
	var list atomic.Value
	list.Store(`{"data":[{"id":"up"}]}`)
	var status atomic.Int64
	status.Store(200)
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			resp := a14Response(r, "application/json", strings.NewReader(list.Load().(string)))
			resp.StatusCode = int(status.Load())
			return resp, nil
		}
		return a15OK(r)
	})
	b := s.router.Load().exact["m"].Backends[0]
	check := func() { s.scraper.checkListed(b.Backend) }
	check()
	if b.modelUnverified() {
		t.Fatal("listed, still unverified")
	}
	// Not authoritative: nothing changes.
	for _, c := range []struct {
		code int
		body string
	}{{500, `{"data":[]}`}, {403, `{"data":[]}`}, {200, `not json`}, {200, `{"object":"list"}`}, {200, `{"data":null}`}, {200, `{"data":[{"name":"x"}]}`}} {
		status.Store(int64(c.code))
		list.Store(c.body)
		check()
		if b.modelUnverified() {
			t.Fatalf("%d %s un-verified the model", c.code, c.body)
		}
	}
	// An empty list: unverified for readiness, still routed.
	status.Store(200)
	list.Store(`{"object":"list","data":[]}`)
	check()
	if !b.modelUnverified() || b.modelOut() {
		t.Fatalf("after an empty list: unverified %v, out %v", b.modelUnverified(), b.modelOut())
	}
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("not routed: %d %s", w.Code, w.Body.String())
	}
	if b.modelUnverified() {
		t.Fatal("a success since didn't re-verify it")
	}
	// Empty again, then listed: verified by the list.
	b.emptyListAt.Store(b.okAt.Load() + 1)
	if !b.modelUnverified() {
		t.Fatal("a newer empty list")
	}
	s2, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(list.Load().(string))), nil
	})
	b2 := s2.router.Load().exact["m"].Backends[0]
	list.Store(`{"data":[]}`)
	s2.scraper.checkListed(b2.Backend)
	list.Store(`{"data":[{"id":"up"}]}`)
	s2.scraper.checkListed(b2.Backend)
	if b2.modelUnverified() {
		t.Fatal("a list after the empty one didn't verify it")
	}
	empty := func(b string) bool { l, err := parseModelList([]byte(b)); return err == nil && l.empty }
	if !empty(`{"data":[]}`) || empty(`{"data":[{}]}`) || empty(`{}`) {
		t.Fatal("empty model list")
	}
}

// M3: a finished choice gets no more output; empty deltas and usage after
// it are fine, as is another choice's output.
func TestAudit85ClosedChoice(t *testing.T) {
	ch := func(i int, content, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		d := `{}`
		if content != "" {
			d = `{"content":"` + content + `"}`
		}
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":` + string(rune('0'+i)) + `,"delta":` + d + `,"finish_reason":` + f + `}]}` + "\n\n"
	}
	usage := `data: {"id":"c","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}` + "\n\n"
	for _, c := range []struct {
		name, req, stream string
		bad               bool
	}{
		{"late content", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`, ch(0, "first", "stop") + ch(0, "late", "") + "data: [DONE]\n\n", true},
		{"empty delta after", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`, ch(0, "first", "") + ch(0, "", "stop") + ch(0, "", "") + usage + "data: [DONE]\n\n", false},
		{"other choice", `{"model":"m","stream":true,"n":2,"messages":[{"role":"user","content":"hi"}]}`, ch(0, "a", "stop") + ch(1, "b", "") + ch(1, "", "stop") + "data: [DONE]\n\n", false},
	} {
		got, _ := a83Stream(t, "/v1/chat/completions", c.req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
		if c.bad && strings.Contains(got, "late") {
			t.Fatalf("%s: the late content was passed on", c.name)
		}
	}
}

// L1: timestamps are whole numbers a typed client reads.
func TestAudit85Timestamps(t *testing.T) {
	for v, ok := range map[string]bool{"": true, "null": true, "0": true, "1760000000": true, "1e100": false, "1.5": false, "-1": false, `"1"`: false} {
		if timestampOK([]byte(v)) != ok {
			t.Errorf("timestampOK(%s)", v)
		}
	}
	for created, code := range map[string]int{"1760000000": 200, "1e100": 502, "1.5": 502} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"c","object":"chat.completion","created":`+created+`,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}`)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != code {
			t.Errorf("created %s: %d %s", created, w.Code, w.Body.String())
		}
	}
	got, _ := a83Stream(t, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`,
		`data: {"id":"c","object":"chat.completion.chunk","created":1e100,"choices":[{"index":0,"delta":{"content":"x"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	if !strings.Contains(got, "upstream_invalid_event") {
		t.Fatalf("stream: %s", got)
	}
}

// M1: a message's content parts and audio have their known types.
func TestAudit86NestedShapes(t *testing.T) {
	for msg, code := range map[string]int{
		`{"role":"assistant","content":[42]}`:                                                                            502,
		`{"role":"assistant","content":[{"type":7}]}`:                                                                    502,
		`{"role":"assistant","content":[{"text":"hi"}]}`:                                                                 502,
		`{"role":"assistant","content":[{"type":"text","text":5}]}`:                                                      502,
		`{"role":"assistant","content":[{"type":"refusal","refusal":{}}]}`:                                               502,
		`{"role":"assistant","content":null,"audio":42}`:                                                                 502,
		`{"role":"assistant","content":null,"audio":{"id":"a","data":7}}`:                                                502,
		`{"role":"assistant","content":null,"audio":{"id":"a","expires_at":1.5}}`:                                        502,
		`{"role":"assistant","content":[{"type":"text","text":"hi"}]}`:                                                   200,
		`{"role":"assistant","content":[{"type":"thinking","thinking":{"x":1}}]}`:                                        200,
		`{"role":"assistant","content":null,"audio":{"id":"a","data":"AAAA","expires_at":1760000000,"transcript":"hi"}}`: 200,
		`{"role":"assistant","content":"hi","audio":null}`:                                                               200,
	} {
		if got := a86Buffered(t, a86Chat(msg)); got != code {
			t.Errorf("%s: %d, want %d", msg, got, code)
		}
	}
}

// M2: a buffered tool call has its id and name.
func TestAudit86BufferedToolIdentity(t *testing.T) {
	for msg, code := range map[string]int{
		`{"role":"assistant","content":null,"tool_calls":[{"type":"function","function":{"name":"f","arguments":"{}"}}]}`:           502,
		`{"role":"assistant","content":null,"tool_calls":[{"id":"","type":"function","function":{"name":"f","arguments":"{}"}}]}`:   502,
		`{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"arguments":"{}"}}]}`:            502,
		`{"role":"assistant","content":null,"function_call":{"arguments":"{}"}}`:                                                    502,
		`{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}`: 200,
		`{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"custom","custom":{"name":"f","input":"x"}}]}`:          200,
		`{"role":"assistant","content":null,"function_call":{"name":"f","arguments":"{}"}}`:                                         200,
	} {
		if got := a86Buffered(t, a86Chat(msg)); got != code {
			t.Errorf("%s: %d, want %d", msg, got, code)
		}
	}
}

// a86Chat is a buffered chat answer whose message is msg.
func a86Chat(msg string) string {
	return `{"id":"c","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":` + msg + `,"finish_reason":"stop"}]}`
}

// a86Buffered sends a chat request to a backend answering body.
func a86Buffered(t *testing.T, body string) int {
	t.Helper()
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(body)), nil
	})
	s.scraper = nil
	return a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`).Code
}

// M2: a finished tool call carries its payload as a string: function
// arguments, a custom tool's input, a legacy function_call's arguments.
func TestAudit89ToolPayload(t *testing.T) {
	answer := func(msg string) string {
		return `{"id":"c","object":"chat.completion","choices":[{"index":0,"message":` + msg + `,"finish_reason":"tool_calls"}]}`
	}
	tools := func(call string) string { return `{"role":"assistant","content":null,"tool_calls":[` + call + `]}` }
	for msg, code := range map[string]int{
		tools(`{"id":"c1","type":"function","function":{"name":"f"}}`):                      502,
		tools(`{"id":"c1","type":"function","function":{"name":"f","arguments":null}}`):     502,
		tools(`{"id":"c1","type":"custom","custom":{"name":"f"}}`):                          502,
		`{"role":"assistant","content":null,"function_call":{"name":"f"}}`:                  502,
		tools(`{"id":"c1","type":"function","function":{"name":"f","arguments":""}}`):       200,
		tools(`{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}`):     200,
		tools(`{"id":"c1","type":"custom","custom":{"name":"f","input":"x"}}`):              200,
		`{"role":"assistant","content":null,"function_call":{"name":"f","arguments":"{}"}}`: 200,
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(answer(msg))), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != code {
			t.Errorf("%s: %d, want %d: %s", msg, w.Code, code, w.Body.String())
		}
	}
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`
	chunk := func(delta, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":` + delta + `,"finish_reason":` + f + `}]}` + "\n\n"
	}
	head := `{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f"}}]}`
	args := `{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}`
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"finished without arguments", chunk(head, "") + chunk(`{}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"[DONE] without arguments", chunk(head, "") + "data: [DONE]\n\n", true},
		{"legacy without arguments", chunk(`{"function_call":{"name":"f"}}`, "") + chunk(`{}`, "function_call") + "data: [DONE]\n\n", true},
		{"arguments later", chunk(head, "") + chunk(args, "") + chunk(`{}`, "tool_calls") + "data: [DONE]\n\n", false},
		{"empty arguments", chunk(`{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":""}}]}`, "tool_calls") + "data: [DONE]\n\n", false},
	} {
		got, b := a83Stream(t, "/v1/chat/completions", req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
		if c.bad && (strings.Contains(got, "[DONE]") || !b.coolingAt(time.Now().UnixNano())) {
			t.Fatalf("%s: [DONE] passed on, or the backend not cooled: %s", c.name, got)
		}
	}
}

// M3: a Responses refusal part's refusal is a string, buffered and in the
// stream's final output.
func TestAudit89RefusalType(t *testing.T) {
	response := func(refusal string) string {
		return `{"id":"r","object":"response","status":"completed","output":[{"type":"message","id":"msg","role":"assistant","status":"completed","content":[{"type":"refusal","refusal":` + refusal + `}]}]}`
	}
	for refusal, code := range map[string]int{`123`: 502, `null`: 502, `"no"`: 200} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(response(refusal))), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`); w.Code != code {
			t.Errorf("%s: %d, want %d: %s", refusal, w.Code, code, w.Body.String())
		}
		got, _ := a83Stream(t, "/v1/responses", `{"model":"m","stream":true,"input":"hi"}`, `data: {"type":"response.completed","response":`+response(refusal)+`}`+"\n\n")
		if strings.Contains(got, "upstream_invalid_event") != (code == 502) {
			t.Errorf("stream %s: %s", refusal, got)
		}
	}
}

// M1: a chat tool call's type and payload agree (function with function,
// custom with custom; no other kind), buffered and across a stream's
// fragments.
func TestAudit92ToolCallForm(t *testing.T) {
	answer := func(call string) string {
		return `{"id":"c","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[` + call + `]},"finish_reason":"tool_calls"}]}`
	}
	for call, code := range map[string]int{
		`{"id":"c1","type":"function","custom":{"name":"f","input":"{}"}}`:                                        502,
		`{"id":"c1","type":"custom","function":{"name":"f","arguments":"{}"}}`:                                    502,
		`{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"},"custom":{"name":"f","input":""}}`: 502,
		`{"id":"c1","type":"function","function":{"name":"f"},"custom":{"input":"{}"}}`:                           502,
		`{"id":"c1","type":"tool","function":{"name":"f","arguments":"{}"}}`:                                      502,
		`{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}`:                                  200,
		`{"id":"c1","type":"custom","custom":{"name":"f","input":"x"}}`:                                           200,
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(answer(call))), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != code {
			t.Errorf("%s: %d, want %d: %s", call, w.Code, code, w.Body.String())
		}
	}
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`
	chunk := func(calls, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[` + calls + `]},"finish_reason":` + f + `}]}` + "\n\n"
	}
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"function type, custom payload", chunk(`{"index":0,"id":"c1","type":"function","custom":{"name":"f","input":"{}"}}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"function then custom fragment", chunk(`{"index":0,"id":"c1","type":"function","function":{"name":"f"}}`, "") + chunk(`{"index":0,"custom":{"input":"{}"}}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"custom name, function arguments", chunk(`{"index":0,"id":"c1","custom":{"name":"f"}}`, "") + chunk(`{"index":0,"function":{"arguments":"{}"}}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"unknown type", chunk(`{"index":0,"id":"c1","type":"tool","function":{"name":"f","arguments":"{}"}}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"fragmented function call", chunk(`{"index":0,"id":"c1","type":"function","function":{"name":"f"}}`, "") + chunk(`{"index":0,"function":{"arguments":"{}"}}`, "tool_calls") + "data: [DONE]\n\n", false},
		{"custom call", chunk(`{"index":0,"id":"c1","type":"custom","custom":{"name":"f","input":"x"}}`, "tool_calls") + "data: [DONE]\n\n", false},
	} {
		got, b := a83Stream(t, "/v1/chat/completions", req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
		if c.bad && (strings.Contains(got, "[DONE]") || !b.coolingAt(time.Now().UnixNano())) {
			t.Fatalf("%s: [DONE] passed on, or the backend not cooled: %s", c.name, got)
		}
	}
}

// M5: a Responses request asking the provider to run a tool (MCP, web
// search...) goes only to a backend that allows it (provider_tools).
func TestAudit92ProviderTools(t *testing.T) {
	ok := `{"id":"r","object":"response","status":"completed","output":[]}`
	for _, c := range []struct {
		name, cfg, tools string
		code             int
	}{
		{"mcp refused", `{"url":"http://gpu/v1","metrics":"off"}`, `[{"type":"mcp","server_label":"x","server_url":"http://10.0.0.5/mcp"}]`, 400},
		{"web search refused", `{"url":"http://gpu/v1","metrics":"off"}`, `[{"type":"web_search"}]`, 400},
		{"untyped tool refused", `{"url":"http://gpu/v1","metrics":"off"}`, `[{"name":"f"}]`, 400},
		{"allowed", `{"url":"http://gpu/v1","metrics":"off","provider_tools":true}`, `[{"type":"mcp","server_label":"x","server_url":"https://mcp.example.com"}]`, 200},
		{"function and custom", `{"url":"http://gpu/v1","metrics":"off"}`, `[{"type":"function","name":"f","parameters":{}},{"type":"custom","name":"g"}]`, 200},
	} {
		var calls atomic.Int64
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[`+c.cfg+`]}]}`, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return a14Response(r, "application/json", strings.NewReader(ok)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","tools":`+c.tools+`}`)
		if w.Code != c.code || c.code == 400 && (!strings.Contains(w.Body.String(), "provider_tools_not_allowed") || calls.Load() != 0) {
			t.Fatalf("%s: %d %s (%d calls)", c.name, w.Code, w.Body.String(), calls.Load())
		}
	}
	// A fallback that allows them takes the request.
	var hosts []string
	s, tok := a15Server(t, `{"models":[{"name":"m","fallbacks":["n"],"backends":[{"url":"http://local/v1","metrics":"off"}]},{"name":"n","backends":[{"url":"http://cloud/v1","metrics":"off","provider_tools":true}]}]}`, func(r *http.Request) (*http.Response, error) {
		hosts = append(hosts, r.URL.Host)
		return a14Response(r, "application/json", strings.NewReader(ok)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","tools":[{"type":"web_search"}]}`); w.Code != 200 || strings.Join(hosts, ",") != "cloud" {
		t.Fatalf("fallback: %d %s via %v", w.Code, w.Body.String(), hosts)
	}
	if providerTool(map[string]json.RawMessage{"tools": json.RawMessage(`[{"type":"function"},{"type":"code_interpreter"}]`)}) != "code_interpreter" {
		t.Fatal("providerTool")
	}
}

// C1: when each event is let go depends on lengths only: the same events
// with a right and a wrong guess are released at the same points. An event
// without text goes as soon as it is the oldest.
func TestAudit93ReleaseSchedule(t *testing.T) {
	schedule := func(guess string) []int {
		g := newSplitGuard(a93Key)
		var out []int
		for _, ev := range []string{
			`{"choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
			a93ChunkData("Repeat: "), a93ChunkData(guess[:8]), a93ChunkData(guess[8:]),
			a93ChunkData(" more"), `{"choices":[{"index":0,"delta":{}}]}`,
			a93ChunkData(" words that"), a93ChunkData(" follow the guess"), a93ChunkData(" until it goes"),
		} {
			if _, cut := g.check([]byte(ev)); cut {
				t.Fatalf("%q cut", ev)
			}
			g.push([]byte(ev), false, true)
			n := 0
			for g.next(false) != nil {
				n++
			}
			out = append(out, n)
		}
		return out
	}
	r, w := schedule(a93Key[:10]), schedule(a93Key[:9]+"Z")
	if fmt.Sprint(r) != fmt.Sprint(w) {
		t.Fatalf("right %v, wrong %v", r, w)
	}
	if r[0] != 1 {
		t.Fatalf("the role-only event was held: %v", r)
	}
	total := 0
	for _, n := range r {
		total += n
	}
	if total < 3 || total == len(r) {
		t.Fatalf("schedule %v: nothing released, or nothing held", r)
	}
}

func a93ChunkData(s string) string {
	d, _ := sse.Data([]byte(a93Chunk(s)))
	return strings.TrimSpace(string(d))
}

// M3: an auth probe answered with no usable choice leaves the key refused.
func TestAudit99ProbeNeedsUsableChoice(t *testing.T) {
	var answer atomic.Value
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://cloud/v1","model":"up","api_key":"sk-provider-0123456789","metrics":"off","auth_probe":true}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(answer.Load().(string))), nil
	})
	r := s.router.Load().exact["m"]
	b := r.Backends[0]
	a := attempt{route: r, backend: b}
	for _, bad := range []string{`{"choices":[]}`, `{"choices":[null]}`, `{"choices":[{"index":0}]}`, `{"choices":[{"index":0,"message":"x"}]}`} {
		b.noteAnswer(401, "", time.Second, b.epoch.Load())
		time.Sleep(time.Millisecond)
		answer.Store(bad)
		s.scraper.authProbe(a)
		if !b.authFailed.Load() {
			t.Fatalf("%s cleared the refusal", bad)
		}
	}
	answer.Store(`{"choices":[{"index":0,"message":{"role":"assistant","content":"p"},"finish_reason":"length"}]}`)
	s.scraper.authProbe(a)
	if b.authFailed.Load() {
		t.Fatal("a usable answer didn't clear the refusal")
	}
}

// M1: a buffered answer without any choice is no answer: 502, and no
// evidence the deployment works (a refused credential stays refused). Some
// but not all of n choices is still a partial 200, and a stream's usage-only
// chunk (no choices) is still fine.
func TestAudit100EmptyChoicesNoRecovery(t *testing.T) {
	var answer atomic.Value
	answer.Store(`{"id":"c","object":"chat.completion","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":0,"total_tokens":1}}`)
	stream := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"hi"},"finish_reason":null}]}

data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: {"id":"c","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}

data: [DONE]

`
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://cloud/v1","api_key":"sk-provider-0123456789","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" {
			return a14Response(r, "application/json", strings.NewReader(`{"data":[]}`)), nil
		}
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"stream":true`) {
			return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
		}
		return a14Response(r, "application/json", strings.NewReader(answer.Load().(string))), nil
	})
	for _, st := range s.scraper.attach() {
		st.healthy.Store(1)
	}
	b := s.router.Load().exact["m"].Backends[0]
	b.noteAnswer(401, "", time.Second, b.epoch.Load())
	b.cooldownUntil.Store(0) // its cooldown ran out: the next request goes there
	time.Sleep(time.Millisecond)
	chat := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	w := a14Request(s, tok, "/v1/chat/completions", chat)
	if w.Code != 502 || w.Header().Get("X-LLModelRouter-Partial") != "" {
		t.Fatalf("no choices: %d partial %q %s", w.Code, w.Header().Get("X-LLModelRouter-Partial"), w.Body.String())
	}
	if !b.authFailed.Load() {
		t.Fatal("an answer without choices cleared the refused credential")
	}
	ready := httptest.NewRecorder()
	s.routes().ServeHTTP(ready, httptest.NewRequest("GET", "/ready", nil))
	if ready.Code != 503 {
		t.Fatalf("/ready after an empty answer: %d %s", ready.Code, ready.Body.String())
	}
	// Some of n: relayed, partial.
	answer.Store(`{"id":"c","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"a"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	w = a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n":2,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || w.Header().Get("X-LLModelRouter-Partial") != "choices 1/2" {
		t.Fatalf("one of two choices: %d partial %q", w.Code, w.Header().Get("X-LLModelRouter-Partial"))
	}
	// A stream ending in a usage-only chunk.
	w = a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"usage"`) || strings.Contains(w.Body.String(), `"error"`) {
		t.Fatalf("stream with a usage chunk: %d %s", w.Code, w.Body.String())
	}
	if r := s.usage.Recent(1)[0]; r.incomplete() {
		t.Fatalf("stream recorded incomplete: %+v", r.Error)
	}
}

// M2: output the credential guard still held when the client left was never
// delivered: client_gone, though no write failed. Unkeyed, the same chunk is
// written at once, and the request is a success.
func TestAudit104HeldOutputLostOnDisconnect(t *testing.T) {
	chunk := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}` + "\n\n"
	for _, c := range []struct {
		secret string
		gone   bool
	}{{"sk-provider-private-abcdef123456789", true}, {"", false}} {
		ctx, cancel := context.WithCancelCause(context.Background())
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: &a104Body{chunk: chunk, cancel: cancel}}
		r := Record{Endpoint: "/chat/completions", Stream: true, choices: 1, wantChoices: 1}
		w := httptest.NewRecorder()
		var last atomic.Int64
		last.Store(time.Now().UnixNano())
		(&Server{}).relay(w, resp, &r, false, false, time.Now(), nil, time.Minute, ctx, cancel, &last, c.secret,
			&Config{MaxResponseMB: 64, MaxBufferedMB: 512, ErrorDetail: "class"}, nil)
		cancel(nil)
		delivered := strings.Contains(w.Body.String(), `"ok"`)
		if gone := r.Fail == failClientGone; gone != c.gone || delivered == c.gone {
			t.Fatalf("keyed=%v: fail %q error %q, delivered %v", c.secret != "", r.Fail, r.Error, delivered)
		}
	}
}

// a104Body yields its chunk, then the client leaves: the next read cancels
// the request (a cause that isn't the router's) and fails, as the transport
// does.
type a104Body struct {
	chunk  string
	cancel context.CancelCauseFunc
}

func (b *a104Body) Read(p []byte) (int, error) {
	if b.chunk != "" {
		n := copy(p, b.chunk)
		b.chunk = b.chunk[n:]
		return n, nil
	}
	b.cancel(errors.New("client went away"))
	return 0, context.Canceled
}

func (b *a104Body) Close() error { return nil }

// H1: a stream cut off by max_tokens (finish "length") in the middle of a
// tool call is a normal answer: relayed whole, recorded a success, and the
// backend isn't cooled. A tool_calls finish with the call incomplete is
// still refused.
func TestAudit107TruncatedToolCallNotAFailure(t *testing.T) {
	frag := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"get_weather"}}]},"finish_reason":null}]}` + "\n\n"
	end := func(finish string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"` + finish + `"}]}` + "\n\ndata: [DONE]\n\n"
	}
	body := `{"model":"m","stream":true,"max_tokens":5,"tools":[{"type":"function","function":{"name":"get_weather","parameters":{"type":"object"}}}],"messages":[{"role":"user","content":"weather?"}]}`
	for _, c := range []struct {
		finish string
		ok     bool
	}{{"length", true}, {"content_filter", true}, {"tool_calls", false}, {"stop", false}} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(frag+end(c.finish))), nil
		})
		s.scraper = nil
		b := s.router.Load().exact["m"].Backends[0]
		w := a14Request(s, tok, "/v1/chat/completions", body)
		rec := s.usage.Recent(1)[0]
		invalid := strings.Contains(w.Body.String(), "upstream_invalid_event")
		cooled := b.cooldownUntil.Load() > time.Now().UnixNano()
		if c.ok && (invalid || rec.incomplete() || cooled || !strings.Contains(w.Body.String(), `"finish_reason":"`+c.finish+`"`)) {
			t.Fatalf("%s: invalid=%v failed=%q cooled=%v body=%s", c.finish, invalid, rec.Error, cooled, w.Body.String())
		}
		if !c.ok && !invalid {
			t.Fatalf("%s with an incomplete tool call was relayed as whole: %s", c.finish, w.Body.String())
		}
	}
}

// M2: n_predict 0 asks for no output: max_tokens 0 on legacy completions,
// refused where it can't be asked; below 0 is no limit (the ceiling decides).
func TestAudit109NPredictZero(t *testing.T) {
	var sent atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","max_output_tokens":8,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		data, _ := io.ReadAll(r.Body)
		var m map[string]json.RawMessage
		json.Unmarshal(data, &m)
		sent.Store(m)
		return a14Response(r, "application/json", strings.NewReader(`{"id":"c","object":"text_completion","choices":[{"index":0,"text":"","finish_reason":"length"}],"usage":{"prompt_tokens":2,"completion_tokens":0,"total_tokens":2}}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/completions", `{"model":"m","prompt":"hi","n_predict":0,"echo":true,"logprobs":1}`); w.Code != 200 {
		t.Fatalf("completions n_predict 0: %d %s", w.Code, w.Body.String())
	}
	if m := sent.Load().(map[string]json.RawMessage); string(m["max_tokens"]) != "0" {
		t.Fatalf("completions n_predict 0 sent max_tokens %s", m["max_tokens"])
	}
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n_predict":0,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 400 {
		t.Fatalf("chat n_predict 0: %d", w.Code)
	}
	var sent2 atomic.Value
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","max_output_tokens":8,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a108Sent(&sent2))
	s2.scraper = nil
	if w := a14Request(s2, tok2, "/v1/chat/completions", `{"model":"m","n_predict":-1,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("chat n_predict -1: %d", w.Code)
	}
	m := sent2.Load().(map[string]json.RawMessage)
	if c := string(m["max_tokens"]) + string(m["max_completion_tokens"]); c != "8" {
		t.Fatalf("chat n_predict -1 with a ceiling of 8 sent cap %q", c)
	}
}

// M2: a tool call with nothing in it ([], [ ], {}) is no output: [DONE]
// after it alone is a stream cut short. A real call finished as tool_calls
// is an answer.
func TestAudit112EmptyToolCallsNotOutput(t *testing.T) {
	chunk := func(delta, finish string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":` + delta + `,"finish_reason":` + finish + `}]}` + "\n\n"
	}
	done := "data: [DONE]\n\n"
	for _, c := range []struct {
		name, wire string
		ok         bool
	}{
		{"tool_calls []", chunk(`{"role":"assistant","tool_calls":[]}`, "null") + done, false},
		{"tool_calls [ ]", chunk(`{"role":"assistant","tool_calls":[ ]}`, "null") + done, false},
		{"function_call {}", chunk(`{"role":"assistant","function_call":{ }}`, "null") + done, false},
		{"tool_calls null", chunk(`{"role":"assistant","tool_calls":null}`, "null") + done, false},
		{"a real call", chunk(`{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"f","arguments":""}}]}`, "null") +
			chunk(`{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}`, "null") + chunk(`{}`, `"tool_calls"`) + done, true},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.wire)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}],"messages":[{"role":"user","content":"hi"}]}`)
		rec := s.usage.Recent(1)[0]
		inBand := strings.Contains(w.Body.String(), `"error"`)
		if c.ok && (rec.Error != "" || inBand) {
			t.Fatalf("%s: failed %q, body %s", c.name, rec.Error, w.Body.String())
		}
		if !c.ok && (rec.Error == "" || !inBand) {
			t.Fatalf("%s: recorded a success, body %s", c.name, w.Body.String())
		}
	}
}

// echo's repeats come from the same n the request is sent with (a default's
// too), validated once.
func TestAudit113EchoFromFacts(t *testing.T) {
	rt := buildRouter(a14Cfg(t, `{"models":[{"name":"m","defaults":{"n":3},"backends":[{"url":"http://gpu/v1"}]}]}`), nil)
	r := rt.exact["m"]
	for _, c := range []struct {
		body string
		want int
	}{
		{`{"prompt":"hi","echo":true}`, 3},
		{`{"prompt":"hi","echo":true,"n":2}`, 2},
		{`{"prompt":"hi"}`, 0},
		{`{"prompt":"hi","echo":false}`, 0},
	} {
		var req map[string]json.RawMessage
		json.Unmarshal([]byte(c.body), &req)
		p, perr := prepareAttempt(req, nil, "/completions", r, r.Backends[0], "m", false, 0, false)
		if perr != nil || p.echoN != c.want {
			t.Errorf("%s: echoN %d, want %d (%v)", c.body, p.echoN, c.want, perr)
		}
	}
}

// A request's facts depend on its route, not on the backend it goes to:
// planning reads them once per route (factsFor), so nothing prepareFrom does
// per backend (engine_fields, cap_field) may change one.
func TestAudit113FactsIgnoreBackend(t *testing.T) {
	var extra []string
	for k := range engineOnlyFields {
		extra = append(extra, `"`+k+`":{"max_tokens":9,"n":5,"tools":[1]}`)
	}
	rt := buildRouter(a14Cfg(t, `{"models":[{"name":"m","max_output_tokens":64,"backends":[{"url":"http://gpu/v1"}]}]}`), nil)
	r := rt.exact["m"]
	backends := []*binding{
		{capField: "max_tokens"},
		{capField: "max_completion_tokens"},
		{capField: "max_tokens", openAI: true, engineOK: map[string]bool{}},
		{capField: "max_completion_tokens", engineOK: map[string]bool{"chat_template": true}},
	}
	all := map[string]bool{}
	for k := range engineOnlyFields {
		all[k] = true
	}
	backends = append(backends, &binding{capField: "max_tokens", engineOK: all})
	for endpoint, input := range map[string]string{
		"/chat/completions": `"messages":[{"role":"user","content":[{"type":"text","text":"hi"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]}],"n":2,"best_of":3,"tool_choice":"required","temperature":0,"response_format":{"type":"json_schema","json_schema":{"name":"x","schema":{}}}`,
		"/completions":      `"prompt":["a","b"],"n":2,"best_of":2,"echo":true,"min_tokens":4`,
		"/responses":        `"input":"hi","text":{"format":{"type":"json_object"}}`,
	} {
		var req map[string]json.RawMessage
		js := `{` + input + `,"max_tokens":200,"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}],` + strings.Join(extra, ",") + `,"chat_template_kwargs":{"enable_thinking":false}}`
		if err := json.Unmarshal([]byte(js), &req); err != nil {
			t.Fatal(err)
		}
		var first *reqFacts
		for i, b := range backends {
			p, perr := prepareAttempt(req, nil, endpoint, r, b, "m", true, 1, true)
			if perr != nil {
				t.Fatalf("%s backend %d: %v", endpoint, i, perr.msg)
			}
			if first == nil {
				first = &p.reqFacts
				if p.maxTokens != 64 || p.choices == 0 {
					t.Fatalf("%s: facts not read: %+v", endpoint, p.reqFacts)
				}
				continue
			}
			if !reflect.DeepEqual(*first, p.reqFacts) {
				t.Errorf("%s: backend %d's facts %+v, backend 0's %+v", endpoint, i, p.reqFacts, *first)
			}
		}
	}
}

// What planning reads (factsFor: prepareFrom without encoding) is what the
// attempt sends (prepare: with it), defaults, overrides and the ceiling
// applied.
func TestAudit113PlanEqualsSend(t *testing.T) {
	rt := buildRouter(a14Cfg(t, `{"models":[{"name":"m","max_output_tokens":100,"defaults":{"n":2,"temperature":0,"max_tokens":500},"overrides":{"best_of":3,"n_predict":null},"backends":[{"url":"http://gpu/v1","cap_field":"max_tokens"}]}]}`), nil)
	r := rt.exact["m"]
	for _, endpoint := range []string{"/chat/completions", "/completions"} {
		var req map[string]json.RawMessage
		json.Unmarshal([]byte(`{"prompt":"hi","messages":[{"role":"user","content":"hi"}],"echo":true}`), &req)
		plan, perr := prepareAttempt(req, nil, endpoint, r, r.Backends[0], "m", false, 0, false)
		if perr != nil {
			t.Fatalf("%s: %v", endpoint, perr.msg)
		}
		sent, perr := prepareAttempt(req, nil, endpoint, r, r.Backends[0], "m", false, 0, true)
		if perr != nil {
			t.Fatalf("%s: %v", endpoint, perr.msg)
		}
		if !reflect.DeepEqual(plan.reqFacts, sent.reqFacts) {
			t.Fatalf("%s: planned %+v, sent %+v", endpoint, plan.reqFacts, sent.reqFacts)
		}
		if sent.maxTokens != 100 || sent.choices != 2 || sent.gens != 3 || !sent.rec.greedy {
			t.Fatalf("%s: %+v", endpoint, sent.reqFacts)
		}
		var body map[string]json.RawMessage
		json.Unmarshal(sent.payload, &body)
		if string(body["n"]) != "2" || string(body["best_of"]) != "3" {
			t.Fatalf("%s: sent %s", endpoint, sent.payload)
		}
	}
}

// H1: a status no answer has is a 502 before anything is written: never
// relayed (WriteHeader panicked on 000), never retried, charged as work
// that may have run, and the deployment cools.
func TestAudit115InvalidStatus(t *testing.T) {
	bodies := map[string]string{
		"sse":    "Content-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
		"json":   "Content-Type: application/json\r\nConnection: close\r\n\r\n{\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}",
		"binary": "Content-Type: application/octet-stream\r\nConnection: close\r\n\r\n\x00\x01\x02",
	}
	for _, status := range []string{"000 Broken", "099 Odd", "101 Switching Protocols", "700 Odd"} {
		for kind, rest := range bodies {
			s, tok := a15Server(t, a115Cfg, a15OK)
			s.scraper = nil
			a115Quota(t, s, tok)
			a115Wire(t, s, "HTTP/1.1 "+status+"\r\n"+rest)
			var w *httptest.ResponseRecorder
			func() {
				defer func() {
					if p := recover(); p != nil {
						t.Fatalf("%s %s: panicked: %v", status, kind, p)
					}
				}()
				w = a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":`+fmt.Sprint(kind == "sse")+`,"messages":[{"role":"user","content":"hi"}]}`)
			}()
			if w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_bad_status") {
				t.Fatalf("%s %s: %d %s", status, kind, w.Code, w.Body.String())
			}
			r := s.usage.Recent(1)[0]
			if r.Fail != failProtocol || !r.TokensUnknown || !r.ChargedHold || r.Attempts > 1 || r.TotalTokens == 0 {
				t.Fatalf("%s %s: record %+v", status, kind, r)
			}
			if strings.Contains(r.Error, "Broken") || strings.Contains(r.Error, "Odd") {
				t.Fatalf("%s %s: the backend's reason text kept: %q", status, kind, r.Error)
			}
			if b := s.router.Load().exact["m"].Backends[0]; !b.coolingAt(time.Now().UnixNano()) {
				t.Fatalf("%s %s: deployment not cooled", status, kind)
			}
			mw := httptest.NewRecorder()
			s.handlePromMetrics(mw, httptest.NewRequest("GET", "/metrics", nil))
			if !strings.Contains(mw.Body.String(), `outcome="protocol"} 1`) {
				t.Fatalf("%s %s: no protocol attempt in metrics", status, kind)
			}
		}
	}
}

// M3: only a model list shows a refused credential accepted: a 200 that
// isn't one ({}, "data": null, an error object) leaves the refusal.
func TestAudit115ListClearsRefusalOnlyWhenList(t *testing.T) {
	for answer, clears := range map[string]bool{
		`{}`:            false,
		`{"data":null}`: false,
		`{"error":{"message":"invalid upstream credential","code":"invalid_api_key"}}`: false,
		`{"data":[]}`:           true,
		`{"data":[{"id":"m"}]}`: true,
	} {
		s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(answer)), nil
		})
		b := s.router.Load().exact["m"].Backends[0].Backend
		b.markAuthFailed(time.Second)
		b.authFailedAt.Store(time.Now().Add(-time.Second).UnixNano())
		s.scraper.checkListed(b)
		if b.authFailed.Load() == clears {
			t.Errorf("%s: refused %v after the list check", answer, b.authFailed.Load())
		}
		if !clears && b.listUndecided.Load() == 0 {
			t.Errorf("%s: not left for auth_probe", answer)
		}
	}
}

// M2: a buffered answer whose choice has finish_reason null is relayed but
// recorded partial, with a header; a missing finish_reason, stop and length
// aren't.
func TestAudit116NullFinishPartial(t *testing.T) {
	for _, c := range []struct {
		path, req, answer string
		partial           bool
	}{
		{"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			`{"choices":[{"index":0,"message":{"role":"assistant","content":"half an"},"finish_reason":null}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`, true},
		{"/v1/completions", `{"model":"m","prompt":"hi"}`,
			`{"choices":[{"index":0,"text":"half an","finish_reason":null}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`, true},
		{"/v1/chat/completions", `{"model":"m","n":2,"messages":[{"role":"user","content":"hi"}]}`,
			`{"choices":[{"index":0,"message":{"role":"assistant","content":"a"},"finish_reason":"stop"},{"index":1,"message":{"role":"assistant","content":"b"},"finish_reason":null}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`, true},
		{"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, false},
		{"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"length"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, false},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.answer)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, c.path, c.req)
		if w.Code != 200 || w.Body.String() == "" {
			t.Fatalf("%s: %d %s", c.answer, w.Code, w.Body)
		}
		rec := s.usage.Recent(1)[0]
		hdr := w.Header().Values("X-LLModelRouter-Partial")
		if got := rec.Fail == failPartial && rec.NullFinish && len(hdr) == 1 && hdr[0] == "finish_reason null"; got != c.partial {
			t.Errorf("%s: fail %q null_finish %v header %q", c.answer, rec.Fail, rec.NullFinish, hdr)
		}
		if c.partial && servedOutcome(200, &rec, false) != outcomePartial {
			t.Errorf("%s: attempt outcome %v", c.answer, servedOutcome(200, &rec, false))
		}
		closeStores(s)
	}
}

// M4: a buffered choice without finish_reason (or with "") is partial,
// unless the backend sets lenient_finish; null stays partial either way;
// streams are unchanged.
func TestAudit118MissingFinishPartial(t *testing.T) {
	answers := map[string]string{
		"missing": `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
		"empty":   `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":""}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
		"null":    `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":null}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
		"stop":    `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
		"legacy":  `{"choices":[{"index":0,"text":"ok"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
	}
	for _, lenient := range []bool{false, true} {
		for kind, answer := range answers {
			s, tok := a15Server(t, fmt.Sprintf(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","lenient_finish":%v}]}]}`, lenient), func(r *http.Request) (*http.Response, error) {
				return a14Response(r, "application/json", strings.NewReader(answer)), nil
			})
			s.scraper = nil
			path, req := "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
			if kind == "legacy" {
				path, req = "/v1/completions", `{"model":"m","prompt":"hi"}`
			}
			w := a14Request(s, tok, path, req)
			rec := s.usage.Recent(1)[0]
			wantMissing := (kind == "missing" || kind == "empty" || kind == "legacy") && !lenient
			wantPartial := wantMissing || kind == "null"
			hdr := strings.Join(w.Header().Values("X-LLModelRouter-Partial"), ",")
			if w.Code != 200 || rec.MissingFinish != wantMissing || (rec.Fail == failPartial) != wantPartial ||
				strings.Contains(hdr, "finish_reason missing") != wantMissing {
				t.Errorf("lenient %v %s: %d missing_finish %v fail %q header %q", lenient, kind, w.Code, rec.MissingFinish, rec.Fail, hdr)
			}
			closeStores(s)
		}
	}
	// A stream with no finish_reason, ended by [DONE], is complete.
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	defer closeStores(s)
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec := s.usage.Recent(1)[0]; rec.Fail != "" || rec.MissingFinish {
		t.Fatalf("stream: fail %q missing_finish %v", rec.Fail, rec.MissingFinish)
	}
}

// L1: an allowed_tools tool_choice requires a call only in required mode;
// An earlier build recorded every object as tool_required.
func TestAudit123AllowedToolsMode(t *testing.T) {
	for choice, want := range map[string]bool{
		`"auto"`:     false,
		`"none"`:     false,
		`"required"`: true,
		`{"type":"function","function":{"name":"f"}}`: true,
		`{"type":"custom","custom":{"name":"g"}}`:     true,
		`{"type":"allowed_tools","allowed_tools":{"mode":"auto","tools":[{"type":"function","function":{"name":"f"}}]}}`:     false,
		`{"type":"allowed_tools","allowed_tools":{"mode":"required","tools":[{"type":"function","function":{"name":"f"}}]}}`: true,
		`{"type":"allowed_tools","mode":"auto","tools":[{"type":"function","name":"f"}]}`:                                    false,
		`{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"f"}]}`:                                true,
		`{"type":"file_search"}`: true,
		`{}`:                     false,
		`{"type":5}`:             false,
	} {
		req := map[string]json.RawMessage{
			"tools":       json.RawMessage(`[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}]`),
			"tool_choice": json.RawMessage(choice),
		}
		if f := readRecFacts(req); f.toolRequired != want {
			t.Errorf("tool_choice %s: tool_required %t, want %t", choice, f.toolRequired, want)
		}
	}
}

// L1: an audio-only streamed answer isn't recorded as empty; a genuinely
// empty one still is.
func TestAudit126AudioOnlyNotEmpty(t *testing.T) {
	const finish = `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	for _, c := range []struct {
		name, stream string
		empty        bool
	}{
		{"audio only", `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"audio":{"id":"a","data":"UklGRg=="}}}]}` + "\n\n" + finish, false},
		{"text", `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"ok"}}]}` + "\n\n" + finish, false},
		{"empty", `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":""},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n", true},
	} {
		s, tok := a15Server(t, a125Cfg, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.stream)), nil
		})
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		rec := s.usage.Recent(1)[0]
		if rec.Error != "" || rec.NoContent != c.empty {
			t.Errorf("%s: error %q, no_content %v (want %v): %s", c.name, rec.Error, rec.NoContent, c.empty, w.Body)
		}
		closeStores(s)
	}
}
