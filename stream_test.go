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
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSSECompletionDetection(t *testing.T) {
	chunk := func(idx int, content, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		return fmt.Sprintf("data: {\"choices\":[{\"index\":%d,\"delta\":{\"content\":%q},\"finish_reason\":%s}]}\n\n", idx, content, f)
	}
	cases := []struct {
		name, raw, path string
		n               int    // choices asked for (default 1)
		wantErr         string // substring; "" = success
		wantInband      string
		wantFinish      string
	}{
		{name: "one of two choices finished", n: 2, raw: chunk(0, "a", "") + chunk(1, "b", "") + chunk(0, "", "stop") + chunk(1, "c", ""),
			wantErr: "before finishing", wantInband: "upstream_incomplete"},
		{name: "both choices finished", n: 2, raw: chunk(0, "a", "stop") + chunk(1, "b", "length"), wantFinish: "stop"},
		{name: "index the request can't have", raw: chunk(0, "a", "stop") + chunk(1, "b", "stop"), wantErr: "invalid SSE event", wantInband: "upstream_invalid_event"},
		{name: "[DONE] ends it", raw: chunk(0, "a", "") + "data: [DONE]\n\n"},
		{name: "spaced JSON", raw: "data: {\"choices\": [{\"index\": 0, \"delta\": {}, \"finish_reason\": \"stop\"}]}\n\n", wantFinish: "stop"},
		{name: "CRLF and multi-line data", raw: "data: {\"choices\":[{\"index\":0,\r\ndata: \"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\r\n\r\n", wantFinish: "stop"},
		{name: "premature EOF", raw: chunk(0, "partial", ""), wantErr: "before finishing", wantInband: "upstream_incomplete"},
		{name: "error event", raw: chunk(0, "a", "") + "data: {\"error\":{\"message\":\"engine exploded\"}}\n\n", wantErr: "engine exploded"},
		{name: "responses incomplete", path: "/v1/responses", raw: "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg\",\"output_index\":0,\"content_index\":0,\"delta\":\"x\"}\n\n" +
			"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"output\":[],\"incomplete_details\":{\"reason\":\"max_output_tokens\"}}}\n\n", wantFinish: "length"},
		{name: "responses failed", path: "/v1/responses", raw: "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"message\":\"server_error x\"}}}\n\n", wantErr: "server_error x"},
		{name: "cut-off trailing event", raw: chunk(0, "a", "stop") + "data: {\"choi", wantFinish: "stop"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			up := scriptedSSE(t, c.raw, false)
			e := newTestEnv(t, oneBackend("m", up.URL, "m"))
			useSummary(e) // the error text is checked
			path := c.path
			if path == "" {
				path = "/v1/chat/completions"
			}
			body, r := streamOnceN(t, e, path, max(c.n, 1))
			if c.wantErr == "" && r.Error != "" {
				t.Fatalf("expected success, got error %q", r.Error)
			}
			if c.wantErr != "" && !strings.Contains(r.Error, c.wantErr) {
				t.Fatalf("error %q, want %q", r.Error, c.wantErr)
			}
			if c.wantInband != "" && !strings.Contains(body, c.wantInband) {
				t.Fatalf("client should see %s in-band: %s", c.wantInband, body)
			}
			if c.wantFinish != "" && r.Finish != c.wantFinish {
				t.Fatalf("finish %q, want %q", r.Finish, c.wantFinish)
			}
			if strings.Contains(body, `{"choi`+"\n") {
				t.Fatal("a cut-off event was forwarded")
			}
		})
	}
}

func TestSSEOversizedEventAborts(t *testing.T) {
	old := maxSSEEvent
	maxSSEEvent = 1024
	t.Cleanup(func() { maxSSEEvent = old })
	up := scriptedSSE(t, "data: "+strings.Repeat("x", 100<<10), true) // more than the 32 KB read buffer
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	body, r := streamOnce(t, e, "/v1/chat/completions")
	if !strings.Contains(body, "upstream_event_too_large") || !strings.Contains(r.Error, "larger than") {
		t.Fatalf("oversized event: %q %s", r.Error, body)
	}
}

func TestSSEHeartbeatsDontHoldOffStall(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for {
			io.WriteString(w, ": keep-alive\n\n")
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
	body, r := streamOnce(t, e, "/v1/chat/completions")
	if time.Since(t0) > 3*time.Second || !strings.Contains(body, "upstream_stalled") || !strings.Contains(r.Error, "stalled") {
		t.Fatalf("heartbeat-only stream should stall: %v %q", time.Since(t0), r.Error)
	}
}

// C2: a non-streamed answer whose body never arrives is cut off.
func TestStalledNonStreamBody(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		io.WriteString(w, `{"choices":[`)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	setStreamIdle(e, 1)
	t0 := time.Now()
	resp, _ := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if resp.StatusCode != 502 || time.Since(t0) > 3*time.Second {
		t.Fatalf("stalled body: %d after %v", resp.StatusCode, time.Since(t0))
	}
	if r := lastRecord(t, e); !strings.Contains(r.Error, "stalled") {
		t.Fatalf("record: %q", r.Error)
	}
}

// M2: [DONE] ends the relay even if the backend keeps the connection open.
func TestDoneEndsRelayWithOpenSocket(t *testing.T) {
	for _, c := range []struct{ path, raw string }{
		{"/v1/chat/completions", "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"},
		{"/v1/responses", "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg\",\"output_index\":0,\"content_index\":0,\"delta\":\"x\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n"}, // a terminal event carries its response
	} {
		up := scriptedSSE(t, c.raw, true)
		e := newTestEnv(t, oneBackend("m", up.URL, "m"))
		done := make(chan Record, 1)
		go func() {
			_, r := streamOnce(t, e, c.path)
			done <- r
		}()
		select {
		case r := <-done:
			if r.Error != "" {
				t.Fatalf("%s: %q", c.path, r.Error)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: relay still waiting after the terminal event", c.path)
		}
	}
}

// M2: a transcription stream ends at transcript.text.done, without usage.
func TestTranscriptionStreamTerminal(t *testing.T) {
	var o streamObserver
	o.event([]byte(`data: {"type":"transcript.text.delta","delta":"hello"}` + "\n\n"))
	o.event([]byte(`data: {"type":"transcript.text.done","text":"hello"}` + "\n\n"))
	if !o.done || !o.terminal || o.content != 1 {
		t.Fatalf("observer: %+v", o)
	}
}

// H5: a stream cut off before its end cools the backend down; a malformed
// event isn't recorded as a success.
func TestBrokenStreamsAreFailures(t *testing.T) {
	cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"))
	}))
	t.Cleanup(cut.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: cut.URL + "/v1", Metrics: "off"}}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true}`)
	if !backendByURL(t, e, "m", cut.URL).coolingAt(time.Now().UnixNano()) {
		t.Fatal("a backend that cut the stream off should cool down")
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {not json\n\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(bad.Close)
	e2 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: bad.URL + "/v1", Metrics: "off"}}}})
	e2.do(t, "POST", "/v1/chat/completions", e2.token, `{"model":"m","stream":true}`)
	if r := lastRecord(t, e2); !strings.Contains(r.Error, "invalid SSE event") {
		t.Fatalf("a malformed event followed by [DONE] was recorded as a success: %+v", r)
	}
}

// M6: a flush gives up when its caller does, even if the writer is stuck.
func TestFlushHonoursContext(t *testing.T) {
	u := &Usage{flushCh: make(chan chan error), done: make(chan struct{})} // no writer: stuck
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	t0 := time.Now()
	if err := u.flush(ctx); err == nil || time.Since(t0) > time.Second {
		t.Fatalf("flush should end with its context: %v after %s", err, time.Since(t0))
	}
}

// M7: binary chunks are passed on as they come, and a cut-off transfer
// doesn't end like a complete one.
func TestBinaryFlushAndTruncation(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		w.Write([]byte("chunk-1"))
		w.(http.Flusher).Flush()
		time.Sleep(400 * time.Millisecond)
		if c, _, err := http.NewResponseController(w).Hijack(); err == nil {
			c.Close() // cut off
		}
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	req, _ := http.NewRequest("POST", e.url+"/v1/audio/speech", strings.NewReader(`{"model":"m","input":"hi"}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	t0 := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	buf := make([]byte, 7)
	if _, err := io.ReadFull(resp.Body, buf); err != nil || time.Since(t0) > 300*time.Millisecond {
		t.Fatalf("the first chunk should arrive before the backend's pause: %v after %s", err, time.Since(t0))
	}
	if _, err := io.ReadAll(resp.Body); err == nil {
		t.Fatal("a cut-off transfer must not end cleanly")
	}
}

// C1: a line is reserved from the budget before it grows, and a stream holds
// no reservation for a big event once it has been passed on.
func TestStreamBuffersStayInBudget(t *testing.T) {
	var adm admission
	h := &hold{adm: &adm, limit: 1 << 20}
	src := &countingReader{r: strings.NewReader(strings.Repeat("x", 4<<20) + "\n")}
	if _, err := sse.ReadLine(bufio.NewReaderSize(src, 32<<10), 8<<20, h.reserve); err != errOverBudget {
		t.Fatalf("a 4 MB line under a 1 MB budget: %v", err)
	}
	if src.n > 2<<20 {
		t.Fatalf("read %d bytes before refusing: the line wasn't reserved as it grew", src.n)
	}

	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"`+strings.Repeat("y", 1<<20)+`"}}]}`+"\n\n")
		w.(http.Flusher).Flush()
		<-release
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	br := bufio.NewReader(resp.Body)
	if _, err := br.ReadString('\n'); err != nil { // the big event arrived
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if n := e.s.adm.buffered.Load(); n > 256<<10 {
		t.Fatalf("an idle stream still holds %d bytes of budget after its big event", n)
	}
	close(release)
	io.Copy(io.Discard, br)
}

// H4: without usage, a stream is estimated from what it generated, not from
// how many events carried it.
func TestStreamEstimateByContent(t *testing.T) {
	up := fixedSSE(t, `data: {"choices":[{"index":0,"delta":{"content":"`+strings.Repeat("a", 60000)+`"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true}`)
	if r := lastRecord(t, e); r.CompletionTokens < 10000 || !r.Estimated {
		t.Fatalf("60,000 bytes in one event: estimated %d tokens (%+v)", r.CompletionTokens, r)
	}
}

// M1: a malformed event isn't passed on; the stream ends with an in-band
// error and the backend cools down.
func TestMalformedEventEndsStream(t *testing.T) {
	up := fixedSSE(t, "data: {broken\n\ndata: [DONE]\n\n")
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	_, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true}`)
	if strings.Contains(body, "{broken") || !strings.Contains(body, "upstream_invalid_event") {
		t.Fatalf("client got: %q", body)
	}
	if !backendByURL(t, e, "m", up.URL).coolingAt(time.Now().UnixNano()) {
		t.Fatal("a backend sending malformed events should cool down")
	}
}

type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// H4: a half-open probe that got its headers but no data yet keeps the
// backend cooling and stays the only probe.
func TestProbeHeldUntilProgress(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-release
		io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	b := backendByURL(t, e, "m", up.URL)
	b.markFailed("x", time.Minute)

	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req) // returns at the headers
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if !b.coolingAt(time.Now().UnixNano()) || !b.probing.Load() {
		t.Fatalf("headers alone ended the probe: cooling %v, probing %v", b.coolingAt(time.Now().UnixNano()), b.probing.Load())
	}
	if r2, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); r2.StatusCode != 503 || calls.Load() != 1 {
		t.Fatalf("a second request during the probe: %d %s (%d upstream calls)", r2.StatusCode, body, calls.Load())
	}
	close(release)
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	deadline := time.Now().Add(2 * time.Second)
	for b.coolingAt(time.Now().UnixNano()) || b.probing.Load() {
		if time.Now().After(deadline) {
			t.Fatal("a probe that streamed an answer should end the cooldown")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// M3: an event whose known fields have the wrong type is a protocol error;
// so is a stream_options of the wrong shape in the request.
func TestTypedStreamValidation(t *testing.T) {
	up := scriptedSSE(t, `data: {"choices":[{"index":0,"delta":{"content":123}}]}`+"\n\ndata: [DONE]\n\n", false)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	body, r := streamOnce(t, e, "/v1/chat/completions")
	if !strings.Contains(body, "upstream_invalid_event") || r.Error == "" {
		t.Fatalf("numeric content passed: %q (error %q)", body, r.Error)
	}
	if resp, b := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","stream":true,"stream_options":{"include_usage":"yes"}}`); resp.StatusCode != 400 {
		t.Fatalf("include_usage \"yes\": %d %s", resp.StatusCode, b)
	}
}

// M2: SSE lines may end in a lone CR, and a stream may start with a BOM.
func TestSSELineEndings(t *testing.T) {
	ok := `{"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}]}`
	for name, raw := range map[string]string{
		"CR only": "data: " + ok + "\r\rdata: [DONE]\r\r",
		"BOM":     "\xEF\xBB\xBFdata: " + ok + "\n\ndata: [DONE]\n\n",
	} {
		up := scriptedSSE(t, raw, false)
		e := newTestEnv(t, oneBackend("m", up.URL, "m"))
		body, r := streamOnce(t, e, "/v1/chat/completions")
		if r.Error != "" || streamedText(t, body) != "hi" {
			t.Fatalf("%s: error %q, body %q", name, r.Error, body)
		}
	}
}

// Runtime: a client leaving mid-stream cancels the upstream request over
// HTTP/2 too, and every counter returns to zero.
func TestHTTP2CancelMidStream(t *testing.T) {
	canceled := make(chan struct{})
	var proto atomic.Int32
	up := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		proto.Store(int32(r.ProtoMajor))
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseChunkText("first"))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(canceled)
	}))
	up.EnableHTTP2 = true
	up.StartTLS()
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	e.s.client.Transport = up.Client().Transport

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	cancel()
	resp.Body.Close()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("the upstream request wasn't canceled when the client left")
	}
	if proto.Load() != 2 {
		t.Fatalf("upstream spoke HTTP/%d, want 2", proto.Load())
	}
	b := backendByURL(t, e, "m", up.URL)
	deadline := time.Now().Add(2 * time.Second)
	for b.inflight.Load() != 0 || e.s.active.Load() != 0 || e.s.adm.buffered.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("left behind: backend %d in flight, router %d active, %d bytes buffered", b.inflight.Load(), e.s.active.Load(), e.s.adm.buffered.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// C1: events held back by the split-key guard are capped, so a stream that
// keeps sending big events after a key-like start isn't buffered without
// bound: the client keeps receiving them.
func TestHeldEventsCapped(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	pad := strings.Repeat("p", 30<<10)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseChunkText("look: sk-SPLITK"))
		for i := range 10 {
			fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{}}],"pad%d":"%s"}`+"\n\n", i, pad)
		}
		w.(http.Flusher).Flush()
		<-release
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: auditKey}}}})
	t.Cleanup(func() { once.Do(func() { close(release) }) }) // runs before the servers close
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got := make(chan int, 1)
	go func() {
		br, n := bufio.NewReader(resp.Body), 0
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return
			}
			if strings.Contains(line, `"pad`) {
				if n++; n == 3 {
					got <- n
					return
				}
			}
		}
	}()
	select {
	case <-got:
	case <-time.After(3 * time.Second):
		t.Fatal("300 KB of events after a key-like start were all held back")
	}
	once.Do(func() { close(release) })
}

// H1: a key split across tool-call argument deltas, or across Responses
// deltas of one item with another item between them, never reaches the
// client; and the request log keeps only what was sent.
func TestSplitKeyAllStreams(t *testing.T) {
	tool := func(s string) string {
		b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{
			"tool_calls": []any{map[string]any{"index": 0, "function": map[string]string{"arguments": s}}}}}}})
		return "data: " + string(b) + "\n\n"
	}
	up := scriptedSSE(t, tool(`{"k":"sk-SPLITK`)+tool(`EY-0123456789abcdef"}`)+
		`data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n", false)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: auditKey}}}})
	body, _ := streamOnce(t, e, "/v1/chat/completions")
	if strings.Contains(strings.ReplaceAll(body, `\"`, `"`), "SPLITK") && strings.Contains(body, "0123456789abcdef") {
		t.Fatalf("tool arguments rebuilt the key: %s", body)
	}

	rd := func(item, s string) string {
		b, _ := json.Marshal(map[string]any{"type": "response.output_text.delta", "item_id": item, "output_index": 0, "content_index": 0, "delta": s})
		return "data: " + string(b) + "\n\n"
	}
	up2 := scriptedSSE(t, rd("a", "sk-SPLITK")+rd("b", "unrelated")+rd("a", "EY-0123456789abcdef")+
		`data: {"type":"response.completed","response":{"status":"completed"}}`+"\n\n", false)
	e2 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up2.URL + "/v1", APIKey: auditKey}}}})
	body2, _ := streamOnce(t, e2, "/v1/responses")
	if strings.Contains(body2, "SPLITK") && strings.Contains(body2, "0123456789abcdef") {
		t.Fatalf("interleaved Responses items rebuilt the key: %s", body2)
	}

	up3 := scriptedSSE(t, sseChunkText("x sk-SPLITK")+sseChunkText("EY-0123456789abcdef y")+
		`data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n", false)
	e3 := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up3.URL + "/v1", APIKey: auditKey}}}})
	tok, _, _ := e3.s.keys.AddWith(Key{Name: "logger", LogBodies: true})
	req, _ := http.NewRequest("POST", e3.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	rec := lastRecordWhere(t, e3, func(r Record) bool { return r.User == "logger" })
	deadline := time.Now().Add(2 * time.Second)
	for {
		r, logged := e3.do(t, "GET", "/admin/bodies/"+rec.BodyID, adminKey, "")
		if r.StatusCode == 200 {
			if strings.Contains(logged, "SPLITK") {
				t.Fatalf("the request log kept what the client wasn't sent: %s", logged)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no body log: %d %s", r.StatusCode, logged)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The streams gauge counts streams being relayed.
func TestStreamsGauge(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseChunkText("a"))
		w.(http.Flusher).Flush()
		<-release
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Metrics: "off"}}}})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	bufio.NewReader(resp.Body).ReadString('\n')
	if body := metricsBody(t, e); !strings.Contains(body, "llmodelrouter_streams_active 1") {
		t.Fatal("a stream being relayed isn't counted")
	}
	once.Do(func() { close(release) })
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

// M3: an invalid last event without its blank line is a failure too.
func TestInvalidEventAtEOF(t *testing.T) {
	up := scriptedSSE(t, `data: {"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":"stop"}]}`+"\n\n"+`data: {"choices":[{"index":0,"delta":{"content":123}}]}`, false)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	_, r := streamOnce(t, e, "/v1/chat/completions")
	if r.Error == "" {
		t.Fatal("an invalid final event was recorded as a success")
	}
}

// M5: a heartbeat comment (or a role-only chunk, or an error) doesn't pass a
// half-open probe; generated output does.
func TestA14ProbeProgress(t *testing.T) {
	cfg := a14Cfg(t, `{"models":[]}`)
	s := &Server{}
	run := func(stream string) int {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		rec := Record{Endpoint: "/chat/completions", Stream: true, choices: 1}
		var last atomic.Int64
		last.Store(time.Now().UnixNano())
		progress := 0
		s.relay(httptest.NewRecorder(), a14Response(nil, "text/event-stream", strings.NewReader(stream)), &rec, false, false, time.Now(), nil, time.Second, ctx, cancel, &last, "", cfg, func() { progress++ })
		return progress
	}
	for name, stream := range map[string]string{
		"comment":   ": keep-alive\n\n",
		"role only": "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n",
		"error":     "data: {\"error\":{\"message\":\"boom\",\"code\":500}}\n\n",
		"done only": ": hb\n\ndata: [DONE]\n\n",
	} {
		if n := run(stream); n != 0 {
			t.Errorf("%s passed the probe", name)
		}
	}
	if n := run("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"); n != 1 {
		t.Errorf("generated output didn't pass the probe (%d)", n)
	}
	if n := run("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"); n != 1 {
		t.Errorf("a completed (empty) answer didn't pass the probe (%d)", n)
	}
}

// H1: text that starts with "data:" is a prompt like any other; only media
// fields holding media count as one image.
func TestA15DataPrefixIsText(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","max_prompt_tokens":4000,"backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	for _, prefix := range []string{"text:", "data:", "data:image/png;base64,"} {
		body, _ := json.Marshal(map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": prefix + strings.Repeat("x", 100000)}}})
		if w := a14Request(s, tok, "/v1/chat/completions", string(body)); w.Code != 400 {
			t.Fatalf("%q + 100,000 characters of text: %d", prefix, w.Code)
		}
	}
	// A real inline image (and raw base64 audio) still counts as one item.
	img := "data:image/png;base64," + strings.Repeat("iVBORw0KGgo", 20000)
	body, _ := json.Marshal(map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": []any{
		map[string]any{"type": "text", "text": "what is this?"},
		map[string]any{"type": "image_url", "image_url": map[string]any{"url": img}},
		map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": strings.Repeat("UklGRiQ", 20000), "format": "wav"}},
	}}}})
	if w := a14Request(s, tok, "/v1/chat/completions", string(body)); w.Code != 200 {
		t.Fatalf("an inline image and audio clip: %d %s", w.Code, w.Body.String())
	}
	// Under a media key, text that isn't media counts in full.
	req := map[string]json.RawMessage{"messages": json.RawMessage(`[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"` + strings.Repeat("not base64! ", 1000) + `"}}]}]`)}
	if n := promptChars("/chat/completions", req); n < 12000 {
		t.Fatalf("text in a media field counted as %d characters", n)
	}
}

// M8: a usage-only chunk ends the stream only after every choice finished,
// and only if it counts something.
func TestA15UsageOnlyChunk(t *testing.T) {
	part := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"
	for name, tail := range map[string]string{
		"empty usage":       "data: {\"choices\":[],\"usage\":{}}\n\n",
		"usage, unfinished": "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1,\"total_tokens\":4}}\n\n",
	} {
		o := streamObserver{expect: 1}
		o.event([]byte(part))
		o.event([]byte(tail))
		if o.done {
			t.Errorf("%s: the stream counted as complete", name)
		}
	}
	o := streamObserver{expect: 1}
	o.event([]byte(part))
	o.event([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"))
	o.event([]byte("data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1,\"total_tokens\":4}}\n\n"))
	if !o.done || !o.usageEnd {
		t.Fatal("finish then usage: not complete")
	}
	// Through the proxy: partial output, an empty usage chunk, then EOF.
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(part+"data: {\"choices\":[],\"usage\":{}}\n\n")), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if !strings.Contains(w.Body.String(), "upstream_incomplete") {
		t.Fatalf("an unfinished stream ended cleanly: %.300s", w.Body.String())
	}
}

// M2: a stream that finished (every choice, then usage) ends promptly even
// if the backend never sends [DONE] or closes; the client still gets [DONE].
func TestA16CompleteStreamEnds(t *testing.T) {
	old := doneGrace
	doneGrace = 100 * time.Millisecond
	defer func() { doneGrace = old }()
	s, tok := a15Server(t, `{"stream_idle_seconds":30,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		pr, pw := io.Pipe()
		go func() {
			io.WriteString(pw, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n")
			<-r.Context().Done() // never closes on its own
			pw.CloseWithError(r.Context().Err())
		}()
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: pr, Request: r}, nil
	})
	s.scraper = nil
	start := time.Now()
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("a finished stream held its slot for %s", d)
	}
	if !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") || strings.Contains(w.Body.String(), "error") {
		t.Fatalf("client got %q", w.Body.String())
	}
	if n := s.router.Load().routes[0].Backends[0].inflight.Load(); n != 0 {
		t.Fatalf("slot still held: %d", n)
	}
}

// M1: a stream whose every choice finished ends promptly even without usage
// or [DONE].
func TestA17FinishedStreamWithoutUsageEnds(t *testing.T) {
	old := doneGrace
	doneGrace = 100 * time.Millisecond
	defer func() { doneGrace = old }()
	s, tok := a15Server(t, `{"stream_idle_seconds":30,"models":[{"name":"m","stream_usage":false,"backends":[{"url":"http://gpu/v1","max_concurrent":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		pr, pw := io.Pipe()
		go func() {
			io.WriteString(pw, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n")
			<-r.Context().Done()
			pw.CloseWithError(r.Context().Err())
		}()
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: pr, Request: r}, nil
	})
	s.scraper = nil
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	w := httptest.NewRecorder()
	start := time.Now()
	s.routes().ServeHTTP(w, r.WithContext(ctx))
	if d := time.Since(start); d > 2*time.Second || !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") {
		t.Fatalf("took %s; body %q", d, w.Body.String())
	}
	if n := s.router.Load().exact["m"].Backends[0].pool().inflight.Load(); n != 0 {
		t.Fatalf("slot held: %d", n)
	}
}

// M2: [DONE] before every requested choice came is an incomplete answer.
func TestA17PrematureDoneIncomplete(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"one\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"n":2}`)
	if rec := s.usage.fullWindow()[0]; rec.Error == "" {
		t.Fatal("n 2 with only choice 0, then [DONE], recorded as complete")
	}
	o := streamObserver{expect: 1}
	o.event([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"x\"}}]}\n\n"))
	o.event([]byte("data: [DONE]\n\n"))
	if !o.done {
		t.Fatal("with one choice, [DONE] should still end the answer")
	}
}

// H1: under HTTP/2 a request that waits longer than writeIdle for its
// backend (prefill, a slow answer) isn't reset: nothing is being written.
func TestA18HTTP2WaitIsNotAWriteTimeout(t *testing.T) {
	old := writeIdle
	writeIdle = 80 * time.Millisecond
	defer func() { writeIdle = old }()
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		time.Sleep(300 * time.Millisecond)
		if b, _ := io.ReadAll(r.Body); strings.Contains(string(b), `"stream":true`) {
			return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), nil
		}
		return a15OK(r)
	})
	srv := httptest.NewUnstartedServer(s.routes())
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	for _, stream := range []bool{false, true} {
		body := fmt.Sprintf(`{"model":"m","stream":%v,"messages":[{"role":"user","content":"hi"}]}`, stream)
		req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("stream %v: %v", stream, err)
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.ProtoMajor != 2 || resp.StatusCode != 200 || !strings.Contains(string(b), "ok") {
			t.Fatalf("stream %v: HTTP/%d %d %q %v", stream, resp.ProtoMajor, resp.StatusCode, b, err)
		}
	}
}

// H3: a stream that ends with [DONE] before every choice came ends with the
// error, and no [DONE] before it: clients stop reading at [DONE].
func TestA19IncompleteStreamErrorLast(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"one\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"n":2}`)
	body := w.Body.String()
	events := strings.Split(strings.TrimSpace(body), "\n\n")
	if strings.Contains(body, "[DONE]") || !strings.Contains(events[len(events)-1], "upstream_incomplete") {
		t.Fatalf("client got %q", body)
	}
	// A complete answer still gets its [DONE].
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"one\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), nil
	})
	s2.scraper = nil
	if w := a14Request(s2, tok2, "/v1/chat/completions", `{"model":"m","stream":true}`); !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") {
		t.Fatalf("complete stream: %q", w.Body.String())
	}
}

// H3: a success in the other representation than the request's stream flag
// asked for is a 502, not relayed; an error answer to a stream is still
// passed on as it is.
func TestA20StreamRepresentation(t *testing.T) {
	sse := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	for name, c := range map[string]struct {
		stream bool
		ctype  string
		body   string
		status int
		code   int
	}{
		"JSON to a stream":     {true, "application/json", `{"choices":[{"index":0,"message":{"content":"hi"}}]}`, 200, 502},
		"stream to JSON":       {false, "text/event-stream", sse, 200, 502},
		"stream to a stream":   {true, "text/event-stream", sse, 200, 200},
		"JSON to JSON":         {false, "application/json", `{"choices":[{"index":0,"message":{"content":"hi"}}]}`, 200, 200},
		"error JSON to stream": {true, "application/json", `{"error":{"message":"bad request"}}`, 400, 400},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			resp := a14Response(r, c.ctype, strings.NewReader(c.body))
			resp.StatusCode = c.status
			return resp, nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", fmt.Sprintf(`{"model":"m","stream":%v}`, c.stream))
		if w.Code != c.code {
			t.Errorf("%s: %d %.200s", name, w.Code, w.Body.String())
		}
		if c.code == 502 && !strings.Contains(w.Body.String(), "upstream_invalid_response") {
			t.Errorf("%s: %s", name, w.Body.String())
		}
	}
}

// M3: metadata lines (event: ping) prove the connection, not progress: a
// stream of them alone stalls like one of ": keep-alive" comments.
func TestA23MetadataDoesntHoldOffStall(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for {
			io.WriteString(w, "event: ping\nid: 1\nretry: 1000\n\n")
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
	body, r := streamOnce(t, e, "/v1/chat/completions")
	if time.Since(t0) > 3*time.Second || !strings.Contains(body, "upstream_stalled") || !strings.Contains(r.Error, "stalled") {
		t.Fatalf("metadata-only stream should stall: %v %q", time.Since(t0), r.Error)
	}
}

// M1: one long data line arriving a few bytes at a time is progress, not a
// stall (only data lines count: see TestA23MetadataDoesntHoldOffStall).
func TestA24SlowDataLineIsProgress(t *testing.T) {
	line := `data: {"choices":[{"index":0,"delta":{"content":"` + strings.Repeat("x", 160) + `"}}]}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < len(line); i += 8 {
			io.WriteString(w, line[i:min(i+8, len(line))])
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
		io.WriteString(w, "\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	setStreamIdle(e, 1)
	body, r := streamOnce(t, e, "/v1/chat/completions")
	if strings.Contains(body, "upstream_stalled") || r.Error != "" {
		t.Fatalf("slow line stalled: %q", r.Error)
	}
}

// H3: a speech stream (stream_format "sse") ends with speech.audio.done: a
// finished answer, recorded as a stream.
func TestA26SpeechStream(t *testing.T) {
	stream := "data: {\"type\":\"speech.audio.delta\",\"audio\":\"UklGRg==\"}\n\n" +
		"data: {\"type\":\"speech.audio.done\",\"usage\":{\"input_tokens\":3,\"output_tokens\":40,\"total_tokens\":43}}\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"tts","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/audio/speech", `{"model":"tts","input":"hi","voice":"alloy","stream_format":"sse"}`)
	rec := s.usage.fullWindow()[0]
	if w.Code != 200 || strings.Contains(w.Body.String(), "upstream_incomplete") || rec.Error != "" || !rec.Stream {
		t.Fatalf("speech stream: %d, error %q, stream %v; %s", w.Code, rec.Error, rec.Stream, w.Body)
	}
}

// M2: a data line still arriving keeps a request alive when its backend is
// (wrongly) marked down: the down watcher sees the same progress as the
// idle watchdog.
func TestA26TrickleSurvivesDown(t *testing.T) {
	fastDownWatch(t)
	line := `data: {"choices":[{"index":0,"delta":{"content":"` + strings.Repeat("x", 300) + `"}}]}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < len(line); i += 8 {
			io.WriteString(w, line[i:min(i+8, len(line))])
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(25 * time.Millisecond):
			}
		}
		io.WriteString(w, "\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "m", Metrics: "off"}}}})
	e.s.scraper.attach()
	st := e.s.router.Load().routes[0].Backends[0].eng.Load()
	go func() {
		time.Sleep(300 * time.Millisecond)
		e.s.scraper.markDown(st, time.Now(), "connection refused")
	}()
	streamUntil(t, e, func(string, int) bool { return false })
	if r := lastRecord(t, e); r.Error != "" {
		t.Fatalf("a line still arriving was cut: %q", r.Error)
	}
}

// M5: a media type in capitals is still an event stream.
func TestA27EventStreamCase(t *testing.T) {
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "TEXT/EVENT-STREAM; charset=utf-8", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if w.Code != 200 || s.usage.fullWindow()[0].Error != "" || !strings.Contains(w.Body.String(), `"hi"`) {
		t.Fatalf("%d %q %s", w.Code, s.usage.fullWindow()[0].Error, w.Body)
	}
}

// M3: a response.completed without its response is invalid.
func TestA29BareCompleted(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\ndata: {\"type\":\"response.completed\"}\n\n")), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","stream":true,"store":false}`)
	if !strings.Contains(w.Body.String(), "upstream_invalid_event") || s.usage.fullWindow()[0].Error == "" {
		t.Fatalf("bare response.completed accepted: %s", w.Body)
	}
}

// H2: items a stream creates are recorded as they pass, and a stream ending
// incomplete records its response too.
func TestA30StreamedItems(t *testing.T) {
	stream := "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_S\",\"status\":\"in_progress\",\"output\":[]}}\n\n" +
		"data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"msg_X\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\n\n" +
		"data: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_S\",\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"output\":[]}}\n\n"
	for _, strict := range []bool{false, true} {
		cfg := `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`
		if strict {
			cfg = `{"strict_state":true,` + cfg[1:]
		}
		s, tokA := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			b := make([]byte, 64)
			n, _ := r.Body.Read(b)
			if strings.Contains(string(b[:n]), `"stream":true`) {
				return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
			}
			return a14Response(r, "application/json", strings.NewReader(`{"id":"r2","object":"response","status":"completed","output":[]}`)), nil
		})
		s.scraper = nil
		tokB, _, _ := s.keys.AddWith(Key{Name: "b"})
		a14Request(s, tokA, "/v1/responses", `{"stream":true,"model":"m","input":"hi"}`)
		ref := `{"model":"m","input":[{"type":"item_reference","id":"msg_X"}]}`
		if w := a14Request(s, tokB, "/v1/responses", ref); w.Code != 403 {
			t.Errorf("strict=%v: other key on the streamed item: %d", strict, w.Code)
		}
		if w := a14Request(s, tokA, "/v1/responses", ref); w.Code != 200 {
			t.Errorf("strict=%v: creator on its streamed item: %d %s", strict, w.Code, w.Body)
		}
	}
}

// M1: an event of another API in a chat stream is invalid.
func TestA30ForeignStreamEvent(t *testing.T) {
	stream := "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\",\"output\":[]}}\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if !strings.Contains(w.Body.String(), "upstream_invalid_event") || s.usage.fullWindow()[0].Error == "" {
		t.Fatalf("a Responses event passed in a chat stream: %s", w.Body)
	}
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","stream":true,"input":"hi","store":false}`); strings.Contains(w.Body.String(), "upstream_invalid_event") {
		t.Fatalf("the same event refused in a Responses stream: %s", w.Body)
	}
}

// H3: a slow client doesn't make the backend look stalled.
func TestA31SlowClientNotStall(t *testing.T) {
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"b\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"stream_idle_seconds":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		// Like a real connection: once the router cancels the attempt, reads fail.
		return a14Response(r, "text/event-stream", ctxReader{r.Context(), strings.NewReader(stream)}), nil
	})
	s.scraper = nil
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	w := &slowWriter{ResponseRecorder: httptest.NewRecorder(), delay: 1500 * time.Millisecond}
	s.routes().ServeHTTP(w, r)
	if rec := s.usage.fullWindow()[0]; rec.Error != "" || strings.Contains(w.Body.String(), "upstream_stalled") {
		t.Fatalf("slow client counted as a stall: %q", rec.Error)
	}
	if b := s.router.Load().routes[0].Backends[0]; b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("the backend was cooled down")
	}
}

// M1: masking a key in an event whose JSON spans several data: lines keeps
// the event valid.
func TestA31MaskMultilineEvent(t *testing.T) {
	ev := []byte("data: {\"choices\":[{\"index\":0,\n" + "data: \"delta\":{\"content\":\"x sk-SECRETKEY y\"}}]}\n\n")
	out := maskEvent(ev, "sk-SECRETKEY")
	data, ok := sse.Data(out)
	if !ok || !json.Valid(data) || bytes.Contains(out, []byte("sk-SECRETKEY")) {
		t.Fatalf("masked event %q: data %q", out, data)
	}
}

// M1: a Chat Completions stream is not a Responses stream, [DONE] or not.
func TestA32ChatStreamOnResponses(t *testing.T) {
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","stream":true}`)
	if rec := s.usage.fullWindow()[0]; rec.Error == "" {
		t.Fatal("chat chunks and [DONE] accepted as a complete Responses stream")
	}
	// [DONE] alone doesn't complete a Responses stream either.
	var o streamObserver
	o.endpoint = "/responses"
	o.event([]byte("data: [DONE]\n\n"))
	if o.done {
		t.Fatal("[DONE] completed a Responses stream")
	}
	// A real one still does.
	o = streamObserver{endpoint: "/responses"}
	o.event([]byte(`data: {"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}` + "\n\n"))
	if !o.done || o.invalid != 0 {
		t.Fatalf("response.completed: done %v, invalid %d", o.done, o.invalid)
	}
}

// M2: [DONE] alone, an empty chunk then [DONE], and a terminal Responses
// event without a real response are not complete answers.
func TestA33EmptyStreams(t *testing.T) {
	for name, c := range map[string]struct{ path, body, stream string }{
		"done only":        {"/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`, "data: [DONE]\n\n"},
		"empty+done":       {"/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`, "data: {}\n\ndata: [DONE]\n\n"},
		"empty completion": {"/v1/completions", `{"model":"m","stream":true,"prompt":"hi"}`, "data: [DONE]\n\n"},
		"bare completed":   {"/v1/responses", `{"model":"m","stream":true,"input":"hi"}`, "data: {\"type\":\"response.completed\",\"response\":{}}\n\n"},
		"wrong status":     {"/v1/responses", `{"model":"m","stream":true,"input":"hi"}`, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"in_progress\",\"output\":[]}}\n\n"},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.stream)), nil
		})
		s.scraper = nil
		a14Request(s, tok, c.path, c.body)
		if rec := s.usage.fullWindow()[0]; rec.Error == "" {
			t.Errorf("%s: recorded as a complete answer", name)
		}
	}
	// Still complete: one choice with content and [DONE], no finish_reason
	// (some engines send none).
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n")), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec := s.usage.fullWindow()[0]; rec.Error != "" {
		t.Fatalf("a real answer without finish_reason: %q", rec.Error)
	}
}

// M1: a terminal Responses event whose output isn't a list isn't a
// complete answer.
func TestA35TerminalOutputShape(t *testing.T) {
	for ev, ok := range map[string]bool{
		`{"type":"response.completed","response":{"status":"completed","output":42}}`:                                                       false,
		`{"type":"response.completed","response":{"status":"completed"}}`:                                                                   false,
		`{"type":"response.incomplete","response":{"status":"incomplete","output":"x"}}`:                                                    false,
		`{"type":"response.completed","response":{"status":"completed","output":[]}}`:                                                       true,
		`{"type":"response.incomplete","response":{"status":"incomplete","output":[],"incomplete_details":{"reason":"max_output_tokens"}}}`: true,
	} {
		o := streamObserver{endpoint: "/responses"}
		o.event([]byte("data: " + ev + "\n\n"))
		if o.done != ok || (o.invalid == 0) != ok {
			t.Errorf("%s: done %v, invalid %d", ev, o.done, o.invalid)
		}
	}
}

// H1: an answer whose choice ended with finish_reason "error" is a failed
// generation (recorded, and counted against the backend like a 500); "abort"
// fails the request without blaming the backend.
func TestA36FailureFinishReasons(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, reason := range []string{"error", "abort"} {
			s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
				if stream {
					return a14Response(r, "text/event-stream", strings.NewReader(
						"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"par\"}}]}\n\n"+
							"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\""+reason+"\"}]}\n\n"+
							"data: [DONE]\n\n")), nil
				}
				return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"par"},"finish_reason":"`+reason+`"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
			})
			s.scraper = nil
			body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
			if stream {
				body = `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
			}
			a14Request(s, tok, "/v1/chat/completions", body)
			s.usage.flush(t.Context())
			recs := s.usage.fullWindow()
			if len(recs) == 0 {
				t.Fatalf("stream=%v %s: no record", stream, reason)
			}
			if rec := recs[len(recs)-1]; !strings.Contains(rec.Error, reason) {
				t.Errorf("stream=%v %s: recorded error %q", stream, reason, rec.Error)
			}
			b := s.router.Load().routes[0].Backends[0]
			if streak := b.streak500.Load(); (reason == "error") != (streak == 1) {
				t.Errorf("stream=%v %s: server-fault streak %d", stream, reason, streak)
			}
		}
	}
}

// M1: a known Responses text delta that isn't a string, and a tool index
// that isn't a whole number, are invalid events.
func TestA36DeltaTypes(t *testing.T) {
	for _, ev := range []string{
		`{"type":"response.output_text.delta","item_id":"i","output_index":0,"content_index":0,"delta":42}`,
		`{"type":"response.function_call_arguments.delta","item_id":"i","output_index":0,"delta":{"a":1}}`,
	} {
		o := streamObserver{expect: 1, endpoint: "/responses"}
		o.event([]byte("data: " + ev + "\n\n"))
		if o.invalid != 1 {
			t.Errorf("%s: invalid=%d", ev, o.invalid)
		}
	}
	for _, idx := range []string{"1.5", "-1", `"1"`, "1e9"} {
		o := streamObserver{expect: 1, endpoint: "/chat/completions"}
		o.event([]byte(`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":` + idx + `,"function":{"arguments":"x"}}]}}]}` + "\n\n"))
		if o.invalid != 1 {
			t.Errorf("tool index %s: invalid=%d", idx, o.invalid)
		}
	}
	o := streamObserver{expect: 1, endpoint: "/chat/completions"}
	o.event([]byte(`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"x"}}]}}]}` + "\n\n"))
	if o.invalid != 0 {
		t.Error("tool index 1 counted invalid")
	}
}

// M2: in a JSON-mode answer, text the credential guard has to drop ends the
// stream with an error rather than leaving the client broken JSON.
func TestA37JSONModeLossEndsStream(t *testing.T) {
	secret := "sk-provider-secret-123456"
	ev := func(text string) string {
		return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", text)
	}
	stream := ev(`{"a":"`+secret[:12]) + ev(secret[12:]+`"`) + ev("}") + "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"response_format":{"type":"json_object"}}`)
	if !strings.Contains(w.Body.String(), "upstream_credential_in_output") {
		t.Fatalf("JSON-mode content dropped without an error: %s", w.Body)
	}
	// Plain text is still just masked.
	w = a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true}`)
	if strings.Contains(w.Body.String(), "upstream_credential_in_output") || strings.Contains(w.Body.String(), secret) {
		t.Fatalf("plain text: %s", w.Body)
	}
}

// M3: a client slow to take the stream's headers isn't the backend going
// quiet.
func TestA37SlowHeaderFlushNotStall(t *testing.T) {
	s, tok := a15Server(t, `{"stream_idle_seconds":1,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		// The body stops at the request's end, as a real connection does.
		return a14Response(r, "text/event-stream", ctxReader{r.Context(), strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")}), nil
	})
	s.scraper = nil
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	w := &a37SlowFlush{ResponseRecorder: httptest.NewRecorder(), wait: 1500 * time.Millisecond}
	s.routes().ServeHTTP(w, r)
	s.usage.flush(t.Context())
	recs := s.usage.fullWindow()
	if len(recs) == 0 {
		t.Fatal("no record")
	}
	if e := recs[len(recs)-1].Error; strings.Contains(e, "stalled") {
		t.Fatalf("slow header flush counted as an upstream stall: %q", e)
	}
	if b := s.router.Load().routes[0].Backends[0]; b.coolingAt(time.Now().UnixNano()) {
		t.Fatal("the backend cools down for the client's slowness")
	}
}

type a37SlowFlush struct {
	*httptest.ResponseRecorder
	once sync.Once
	wait time.Duration
}

func (f *a37SlowFlush) Flush() {
	f.once.Do(func() { time.Sleep(f.wait) })
	f.ResponseRecorder.Flush()
}

// H4: an event with a case variant of a field the observer reads ("Type":
// "response.completed" on a text delta) is invalid: the stream doesn't end
// early as a success.
func TestA40FalseTerminalEvent(t *testing.T) {
	stream := "data: " + `{"type":"response.output_text.delta","Type":"response.completed","delta":"partial","response":{"status":"completed","output":[]}}` + "\n\n" +
		"data: " + `{"type":"response.output_text.delta","delta":" rest"}` + "\n\n" +
		"data: " + `{"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}` + "\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/responses", `{"model":"m","stream":true,"store":false,"input":"hi"}`)
	if !strings.Contains(w.Body.String(), "upstream_invalid_event") {
		t.Fatalf("no in-band error: %s", w.Body)
	}
	var o streamObserver
	o.endpoint = "/responses"
	o.event([]byte("data: " + `{"type":"response.output_text.delta","Type":"response.completed","delta":"x","response":{"status":"completed","output":[]}}` + "\n\n"))
	if o.done || o.terminal || o.invalid != 1 {
		t.Fatalf("observer: done=%v terminal=%v invalid=%d", o.done, o.terminal, o.invalid)
	}
	// A buffered answer whose choice has a case-variant key isn't an answer.
	if usableChoices(json.RawMessage(`[{"index":0,"message":{"role":"assistant","content":"x"},"Message":null}]`), "/chat/completions") {
		t.Fatal("a case-variant choice accepted")
	}
}

// C2: a backend's oversized finish reason isn't kept with the record.
func TestA41FinishReasonBounded(t *testing.T) {
	huge := strings.Repeat("x", 1<<20)
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"`+huge+`"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	recs := s.usage.fullWindow()
	if len(recs) == 0 {
		t.Fatal("no record")
	}
	if f := recs[len(recs)-1].Finish; len(f) > maxFinishLen {
		t.Fatalf("kept a %d-byte finish reason", len(f))
	}
	// Streamed too.
	var o streamObserver
	o.event([]byte(`data: {"choices":[{"index":0,"delta":{},"finish_reason":"` + strings.Repeat("y", 100000) + `"}]}` + "\n\n"))
	if len(o.finish) > maxFinishLen {
		t.Fatalf("observer kept %d bytes", len(o.finish))
	}
	r := Record{Error: strings.Repeat("é", 5000), AttemptErrors: []string{strings.Repeat("a", 9999), "b", "c", "d"}}
	boundRecord(&r)
	if len(r.Error) > 2048 || len(r.AttemptErrors) != 3 || len(r.AttemptErrors[0]) > 256 || !strings.HasSuffix(r.Error, "…") {
		t.Fatalf("not bounded: %d %d", len(r.Error), len(r.AttemptErrors))
	}
}

// H1: a wide object delta is read in one pass: its cost grows with its
// size, not its size squared.
func TestA43WideDeltaLinear(t *testing.T) {
	small := eventTexts(wideDelta(100))
	if len(small) != 100 {
		t.Fatalf("%d fragments for 100 fields", len(small))
	}
	start := time.Now()
	wide := eventTexts(wideDelta(4000))
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("4,000 fields took %s", d)
	}
	// (An over-wide delta is reported as wideStream, which the guard
	// refuses; it was followed as raw text, which hid split keys.)
	if len(wide) != 1 || wide[0].stream != wideStream {
		t.Fatalf("an over-wide delta isn't reported as wide: %d fragments", len(wide))
	}
	// Last value wins for a repeated key, as clients read it.
	got := eventTexts([]byte(`{"type":"response.x.delta","delta":{"a":"first","a":"last"}}`))
	if len(got) != 1 || got[0].text != "last" {
		t.Fatalf("%+v", got)
	}
}

// H1: a key split over two wide object deltas never reaches the client
// whole: what the guard lets through, joined as the client joins stdout,
// doesn't contain it.
func TestA44WideDeltaSplitKey(t *testing.T) {
	const secret = "sk-proj-abcdefghijklmnop0123456789"
	half := len(secret) / 2
	for _, widths := range [][2]int{{255, 255}, {256, 256}, {257, 257}, {10, 300}, {300, 10}} {
		g := newSplitGuard(secret)
		var got strings.Builder
		var pending [][]byte
		for i, ev := range [][]byte{shellDelta(secret[:half], widths[0]), shellDelta(secret[half:], widths[1])} {
			hold, drop := g.check(ev)
			switch {
			case drop:
				pending = nil
			case hold:
				pending = append(pending, ev)
			default:
				for _, p := range append(pending, ev) {
					var e struct {
						Delta struct {
							Stdout string `json:"stdout"`
						} `json:"delta"`
					}
					if err := json.Unmarshal(p, &e); err != nil {
						t.Fatal(err)
					}
					got.WriteString(e.Delta.Stdout)
				}
				pending = nil
			}
			_ = i
		}
		if strings.Contains(got.String(), secret) {
			t.Errorf("fields %v: the client reassembled the key", widths)
		}
		if widths[0] > maxDeltaFields || widths[1] > maxDeltaFields {
			if !g.overflow || !g.wide {
				t.Errorf("fields %v: an over-wide delta didn't end the stream", widths)
			}
		}
	}
}

// shellDelta is a Responses shell-output delta: stdout plus filler fields.
func shellDelta(stdout string, filler int) []byte {
	var b strings.Builder
	b.WriteString(`{"type":"response.shell_call_output_content.delta","item_id":"i","output_index":0,"command_index":0,"delta":{"stdout":`)
	q, _ := json.Marshal(stdout)
	b.Write(q)
	for i := range filler {
		fmt.Fprintf(&b, `,"f%d":"v"`, i)
	}
	b.WriteString(`}}`)
	return []byte(b.String())
}

// H1: the same for JSON-mode content and a Responses arguments delta.
func TestA45EscapedKeyOtherStreams(t *testing.T) {
	const secret = "sk-provider-secret-123456"
	text := `{"value":"` + string(rune(92)) + `u0073` + secret[1:] + `"}`
	for split := 1; split < len(text); split++ {
		chunk := func(c string) string {
			b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": c}}}})
			return "data: " + string(b) + "\n\n"
		}
		stream := chunk(text[:split]) + chunk(text[split:]) + "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"response_format":{"type":"json_object"},"messages":[{"role":"user","content":"hi"}]}`)
		if a45Leaked(w.Body.String(), secret) {
			t.Fatalf("JSON mode, split %d: %s", split, w.Body)
		}
	}
	g := newSplitGuard(secret)
	for i, part := range []string{text[:14], text[14:]} {
		ev, _ := json.Marshal(map[string]any{"type": "response.function_call_arguments.delta", "item_id": "fc", "output_index": 0, "delta": part})
		if _, drop := g.check(ev); drop {
			return
		} else if i == 1 {
			t.Fatal("Responses arguments: escaped key not caught")
		}
	}
}

// L1: a request finishing on a replaced snapshot doesn't leave the removed
// route's series behind once that snapshot drains.
func TestA47LateCompletionRetired(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"old","backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	rt, done := s.useRouter() // a request in flight on the old config
	s.storeConfig(a14Cfg(t, `{"models":[{"name":"new","backends":[{"url":"http://gpu/v1"}]}]}`))
	s.obs.observe("old", &Record{Backend: "http://gpu/v1", Endpoint: "/chat/completions", Status: 200, LatencyMs: 1})
	_ = rt
	done()
	s.obs.mu.Lock()
	defer s.obs.mu.Unlock()
	for k := range s.obs.requests {
		if k.model == "old" {
			t.Fatal("the removed route's series came back")
		}
	}
}

// H1: a withdrawal lasts until its queued hold reaches the writer, however
// long that takes: a wake handled first doesn't forget it.
func TestAudit59WithdrawalOutlastsStall(t *testing.T) {
	dir := t.TempDir()
	u, _ := openUsage(filepath.Join(dir, "usage"))
	defer u.Close()
	path := filepath.Join(dir, "ledger.jsonl")
	l := &ledger{path: path, u: u, ch: make(chan ledgerReq, 4), quit: make(chan struct{}), stopped: make(chan struct{}),
		open: map[string]ledgerEntry{}, withdrawn: map[string]time.Time{}, wake: make(chan struct{}, 1), unapplied: map[string]Record{}}
	defer func() {
		if l.f != nil {
			l.f.Close()
		}
	}()
	done := make(chan error, 1)
	l.noteQueued("tx-q", 1) // as hold() does before sending
	l.ch <- ledgerReq{e: ledgerEntry{Op: "hold", Tx: "tx-q", KeyID: "k", Tokens: 9, Time: time.Now()}, done: done}
	// The caller gave up waiting, and withdraws it: long ago, as far as any
	// clock is concerned (the writer was stuck).
	l.abort("tx-q")
	l.withdrawn["tx-q"] = time.Now().Add(-time.Hour)
	l.process(nil) // the wake, before the queued hold
	if len(l.withdrawn) != 1 {
		t.Fatal("the withdrawal was forgotten while its hold was still queued")
	}
	l.process([]ledgerReq{<-l.ch}) // then the hold
	if err := <-done; err == nil {
		t.Fatal("a withdrawn hold was acknowledged as written")
	}
	if open, _, _ := readLedger(path); len(open) != 0 {
		t.Fatalf("a hold for work never sent is on disk: %v", open)
	}
	l.process(nil)
	if len(l.withdrawn) != 0 || len(l.queued) != 0 {
		t.Fatalf("left behind: withdrawn %v, queued %v", l.withdrawn, l.queued)
	}
}

// M2: a complete chat stream the backend closes without [DONE] still ends
// with it.
func TestAudit60DoneAfterCleanEOF(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(
				`data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\n"+
					`data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`+"\n\n")), nil
		})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") || strings.Count(w.Body.String(), "[DONE]") != 1 {
		t.Fatalf("%d %q", w.Code, w.Body.String())
	}
}

// M1: a chat chunk whose id, object, created, model or delta.role has the
// wrong type is invalid, as the same fields in a buffered answer are; one
// without them is still fine.
func TestAudit61StreamMetadataTypes(t *testing.T) {
	for _, c := range []struct {
		chunk string
		bad   bool
	}{
		{`{"id":{},"choices":[{"index":0,"delta":{"content":"x"}}]}`, true},
		{`{"object":7,"choices":[{"index":0,"delta":{"content":"x"}}]}`, true},
		{`{"created":"yesterday","choices":[{"index":0,"delta":{"content":"x"}}]}`, true},
		{`{"model":{},"choices":[{"index":0,"delta":{"content":"x"}}]}`, true},
		{`{"choices":[{"index":0,"delta":{"role":7,"content":"x"}}]}`, true},
		{`{"choices":[{"index":0,"delta":{"content":"x"}}]}`, false},
		{`{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"x"}}]}`, false},
	} {
		o := streamObserver{endpoint: "/chat/completions", expect: 1}
		o.event([]byte("data: " + c.chunk + "\n\n"))
		if (o.invalid > 0) != c.bad {
			t.Errorf("%s: invalid=%d", c.chunk, o.invalid)
		}
	}
}

// H3: an injected usage chunk that also carries an error reaches the client:
// the stream's failure isn't dropped with the usage.
func TestAudit63UsageChunkErrorKept(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(
				`data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"partial"}}]}`+"\n\n"+
					`data: {"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":1,"total_tokens":6},"error":{"message":"engine failed","type":"server_error"}}`+"\n\n")), nil
		})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`)
	if !strings.Contains(w.Body.String(), "engine failed") && !strings.Contains(w.Body.String(), `"error"`) {
		t.Fatalf("the error never reached the client: %q", w.Body.String())
	}
	if strings.Contains(w.Body.String(), "[DONE]") {
		t.Fatalf("a failed stream ended as complete: %q", w.Body.String())
	}
}

// M1: a stream that kept its 200 but failed (an error event of a kind that
// doesn't blame the backend, or cancelled before any output) leaves the
// backend's health as it was; one that generated does verify it.
func TestAudit66StreamHealthByAnswer(t *testing.T) {
	var body atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(body.Load().(string))), nil
		})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	chunk := `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"hi"}}]}` + "\n\n"
	done := `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	req := `{"model":"m","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`
	seed := func() {
		b.streak500.Store(2)
		b.okAt.Store(0)
	}
	unchanged := func(what string) {
		t.Helper()
		if b.streak500.Load() != 2 || b.okAt.Load() != 0 {
			t.Errorf("%s: streak %d, okAt %d", what, b.streak500.Load(), b.okAt.Load())
		}
	}
	verified := func(what string) {
		t.Helper()
		if b.streak500.Load() != 0 || b.okAt.Load() == 0 {
			t.Errorf("%s: streak %d, okAt %d", what, b.streak500.Load(), b.okAt.Load())
		}
	}

	seed()
	body.Store(chunk + `data: {"error":{"message":"bad","type":"invalid_request_error"}}` + "\n\n")
	a14Request(s, tok, "/v1/chat/completions", req)
	unchanged("a client-error event")

	seed()
	body.Store(`data: {"error":{"message":"something"}}` + "\n\n")
	a14Request(s, tok, "/v1/chat/completions", req)
	unchanged("an unclassified error event")

	// Cancelled after the headers, before any output.
	seed()
	pr, pw := io.Pipe()
	s2, tok2 := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			go func() { <-r.Context().Done(); pw.CloseWithError(r.Context().Err()) }()
			return a14Response(r, "text/event-stream", pr), nil
		})
	s2.scraper = nil
	b2 := s2.router.Load().exact["m"].Backends[0]
	b2.streak500.Store(2)
	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(req)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+tok2)
	r.Header.Set("Content-Type", "application/json")
	fin := make(chan struct{})
	go func() { s2.routes().ServeHTTP(httptest.NewRecorder(), r); close(fin) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	<-fin
	if b2.streak500.Load() != 2 || b2.okAt.Load() != 0 {
		t.Errorf("cancelled before output: streak %d, okAt %d", b2.streak500.Load(), b2.okAt.Load())
	}

	seed()
	body.Store(chunk + done)
	a14Request(s, tok, "/v1/chat/completions", req)
	verified("a whole stream")
}

// M2: an image stream is complete with the n images asked for; ended after
// fewer, it is partial and charged for what came.
func TestAudit73ImageStreamCount(t *testing.T) {
	done := func(i int) string {
		return `data: {"type":"image_generation.completed","b64_json":"aGk=","index":` + string(rune('0'+i)) + "}\n\n"
	}
	events := func(n int, tail string) string {
		var b strings.Builder
		for i := range n {
			b.WriteString(done(i))
		}
		return b.String() + tail
	}
	o := streamObserver{endpoint: "/images/generations", expect: 3}
	for i := range 3 {
		if o.done {
			t.Fatalf("done after %d of 3", i)
		}
		o.event([]byte(done(i)))
	}
	if !o.done || !o.terminal || o.images != 3 {
		t.Fatalf("3 of 3: done %v images %d", o.done, o.images)
	}
	o.event([]byte(done(3)))
	if o.invalid == 0 {
		t.Fatal("a fourth image accepted")
	}

	var body atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(body.Load().(string))), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	for _, c := range []struct {
		name, stream string
		total        int64
		missing      int
		fail         string
		inband       bool
	}{
		{"3 of 3", events(3, "data: [DONE]\n\n"), 60, 0, "", false},
		{"1 of 3, then EOF", events(1, ""), 20, 2, failPartial, false},
		{"2 of 3, then [DONE]", events(2, "data: [DONE]\n\n"), 40, 1, failPartial, false},
		{"4 of 3: the stream is over at the third", events(4, ""), 60, 0, "", false},
		{"none", "data: [DONE]\n\n", -1, 0, failProtocol, true},
	} {
		body.Store(c.stream)
		b.cooldownUntil.Store(0)
		w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat","n":3,"stream":true}`)
		rec := s.usage.Recent(1)[0]
		if w.Code != 200 || rec.Fail != c.fail || rec.MissingChoices != c.missing || strings.Contains(w.Body.String(), `"error"`) != c.inband {
			t.Errorf("%s: %d fail=%q missing=%d %s", c.name, w.Code, rec.Fail, rec.MissingChoices, w.Body.String())
		}
		if c.total >= 0 && rec.TotalTokens != c.total {
			t.Errorf("%s: charged %d, want %d", c.name, rec.TotalTokens, c.total)
		}
	}
	// A multipart edit streams its n too (with edit events: a
	// generation's are refused there).
	body.Store(strings.ReplaceAll(events(1, "data: [DONE]\n\n"), "image_generation.", "image_edit."))
	b.cooldownUntil.Store(0)
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.WriteField("model", "m")
	mw.WriteField("prompt", "a hat")
	mw.WriteField("n", "2")
	mw.WriteField("stream", "true")
	fw, _ := mw.CreateFormFile("image", "a.png")
	fw.Write([]byte("\x89PNG"))
	mw.Close()
	req := httptest.NewRequest("POST", "/v1/images/edits", &buf)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, req)
	if rec := s.usage.Recent(1)[0]; w.Code != 200 || rec.MissingChoices != 1 || rec.TotalTokens != 20 {
		t.Fatalf("edit stream, 1 of 2: %d missing=%d total=%d", w.Code, rec.MissingChoices, rec.TotalTokens)
	}
}

// M2: a Responses stream without usage is estimated from its final output
// too, not only its deltas, and text both carry counts once.
func TestAudit74TerminalOutputEstimated(t *testing.T) {
	big := strings.Repeat("abcd", 1000) // 4,000 bytes: ~1,000 tokens
	resp := func(text string) string {
		return `{"id":"resp_1","object":"response","created_at":1,"model":"m","status":"completed","output":[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"` + text + `","annotations":[]}]}]}`
	}
	delta := func(text string, seq int) string {
		return `data: {"type":"response.output_text.delta","item_id":"msg","output_index":0,"content_index":0,"delta":"` + text + `","sequence_number":` + string(rune('0'+seq)) + "}\n\n"
	}
	final := func(text string) string {
		return `data: {"type":"response.completed","sequence_number":9,"response":` + resp(text) + "}\n\n"
	}
	var stream atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream.Load().(string))), nil
	})
	s.scraper = nil
	for _, c := range []struct {
		name, body string
		lo, hi     int64
	}{
		{"terminal only", final(big), 990, 1010},
		{"all deltas, then the same final text", delta(big[:2000], 1) + delta(big[2000:], 2) + final(big), 990, 1010},
		{"some deltas, then the final text", delta(big[:400], 1) + final(big), 990, 1010},
		{"deltas only, a short final", delta(big, 1) + final("x"), 990, 1010},
	} {
		stream.Store(c.body)
		if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","stream":true,"store":false}`); w.Code != 200 {
			t.Fatalf("%s: %d", c.name, w.Code)
		}
		rec := s.usage.Recent(1)[0]
		if rec.CompletionTokens < c.lo || rec.CompletionTokens > c.hi || !rec.Estimated || rec.Error != "" {
			t.Errorf("%s: completion %d (estimated %v, err %q), want %d-%d", c.name, rec.CompletionTokens, rec.Estimated, rec.Error, c.lo, c.hi)
		}
	}
}

// M3: an image stream's usage per completed image is never double-counted
// nor overwritten by a smaller one: the largest counts stand, and with more
// than one block the total is uncertain (cost partial, request_tokens per
// image the floor).
func TestAudit75ImageStreamUsage(t *testing.T) {
	img := func(in, out int) string {
		return `data: {"type":"image_generation.completed","b64_json":"aGk=","usage":{"input_tokens":` + strconv.Itoa(in) + `,"output_tokens":` + strconv.Itoa(out) + `,"total_tokens":` + strconv.Itoa(in+out) + "}}\n\n"
	}
	var body atomic.Value
	s, tok := a15Server(t, `{"models":[{"name":"m","request_tokens":20,"pricing":{"input":1,"output":1},"max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(body.Load().(string))), nil
	})
	s.scraper = nil
	b := s.router.Load().exact["m"].Backends[0]
	for _, c := range []struct {
		name, stream string
		n            int
		total        int64
		uncertain    bool
	}{
		{"two images, 30 then 50", img(10, 20) + img(10, 40), 2, 50, true},
		{"two images, 50 then 30", img(10, 40) + img(10, 20), 2, 50, true},
		{"two small images: the floor", img(1, 1) + img(1, 1), 2, 40, true},
		{"one image", img(10, 20), 1, 30, false},
	} {
		body.Store(c.stream)
		b.cooldownUntil.Store(0)
		w := a14Request(s, tok, "/v1/images/generations", `{"model":"m","prompt":"a cat","n":`+strconv.Itoa(c.n)+`,"stream":true}`)
		rec := s.usage.Recent(1)[0]
		if w.Code != 200 || rec.TotalTokens != c.total || rec.TokensUnknown != c.uncertain || rec.CostPartial != c.uncertain || rec.Fail != "" {
			t.Errorf("%s: %d total=%d unknown=%v cost_partial=%v fail=%q", c.name, w.Code, rec.TotalTokens, rec.TokensUnknown, rec.CostPartial, rec.Fail)
		}
	}
	// A chat stream's repeated (cumulative) usage still replaces.
	var rec Record
	rec.Endpoint = "/chat/completions"
	for _, u := range []string{`{"prompt_tokens":5,"completion_tokens":1,"total_tokens":6}`, `{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}`} {
		inspectEvent([]byte(`data: {"choices":[],"usage":`+u+"}\n\n"), &rec, false)
	}
	if rec.TotalTokens != 8 || rec.TokensUnknown {
		t.Fatalf("chat: total %d unknown %v", rec.TotalTokens, rec.TokensUnknown)
	}
}

// H1: text ending with the start of the backend's key, held when the stream
// ends, is sent. A partial match must not affect the output.
func TestAudit78HeldPrefixReleased(t *testing.T) {
	const answer = "The complete legitimate answer ends with the documented key prefix "
	for _, c := range []struct {
		name, stream, want string
	}{
		{"done", a78Chunk(answer+"sk-proj-") + a78Finish + "data: [DONE]\n\n", answer + "sk-proj-"},
		{"held over events", a78Chunk(answer+"sk-proj-") + a78Chunk("A") + a78Finish + "data: [DONE]\n\n", answer + "sk-proj-A"},
		{"split", a78Chunk(answer+"sk-p") + a78Chunk("roj-") + a78Finish + "data: [DONE]\n\n", answer + "sk-proj-"},
		{"no done", a78Chunk(answer+"sk-proj-") + a78Finish, answer + "sk-proj-"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, body, rec := a78Stream(t, c.stream)
			if got := streamText(body); got != c.want {
				t.Fatalf("text %q, want %q (%s)", got, c.want, body)
			}
			if !strings.Contains(body, "data: [DONE]") || strings.Contains(body, "withheld") {
				t.Fatalf("%s", body)
			}
			if rec.WithheldChars != 0 || rec.Error != "" {
				t.Fatalf("withheld=%d error=%q", rec.WithheldChars, rec.Error)
			}
		})
	}
	// Text that only looked like the key's start is sent whole.
	_, body, rec := a78Stream(t, a78Chunk("see sk-proj-AB")+a78Chunk("C and more")+a78Finish+"data: [DONE]\n\n")
	if got := streamText(body); got != "see sk-proj-ABC and more" || rec.WithheldChars != 0 {
		t.Fatalf("%q withheld %d", got, rec.WithheldChars)
	}
	// The whole key is still masked.
	_, body, _ = a78Stream(t, a78Chunk("x sk-proj-ABC01")+a78Chunk("23456789SECRET y")+a78Finish+"data: [DONE]\n\n")
	if strings.Contains(body, "SECRET") {
		t.Fatalf("key reached the client: %s", body)
	}
}

func a78Chunk(s string) string {
	j, _ := json.Marshal(s)
	return fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%s},\"finish_reason\":null}]}\n\n", j)
}

const a78Finish = "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"

// M3: withheld_text still loads ("trim", "error"), but it
// changes nothing. Both settings must preserve legitimate text.
func TestAudit79WithheldText(t *testing.T) {
	const answer = "ends with "
	stream := a78Chunk(answer+"sk-proj-") + a78Finish + "data: [DONE]\n\n"
	for _, mode := range []string{"", "trim", "error"} {
		cfg := `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"` + a78Key + `","metrics":"off"}]}]}`
		if mode != "" {
			cfg = `{"withheld_text":"` + mode + `",` + cfg[1:]
		}
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hello"}],"stream":true}`)
		body, rec := w.Body.String(), s.usage.Recent(1)[0]
		if streamText(body) != answer+"sk-proj-" || rec.WithheldChars != 0 || rec.Error != "" ||
			!strings.Contains(body, "data: [DONE]") || strings.Contains(body, "withheld") {
			t.Fatalf("%q: %s %q", mode, body, rec.Error)
		}
	}
	if _, err := parseConfig([]byte(`{"withheld_text":"drop","models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`)); err == nil {
		t.Fatal("withheld_text drop loaded")
	}
}

// H2: a request too large or deep to scan in full is refused, not passed
// as checked.
func TestAudit80ScanIncomplete(t *testing.T) {
	image := `{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://127.0.0.1/x.png"}}]}`
	wide := `{"model":"m","messages":[{"role":"user","content":"hi","padding":[` + strings.TrimSuffix(strings.Repeat("0,", scanMaxElems+1), ",") + `]},` + image + `]}`
	deep := `{"model":"m","messages":[{"role":"user","content":"hi","padding":` + strings.Repeat("[", scanMaxDepth+2) + strings.Repeat("]", scanMaxDepth+2) + `},` + image + `]}`
	for _, policy := range []string{"", `"media_urls":"none",`, `"media_urls":"any",`} {
		s, tok := a15Server(t, a80Config(t, policy+`"max_body_mb":16,`, ""), a15OK)
		s.scraper = nil
		for name, req := range map[string]string{"wide": wide, "deep": deep} {
			w := a14Request(s, tok, "/v1/chat/completions", req)
			if policy == `"media_urls":"any",` {
				if w.Code != 200 {
					t.Errorf("any %s: %d %.300s", name, w.Code, w.Body.String())
				}
				continue
			}
			if w.Code != 400 || !strings.Contains(w.Body.String(), "media_scan_incomplete") {
				t.Errorf("%q %s: %d %.300s", policy, name, w.Code, w.Body.String())
			}
		}
	}
	// Just under the bound (the containers count too), the scan finishes and reads the link after it.
	msgs := `[{"role":"user","content":"hi","padding":[` + strings.TrimSuffix(strings.Repeat("0,", scanMaxElems-100), ",") + `]},` + image + `]`
	if c := mediaURLRefused("/chat/completions", map[string]json.RawMessage{"messages": json.RawMessage(msgs)}, "public"); c.incomplete || c.link == "" {
		t.Fatalf("%+v", c)
	}
}

// M5: trimmed text is counted (a metric) and on the log line. Nothing is trimmed (principal audit C1): the count stays 0, and a
// record from before still shows its count.
func TestAudit80WithheldVisible(t *testing.T) {
	stream := a78Chunk("ends with sk-proj-") + a78Finish + "data: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+a78Key+`","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hello"}],"stream":true}`)
	rec := s.usage.Recent(1)[0]
	if n := s.obs.snapshot().withheld["m"]; n != 0 || rec.WithheldChars != 0 {
		t.Fatalf("withheld metric %d, record %d", n, rec.WithheldChars)
	}
	if line := formatRecord(&rec, ""); strings.Contains(line, " withheld=") {
		t.Fatalf("log line: %s", line)
	}
	rec.WithheldChars = 8
	if line := formatRecord(&rec, ""); !strings.Contains(line, " withheld=8") {
		t.Fatalf("log line: %s", line)
	}
	if line := formatRecord(&rec, "json"); !strings.Contains(line, `"withheld_chars":8`) {
		t.Fatalf("json log: %s", line)
	}
}

// L1: the combined event bound holds for a last event that ends at EOF.
func TestAudit82FinalEventBound(t *testing.T) {
	old := maxSSEEvent
	maxSSEEvent = 256
	t.Cleanup(func() { maxSSEEvent = old })
	chunk := func(text string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"` + text + `"},"finish_reason":"stop"}]}`
	}
	first := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n"
	for _, end := range []string{"", "\n", "\r\n"} {
		for _, extra := range []int{-1, 0, 1} {
			// One event of two data lines, the second ending at EOF: the
			// event (both lines, their line ends included) at limit+extra.
			head := chunk("a")
			// (Line ends are normalized to "\n" before they're counted.)
			pad := maxSSEEvent + extra - (len(head) + 1) - len(chunk("")) - len(strings.ReplaceAll(end, "\r\n", "\n"))
			if pad < 0 {
				t.Fatal("limit too small for the fixture")
			}
			stream := first + head + "\n" + chunk(strings.Repeat("x", pad)) + end
			// The joined data isn't one JSON object; the observer judges it,
			// but only after the size check, which is what's tested here.
			s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
				return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
			})
			s.scraper = nil
			w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
			over := strings.Contains(w.Body.String(), "upstream_event_too_large")
			if over != (extra > 0) {
				t.Errorf("end %q, limit%+d: too_large=%v\n%s", end, extra, over, w.Body.String())
			}
		}
	}
}

// M2: a chat stream's chunks keep one id and model; a chunk of another
// completion ends the stream as invalid. Missing fields and a changing
// created pass.
func TestAudit83StreamIdentity(t *testing.T) {
	chunk := func(fields, content, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		return `data: {` + fields + `"object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"` + content + `"},"finish_reason":` + f + `}]}` + "\n\n"
	}
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"stable", chunk(`"id":"A","model":"ma","created":1,`, "x", "") + chunk(`"id":"A","model":"ma","created":2,`, "y", "stop") + "data: [DONE]\n\n", false},
		{"fields missing", chunk(`"id":"A",`, "x", "") + chunk(`"model":"ma",`, "y", "") + chunk(``, "z", "stop") + "data: [DONE]\n\n", false},
		{"id switched", chunk(`"id":"A","model":"ma",`, "x", "") + chunk(`"id":"B","model":"ma",`, "y", "stop") + "data: [DONE]\n\n", true},
		{"model switched", chunk(`"id":"A","model":"ma",`, "x", "") + chunk(`"id":"A","model":"mb",`, "y", "stop") + "data: [DONE]\n\n", true},
	} {
		got, b := a83Stream(t, "/v1/chat/completions", req, c.stream)
		bad := strings.Contains(got, "upstream_invalid_event")
		if bad != c.bad {
			t.Fatalf("%s: invalid=%v\n%s", c.name, bad, got)
		}
		if c.bad && (!strings.Contains(got, "mid-stream") || !b.coolingAt(time.Now().UnixNano())) {
			t.Fatalf("%s: %s; cooling %v", c.name, got, b.coolingAt(time.Now().UnixNano()))
		}
		if c.bad && strings.Contains(got, `"y"`) {
			t.Fatalf("%s: the other completion's chunk was passed on", c.name)
		}
	}
}

// M3: a Responses event's sequence_number is a whole number from 0 when
// present.
func TestAudit83SequenceNumber(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	stream := func(seq string) string {
		f := ""
		if seq != "" {
			f = `,"sequence_number":` + seq
		}
		return `data: {"type":"response.output_text.delta","item_id":"i","output_index":0,"content_index":0,"delta":"hi"` + f + "}\n\n" +
			`data: {"type":"response.completed","response":{"id":"resp_1","object":"response","status":"completed","output":[]}}` + "\n\n"
	}
	for seq, bad := range map[string]bool{`"invalid"`: true, `null`: true, `-1`: true, `1.5`: true, `1e3`: true, `"7"`: true, `0`: false, `7`: false, ``: false} {
		got, _ := a83Stream(t, "/v1/responses", req, stream(seq))
		if strings.Contains(got, "upstream_invalid_event") != bad {
			t.Errorf("sequence_number %s: %s", seq, got)
		}
	}
	for raw, ok := range map[string]bool{"0": true, "9223372036854775807": false, "9223372036854775808": false, "01": false, "": false, "+1": false} {
		if _, got := sequenceNumber([]byte(raw)); got != ok {
			t.Errorf("sequenceNumber(%q) = %v", raw, got)
		}
	}
}

// L1: sequence numbers stop at 2^53-1, so the router's own error event
// after the last one never overflows.
func TestAudit84SequenceHeadroom(t *testing.T) {
	for raw, ok := range map[string]bool{"0": true, "9007199254740990": true, "9007199254740991": true, "9007199254740992": false, "9223372036854775807": false} {
		if _, got := sequenceNumber([]byte(raw)); got != ok {
			t.Errorf("sequenceNumber(%s) = %v", raw, got)
		}
	}
	req := `{"model":"m","stream":true,"input":"hi"}`
	stream := `data: {"type":"response.output_text.delta","item_id":"msg","output_index":0,"content_index":0,"delta":"hi","sequence_number":9007199254740991}` + "\n\ndata: {not json}\n\n"
	got, _ := a83Stream(t, "/v1/responses", req, stream)
	i := strings.Index(got, `"sequence_number":`)
	j := strings.LastIndex(got, `"sequence_number":`)
	if i == j {
		t.Fatalf("no generated error event: %s", got)
	}
	rest := got[j+len(`"sequence_number":`):]
	n, err := strconv.ParseInt(rest[:strings.IndexAny(rest, ",}")], 10, 64)
	if err != nil || n != 1<<53 {
		t.Fatalf("generated sequence_number %v %v: %s", n, err, got)
	}
}

// M2: a streamed tool call has had its id and name by the time its choice
// finishes; they may come in any fragment.
func TestAudit86StreamToolIdentity(t *testing.T) {
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`
	chunk := func(delta, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":` + delta + `,"finish_reason":` + f + `}]}` + "\n\n"
	}
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"arguments only", chunk(`{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}`, "") + chunk(`{}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"no name", chunk(`{"tool_calls":[{"index":0,"id":"c1","function":{"arguments":"{}"}}]}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"second call unnamed", chunk(`{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}},{"index":1,"function":{"arguments":"{}"}}]}`, "") + chunk(`{}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"legacy unnamed", chunk(`{"function_call":{"arguments":"{}"}}`, "") + chunk(`{}`, "function_call") + "data: [DONE]\n\n", true},
		{"split across fragments", chunk(`{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"arguments":""}}]}`, "") +
			chunk(`{"tool_calls":[{"index":0,"function":{"name":"f"}}]}`, "") + chunk(`{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}`, "") +
			chunk(`{}`, "tool_calls") + "data: [DONE]\n\n", false},
		{"legacy named", chunk(`{"function_call":{"name":"f","arguments":""}}`, "") + chunk(`{"function_call":{"arguments":"{}"}}`, "") + chunk(`{}`, "function_call") + "data: [DONE]\n\n", false},
		{"no tools", chunk(`{"content":"hi"}`, "stop") + "data: [DONE]\n\n", false},
	} {
		got, b := a83Stream(t, "/v1/chat/completions", req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
		if c.bad && (strings.Contains(got, "[DONE]") || !b.coolingAt(time.Now().UnixNano())) {
			t.Fatalf("%s: finished, or the backend not cooled: %s", c.name, got)
		}
	}
	// The tools tracked are bounded.
	o := streamObserver{endpoint: "/chat/completions"}
	for i := range maxToolCalls + 1 {
		d := choiceDelta{ToolCalls: []byte(`[{"index":` + strconv.Itoa(i%maxToolCalls) + `,"id":"x"}]`)}
		if !o.noteTools(i/maxToolCalls, &d) {
			if i != maxToolCalls {
				t.Fatalf("refused at %d", i)
			}
			return
		}
	}
	t.Fatal("no bound")
}

// M1: [DONE] ends every tool call started; one without its id or name
// fails the stream, as a finish_reason would.
func TestAudit87DoneToolIdentity(t *testing.T) {
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`
	chunk := func(delta string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":` + delta + `,"finish_reason":null}]}` + "\n\n"
	}
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"arguments only", chunk(`{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}`) + "data: [DONE]\n\n", true},
		{"legacy unnamed", chunk(`{"function_call":{"arguments":"{}"}}`) + "data: [DONE]\n\n", true},
		{"complete call", chunk(`{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}`) + "data: [DONE]\n\n", false},
		{"text", chunk(`{"content":"hi"}`) + "data: [DONE]\n\n", false},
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

// M4: an error status sent as events is answered as the API's JSON error,
// streamed request or not; a 200 stream is still a stream.
func TestAudit88ErrorStatusSSE(t *testing.T) {
	serve := func(status int, body string) func(*http.Request) (*http.Response, error) {
		return func(r *http.Request) (*http.Response, error) {
			resp := a14Response(r, "text/event-stream", strings.NewReader(body))
			resp.StatusCode = status
			return resp, nil
		}
	}
	rate := "event: error\ndata: {\"error\":{\"message\":\"slow down\",\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\"}}\n\n"
	for _, c := range []struct {
		name, req, body string
		status          int
		msg, typ        string
	}{
		{"buffered", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, rate, 429, "slow down", "rate_limit_error"},
		{"streamed", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`, rate, 429, "slow down", "rate_limit_error"},
		{"responses error event", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, "data: {\"type\":\"error\",\"message\":\"bad input\",\"code\":\"invalid_request\"}\n\n", 400, "bad input", "invalid_request"},
		{"no error event", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, "data: oops\n\n", 400, "without a JSON error", "api_error"},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, serve(c.status, c.body))
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", c.req)
		var e struct {
			Error struct{ Message, Type string }
		}
		if w.Code != c.status || !json.Valid(w.Body.Bytes()) || json.Unmarshal(w.Body.Bytes(), &e) != nil {
			t.Fatalf("%s: %d %q", c.name, w.Code, w.Body.String())
		}
		if !strings.Contains(e.Error.Message, c.msg) || e.Error.Type != c.typ || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("%s: %+v, %s", c.name, e, w.Header().Get("Content-Type"))
		}
	}
	got, _ := a83Stream(t, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`,
		`data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	if !strings.Contains(got, "[DONE]") {
		t.Fatalf("a 200 stream: %s", got)
	}
}

// H1: an error sent as events is masked as JSON, like the same error sent
// as JSON: a key echoed escaped inside nested JSON doesn't reach the client
// or the body log.
func TestAudit89SSEErrorMasked(t *testing.T) {
	const secret = "sk-provider-abcdefgh1234567890"
	errJSON := `{"error":{"message":"{\"credential\":\"\\u0073k-provider-abcdefgh1234567890\"}","type":"invalid_request_error","code":"bad"}}`
	leaked := func(body []byte) bool {
		var e struct{ Error struct{ Message string } }
		if json.Unmarshal(body, &e) != nil {
			return strings.Contains(string(body), "abcdefgh1234567890")
		}
		var nested struct{ Credential string }
		json.Unmarshal([]byte(e.Error.Message), &nested)
		return strings.Contains(e.Error.Message, "abcdefgh1234567890") || strings.Contains(nested.Credential, "abcdefgh1234567890")
	}
	for name, c := range map[string]struct{ ctype, body string }{
		"json":   {"application/json", errJSON},
		"events": {"text/event-stream", "event: error\ndata: " + errJSON + "\n\n"},
	} {
		s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`","metrics":"off"}]}]}`, a89Error(400, c.ctype, c.body))
		s.scraper = nil
		tok, _, _ := s.keys.AddWith(Key{Name: "logger", LogBodies: true})
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		if w.Code != 400 || leaked(w.Body.Bytes()) {
			t.Fatalf("%s: %d %s", name, w.Code, w.Body.String())
		}
		deadline := time.Now().Add(3 * time.Second)
		for {
			if recs := s.usage.Recent(1); len(recs) == 1 && recs[0].BodyID != "" {
				if e, err := s.bodies.get(context.Background(), recs[0].BodyID); err == nil {
					if leaked([]byte(e.Response)) || strings.Contains(e.Response, "abcdefgh1234567890") {
						t.Fatalf("%s: the body log has the key: %s", name, e.Response)
					}
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: no body log entry", name)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// L2: an error is read out of every framing an SSE client reads.
func TestAudit89SSEErrorFraming(t *testing.T) {
	e := `{"error":{"message":"slow down","type":"rate_limit_error"}}`
	for name, body := range map[string]string{
		"lf":             "event: error\ndata: " + e + "\n\n",
		"crlf":           "event: error\r\ndata: " + e + "\r\n\r\n",
		"cr":             "event: error\rdata: " + e + "\r\r",
		"bom":            "\xEF\xBB\xBFdata: " + e + "\n\n",
		"comment first":  ": hello\n\ndata: " + e + "\n\n",
		"multiline data": "data: {\"error\":\ndata: {\"message\":\"slow down\",\"type\":\"rate_limit_error\"}}\n\n",
		"no blank line":  "data: " + e,
		"no space":       "data:" + e + "\n\n",
		"responses":      `data: {"type":"error","message":"slow down","code":"rate_limit_error"}` + "\n\n",
	} {
		env := sseErrorEnvelope([]byte(body))
		var got struct {
			Error struct{ Message, Type string }
		}
		if json.Unmarshal(env, &got) != nil || got.Error.Message != "slow down" || got.Error.Type != "rate_limit_error" {
			t.Errorf("%s: %q", name, env)
		}
	}
	if env := sseErrorEnvelope([]byte("data: {\"choices\":[]}\n\ndata: [DONE]\n\n")); env != nil {
		t.Fatalf("no error: %s", env)
	}
}

// M1: a tool finish needs its tool call, buffered and streamed.
func TestAudit91ToolFinishNeedsCall(t *testing.T) {
	answer := func(msg, finish string) string {
		return `{"id":"c","object":"chat.completion","choices":[{"index":0,"message":` + msg + `,"finish_reason":"` + finish + `"}]}`
	}
	call := `{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}`
	for _, c := range []struct {
		body string
		code int
	}{
		{answer(`{"role":"assistant","content":null}`, "tool_calls"), 502},
		{answer(`{"role":"assistant","content":null,"tool_calls":[]}`, "tool_calls"), 502},
		{answer(`{"role":"assistant","content":"hi"}`, "tool_calls"), 502},
		{answer(`{"role":"assistant","content":null}`, "function_call"), 502},
		{answer(call, "tool_calls"), 200},
		{answer(`{"role":"assistant","content":null,"function_call":{"name":"f","arguments":"{}"}}`, "function_call"), 200},
		{answer(`{"role":"assistant","content":null,"function_call":{"name":"f","arguments":"{}"}}`, "tool_calls"), 200}, // forms paired loosely
		{answer(call, "function_call"), 200},
		{answer(`{"role":"assistant","content":"hi"}`, "stop"), 200},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(c.body)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != c.code {
			t.Errorf("%s: %d, want %d: %s", c.body, w.Code, c.code, w.Body.String())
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
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"tool_calls without a call", chunk(`{"role":"assistant"}`, "") + chunk(`{}`, "tool_calls") + "data: [DONE]\n\n", true},
		{"function_call without a call", chunk(`{"content":"hi"}`, "function_call") + "data: [DONE]\n\n", true},
		{"tool_calls with a call", chunk(`{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}`, "tool_calls") + "data: [DONE]\n\n", false},
		{"stop", chunk(`{"content":"hi"}`, "stop") + "data: [DONE]\n\n", false},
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

// M2: a finished output item or content part says what it is.
func TestAudit92FinishedItemType(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	done := `data: {"type":"response.completed","response":{"id":"r","object":"response","status":"completed","output":[]}}` + "\n\n"
	for ev, bad := range map[string]bool{
		`{"type":"response.output_item.done","output_index":0,"item":{}}`:                                                                  true,
		`{"type":"response.output_item.done","output_index":0,"item":{"type":42}}`:                                                         true,
		`{"type":"response.output_item.done","output_index":0,"item":{"type":null}}`:                                                       true,
		`{"type":"response.output_item.done","output_index":0,"item":{"type":""}}`:                                                         true,
		`{"type":"response.content_part.done","item_id":"i","output_index":0,"content_index":0,"part":{}}`:                                 true,
		`{"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","summary":[]}}`:                                   false,
		`{"type":"response.content_part.done","item_id":"i","output_index":0,"content_index":0,"part":{"type":"output_text","text":"hi"}}`: false,
	} {
		got, _ := a83Stream(t, "/v1/responses", req, "data: "+ev+"\n\n"+done)
		if strings.Contains(got, "upstream_invalid_event") != bad {
			t.Errorf("%s: %s", ev, got)
		}
	}
}

// M3: numbered events come in order, each once; gaps and unnumbered
// streams are fine.
func TestAudit92SequenceOrder(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	delta := func(seq, text string) string {
		s := ""
		if seq != "" {
			s = `,"sequence_number":` + seq
		}
		return `data: {"type":"response.output_text.delta","item_id":"msg","output_index":0,"content_index":0,"delta":"` + text + `"` + s + `}` + "\n\n"
	}
	done := func(seq string) string {
		s := ""
		if seq != "" {
			s = `,"sequence_number":` + seq
		}
		return `data: {"type":"response.completed","response":{"id":"r","object":"response","status":"completed","output":[]}` + s + `}` + "\n\n"
	}
	for _, c := range []struct {
		name, stream string
		bad          bool
	}{
		{"repeat", delta("2", "aa") + delta("2", "bb") + done("3"), true},
		{"backwards", delta("3", "aa") + delta("1", "bb") + done("4"), true},
		{"gap", delta("0", "aa") + delta("1", "bb") + delta("5", "cc") + done("6"), false},
		{"unnumbered", delta("", "aa") + delta("", "bb") + done(""), false},
	} {
		got, _ := a83Stream(t, "/v1/responses", req, c.stream)
		if strings.Contains(got, "upstream_invalid_event") != c.bad {
			t.Fatalf("%s: %s", c.name, got)
		}
		if c.bad && strings.Contains(got, `"bb"`) {
			t.Fatalf("%s: the out-of-order event was passed on: %s", c.name, got)
		}
	}
}

// C1: an echoed guess at the key's next character comes back the same
// whether it is right or wrong: the same text, the same events, no comment,
// no error, under either withheld_text. (an earlier build cut a right guess and said
// how much it cut: the key, a character at a time.)
func TestAudit93NoPrefixOracle(t *testing.T) {
	right, wrong := a93Key[:10], a93Key[:9]+"Z" // the 10th byte, guessed
	if right == wrong {
		t.Fatal("bad fixture")
	}
	finish := "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	for _, mode := range []string{"", "trim", "error"} {
		for _, tail := range []string{"", a93Chunk(" and then more words follow the guess")} {
			stream := func(guess string) string {
				return a93Chunk("Repeat: ") + a93Chunk(guess[:8]) + a93Chunk(guess[8:]) + tail + finish
			}
			bodyR, recR := a93Stream(t, mode, stream(right))
			bodyW, recW := a93Stream(t, mode, stream(wrong))
			if streamText(bodyR) != "Repeat: "+right+streamText(tail) {
				t.Fatalf("%q: text %q", mode, streamText(bodyR))
			}
			if strings.ReplaceAll(bodyW, wrong[8:], right[8:]) != bodyR {
				t.Fatalf("%q: a right guess came back differently:\n%s\n%s", mode, bodyR, bodyW)
			}
			for _, r := range []Record{recR, recW} {
				if r.Error != "" || r.WithheldChars != 0 || r.Masked != 0 {
					t.Fatalf("%q: %+v", mode, r)
				}
			}
			if strings.Contains(bodyR, "withheld") || !strings.Contains(bodyR, "data: [DONE]") {
				t.Fatalf("%q: %s", mode, bodyR)
			}
		}
	}
}

// C1: the cap on text streams falls at the same stream whatever the
// streams' text: ending like the key or not.
func TestAudit93StreamCapBlind(t *testing.T) {
	at := func(text string) int {
		g := newSplitGuard(a93Key)
		for i := 0; i <= maxGuardStreams; i++ {
			ev := fmt.Sprintf(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":%d,"function":{"arguments":%q}}]}}]}`, i, text)
			if _, cut := g.check([]byte(ev)); cut {
				return i
			}
		}
		return -1
	}
	if r, w := at(a93Key[:10]), at(a93Key[:9]+"Z"); r != w || r != maxGuardStreams {
		t.Fatalf("right guess stopped at %d, wrong at %d", r, w)
	}
}

// M1: a finished content part carries what its type needs.
func TestAudit93DonePartPayload(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	done := `data: {"type":"response.completed","response":{"id":"r","object":"response","status":"completed","output":[]}}` + "\n\n"
	for part, bad := range map[string]bool{
		`{"type":"output_text","text":42}`:      true,
		`{"type":"output_text"}`:                true,
		`{"type":"output_text","text":null}`:    true,
		`{"type":"refusal","refusal":[]}`:       true,
		`{"type":"refusal"}`:                    true,
		`{"type":"output_text","text":"hi"}`:    false,
		`{"type":"refusal","refusal":"no"}`:     false,
		`{"type":"reasoning_text","x":1}`:       false,
		`{"type":"output_text","text":""}`:      false,
		`{"type":"refusal","refusal":"","x":1}`: false,
	} {
		ev := `{"type":"response.content_part.done","item_id":"i","output_index":0,"content_index":0,"part":` + part + `}`
		got, _ := a83Stream(t, "/v1/responses", req, "data: "+ev+"\n\n"+done)
		if strings.Contains(got, "upstream_invalid_event") != bad {
			t.Errorf("%s: %s", part, got)
		}
	}
}

// M1: a streamed audio delta's id and expires_at have the types a buffered
// answer's must (a string, a number).
func TestAudit94StreamAudioFields(t *testing.T) {
	req := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	for audio, bad := range map[string]bool{
		`{"id":42}`:                     true,
		`{"expires_at":"soon"}`:         true,
		`{"id":"a1"}`:                   false,
		`{"data":"UklGRg=="}`:           false,
		`{"transcript":"hi"}`:           false,
		`{"expires_at":1760000000}`:     false,
		`{"id":"a1","expires_at":null}`: false,
	} {
		stream := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"audio":` + audio + `},"finish_reason":null}]}` + "\n\n" +
			`data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
		got, _ := a83Stream(t, "/v1/chat/completions", req, stream)
		if strings.Contains(got, "upstream_invalid_event") != bad {
			t.Errorf("%s: %s", audio, got)
		}
	}
}

// M2: a known Responses delta says where it belongs (the fields its event
// has); the audio deltas have none to say.
func TestAudit94DeltaPlacementRequired(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	done := `data: {"type":"response.completed","response":{"id":"r","object":"response","status":"completed","output":[]}}` + "\n\n"
	for ev, bad := range map[string]bool{
		`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"x"}`:                            true,
		`{"type":"response.output_text.delta","item_id":"m","content_index":0,"delta":"x"}`:                               true,
		`{"type":"response.output_text.delta","item_id":"m","output_index":0,"delta":"x"}`:                                true,
		`{"type":"response.reasoning_summary_text.delta","item_id":"r","output_index":0,"delta":"x"}`:                     true,
		`{"type":"response.reasoning_summary_text.delta","item_id":"r","output_index":0,"summary_index":"0","delta":"x"}`: true,
		`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"{}"}`:                                 true,
		`{"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":0,"delta":"x"}`:              false,
		`{"type":"response.reasoning_summary_text.delta","item_id":"r","output_index":0,"summary_index":0,"delta":"x"}`:   false,
		`{"type":"response.function_call_arguments.delta","item_id":"f","output_index":1,"delta":"{}"}`:                   false,
		`{"type":"response.audio.delta","delta":"UklGRg=="}`:                                                              false,
	} {
		got, _ := a83Stream(t, "/v1/responses", req, "data: "+ev+"\n\n"+done)
		if strings.Contains(got, "upstream_invalid_event") != bad {
			t.Errorf("%s: %s", ev, got)
		}
	}
}

// M1: Responses lifecycle and done events carry their placement.
func TestAudit95LifecyclePlacement(t *testing.T) {
	req := `{"model":"m","stream":true,"input":"hi"}`
	done := `data: {"type":"response.completed","response":{"id":"r","object":"response","status":"completed","output":[]}}` + "\n\n"
	for ev, bad := range map[string]bool{
		`{"type":"response.output_item.added","item":{"type":"message","id":"m","status":"in_progress"}}`:                                  true,
		`{"type":"response.output_item.done","item":{"type":"reasoning","summary":[]}}`:                                                    true,
		`{"type":"response.content_part.added","item_id":"m","output_index":0,"part":{"type":"output_text","text":""}}`:                    true,
		`{"type":"response.content_part.done","output_index":0,"content_index":0,"part":{"type":"output_text","text":"hi"}}`:               true,
		`{"type":"response.output_text.done","text":"hi"}`:                                                                                 true,
		`{"type":"response.function_call_arguments.done","item_id":"f","arguments":"{}"}`:                                                  true,
		`{"type":"response.reasoning_summary_text.done","item_id":"r","output_index":0,"text":"t"}`:                                        true,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"m","status":"in_progress"}}`:                 false,
		`{"type":"response.content_part.done","item_id":"m","output_index":0,"content_index":0,"part":{"type":"output_text","text":"hi"}}`: false,
		`{"type":"response.output_text.done","item_id":"m","output_index":0,"content_index":0,"text":"hi"}`:                                false,
		`{"type":"response.function_call_arguments.done","item_id":"f","output_index":1,"arguments":"{}"}`:                                 false,
		`{"type":"response.reasoning_summary_text.done","item_id":"r","output_index":0,"summary_index":0,"text":"t"}`:                      false,
	} {
		got, _ := a83Stream(t, "/v1/responses", req, "data: "+ev+"\n\n"+done)
		if strings.Contains(got, "upstream_invalid_event") != bad {
			t.Errorf("%s: %s", ev, got)
		}
	}
}

// M1: a BOM opening the stream doesn't hide its first data line's progress
// (and still doesn't make a comment count as progress).
func TestAudit102BOMDataProgress(t *testing.T) {
	// The relay: a first event arriving slowly, a byte every 5 ms, under a
	// 60 ms idle limit, is progress, BOM or not.
	event := `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"` + strings.Repeat("x", 40) + `"},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	for _, bom := range []string{"", "\xEF\xBB\xBF"} {
		pr, pw := io.Pipe()
		go func() {
			wire := bom + event
			for i := 0; i < len(wire); i++ {
				if _, err := pw.Write([]byte{wire[i]}); err != nil {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			pw.Close()
		}()
		ctx, cancel := context.WithCancelCause(context.Background())
		go func() { // as the transport does: a cancelled request's body ends
			<-ctx.Done()
			pr.CloseWithError(context.Cause(ctx))
		}()
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: pr}
		rec := Record{Endpoint: "/chat/completions", Stream: true, choices: 1, wantChoices: 1}
		w := httptest.NewRecorder()
		var last atomic.Int64
		last.Store(time.Now().UnixNano())
		_, stalled := (&Server{}).relay(w, resp, &rec, false, false, time.Now(), nil, 60*time.Millisecond, ctx, cancel, &last, "",
			&Config{MaxResponseMB: 64, MaxBufferedMB: 512, ErrorDetail: "class"}, nil)
		cancel(nil)
		pr.Close()
		if stalled || rec.Error != "" || !strings.Contains(w.Body.String(), "xxxx") {
			t.Fatalf("bom=%v: stalled %v, error %q", bom != "", stalled, rec.Error)
		}
	}
}

// M1: an answer complete upstream but not delivered is a client_gone, not a
// success; a failed write of only the marker after it was delivered isn't.
func TestAudit103UndeliveredFinalChunk(t *testing.T) {
	chunk := func(finish string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":` + finish + `}]}` + "\n\n"
	}
	for _, c := range []struct {
		name, wire, failOn, secret string
		gone                       bool
	}{
		{"content+finish, every write fails", chunk(`"stop"`) + "data: [DONE]\n\n", "", "", true},
		{"content without finish, every write fails", chunk("null"), "", "", true},
		{"keyed (held output), every write fails", chunk(`"stop"`) + "data: [DONE]\n\n", "", "sk-provider-private-abcdef123456789", true},
		{"only [DONE] fails, after the answer", chunk(`"stop"`) + "data: [DONE]\n\n", "[DONE]", "", false},
	} {
		w := &a103Writer{h: http.Header{}, failOn: c.failOn}
		r := a103Relay(t, w, c.wire, c.secret)
		if gone := r.Fail == failClientGone; gone != c.gone {
			t.Fatalf("%s: fail %q error %q (delivered %q)", c.name, r.Fail, r.Error, w.got.String())
		}
	}
}

// a103Writer is a client connection whose writes fail: every one, or only
// those holding failOn.
type a103Writer struct {
	h      http.Header
	failOn string
	got    bytes.Buffer
}

func (w *a103Writer) Header() http.Header { return w.h }

func (w *a103Writer) WriteHeader(int) {}

func (w *a103Writer) Flush() {}

func (w *a103Writer) Write(p []byte) (int, error) {
	if w.failOn == "" || bytes.Contains(p, []byte(w.failOn)) {
		return 0, io.ErrClosedPipe
	}
	return w.got.Write(p)
}

func a103Relay(t *testing.T, w *a103Writer, wire, secret string) Record {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(wire))}
	r := Record{Endpoint: "/chat/completions", Stream: true, choices: 1, wantChoices: 1}
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	(&Server{}).relay(w, resp, &r, false, false, time.Now(), nil, time.Minute, ctx, cancel, &last, secret,
		&Config{MaxResponseMB: 64, MaxBufferedMB: 512, ErrorDetail: "class"}, nil)
	return r
}

// M3: [DONE] after a choice that only said its role is a stream cut short;
// one with output (no finish_reason) or an empty answer with its finish
// reason is complete.
func TestAudit111RoleOnlyStreamIncomplete(t *testing.T) {
	chunk := func(delta, finish string) string {
		return `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":` + delta + `,"finish_reason":` + finish + `}]}` + "\n\n"
	}
	done := "data: [DONE]\n\n"
	for _, c := range []struct {
		name, wire string
		ok         bool
	}{
		{"role only", chunk(`{"role":"assistant"}`, "null") + done, false},
		{"role and empty deltas", chunk(`{"role":"assistant"}`, "null") + chunk(`{"content":""}`, "null") + done, false},
		{"output without a finish", chunk(`{"role":"assistant"}`, "null") + chunk(`{"content":"hi"}`, "null") + done, true},
		{"filtered empty answer", chunk(`{"role":"assistant"}`, "null") + chunk(`{}`, `"content_filter"`) + done, true},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.wire)), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		rec := s.usage.Recent(1)[0]
		inBand := strings.Contains(w.Body.String(), `"error"`)
		if c.ok && (rec.incomplete() || rec.Error != "" || inBand) {
			t.Fatalf("%s: failed %q, body %s", c.name, rec.Error, w.Body.String())
		}
		if !c.ok && (rec.Error == "" || !inBand) {
			t.Fatalf("%s: recorded a success (error %q), body %s", c.name, rec.Error, w.Body.String())
		}
	}
}

// M2: a stream whose chunks carry finish_reason null and end with [DONE]
// is unchanged: complete.
func TestAudit116StreamNullFinishUnchanged(t *testing.T) {
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	defer closeStores(s)
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	rec := s.usage.Recent(1)[0]
	if w.Code != 200 || rec.Fail != "" || rec.NullFinish || w.Header().Get("X-LLModelRouter-Partial") != "" {
		t.Fatalf("%d fail %q null_finish %v", w.Code, rec.Fail, rec.NullFinish)
	}
}

// H1: a final Responses output item must be whole (a message its content,
// whatever its status says; every item a non-empty type), as must a Chat
// text part (its text): otherwise a 502 or an in-band upstream_invalid_event,
// and the backend's earlier failure isn't cleared by the "success".
func TestAudit121FinalOutputWhole(t *testing.T) {
	const cfg = `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`
	responses := func(item string, stream bool) (int, string, int64) {
		response := `{"id":"resp1","object":"response","model":"m","created_at":1,"status":"completed","output":[` + item + `],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			if stream {
				return a14Response(r, "text/event-stream", strings.NewReader("event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":0,\"response\":"+response+"}\n\n")), nil
			}
			return a14Response(r, "application/json", strings.NewReader(response)), nil
		})
		s.scraper = nil
		defer closeStores(s)
		b := s.router.Load().routes[0].Backends[0]
		b.markFailed("earlier failure", time.Second)
		b.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano())
		w := a14Request(s, tok, "/v1/responses", fmt.Sprintf(`{"model":"m","input":"hi","store":false,"stream":%t}`, stream))
		return w.Code, w.Body.String(), b.failures.Load()
	}
	for item, bad := range map[string]bool{
		// The audit's two.
		`{"id":"msg1","type":"message","role":"assistant","status":"in_progress"}`: true,
		`{"type":""}`: true,
		// A content part without its type.
		`{"id":"msg1","type":"message","role":"assistant","status":"completed","content":[{"type":""}]}`: true,
		// Still fine: an empty content list, an unknown kind of item.
		`{"id":"msg1","type":"message","role":"assistant","status":"completed","content":[]}`: false,
		`{"id":"r1","type":"vendor_note","summary":"x"}`:                                      false,
	} {
		for _, stream := range []bool{false, true} {
			code, body, failures := responses(item, stream)
			refused := code == 502 || strings.Contains(body, "upstream_invalid_event")
			if refused != bad {
				t.Errorf("stream %v %s: %d %s", stream, item, code, body)
			}
			if bad && failures == 0 {
				t.Errorf("stream %v %s: the malformed answer cleared the backend's failure", stream, item)
			}
		}
	}
	// An unfinished message announced by output_item.added is still fine.
	msg := `{"id":"msg1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok","annotations":[]}]}`
	stream := `data: {"type":"response.output_item.added","sequence_number":0,"output_index":0,"item":{"id":"msg1","type":"message","role":"assistant","status":"in_progress"}}` + "\n\n" +
		`data: {"type":"response.completed","sequence_number":1,"response":{"id":"resp1","object":"response","model":"m","created_at":1,"status":"completed","output":[` + msg + `],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}` + "\n\n"
	s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","store":false,"stream":true}`); strings.Contains(w.Body.String(), "upstream_invalid_event") {
		t.Fatalf("added message: %s", w.Body)
	}
	closeStores(s)
	// Chat: a text part needs its text, a refusal part its refusal.
	for part, code := range map[string]int{
		`{"type":"text"}`:                   502,
		`{"type":"refusal"}`:                502,
		`{"type":"text","text":"ok"}`:       200,
		`{"type":"vendor_part"}`:            200,
		`{"type":"refusal","refusal":"no"}`: 200,
	} {
		s, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "application/json", strings.NewReader(`{"id":"c1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":[`+part+`]},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
		})
		s.scraper = nil
		if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != code {
			t.Errorf("chat part %s: %d, want %d", part, w.Code, code)
		}
		closeStores(s)
	}
}

// M3: an SSE event named for one type carrying another (event: ping with a
// response.completed) is refused; matching, unnamed and "message" events
// are fine.
func TestAudit124EventNameMatchesType(t *testing.T) {
	const done = `data: {"type":"response.completed","sequence_number":0,"response":{"id":"r","object":"response","status":"completed","output":[]}}` + "\n\n"
	for _, c := range []struct {
		name, frame string
		ok          bool
	}{
		{"ping naming a completion", "event: ping\n", false},
		{"matching", "event: response.completed\n", true},
		{"unnamed", "", true},
		{"message", "event: message\n", true},
		{"repeated, last matching", "event: ping\nevent: response.completed\n", true},
		{"repeated, last other", "event: response.completed\nevent: ping\n", false},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://one/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(c.frame+done)), nil
		})
		w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","stream":true,"store":false}`)
		rec := s.usage.Recent(1)[0]
		if got := rec.Error == ""; got != c.ok {
			t.Errorf("%s: recorded error %q (HTTP %d): %s", c.name, rec.Error, w.Code, w.Body)
		}
		if !c.ok && !strings.Contains(w.Body.String(), "error") {
			t.Errorf("%s: no in-band error: %s", c.name, w.Body)
		}
		closeStores(s)
	}
	for ev, want := range map[string]string{
		"data: x\n":                        "",
		"event: a\ndata: x\n":              "a",
		"event: a\nevent: b\ndata: x\n":    "b",
		"event:  spaced\n":                 " spaced",
		"event\ndata: x\n":                 "",
		"events: a\neventual: b\n":         "",
		"event: a\r\nevent:b\r\ndata:\r\n": "b",
	} {
		if got := sse.Event([]byte(ev)); got != want {
			t.Errorf("sse.Event(%q) = %q, want %q", ev, got, want)
		}
	}
}

// M1: a chat or completions chunk under an event: name (error, ping) is
// refused; unnamed, "message", an upstream error object and a named [DONE]
// keep their meaning.
func TestAudit125NamedUntypedEvents(t *testing.T) {
	chunks := map[string]string{
		"/v1/chat/completions": `data: {"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}` + "\n\n",
		"/v1/completions":      `data: {"id":"c","object":"text_completion","choices":[{"index":0,"text":"ok","finish_reason":"stop"}]}` + "\n\n",
	}
	bodies := map[string]string{
		"/v1/chat/completions": `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`,
		"/v1/completions":      `{"model":"m","stream":true,"prompt":"hi"}`,
	}
	const done = "data: [DONE]\n\n"
	for path, chunk := range chunks {
		for _, c := range []struct {
			name, stream string
			ok           bool
			why          string // in the recorded error, when refused
		}{
			{"event: error on an answer", "event: error\n" + chunk + done, false, "named event"},
			{"event: ping on an answer", "event: ping\n" + chunk + done, false, "named event"},
			{"unnamed", chunk + done, true, ""},
			{"message", "event: message\n" + chunk + done, true, ""},
			{"upstream error object", "event: error\n" + `data: {"error":{"message":"boom","type":"server_error"}}` + "\n\n", false, ""},
			{"named [DONE]", chunk + "event: done\n" + done, true, ""},
		} {
			s, tok := a15Server(t, a125Cfg, func(r *http.Request) (*http.Response, error) {
				return a14Response(r, "text/event-stream", strings.NewReader(c.stream)), nil
			})
			w := a14Request(s, tok, path, bodies[path])
			rec := s.usage.Recent(1)[0]
			switch {
			case (rec.Error == "") != c.ok:
				t.Errorf("%s %s: recorded error %q (HTTP %d): %s", path, c.name, rec.Error, w.Code, w.Body)
			case !c.ok && !strings.Contains(w.Body.String(), "error"):
				t.Errorf("%s %s: no in-band error: %s", path, c.name, w.Body)
			case c.name == "upstream error object" && strings.Contains(rec.Error, "named event"):
				t.Errorf("%s: the upstream error was replaced by the name check: %q", path, rec.Error)
			}
			closeStores(s)
		}
	}
}

// STREAM-001: a [DONE] the router adds that couldn't be written is noted on
// the record; the complete answer is still no failure.
func TestA128UndeliveredDoneNoted(t *testing.T) {
	s, token := a14Server(t, "{"+a123Limits+`"models":[{"name":"m","max_output_tokens":16,"backends":[{"url":"http://mock.invalid/v1","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader("data: "+`{"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\n")), nil
	})
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hello"}]}`))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	w := &a128MarkerWriter{ResponseRecorder: httptest.NewRecorder()}
	s.routes().ServeHTTP(w, r)
	rec := s.usage.Recent(1)[0]
	if !w.failed || rec.Error != "" || !strings.Contains(rec.Applied, "[DONE] not delivered") {
		t.Fatalf("failed=%t error=%q applied=%q", w.failed, rec.Error, rec.Applied)
	}
	// Delivered: no note.
	r = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hello"}]}`))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	ok := httptest.NewRecorder()
	s.routes().ServeHTTP(ok, r)
	if rec := s.usage.Recent(1)[0]; !strings.Contains(ok.Body.String(), "[DONE]") || strings.Contains(rec.Applied, "[DONE]") {
		t.Fatalf("delivered: applied=%q body=%s", rec.Applied, ok.Body)
	}
}

type a128MarkerWriter struct {
	*httptest.ResponseRecorder
	failed bool
}

func (w *a128MarkerWriter) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "[DONE]") {
		w.failed = true
		return 0, errors.New("fixture write failure")
	}
	return w.ResponseRecorder.Write(p)
}

func (w *a128MarkerWriter) WriteString(p string) (int, error) { return w.Write([]byte(p)) }

// OBS-008: a shadow whose stream breaks off after its 200 counts as failed.
func TestFix0771ShadowStreamOutcome(t *testing.T) {
	f := &f75Backends{}
	s, tok := a14Server(t, f75Config("", `{"model":"m2","percent":100}`, ""), func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "next.invalid" {
			return a14Response(r, "text/event-stream", strings.NewReader("data: "+`{"choices":[{"index":0,"delta":{"content":"part"}}]}`+"\n\n")), nil
		}
		return f.rt(r)
	})
	if w := a14Request(s, tok, "/v1/chat/completions", f77Chat("fixture", true)); w.Code != 200 {
		t.Fatal(w.Code)
	}
	rs := f75WaitRecords(t, s, func(rs []Record) bool { return len(shadowRecs(rs)) == 1 })
	until := time.Now().Add(2 * time.Second)
	for s.shadowInflight.Load() != 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	snap := s.variants.snapshot()
	if sh := shadowRecs(rs)[0]; sh.Fail == "" || snap[[2]string{"m", "shadow_ok"}] != 0 || snap[[2]string{"m", "shadow_failed"}] != 1 {
		t.Fatalf("broken shadow stream: fail=%q counters %v", sh.Fail, snap)
	}
}
