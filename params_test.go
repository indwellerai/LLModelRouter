package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// captureUpstream records the JSON body of each request and answers like the mock.
func captureUpstream(t *testing.T) (*httptest.Server, func() map[string]any) {
	t.Helper()
	var mu sync.Mutex
	var last []byte
	mock := newMockHandler([]string{"up"}, 0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		last = body
		mu.Unlock()
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, func() map[string]any {
		mu.Lock()
		defer mu.Unlock()
		var m map[string]any
		json.Unmarshal(last, &m)
		return m
	}
}

func raw(s string) json.RawMessage { return json.RawMessage(s) }

func TestApplyParamsRules(t *testing.T) {
	req := map[string]json.RawMessage{
		"model":                raw(`"m"`),
		"temperature":          raw(`0.2`),
		"chat_template_kwargs": raw(`{"custom":1,"enable_thinking":true}`),
		"top_p":                raw(`0.9`),
		"seed":                 raw(`null`),
	}
	applied := applyParams(req, "/chat/completions",
		map[string]json.RawMessage{
			"temperature":          raw(`0.7`),                             // client sent 0.2 -> kept
			"max_tokens":           raw(`4096`),                            // absent -> added
			"chat_template_kwargs": raw(`{"enable_thinking":false,"x":2}`), // merged, client's enable_thinking wins
			"seed":                 raw(`42`),                              // client sent null -> default fills it
		},
		map[string]json.RawMessage{
			"top_p":    raw(`null`), // removed
			"presence": raw(`0.5`),  // forced
		})
	get := func(k string) string { return string(req[k]) }
	if get("temperature") != `0.2` || get("max_tokens") != `4096` || get("seed") != `42` || get("presence") != `0.5` {
		t.Fatalf("scalars: %v", req)
	}
	if _, ok := req["top_p"]; ok {
		t.Fatal("null override should remove the field")
	}
	var ctk map[string]any
	json.Unmarshal(req["chat_template_kwargs"], &ctk)
	if ctk["enable_thinking"] != true || ctk["x"] != float64(2) || ctk["custom"] != float64(1) {
		t.Fatalf("deep merge (client wins): %v", ctk)
	}
	for _, want := range []string{"default max_tokens", "default chat_template_kwargs", "default seed", "removed top_p", "override presence"} {
		if !strings.Contains(applied, want) {
			t.Errorf("applied %q missing %q", applied, want)
		}
	}
	if strings.Contains(applied, "default temperature") {
		t.Error("a default the client overrode must not be reported")
	}

	// A default object that adds nothing new is not reported, even if key order differs.
	req2 := map[string]json.RawMessage{"chat_template_kwargs": raw(`{"b":1, "a":2}`)}
	if got := applyParams(req2, "/chat/completions", map[string]json.RawMessage{"chat_template_kwargs": raw(`{"a":3}`)}, nil); got != "" {
		t.Fatalf("no-op default reported as %q", got)
	}

	// Overrides win inside objects too.
	req3 := map[string]json.RawMessage{"chat_template_kwargs": raw(`{"enable_thinking":true,"k":1}`)}
	applyParams(req3, "/chat/completions", nil, map[string]json.RawMessage{"chat_template_kwargs": raw(`{"enable_thinking":false}`)})
	json.Unmarshal(req3["chat_template_kwargs"], &ctk)
	if ctk["enable_thinking"] != false || ctk["k"] != float64(1) {
		t.Fatalf("override merge: %v", ctk)
	}
}

func TestParamsThroughProxy(t *testing.T) {
	up, last := captureUpstream(t)
	e := newTestEnv(t, []ModelConfig{{
		Name:      "qwen",
		Backends:  []BackendConfig{{URL: up.URL + "/v1", Model: "up"}},
		Defaults:  map[string]json.RawMessage{"max_tokens": raw(`4096`), "chat_template_kwargs": raw(`{"enable_thinking":false}`)},
		Overrides: map[string]json.RawMessage{"temperature": raw(`0.6`)},
	}})
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"qwen","temperature":1.5,"messages":[{"role":"user","content":"hi"}]}`)
	got := last()
	ctk, _ := got["chat_template_kwargs"].(map[string]any)
	if got["max_tokens"] != float64(4096) || got["temperature"] != 0.6 || ctk["enable_thinking"] != false {
		t.Fatalf("upstream body: %v", got)
	}
	e.waitUsage(t, "alice", 1)
	if r := e.s.usage.Recent(1)[0]; !strings.Contains(r.Applied, "default max_tokens") || !strings.Contains(r.Applied, "override temperature") {
		t.Fatalf("applied not recorded: %q", r.Applied)
	}

	// Client explicitly enabling thinking keeps it; streaming still gets usage injected.
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"qwen","stream":true,"chat_template_kwargs":{"enable_thinking":true},"messages":[{"role":"user","content":"hi"}]}`)
	got = last()
	ctk, _ = got["chat_template_kwargs"].(map[string]any)
	so, _ := got["stream_options"].(map[string]any)
	if ctk["enable_thinking"] != true || so["include_usage"] != true {
		t.Fatalf("client choice / stream usage: %v", got)
	}

	// Embeddings on the same model are untouched.
	e.do(t, "POST", "/v1/embeddings", e.token, `{"model":"qwen","input":"x"}`)
	got = last()
	if _, ok := got["max_tokens"]; ok {
		t.Fatalf("params must not apply to embeddings: %v", got)
	}
}

func TestParamsValidation(t *testing.T) {
	bad := []string{
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"defaults":{"model":"other"}}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"overrides":{"stream":false}}]}`,
		`{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"overrides":{"stream_options":{}}}]}`,
	}
	for _, b := range bad {
		if _, err := parseConfig([]byte(b)); err == nil {
			t.Errorf("accepted reserved param: %s", b)
		}
	}
	ok := `{"models":[{"name":"a","backends":[{"url":"http://x/v1"}],"defaults":{"max_tokens":1},"overrides":{"top_p":null}}]}`
	if _, err := parseConfig([]byte(ok)); err != nil {
		t.Fatal(err)
	}
}

func TestParamsSurviveUIRoundTrip(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	body := `{"models":[{"name":"m","backends":[{"url":"` + up.URL + `/v1"}],"defaults":{"chat_template_kwargs":{"enable_thinking":false}},"overrides":{"top_p":null}}]}`
	if resp, b := e.do(t, "PUT", "/admin/config", adminKey, body); resp.StatusCode != 200 {
		t.Fatalf("put: %d %s", resp.StatusCode, b)
	}
	_, b := e.do(t, "GET", "/admin/config", adminKey, "")
	if !strings.Contains(b, `"enable_thinking":false`) || !strings.Contains(b, `"top_p":null`) {
		t.Fatalf("params lost in round trip: %s", b)
	}
	if r := e.s.router.Load().exact["m"]; r == nil || len(r.Defaults) != 1 || len(r.Overrides) != 1 {
		t.Fatal("params not live after save")
	}
}
