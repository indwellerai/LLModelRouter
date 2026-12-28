package main

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

// strict_token_count: a key with token quotas is admitted only on a prompt
// its tokenizer counted; the count decides the hold. A prompt that can't be
// counted is a 400, a tokenizer that fails a 503, nothing sent either way.
// Keys without quotas, and models without the setting, are estimated as
// before.
func TestStrictTokenCount(t *testing.T) {
	var counts, sends atomic.Int32
	var tokenizerDown atomic.Bool
	s, tok := a15Server(t, `{`+a123Limits+`"models":[
		{"name":"strict","strict_token_count":true,"max_output_tokens":10,"backends":[{"url":"http://gpu/v1","metrics":"off","tokenizer":"vllm","max_concurrent":4}]},
		{"name":"loose","max_output_tokens":10,"backends":[{"url":"http://gpu2/v1","metrics":"off","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/tokenize" {
			counts.Add(1)
			if tokenizerDown.Load() {
				return &http.Response{StatusCode: 500, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
			}
			return a14Response(r, "application/json", strings.NewReader(`{"count":5}`)), nil
		}
		sends.Add(1)
		return a15OK(r)
	})
	s.scraper = nil
	quota, _, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 1000})
	if err != nil {
		t.Fatal(err)
	}
	chat := func(token, model, content string) (int, string) {
		w := a14Request(s, token, "/v1/chat/completions", `{"model":"`+model+`","messages":[{"role":"user","content":`+content+`}]}`)
		return w.Code, w.Body.String()
	}

	if code, body := chat(quota, "strict", `"hi"`); code != 200 || counts.Load() != 1 || sends.Load() != 1 {
		t.Fatalf("counted prompt: %d, %d counts, %d sends: %s", code, counts.Load(), sends.Load(), body)
	}
	// Media can't be counted: 400, nothing sent.
	counts.Store(0)
	sends.Store(0)
	if code, body := chat(quota, "strict", `[{"type":"text","text":"what"},{"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}}]`); code != 400 || !strings.Contains(body, "exact_count_unavailable") || sends.Load() != 0 {
		t.Fatalf("media: %d, %d sends: %s", code, sends.Load(), body)
	}
	// A failing tokenizer: 503, nothing sent.
	tokenizerDown.Store(true)
	if code, body := chat(quota, "strict", `"hello again"`); code != 503 || !strings.Contains(body, "token_count_unavailable") || sends.Load() != 0 {
		t.Fatalf("tokenizer down: %d, %d sends: %s", code, sends.Load(), body)
	}
	// A key without quotas isn't held to it, and neither is another model.
	if code, body := chat(tok, "strict", `"hello again"`); code != 200 {
		t.Fatalf("no quota: %d %s", code, body)
	}
	if code, body := chat(quota, "loose", `"hello again"`); code != 200 {
		t.Fatalf("loose model: %d %s", code, body)
	}
	// Endpoints a tokenizer doesn't count: refused for quota keys.
	if w := a14Request(s, quota, "/v1/responses", `{"model":"strict","store":false,"input":"hi"}`); w.Code != 400 || !strings.Contains(w.Body.String(), "exact_count_unavailable") {
		t.Fatalf("responses: %d %s", w.Code, w.Body)
	}
}

func TestStrictTokenCountNeedsTokenizer(t *testing.T) {
	_, err := parseConfig([]byte(`{"models":[{"name":"m","strict_token_count":true,"backends":[{"url":"http://a/v1","tokenizer":"vllm"},{"url":"http://b/v1"}]}]}`))
	if err == nil || !strings.Contains(err.Error(), "backend 2 has none") {
		t.Fatalf("%v", err)
	}
}
