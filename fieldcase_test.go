package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

// Request fields a case-insensitive decoder (Go's encoding/json) would read
// as another field than the router does are refused, "N": 8
// was counted as one choice and passed on, "LoRA" kept an engine field the
// router removes, and a link under "Image_URL" skipped the media_urls check.

// fieldCaseServer is a router whose upstream counts the requests it gets.
func fieldCaseServer(t *testing.T, raw string) (*Server, string, *atomic.Int64) {
	t.Helper()
	var sent atomic.Int64
	s, tok := a15Server(t, raw, func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		io.Copy(io.Discard, r.Body)
		return a15OK(r)
	})
	s.scraper = nil
	return s, tok, &sent
}

func TestFoldedFieldNamesRefused(t *testing.T) {
	s, tok, sent := fieldCaseServer(t, `{"media_urls":"none","models":[{"name":"m","max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`)
	const msgs = `"messages":[{"role":"user","content":"hi"}]`
	for _, body := range []string{
		`{"model":"m",` + msgs + `,"N":8}`,
		`{"model":"m",` + msgs + `,"Max_Tokens":100000}`,
		`{"model":"m",` + msgs + `,"Model":"other"}`,
		`{"model":"m",` + msgs + `,"LoRA":{"name":"x"}}`,
		`{"model":"m",` + msgs + `,"Kv_transfer_params":{}}`, // the Kelvin sign folds to k
		`{"model":"m",` + msgs + `,"ſtream":true}`,           // the long s folds to s
		`{"model":"m","Messages":[{"role":"user","content":"hi"}]}`,
	} {
		before := sent.Load()
		w := a14Request(s, tok, "/v1/chat/completions", body)
		if w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_field_name") || sent.Load() != before {
			t.Errorf("%s: %d %s (sent %d)", body, w.Code, w.Body.String(), sent.Load()-before)
		}
	}
	// Lowercase fields pass, and so do names nested where the client
	// chooses them: metadata, a tool's JSON Schema.
	for _, body := range []string{
		`{"model":"m",` + msgs + `,"n":1,"max_tokens":10}`,
		`{"model":"m",` + msgs + `,"metadata":{"userId":"u1"}}`,
		`{"model":"m",` + msgs + `,"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"CityName":{"type":"string"}}}}}]}`,
	} {
		if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code != 200 {
			t.Errorf("%s: %d %s", body, w.Code, w.Body.String())
		}
	}
}

// A media link is checked under any spelling of its key that a
// case-insensitive decoder reads as image_url or url.
func TestFoldedMediaKeysChecked(t *testing.T) {
	s, tok, sent := fieldCaseServer(t, `{"media_urls":"public","models":[{"name":"m","max_output_tokens":100,"backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`)
	part := func(p string) string {
		return `{"model":"m","messages":[{"role":"user","content":[` + p + `]}]}`
	}
	for _, p := range []string{
		`{"type":"image_url","Image_URL":{"url":"http://169.254.169.254/x"}}`,
		`{"type":"image_url","image_url":{"URL":"http://10.0.0.1/x"}}`,
		`{"type":"image_url","IMAGE_URL":"http://127.0.0.1/x"}`,
		`{"type":"input_audio","Input_Audio":{"Data":"file:///etc/passwd"}}`,
	} {
		before := sent.Load()
		w := a14Request(s, tok, "/v1/chat/completions", part(p))
		if w.Code != 400 || !strings.Contains(w.Body.String(), "media_url_not_allowed") || sent.Load() != before {
			t.Errorf("%s: %d %s", p, w.Code, w.Body.String())
		}
	}
	if w := a14Request(s, tok, "/v1/chat/completions", part(`{"type":"image_url","Image_URL":{"url":"https://example.com/i.png"}}`)); w.Code != 200 {
		t.Errorf("a public link under Image_URL: %d %s", w.Code, w.Body.String())
	}
}

// extra_endpoints may be any API, camelCase included: only a variant of a
// field the router reads there (model, stream, stream_options), or of
// another field in the request, is refused.
func TestFoldedFieldNamesExtraEndpoint(t *testing.T) {
	s, tok, _ := fieldCaseServer(t, `{"extra_endpoints":["/tokenize"],"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`)
	for body, want := range map[string]int{
		`{"model":"m","prompt":"hi","returnTokens":true,"topN":3}`: 200,
		`{"model":"m","prompt":"hi","Model":"other"}`:              400,
		`{"model":"m","prompt":"hi","Stream":true}`:                400,
		`{"model":"m","prompt":"hi","Prompt":"other"}`:             400,
	} {
		if w := a14Request(s, tok, "/v1/tokenize", body); w.Code != want {
			t.Errorf("%s: %d %s, want %d", body, w.Code, w.Body.String(), want)
		}
	}
}

func TestFoldedFieldName(t *testing.T) {
	for _, c := range []struct {
		keys   []string
		strict bool
		want   string
	}{
		{[]string{"model", "n", "max_tokens"}, true, ""},
		{[]string{"model", "N"}, true, "N"},
		{[]string{"model", "Zeta", "Alpha"}, true, "Alpha"}, // the first in order, whatever the map's
		{[]string{"model", "topN"}, false, ""},
		{[]string{"model", "Model"}, false, "Model"},
		{[]string{"prompt", "Prompt"}, false, "Prompt"},
		{[]string{"STREAM_OPTIONS"}, false, "STREAM_OPTIONS"},
	} {
		m := map[string]json.RawMessage{}
		for _, k := range c.keys {
			m[k] = nil
		}
		if got := foldedFieldName(m, c.strict); got != c.want {
			t.Errorf("%v strict=%v: %q, want %q", c.keys, c.strict, got, c.want)
		}
	}
}
