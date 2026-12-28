package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const nestedCaseResponse = `{"id":"resp_test","object":"response","created_at":1,"status":"completed","model":"m","output":[],"usage":{"input_tokens":3,"output_tokens":1,"total_tokens":4}}`

// H1: a case variant inside a stored-state reference is refused before any
// backend is called; the exact spelling still goes through the ownership
// check (403 for another key's conversation, 200 for the key's own).
func TestNestedStateFieldVariantsRefused(t *testing.T) {
	cfg := `{` + a123Limits + `"models":[{"name":"m","max_output_tokens":8,"backends":[{"url":"http://one/v1","max_concurrent":1}]}]}`
	calls := 0
	srv, ownerToken := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
		calls++
		return a14Response(r, "application/json", strings.NewReader(nestedCaseResponse)), nil
	})
	owner := srv.keys.Lookup(ownerToken)
	other, _, err := srv.keys.AddWith(Key{Name: "other"})
	if err != nil {
		t.Fatal(err)
	}
	domain := srv.router.Load().routes[0].Backends[0].stateID()
	srv.owners.add(domain, "conv_victim", owner.ID)
	srv.owners.add(domain, "msg_victim", owner.ID)

	if w := a14Request(srv, other, "/v1/responses", `{"model":"m","store":false,"conversation":{"id":"conv_victim"},"input":"hi"}`); w.Code != 403 || calls != 0 {
		t.Fatalf("canonical: %d, %d calls: %s", w.Code, calls, w.Body)
	}
	for _, body := range []string{
		`{"model":"m","store":false,"conversation":{"ID":"conv_victim"},"input":"hi"}`,
		`{"model":"m","store":false,"conversation":{"id":"conv_mine","Id":"conv_victim"},"input":"hi"}`,
		"{\"model\":\"m\",\"store\":false,\"conversation\":{\"\u212aid\":\"x\",\"\\u0049D\":\"conv_victim\"},\"input\":\"hi\"}",
		`{"model":"m","store":false,"input":[{"ID":"msg_victim"}]}`,
		`{"model":"m","store":false,"input":[{"type":"message","role":"user","content":"hi"},{"Type":"item_reference","id":"msg_victim"}]}`,
	} {
		w := a14Request(srv, other, "/v1/responses", body)
		if w.Code != 400 || !strings.Contains(w.Body.String(), `"invalid_field_name"`) || calls != 0 {
			t.Fatalf("%s: %d, %d calls: %s", body, w.Code, calls, w.Body)
		}
	}
	// The key's own conversation, spelled exactly, still works; so does a
	// message whose content happens to hold an "ID" (not the item's).
	for _, body := range []string{
		`{"model":"m","store":false,"conversation":{"id":"conv_victim"},"input":"hi"}`,
		`{"model":"m","store":false,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"{\"ID\":1}"}]}]}`,
	} {
		if w := a14Request(srv, ownerToken, "/v1/responses", body); w.Code != 200 {
			t.Fatalf("%s: %d %s", body, w.Code, w.Body)
		}
	}
}

// H1: hosted-resource names count under any spelling a case-insensitive
// decoder reads as theirs.
func TestHostedRefFoldedNames(t *testing.T) {
	for _, c := range []struct{ field, raw, want string }{
		{"input", `[{"type":"message","role":"user","content":[{"type":"input_file","File_ID":"file_victim"}]}]`, "file_id file_victim"},
		{"input", `[{"type":"message","role":"user","content":[{"type":"input_file","FILE_\u0069D":"file_victim"}]}]`, "file_id file_victim"},
		{"tools", "[{\"type\":\"file_search\",\"vector_\u017ftore_ids\":[\"vs_1\"]}]", "vector_store_ids"},
		{"tools", `[{"type":"code_interpreter","Container":"cntr_1"}]`, "container cntr_1"},
		{"messages", `[{"role":"assistant","Audio":{"ID":"audio_1"}}]`, "audio audio_1"},
		{"prompt", `{"ID":"pmpt_1"}`, "prompt pmpt_1"},
	} {
		ref, err := hostedRef(map[string]json.RawMessage{c.field: json.RawMessage(c.raw)})
		if err != nil || ref != c.want {
			t.Errorf("%s %s: %q %v, want %q", c.field, c.raw, ref, err, c.want)
		}
	}
	// A custom voice under audio, its key in another case.
	if ref, _ := hostedRef(map[string]json.RawMessage{"audio": json.RawMessage(`{"Voice":{"id":"voice_1"}}`)}); ref != "voice voice_1" {
		t.Errorf("audio.Voice: %q", ref)
	}
	// A tool's own schema is still skipped, whatever case its key is in, and
	// text that merely mentions a file isn't a reference.
	for _, raw := range []string{
		`[{"type":"function","Parameters":{"type":"object","properties":{"x":{"type":"string","examples":[{"file_id":"file_1"}]}}}}]`,
		`[{"type":"function","name":"f","description":"Reads a FILE"}]`,
	} {
		if ref, err := hostedRef(map[string]json.RawMessage{"tools": json.RawMessage(raw)}); ref != "" || err != nil {
			t.Errorf("%s: %q %v", raw, ref, err)
		}
	}
}

func TestContainsFoldASCII(t *testing.T) {
	for _, c := range []struct {
		b, w string
		want bool
	}{{"x VECTOR_STORE y", "vector_store", true}, {"File", "file", true}, {"vector-store", "vector_store", false}, {"fil", "file", false}, {"", "file", false}} {
		if got := containsFoldASCII([]byte(c.b), c.w); got != c.want {
			t.Errorf("%q %q: %v", c.b, c.w, got)
		}
	}
}

// H2: defaults and overrides can't name a field in another case.
func TestConfigParamsFoldedNamesRefused(t *testing.T) {
	for _, p := range []string{`"defaults":{"N":8}`, `"defaults":{"Background":true}`, `"overrides":{"MAX_TOKENS":16}`, "\"defaults\":{\"\u017ftream\":true}", "\"overrides\":{\"top_\u212a\":5}"} {
		_, err := parseConfig([]byte(`{"models":[{"name":"m",` + p + `,"backends":[{"url":"http://one/v1"}]}]}`))
		if err == nil || !strings.Contains(err.Error(), "only in case") {
			t.Errorf("%s: %v", p, err)
		}
	}
	// Nested names are the engine's (chat_template_kwargs), not checked.
	if _, err := parseConfig([]byte(`{"models":[{"name":"m","defaults":{"n":1,"chat_template_kwargs":{"Enable_Thinking":false}},"backends":[{"url":"http://one/v1"}]}]}`)); err != nil {
		t.Fatal(err)
	}
}

// M1: an error event inside a stream reaches a key holder without the
// backend's addresses, with its type, code and framing; the admin
// playground gets it as sent.
func TestStreamErrorAddressesScrubbed(t *testing.T) {
	const msg = "worker gpu at 10.1.2.3:9000 crashed, see http://gpu:8000/logs"
	streams := map[string]string{
		"chat":      `data: {"error":{"message":"` + msg + `","type":"server_error","code":"worker_died"}}` + "\n\n",
		"responses": "event: response.failed\n" + `data: {"type":"response.failed","sequence_number":7,"response":{"id":"resp_1","status":"failed","error":{"code":"server_error","message":"` + msg + `"}}}` + "\n\n",
	}
	cfg := `{` + a123Limits + `"admin_key":"` + adminKey + `","models":[{"name":"m","max_output_tokens":8,"backends":[{"url":"http://one/v1","max_concurrent":4}]}]}`
	for name, stream := range streams {
		srv, tok := a15Server(t, cfg, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
		})
		path, body := "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
		if name == "responses" {
			path, body = "/v1/responses", `{"model":"m","stream":true,"store":false,"input":"hi"}`
		}
		got := a14Request(srv, tok, path, body).Body.String()
		if strings.Contains(got, "10.1.2.3") || strings.Contains(got, "http://gpu") || !strings.Contains(got, "worker gpu at backend crashed, see backend") {
			t.Fatalf("%s, key holder: %s", name, got)
		}
		if name == "responses" && (!strings.Contains(got, "event: response.failed\n") || !strings.Contains(got, `"sequence_number":7`)) {
			t.Fatalf("framing or fields lost: %s", got)
		}
		if name == "chat" && !strings.Contains(got, `"code":"worker_died"`) {
			t.Fatalf("code lost: %s", got)
		}
		if got := a14Request(srv, adminKey, "/admin"+path, body).Body.String(); !strings.Contains(got, "10.1.2.3:9000") {
			t.Fatalf("%s, playground: %s", name, got)
		}
	}
}

// L3: a browser on another origin may send the documented affinity and
// attribution headers.
func TestCORSAllowsFeatureHeaders(t *testing.T) {
	s, _ := a15Server(t, a125Cfg, a15OK)
	r := httptest.NewRequest("OPTIONS", "/v1/chat/completions", nil)
	r.Header.Set("Origin", "https://app.example")
	r.Header.Set("Access-Control-Request-Headers", "x-session-id, x-user")
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	allowed := strings.ToLower(w.Header().Get("Access-Control-Allow-Headers"))
	for _, h := range []string{"x-session-id", "x-user"} {
		if !strings.Contains(allowed, h) {
			t.Errorf("%s not allowed: %q", h, allowed)
		}
	}
}
