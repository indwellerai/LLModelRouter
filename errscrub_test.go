package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

// A backend's error text reaches API key holders without its addresses
// (URLs, IP addresses, configured backend hosts read "backend"). Before, internal hostnames and addresses in it reached every key.

func TestScrubErrorBody(t *testing.T) {
	hosts := []string{"gpu-7.internal", "gpu"}
	for _, c := range []struct{ in, want string }{
		// The API's shape: the message is scrubbed, every other field kept.
		{`{"error":{"message":"worker on gpu-7.internal (10.1.2.3:9000) crashed, see http://gpu:8000/logs","type":"server_error","code":"worker_died","param":null}}`,
			`{"error":{"code":"worker_died","message":"worker on backend (backend) crashed, see backend","param":null,"type":"server_error"}}`},
		// vLLM's and FastAPI's shapes, and an "error" string.
		{`{"object":"error","message":"upstream 10.0.0.5 refused","type":"InternalServerError","code":500}`,
			`{"code":500,"message":"upstream backend refused","object":"error","type":"InternalServerError"}`},
		{`{"detail":"cannot reach [fd00::7]:8000"}`, `{"detail":"cannot reach backend"}`},
		{`{"error":"proxy gpu failed"}`, `{"error":"proxy backend failed"}`},
		// An escaped address is read as the client's JSON parser reads it.
		{`{"error":{"message":"see http://gpu:8000/x"}}`, `{"error":{"message":"see backend"}}`},
	} {
		if got := string(scrubErrorBody([]byte(c.in), hosts)); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.in, got, c.want)
		}
	}
	// Nothing to replace, or not a JSON object: the body as sent, byte for
	// byte (key order and spacing kept).
	for _, in := range []string{
		`{"error": {"type": "invalid_request_error", "message": "This model's maximum context length is 8192 tokens."}}`,
		`{"error":{"message":"the GPU is busy"}}`, // a host named "gpu" is a whole word only: "GPU" isn't it
		`<html>502</html>`, `[1,2]`, `null`,
	} {
		if got := string(scrubErrorBody([]byte(in), hosts)); got != in {
			t.Errorf("%s changed: %s", in, got)
		}
	}
}

// A host name is replaced only where it stands as a whole name.
func TestScrubAddrsWholeNames(t *testing.T) {
	if got := scrubAddrs("allmost done on llm, llm-2 is idle", []string{"llm"}); got != "allmost done on backend, llm-2 is idle" {
		t.Fatalf("got %q", got)
	}
}

// Through the router: a key holder gets the scrubbed error with the
// backend's status, type and code; the admin playground gets it as sent.
func TestErrorAddressesScrubbedForKeys(t *testing.T) {
	const msg = `{"error":{"message":"worker gpu at 10.1.2.3:9000 crashed, see http://gpu:8000/logs","type":"server_error","code":"worker_died"}}`
	s, tok := a14Server(t, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			io.Copy(io.Discard, r.Body)
			resp := a14Response(r, "application/json", strings.NewReader(msg))
			resp.StatusCode = 400 // a 400 isn't retried: one attempt, its body relayed
			return resp, nil
		})
	s.scraper = nil
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	w := a14Request(s, tok, "/v1/chat/completions", body)
	got := w.Body.String()
	if w.Code != 400 || strings.Contains(got, "10.1.2.3") || strings.Contains(got, "gpu") ||
		!strings.Contains(got, `"message":"worker backend at backend crashed, see backend"`) ||
		!strings.Contains(got, `"code":"worker_died"`) || !strings.Contains(got, `"type":"server_error"`) {
		t.Fatalf("key holder: %d %s", w.Code, got)
	}
	if w := a14Request(s, adminKey, "/admin/v1/chat/completions", body); w.Code != 400 || strings.TrimSpace(w.Body.String()) != msg {
		t.Fatalf("playground: %d %s", w.Code, w.Body.String())
	}
}
