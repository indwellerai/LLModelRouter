package main

import (
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const dispatchLimits = `"require_limits":true,"media_urls":"none","max_generation_seconds":30,"max_request_seconds":60,`

// H8: a stream whose only choice ends "abort" or "error" is a failed probe:
// the backend stays cooling. Output before the failure, or a clean finish,
// is progress and ends the cooldown.
func TestFailedFinishIsNoProbeProgress(t *testing.T) {
	for _, c := range []struct {
		name, stream string
		recovers     bool
	}{
		{"abort", `data: {"choices":[{"index":0,"delta":{},"finish_reason":"abort"}]}` + "\n\ndata: [DONE]\n\n", false},
		{"error", `data: {"choices":[{"index":0,"delta":{},"finish_reason":"error"}]}` + "\n\ndata: [DONE]\n\n", false},
		{"output, then error", `data: {"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}` + "\n\n" +
			`data: {"choices":[{"index":0,"delta":{},"finish_reason":"error"}]}` + "\n\ndata: [DONE]\n\n", true},
		{"stop", `data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, tok := a14Server(t, "{"+dispatchLimits+`"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
				return a14Response(r, "text/event-stream", strings.NewReader(c.stream)), nil
			})
			b := s.router.Load().exact["m"].Backends[0]
			b.markFailed("worker unavailable", time.Minute)
			w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`)
			cooling := b.coolingAt(time.Now().UnixNano())
			if w.Code != 200 || cooling == c.recovers {
				t.Fatalf("HTTP %d, still cooling %v, want recovered %v: %s", w.Code, cooling, c.recovers, w.Body)
			}
			if rec := s.usage.Recent(1)[0]; !c.recovers && rec.Fail != failUpstream {
				t.Fatalf("recorded fail %q", rec.Fail)
			}
		})
	}
}

// M7: a 429 noted while a request took its slot (after the slot's busy
// check) is honored at the last check before sending: nothing is sent
// there, and the busy window stays.
func TestBusyAfterSlotHonored(t *testing.T) {
	var calls atomic.Int32
	s, tok := a14Server(t, "{"+dispatchLimits+`"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)), nil
	})
	b := s.router.Load().exact["m"].Backends[0]
	afterLimitRead = func() { b.noteBusy("300", 10*time.Minute) }
	defer func() { afterLimitRead = nil }()
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 503 || !strings.Contains(w.Body.String(), "backends_busy") || calls.Load() != 0 || !b.busyAt(time.Now().UnixNano()) {
		t.Fatalf("HTTP %d, %d calls, busy %v: %s", w.Code, calls.Load(), b.busyAt(time.Now().UnixNano()), w.Body)
	}
}

// M7: with a second deployment, the request goes there; the first's busy
// window isn't cleared by that success.
func TestBusyAfterSlotGoesElsewhere(t *testing.T) {
	var hosts []string
	s, tok := a14Server(t, "{"+dispatchLimits+`"models":[{"name":"m","backends":[{"url":"http://a/v1","max_concurrent":4},{"url":"http://b/v1","max_concurrent":4,"priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		hosts = append(hosts, r.URL.Host)
		io.Copy(io.Discard, r.Body)
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)), nil
	})
	a := s.router.Load().exact["m"].Backends[0]
	once := false
	afterLimitRead = func() {
		if !once {
			once = true
			a.noteBusy("300", 10*time.Minute)
		}
	}
	defer func() { afterLimitRead = nil }()
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if w.Code != 200 || len(hosts) != 1 || hosts[0] != "b" || !a.busyAt(time.Now().UnixNano()) {
		t.Fatalf("HTTP %d, sent to %v, a busy %v: %s", w.Code, hosts, a.busyAt(time.Now().UnixNano()), w.Body)
	}
}

// M8: a model whose ceiling is below the request's min_tokens is passed
// over for an authorized fallback that can serve it; with no candidate
// left, the request is refused as before, nothing sent.
func TestCandidateSpecificRefusalFallsBack(t *testing.T) {
	var hosts []string
	s, tok := a14Server(t, "{"+dispatchLimits+`"models":[{"name":"small","max_output_tokens":8,"fallbacks":["large"],"backends":[{"url":"http://small/v1","max_concurrent":4}]},{"name":"large","max_output_tokens":64,"backends":[{"url":"http://large/v1","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
		hosts = append(hosts, r.URL.Host)
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)), nil
	})
	ask := func(min int) (int, string) {
		w := a14Request(s, tok, "/v1/chat/completions", `{"model":"small","messages":[{"role":"user","content":"hi"}],"min_tokens":`+strconv.Itoa(min)+`}`)
		return w.Code, w.Body.String()
	}
	if code, body := ask(12); code != 200 || len(hosts) != 1 || hosts[0] != "large" {
		t.Fatalf("min_tokens 12: %d, sent to %v: %s", code, hosts, body)
	}
	if rec := s.usage.Recent(1)[0]; rec.ServedBy != "large" {
		t.Fatalf("served_by %q", rec.ServedBy)
	}
	hosts = nil
	if code, body := ask(100); code != 400 || !strings.Contains(body, "min_tokens") || len(hosts) != 0 {
		t.Fatalf("min_tokens 100: %d, sent to %v: %s", code, hosts, body)
	}
}
