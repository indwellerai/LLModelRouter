package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type hookRecorder struct {
	mu     sync.Mutex
	bodies []string
	heads  []http.Header
}

func (h *hookRecorder) handler(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	h.mu.Lock()
	h.bodies = append(h.bodies, string(b))
	h.heads = append(h.heads, r.Header.Clone())
	h.mu.Unlock()
}

func (h *hookRecorder) wait(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		h.mu.Lock()
		got := append([]string(nil), h.bodies...)
		h.mu.Unlock()
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d alerts, got %d: %v", n, len(got), got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// flakyEngine serves vLLM metrics, or drops the connection while down.
func flakyEngine(t *testing.T) (*httptest.Server, *atomic.Bool) {
	var down atomic.Bool
	mb := newMockBackend([]string{"m"}, 0, "vllm").handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			if hj, ok := w.(http.Hijacker); ok {
				c, _, _ := hj.Hijack()
				c.Close()
				return
			}
		}
		mb.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, &down
}

func TestBackendDownAndUpAlerts(t *testing.T) {
	old := downAlertAfter
	downAlertAfter = 0
	t.Cleanup(func() { downAlertAfter = old })
	hook := &hookRecorder{}
	hs := httptest.NewServer(http.HandlerFunc(hook.handler))
	t.Cleanup(hs.Close)
	eng, down := flakyEngine(t)
	e := newTestEnv(t, oneBackend("m", eng.URL, "m"))
	cfg := `{"admin_key":"` + adminKey + `","alerts":{"url":"` + hs.URL + `/hook"},"models":[{"name":"m","backends":[{"url":"` + eng.URL + `/v1","model":"m"}]}]}`
	writeConfig(t, e, cfg)

	e.s.scraper.tick(true) // healthy: no alert
	down.Store(true)
	e.s.scraper.tick(true)
	e.s.scraper.tick(true) // still down: no second alert
	got := hook.wait(t, 1)
	var ev map[string]any
	json.Unmarshal([]byte(got[0]), &ev)
	if ev["event"] != "backend_down" || !strings.Contains(ev["title"].(string), "Backend down") {
		t.Fatalf("down alert: %s", got[0])
	}
	down.Store(false)
	e.s.scraper.tick(true)
	e.s.scraper.tick(true) // recovery is confirmed by a second good check
	got = hook.wait(t, 2)
	json.Unmarshal([]byte(got[1]), &ev)
	if ev["event"] != "backend_up" || len(got) != 2 {
		t.Fatalf("up alert: %v", got)
	}
}

func TestQuotaAlertOncePerDay(t *testing.T) {
	hook := &hookRecorder{}
	hs := httptest.NewServer(http.HandlerFunc(hook.handler))
	t.Cleanup(hs.Close)
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","alerts":{"format":"slack","url":"`+hs.URL+`","events":["quota_reached"]},"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1"}]}]}`)
	tok, k, _ := e.s.keys.AddWith(Key{Name: "bot", DailyTokens: 3}) // fits one capped request
	e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","max_tokens":1,"messages":[{"role":"user","content":"a b"}]}`)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if d, _ := e.s.usage.KeyTokens(k.ID, time.Now()); d > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	for range 3 {
		if resp, _ := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","max_tokens":1,"messages":[]}`); resp.StatusCode != 429 {
			t.Fatalf("expected quota 429, got %d", resp.StatusCode)
		}
	}
	got := hook.wait(t, 1)
	time.Sleep(100 * time.Millisecond)
	hook.mu.Lock()
	n := len(hook.bodies)
	hook.mu.Unlock()
	if n != 1 || !strings.Contains(got[0], `"text":"*Key quota reached: bot*`) {
		t.Fatalf("slack quota alert should be sent exactly once: %d %v", n, got)
	}
}

func TestAlertFormatsAndSecrets(t *testing.T) {
	hook := &hookRecorder{}
	hs := httptest.NewServer(http.HandlerFunc(hook.handler))
	t.Cleanup(hs.Close)
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","alerts":{"format":"ntfy","url":"`+hs.URL+`/mytopic-secret"},"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1"}]}]}`)
	_, body := e.do(t, "POST", "/admin/alerts/test", adminKey, "")
	if !strings.Contains(body, `"ok":true`) {
		t.Fatalf("test alert: %s", body)
	}
	hook.wait(t, 1)
	hook.mu.Lock()
	h := hook.heads[0]
	hook.mu.Unlock()
	if h.Get("Title") != "LLModelRouter test alert" || !strings.HasPrefix(h.Get("Content-Type"), "text/plain") {
		t.Fatalf("ntfy headers: %v", h)
	}
	_, cfg := e.do(t, "GET", "/admin/config", adminKey, "")
	if strings.Contains(cfg, "mytopic-secret") || !strings.Contains(cfg, `"url":"__saved__"`) {
		t.Fatalf("alert URL should be masked: %s", cfg)
	}
	// Saving other settings with the masked URL keeps the real one.
	if resp, b := e.do(t, "PUT", "/admin/config", adminKey, `{"alerts":{"format":"ntfy","url":"__saved__","events":["backend_down"]}}`); resp.StatusCode != 200 {
		t.Fatalf("put alerts: %d %s", resp.StatusCode, b)
	}
	if got := e.s.cfg.Load().Alerts; got == nil || !strings.HasSuffix(got.URL, "/mytopic-secret") || len(got.Events) != 1 {
		t.Fatalf("alerts after save: %+v", got)
	}
	for _, bad := range []string{`{"alerts":{"format":"pager"}}`, `{"alerts":{"format":"telegram","telegram_chat":"1"}}`, `{"alerts":{"url":"` + hs.URL + `","events":["nope"]}}`} {
		if resp, _ := e.do(t, "PUT", "/admin/config", adminKey, bad); resp.StatusCode != 400 {
			t.Errorf("accepted invalid alerts %s", bad)
		}
	}
	if resp, _ := e.do(t, "PUT", "/admin/config", adminKey, `{"clear_alerts":true}`); resp.StatusCode != 200 || e.s.cfg.Load().Alerts != nil {
		t.Fatal("clear_alerts should remove alerts")
	}
}

func TestAlertErrorHidesWebhook(t *testing.T) {
	e := newTestEnv(t, nil)
	a := &AlertsConfig{Format: "slack", URL: deadURL(t) + "/services/T0/B0/HOOKSECRET"}
	err := e.s.sendAlert(a, "test", "t", "m")
	if err == nil || strings.Contains(err.Error(), "HOOKSECRET") {
		t.Fatalf("alert error must not include the webhook path: %v", err)
	}
}

// Only so many alerts are sent at once; a burst beyond that is dropped.
func TestAlertGate(t *testing.T) {
	g := newGate(2)
	if !g.tryEnter() || !g.tryEnter() || g.tryEnter() {
		t.Fatal("gate of 2")
	}
	g.leave()
	if !g.tryEnter() {
		t.Fatal("a slot freed")
	}
}

// M5: an alert to a failing webhook is tried a few times, counted, and
// lets the caller try again later; a full queue drops without recording.
func TestA16AlertDelivery(t *testing.T) {
	oldB, oldH := alertBackoff, alertRetryHold
	alertBackoff, alertRetryHold = time.Millisecond, time.Hour
	defer func() { alertBackoff, alertRetryHold = oldB, oldH }()
	var calls atomic.Int32
	s, _ := a15Server(t, `{"alerts":{"format":"json","url":"http://hook/x"},"models":[]}`, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("webhook down")
	})
	failed := make(chan struct{})
	if !s.alert("backend_down", "t", "m", "", 0, func() { close(failed) }) {
		t.Fatal("not queued")
	}
	select {
	case <-failed:
	case <-time.After(5 * time.Second):
		t.Fatal("onFail never ran")
	}
	if calls.Load() != alertTries {
		t.Fatalf("%d tries, want %d", calls.Load(), alertTries)
	}
	s.alerts.mu.Lock()
	f := s.alerts.counts["backend_down"][alertFailed]
	s.alerts.mu.Unlock()
	if f != 1 {
		t.Fatalf("failed count %d", f)
	}
	// Deduped alerts that failed may be sent again (after the hold), and a
	// full queue reports false.
	s2, _ := a15Server(t, `{"alerts":{"format":"json","url":"http://hook/x"},"models":[]}`, nil)
	s2.alerts.start.Do(func() { s2.alerts.queue = make(chan alertJob) }) // no workers, no room
	if s2.alert("quota_reached", "t", "m", "k", time.Hour) {
		t.Fatal("a full queue reported the alert as queued")
	}
	s2.alerts.mu.Lock()
	_, recorded := s2.alerts.sent["k"]
	s2.alerts.mu.Unlock()
	if recorded {
		t.Fatal("a dropped alert was recorded as sent")
	}
}

// L3: a deprecated withheld_text shows as an Advisor notice (info: no alert).
func TestAudit126WithheldTextNotice(t *testing.T) {
	find := func(in adviceInput) *Insight {
		for _, ins := range opsRules(in) {
			if ins.Rule == "deprecated_setting" {
				return &ins
			}
		}
		return nil
	}
	if ins := find(adviceInput{withheldText: "trim"}); ins == nil || ins.Severity != "info" || !strings.Contains(ins.Title, "withheld_text") {
		t.Fatalf("withheld_text set: %+v", ins)
	}
	if ins := find(adviceInput{}); ins != nil {
		t.Fatalf("withheld_text unset: %+v", ins)
	}
}
