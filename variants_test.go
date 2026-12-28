package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestF75VariantValidation(t *testing.T) {
	base := func(m string) string {
		return `{"models":[` + m + `,{"name":"m2","backends":[{"url":"http://b/v1"}]},{"name":"m3","canary":{"model":"m2","percent":5},"backends":[{"url":"http://c/v1"}]},{"name":"p*","backends":[{"url":"http://d/v1"}]}]}`
	}
	ok := `{"name":"m","canary":{"model":"m2","percent":10,"keys":["alice"]},"shadow":{"model":"m2","percent":100},"backends":[{"url":"http://a/v1"}]}`
	if _, err := parseConfig([]byte(base(ok))); err != nil {
		t.Fatalf("valid: %v", err)
	}
	for name, m := range map[string]string{
		"itself":         `{"name":"m","canary":{"model":"m","percent":10},"backends":[{"url":"http://a/v1"}]}`,
		"unknown":        `{"name":"m","shadow":{"model":"nope","percent":10},"backends":[{"url":"http://a/v1"}]}`,
		"chain":          `{"name":"m","canary":{"model":"m3","percent":10},"backends":[{"url":"http://a/v1"}]}`,
		"zero percent":   `{"name":"m","canary":{"model":"m2","percent":0},"backends":[{"url":"http://a/v1"}]}`,
		"over 100":       `{"name":"m","shadow":{"model":"m2","percent":100.5},"backends":[{"url":"http://a/v1"}]}`,
		"prefix target":  `{"name":"m","canary":{"model":"p*","percent":10},"backends":[{"url":"http://a/v1"}]}`,
		"empty key name": `{"name":"m","canary":{"model":"m2","percent":10,"keys":[" "]},"backends":[{"url":"http://a/v1"}]}`,
		"no model":       `{"name":"m","canary":{"percent":10},"backends":[{"url":"http://a/v1"}]}`,
	} {
		if _, err := parseConfig([]byte(base(m))); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"q*","canary":{"model":"m2","percent":10},"backends":[{"url":"http://a/v1"}]},{"name":"m2","backends":[{"url":"http://b/v1"}]}]}`)); err == nil {
		t.Error("a prefix route with a canary: accepted")
	}
	if _, err := parseConfig([]byte(`{"shadow_max_inflight":65,"models":[{"name":"m","backends":[{"url":"http://a/v1"}]}]}`)); err == nil {
		t.Error("shadow_max_inflight 65: accepted")
	}
}

// The canary takes about its share of sessions, the same session always
// the same side, only the keys listed; it serves under the requested name
// with its own parameters, a key needn't be allowed it, and when it fails
// the model itself answers.
func TestF75Canary(t *testing.T) {
	f := &f75Backends{}
	s, _ := a14Server(t, f75Config(`{"model":"m2","percent":30}`, "", ""), f.rt)
	tok, _, err := s.keys.AddWith(Key{Name: "only-m", Models: []string{"m"}})
	if err != nil {
		t.Fatal(err)
	}
	const n = 1000
	for i := range n {
		if w := a14Request(s, tok, "/v1/chat/completions", f75Chat(fmt.Sprintf("session-%d", i))); w.Code != 200 {
			t.Fatalf("request %d: %d %s", i, w.Code, w.Body)
		}
	}
	got := f.count("next.invalid")
	if got < n*24/100 || got > n*36/100 || got+f.count("primary.invalid") != n {
		t.Fatalf("canary took %d of %d (want about 30%%), primary %d", got, n, f.count("primary.invalid"))
	}
	if mt, _ := f.last("next.invalid")["max_tokens"].(float64); mt != 7 {
		t.Fatalf("the canary's own cap wasn't applied: %v", f.last("next.invalid"))
	}
	// Sticky: one session, the same side every time.
	for _, sess := range []string{"session-1", "session-2", "session-3", "session-4", "session-5"} {
		before := f.count("next.invalid")
		for range 5 {
			a14Request(s, tok, "/v1/chat/completions", f75Chat(sess))
		}
		if d := f.count("next.invalid") - before; d != 0 && d != 5 {
			t.Fatalf("%s went to the canary %d of 5 times", sess, d)
		}
	}
	// Records, header, served_by; a canary that fails falls back to m.
	var canarySess string
	for i := range 200 {
		sess := fmt.Sprintf("probe-%d", i)
		before := f.count("next.invalid")
		w := a14Request(s, tok, "/v1/chat/completions", f75Chat(sess))
		if f.count("next.invalid") > before {
			canarySess = sess
			r := s.usage.Recent(1)[0]
			if w.Header().Get("X-LLModelRouter-Variant") != "canary" || r.Variant != "canary" || r.ServedBy != "m2" || r.Model != "m" {
				t.Fatalf("canary answer: header %q, record %+v", w.Header().Get("X-LLModelRouter-Variant"), r)
			}
			break
		}
	}
	if canarySess == "" {
		t.Fatal("no session went to the canary")
	}
	f.nextFail.Store(true)
	w := a14Request(s, tok, "/v1/chat/completions", f75Chat(canarySess))
	if r := s.usage.Recent(1)[0]; w.Code != 200 || r.Variant != "canary" || r.ServedBy != "" {
		t.Fatalf("failing canary: %d %s, record %+v", w.Code, w.Body, r)
	}
	f.nextFail.Store(false)
	// Other endpoints and the Playground aren't canaried.
	before := f.count("next.invalid")
	for i := range 50 {
		a14Request(s, tok, "/v1/embeddings", fmt.Sprintf(`{"model":"m","input":"x","user":"e-%d"}`, i))
		f74Do(s, "POST", "/admin/v1/chat/completions", adminKey, f75Chat(fmt.Sprintf("pg-%d", i)), "")
	}
	if f.count("next.invalid") != before {
		t.Fatal("embeddings or the Playground went to the canary")
	}
	if !strings.Contains(promText(t, s), `llmodelrouter_variant_total{model="m",result="canary"}`) {
		t.Fatal("no canary metric")
	}
}

// A canary limited to some keys leaves the others alone.
func TestF75CanaryKeys(t *testing.T) {
	f := &f75Backends{}
	s, tok := a14Server(t, f75Config(`{"model":"m2","percent":100,"keys":["Tester"]}`, "", ""), f.rt)
	tester, _, _ := s.keys.AddWith(Key{Name: "tester"})
	for i := range 20 {
		a14Request(s, tok, "/v1/chat/completions", f75Chat(fmt.Sprint(i)))
	}
	if f.count("next.invalid") != 0 {
		t.Fatal("a key not listed went to the canary")
	}
	for i := range 20 {
		a14Request(s, tester, "/v1/chat/completions", f75Chat(fmt.Sprint(i)))
	}
	if f.count("next.invalid") != 20 {
		t.Fatalf("the listed key (names case-insensitive) went to the canary %d of 20 times", f.count("next.invalid"))
	}
}

// A shadow gets a copy after the model answered, as "(shadow)", linked to
// the original; streamed ones are read to the end; the client's key and its
// quota aren't touched; failed requests and other endpoints aren't copied.
func TestF75Shadow(t *testing.T) {
	f := &f75Backends{}
	s, _ := a14Server(t, f75Config("", `{"model":"m2","percent":100}`, ""), f.rt)
	tok, k, _ := s.keys.AddWith(Key{Name: "metered", DailyTokens: 100000})
	w := a14Request(s, tok, "/v1/chat/completions", f75Chat("a"))
	if w.Code != 200 || w.Header().Get("X-LLModelRouter-Variant") != "" {
		t.Fatalf("primary: %d %v", w.Code, w.Header())
	}
	var primary Record
	recs := f75WaitRecords(t, s, func(rs []Record) bool { return len(shadowRecs(rs)) == 1 })
	for _, r := range recs {
		if r.Variant == "" && r.Model == "m" {
			primary = r
		}
	}
	sh := shadowRecs(recs)[0]
	if sh.User != "(shadow)" || sh.KeyID != "shadow" || sh.Model != "m2" || sh.ShadowFor != "m" || sh.ShadowOf != primary.RID || sh.Status != 200 || !sh.Batch {
		t.Fatalf("shadow record %+v (primary %+v)", sh, primary)
	}
	if mt, _ := f.last("next.invalid")["max_tokens"].(float64); mt != 7 || f.last("next.invalid")["model"] == "m" {
		t.Fatalf("shadow body %v", f.last("next.invalid"))
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != primary.TotalTokens {
		t.Fatalf("the client's key was charged %d, its own request %d", today, primary.TotalTokens)
	}
	// Streamed.
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}],"max_tokens":5}`)
	f75WaitRecords(t, s, func(rs []Record) bool {
		sh := shadowRecs(rs)
		return len(sh) == 2 && sh[0].Stream && sh[0].Status == 200 && sh[0].CompletionTokens == 1
	})
	// Not copied: a failed request (m has no fallback), embeddings, the Playground.
	nextBefore := f.count("next.invalid")
	a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":"x"}`)
	f74Do(s, "POST", "/admin/v1/chat/completions", adminKey, f75Chat("pg"), "")
	a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":"not a list"}`)
	time.Sleep(200 * time.Millisecond)
	if f.count("next.invalid") != nextBefore {
		t.Fatal("a request that shouldn't be copied was")
	}
	// The shadow key can't be used from outside.
	for _, tokn := range []string{"", "shadow", "(shadow)"} {
		if w := a14Request(s, tokn, "/v1/chat/completions", f75Chat("x")); w.Code != 401 {
			t.Fatalf("token %q: %d", tokn, w.Code)
		}
	}
	text := promText(t, s)
	if !strings.Contains(text, `llmodelrouter_variant_total{model="m",result="shadow_ok"} 2`) {
		t.Fatalf("shadow metric:\n%s", f75Lines(text, "variant"))
	}
}

// A shadow that fails doesn't touch the client's answer; past
// shadow_max_inflight, copies are dropped, not queued.
func TestF75ShadowLimits(t *testing.T) {
	f := &f75Backends{}
	s, tok := a14Server(t, f75Config("", `{"model":"m2","percent":100}`, `"shadow_max_inflight":1,`), f.rt)
	f.nextFail.Store(true)
	if w := a14Request(s, tok, "/v1/chat/completions", f75Chat("a")); w.Code != 200 {
		t.Fatalf("primary with a failing shadow: %d", w.Code)
	}
	f75WaitRecords(t, s, func(rs []Record) bool { sh := shadowRecs(rs); return len(sh) == 1 && sh[0].Status >= 500 })
	f.nextFail.Store(false)
	f.nextWait.Store(400)
	start := time.Now()
	for i := range 4 {
		if w := a14Request(s, tok, "/v1/chat/completions", f75Chat(fmt.Sprint("b", i))); w.Code != 200 {
			t.Fatalf("primary %d: %d", i, w.Code)
		}
	}
	if time.Since(start) > 300*time.Millisecond {
		t.Fatalf("primaries waited for their shadows: %s", time.Since(start))
	}
	text := promText(t, s)
	if !strings.Contains(text, `llmodelrouter_variant_total{model="m",result="shadow_dropped"} 3`) || !strings.Contains(text, `result="shadow_failed"} 1`) {
		t.Fatalf("metrics:\n%s", f75Lines(text, "variant"))
	}
}

// GET /admin/experiments compares the model's own requests with its
// canary's and its shadow's.
func TestF75Experiments(t *testing.T) {
	f := &f75Backends{}
	s, tok := a14Server(t, f75Config(`{"model":"m2","percent":50}`, `{"model":"m2","percent":100}`, `"viewer_key":"`+viewerKey+`",`), f.rt)
	// Each shadow copy is let finish before the next request: past
	// shadow_max_inflight a copy is dropped (by design, tested above), and
	// how many that is would depend on scheduling.
	for i := range 40 {
		a14Request(s, tok, "/v1/chat/completions", f75Chat(fmt.Sprint("x", i)))
		waitFor(t, func() bool { return s.shadowInflight.Load() == 0 })
	}
	w := f74Do(s, "GET", "/admin/experiments", viewerKey, "", "")
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	var out struct {
		Experiments []experiment `json:"experiments"`
	}
	json.Unmarshal(w.Body.Bytes(), &out)
	if len(out.Experiments) != 1 {
		t.Fatalf("%s", w.Body)
	}
	e := out.Experiments[0]
	p, c, sh := e.Sides["primary"], e.Sides["canary"], e.Sides["shadow"]
	if e.Model != "m" || e.Canary == nil || e.Shadow == nil || p.Requests+c.Requests != 40 || c.Requests == 0 || p.Requests == 0 || sh.Requests != 40 || e.Served["m2"] != c.Requests {
		t.Fatalf("experiment %+v", e)
	}
	if c.MeanOutput != 1 || p.ErrorRate != 0 {
		t.Fatalf("stats %+v %+v", p, c)
	}
}

func f75Chat(session string) string {
	return `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":100,"user":` + jsonString(session) + `}`
}

// Ratings show per side on the Experiments page.
func TestF77FeedbackExperiments(t *testing.T) {
	f := &f75Backends{}
	s, _ := a14Server(t, f75Config(`{"model":"m2","percent":100}`, "", ""), f.rt)
	tok, _, _ := s.keys.AddWith(Key{Name: "app"})
	for i, rating := range []int{1, 1, -1} {
		id := fmt.Sprintf("req-%d", i)
		if w := f74Do(s, "POST", "/v1/chat/completions", tok, f75Chat(id), "", "X-Request-Id", id); w.Code != 200 {
			t.Fatal(w.Code)
		}
		if w := f74Do(s, "POST", "/v1/feedback", tok, fmt.Sprintf(`{"request_id":%q,"rating":%d}`, id, rating), ""); w.Code != 200 {
			t.Fatalf("rate: %d %s", w.Code, w.Body)
		}
	}
	var out struct {
		Experiments []experiment `json:"experiments"`
	}
	f76JSON(t, f74Do(s, "GET", "/admin/experiments", adminKey, "", ""), &out)
	if len(out.Experiments) != 1 || out.Experiments[0].Feedback["canary"] != (feedbackCount{Up: 2, Down: 1}) {
		t.Fatalf("%+v", out.Experiments)
	}
}

// SEC-001: a shadow copy chosen before a reload isn't sent after it, to
// whatever the shadow's name means now. Without a reload it still goes.
func TestFix0774ShadowReload(t *testing.T) {
	for _, reload := range []bool{true, false} {
		t.Run(fmt.Sprint("reload=", reload), func(t *testing.T) {
			be := &f75Backends{}
			started, release := make(chan struct{}), make(chan struct{})
			var once bool
			s, tok := a14Server(t, f75Config("", `{"model":"m2","percent":100}`, ""), func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "primary.invalid" && r.Method == "POST" && !once {
					once = true
					close(started)
					<-release
				}
				return be.rt(r)
			})
			status := make(chan int, 1)
			go func() { status <- a14Request(s, tok, "/v1/chat/completions", f75Chat("session")).Code }()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("no primary")
			}
			if reload {
				// The shadow rule removed, and m2 now somewhere else.
				data := strings.ReplaceAll(f75Config("", "", ""), "next.invalid", "replacement.invalid")
				f774OK(t, os.WriteFile(s.cfgPath, []byte(data), 0o600))
				f774OK(t, s.reload())
			}
			close(release)
			if st := <-status; st != 200 {
				t.Fatalf("primary %d", st)
			}
			deadline := time.Now().Add(5 * time.Second)
			for s.shadowInflight.Load() != 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			vs := s.variants.snapshot()
			if reload {
				if n := be.count("replacement.invalid") + be.count("next.invalid"); n != 0 {
					t.Fatalf("shadow copy sent across a reload: %d", n)
				}
				if vs[[2]string{"m", "shadow_dropped"}] != 1 {
					t.Fatalf("not counted as dropped: %v", vs)
				}
				return
			}
			for be.count("next.invalid") == 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if be.count("next.invalid") != 1 {
				t.Fatalf("control shadow sent %d times", be.count("next.invalid"))
			}
		})
	}
}
