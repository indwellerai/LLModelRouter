package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// countingUpstreams starts n chat servers that count what they serve.
func countingUpstreams(t *testing.T, n int) ([]*httptest.Server, []*atomic.Int64) {
	t.Helper()
	srvs := make([]*httptest.Server, n)
	hits := make([]*atomic.Int64, n)
	for i := range n {
		c := &atomic.Int64{}
		hits[i] = c
		srvs[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			if r.URL.Path != "/v1/chat/completions" {
				http.NotFound(w, r)
				return
			}
			c.Add(1)
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`)
		}))
		t.Cleanup(srvs[i].Close)
	}
	return srvs, hits
}

func affinityConfig(mode string, srvs []*httptest.Server, extra string) string {
	var bs []string
	for _, s := range srvs {
		bs = append(bs, `{"url":"`+s.URL+`/v1","max_concurrent":8,"metrics":"off"}`)
	}
	aff := ""
	if mode != "" {
		aff = `"affinity":"` + mode + `",`
	}
	return `{"admin_key":"` + adminKey + `","models":[{"name":"m",` + aff + extra + `"backends":[` + strings.Join(bs, ",") + `]}]}`
}

func (e *testEnv) chatWith(t *testing.T, hdr map[string]string, body string) {
	t.Helper()
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

func served(hits []*atomic.Int64) []int64 {
	out := make([]int64, len(hits))
	for i, h := range hits {
		out[i] = h.Swap(0)
	}
	return out
}

func usedBackends(counts []int64) int {
	n := 0
	for _, c := range counts {
		if c > 0 {
			n++
		}
	}
	return n
}

// TestAffinityKey: what each mode keys on, and in which order.
func TestAffinityKey(t *testing.T) {
	req := func(s string) map[string]json.RawMessage {
		var m map[string]json.RawMessage
		if err := json.Unmarshal([]byte(s), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	hr := func(id string) *http.Request {
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if id != "" {
			r.Header.Set("X-Session-ID", id)
		}
		return r
	}
	body := req(`{"prompt_cache_key":"pk","user":"u","messages":[{"role":"system","content":"S"},{"role":"user","content":"hi"}]}`)
	if affinityKey(affinityOff, hr("x"), body) != 0 {
		t.Fatal("off keys nothing")
	}
	hdr, pk := affinityKey(affinitySession, hr("x"), body), affinityKey(affinitySession, hr(""), body)
	user := affinityKey(affinitySession, hr(""), req(`{"user":"u"}`))
	if hdr == 0 || pk == 0 || user == 0 || hdr == pk || pk == user {
		t.Fatalf("session keys: header %x, prompt_cache_key %x, user %x", hdr, pk, user)
	}
	if affinityKey(affinitySession, hr(""), req(`{"prompt_cache_key":"pk"}`)) != pk {
		t.Fatal("prompt_cache_key before user")
	}
	if affinityKey(affinitySession, hr(""), req(`{"messages":[]}`)) != 0 {
		t.Fatal("nothing to key on")
	}
	// prefix: a conversation keeps its key as it grows; another system prompt doesn't share it.
	turn1 := affinityKey(affinityPrefix, nil, req(`{"messages":[{"role":"system","content":"S"},{"role":"user","content":"hi"}]}`))
	turn2 := affinityKey(affinityPrefix, nil, req(`{"messages":[{"role":"system","content":"S"},{"role":"user","content":"hi"},{"role":"assistant","content":"yo"},{"role":"user","content":"more"}]}`))
	other := affinityKey(affinityPrefix, nil, req(`{"messages":[{"role":"system","content":"T"},{"role":"user","content":"hi"}]}`))
	if turn1 == 0 || turn1 != turn2 || turn1 == other {
		t.Fatalf("prefix keys: %x %x %x", turn1, turn2, other)
	}
	if affinityKey(affinityPrefix, nil, req(`{"input":"some text"}`)) == 0 || affinityKey(affinityPrefix, nil, req(`{"prompt":["a","b"]}`)) == 0 {
		t.Fatal("Responses input and completions prompt key too")
	}
}

// TestAffinityThroughRouter: one session stays on one backend, sessions
// spread over all of them, and without affinity requests rotate.
func TestAffinityThroughRouter(t *testing.T) {
	srvs, hits := countingUpstreams(t, 3)
	e := newTestEnv(t, nil)
	writeConfig(t, e, affinityConfig("session", srvs, ""))

	for i := range 12 {
		e.chatWith(t, map[string]string{"X-Session-ID": "conv-1"}, fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":"turn %d"}]}`, i))
	}
	if n := usedBackends(served(hits)); n != 1 {
		t.Fatalf("one session used %d backends", n)
	}
	for i := range 30 {
		e.chatWith(t, nil, fmt.Sprintf(`{"model":"m","prompt_cache_key":"conv-%d","messages":[{"role":"user","content":"hi"}]}`, i))
	}
	if n := usedBackends(served(hits)); n != 3 {
		t.Fatalf("30 sessions used %d of 3 backends", n)
	}

	writeConfig(t, e, affinityConfig("", srvs, ""))
	for range 6 {
		e.chatWith(t, map[string]string{"X-Session-ID": "conv-1"}, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	}
	if n := usedBackends(served(hits)); n < 2 {
		t.Fatalf("without affinity a session should rotate; used %d backends", n)
	}

	writeConfig(t, e, affinityConfig("session", srvs, ""))
	e.chatWith(t, map[string]string{"X-Session-ID": "conv-1"}, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	_, metrics := e.do(t, "GET", "/metrics", adminKey, "")
	if !strings.Contains(metrics, `llmodelrouter_affinity_total{model="m",result="hit"}`) {
		t.Fatalf("affinity metric missing:\n%s", grepLines(metrics, "affinity"))
	}
}

// TestAffinitySpillAndHealth: a busy or cooling preferred backend isn't used;
// within the slack it still is.
func TestAffinitySpillAndHealth(t *testing.T) {
	srvs, _ := countingUpstreams(t, 3)
	e := newTestEnv(t, nil)
	writeConfig(t, e, affinityConfig("session", srvs, `"affinity_slack":2,`))
	rt := e.s.router.Load()
	r := rt.exact["m"]
	key := affinityHash([]byte("s:conv-9"))
	bs, res := rt.orderAff(r, key)
	if res != "hit" {
		t.Fatalf("idle: %q", res)
	}
	pref := bs[0]

	// Within the slack (2 more than the others): still preferred.
	for range 2 {
		if _, _, ok := pref.acquireN(1); !ok {
			t.Fatal("acquire")
		}
	}
	if bs, res = rt.orderAff(r, key); bs[0] != pref || res != "hit" {
		t.Fatalf("within slack: %q, first %s", res, bs[0].URL)
	}
	// One past it: spills to a less loaded backend.
	if _, _, ok := pref.acquireN(1); !ok {
		t.Fatal("acquire")
	}
	if bs, res = rt.orderAff(r, key); bs[0] == pref || res != "spill" {
		t.Fatalf("past slack: %q, first %s", res, bs[0].URL)
	}
	for range 3 {
		pref.release()
	}

	// Cooling: skipped, and another backend is preferred instead of a spill.
	pref.cooldownUntil.Store(time.Now().Add(time.Minute).UnixNano())
	if bs, res = rt.orderAff(r, key); bs[0] == pref || res != "hit" {
		t.Fatalf("cooling preferred: %q, first %s", res, bs[0].URL)
	}
	pref.cooldownUntil.Store(0)

	// A record says what happened.
	e.chatWith(t, map[string]string{"X-Session-ID": "conv-9"}, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	e.waitUsage(t, "alice", 1)
	if recs := e.s.usage.Recent(1); len(recs) == 0 || recs[0].Affinity != "hit" {
		t.Fatalf("record affinity: %+v", recs)
	}
}

// TestAffinityStableOnAdd: adding a backend moves only the keys that now
// prefer it (about 1 in 4 going from 3 to 4), and priority tiers win over it.
func TestAffinityStableOnAdd(t *testing.T) {
	srvs, _ := countingUpstreams(t, 5)
	e := newTestEnv(t, nil)
	writeConfig(t, e, affinityConfig("prefix", srvs[:3], ""))
	before := map[uint64]string{}
	for i := range 400 {
		k := affinityHash([]byte(fmt.Sprint("p:", i)))
		bs, _ := e.s.router.Load().orderAff(e.s.router.Load().exact["m"], k)
		before[k] = bs[0].URL
	}
	writeConfig(t, e, affinityConfig("prefix", srvs[:4], ""))
	moved, toNew := 0, 0
	for k, url := range before {
		bs, _ := e.s.router.Load().orderAff(e.s.router.Load().exact["m"], k)
		if bs[0].URL != url {
			moved++
			if bs[0].URL == srvs[3].URL+"/v1" {
				toNew++
			}
		}
	}
	if moved != toNew || moved < 50 || moved > 160 {
		t.Fatalf("adding a 4th backend moved %d of 400 keys, %d of them to it", moved, toNew)
	}

	// Tier 0 is one backend, tier 1 two others: affinity never prefers tier 1.
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"m","affinity":"prefix","backends":[
		{"url":"`+srvs[0].URL+`/v1","max_concurrent":8,"metrics":"off"},
		{"url":"`+srvs[1].URL+`/v1","max_concurrent":8,"metrics":"off","priority":1},
		{"url":"`+srvs[2].URL+`/v1","max_concurrent":8,"metrics":"off","priority":1}]}]}`)
	rt := e.s.router.Load()
	for i := range 50 {
		if bs, _ := rt.orderAff(rt.exact["m"], affinityHash([]byte(fmt.Sprint("t:", i)))); bs[0].URL != srvs[0].URL+"/v1" {
			t.Fatalf("key %d went to tier 1: %s", i, bs[0].URL)
		}
	}
}

// TestAffinityConfigValidation: only the known modes and a sane slack load.
func TestAffinityConfigValidation(t *testing.T) {
	for _, bad := range []string{`"affinity":"sticky",`, `"affinity":"session","affinity_slack":-1,`} {
		raw := `{"models":[{"name":"m",` + bad + `"backends":[{"url":"http://gpu:1/v1"}]}]}`
		if _, err := loadConfigData("", []byte(raw)); err == nil {
			t.Errorf("%s loaded", bad)
		}
	}
}
