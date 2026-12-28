package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestMeEndpoint: a key holder sees their own key, usage and requests, and
// nothing of other keys or of the router's network.
func TestMeEndpoint(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[
		{"name":"qwen","backends":[{"url":"`+up.URL+`/v1","model":"up-model"}]},
		{"name":"other","backends":[{"url":"`+up.URL+`/v1","model":"up-model"}]},
		{"name":"local/*","backends":[{"url":"`+up.URL+`/v1"}]}]}`)
	limited, _, err := e.s.keys.AddWith(Key{Name: "bob", Models: []string{"qwen"}, RPM: 1, DailyTokens: 100000, Priority: "batch"})
	if err != nil {
		t.Fatal(err)
	}

	// Auth: none, wrong, then a revoked key.
	for _, tok := range []string{"", "sk-mr-wrong"} {
		if resp, _ := e.do(t, "GET", "/v1/me", tok, ""); resp.StatusCode != 401 {
			t.Fatalf("token %q: %d", tok, resp.StatusCode)
		}
	}

	// bob's one request a minute isn't used up by looking.
	for range 3 {
		if resp, body := e.do(t, "GET", "/v1/me", limited, ""); resp.StatusCode != 200 || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("me: %d %s", resp.StatusCode, body)
		}
	}
	if resp, body := e.do(t, "POST", "/v1/chat/completions", limited, `{"model":"qwen","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`); resp.StatusCode != 200 {
		t.Fatalf("bob's chat after /v1/me: %d %s", resp.StatusCode, body)
	}
	for range 2 {
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"other","messages":[{"role":"user","content":"hi"}]}`)
	}
	e.waitUsage(t, "bob", 1)
	e.waitUsage(t, "alice", 2)

	_, body := e.do(t, "GET", "/v1/me", limited, "")
	var me meView
	if err := json.Unmarshal([]byte(body), &me); err != nil {
		t.Fatal(err)
	}
	if me.Name != "bob" || me.Priority != "batch" || me.Limits.RPM != 1 || me.Limits.DailyTokens != 100000 {
		t.Fatalf("key: %+v", me)
	}
	if strings.Join(me.Models, ",") != "qwen" || len(me.ModelPrefixes) != 0 {
		t.Fatalf("models for an allowlist of qwen: %v %v", me.Models, me.ModelPrefixes)
	}
	if len(me.Recent) != 1 || me.Recent[0].Model != "qwen" || me.Recent[0].Status != 200 || me.Totals30d.Requests != 1 || len(me.Days) != 1 {
		t.Fatalf("bob's usage: recent %+v totals %+v days %+v", me.Recent, me.Totals30d, me.Days)
	}
	if strings.Contains(body, up.URL) || strings.Contains(body, "127.0.0.1") || strings.Contains(body, "alice") {
		t.Fatalf("leaks backends or other keys: %s", body)
	}
	if !me.Now.DailyResetsAt.After(time.Now()) || !me.Now.MonthlyResetsAt.After(me.Now.DailyResetsAt.Add(-time.Second)) {
		t.Fatalf("resets: %v %v", me.Now.DailyResetsAt, me.Now.MonthlyResetsAt)
	}

	// The same numbers the admin sees.
	_, adm := e.do(t, "GET", "/admin/keys", adminKey, "")
	var keys struct{ Keys []keyView }
	json.Unmarshal([]byte(adm), &keys)
	for _, k := range keys.Keys {
		if k.Name == "bob" && (k.TokensToday != me.Now.TokensToday || k.TokensMonth != me.Now.TokensMonth || k.Requests30d != me.Totals30d.Requests) {
			t.Fatalf("admin %+v vs me %+v", k, me.Now)
		}
	}

	// An unrestricted key sees every model and the prefix route.
	_, body = e.do(t, "GET", "/v1/me", e.token, "")
	me = meView{}
	json.Unmarshal([]byte(body), &me)
	if strings.Join(me.Models, ",") != "other,qwen" || strings.Join(me.ModelPrefixes, ",") != "local/*" || len(me.Recent) != 2 {
		t.Fatalf("alice: %v %v %d recent", me.Models, me.ModelPrefixes, len(me.Recent))
	}

	if _, err := e.s.keys.Revoke("bob"); err != nil {
		t.Fatal(err)
	}
	if resp, _ := e.do(t, "GET", "/v1/me", limited, ""); resp.StatusCode != 401 {
		t.Fatalf("revoked: %d", resp.StatusCode)
	}
}

// TestMeRecentBounded: each key keeps its latest keyRecentSize records,
// newest first.
func TestMeRecentBounded(t *testing.T) {
	var ring keyRing
	for i := range keyRecentSize + 7 {
		ring.push(Record{ID: fmt.Sprint(i)})
	}
	got := ring.newest()
	if len(got) != keyRecentSize || got[0].ID != fmt.Sprint(keyRecentSize+6) || got[keyRecentSize-1].ID != "7" {
		t.Fatalf("%d records, newest %s, oldest %s", len(got), got[0].ID, got[len(got)-1].ID)
	}
}

// TestScrubAddrs: errors name what went wrong, not where.
func TestScrubAddrs(t *testing.T) {
	hosts := []string{"gpu10.lan", "gpu1.lan", "gpu-one"}
	for in, want := range map[string]string{
		`Post "http://192.0.2.25:8000/v1/chat/completions": dial tcp 192.0.2.25:8000: connect: connection refused`: `Post "backend": dial tcp backend: connect: connection refused`,
		`upstream http://gpu10.lan:8000/v1 is down`:                                                                `upstream backend is down`,
		`lookup gpu1.lan: no such host`:                                                                            `lookup backend: no such host`,
		`gpu-one timed out; last attempt: [fd00::1]:80`:                                                            `backend timed out; last attempt: backend`,
		`upstream error (HTTP 400): bad request`:                                                                   `upstream error (HTTP 400): bad request`,
		"`broken` is unavailable: backend 127.0.0.1:9399 is down":                                                  "`broken` is unavailable: backend is down",
	} {
		if got := scrubAddrs(in, hosts); got != want {
			t.Errorf("%q\n got %q\nwant %q", in, got, want)
		}
	}
}

// TestMePagePublished: every file /ui/me.html loads (its links, scripts and
// their imports) is in the Caddy template's published paths, so the page
// works through the proxy; app.js (the dashboard) is never among them.
func TestMePagePublished(t *testing.T) {
	src, err := os.ReadFile("deploy/Caddyfile.example")
	if err != nil {
		t.Fatal(err)
	}
	var published []string
	for _, line := range strings.Split(string(src), "\n") {
		if l := strings.TrimSpace(line); strings.HasPrefix(l, "@public path") {
			published = strings.Fields(strings.TrimPrefix(l, "@public path"))
		}
	}
	ref := regexp.MustCompile(`(?:href|src)="([^"]+)"|from "\./([^"]+)"`)
	seen := map[string]bool{}
	var walk func(name string)
	walk = func(name string) {
		if seen[name] {
			return
		}
		seen[name] = true
		if !slices.Contains(published, "/ui/"+name) {
			t.Errorf("/ui/me.html needs /ui/%s, which the proxy doesn't publish", name)
		}
		data, err := os.ReadFile(filepath.Join("web", name))
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(name, ".css") {
			return
		}
		for _, m := range ref.FindAllStringSubmatch(string(data), -1) {
			walk(cmp.Or(m[1], m[2]))
		}
	}
	walk("me.html")
	if seen["app.js"] {
		t.Fatal("the key holder's page loads the dashboard's code")
	}
}
