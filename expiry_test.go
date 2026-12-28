package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestParseExpiry: what the CLI and admin API accept.
func TestParseExpiry(t *testing.T) {
	now := time.Date(2026, 11, 25, 15, 30, 0, 0, time.Local)
	for in, want := range map[string]time.Time{
		"30d":                  now.Add(30 * 24 * time.Hour),
		"12h":                  now.Add(12 * time.Hour),
		"2026-12-31":           time.Date(2027, 1, 1, 0, 0, 0, 0, time.Local), // valid through that day
		"2027-02-01T10:00:00Z": time.Date(2027, 2, 1, 10, 0, 0, 0, time.UTC),
	} {
		got, err := parseExpiry(in, now)
		if err != nil || got == nil || !got.Equal(want) {
			t.Errorf("%q: %v %v, want %v", in, got, err, want)
		}
	}
	for _, none := range []string{"", "never", " never "} {
		if got, err := parseExpiry(none, now); got != nil || err != nil {
			t.Errorf("%q: %v %v", none, got, err)
		}
	}
	for _, bad := range []string{"soon", "-3d", "0d", "-1h", "2026-13-01"} {
		if _, err := parseExpiry(bad, now); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// TestKeyExpiry: an expired key is refused with its own error (not counted
// as a failed guess), its holder's page still answers, and the admin can set,
// see and clear the date.
func TestKeyExpiry(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "up-model"))
	past := time.Now().Add(-time.Hour)
	tok, _, err := e.s.keys.AddWith(Key{Name: "old", Expires: &past})
	if err != nil {
		t.Fatal(err)
	}
	for range 25 {
		resp, body := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		if resp.StatusCode != 401 || !strings.Contains(body, "key_expired") || !strings.Contains(body, past.Local().Format("2006-01-02")) {
			t.Fatalf("expired key: %d %s", resp.StatusCode, body)
		}
	}
	if resp, body := e.do(t, "GET", "/v1/models", tok, ""); resp.StatusCode != 401 || !strings.Contains(body, "key_expired") {
		t.Fatalf("expired key, models: %d %s", resp.StatusCode, body)
	}
	// Not failed guesses: the address isn't throttled.
	if d := e.s.throttle.blocked("127.0.0.1"); d != 0 {
		t.Fatalf("expired-key requests throttled the address for %v", d)
	}
	resp, body := e.do(t, "GET", "/v1/me", tok, "")
	var me meView
	json.Unmarshal([]byte(body), &me)
	if resp.StatusCode != 200 || !me.Expired || me.Expires == nil {
		t.Fatalf("/v1/me for an expired key: %d %s", resp.StatusCode, body)
	}

	// The admin extends it, then clears it, then sets a date.
	if resp, body := e.do(t, "PATCH", "/admin/keys/old", adminKey, `{"expires":"30d"}`); resp.StatusCode != 200 {
		t.Fatalf("extend: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); resp.StatusCode != 200 {
		t.Fatalf("extended key: %d %s", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "PATCH", "/admin/keys/old", adminKey, `{"expires":"never"}`); resp.StatusCode != 200 {
		t.Fatal("clear")
	}
	if k := e.s.keys.Lookup(tok); k.Expires != nil {
		t.Fatalf("cleared expiry: %v", k.Expires)
	}
	if resp, body := e.do(t, "PATCH", "/admin/keys/old", adminKey, `{"expires":"tomorrow-ish"}`); resp.StatusCode != 400 || !strings.Contains(body, "invalid_expires") {
		t.Fatalf("bad expiry: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "POST", "/admin/keys", adminKey, `{"name":"temp","expires":"2099-01-31"}`); resp.StatusCode != 201 {
		t.Fatalf("create with expiry: %d %s", resp.StatusCode, body)
	}
	_, list := e.do(t, "GET", "/admin/keys", adminKey, "")
	var keys struct{ Keys []keyView }
	json.Unmarshal([]byte(list), &keys)
	found := false
	for _, k := range keys.Keys {
		if k.Name == "temp" {
			found = true
			if k.Expires == nil || k.Expires.Local().Format("2006-01-02") != "2099-02-01" || k.Expired {
				t.Fatalf("temp: %+v", k)
			}
		}
	}
	if !found {
		t.Fatal("temp key not listed")
	}
}

// TestKeyExpiresWhileWaiting: a request queued for a full server is refused
// at dispatch if its key expired meanwhile, and nothing is sent.
func TestKeyExpiresWhileWaiting(t *testing.T) {
	up, peak := slowUpstream(t, 600*time.Millisecond)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","queue_seconds":5,"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","max_concurrent":1,"metrics":"off"}]}]}`)
	soon := time.Now().Add(300 * time.Millisecond)
	tok, _, err := e.s.keys.AddWith(Key{Name: "brief", Expires: &soon})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`) // holds the only slot
	}()
	time.Sleep(100 * time.Millisecond)
	resp, body := e.do(t, "POST", "/v1/chat/completions", tok, `{"model":"m"}`)
	<-done
	if resp.StatusCode != 401 || !strings.Contains(body, "key_expired") {
		t.Fatalf("queued request of a key that expired: %d %s", resp.StatusCode, body)
	}
	if peak.Load() != 1 {
		t.Fatalf("upstream saw %d at once", peak.Load())
	}
}
