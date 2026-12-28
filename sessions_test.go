package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAdminSessions(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	if resp, _ := e.do(t, "POST", "/admin/session", "", `{"key":"wrong"}`); resp.StatusCode != 401 {
		t.Fatalf("wrong key: %d", resp.StatusCode)
	}
	resp, body := e.do(t, "POST", "/admin/session", "", `{"key":"`+adminKey+`","remember":true}`)
	if resp.StatusCode != 201 {
		t.Fatalf("login: %d %s", resp.StatusCode, body)
	}
	var sess struct {
		Token   string    `json:"token"`
		Expires time.Time `json:"expires"`
	}
	json.Unmarshal([]byte(body), &sess)
	if !strings.HasPrefix(sess.Token, "mrs-") || time.Until(sess.Expires) < 29*24*time.Hour {
		t.Fatalf("session: %+v", sess)
	}
	if resp, _ := e.do(t, "GET", "/admin/status", sess.Token, ""); resp.StatusCode != 200 {
		t.Fatalf("session should authorize admin API: %d", resp.StatusCode)
	}
	// A session token is not an API key.
	if resp, _ := e.do(t, "GET", "/v1/models", sess.Token, ""); resp.StatusCode != 401 {
		t.Fatalf("session must not work on /v1: %d", resp.StatusCode)
	}
	// Persisted hashed, survives a restart.
	raw, _ := os.ReadFile(filepath.Join(e.dir, "data", "sessions.json"))
	if strings.Contains(string(raw), sess.Token) || !strings.Contains(string(raw), hashToken(sess.Token)) {
		t.Fatal("sessions must be stored hashed")
	}
	reopened := openSessions(filepath.Join(e.dir, "data", "sessions.json"))
	if !reopened.valid(sess.Token, adminKey) {
		t.Fatal("session should survive a restart")
	}
	// Changing the admin key invalidates it.
	if reopened.valid(sess.Token, "a-new-admin-key") {
		t.Fatal("session must die when the admin key changes")
	}
	// Sign out.
	e.do(t, "DELETE", "/admin/session", sess.Token, "")
	if resp, _ := e.do(t, "GET", "/admin/status", sess.Token, ""); resp.StatusCode != 401 {
		t.Fatalf("signed-out session still works: %d", resp.StatusCode)
	}
	// Sign out everywhere.
	_, b2 := e.do(t, "POST", "/admin/session", "", `{"key":"`+adminKey+`"}`)
	json.Unmarshal([]byte(b2), &sess)
	if resp, _ := e.do(t, "DELETE", "/admin/sessions", adminKey, ""); resp.StatusCode != 200 {
		t.Fatal("revoke all")
	}
	if resp, _ := e.do(t, "GET", "/admin/status", sess.Token, ""); resp.StatusCode != 401 {
		t.Fatal("revoke-all should end every session")
	}
}

func TestFailedAuthThrottle(t *testing.T) {
	oldLimit, oldDelay := failLimit, failDelay
	failLimit, failDelay = 2, 300*time.Millisecond
	t.Cleanup(func() { failLimit, failDelay = oldLimit, oldDelay })
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	timeIt := func(token string) (int, time.Duration) {
		start := time.Now()
		resp, _ := e.do(t, "GET", "/admin/status", token, "")
		return resp.StatusCode, time.Since(start)
	}
	for range 3 {
		if code, d := timeIt("guess"); code != 401 || d > 100*time.Millisecond {
			t.Fatalf("failures must be answered at once: %d %v", code, d)
		}
	}
	// Over the limit: the IP is blocked for failDelay. Every attempt, even the
	// right key, gets an immediate 429 so a guess can't learn anything.
	for _, tok := range []string{"guess", adminKey, ""} {
		if code, d := timeIt(tok); code != 429 || d > 100*time.Millisecond {
			t.Fatalf("blocked IP should get a fast 429: %d %v", code, d)
		}
	}
	if resp, _ := e.do(t, "POST", "/v1/chat/completions", "sk-mr-guess", `{"model":"m"}`); resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("/v1 guesses should be blocked too: %d", resp.StatusCode)
	}
	// A real API key (a random token the router issued) still works from a
	// blocked address: one bad client must not lock out a shared IP.
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`); resp.StatusCode != 200 {
		t.Fatalf("a valid API key should not be throttled: %d %s", resp.StatusCode, body)
	}
	time.Sleep(failDelay + 50*time.Millisecond)
	if code, _ := timeIt(adminKey); code != 200 {
		t.Fatalf("the right key works once the block ends: %d", code)
	}
}

func TestThrottleStateBounded(t *testing.T) {
	old := throttleCap
	throttleCap = 50
	t.Cleanup(func() { throttleCap = old })
	var th authThrottle
	for i := range 1000 {
		th.fail(fmt.Sprintf("10.0.%d.%d", i/256, i%256))
	}
	if len(th.ips) > 50 {
		t.Fatalf("throttle tracks %d IPs, cap 50", len(th.ips))
	}
	for range 100 {
		th.fail("1.2.3.4")
	}
	if f := th.ips["1.2.3.4"]; f == nil || f.fails != 100 {
		t.Fatal("per-IP state should be a counter")
	}
}

func TestSessionRevokeUnknownDoesNotWrite(t *testing.T) {
	dir := t.TempDir()
	ss := openSessions(filepath.Join(dir, "sessions.json"))
	if err := ss.revoke("mrs-doesnotexist"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "sessions.json")); !os.IsNotExist(err) {
		t.Fatal("revoking an unknown session must not write the file")
	}
}

func TestSessionRevokeSaveFailureKeepsSession(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores permissions")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "s", "sessions.json")
	ss := openSessions(path)
	tok, _, err := ss.create(adminKey, false)
	if err != nil {
		t.Fatal(err)
	}
	os.Chmod(filepath.Dir(path), 0o500)
	t.Cleanup(func() { os.Chmod(filepath.Dir(path), 0o700) })
	if err := ss.revoke(tok); err == nil {
		t.Fatal("revoke must report the failed save")
	}
	if !ss.valid(tok, adminKey) {
		t.Fatal("memory and disk must agree: session still valid")
	}
	if !openSessions(path).valid(tok, adminKey) {
		t.Fatal("disk still has the session")
	}
	os.Chmod(filepath.Dir(path), 0o700)
	if err := ss.revoke(tok); err != nil {
		t.Fatal(err)
	}
	if openSessions(path).valid(tok, adminKey) {
		t.Fatal("revoked session came back after reopen")
	}
}
