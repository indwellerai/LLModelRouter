package main

import (
	"encoding/json"
	"strings"
	"testing"
)

const viewerKey = "sk-viewer-0123456789abcdef0123456789abcdef"

func viewerConfig(extra string) string {
	return `{"admin_key":"` + adminKey + `","viewer_key":"` + viewerKey + `",` + extra + `"models":[{"name":"m","backends":[{"url":"http://127.0.0.1:1/v1"}]}]}`
}

func signIn(t *testing.T, e *testEnv, key string) (token, role string, code int) {
	t.Helper()
	resp, body := e.do(t, "POST", "/admin/session", "", `{"key":"`+key+`"}`)
	var out struct{ Token, Role string }
	json.Unmarshal([]byte(body), &out)
	return out.Token, out.Role, resp.StatusCode
}

// TestViewerReadOnly: the viewer key (or its session) reads every page's
// data and changes nothing, nor sees logged bodies or runs the Playground.
func TestViewerReadOnly(t *testing.T) {
	e := newTestEnv(t, nil)
	writeConfig(t, e, viewerConfig(""))
	tok, role, code := signIn(t, e, viewerKey)
	if code != 201 || role != "viewer" || !strings.HasPrefix(tok, "mrs-") {
		t.Fatalf("viewer sign-in: %d %q", code, role)
	}
	for _, cred := range []string{tok, viewerKey} {
		for _, p := range []string{"/admin/status", "/admin/keys", "/admin/config", "/admin/usage", "/admin/requests", "/admin/metrics", "/admin/insights", "/admin/config/history", "/metrics"} {
			resp, body := e.do(t, "GET", p, cred, "")
			if resp.StatusCode != 200 {
				t.Fatalf("viewer GET %s: %d %s", p, resp.StatusCode, body)
			}
			if p != "/metrics" && resp.Header.Get("X-LLModelRouter-Role") != "viewer" {
				t.Fatalf("GET %s: role header %q", p, resp.Header.Get("X-LLModelRouter-Role"))
			}
		}
		for _, c := range []struct{ method, path, body string }{
			{"GET", "/admin/bodies", ""},
			{"GET", "/admin/bodies/x", ""},
			{"GET", "/admin/v1/models", ""},
			{"POST", "/admin/v1/chat/completions", `{"model":"m","messages":[]}`},
			{"PUT", "/admin/config", `{"cooldown_seconds":5}`},
			{"POST", "/admin/keys", `{"name":"x"}`},
			{"PATCH", "/admin/keys/alice", `{"rpm":1}`},
			{"DELETE", "/admin/keys/alice", ""},
			{"DELETE", "/admin/sessions", ""},
			{"POST", "/admin/reload", ""},
			{"POST", "/admin/alerts/test", ""},
			{"POST", "/admin/config/restore", `{"id":"x"}`},
			{"POST", "/admin/backends/probe", `{"url":"http://127.0.0.1:1/v1"}`},
			{"POST", "/admin/insights/x/dismiss", `{}`},
		} {
			resp, body := e.do(t, c.method, c.path, cred, c.body)
			if resp.StatusCode != 403 || !strings.Contains(body, "read_only") {
				t.Fatalf("viewer %s %s: %d %s", c.method, c.path, resp.StatusCode, body)
			}
		}
	}
	if k := e.s.keys.Lookup(e.token); k == nil {
		t.Fatal("the viewer's DELETE revoked a key")
	}

	// The admin is unchanged, and marked as such.
	resp, _ := e.do(t, "GET", "/admin/status", adminKey, "")
	if resp.StatusCode != 200 || resp.Header.Get("X-LLModelRouter-Role") != "admin" {
		t.Fatalf("admin: %d %q", resp.StatusCode, resp.Header.Get("X-LLModelRouter-Role"))
	}
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, `{"cooldown_seconds":5}`); resp.StatusCode != 200 {
		t.Fatalf("admin PUT: %d %s", resp.StatusCode, body)
	}

	// A viewer session isn't an admin session, nor the other way round.
	if e.s.sessions.valid(tok, adminKey) {
		t.Fatal("viewer session valid as admin")
	}
	adminTok, role, _ := signIn(t, e, adminKey)
	if role != "admin" || e.s.sessions.validViewer(adminTok, viewerKey) {
		t.Fatalf("admin session: role %q", role)
	}

	// A new viewer_key ends viewer sessions, not the admin's; the key
	// survives an admin config edit (file-only, like admin_key).
	writeConfig(t, e, strings.Replace(viewerConfig(""), viewerKey, viewerKey+"-2", 1))
	if resp, _ := e.do(t, "GET", "/admin/status", tok, ""); resp.StatusCode != 401 {
		t.Fatalf("old viewer session after a key change: %d", resp.StatusCode)
	}
	if resp, _ := e.do(t, "GET", "/admin/status", adminTok, ""); resp.StatusCode != 200 {
		t.Fatalf("admin session after a viewer key change: %d", resp.StatusCode)
	}
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, `{"cooldown_seconds":7}`); resp.StatusCode != 200 {
		t.Fatalf("admin PUT: %d %s", resp.StatusCode, body)
	}
	if e.s.cfg.Load().ViewerKey != viewerKey+"-2" {
		t.Fatal("an admin config edit dropped viewer_key")
	}
	_, hist := e.do(t, "GET", "/admin/config/history", adminKey, "")
	var list struct {
		Versions []struct{ ID string } `json:"versions"`
	}
	json.Unmarshal([]byte(hist), &list)
	if len(list.Versions) == 0 {
		t.Fatalf("no history versions: %s", hist)
	}
	for _, v := range list.Versions {
		if _, body := e.do(t, "GET", "/admin/config/history/"+v.ID, adminKey, ""); strings.Contains(body, viewerKey) {
			t.Fatalf("history shows the viewer key: %s", body)
		}
	}
}

// TestViewerKeyValidation: it must differ from the other two keys, and
// does nothing without an admin key.
func TestViewerKeyValidation(t *testing.T) {
	for _, raw := range []string{
		`{"admin_key":"` + adminKey + `","viewer_key":"` + adminKey + `","models":[]}`,
		`{"admin_key":"` + adminKey + `","metrics_key":"` + viewerKey + `","viewer_key":"` + viewerKey + `","models":[]}`,
	} {
		if _, err := loadConfigData("", []byte(raw)); err == nil || !strings.Contains(err.Error(), "viewer_key") {
			t.Errorf("loaded: %v", err)
		}
	}
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"viewer_key":"`+viewerKey+`","models":[]}`)
	if _, _, code := signIn(t, e, viewerKey); code != 403 {
		t.Fatalf("viewer sign-in without an admin key: %d", code)
	}
	if resp, _ := e.do(t, "GET", "/admin/status", viewerKey, ""); resp.StatusCode != 403 {
		t.Fatalf("viewer without an admin key: %d", resp.StatusCode)
	}
}
