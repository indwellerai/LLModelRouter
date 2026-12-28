package main

import (
	"net/http"
	"strings"
	"testing"
)

func TestPlaygroundRunsAsAdmin(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "up-model"}}},
	})
	body := `{"model":"m","messages":[{"role":"user","content":"hi there"}]}`
	if resp, _ := e.do(t, "POST", "/admin/v1/chat/completions", e.token, body); resp.StatusCode != 401 {
		t.Fatalf("a user key must not reach the playground: %d", resp.StatusCode)
	}
	req, _ := http.NewRequest("POST", e.url+"/admin/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+adminKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("X-LLModelRouter-Backend"), up.URL) || resp.Header.Get("X-LLModelRouter-Upstream-Model") != "up-model" {
		t.Fatalf("playground: %d headers=%v", resp.StatusCode, resp.Header)
	}
	e.waitUsage(t, "admin · playground", 1)

	// Regular API traffic never gets the debug headers.
	r2, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(body))
	r2.Header.Set("Authorization", "Bearer "+e.token)
	resp2, _ := http.DefaultClient.Do(r2)
	resp2.Body.Close()
	if resp2.Header.Get("X-LLModelRouter-Backend") != "" {
		t.Fatal("debug headers leaked to a regular key")
	}
}

func TestPlaygroundListsAllModels(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "a", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
		{Name: "b", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
	})
	e.s.keys.Update("alice", func(k *Key) error { k.Models = []string{"a"}; return nil })
	_, body := e.do(t, "GET", "/admin/v1/models", adminKey, "")
	if !strings.Contains(body, `"a"`) || !strings.Contains(body, `"b"`) {
		t.Fatalf("playground should list every model: %s", body)
	}
}
