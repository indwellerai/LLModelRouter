package main

import (
	"fmt"
	"strings"
	"testing"
)

// TestInitConfigProfiles checks what `llmodelrouter init` writes: the plain
// starter config unchanged, the internet profile's proxy settings, and a
// -backend config that loads under the production default (require_limits).
func TestInitConfigProfiles(t *testing.T) {
	requireLimitsDefault = true
	defer func() { requireLimitsDefault = false }()
	const admin = "sk-admin-0123456789abcdef0123456789abcdef01234567"

	plain, err := initConfigData(admin, initOptions{Profile: "lan", MaxConcurrent: 4, MaxOutput: 8192})
	if err != nil {
		t.Fatal(err)
	}
	if string(plain) != fmt.Sprintf(exampleConfig, admin) {
		t.Fatalf("plain init changed:\n%s", plain)
	}

	data, err := initConfigData(admin, initOptions{Profile: "internet", MaxConcurrent: 4, MaxOutput: 8192})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfigData("", data)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.TrustedProxies) != 2 || cfg.ErrorDetail != "class" || len(cfg.Models) != 0 {
		t.Fatalf("internet profile: proxies %v, error_detail %q, %d models", cfg.TrustedProxies, cfg.ErrorDetail, len(cfg.Models))
	}
	if !strings.Contains(string(data), `"models": []`) {
		t.Fatalf("models should be an empty list, not null:\n%s", data)
	}

	data, err = initConfigData(admin, initOptions{Profile: "lan", Backend: "http://gpu1:8000/v1", Model: "qwen", Upstream: "qwen3", MaxConcurrent: 6, MaxOutput: 4096})
	if err != nil {
		t.Fatalf("a -backend config must load with require_limits on: %v", err)
	}
	cfg, err = loadConfigData("", data)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Models) != 1 {
		t.Fatalf("%d models", len(cfg.Models))
	}
	m := cfg.Models[0]
	if m.Name != "qwen" || m.MaxOutputTokens != 4096 || len(m.Backends) != 1 {
		t.Fatalf("model %+v", m)
	}
	if b := m.Backends[0]; b.URL != "http://gpu1:8000/v1" || b.Model != "qwen3" || b.MaxConcurrent != 6 {
		t.Fatalf("backend %+v", b)
	}

	for _, bad := range []initOptions{
		{Profile: "wan"},
		{Profile: "lan", Model: "qwen"},
		{Profile: "lan", Backend: "http://gpu1:8000/v1"},
		{Profile: "lan", Backend: "http://gpu1:8000/v1", Model: "qwen", MaxConcurrent: 0, MaxOutput: 8192},
	} {
		if _, err := initConfigData(admin, bad); err == nil {
			t.Errorf("%+v: no error", bad)
		}
	}
}
