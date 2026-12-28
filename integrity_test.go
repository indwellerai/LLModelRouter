package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A finding outlives a restart until it is acknowledged; then only more
// unreadable rows than were accepted is a new one.
func TestIntegrityStatePersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "accounting.json")
	g := openIntegrity(path)
	if g.unsound() {
		t.Fatal("degraded with no file")
	}
	g.check(map[string]int64{"usage-2026-11.jsonl": 2}, 0, time.Now())
	if !openIntegrity(path).unsound() {
		t.Fatal("the finding wasn't kept")
	}
	if err := g.ack(map[string]int64{"usage-2026-11.jsonl": 2}, time.Now()); err != nil {
		t.Fatal(err)
	}
	g = openIntegrity(path)
	g.check(map[string]int64{"usage-2026-11.jsonl": 2}, 0, time.Now())
	if g.unsound() {
		t.Fatal("acknowledged rows found again")
	}
	g.check(map[string]int64{"usage-2026-11.jsonl": 3}, 0, time.Now())
	if !g.unsound() || !strings.Contains(strings.Join(g.view().Reasons, " "), "3 usage rows") {
		t.Fatalf("a new unreadable row: %+v", g.view())
	}
	g.ack(nil, time.Now())
	g.check(nil, 4, time.Now())
	if !g.unsound() || !strings.Contains(g.view().Reasons[0], "ledger journal: 4") {
		t.Fatalf("journal lines: %+v", g.view())
	}
	// An unreadable state file is itself a finding.
	os.WriteFile(path, []byte("{broken"), 0o600)
	if !openIntegrity(path).unsound() {
		t.Fatal("an unreadable accounting.json isn't a finding")
	}
}

// Through a start: an unreadable usage row with accounting strict refuses
// priced models and keys with quotas (503 accounting_degraded) until an
// admin acknowledges it; free work for keys without quotas goes on. With
// accounting soft nothing is refused, as before.
func TestStrictAccountingFencesIncompleteHistory(t *testing.T) {
	for _, mode := range []string{"strict", "soft"} {
		t.Run(mode, func(t *testing.T) {
			data := t.TempDir()
			os.MkdirAll(filepath.Join(data, "usage"), 0o755)
			os.WriteFile(filepath.Join(data, "usage", "usage-"+time.Now().UTC().Format("2006-01")+".jsonl"), []byte("{broken}\n"), 0o600)
			raw := `{"data_dir":` + jsonString(data) + `,"admin_key":"` + adminKey + `","accounting":"` + mode + `","models":[` +
				`{"name":"free","max_output_tokens":16,"backends":[{"url":"http://free/v1"}]},` +
				`{"name":"paid","max_output_tokens":16,"pricing":{"input":1,"output":1},"backends":[{"url":"http://paid/v1"}]}]}`
			s, tok := a14Server(t, raw, func(r *http.Request) (*http.Response, error) {
				return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
			})
			quota, _, err := s.keys.AddWith(Key{Name: "quota", DailyTokens: 1000})
			if err != nil {
				t.Fatal(err)
			}
			ask := func(token, model string) *httptest.ResponseRecorder {
				return a14Request(s, token, "/v1/chat/completions", `{"model":"`+model+`","messages":[{"role":"user","content":"hi"}]}`)
			}
			strict := mode == "strict"
			for _, c := range []struct {
				token, model string
				refused      bool
			}{{tok, "free", false}, {tok, "paid", strict}, {quota, "free", strict}} {
				w := ask(c.token, c.model)
				if refused := w.Code == 503 && strings.Contains(w.Body.String(), "accounting_degraded"); refused != c.refused || (!c.refused && w.Code != 200) {
					t.Fatalf("%s: %d %s", c.model, w.Code, w.Body)
				}
			}
			var st struct {
				Accounting struct {
					Degraded, Enforced bool
					Reasons            []string
				}
			}
			r := httptest.NewRequest("GET", "/admin/status", nil)
			r.Header.Set("Authorization", "Bearer "+adminKey)
			w := httptest.NewRecorder()
			s.routes().ServeHTTP(w, r)
			if json.Unmarshal(w.Body.Bytes(), &st) != nil || !st.Accounting.Degraded || st.Accounting.Enforced != strict || len(st.Accounting.Reasons) != 1 {
				t.Fatalf("status: %s", w.Body)
			}
			if !strict {
				return
			}
			r = httptest.NewRequest("POST", "/admin/accounting/ack", strings.NewReader("{}"))
			r.Header.Set("Authorization", "Bearer "+adminKey)
			w = httptest.NewRecorder()
			s.routes().ServeHTTP(w, r)
			if w.Code != 200 {
				t.Fatalf("ack: %d %s", w.Code, w.Body)
			}
			if w := ask(tok, "paid"); w.Code != 200 {
				t.Fatalf("after the ack: %d %s", w.Code, w.Body)
			}
		})
	}
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// /admin/status shows a time that was never set as null, not as year 1.
func TestAccountingStatusTimes(t *testing.T) {
	s, _ := a15Server(t, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, a15OK)
	status := func() map[string]any {
		r := httptest.NewRequest("GET", "/admin/status", nil)
		r.Header.Set("Authorization", "Bearer "+adminKey)
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		var st struct{ Accounting map[string]any }
		if err := json.Unmarshal(w.Body.Bytes(), &st); err != nil {
			t.Fatal(err)
		}
		return st.Accounting
	}
	if a := status(); a["since"] != nil || a["acknowledged_at"] != nil {
		t.Fatalf("nothing found or acknowledged: %v", a)
	}
	s.integrity.check(map[string]int64{"usage-2026-12.jsonl": 1}, 0, time.Now())
	if a := status(); a["since"] == nil || a["acknowledged_at"] != nil {
		t.Fatalf("found: %v", a)
	}
	s.integrity.ack(map[string]int64{"usage-2026-12.jsonl": 1}, time.Now())
	if a := status(); a["since"] != nil || a["acknowledged_at"] == nil {
		t.Fatalf("acknowledged: %v", a)
	}
}

func TestAccountingSetting(t *testing.T) {
	if _, err := parseConfig([]byte(`{"accounting":"hard","models":[]}`)); err == nil || !strings.Contains(err.Error(), "accounting") {
		t.Fatalf("%v", err)
	}
}
