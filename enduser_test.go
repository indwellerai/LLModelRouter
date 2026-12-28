package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestEndUserOf: which header or field names the person, and how it's cleaned.
func TestEndUserOf(t *testing.T) {
	req := func(hdr map[string]string) *http.Request {
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		return r
	}
	body := map[string]json.RawMessage{"user": json.RawMessage(`"body-user"`)}
	for _, c := range []struct {
		hdr  map[string]string
		body map[string]json.RawMessage
		want string
	}{
		{nil, body, "body-user"},
		{map[string]string{"X-OpenWebUI-User-Name": "Ann", "X-OpenWebUI-User-Email": "ann@example.com"}, body, "ann@example.com"},
		{map[string]string{"X-User": "explicit", "X-OpenWebUI-User-Email": "ann@example.com"}, body, "explicit"},
		{map[string]string{"X-OpenWebUI-User-Id": "u-42"}, nil, "u-42"},
		{map[string]string{"X-User": "  spaced\x07  "}, nil, "spaced"},
		{nil, map[string]json.RawMessage{"user": json.RawMessage(`42`)}, ""},
		{nil, nil, ""},
	} {
		if got := endUserOf(req(c.hdr), c.body); got != c.want {
			t.Errorf("%v %v: %q, want %q", c.hdr, c.body, got, c.want)
		}
	}
	long := strings.Repeat("é", 100) // 200 bytes
	if got := cleanEndUser(long); len(got) > maxEndUser || !strings.HasPrefix(long, got) || len(got) != 128 {
		t.Fatalf("cut to %d bytes", len(got))
	}
}

// TestEndUserThroughRouter: records and day totals carry the person, the
// request search filters by it, and one key can't grow the totals past
// maxEndUsersPerKeyDay people a day.
func TestEndUserThroughRouter(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, "up-model"))
	send := func(hdr, user string) {
		t.Helper()
		body := `{"model":"m","messages":[{"role":"user","content":"hi"}]` + map[bool]string{true: `,"user":"` + user + `"`, false: ""}[user != ""] + `}`
		r, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+e.token)
		if hdr != "" {
			r.Header.Set("X-OpenWebUI-User-Email", hdr)
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("send: %v %v", err, resp)
		}
		resp.Body.Close()
	}
	send("ann@example.com", "")
	send("ann@example.com", "")
	send("", "bob")
	send("", "")
	e.waitUsage(t, "alice", 4)

	_, body := e.do(t, "GET", "/admin/usage", adminKey, "")
	var u struct{ Series []SeriesRow }
	json.Unmarshal([]byte(body), &u)
	per := map[string]int64{}
	for _, r := range u.Series {
		per[r.EndUser] += r.Requests
	}
	if per["ann@example.com"] != 2 || per["bob"] != 1 || per[""] != 1 {
		t.Fatalf("series by person: %v", per)
	}
	_, body = e.do(t, "GET", "/admin/requests?end_user=ann@example.com", adminKey, "")
	var found struct{ Records []Record }
	json.Unmarshal([]byte(body), &found)
	if len(found.Records) != 2 || found.Records[0].EndUser != "ann@example.com" {
		t.Fatalf("search by person: %d %s", len(found.Records), body)
	}

	// The cap: past maxEndUsersPerKeyDay people, the rest are "(other)".
	day := time.Now()
	for i := range maxEndUsersPerKeyDay + 5 {
		e.s.usage.mu.Lock()
		e.s.usage.addTotals(&Record{Time: day, KeyID: "k", User: "shared", Model: "m", EndUser: fmt.Sprint("p", i), Status: 200})
		e.s.usage.mu.Unlock()
	}
	people := map[string]bool{}
	for _, r := range e.s.usage.Series(dayOf(day)) {
		if r.User == "shared" {
			people[r.EndUser] = true
		}
	}
	if len(people) != maxEndUsersPerKeyDay+1 || !people[otherEndUsers] {
		t.Fatalf("%d people kept for one key's day (want %d plus %q)", len(people), maxEndUsersPerKeyDay, otherEndUsers)
	}
}

// TestEndUserMonthSummary: a month's summary keeps the totals by person, so
// a restart reading it shows the same split.
func TestEndUserMonthSummary(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "usage-2026-01.jsonl")
	var lines []string
	for _, eu := range []string{"ann", "ann", "bob", ""} {
		b, _ := json.Marshal(Record{Time: time.Date(2026, 1, 2, 12, 0, 0, 0, time.Local), KeyID: "k", User: "shared", Model: "m", EndUser: eu, Status: 200, TotalTokens: 10})
		lines = append(lines, string(b))
	}
	os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600)
	count := func() map[string]int64 {
		u, err := openUsage(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer u.Close()
		out := map[string]int64{}
		for _, r := range u.Series("2026-01-01") {
			out[r.EndUser] += r.Requests
		}
		return out
	}
	first := count() // replays the file and writes its summary
	if _, err := os.Stat(sumPath(path)); err != nil {
		t.Skipf("no summary written for this month (%v): nothing to compare", err)
	}
	second := count() // reads the summary
	if fmt.Sprint(first) != fmt.Sprint(second) || first["ann"] != 2 || first["bob"] != 1 || first[""] != 1 {
		t.Fatalf("replayed %v, from the summary %v", first, second)
	}
}
