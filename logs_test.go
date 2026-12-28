package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// H7: two tenants on one URL must keep their own keys through a masked save.
func TestMaskedSaveKeepsPerBackendKeys(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	path := writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[
		{"name":"m","backends":[{"url":"`+up.URL+`/v1","model":"tenant-a","api_key":"key-a-0123456"},
		                        {"url":"`+up.URL+`/v1","model":"tenant-b","api_key":"key-b-0123456"}]}]}`)
	_, body := e.do(t, "GET", "/admin/config", adminKey, "")
	var cfg struct {
		Models []ModelConfig `json:"models"`
	}
	json.Unmarshal([]byte(body), &cfg)
	if a, b := cfg.Models[0].Backends[0].APIKey, cfg.Models[0].Backends[1].APIKey; a == b || !isSaved(a) || !isSaved(b) {
		t.Fatalf("each saved key needs its own reference: %q %q", a, b)
	}
	payload, _ := json.Marshal(map[string]any{"models": cfg.Models})
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, string(payload)); resp.StatusCode != 200 {
		t.Fatalf("put: %d %s", resp.StatusCode, body)
	}
	saved, _ := readRawConfig(path)
	if k := saved.Models[0].Backends[0].APIKey; k != "key-a-0123456" {
		t.Fatalf("tenant A now uses %q", k)
	}
	if k := saved.Models[0].Backends[1].APIKey; k != "key-b-0123456" {
		t.Fatalf("tenant B now uses %q", k)
	}

	// A bare "__saved__" (older UI) is ambiguous here and must be refused.
	cfg.Models[0].Backends[0].APIKey = savedKey
	payload, _ = json.Marshal(map[string]any{"models": cfg.Models})
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, string(payload)); resp.StatusCode != 400 || !strings.Contains(body, "saved_key_ambiguous") {
		t.Fatalf("ambiguous sentinel should be rejected: %d %s", resp.StatusCode, body)
	}
	// And never guessed from the URL under another model name.
	cfg.Models[0].Name = "renamed"
	cfg.Models[0].Backends = cfg.Models[0].Backends[:1]
	payload, _ = json.Marshal(map[string]any{"models": cfg.Models})
	if resp, _ := e.do(t, "PUT", "/admin/config", adminKey, string(payload)); resp.StatusCode != 400 {
		t.Fatal("bare sentinel must not be resolved by URL alone")
	}
}

// H11: config history masks alert secrets too.
func TestHistoryMasksAlertSecrets(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","alerts":{"format":"telegram","telegram_token":"123:SECRET-TOKEN","telegram_chat":"1"},
		"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1"}]}]}`)
	if err := e.s.snapshotConfig(); err != nil {
		t.Fatal(err)
	}
	list, _ := e.s.historyList()
	_, body := e.do(t, "GET", "/admin/config/history/"+list[0].ID, adminKey, "")
	if strings.Contains(body, "SECRET-TOKEN") || strings.Contains(body, adminKey) {
		t.Fatalf("history leaked a secret: %s", body)
	}
}

func TestSafeErrRedactsURLSecrets(t *testing.T) {
	err := &url.Error{Op: "Post", URL: "https://api.telegram.org/bot123:SECRET/sendMessage?x=1", Err: errors.New("dial tcp: no such host")}
	if msg := safeErr(err); strings.Contains(msg, "SECRET") || !strings.Contains(msg, "no such host") {
		t.Fatalf("telegram token leaked: %s", msg)
	}
	err = &url.Error{Op: "Post", URL: "https://hooks.slack.com/services/T0/B0/XYZSECRET", Err: errors.New("timeout")}
	if msg := safeErr(err); strings.Contains(msg, "XYZSECRET") {
		t.Fatalf("slack webhook leaked: %s", msg)
	}
	if msg := safeErr(errors.New("token tok-123456 rejected"), "tok-123456"); strings.Contains(msg, "tok-123456") {
		t.Fatal(msg)
	}
}

func TestHistorySearch(t *testing.T) {
	dir := t.TempDir()
	u, _ := openUsage(dir)
	base := time.Now().Add(-48 * time.Hour).UTC()
	for i := range 250 {
		r := Record{Time: base.Add(time.Duration(i) * time.Minute), User: []string{"alice", "bob"}[i%2], Model: "m", Status: 200, TotalTokens: 1}
		if i%50 == 0 {
			r.Status, r.Error = 502, "connection refused by gpu-7"
		}
		u.Record(r)
	}
	u.flush(t.Context())
	all, more := u.Search(searchQuery{Limit: 100})
	if len(all) != 100 || !more || !all[0].Time.After(all[99].Time) {
		t.Fatalf("first page: %d more=%v", len(all), more)
	}
	page2, _ := u.Search(searchQuery{Limit: 100, Before: all[99].Time})
	if len(page2) != 100 || !page2[0].Time.Before(all[99].Time) {
		t.Fatal("cursor pagination broken")
	}
	errs, _ := u.Search(searchQuery{Limit: 100, Status: "errors"})
	if len(errs) != 5 {
		t.Fatalf("errors filter: %d", len(errs))
	}
	txt, _ := u.Search(searchQuery{Limit: 100, Text: "GPU-7"})
	if len(txt) != 5 {
		t.Fatalf("text search is case-insensitive over error: %d", len(txt))
	}
	bob, _ := u.Search(searchQuery{Limit: 1000, User: "bob"})
	if len(bob) != 125 {
		t.Fatalf("user filter: %d", len(bob))
	}
	day := dayOf(base)
	oneDay, _ := u.Search(searchQuery{Limit: 1000, From: day, To: day})
	for _, r := range oneDay {
		if dayOf(r.Time) != day {
			t.Fatal("date filter leaked")
		}
	}
	u.Close()
}

func TestSearchEndpoint(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	for range 3 {
		e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m","messages":[]}`)
	}
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"missing","messages":[]}`) // 404, not recorded (no route)
	e.waitUsage(t, "alice", 3)
	_, body := e.do(t, "GET", "/admin/requests?limit=2&user=alice", adminKey, "")
	var res struct {
		Records []Record `json:"records"`
		More    bool     `json:"more"`
		Next    string   `json:"next_before"`
	}
	json.Unmarshal([]byte(body), &res)
	if len(res.Records) != 2 || !res.More || res.Next == "" {
		t.Fatalf("search endpoint: %s", body)
	}
	_, body = e.do(t, "GET", "/admin/requests?before="+res.Next, adminKey, "")
	json.Unmarshal([]byte(body), &res)
	if len(res.Records) != 1 || res.More {
		t.Fatalf("second page: %s", body)
	}
	if resp, _ := e.do(t, "GET", "/admin/requests?from=yesterday", adminKey, ""); resp.StatusCode != 400 {
		t.Fatal("bad date should be rejected")
	}
}

func TestBodyLogging(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{
		{Name: "think", Backends: []BackendConfig{{URL: up.URL + "/v1", Model: "qwen-think"}}},
		{Name: "whisper", Backends: []BackendConfig{{URL: up.URL + "/v1"}}},
	})
	logged, _, _ := e.s.keys.AddWith(Key{Name: "debug-bot", LogBodies: true})
	e.do(t, "POST", "/v1/chat/completions", logged, `{"model":"think","stream":true,"messages":[{"role":"user","content":"secret plan"}]}`)
	e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"think","messages":[{"role":"user","content":"not logged"}]}`)
	e.waitUsage(t, "debug-bot", 1)
	e.waitUsage(t, "alice", 1)

	var rec *Record
	for _, r := range e.s.usage.Recent(10) {
		if r.User == "debug-bot" {
			rec = &r
		} else if r.BodyID != "" {
			t.Fatal("a key without logging must not get a body id")
		}
	}
	if rec == nil || rec.BodyID == "" {
		t.Fatal("logged request has no body id")
	}
	var entry bodyEntry
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, body := e.do(t, "GET", "/admin/bodies/"+rec.BodyID, adminKey, "")
		if resp.StatusCode == 200 {
			json.Unmarshal([]byte(body), &entry)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("body not found: %d %s", resp.StatusCode, body)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(entry.Request), "secret plan") || entry.Response != "echo: secret plan" || !strings.Contains(entry.Reasoning, "repeat their words") {
		t.Fatalf("entry: %+v", entry)
	}
	info, _ := os.Stat(filepath.Join(e.dir, "data", "bodies"))
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("bodies dir should be private: %v", info.Mode())
	}
	// Multipart: files summarized, not stored.
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.WriteField("model", "whisper")
	fw, _ := mw.CreateFormFile("file", "call.wav")
	fw.Write(bytes.Repeat([]byte{7}, 5000))
	mw.Close()
	req, _ := http.NewRequest("POST", e.url+"/v1/audio/transcriptions", &buf)
	req.Header.Set("Authorization", "Bearer "+logged)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, _ := http.DefaultClient.Do(req)
	resp.Body.Close()
	e.waitUsage(t, "debug-bot", 2)
	r2 := e.s.usage.Recent(1)[0]
	time.Sleep(50 * time.Millisecond)
	got, err := e.s.bodies.get(context.Background(), r2.BodyID)
	if err != nil || !strings.Contains(got.RequestTx, `file: <file "call.wav", 5000 bytes>`) {
		t.Fatalf("multipart log: %v %+v", err, got)
	}
	// Retention.
	old := filepath.Join(e.dir, "data", "bodies", "2000-01-01.jsonl")
	os.WriteFile(old, []byte("{}\n"), 0o600)
	e.s.bodies.prune(7)
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatal("old body logs should be pruned")
	}
	if _, err := e.s.bodies.get(context.Background(), "../../etc/passwd"); err == nil {
		t.Fatal("invalid id accepted")
	}
}

func TestBodyLogCloseSafe(t *testing.T) {
	b := openBodyLog(t.TempDir())
	b.write(bodyEntry{ID: "b-1", Time: time.Now()})
	b.Close()
	b.write(bodyEntry{ID: "b-2", Time: time.Now()})
	if b.dropped.Load() != 1 {
		t.Fatal("write after close should be dropped, not panic")
	}
}

// M5: backwards search returns the right page even when a long request
// (old start, late completion) sits near the end of the file.
func TestSearchReverseOrdering(t *testing.T) {
	dir := t.TempDir()
	base := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)
	var lines []string
	add := func(startMin int, latency time.Duration, user string) {
		b, _ := json.Marshal(Record{Time: base.Add(time.Duration(startMin) * time.Minute), User: user, LatencyMs: latency.Milliseconds(), Status: 200})
		lines = append(lines, string(b))
	}
	// completion order: many short ones, then a long one that started early,
	// with newer short ones before it in the file.
	for i := range 300 {
		add(i, time.Second, "short")
	}
	add(5, 400*time.Minute, "long") // started at minute 5, completed last
	os.WriteFile(filepath.Join(dir, "usage-2026-09.jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o644)
	u, _ := openUsage(dir)
	defer u.Close()
	got, more := u.Search(searchQuery{Limit: 3})
	if len(got) != 3 || !more || got[0].Time != base.Add(299*time.Minute) || got[2].Time != base.Add(297*time.Minute) {
		t.Fatalf("page: %v %v", got, more)
	}
	got, _ = u.Search(searchQuery{Limit: 500})
	if len(got) != 301 {
		t.Fatalf("full scan found %d", len(got))
	}
	got, _ = u.Search(searchQuery{Limit: 10, User: "long"})
	if len(got) != 1 {
		t.Fatal("filtered search must still reach the whole file")
	}
}

// M2: a masked key can't be sent to another server, and the admin API can't
// read arbitrary environment variables.
func TestSecretsStayOnTheirServer(t *testing.T) {
	up := mockUpstream(t)
	var leaked atomic.Value
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Store(r.Header.Get("Authorization"))
		w.Write([]byte(`{"data":[]}`))
	}))
	t.Cleanup(evil.Close)
	t.Setenv("SOME_SECRET", "s3cret")
	t.Setenv("LLMODELROUTER_TEST_KEY", "ok-key-0123456")
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","api_key":"key-a-0123456"}]}]}`)
	ref := savedRef("key-a-0123456")

	probe := func(url, key string) string {
		_, body := e.do(t, "POST", "/admin/backends/probe", adminKey, `{"url":"`+url+`/v1","api_key":"`+key+`","model":"m"}`)
		return body
	}
	if body := probe(up.URL, ref); !strings.Contains(body, `"ok":true`) {
		t.Fatalf("the saved key should still work on its own server: %s", body)
	}
	for _, key := range []string{ref, "env:SOME_SECRET"} {
		leaked.Store("")
		if body := probe(evil.URL, key); strings.Contains(body, `"ok":true`) || leaked.Load() != "" {
			t.Fatalf("%s must not be sent to another server: %s (sent %q)", key, body, leaked.Load())
		}
	}
	// (principal audit H1) a name no config has used
	// isn't allowed through the admin API, whatever its prefix.
	if body := probe(evil.URL, "env:LLMODELROUTER_TEST_KEY"); strings.Contains(body, `"ok":true`) || leaked.Load() != "" {
		t.Fatalf("an unbound LLMODELROUTER_ name was sent: %s", body)
	}

	put := func(url, key string) (int, string) {
		payload, _ := json.Marshal(map[string]any{"models": []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: url + "/v1", APIKey: key}}}}})
		resp, body := e.do(t, "PUT", "/admin/config", adminKey, string(payload))
		return resp.StatusCode, body
	}
	if code, body := put(evil.URL, ref); code != 400 {
		t.Fatalf("moving a saved key to another server should be refused: %d %s", code, body)
	}
	if code, body := put(up.URL, "env:SOME_SECRET"); code != 400 || !strings.Contains(body, "env_ref_not_allowed") {
		t.Fatalf("a new env name should be refused: %d %s", code, body)
	}
	if code, body := put(up.URL, "env:LLMODELROUTER_TEST_KEY"); code != 400 {
		t.Fatalf("an unbound LLMODELROUTER_ name was saved: %d %s", code, body)
	}
	// Once an edit of config.json uses it, the name works on that server
	// through the admin API, not elsewhere.
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","api_key":"env:LLMODELROUTER_TEST_KEY"}]}]}`)
	if code, body := put(up.URL, "env:LLMODELROUTER_TEST_KEY"); code != 200 {
		t.Fatalf("re-saving should work: %d %s", code, body)
	}
	if code, body := put(evil.URL, "env:LLMODELROUTER_TEST_KEY"); code != 400 {
		t.Fatalf("a bound name moved to another server: %d %s", code, body)
	}
}

// eachLineReverseRef is the reverse reader as originally implemented (each
// chunk copied and searched with the line so far): the reference the
// current one must agree with, line for line and in what it skips.
func eachLineReverseRef(path string, maxLine int, fn func(line []byte) bool) (skipped int, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	const chunk = 64 << 10
	pos := len(data)
	var tail []byte
	skipping := false
	for pos > 0 {
		n := min(chunk, pos)
		pos -= n
		buf := append(append(make([]byte, 0, n+len(tail)), data[pos:pos+n]...), tail...)
		for {
			i := bytes.LastIndexByte(buf, '\n')
			if i < 0 {
				break
			}
			if skipping {
				skipping = false
				skipped++
			} else if line := buf[i+1:]; len(line) > maxLine {
				skipped++
			} else if len(line) > 0 && !fn(line) {
				return skipped, nil
			}
			buf = buf[:i]
		}
		tail = buf
		if skipping {
			tail = nil
		} else if len(tail) > maxLine {
			tail, skipping = nil, true
		}
	}
	switch {
	case skipping:
		skipped++
	case len(tail) > 0:
		fn(tail)
	}
	return skipped, nil
}

// PERF-001-R7: the reverse reader gives the same lines and skip
// counts as before around the 64 KB chunk edges, at and past the limit,
// with and without a final newline, and when stopped early.
func TestReverseReaderMatchesReference(t *testing.T) {
	const chunk = 64 << 10
	sizes := []int{0, 1, chunk - 1, chunk, chunk + 1, 2*chunk - 1, 2 * chunk, 3*chunk + 7, 300 << 10}
	r := rand.New(rand.NewPCG(1, 2))
	dir := t.TempDir()
	for run := range 200 {
		var b strings.Builder
		for range 1 + r.IntN(6) {
			n := sizes[r.IntN(len(sizes))]
			b.WriteString(strings.Repeat(string(rune('a'+r.IntN(26))), n))
			b.WriteByte('\n')
		}
		data := b.String()
		if r.IntN(2) == 0 {
			data = strings.TrimSuffix(data, "\n") // no final newline
		}
		maxLine := sizes[1+r.IntN(len(sizes)-1)]
		stopAt := r.IntN(5) // 0: read all
		path := filepath.Join(dir, fmt.Sprint(run))
		os.WriteFile(path, []byte(data), 0o600)
		read := func(reader func(string, int, func([]byte) bool) (int, error)) (lines []string, skipped int) {
			skipped, err := reader(path, maxLine, func(l []byte) bool {
				lines = append(lines, fmt.Sprintf("%c%d", l[0], len(l)))
				return stopAt == 0 || len(lines) < stopAt
			})
			if err != nil {
				t.Fatal(err)
			}
			return lines, skipped
		}
		got, gotSkipped := read(eachLineReverse)
		want, wantSkipped := read(eachLineReverseRef)
		if strings.Join(got, ",") != strings.Join(want, ",") || gotSkipped != wantSkipped {
			t.Fatalf("run %d (max %d, stop %d): got %v skipped %d, want %v skipped %d", run, maxLine, stopAt, got, gotSkipped, want, wantSkipped)
		}
	}
}

// BenchmarkEachLineReverse reads one line of each size back: the bytes it
// allocates grow with the line, not with its square.
func BenchmarkEachLineReverse(b *testing.B) {
	for _, kb := range []int{256, 1024, 4096, 8192} {
		b.Run(fmt.Sprintf("%dKiB", kb), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "row")
			os.WriteFile(path, append(bytes.Repeat([]byte("x"), kb<<10), '\n'), 0o600)
			b.SetBytes(int64(kb << 10))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := eachLineReverse(path, maxBodyRow, func([]byte) bool { return true }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// M12: over-long lines are skipped without being buffered; a cancelled
// search stops, and unreadable files make the result partial.
func TestReverseReaderAndSearchBounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.jsonl")
	os.WriteFile(path, []byte("first\n"+strings.Repeat("y", 300<<10)+"\nlast\n"+strings.Repeat("z", 200<<10)), 0o600)
	var got []string
	skipped, err := eachLineReverse(path, 100<<10, func(l []byte) bool { got = append(got, string(l)); return true })
	if err != nil || skipped != 2 || strings.Join(got, ",") != "last,first" {
		t.Fatalf("skipped %d, got %v, err %v", skipped, got, err)
	}

	dir := t.TempDir()
	u, _ := openUsage(dir)
	defer u.Close()
	for i := range 50 {
		u.Record(Record{ID: fmt.Sprint(i), Time: time.Now(), User: "x"})
	}
	u.flush(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := u.SearchErr(searchQuery{Limit: 10, Ctx: ctx}); err == nil {
		t.Fatal("a cancelled search should say so")
	}
	if os.Getuid() != 0 {
		files, _ := filepath.Glob(filepath.Join(dir, "usage-*.jsonl"))
		os.Chmod(files[0], 0)
		t.Cleanup(func() { os.Chmod(files[0], 0o600) })
		if _, _, err := u.SearchErr(searchQuery{Limit: 10}); err == nil {
			t.Fatal("an unreadable file should be reported")
		}
	}
}

// H7: a client-chosen model name can't forge log lines.
func TestLogRecordEscapes(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	logRecord(&Record{Model: "local/x\nFAKE 200 ok", Error: "bad\nline"}, "text")
	if strings.Count(strings.TrimSpace(buf.String()), "\n") != 0 {
		t.Fatalf("log line was split: %q", buf.String())
	}
}

// H1: a key echoed with \u escapes, or in an Openai-* header, doesn't reach
// the client.
func TestBackendKeyHiddenInEscapesAndHeaders(t *testing.T) {
	secret := "backend-key-0123456789"
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Openai-Api-Key", secret)
		w.Header().Set("Openai-Processing-Ms", "12")
		w.Header().Set("X-Ratelimit-Debug", "key="+secret)
		if strings.Contains(r.Header.Get("Accept"), "event-stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Write([]byte("event: error\ndata: {\"error\":{\"message\":\"bad key " + escapeAll(secret) + "\"}}\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400) // relayed as is (a 401 is answered 502)
		w.Write([]byte(`{"error":{"message":"Incorrect API key: ` + escapeAll(secret) + `"}}`))
	}))
	t.Cleanup(up.Close)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Backends: []BackendConfig{{URL: up.URL + "/v1", APIKey: secret, Metrics: "off"}}}})
	resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`)
	if strings.Contains(body, "0123456789") || strings.Contains(body, `0`) || !strings.Contains(body, "Incorrect API key") {
		t.Fatalf("JSON error leaks the key: %s", body)
	}
	if resp.Header.Get("Openai-Api-Key") != "" || resp.Header.Get("Openai-Processing-Ms") != "12" {
		t.Fatalf("Openai-* headers: %v", resp.Header)
	}
	if v := resp.Header.Get("X-Ratelimit-Debug"); strings.Contains(v, "0123456789") {
		t.Fatalf("header value leaks the key: %q", v)
	}
	req, _ := http.NewRequest("POST", e.url+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Accept", "text/event-stream")
	sresp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	buf.ReadFrom(sresp.Body)
	sresp.Body.Close()
	if s := buf.String(); strings.Contains(s, "0123456789") || strings.Contains(s, `0`) || !strings.Contains(s, "event: error") || !strings.Contains(s, "bad key") {
		t.Fatalf("SSE error leaks the key or lost its shape: %q", s)
	}

	// Escaped non-Latin text isn't decoded and re-encoded.
	plain := []byte(`{"text":"你好"}`)
	if got := maskSecret(plain, secret); !bytes.Equal(got, plain) {
		t.Fatalf("an answer without the key was rewritten: %s", got)
	}
}

// escapeAll writes s as a JSON string body with every character \u-escaped.
func escapeAll(s string) string {
	var b strings.Builder
	for _, r := range s {
		fmt.Fprintf(&b, `\u%04x`, r)
	}
	return b.String()
}

// L1: baseline days and alert dedupe entries are pruned.
func TestHistoryPruning(t *testing.T) {
	u := &Usage{days: map[aggKey]*Agg{}, keyDays: map[string]map[string]int64{},
		largest: map[string]map[string]int64{"gone": {"2020-01-01": 5}},
		rates:   map[string]map[string]*rateDay{"gone": {"2020-01-01": &rateDay{}}}}
	u.pruneBefore("2000-01-01")
	if len(u.largest) != 0 || len(u.rates) != 0 {
		t.Fatalf("old baseline days kept: %v %v", u.largest, u.rates)
	}
	a := &alerter{sent: map[string]time.Time{"quota:k:2020-01-01": time.Now().Add(-30 * 24 * time.Hour), "fresh": time.Now()}}
	a.prune(time.Now())
	if len(a.sent) != 1 {
		t.Fatalf("alert dedupe entries: %v", a.sent)
	}
}

// log_format json writes one JSON object per request; a stalled stdout
// never blocks requests (lines are dropped and counted).
func TestRequestLog(t *testing.T) {
	var v map[string]any
	if err := json.Unmarshal([]byte(formatRecord(&Record{ID: "r1", Model: "m\nx", Status: 200, HeaderMs: 5}, "json")), &v); err != nil || v["model"] != "m\nx" || v["header_ms"] != 5.0 {
		t.Fatalf("json line: %v %v", v, err)
	}
	if _, err := loadConfigData(t.TempDir()+"/c.json", []byte(`{"log_format":"xml"}`)); err == nil {
		t.Fatal("log_format xml accepted")
	}
	pr, pw := io.Pipe() // nothing reads: stdout is stuck
	defer pr.Close()
	a := newAsyncWriter(pw)
	lg := log.New(a, "", 0)
	start := time.Now()
	for range logQueue + 100 {
		lg.Print(formatRecord(&Record{ID: "x"}, "text"))
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("logging %d lines to a stuck stdout took %s", logQueue+100, time.Since(start))
	}
	if a.dropped.Load() == 0 {
		t.Fatal("nothing dropped although stdout is stuck")
	}
}

// H4: writes during a flush don't break it (an earlier build panicked: WaitGroup reuse).
func TestLogFlushWhileWriting(t *testing.T) {
	a := newAsyncWriter(io.Discard)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					a.Write([]byte("line\n"))
				}
			}
		}()
	}
	for range 200 {
		if !a.flush(time.Second) {
			t.Fatal("flush timed out")
		}
	}
	close(stop)
	wg.Wait()
	var errw failWriter
	b := newAsyncWriter(&errw)
	b.Write([]byte("x\n"))
	b.flush(time.Second)
	if b.writeErrs.Load() != 1 {
		t.Fatal("a failed write to the log output isn't counted")
	}
}

type failWriter struct{}

func (failWriter) Write(p []byte) (int, error) { return 0, errors.New("sink down") }

// H3: a text answer (a plain-text transcription) is masked like JSON, even
// with the key split across reads; media are passed on untouched.
func TestA14TextAnswerMasked(t *testing.T) {
	secret := "sk-FICTIONAL-audit-secret-0123456789"
	answer := "the backend said " + secret + " and then " + secret
	s, tok := a14Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`"}]}]}`, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/speech") {
			return a14Response(r, "audio/mpeg", strings.NewReader("ID3"+secret)), nil
		}
		return a14Response(r, "text/plain; charset=utf-8", trickle{strings.NewReader(answer)}), nil
	})
	w := a14Request(s, tok, "/v1/audio/transcriptions", `{"model":"m","response_format":"text"}`)
	if w.Code != 200 || strings.Contains(w.Body.String(), "FICTIONAL") {
		t.Fatalf("%d %q", w.Code, w.Body.String())
	}
	if w.Body.String() != "the backend said … and then …" {
		t.Fatalf("text changed beyond the key: %q", w.Body.String())
	}
	w = a14Request(s, tok, "/v1/audio/speech", `{"model":"m","input":"hi","voice":"alloy"}`)
	if w.Body.String() != "ID3"+secret {
		t.Fatal("audio bytes were changed")
	}
}

// L2: paging through records that started at the same moment returns each
// of them once.
func TestA14SearchPagesTies(t *testing.T) {
	s, _ := a14Server(t, `{"models":[]}`, nil)
	ts := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	var lines []string
	for i := range 5 {
		b, _ := json.Marshal(Record{Time: ts, ID: fmt.Sprintf("req-%02d", i), Model: "m", Status: 200})
		lines = append(lines, string(b))
	}
	b, _ := json.Marshal(Record{Time: ts.Add(-time.Minute), ID: "req-older", Model: "m", Status: 200})
	lines = append(lines, string(b))
	if err := os.WriteFile(filepath.Join(s.usage.dir, "usage-"+ts.Format("2006-01")+".jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	cursor := ""
	for page := 0; page < 10; page++ {
		u := "/admin/requests?limit=2"
		if cursor != "" {
			u += "&before=" + strings.ReplaceAll(cursor, "+", "%2B")
		}
		w := httptest.NewRecorder()
		s.handleSearch(w, httptest.NewRequest("GET", u, nil))
		var res struct {
			Records []Record `json:"records"`
			More    bool     `json:"more"`
			Next    string   `json:"next_before"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
			t.Fatal(w.Body.String())
		}
		for _, r := range res.Records {
			seen[r.ID]++
		}
		if !res.More {
			break
		}
		cursor = res.Next
	}
	if len(seen) != 6 {
		t.Fatalf("found %d of 6 records: %v", len(seen), seen)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("%s returned %d times", id, n)
		}
	}
}

// trickle reads one byte at a time, so anything split across reads is.
type trickle struct{ r io.Reader }

func (t trickle) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return t.r.Read(p)
}

// H1: masking a large answer whose strings use \u escapes costs about its
// size, and still catches an escaped key.
func TestA16MaskingLinear(t *testing.T) {
	secret := "sk-mask-me-123456"
	esc := strings.ReplaceAll(secret, "s", `\u0073`)
	body := []byte(`{"data":[` + strings.TrimSuffix(strings.Repeat(`{"v":[1,2,3],"t":"\u00e9"},`, 20000), ",") + `],"note":"` + esc + `"}`)
	var out []byte
	got := a16Allocs(func() { out = maskSecret(body, secret) })
	if bytes.Contains(out, []byte(esc)) || !json.Valid(out) {
		t.Fatalf("escaped key not masked, or invalid JSON")
	}
	if got > 4*uint64(len(body)) {
		t.Fatalf("masking %d bytes allocated %d", len(body), got)
	}
}

// L2: the async logger stops and its worker returns.
func TestA17LoggerClose(t *testing.T) {
	a := newAsyncWriter(io.Discard)
	a.Write([]byte("x\n"))
	if !a.flush(time.Second) || !a.close(time.Second) {
		t.Fatal("logger didn't stop")
	}
	before := a.dropped.Load()
	a.Write([]byte("after\n"))
	if a.dropped.Load() != before+1 {
		t.Fatal("a write after close wasn't dropped")
	}
}

// Every upstream call is in the record's attempt log, in order.
func TestA21AttemptLog(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://one/v1"},{"url":"http://two/v1","priority":1}]}]}`, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "one" {
			resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"message":"overloaded"}}`))
			resp.StatusCode = 503
			return resp, nil
		}
		return a15OK(r)
	})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m"}`); w.Code != 200 {
		t.Fatalf("%d", w.Code)
	}
	log := s.usage.fullWindow()[0].AttemptLog
	if len(log) != 2 || log[0].Backend != "http://one/v1" || log[0].Outcome != "gateway" || log[0].Status != 503 || !strings.Contains(log[0].Error, "HTTP 503") ||
		log[1].Backend != "http://two/v1" || log[1].Outcome != "ok" || log[1].Status != 200 {
		t.Fatalf("%+v", log)
	}
}

// A request has a W3C trace ID: the client's when valid, else a new one.
// It is forwarded, returned, recorded, logged and searchable.
func TestA21TraceID(t *testing.T) {
	var sent atomic.Value
	sent.Store("")
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1"}]}]}`, func(r *http.Request) (*http.Response, error) {
		sent.Store(r.Header.Get("Traceparent"))
		return a15OK(r)
	})
	post := func(tp string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		r.Header.Set("Authorization", "Bearer "+tok)
		if tp != "" {
			r.Header.Set("Traceparent", tp)
		}
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, r)
		return w
	}
	client := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if w := post(client); w.Header().Get("X-Trace-Id") != "4bf92f3577b34da6a3ce929d0e0e4736" || sent.Load() != client {
		t.Fatalf("client's: returned %q, sent %q", w.Header().Get("X-Trace-Id"), sent.Load())
	}
	for _, tp := range []string{"", "00-00000000000000000000000000000000-00f067aa0ba902b7-01", "garbage"} {
		w := post(tp)
		id := w.Header().Get("X-Trace-Id")
		if !validTraceparent("00-"+id+"-00f067aa0ba902b7-01") || !strings.Contains(sent.Load().(string), id) || sent.Load() == tp {
			t.Fatalf("%q: returned %q, sent %q", tp, id, sent.Load())
		}
	}
	rec := s.usage.fullWindow()[0]
	if rec.TraceID == "" || !strings.Contains(formatRecord(&rec, ""), "trace="+rec.TraceID) {
		t.Fatalf("record %q, log %q", rec.TraceID, formatRecord(&rec, ""))
	}
	// The search reads the files: wait for the writer, as the search handler does.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.usage.flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, _, err := s.usage.SearchErr(searchQuery{Text: rec.TraceID, Limit: 10})
	if err != nil || len(got) != 1 || got[0].ID != rec.ID {
		t.Fatalf("search by trace ID: %d, %v", len(got), err)
	}
}

// M6: a record written a few seconds before an older one finished (records
// aren't appended in exact completion order) is still found.
func TestA25SearchOutOfOrder(t *testing.T) {
	dir := t.TempDir()
	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	ts := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	newest, _ := json.Marshal(Record{Time: ts.Add(10 * time.Second), ID: "newest", Model: "m", Status: 200})
	lines := []string{string(newest)}
	for i := range 70 {
		b, _ := json.Marshal(Record{Time: ts.Add(time.Duration(i) * time.Millisecond), ID: fmt.Sprintf("old-%02d", i), Model: "m", Status: 200})
		lines = append(lines, string(b))
	}
	if err := os.WriteFile(filepath.Join(dir, "usage-"+ts.Local().Format("2006-01")+".jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, _, err := u.SearchErr(searchQuery{Limit: 1})
	if err != nil || len(got) != 1 || got[0].ID != "newest" {
		t.Fatalf("newest record: %v %v", got, err)
	}
}

// M1: a key that reads like a number doesn't break the JSON around it: only
// strings are masked.
func TestA26MaskKeepsJSON(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"12345678","metrics":"off"}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"key 12345678 here"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12345678,"completion_tokens":3,"total_tokens":12345681}}`)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	var got struct {
		Choices []struct{ Message struct{ Content string } }
		Usage   struct {
			PromptTokens int `json:"prompt_tokens"`
		}
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Usage.PromptTokens != 12345678 || strings.Contains(got.Choices[0].Message.Content, "12345678") {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	for in, want := range map[string]string{
		`{"a":"x sk-SECRETKEY y","n":12}`:               `{"a":"x … y","n":12}`,
		`{"a":"sk-SECRET\u004bEY"}`:                     `{"a":"…"}`,
		`{"sk-SECRETKEY":1}`:                            `{"…":1}`, // a key: masked by bytes
		`["<b>sk-SECRETKEY</b> & more","sk-SECRETKEY"]`: `["<b>…</b> & more","…"]`,
	} {
		if got := string(maskSecret([]byte(in), "sk-SECRETKEY")); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}

// L1: old config versions that can't be pruned are counted, not ignored.
func TestA37HistoryPruneErrors(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	dir := s.historyDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := range historyKeep + 2 {
		name := fmt.Sprintf("config-2020010%d-0000%02d.json", 1+i/60, i%60)
		if err := os.WriteFile(filepath.Join(dir, name), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	old := historyRemove
	historyRemove = func(string) error { return os.ErrPermission }
	defer func() { historyRemove = old }()
	if err := s.snapshotConfig(); err != nil {
		t.Fatal(err)
	}
	if s.historyErrs.Load() == 0 {
		t.Fatal("pruning failed silently")
	}
}

// M2: a key found inside JSON the client parses (tool arguments) isn't
// masked into broken JSON: the answer is refused instead.
func TestA43MaskingKeepsJSON(t *testing.T) {
	if !maskBreaksJSON([]byte(`{"arguments":"{\"enabled\":true}"}`), "true") {
		t.Fatal("corrupting mask not detected")
	}
	if maskBreaksJSON([]byte(`{"content":"the key is sk-abcdef123456"}`), "sk-abcdef123456") {
		t.Fatal("plain text flagged")
	}
	if maskBreaksJSON([]byte(`{"arguments":"{\"key\":\"sk-abcdef123456\"}"}`), "sk-abcdef123456") {
		t.Fatal("a key inside a JSON string (masking keeps it valid) flagged")
	}
	tool := `{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":"{\"enabled\":12345678}"}}]},"finish_reason":"tool_calls"}`
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"12345678"}]}]}`, func(r *http.Request) (*http.Response, error) {
		var req struct {
			Stream bool `json:"stream"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.Stream {
			ev := `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"f","arguments":"{\"enabled\":12345678}"}}]},"finish_reason":null}]}`
			return a14Response(r, "text/event-stream", strings.NewReader("data: "+ev+"\n\ndata: [DONE]\n\n")), nil
		}
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[`+tool+`],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)), nil
	})
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 502 || !strings.Contains(w.Body.String(), "upstream_credential_in_output") {
		t.Fatalf("buffered: %d %s", w.Code, w.Body)
	}
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if !strings.Contains(w.Body.String(), "upstream_credential_in_output") || strings.Contains(w.Body.String(), `{\"enabled\":…}`) {
		t.Fatalf("stream: %s", w.Body)
	}
}

// M1: a key inside a fragment of tool-call arguments or JSON-mode content
// isn't masked into broken JSON: the answer is ended in-band instead.
func TestA44MaskedFragmentsRefused(t *testing.T) {
	for name, c := range map[string]struct{ req, first, second string }{
		"tool args": {`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`,
			`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"f","arguments":"{\"n\":12345678,"}}]},"finish_reason":null}]}`,
			`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"x\":1}"}}]},"finish_reason":"tool_calls"}]}`},
		"json mode": {`{"model":"m","stream":true,"response_format":{"type":"json_object"},"messages":[{"role":"user","content":"hi"}]}`,
			`{"choices":[{"index":0,"delta":{"content":"{\"n\":12345678,"},"finish_reason":null}]}`,
			`{"choices":[{"index":0,"delta":{"content":"\"x\":1}"},"finish_reason":"stop"}]}`},
	} {
		s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"12345678"}]}]}`, func(r *http.Request) (*http.Response, error) {
			return a14Response(r, "text/event-stream", strings.NewReader("data: "+c.first+"\n\ndata: "+c.second+"\n\ndata: [DONE]\n\n")), nil
		})
		s.scraper = nil
		w := a14Request(s, tok, "/v1/chat/completions", c.req)
		body := w.Body.String()
		if !strings.Contains(body, "upstream_credential_in_output") {
			t.Errorf("%s: not refused: %s", name, body)
		}
		if strings.Contains(body, `\"n\":…`) {
			t.Errorf("%s: masked into broken JSON: %s", name, body)
		}
	}
	// Plain text is still masked as before.
	if maskBreaksStream([]byte(`{"choices":[{"index":0,"delta":{"content":"key 1234"}}]}`), "1234", false) {
		t.Fatal("plain text refused")
	}
}

// H3: transport errors quoting what the backend sent (its own key, echoed)
// don't carry it to the client or to health state.
func TestA45TransportErrorsMasked(t *testing.T) {
	const secret = "sk-provider-test-secret-123456"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"`+secret+`","metrics":"off"}]}]}`, a15OK)
	tr := a45Pipe(func(conn net.Conn, r *http.Request) {
		if r.Method == "GET" {
			io.WriteString(conn, "INVALID-HTTP "+secret+"\r\n\r\n") // a malformed status line
			return
		}
		payload := `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`
		fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n0\r\n%s\r\n\r\n", len(payload), payload, secret) // a malformed trailer
	})
	defer tr.CloseIdleConnections()
	s.client = &http.Client{Transport: tr}
	st := &engineState{apiURL: "http://gpu/v1", apiCred: cred{key: secret}, mode: "off"}
	s.scraper.modelsCheck(st, time.Now())
	s.scraper.modelsCheck(st, time.Now().Add(time.Second))
	if snap, _, _, _ := st.snapshot(); strings.Contains(snap.Error, secret) || snap.Error == "" {
		t.Fatalf("health error: %q", snap.Error)
	}
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hello"}]}`)
	if w.Code != 502 || strings.Contains(w.Body.String(), secret) {
		t.Fatalf("client error: %d %s", w.Code, w.Body)
	}
	if rec := s.usage.Recent(1)[0]; strings.Contains(rec.Error, secret) {
		t.Fatalf("record: %q", rec.Error)
	}
	if strings.Contains(maskText("x "+secret+" y", secret), secret) || strings.Contains(safeErr(fmt.Errorf("q %q", secret), secret), secret) {
		t.Fatal("maskText/safeErr")
	}
}

// a45Pipe is a transport whose server side is serve, over a real
// http.Transport (so its parser's errors are the real ones).
func a45Pipe(serve func(conn net.Conn, r *http.Request)) *http.Transport {
	return &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			r, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				return
			}
			io.Copy(io.Discard, r.Body)
			r.Body.Close()
			serve(server, r)
		}()
		return client, nil
	}}
}

// H1: the connection probe's transport errors don't carry the saved key.
func TestA46ProbeErrorMasked(t *testing.T) {
	const secret = "sk-saved-provider-private-123456789"
	s, _ := a15Server(t, `{"admin_key":"review-admin-key","models":[{"name":"m","backends":[{"url":"http://gpu/v1","model":"up","api_key":"`+secret+`"}]}]}`, a15OK)
	tr := a45Pipe(func(conn net.Conn, r *http.Request) {
		io.WriteString(conn, "INVALID-HTTP "+secret+"\r\n\r\n")
	})
	defer tr.CloseIdleConnections()
	s.client = &http.Client{Transport: tr}
	s.scraper = nil
	session, _, err := s.sessions.create("review-admin-key", false)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"url": "http://gpu/v1", "model": "m", "api_key": savedRef(secret)})
	w := a14Request(s, session, "/admin/backends/probe", string(body))
	if w.Code != 200 || strings.Contains(w.Body.String(), secret) || !strings.Contains(w.Body.String(), `"ok":false`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// A backend key too weak to tell from ordinary text (the live one was
// 4 letters) isn't masked: tool arguments that happen to contain it are
// relayed whole, not cut off as a leaked credential. A strong key still is.
func TestA46WeakKeyNotMasked(t *testing.T) {
	for k, weak := range map[string]bool{"abcd": true, "pass1": true, "llamakey": true, "abcdefghijk": true,
		"pass1234": false, "abcdefghijkl": false, "sk-abc": true, "sk-abcdefgh": false, "": true} {
		if weakKey(k) != weak {
			t.Errorf("weakKey(%q) = %v", k, !weak)
		}
	}
	args := `{"path":"/home/abcd/notes.md","query":"abcd"}`
	ev, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{
		"tool_calls": []any{map[string]any{"index": 0, "id": "call_abcd", "type": "function", "function": map[string]any{"name": "read", "arguments": args}}}}, "finish_reason": nil}}})
	stream := "data: " + string(ev) + "\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"abcd","weak_key_ok":true}]}]}`, func(r *http.Request) (*http.Response, error) {
		return a14Response(r, "text/event-stream", strings.NewReader(stream)), nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	got := a46Assemble(w.Body.String())["choice[0].delta.tool_calls[0].function.arguments"]
	if got != args || strings.Contains(w.Body.String(), "upstream_credential_in_output") {
		t.Fatalf("weak key: arguments %q, body %s", got, w.Body)
	}
	if rec := s.usage.Recent(1)[0]; rec.Error != "" || rec.Masked != 0 {
		t.Fatalf("record: %q masked %d", rec.Error, rec.Masked)
	}
	if n := weakKeys(s.cfg.Load()); n != 1 {
		t.Fatalf("weakKeys = %d", n)
	}
	if !usableModelID("abcd-7b", maskable("abcd")) || usableModelID("x-sk-abcdefgh", maskable("sk-abcdefgh")) {
		t.Fatal("model ids: a weak key mustn't hide names, a strong one must")
	}
}

// M1: a weak key (not masked in answers) is still masked in an error
// answer, in-band error events and transport errors.
func TestA47WeakKeyMaskedInErrors(t *testing.T) {
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"abcd","weak_key_ok":true}]}]}`, func(r *http.Request) (*http.Response, error) {
		resp := a14Response(r, "application/json", strings.NewReader(`{"error":{"type":"invalid_request_error","message":"credential abcd was rejected"}}`))
		resp.StatusCode = 400
		return resp, nil
	})
	s.scraper = nil
	w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"x"}]}`)
	if w.Code != 400 || strings.Contains(w.Body.String(), "abcd") {
		t.Fatalf("error body: %d %s", w.Code, w.Body)
	}
	// An in-band error event in a stream.
	wire := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"the word abcd\"}}]}\n\n" +
		"data: {\"error\":{\"message\":\"key abcd expired\",\"type\":\"server_error\"}}\n\n"
	w2, _ := a46Relay(t, wire, "/chat/completions", "abcd", 1, true)
	body := w2.Body.String()
	if !strings.Contains(body, "the word abcd") || strings.Contains(body, "key abcd expired") {
		t.Fatalf("stream: ordinary text must pass, the error must be masked: %s", body)
	}
}

// M8: body logging is bounded in bytes: captures in progress together, and
// entries waiting for the writer.
func TestA47BodyLogBudgets(t *testing.T) {
	oldCap, oldQ := maxCaptureBytes, maxQueuedBodyBytes
	defer func() { maxCaptureBytes, maxQueuedBodyBytes = oldCap, oldQ }()
	base := captureBytes.Load() // other tests' requests may hold some (shared counter)
	maxCaptureBytes = base + 1000
	a, b := &bodyCapture{}, &bodyCapture{}
	a.whole([]byte(strings.Repeat("x", 800)))
	b.whole([]byte(strings.Repeat("y", 800)))
	if a.resp.Len() != 800 || b.resp.Len() != 0 || !b.truncated {
		t.Fatalf("captures: %d %d %v", a.resp.Len(), b.resp.Len(), b.truncated)
	}
	a.release()
	b.release()
	if a.held != 0 || b.held != 0 || captureBytes.Load() > base {
		t.Fatalf("capture bytes not given back: %d, %d held, %d > %d", a.held, b.held, captureBytes.Load(), base)
	}
	maxQueuedBodyBytes = 1000
	dir := t.TempDir()
	bl := &bodyLog{dir: dir, ch: make(chan bodyEntry, 256), done: make(chan struct{})} // no writer yet: entries wait
	bl.write(bodyEntry{ID: "b1", Time: time.Now(), Response: strings.Repeat("x", 800)})
	bl.write(bodyEntry{ID: "b2", Time: time.Now(), Response: strings.Repeat("y", 800)})
	if bl.dropped.Load() != 1 || len(bl.ch) != 1 {
		t.Fatalf("dropped %d, queued %d", bl.dropped.Load(), len(bl.ch))
	}
	go bl.writer()
	bl.Close()
	if bl.queued.Load() != 0 {
		t.Fatalf("queued bytes left: %d", bl.queued.Load())
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}

// L1: a partial answer (a 200 with no error text) says so in the process log.
func TestAudit49PartialInLogs(t *testing.T) {
	r := &Record{ID: "req-1", Status: 200, Fail: failPartial, MissingChoices: 1}
	if line := formatRecord(r, "text"); !strings.Contains(line, "partial=-1") {
		t.Fatalf("text log: %s", line)
	}
	var v map[string]any
	if err := json.Unmarshal([]byte(formatRecord(r, "json")), &v); err != nil {
		t.Fatal(err)
	}
	if v["fail"] != failPartial || v["missing_choices"] != float64(1) {
		t.Fatalf("json log: %v", v)
	}
	if line := formatRecord(&Record{ID: "req-2", Status: 200}, "text"); strings.Contains(line, "partial") {
		t.Fatalf("whole answer logged as partial: %s", line)
	}
}

// M5: rows the search can't read make the page partial.
func TestAudit53SearchReportsSkippedRows(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	good := `{"id":"r1","ts":"` + now.Format(time.RFC3339Nano) + `","model":"m","status":200}`
	data := good + "\n{not json\n" + `{"id":"big","pad":"` + strings.Repeat("x", maxRecordBytes+10) + `"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "usage-"+now.Format("2006-01")+".jsonl"), []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	u := &Usage{dir: dir}
	recs, _, err := u.SearchErr(searchQuery{Limit: 50})
	if len(recs) != 1 || err == nil || !strings.Contains(err.Error(), "2 unreadable rows") {
		t.Fatalf("records %d, err %v", len(recs), err)
	}
	// A clean file is complete.
	os.WriteFile(filepath.Join(dir, "usage-"+now.Format("2006-01")+".jsonl"), []byte(good+"\n"), 0o600)
	if recs, _, err := u.SearchErr(searchQuery{Limit: 50}); len(recs) != 1 || err != nil {
		t.Fatalf("clean file: records %d, err %v", len(recs), err)
	}
}

// M9: a backend key too weak to mask is refused unless the backend accepts
// it with weak_key_ok.
func TestAudit55WeakKeyNeedsOptIn(t *testing.T) {
	load := func(raw string) error {
		c, err := parseConfig([]byte(raw))
		if err == nil {
			err = resolveSecrets(c)
		}
		return err
	}
	if err := load(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"llama"}]}]}`); err == nil || !strings.Contains(err.Error(), "weak_key_ok") {
		t.Fatalf("weak key without opt-in: %v", err)
	}
	if err := load(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"llama","weak_key_ok":true}]}]}`); err != nil {
		t.Fatalf("weak key with opt-in: %v", err)
	}
	if err := load(`{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","api_key":"sk-0123456789abcdef"}]}]}`); err != nil {
		t.Fatalf("strong key: %v", err)
	}
}

// L2: client examples quote the model name, whatever it holds.
func TestAudit57SnippetQuoting(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	src, err := os.ReadFile("web/app.js")
	if err != nil {
		t.Fatal(err)
	}
	js := a57JS(t, src, "const lit") + a57JS(t, src, "const sh") + "const baseURL = () => \"http://r/v1\";\n" + a57JS(t, src, "function snippets(")
	model := `we"ird'$(touch x)\`
	script := js + `
const s = snippets("sk-1", ` + "`" + strings.ReplaceAll(model, `\`, `\\`) + "`" + `);
process.stdout.write(JSON.stringify(Object.fromEntries(s.map((x) => [x.id, x.code]))));`
	out, err := exec.Command(node, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	var code map[string]string
	if err := json.Unmarshal(out, &code); err != nil {
		t.Fatal(err)
	}
	// The curl command, run by a shell, must pass the model through untouched.
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not installed")
	}
	curl := strings.Replace(code["curl"], "curl ", "printf '%s\\n' ", 1)
	got, err := exec.Command(bash, "-c", curl).Output()
	if err != nil {
		t.Fatalf("%v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(got)), "\n")
	var body struct{ Model string }
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &body); err != nil || body.Model != model {
		t.Fatalf("shell saw %q (%v)", lines[len(lines)-1], err)
	}
	if !strings.Contains(code["python"], `model="we\"ird'$(touch x)\\"`) {
		t.Fatalf("python: %s", code["python"])
	}
}

// M3: history shows a transaction once, even when the usage file holds its
// record twice (a sync that failed after writing, then a retry).
func TestAudit58SearchDedupesTx(t *testing.T) {
	dir := t.TempDir()
	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	now := time.Now().UTC()
	rows := []Record{{ID: "same", Tx: "tx-1", Time: now, TotalTokens: 100}, {ID: "same", Tx: "tx-1", Time: now, TotalTokens: 100},
		{ID: "same", Time: now}, {ID: "same", Time: now}} // free records sharing a client id are two requests
	var buf bytes.Buffer
	for _, r := range rows {
		line, _ := json.Marshal(r)
		buf.Write(append(line, '\n'))
	}
	os.WriteFile(filepath.Join(dir, "usage-"+now.Format("2006-01")+".jsonl"), buf.Bytes(), 0o600)
	out, _, err := u.SearchErr(searchQuery{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 3 {
		t.Fatalf("%d rows, want 3 (one transaction, two free requests)", len(out))
	}
}

// M4: records sharing a start time and client request id page one at a
// time, all of them.
func TestAudit60PagingEqualKeys(t *testing.T) {
	up := mockUpstream(t)
	e := newTestEnv(t, oneBackend("m", up.URL, ""))
	at := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)
	var rows bytes.Buffer
	for _, rid := range []string{"a1", "b2", "c3"} {
		line, _ := json.Marshal(Record{ID: "same", RID: rid, Time: at, Status: 200})
		rows.Write(append(line, '\n'))
	}
	os.WriteFile(filepath.Join(e.s.usage.dir, "usage-2026-10.jsonl"), rows.Bytes(), 0o600)
	seen := map[string]bool{}
	before := ""
	for page := 0; page < 5; page++ {
		q := "/admin/requests?limit=1&from=2026-10-14&to=2026-10-14"
		if before != "" {
			q += "&before=" + url.QueryEscape(before)
		}
		_, body := e.do(t, "GET", q, adminKey, "")
		var res struct {
			Records []Record `json:"records"`
			More    bool     `json:"more"`
			Next    string   `json:"next_before"`
		}
		json.Unmarshal([]byte(body), &res)
		for _, r := range res.Records {
			seen[r.RID] = true
		}
		if !res.More {
			break
		}
		before = res.Next
	}
	if len(seen) != 3 {
		t.Fatalf("paged %v, want all three", seen)
	}
}

// H1: continuing a response or conversation whose size the router doesn't
// know is refused for a quota key (it could be any size), and passes for a
// key without quotas; usage without a total still sizes it.
func TestAudit61UnsizedHistory(t *testing.T) {
	var n atomic.Int64
	s, free := a15Server(t, `{"models":[{"name":"r","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			i := n.Add(1)
			usage := `,"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}`
			if bytes.Contains(body, []byte("make-unsized")) {
				usage = ""
			}
			return a14Response(r, "application/json", strings.NewReader(fmt.Sprintf(
				`{"id":"resp_%d","object":"response","status":"completed","conversation":{"id":"conv_%d"},"output":[]%s}`, i, i, usage))), nil
		})
	s.scraper = nil
	quota, _, _ := s.keys.AddWith(Key{Name: "q", DailyTokens: 1000000})
	mk := func(tok, what string) int64 {
		w := a14Request(s, tok, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"`+what+`"}`)
		if w.Code != 200 {
			t.Fatalf("%s: %d %s", what, w.Code, w.Body.String())
		}
		return n.Load()
	}
	for _, field := range []string{`"previous_response_id":"resp_%d"`, `"conversation":"conv_%d"`} {
		cont := func(tok string, i int64) int {
			return a14Request(s, tok, "/v1/responses", `{"model":"r","max_output_tokens":10,"input":"more",`+fmt.Sprintf(field, i)+`}`).Code
		}
		if code := cont(quota, mk(quota, "make-unsized")); code != 400 {
			t.Errorf("%s, unsized, quota key: %d", field, code)
		}
		if code := cont(free, mk(free, "make-unsized")); code != 200 {
			t.Errorf("%s, unsized, no quotas: %d", field, code)
		}
		if code := cont(quota, mk(quota, "make-sized")); code != 200 {
			t.Errorf("%s, sized, quota key: %d", field, code)
		}
	}

	o := openStateOwners(filepath.Join(t.TempDir(), "state-owners.json"))
	defer o.Close()
	for i, c := range []struct {
		usage      string
		size, item int64 // -1: unknown
	}{
		{`{"input_tokens":30,"output_tokens":12}`, 42, 12}, // no total: from its parts
		{`{"total_tokens":4000}`, 4000, 4000},              // the total alone
		{`{"input_tokens":0,"output_tokens":0,"total_tokens":0}`, 0, 0},
		{`{"total_tokens":0}`, -1, -1},  // zeros with nothing said
		{`{"input_tokens":30}`, -1, -1}, // output unknown
		{`{"input_tokens":"x","output_tokens":3}`, -1, -1},
	} {
		id := fmt.Sprintf("resp_case%d", i)
		o.recordResponse([]byte(`{"id":"`+id+`","output":[{"id":"it_`+id+`"}],"usage":`+c.usage+`}`), "d", "k", nil)
		size, ok := o.sizeKnown("d", id)
		item, iok := o.sizeKnown("d", "it_"+id)
		if !ok {
			size = -1
		}
		if !iok {
			item = -1
		}
		if size != c.size || item != c.item {
			t.Errorf("%s: response %d, item %d; want %d, %d", c.usage, size, item, c.size, c.item)
		}
	}
}

// M3: the newest record is found wherever it sits in the file (a delayed
// settlement can put older rows after it).
func TestAudit61SearchFindsNewestAnywhere(t *testing.T) {
	u, err := openUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	at := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)
	var rows bytes.Buffer
	add := func(id string, ts time.Time) {
		line, _ := json.Marshal(Record{ID: id, Time: ts, Status: 200})
		rows.Write(append(line, '\n'))
	}
	add("newest", at)
	for i := range 64 {
		add(fmt.Sprintf("old-%d", i), at.Add(-time.Hour-time.Duration(i)*time.Second))
	}
	add("near-1", at.Add(-time.Second))
	add("near-2", at.Add(-2*time.Second))
	os.WriteFile(filepath.Join(u.dir, "usage-2026-10.jsonl"), rows.Bytes(), 0o600)
	got, more, err := u.SearchErr(searchQuery{Limit: 1})
	if err != nil || len(got) != 1 || got[0].ID != "newest" || !more {
		t.Fatalf("%v %v %v", got, more, err)
	}
}

// M6: a request refused before it was routed leaves one log line with its
// request ID, status, code and key; unauthenticated ones are rate-limited.
func TestAudit76RejectLogged(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	log.SetOutput(writerFunc(func(p []byte) (int, error) { mu.Lock(); defer mu.Unlock(); return buf.Write(p) }))
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	id := s.keys.List()[0].ID
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[]}`))
	req.Header.Set("Authorization", "Bearer nope")
	req.Header.Set("X-Request-Id", "client-1")
	s.routes().ServeHTTP(httptest.NewRecorder(), req)
	a14Request(s, tok, "/v1/chat/completions", `{"model":"nosuch","messages":[{"role":"user","content":"hi"}]}`)
	a14Request(s, tok, "/v1/chat/completions", `{not json`)
	mu.Lock()
	out := buf.String()
	mu.Unlock()
	for _, want := range []string{
		`client-1 reject POST "/v1/chat/completions" 401 invalid_api_key`, "key=-",
		`404 model_not_found`, "key=" + id,
		` 400 `,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "nope") {
		t.Fatal("a bearer value logged")
	}

	var l rejectLog
	l.sec = time.Now().Unix()
	logged := 0
	for range 8 {
		if _, ok := l.allow(true); ok {
			logged++
		}
	}
	if logged > rejectLinesPerSec {
		t.Fatalf("%d unauthenticated lines in a second", logged)
	}
	if suffix, ok := l.allow(false); !ok || !strings.Contains(suffix, "not logged") {
		t.Fatalf("an authenticated rejection: %v %q", ok, suffix)
	}
}

// L1: a history version is written whole (through the durable writer).
func TestAudit78HistorySnapshot(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	if err := s.snapshotConfig(); err != nil {
		t.Fatal(err)
	}
	want, _ := os.ReadFile(s.cfgPath)
	entries, _ := os.ReadDir(s.historyDir())
	var got []byte
	for _, e := range entries {
		if historyName.MatchString(e.Name()) {
			got, _ = os.ReadFile(filepath.Join(s.historyDir(), e.Name()))
		} else {
			t.Fatalf("left behind: %s", e.Name())
		}
	}
	if string(got) != string(want) {
		t.Fatalf("%q", got)
	}
}

// C1: the whole key is still caught however it is split: none of it reaches
// the client, not even its start; in tool arguments it still ends the answer.
func TestAudit93WholeKeyCaught(t *testing.T) {
	finish := "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	body, rec := a93Stream(t, "", a93Chunk("x ")+a93Chunk(a93Key[:10])+a93Chunk(a93Key[10:20])+a93Chunk(a93Key[20:])+a93Chunk(" y")+finish)
	if strings.Contains(body, a93Key[:10]) || strings.Contains(body, a93Key[10:20]) || rec.Masked == 0 || !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("%s %+v", body, rec)
	}
	tool := func(args string) string {
		j, _ := json.Marshal(args)
		return "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"f\",\"arguments\":" + string(j) + "}}]},\"finish_reason\":null}]}\n\n"
	}
	body, _ = a93Stream(t, "", tool(`{"k":"`+a93Key[:12])+tool(a93Key[12:]+`"}`)+finish)
	if strings.Contains(body, a93Key[:12]) || !strings.Contains(body, "upstream_credential_in_output") {
		t.Fatalf("%s", body)
	}
}

// L2: a session or outage store that can't be loaded says so.
func TestAudit97LoadFailuresLogged(t *testing.T) {
	var out bytes.Buffer
	old := log.Writer()
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(old) })
	dir := t.TempDir()
	p := filepath.Join(dir, "sessions.json")
	os.WriteFile(p, []byte(`[{"hash":"x"`), 0o600)
	if ss := openSessions(p); len(ss.all) != 0 {
		t.Fatal("a half-read session store was used")
	}
	op := filepath.Join(dir, "outages.jsonl")
	os.Mkdir(op, 0o700) // a directory: opens, but reading fails
	l := openOutageLog(op)
	l.close()
	os.WriteFile(filepath.Join(dir, "outages2.jsonl"), []byte("{not json}\n"), 0o600)
	l = openOutageLog(filepath.Join(dir, "outages2.jsonl"))
	l.close()
	for _, want := range []string{"sessions: " + p + " isn't valid", "outages: reading " + op, "unreadable lines"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("no %q in %q", want, out.String())
		}
	}
}

// H2: bytes a backend sends after a complete answer reach the process log
// as a class, not as what they say; and backend keys are masked in any line.
func TestAudit115LibraryLogSafe(t *testing.T) {
	key := "sk-provider-0123456789abcdef"
	answer := `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`
	s, tok := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off","api_key":"`+key+`"}]}]}`, a15OK)
	s.scraper = nil
	a115Wire(t, s, fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s%s", len(answer), answer, "unexpected upstream bytes "+key+" private-prompt-canary"))
	var out bytes.Buffer
	lines := make(chan string, 64)
	safe := newSafeLog(writerFunc(func(p []byte) (int, error) {
		select {
		case lines <- string(p):
		default:
		}
		return len(p), nil
	}))
	safe.learn(s.cfg.Load())
	old, flags := log.Writer(), log.Flags()
	log.SetOutput(safe)
	t.Cleanup(func() { log.SetOutput(old); log.SetFlags(flags) })
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	deadline := time.After(2 * time.Second)
wait:
	for {
		select {
		case l := <-lines:
			out.WriteString(l)
			if strings.Contains(l, "Unsolicited") {
				break wait
			}
		case <-deadline:
			break wait
		}
	}
	got := out.String()
	if !strings.Contains(got, "Unsolicited response received on idle HTTP channel (") || strings.Contains(got, key) || strings.Contains(got, "canary") {
		t.Fatalf("process log: %s", got)
	}
	// Any line: a backend key is masked, whoever wrote it.
	out.Reset()
	log.Printf("some library said %s", key)
	if l := <-lines; strings.Contains(l, key) {
		t.Fatalf("unmasked: %s", l)
	}
	// One learned from an earlier config stays masked after it's replaced.
	safe.learn(&Config{})
	log.Printf("later %s", key)
	if l := <-lines; strings.Contains(l, key) {
		t.Fatalf("an earlier config's key unmasked: %s", l)
	}
}

// L1: past 1,024 remembered credentials, the current config's are still
// masked (the ones replaced longest ago are forgotten, and the log says so).
func TestAudit117LogMaskingKeepsCurrent(t *testing.T) {
	var out bytes.Buffer
	l := newSafeLog(&out)
	var notes bytes.Buffer
	log.SetOutput(&notes)
	defer log.SetOutput(os.Stderr)
	for i := range 1100 {
		l.learn(a117Keys(a117Key(i)))
	}
	if n := strings.Count(notes.String(), "no longer masked"); n == 0 {
		t.Fatal("forgetting wasn't logged")
	}
	for _, i := range []int{1099, 1098, 1100 - maxLogSecrets} {
		out.Reset()
		l.Write([]byte("2026/10/23 12:00:00 lib said " + a117Key(i) + "\n"))
		if strings.Contains(out.String(), a117Key(i)) {
			t.Fatalf("key %d unmasked: %s", i, out.String())
		}
	}
	// One config with more current keys than the bound: all masked.
	var many []string
	for i := range 1100 {
		many = append(many, a117Key(5000+i))
	}
	l.learn(a117Keys(many...))
	for _, k := range many {
		out.Reset()
		l.Write([]byte("x " + k + "\n"))
		if strings.Contains(out.String(), k) {
			t.Fatalf("current key unmasked past the bound: %s", out.String())
		}
	}
	// An escaped form is still found.
	out.Reset()
	esc := strings.Replace(many[0], "s", `s`, 1)
	l.Write([]byte(`{"k":"` + esc + `"}` + "\n"))
	if strings.Contains(out.String(), esc) {
		t.Fatalf("escaped key unmasked: %s", out.String())
	}
	// A line holding no key costs no allocation per key (0 in a normal
	// build; -race adds one of its own).
	clean := []byte("2026/10/23 12:00:00 discovery: http://gpu/v1 lists models again\n")
	if a := testing.AllocsPerRun(50, func() { l.Write(clean) }); a > 2 {
		t.Fatalf("%v allocations for a clean line with %d keys", a, len(l.secrets.Load().list))
	}
}

// L2: the indexed scan masks exactly what masking every credential in turn
// does (maskText), on lines holding credentials in their written forms.
func TestAudit119LogMaskMatchesMaskText(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var keys []string
	for i := range 300 {
		keys = append(keys, fmt.Sprintf("sk-%d/%x-%s", i, r.Uint64(), strings.Repeat("q", i%7)))
	}
	var out bytes.Buffer
	l := newSafeLog(&out)
	l.learn(a117Keys(keys...))
	for range 2000 {
		var line strings.Builder
		line.WriteString("2026/10/23 12:00:00 ")
		for range r.IntN(4) {
			k := keys[r.IntN(len(keys))]
			switch r.IntN(3) {
			case 0:
				line.WriteString(k)
			case 1:
				line.WriteString(strings.ReplaceAll(k, "/", `\/`))
			default:
				line.WriteString("x" + k[:len(k)/2]) // half a key: not masked
			}
			line.WriteString(" and ")
		}
		line.WriteString("\n")
		out.Reset()
		l.Write([]byte(line.String()))
		if want := maskText(line.String(), keys...); out.String() != want {
			t.Fatalf("line %q:\n got %q\nwant %q", line.String(), out.String(), want)
		}
	}
}
