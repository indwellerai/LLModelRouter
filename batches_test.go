package main

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestF76Files(t *testing.T) {
	be := &f76Backend{}
	s, _ := f76Server(t, `"batches":{"max_file_mb":1,"key_storage_mb":1},`, be)
	tok, _, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	other, _, _ := s.keys.AddWith(Key{Name: "other", Batches: true})
	none, _, _ := s.keys.AddWith(Key{Name: "none"})

	if w := f76Upload(t, s, none, "batch", "x\n"); w.Code != 403 || !strings.Contains(w.Body.String(), "batches_not_enabled") {
		t.Fatalf("key without batches: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "GET", "/v1/batches", none, "", ""); w.Code != 403 {
		t.Fatalf("key without batches, list: %d", w.Code)
	}
	content := f76Lines(3, func(int) string { return "m" })
	w := f76Upload(t, s, tok, "batch", content)
	var f fileObj
	f76JSON(t, w, &f)
	if w.Code != 200 || f.Object != "file" || f.Bytes != int64(len(content)) || f.Purpose != "batch" || f.Filename != "input.jsonl" || f.ExpiresAt-f.CreatedAt != 7*86400 || strings.Contains(w.Body.String(), "key_id") {
		t.Fatalf("upload: %d %s", w.Code, w.Body)
	}
	var list struct {
		Object string    `json:"object"`
		Data   []fileObj `json:"data"`
	}
	f76JSON(t, f74Do(s, "GET", "/v1/files", tok, "", ""), &list)
	if list.Object != "list" || len(list.Data) != 1 || list.Data[0].ID != f.ID {
		t.Fatalf("list: %+v", list)
	}
	if w := f74Do(s, "GET", "/v1/files/"+f.ID+"/content", tok, "", ""); w.Code != 200 || w.Body.String() != content {
		t.Fatalf("content: %d %q", w.Code, w.Body)
	}
	for _, path := range []string{"/v1/files/" + f.ID, "/v1/files/" + f.ID + "/content"} {
		if w := f74Do(s, "GET", path, other, "", ""); w.Code != 404 {
			t.Fatalf("another key's file %s: %d", path, w.Code)
		}
	}
	if f76JSON(t, f74Do(s, "GET", "/v1/files", other, "", ""), &list); len(list.Data) != 0 {
		t.Fatalf("another key lists %+v", list.Data)
	}
	if w := f74Do(s, "DELETE", "/v1/files/"+f.ID, other, "", ""); w.Code != 404 {
		t.Fatalf("another key deleted it: %d", w.Code)
	}
	if w := f76Upload(t, s, tok, "fine-tune", "x\n"); w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_purpose") {
		t.Fatalf("wrong purpose: %d %s", w.Code, w.Body)
	}
	big := strings.Repeat("x", 1<<20+10)
	// Over max_file_mb, and with the file kept above, over key_storage_mb too:
	// the room is reserved before the upload is read, so the
	// key's limit can answer first (TestFix0773UploadReservesFirst).
	if w := f76Upload(t, s, tok, "batch", big); w.Code != 413 || !strings.Contains(w.Body.String(), "file_too_large") && !strings.Contains(w.Body.String(), "storage_limit") {
		t.Fatalf("too large: %d %s", w.Code, w.Body)
	}
	if w := f76Upload(t, s, tok, "batch", strings.Repeat("y", 900<<10)); w.Code != 200 {
		t.Fatalf("second file: %d %s", w.Code, w.Body)
	}
	if w := f76Upload(t, s, tok, "batch", strings.Repeat("z", 900<<10)); w.Code != 413 || !strings.Contains(w.Body.String(), "storage_limit") {
		t.Fatalf("over the key's storage: %d %s", w.Code, w.Body)
	}
	ents, _ := os.ReadDir(s.files.dir)
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), ".upload-") {
			t.Fatalf("a refused upload left %s", e.Name())
		}
	}
	if len(ents) != 4 { // two files, each with its metadata
		t.Fatalf("files dir: %d entries", len(ents))
	}
	if w := f74Do(s, "DELETE", "/v1/files/"+f.ID, tok, "", ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"deleted":true`) {
		t.Fatalf("delete: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "GET", "/v1/files/"+f.ID, tok, "", ""); w.Code != 404 {
		t.Fatalf("deleted file: %d", w.Code)
	}
}

func TestF76Validation(t *testing.T) {
	be := &f76Backend{}
	s, _ := f76Server(t, `"batches":{"max_requests":3,"max_active_per_key":2},`, be)
	tok, _, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	good := `{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":{"model":"m","messages":[]}}`
	for name, tc := range map[string]struct{ lines, code string }{
		"not json":       {good + "\n{oops\n", "invalid_json_line"},
		"duplicate id":   {good + "\n" + good + "\n", "duplicate_custom_id"},
		"other endpoint": {strings.Replace(good, `"/v1/chat/completions"`, `"/v1/embeddings"`, 1) + "\n", "mismatched_endpoint"},
		"stream":         {strings.Replace(good, `"messages":[]`, `"messages":[],"stream":true`, 1) + "\n", "stream_not_supported"},
		"no model":       {strings.Replace(good, `"model":"m",`, ``, 1) + "\n", "missing_model"},
		"no custom_id":   {strings.Replace(good, `"custom_id":"a",`, ``, 1) + "\n", "missing_custom_id"},
		"GET":            {strings.Replace(good, `"POST"`, `"GET"`, 1) + "\n", "invalid_method"},
		"too many":       {f76Lines(4, func(int) string { return "m" }), "too_many_requests"},
		"empty":          {"\n\n", "empty_file"},
	} {
		id := f76Batch(t, s, tok, tc.lines)
		b := f76Wait(t, s, tok, id, terminalStatus)
		if b.Status != "failed" || b.Errors == nil || len(b.Errors.Data) == 0 || b.Errors.Data[0].Code != tc.code || b.FailedAt == nil {
			t.Errorf("%s: %+v %+v", name, b, b.Errors)
		}
	}
	var f fileObj
	f76JSON(t, f76Upload(t, s, tok, "batch", good+"\n"), &f)
	for body, code := range map[string]string{
		`{"input_file_id":"` + f.ID + `","endpoint":"/v1/responses","completion_window":"24h"}`:                         "unsupported_endpoint",
		`{"input_file_id":"` + f.ID + `","endpoint":"/v1/chat/completions","completion_window":"1h"}`:                   "invalid_completion_window",
		`{"input_file_id":"file-000000000000000000000000","endpoint":"/v1/chat/completions","completion_window":"24h"}`: "file_not_found",
	} {
		if w := f74Do(s, "POST", "/v1/batches", tok, body, ""); w.Code < 400 || !strings.Contains(w.Body.String(), code) {
			t.Errorf("%s: %d %s", code, w.Code, w.Body)
		}
	}
	// At most max_active_per_key unfinished: hold lines in the backend.
	be.mu.Lock()
	be.block = make(chan struct{})
	be.mu.Unlock()
	defer close(be.block)
	f76Batch(t, s, tok, good+"\n")
	f76Batch(t, s, tok, good+"\n")
	if w := f74Do(s, "POST", "/v1/batches", tok, `{"input_file_id":"`+f.ID+`","endpoint":"/v1/chat/completions","completion_window":"24h"}`, ""); w.Code != 429 || !strings.Contains(w.Body.String(), "batch_limit") {
		t.Fatalf("over max_active_per_key: %d %s", w.Code, w.Body)
	}
}

// A batch runs each line as its key's request: results in the output file,
// a model the key can't use in the error file, records linked to the batch.
func TestF76Run(t *testing.T) {
	be := &f76Backend{}
	s, _ := f76Server(t, `"viewer_key":"`+viewerKey+`",`, be)
	tok, k, _ := s.keys.AddWith(Key{Name: "b", Batches: true, Models: []string{"m"}})
	id := f76Batch(t, s, tok, f76Lines(20, func(i int) string {
		if i == 7 {
			return "m2" // not allowed for the key
		}
		return "m"
	}))
	b := f76Wait(t, s, tok, id, terminalStatus)
	if b.Status != "completed" || b.RequestCounts != (batchCounts{Total: 20, Completed: 19, Failed: 1}) || b.OutputFileID == nil || b.ErrorFileID == nil || b.CompletedAt == nil || b.InProgressAt == nil || b.Metadata["job"] != "t" {
		t.Fatalf("batch %+v", b)
	}
	out := f76Content(t, s, tok, b.OutputFileID)
	seen := map[string]bool{}
	for _, o := range out {
		if o.Response == nil || o.Response.StatusCode != 200 || o.Error != nil || !strings.Contains(string(o.Response.Body), "echo line-") || !strings.HasPrefix(o.ID, "batch_req_") {
			t.Fatalf("output line %+v", o)
		}
		seen[o.CustomID] = true
	}
	errs := f76Content(t, s, tok, b.ErrorFileID)
	if len(out) != 19 || len(seen) != 19 || len(errs) != 1 || errs[0].CustomID != "c-7" || errs[0].Response == nil || errs[0].Response.StatusCode != 404 || errs[0].Error == nil {
		t.Fatalf("output %d (%d ids), errors %+v", len(out), len(seen), errs)
	}
	// The results are the key's files, kept as long as its uploads.
	var of fileObj
	f76JSON(t, f74Do(s, "GET", "/v1/files/"+*b.OutputFileID, tok, "", ""), &of)
	if of.Purpose != "batch_output" || of.Filename != id+"_output.jsonl" {
		t.Fatalf("output file %+v", of)
	}
	// Records: the key's, batch priority, linked to the batch and line.
	n := 0
	for _, r := range s.usage.Recent(100) {
		if r.BatchID == id {
			n++
			if r.KeyID != k.ID || !r.Batch || !strings.HasPrefix(r.CustomID, "c-") || !strings.HasPrefix(r.ID, "batch_req_") {
				t.Fatalf("record %+v", r)
			}
		}
	}
	if n < 19 { // the line refused for its model (404) may have no record
		t.Fatalf("%d records of the batch", n)
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != 19*2 {
		t.Fatalf("the key was charged %d tokens", today)
	}
	// What a client sees has OpenAI's fields and no owner.
	w := f74Do(s, "GET", "/v1/batches/"+id, tok, "", "")
	var raw map[string]any
	f76JSON(t, w, &raw)
	for _, f := range []string{"id", "object", "endpoint", "errors", "input_file_id", "completion_window", "status", "output_file_id", "error_file_id", "created_at", "in_progress_at", "expires_at", "finalizing_at", "completed_at", "failed_at", "expired_at", "cancelling_at", "cancelled_at", "request_counts", "metadata"} {
		if _, ok := raw[f]; !ok {
			t.Errorf("batch object lacks %q", f)
		}
	}
	if _, ok := raw["key_id"]; ok || raw["object"] != "batch" {
		t.Fatalf("batch object %v", raw)
	}
	var list struct {
		Data    []batchRec `json:"data"`
		HasMore bool       `json:"has_more"`
		FirstID string     `json:"first_id"`
	}
	f76JSON(t, f74Do(s, "GET", "/v1/batches?limit=1", tok, "", ""), &list)
	if len(list.Data) != 1 || list.FirstID != id || list.HasMore {
		t.Fatalf("list %+v", list)
	}
	// Admin and viewer see every batch, with its key.
	var adm struct {
		Batches []batchRec `json:"batches"`
	}
	f76JSON(t, f74Do(s, "GET", "/admin/batches", viewerKey, "", ""), &adm)
	if len(adm.Batches) != 1 || adm.Batches[0].KeyName != "b" {
		t.Fatalf("admin list %+v", adm)
	}
	text := promText(t, s)
	if !strings.Contains(text, `llmodelrouter_batch_requests_total{result="ok"} 19`) || !strings.Contains(text, `llmodelrouter_batches{status="completed"} 1`) {
		t.Fatalf("metrics:\n%s", f75Lines(text, "batch"))
	}
}

// Transient failures are retried; a line over the key's token quota pauses
// the batch until the reset.
func TestF76RetryAndQuotaPause(t *testing.T) {
	be := &f76Backend{fail: func(content string, n int) int {
		if content == "line-2" && n <= 2 {
			return 503
		}
		return 0
	}}
	s, off := f76Server(t, `"batches":{"max_inflight":1},`, be)
	tok, k, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	id := f76Batch(t, s, tok, f76Lines(4, func(int) string { return "m" }))
	// Retried after a backoff: the test clock skips it.
	deadline := time.Now().Add(10 * time.Second)
	for {
		b, _ := s.batches.get(id)
		if b.terminal() {
			break
		}
		off.Add(int64(10 * time.Second))
		s.batches.poke()
		if time.Now().After(deadline) {
			t.Fatalf("stuck: %+v", b)
		}
		time.Sleep(20 * time.Millisecond)
	}
	b, _ := s.batches.get(id)
	if b.Status != "completed" || b.RequestCounts.Completed != 4 || be.count("line-2") != 3 {
		t.Fatalf("after retries: %+v, line-2 sent %d times", b, be.count("line-2"))
	}
	// Quota: each answer reports 60 tokens; the key may use 100 a day.
	be.mu.Lock()
	be.fail, be.tokens = nil, 60
	be.mu.Unlock()
	if _, err := s.keys.Update(k.ID, func(k *Key) error { k.DailyTokens = 100; return nil }); err != nil {
		t.Fatal(err)
	}
	off.Store(0)
	before := s.usage.Recent(1)[0].RID
	_ = before
	id = f76Batch(t, s, tok, strings.ReplaceAll(f76Lines(4, func(int) string { return "m" }), `"c-`, `"q-`))
	paused := f76Wait(t, s, tok, id, func(b batchRec) bool { r, _ := s.batches.get(b.ID); return r.PausedUntil != 0 })
	rec, _ := s.batches.get(id)
	if paused.Status != "in_progress" || rec.PausedUntil <= time.Now().Unix() || rec.RequestCounts.Completed == 0 || rec.RequestCounts.Completed == 4 || rec.RequestCounts.Failed != 0 {
		t.Fatalf("paused batch %+v", rec)
	}
	// Still paused a moment later: nothing more was sent.
	sent := be.count("line-3") + be.count("line-2")
	time.Sleep(300 * time.Millisecond)
	if be.count("line-3")+be.count("line-2") != sent {
		t.Fatal("lines were sent while paused")
	}
	// The quota resets (raised here; the test clock passes the pause).
	s.keys.Update(k.ID, func(k *Key) error { k.DailyTokens = 100000; return nil })
	off.Store(int64(time.Until(time.Unix(rec.PausedUntil+1, 0))))
	s.batches.poke()
	b = f76Wait(t, s, tok, id, terminalStatus)
	if b.Status != "completed" || b.RequestCounts != (batchCounts{Total: 4, Completed: 4}) {
		t.Fatalf("after the pause: %+v", b)
	}
}

// Cancelling stops sending lines, lets the one in flight finish and keeps
// it; expiry reports the unsent lines as batch_expired.
func TestF76CancelAndExpire(t *testing.T) {
	be := &f76Backend{block: make(chan struct{})}
	s, off := f76Server(t, `"batches":{"max_inflight":1},`, be)
	tok, _, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	id := f76Batch(t, s, tok, f76Lines(5, func(int) string { return "m" }))
	for be.inside.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	w := f74Do(s, "POST", "/admin/batches/"+id+"/cancel", adminKey, "", "")
	var b batchRec
	f76JSON(t, w, &b)
	if w.Code != 200 || b.Status != "cancelling" || b.CancellingAt == nil {
		t.Fatalf("cancel: %d %+v", w.Code, b)
	}
	close(be.block)
	b = f76Wait(t, s, tok, id, terminalStatus)
	if b.Status != "cancelled" || b.CancelledAt == nil || b.RequestCounts.Completed != 1 || len(f76Content(t, s, tok, b.OutputFileID)) != 1 {
		t.Fatalf("cancelled: %+v", b)
	}
	if a := f74Actions(t, s, "?action=batch.cancel"); len(a) != 1 || a[0].Target != id || a[0].Detail["key"] != "b" {
		t.Fatalf("action log: %+v", a)
	}
	// Expiry: a held line finishes, the rest expire.
	be.mu.Lock()
	be.block = make(chan struct{})
	be.mu.Unlock()
	id = f76Batch(t, s, tok, f76Lines(5, func(int) string { return "m" }))
	for be.inside.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	off.Store(int64(25 * time.Hour))
	s.batches.poke()
	time.Sleep(100 * time.Millisecond)
	close(be.block)
	b = f76Wait(t, s, tok, id, terminalStatus)
	errs := f76Content(t, s, tok, b.ErrorFileID)
	if b.Status != "expired" || b.ExpiredAt == nil || b.RequestCounts != (batchCounts{Total: 5, Completed: 1, Failed: 4}) || len(errs) != 4 || errs[0].Error.Code != "batch_expired" || errs[0].Response != nil {
		t.Fatalf("expired: %+v %+v", b, errs)
	}
	// The input file of an unfinished batch can't be deleted; a finished one's can.
	var in fileObj
	f76JSON(t, f74Do(s, "GET", "/v1/files/"+b.InputFileID, tok, "", ""), &in)
	if w := f74Do(s, "DELETE", "/v1/files/"+in.ID, tok, "", ""); w.Code != 200 {
		t.Fatalf("finished batch's input: %d %s", w.Code, w.Body)
	}
}

// A revoked key's batch fails, and its unsent lines are reported.
func TestF76RevokedKey(t *testing.T) {
	be := &f76Backend{block: make(chan struct{})}
	s, _ := f76Server(t, `"batches":{"max_inflight":1},`, be)
	tok, k, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	id := f76Batch(t, s, tok, f76Lines(4, func(int) string { return "m" }))
	for be.inside.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := s.keys.Revoke(k.ID); err != nil {
		t.Fatal(err)
	}
	close(be.block)
	deadline := time.Now().Add(10 * time.Second)
	var b batchRec
	for {
		b, _ = s.batches.get(id)
		if b.terminal() || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if b.Status != "failed" || b.RequestCounts.Total != 4 || b.RequestCounts.Completed+b.RequestCounts.Failed != 4 || b.Errors == nil || b.Errors.Data[0].Code != "key_revoked" {
		t.Fatalf("batch of a revoked key: %+v", b)
	}
}

// After a restart, an unfinished batch goes on from where it was: every
// line in the output or error file exactly once.
func TestF76Restart(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	raw := `{"admin_key":"` + adminKey + `",` + a123Limits + `"data_dir":` + jsonString(filepath.Join(dir, "data")) +
		`,"models":[{"name":"m","backends":[{"url":"http://gpu.invalid/v1","max_concurrent":8}]}]}`
	os.WriteFile(cfgPath, []byte(raw), 0o600)
	var allowed atomic.Int32
	allowed.Store(4)
	be := &f76Backend{fail: func(content string, n int) int {
		if allowed.Add(-1) < 0 {
			return 503
		}
		return 0
	}}
	open := func() (*Server, func()) {
		s, err := newServer(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		s.client = &http.Client{Transport: a14Transport(be.rt)}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { s.batches.run(ctx); close(done) }()
		return s, func() {
			cancel()
			<-done
			for {
				s.batches.mu.Lock()
				n := s.batches.inflight
				s.batches.mu.Unlock()
				if n == 0 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			closeStores(s)
		}
	}
	s, stop := open()
	tok, _, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	id := f76Batch(t, s, tok, f76Lines(10, func(int) string { return "m" }))
	deadline := time.Now().Add(10 * time.Second)
	for {
		b, _ := s.batches.get(id)
		if b.RequestCounts.Completed >= 4 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond) // the lines refused since are waiting to be retried
	stop()

	allowed.Store(1000)
	s, stop = open()
	defer stop()
	b := f76Wait(t, s, tok, id, terminalStatus)
	ids := map[string]int{}
	for _, o := range append(f76Content(t, s, tok, b.OutputFileID), f76Content(t, s, tok, b.ErrorFileID)...) {
		ids[o.CustomID]++
	}
	if b.Status != "completed" || b.RequestCounts != (batchCounts{Total: 10, Completed: 10}) || len(ids) != 10 {
		t.Fatalf("after restart: %+v, ids %v", b, ids)
	}
	for id, n := range ids {
		if n != 1 {
			t.Fatalf("%s %d times", id, n)
		}
	}
}

// Files and finished batches go after batches.retention_days.
func TestF76Retention(t *testing.T) {
	be := &f76Backend{}
	s, off := f76Server(t, "", be)
	tok, _, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	id := f76Batch(t, s, tok, f76Lines(2, func(int) string { return "m" }))
	b := f76Wait(t, s, tok, id, terminalStatus)
	var extra fileObj
	f76JSON(t, f76Upload(t, s, tok, "batch", "x\n"), &extra)
	off.Store(int64(6 * 24 * time.Hour))
	s.batches.janitor()
	if _, ok := s.batches.get(id); !ok || len(s.files.list("")) != 3 {
		t.Fatalf("removed too soon: %d files", len(s.files.list("")))
	}
	off.Store(int64(8 * 24 * time.Hour))
	s.batches.janitor()
	if _, ok := s.batches.get(id); ok || len(s.files.list("")) != 0 {
		t.Fatalf("not removed after 7 days: %d files", len(s.files.list("")))
	}
	if _, err := os.Stat(filepath.Join(s.batches.dir, id+".json")); !os.IsNotExist(err) {
		t.Fatal("the batch record is still on disk")
	}
	_ = b
}

// gw backup leaves the batch files out, and keeps the batch records.
func TestF76BackupExcludesFiles(t *testing.T) {
	shell := a132Shell(t)
	root := t.TempDir()
	mr, bin := filepath.Join(root, "mr"), filepath.Join(root, "bin")
	for _, d := range []string{filepath.Join(mr, "data", "files"), filepath.Join(mr, "data", "batches"), filepath.Join(mr, "deploy"), bin} {
		os.MkdirAll(d, 0o700)
	}
	src, _ := os.ReadFile("deploy/gw")
	for path, body := range map[string]string{
		filepath.Join(mr, "deploy", "gw"):                    string(src),
		filepath.Join(mr, "config.json"):                     `{"admin_key":"x"}`,
		filepath.Join(mr, "data", "files", "file-1"):         "prompt",
		filepath.Join(mr, "data", "batches", "batch_1.json"): "{}",
		filepath.Join(bin, "docker"):                         "#!/bin/sh\nexit 0\n",
	} {
		os.WriteFile(path, []byte(body), 0o700)
	}
	cmd := exec.Command(shell, filepath.Join(mr, "deploy", "gw"), "backup")
	cmd.Dir = mr
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "MR_DIR="+mr, "HOME="+root, "GW_BACKUP_KEEP=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("gw backup: %v: %s", err, out)
	}
	archives, _ := filepath.Glob(filepath.Join(root, "llmodelrouter-backups", "*.tgz"))
	f, _ := os.Open(archives[0])
	defer f.Close()
	gz, _ := gzip.NewReader(f)
	tr := tar.NewReader(gz)
	var names []string
	for {
		h, err := tr.Next()
		if err != nil {
			break
		}
		names = append(names, h.Name)
	}
	joined := strings.Join(names, " ")
	if strings.Contains(joined, "file-1") || !strings.Contains(joined, "batch_1.json") {
		t.Fatalf("archive: %v", names)
	}
}

func f76Content(t *testing.T, s *Server, token string, id *string) []batchOutLine {
	t.Helper()
	if id == nil {
		return nil
	}
	w := f74Do(s, "GET", "/v1/files/"+*id+"/content", token, "", "")
	if w.Code != 200 {
		t.Fatalf("content %s: %d %s", *id, w.Code, w.Body)
	}
	var out []batchOutLine
	for _, l := range strings.Split(strings.TrimSpace(w.Body.String()), "\n") {
		var o batchOutLine
		if err := json.Unmarshal([]byte(l), &o); err != nil {
			t.Fatalf("output line %q: %v", l, err)
		}
		out = append(out, o)
	}
	return out
}

// STORAGE-007: a result that can't be written isn't counted, and the batch
// doesn't end completed.
func TestFix0771BatchWriteFailure(t *testing.T) {
	be := &f76Backend{block: make(chan struct{})}
	s, _ := f76Server(t, "", be)
	tok, _, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	if err != nil {
		t.Fatal(err)
	}
	id := f76Batch(t, s, tok, f76Lines(1, func(int) string { return "m" }))
	deadline := time.Now().Add(3 * time.Second)
	for be.inside.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	s.batches.mu.Lock()
	r := s.batches.runs[id]
	if r == nil || be.inside.Load() != 1 {
		s.batches.mu.Unlock()
		close(be.block)
		t.Fatal("line did not enter mock")
	}
	r.out.Close() // the output file fails from here on
	s.batches.mu.Unlock()
	close(be.block)
	b := f76Wait(t, s, tok, id, terminalStatus)
	if b.Status != "failed" || b.RequestCounts.Completed != 0 || b.OutputFileID != nil || b.Errors == nil || b.Errors.Data[0].Code != "storage_error" {
		t.Fatalf("after a failed write: %+v (errors %+v)", b, b.Errors)
	}
}

// STORAGE-008: a restart while a batch's files are being published finishes
// publishing; no line runs again.
func TestFix0771FinalizeRecovery(t *testing.T) {
	for _, tc := range []struct {
		name     string
		unrename bool // the crash came before the output file was moved
	}{{"after the rename", false}, {"before the rename", true}} {
		t.Run(tc.name, func(t *testing.T) {
			be := &f76Backend{}
			s, _ := f76Server(t, "", be)
			tok, _, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
			if err != nil {
				t.Fatal(err)
			}
			id := f76Batch(t, s, tok, f76Lines(2, func(int) string { return "m" }))
			finished := f76Wait(t, s, tok, id, terminalStatus)
			if finished.OutputFileID == nil || finished.RequestCounts.Completed != 2 {
				t.Fatal("fixture did not publish both lines")
			}
			out := *finished.OutputFileID
			// The durable state between saving the intent and saving the
			// final record.
			saved, _ := s.batches.get(id)
			saved.Status, saved.FinalStatus, saved.OutID = "finalizing", "completed", out
			saved.OutputFileID, saved.CompletedAt = nil, nil
			if tc.unrename {
				os.Rename(s.files.path(out), filepath.Join(s.files.dir, id+".output.partial"))
				os.Remove(s.files.metaPath(out))
			}
			meta, _ := json.Marshal(saved)
			if err = os.WriteFile(filepath.Join(s.batches.dir, id+".json"), meta, 0o600); err != nil {
				t.Fatal(err)
			}
			calls := be.count("line-0") + be.count("line-1")
			m := newBatchManager(s, s.cfg.Load().DataDir)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			m.run(ctx) // reconciles, then stops
			b, _ := m.get(id)
			if b.Status != "completed" || b.OutputFileID == nil || *b.OutputFileID != out || b.RequestCounts.Completed != 2 || m.runs[id] != nil {
				t.Fatalf("recovered: %+v", b)
			}
			if n := be.count("line-0") + be.count("line-1"); n != calls {
				t.Fatalf("lines ran again: %d calls, %d before", n, calls)
			}
			if got := f76Content(t, s, tok, &out); len(got) != 2 {
				t.Fatalf("output has %d lines", len(got))
			}
			outputs := 0
			for _, f := range s.files.list("") {
				if f.Purpose == "batch_output" {
					outputs++
				}
			}
			if outputs != 1 {
				t.Fatalf("%d output files", outputs)
			}
		})
	}
}

// RESILIENCE-007: a gateway error after a request that isn't safe to send
// twice (store: true) may have been carried out: the batch doesn't send it
// again. A safe one is sent at most 3 times in all; a 503 between them (the
// backend cooling down) doesn't use up one of the 3.
func TestFix0771BatchRetry(t *testing.T) {
	// The router's cooldown runs on real time, the batch on the fake clock:
	// let every retry probe the cooling backend, so the counts are exact.
	gap := probeGap
	probeGap = 0
	t.Cleanup(func() { probeGap = gap })
	be := &f76Backend{fail: func(content string, n int) int {
		if content == "line-2" && n == 2 {
			return 503
		}
		return 504
	}}
	s, off := f76Server(t, "", be)
	tok, _, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	if err != nil {
		t.Fatal(err)
	}
	lines := f76Lines(3, func(int) string { return "m" })
	lines = strings.Replace(lines, `"model":`, `"store":true,"model":`, 1) // line-0 only
	id := f76Batch(t, s, tok, lines)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if b, _ := s.batches.get(id); b.terminal() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stuck")
		}
		off.Add(int64(3 * time.Minute)) // past every backoff
		s.batches.poke()
		time.Sleep(10 * time.Millisecond)
	}
	b, _ := s.batches.get(id)
	if be.count("line-0") != 1 || be.count("line-1") != 3 || be.count("line-2") != 4 || b.RequestCounts.Failed != 3 {
		t.Fatalf("stored line sent %d times, safe lines %d and %d (one 503); batch %+v",
			be.count("line-0"), be.count("line-1"), be.count("line-2"), b)
	}
	errs := f76Content(t, s, tok, b.ErrorFileID)
	for _, e := range errs {
		if e.CustomID == "c-0" && !strings.Contains(e.Error.Message, "wasn't tried again") {
			t.Fatalf("stored line's error: %+v", e.Error)
		}
	}
}

// CONCURRENCY-007: a delete and a batch created from the same file at once
// never both succeed.
func TestFix0771DeleteCreateRace(t *testing.T) {
	be := &f76Backend{block: make(chan struct{})}
	defer close(be.block)
	s, _ := f76Server(t, `"batches":{"max_active_per_key":1000},`, be)
	tok, _, _ := s.keys.AddWith(Key{Name: "b", Batches: true, RPM: 100000})
	for i := range 30 {
		w := f76Upload(t, s, tok, "batch", f76Lines(1, func(int) string { return "m" }))
		var f fileObj
		f76JSON(t, w, &f)
		var wg sync.WaitGroup
		var created, deleted int
		wg.Add(2)
		go func() {
			defer wg.Done()
			created = f74Do(s, "POST", "/v1/batches", tok, `{"input_file_id":"`+f.ID+`","endpoint":"/v1/chat/completions","completion_window":"24h"}`, "").Code
		}()
		go func() {
			defer wg.Done()
			deleted = f74Do(s, "DELETE", "/v1/files/"+f.ID, tok, "", "").Code
		}()
		wg.Wait()
		if created == 200 && deleted == 200 {
			t.Fatalf("round %d: both the batch and the delete succeeded", i)
		}
		if created != 200 && deleted != 200 {
			t.Fatalf("round %d: neither succeeded (%d, %d)", i, created, deleted)
		}
	}
	// The admin delete refuses an unfinished batch's input too.
	w := f76Upload(t, s, tok, "batch", f76Lines(1, func(int) string { return "m" }))
	var f fileObj
	f76JSON(t, w, &f)
	if w := f74Do(s, "POST", "/v1/batches", tok, `{"input_file_id":"`+f.ID+`","endpoint":"/v1/chat/completions","completion_window":"24h"}`, ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := f74Do(s, "DELETE", "/admin/files/"+f.ID, adminKey, "", ""); w.Code != http.StatusConflict {
		t.Fatalf("admin delete of an input: %d", w.Code)
	}
}

// TRANSPORT-007: an upload still arriving after max_upload_seconds is cut
// off (408), however steadily it arrives.
func TestFix0771UploadDeadline(t *testing.T) {
	s, _ := f76Server(t, `"max_upload_seconds":1,`, &f76Backend{})
	tok, _, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	srv := httptest.NewServer(s.routes())
	defer srv.Close()
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		mw.WriteField("purpose", "batch")
		fw, _ := mw.CreateFormFile("file", "slow.jsonl")
		for i := range 30 { // a line every 100 ms: 3 s in all
			if _, err := io.WriteString(fw, fmt.Sprintf(`{"custom_id":"c-%d"}`+"\n", i)); err != nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		mw.Close()
		pw.Close()
	}()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/files", pr)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	start := time.Now()
	resp, err := srv.Client().Do(req)
	pr.CloseWithError(io.ErrClosedPipe)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestTimeout || !strings.Contains(string(body), "max_upload_seconds") || time.Since(start) > 2500*time.Millisecond {
		t.Fatalf("slow upload: %d %s after %s", resp.StatusCode, body, time.Since(start))
	}
	if fs := s.files.list(""); len(fs) != 0 {
		t.Fatalf("stored: %+v", fs)
	}
}

// RESILIENCE-001: on a priced model a 503 may come after the work was done,
// so a request that isn't safe to send twice (store: true) isn't sent again.
func TestFix0773PaidBatch503(t *testing.T) {
	gap := probeGap
	probeGap = 0
	t.Cleanup(func() { probeGap = gap })
	be := &f76Backend{fail: func(_ string, n int) int {
		if n == 1 {
			return http.StatusServiceUnavailable
		}
		return 0
	}}
	cfg := `{"admin_key":"` + adminKey + `",` + a123Limits +
		`"models":[{"name":"m","max_output_tokens":80,"pricing":{"input":1,"output":1},"backends":[{"url":"http://mock.invalid/v1","max_concurrent":8}]}]}`
	s, _ := a14Server(t, cfg, be.rt)
	off := f76Start(t, s)
	tok, _, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	if err != nil {
		t.Fatal(err)
	}
	row := strings.Replace(f76Lines(1, func(int) string { return "m" }), `"model":`, `"store":true,"model":`, 1)
	id := f76Batch(t, s, tok, row)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if b, _ := s.batches.get(id); b.terminal() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stuck")
		}
		off.Add(int64(3 * time.Minute))
		s.batches.poke()
		time.Sleep(5 * time.Millisecond)
	}
	b, _ := s.batches.get(id)
	if be.count("line-0") != 1 || b.RequestCounts.Failed != 1 || b.RequestCounts.Completed != 0 {
		t.Fatalf("stored request sent %d times; batch %+v", be.count("line-0"), b.RequestCounts)
	}
	errs := f76Content(t, s, tok, b.ErrorFileID)
	if len(errs) != 1 || !strings.Contains(errs[0].Error.Message, "wasn't tried again") {
		t.Fatalf("error file: %+v", errs)
	}
}

// STORAGE-001: a batch whose result file is gone when it's published ends
// failed (results_lost), never completed.
func TestFix0773FinalizationWithoutSpool(t *testing.T) {
	d := t.TempDir()
	s := &Server{files: newFileStore(d)}
	s.cfg.Store(&Config{})
	m := newBatchManager(s, d)
	b := &batchRec{ID: "batch_" + strings.Repeat("a", 24), KeyID: "fixture", Status: "finalizing", FinalStatus: "completed",
		OutID: "file-" + strings.Repeat("b", 24), RequestCounts: batchCounts{Total: 1, Completed: 1}}
	if err := m.save(b); err != nil {
		t.Fatal(err)
	}
	m = newBatchManager(s, d)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	m.run(ctx)
	got, ok := m.get(b.ID)
	if !ok || got.Status != "failed" || got.FailedAt == nil || got.CompletedAt != nil || got.OutputFileID != nil ||
		got.Errors == nil || got.Errors.Data[0].Code != "results_lost" {
		t.Fatalf("recovered as %+v (errors %+v)", got, got.Errors)
	}
}

// CAPACITY-002: an upload's room is reserved before it's written.
func TestFix0773UploadReservesFirst(t *testing.T) {
	// With room for it, a file over max_file_mb is still file_too_large.
	sb, _ := f76Server(t, `"batches":{"max_file_mb":1,"key_storage_mb":4},`, &f76Backend{})
	tb, _, _ := sb.keys.AddWith(Key{Name: "fixture", Batches: true})
	if w := f76Upload(t, sb, tb, "batch", strings.Repeat("x", 1<<20+10)); w.Code != 413 || !strings.Contains(w.Body.String(), "file_too_large") {
		t.Fatalf("too large: %d %s", w.Code, w.Body)
	}

	s, _ := f76Server(t, `"batches":{"key_storage_mb":1},`, &f76Backend{})
	tok, k, _ := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	r := httptest.NewRequest("POST", "/v1/files", pr)
	r.ContentLength = 600 << 10
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { s.routes().ServeHTTP(w, r); close(done) }()
	reserved := func() int64 {
		s.files.mu.Lock()
		defer s.files.mu.Unlock()
		return s.files.reserved[k.ID]
	}
	deadline := time.Now().Add(3 * time.Second)
	for reserved() != 600<<10 {
		if time.Now().After(deadline) {
			pw.Close()
			t.Fatalf("reserved %d before the upload arrived", reserved())
		}
		time.Sleep(time.Millisecond)
	}
	// The first upload hasn't sent a byte yet, and a second can't use its room.
	if w2 := f76Upload(t, s, tok, "batch", strings.Repeat("x", 600<<10)); w2.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("second upload: %d %s", w2.Code, w2.Body)
	}
	go func() {
		mw.WriteField("purpose", "batch")
		fw, _ := mw.CreateFormFile("file", "in.jsonl")
		io.WriteString(fw, f76Lines(1, func(int) string { return "m" }))
		mw.Close()
		pw.Close()
	}()
	<-done
	if w.Code != 200 || reserved() != 0 {
		t.Fatalf("first upload: %d %s; still reserved %d", w.Code, w.Body, reserved())
	}
}

// STORAGE-001: a result file removed, emptied or cut short before the batch
// is sealed fails it (results_lost), never completes it without them.
func TestFix0774ResultsLostBeforeSeal(t *testing.T) {
	for _, how := range []string{"removed", "emptied", "short"} {
		t.Run(how, func(t *testing.T) {
			m, r := f774Run(t, 2)
			switch how {
			case "removed":
				f774OK(t, os.Remove(r.outPath))
			case "emptied":
				f774OK(t, os.Truncate(r.outPath, 0))
			case "short":
				f774OK(t, os.Truncate(r.outPath, int64(len(`{"custom_id":"c-0","response":{"status_code":200,"body":{}}}`+"\n"))))
			}
			m.mu.Lock()
			m.finish(r)
			m.mu.Unlock()
			b := r.rec
			if b.Status != "failed" || !f774Lost(b) {
				t.Fatalf("status %s errors %+v", b.Status, b.Errors)
			}
			if how != "short" && b.OutputFileID != nil {
				t.Fatalf("an output file without results: %v", *b.OutputFileID)
			}
			if how == "short" && b.OutputFileID == nil {
				t.Fatal("the results left were deleted")
			}
		})
	}
	// Results all there: completed, as before.
	m, r := f774Run(t, 2)
	m.mu.Lock()
	m.finish(r)
	m.mu.Unlock()
	if r.rec.Status != "completed" || r.rec.OutputFileID == nil || f774Lost(r.rec) {
		t.Fatalf("intact batch: %+v", r.rec)
	}
}

// STORAGE-001: metadata whose content is gone isn't taken as published.
func TestFix0774PlaceWithoutContent(t *testing.T) {
	fs := newFileStore(t.TempDir())
	f774OK(t, fs.ensure())
	src := filepath.Join(fs.dir, "src")
	f774OK(t, os.WriteFile(src, []byte("results\n"), 0o600))
	id := "file-" + strings.Repeat("a", 24)
	_, err := fs.place(id, src, fileObj{KeyID: "k"})
	f774OK(t, err)
	f774OK(t, os.Remove(fs.path(id)))
	if _, err := fs.place(id, src, fileObj{KeyID: "k"}); !errors.Is(err, errFileNotFound) {
		t.Fatalf("place again: %v", err)
	}
	if _, err := os.Stat(fs.metaPath(id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale metadata kept: %v", err)
	}
	if n := fs.totalBytes(); n != 0 {
		t.Fatalf("bytes still counted: %d", n)
	}
}

// STORAGE-002: only a torn last line is cut off. A whole line that isn't a
// result is an error, and the file is left as it is.
func TestFix0774ReadDone(t *testing.T) {
	p := filepath.Join(t.TempDir(), "results")
	corrupt := "{\"custom_id\":\"first\",\"response\":{\"status_code\":200,\"body\":{}}}\nbroken\n{\"custom_id\":\"third\"}\n"
	f774OK(t, os.WriteFile(p, []byte(corrupt), 0o600))
	if _, _, err := scanResults(p, true, 2, false); err == nil {
		t.Fatal("corrupt interior line accepted")
	}
	if data, _ := os.ReadFile(p); string(data) != corrupt {
		t.Fatalf("file changed: %q", data)
	}
	f774OK(t, os.WriteFile(p, []byte("{\"custom_id\":\"first\",\"response\":{\"status_code\":200,\"body\":{}}}\n{\"custom_id\":\"sec"), 0o600))
	ids, _, err := scanResults(p, true, 2, false)
	f774OK(t, err)
	if len(ids) != 1 || ids[0] != "first" {
		t.Fatalf("ids %v", ids)
	}
	if data, _ := os.ReadFile(p); string(data) != "{\"custom_id\":\"first\",\"response\":{\"status_code\":200,\"body\":{}}}\n" {
		t.Fatalf("torn tail not cut: %q", data)
	}
	if _, _, err := scanResults(filepath.Join(t.TempDir(), "absent"), true, 2, false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("absent: %v", err)
	}
}

// STORAGE-002: a batch resumed with results that can't be read back sends
// nothing more and ends failed with its files as they were; an input file
// that can't be read fails the batch instead of running part of it.
func TestFix0774RecoveryUnreadable(t *testing.T) {
	be := &f76Backend{}
	raw := `{"admin_key":"` + adminKey + `",` + a123Limits +
		`"models":[{"name":"m","backends":[{"url":"http://gpu.invalid/v1","max_concurrent":8}]}]}`
	s, _ := a14Server(t, raw, be.rt)
	tok, key, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	f774OK(t, err)
	w := f76Upload(t, s, tok, "batch", f76Lines(3, func(int) string { return "m" }))
	var in fileObj
	f76JSON(t, w, &in)
	m := s.batches
	m.mu.Lock()
	m.ctx = context.Background()
	m.mu.Unlock()

	b := &batchRec{ID: "batch_" + strings.Repeat("2", 24), Object: "batch", KeyID: key.ID, InputFileID: in.ID, Endpoint: "/v1/chat/completions", Status: "in_progress", CreatedAt: time.Now().Unix()}
	out := filepath.Join(s.files.dir, b.ID+".output.partial")
	corrupt := "{\"custom_id\":\"c-0\"}\nbroken\n{\"custom_id\":\"c-2\"}\n"
	f774OK(t, os.WriteFile(out, []byte(corrupt), 0o600))
	m.mu.Lock()
	m.recs[b.ID] = b
	m.mu.Unlock()
	m.start(b, true)
	m.mu.Lock()
	r := m.runs[b.ID]
	if r == nil || len(r.pending) != 0 || r.stopping != "storage" {
		m.mu.Unlock()
		t.Fatalf("run %+v", r)
	}
	m.finish(r)
	m.mu.Unlock()
	if b.Status != "failed" || b.OutputFileID == nil {
		t.Fatalf("batch %+v", b)
	}
	if data, _ := os.ReadFile(s.files.path(*b.OutputFileID)); string(data) != corrupt {
		t.Fatalf("results changed: %q", data)
	}
	if n := be.count("line-1"); n != 0 {
		t.Fatalf("sent again: %d", n)
	}

	// The input itself can't be read past its start.
	f774OK(t, os.Remove(s.files.path(in.ID)))
	f774OK(t, os.Mkdir(s.files.path(in.ID), 0o700))
	if _, _, err := m.validate(key.ID, in.ID, "/v1/chat/completions", 100, 1<<20); err == nil {
		t.Fatal("unreadable input validated")
	}
}

// STORAGE-003: a cancellation that can't be saved is reported, on both
// APIs; once saved it survives a restart.
func TestFix0774CancelNotSaved(t *testing.T) {
	be := &f76Backend{block: make(chan struct{})}
	s, _ := f76Server(t, "", be)
	t.Cleanup(func() { close(be.block) })
	tok, _, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
	f774OK(t, err)
	id := f76Batch(t, s, tok, f76Lines(3, func(int) string { return "m" }))
	f76Wait(t, s, tok, id, func(b batchRec) bool { return b.Status == "in_progress" })
	m := s.batches
	m.mu.Lock()
	dir := m.dir
	m.dir = filepath.Join(dir, id+".json") // a file, not a directory: saves fail
	m.mu.Unlock()
	if w := f74Do(s, "POST", "/v1/batches/"+id+"/cancel", tok, "", ""); w.Code != 500 || !strings.Contains(w.Body.String(), "storage_error") {
		t.Fatalf("client cancel: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "POST", "/admin/batches/"+id+"/cancel", adminKey, "", ""); w.Code != 500 {
		t.Fatalf("admin cancel: %d %s", w.Code, w.Body)
	}
	if disk, _ := newBatchManager(s, filepath.Dir(dir)).get(id); disk.Status != "in_progress" {
		t.Fatalf("on disk: %s", disk.Status)
	}
	m.mu.Lock()
	m.dir = dir
	m.mu.Unlock()
	if w := f74Do(s, "POST", "/v1/batches/"+id+"/cancel", tok, "", ""); w.Code != 200 {
		t.Fatalf("cancel again: %d %s", w.Code, w.Body)
	}
	disk, _ := newBatchManager(s, filepath.Dir(dir)).get(id)
	if disk.Status != "cancelling" && disk.Status != "cancelled" {
		t.Fatalf("after restart: %s", disk.Status)
	}
}

// RESILIENCE-001: a backend's 429 on a request that isn't safe to send
// twice (store: true) isn't sent again; a stateless one still is.
func TestFix0774Batch429(t *testing.T) {
	for _, stored := range []bool{true, false} {
		t.Run(fmt.Sprint("stored=", stored), func(t *testing.T) {
			be := &f76Backend{fail: func(_ string, n int) int {
				if n == 1 {
					return http.StatusTooManyRequests
				}
				return 0
			}}
			s, off := f76Server(t, "", be)
			tok, _, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
			f774OK(t, err)
			row := f76Lines(1, func(int) string { return "m" })
			if stored {
				row = strings.Replace(row, `"model":`, `"store":true,"model":`, 1)
			}
			id := f76Batch(t, s, tok, row)
			deadline := time.Now().Add(10 * time.Second)
			for {
				if b, _ := s.batches.get(id); b.terminal() {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("stuck")
				}
				if be.count("line-0") > 0 {
					s.router.Load().exact["m"].Backends[0].busyUntil.Store(0)
				}
				off.Add(int64(time.Minute))
				s.batches.poke()
				time.Sleep(5 * time.Millisecond)
			}
			b, _ := s.batches.get(id)
			if stored {
				if be.count("line-0") != 1 || b.RequestCounts.Failed != 1 {
					t.Fatalf("stored request sent %d times; %+v", be.count("line-0"), b.RequestCounts)
				}
				return
			}
			if be.count("line-0") != 2 || b.RequestCounts.Completed != 1 {
				t.Fatalf("stateless request sent %d times; %+v", be.count("line-0"), b.RequestCounts)
			}
		})
	}
}

// PERF-001: a scrape counts stored bytes from memory, not by reading every
// file's metadata; the count follows files added and removed.
func TestFix0774GaugesFromMemory(t *testing.T) {
	d := t.TempDir()
	s := &Server{files: newFileStore(d)}
	s.cfg.Store(&Config{})
	s.batches = newBatchManager(s, d)
	f774OK(t, s.files.ensure())
	for i := range 3 {
		id := fmt.Sprintf("file-%024x", i)
		data, _ := json.Marshal(fileObj{ID: id, KeyID: "k", Bytes: 128})
		f774OK(t, os.WriteFile(s.files.metaPath(id), data, 0o600))
	}
	if _, n := s.batchGauges(); n != 384 {
		t.Fatalf("first scrape %d", n)
	}
	// Read once: a metadata file changed behind its back isn't reread.
	f774OK(t, os.Remove(s.files.metaPath(fmt.Sprintf("file-%024x", 0))))
	if _, n := s.batchGauges(); n != 384 {
		t.Fatalf("metadata reread at a scrape: %d", n)
	}
	src := filepath.Join(s.files.dir, "src")
	f774OK(t, os.WriteFile(src, make([]byte, 10), 0o600))
	f, err := s.files.add(src, fileObj{KeyID: "k"})
	f774OK(t, err)
	if _, n := s.batchGauges(); n != 394 {
		t.Fatalf("after add %d", n)
	}
	f774OK(t, s.files.remove(f.ID))
	if _, n := s.batchGauges(); n != 384 {
		t.Fatalf("after remove %d", n)
	}
	s.batches.recs["batch_x"] = &batchRec{ID: "batch_x", Status: "in_progress"}
	if st, _ := s.batchGauges(); st["in_progress"] != 1 {
		t.Fatalf("statuses %v", st)
	}
}

// f774Run is a run of one batch whose partial files exist, as the
// scheduler leaves them, with completed results counted.
func f774Run(t *testing.T, completed int) (*batchManager, *batchRun) {
	d := t.TempDir()
	s := &Server{files: newFileStore(d)}
	s.cfg.Store(&Config{})
	f774OK(t, s.files.ensure())
	m := newBatchManager(s, d)
	b := &batchRec{ID: "batch_" + strings.Repeat("1", 24), KeyID: "k", Status: "in_progress", RequestCounts: batchCounts{Total: completed, Completed: completed}}
	file := func(n string) *os.File {
		f, err := os.Create(filepath.Join(s.files.dir, n))
		f774OK(t, err)
		return f
	}
	r := &batchRun{rec: b, in: file("in"), out: file(b.ID + ".output.partial"), er: file(b.ID + ".errors.partial")}
	r.outPath, r.errPath = r.out.Name(), r.er.Name()
	m.recs[b.ID], m.runs[b.ID] = b, r
	for i := range completed {
		r.lines = append(r.lines, batchLine{customID: fmt.Sprintf("c-%d", i)})
		_, err := fmt.Fprintf(r.out, `{"custom_id":"c-%d","response":{"status_code":200,"body":{}}}`+"\n", i)
		f774OK(t, err)
	}
	return m, r
}

func f774Lost(b *batchRec) bool {
	if b.Errors == nil {
		return false
	}
	for _, e := range b.Errors.Data {
		if e.Code == "results_lost" {
			return true
		}
	}
	return false
}

// Result files damaged at every stage of publication (before seal, after
// seal, after the move, after the metadata) and on either side fail the
// batch with results_lost and keep what is left, never complete it.
func TestFix0775ResultIntegrity(t *testing.T) {
	for _, stage := range []string{"before seal", "after seal", "after rename", "after metadata"} {
		for _, side := range []string{"output", "errors"} {
			for _, fault := range []string{"intact", "empty", "invalid", "short", "torn", "duplicate", "foreign", "changed", "missing", "unreadable"} {
				if stage == "before seal" && fault == "changed" {
					continue
				}
				if stage != "before seal" && fault == "unreadable" {
					continue
				}
				t.Run(stage+"/"+side+"/"+fault, func(t *testing.T) {
					m, r := f774Run(t, 2)
					b := r.rec
					// One success and one failure, so even intact totals cannot conceal
					// swapping an id or counting the same request in both files.
					b.RequestCounts = batchCounts{Total: 2, Completed: 1, Failed: 1}
					good := []byte("{\"custom_id\":\"c-0\",\"response\":{\"status_code\":200,\"body\":{}}}\n")
					bad := []byte("{\"custom_id\":\"c-1\",\"error\":{\"code\":\"failed\"}}\n")
					f774OK(t, os.WriteFile(r.outPath, good, 0600))
					f774OK(t, os.WriteFile(r.errPath, bad, 0600))
					path, id, original, self, other := r.outPath, &b.OutID, good, "c-0", "c-1"
					if side == "errors" {
						path, id, original, self, other = r.errPath, &b.ErrID, bad, "c-1", "c-0"
					}
					if stage != "before seal" {
						m.seal(r)
						if b.FinalStatus != "completed" || b.OutDigest == "" || b.ErrDigest == "" || b.public().OutDigest != "" || b.public().ErrDigest != "" {
							t.Fatal("invalid intent")
						}
						if stage == "after rename" {
							f774OK(t, os.Rename(path, m.s.files.path(*id)))
							path = m.s.files.path(*id)
						}
						if stage == "after metadata" {
							_, err := m.s.files.place(*id, path, fileObj{KeyID: b.KeyID, BatchID: b.ID})
							f774OK(t, err)
							path = m.s.files.path(*id)
						}
					}
					data := string(original)
					switch fault {
					case "empty":
						data = ""
					case "invalid":
						data = "broken\n"
					case "short":
						data = data[:len(data)/2]
					case "torn":
						data += "{"
					case "duplicate":
						data = strings.Replace(data, self, other, 1)
					case "foreign":
						data = strings.Replace(data, self, "c-x", 1)
					case "changed":
						data = strings.Replace(data, "{", "{ ", 1)
					case "missing":
						f774OK(t, os.Remove(path))
					case "unreadable":
						f774OK(t, os.Remove(path))
						f774OK(t, os.Mkdir(path, 0700))
					}
					if fault != "missing" && fault != "unreadable" {
						f774OK(t, os.WriteFile(path, []byte(data), 0600))
					}
					if stage == "before seal" {
						m.seal(r)
					}
					// Reload just the durable intent, as after process loss.
					recovered := newBatchManager(m.s, filepath.Dir(m.dir))
					b = recovered.recs[b.ID]
					if b == nil {
						t.Fatal("intent missing")
					}
					f774OK(t, recovered.publish(b))
					if fault == "intact" {
						if b.Status != "completed" || b.OutputFileID == nil || b.ErrorFileID == nil || f774Lost(b) {
							t.Fatalf("intact results rejected: %+v", b)
						}
						return
					}
					if b.Status != "failed" || b.CompletedAt != nil || b.FailedAt == nil || !f774Lost(b) {
						t.Fatalf("damage not reported: %+v", b)
					}
					if fault != "missing" && fault != "unreadable" && data != "" {
						got := b.OutputFileID
						if side == "errors" {
							got = b.ErrorFileID
						}
						if got == nil {
							t.Fatal("evidence missing")
						}
						actual, err := os.ReadFile(m.s.files.path(*got))
						f774OK(t, err)
						if string(actual) != data {
							t.Fatal("changed damaged evidence")
						}
					}
				})
			}
		}
	}
}

// A resumed batch whose stored results disagree with its checkpoint or its
// input stops without sending anything.
func TestFix0775DamagedCheckpoint(t *testing.T) {
	for _, fault := range []string{"behind", "missing", "duplicate", "foreign", "wrong file"} {
		t.Run(fault, func(t *testing.T) {
			be := &f76Backend{}
			raw := `{"admin_key":"` + adminKey + `",` + a123Limits + `"models":[{"name":"m","backends":[{"url":"http://gpu.invalid/v1","max_concurrent":8}]}]}`
			s, _ := a14Server(t, raw, be.rt)
			tok, key, err := s.keys.AddWith(Key{Name: "fixture", Batches: true})
			f774OK(t, err)
			var in fileObj
			f76JSON(t, f76Upload(t, s, tok, "batch", f76Lines(3, func(int) string { return "m" })), &in)
			m := s.batches
			b := &batchRec{ID: "batch_" + strings.Repeat("2", 24), KeyID: key.ID, InputFileID: in.ID, Endpoint: "/v1/chat/completions", Status: "in_progress", CreatedAt: time.Now().Unix(), RequestCounts: batchCounts{Total: 3, Completed: 1}}
			data := "{\"custom_id\":\"c-0\",\"response\":{\"status_code\":200,\"body\":{}}}\n"
			switch fault {
			case "behind":
				b.RequestCounts.Completed = 2
			case "duplicate":
				data += data
			case "foreign":
				data = strings.Replace(data, "c-0", "c-x", 1)
			case "wrong file":
				data = "{\"custom_id\":\"c-0\",\"error\":{\"code\":\"failed\"}}\n"
			}
			if fault != "missing" {
				f774OK(t, os.WriteFile(filepath.Join(s.files.dir, b.ID+".output.partial"), []byte(data), 0600))
			}
			m.ctx = context.Background()
			m.recs[b.ID] = b
			m.start(b, true)
			r := m.runs[b.ID]
			if r == nil || len(r.pending) != 0 || r.stopping != "storage" {
				t.Fatal("damaged results scheduled more requests")
			}
			m.finish(r)
			if b.Status != "failed" || be.count("line-0")+be.count("line-1")+be.count("line-2") != 0 {
				t.Fatal("resume failed open")
			}
		})
	}
}

// A result file
// emptied or made invalid before or after the batch is sealed ended
// "completed" in three of these cases; every one must fail with
// results_lost, and the intact control complete.
func TestFix0775Observation(t *testing.T) {
	for _, fault := range []string{"intact", "before-empty", "before-invalid", "after-empty", "after-invalid"} {
		t.Run(fault, func(t *testing.T) {
			m, r := f774Run(t, 2)
			m.mu.Lock()
			defer m.mu.Unlock()
			switch fault {
			case "before-empty":
				f774OK(t, os.Truncate(r.outPath, 0))
			case "before-invalid":
				f774OK(t, os.WriteFile(r.outPath, []byte("broken\n"), 0o600))
			}
			m.seal(r)
			switch fault {
			case "after-empty":
				f774OK(t, os.Truncate(r.outPath, 0))
			case "after-invalid":
				f774OK(t, os.WriteFile(r.outPath, []byte("broken\n"), 0o600))
			}
			b := r.rec
			f774OK(t, m.publish(b))
			if fault == "intact" {
				if b.Status != "completed" || f774Lost(b) || b.OutputFileID == nil {
					t.Fatalf("intact control rejected: %+v", b)
				}
				st, err := os.Stat(m.s.files.path(*b.OutputFileID))
				f774OK(t, err)
				if st.Size() == 0 {
					t.Fatal("intact output empty")
				}
			} else if b.Status != "failed" || !f774Lost(b) || b.CompletedAt != nil {
				t.Fatalf("reported success or lost the failure: %+v", b)
			}
		})
	}
}
