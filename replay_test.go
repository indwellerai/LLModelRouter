package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"
)

// H8: new content under an old, unchanged mtime is still a change.
func TestUnchangedComparesContent(t *testing.T) {
	p := filepath.Join(t.TempDir(), "keys.json")
	os.WriteFile(p, []byte("old"), 0o600)
	old := time.Now().Add(-time.Hour)
	os.Chtimes(p, old, old)
	sum := sha256.Sum256([]byte("old"))
	st, _ := os.Stat(p)
	if !unchanged(p, st.ModTime(), st.ModTime(), sum) {
		t.Fatal("same content and time is unchanged")
	}
	os.WriteFile(p, []byte("new"), 0o600)
	os.Chtimes(p, old, old) // cp -p / rsync -t
	st, _ = os.Stat(p)
	if unchanged(p, st.ModTime(), st.ModTime(), sum) {
		t.Fatal("new content under a preserved mtime must count as changed")
	}
}

// H3: replay safety is judged on what is sent (an override turning store on)
// and hosted tools count as side effects.
func TestReplayJudgedOnPayload(t *testing.T) {
	var first, second atomic.Int32
	a := hangUp(t, &first)
	b := hangUp(t, &second)
	e := newTestEnv(t, []ModelConfig{{Name: "m", Overrides: map[string]json.RawMessage{"store": json.RawMessage("true")},
		Backends: []BackendConfig{{URL: a.URL + "/v1", Metrics: "off"}, {URL: b.URL + "/v1", Metrics: "off", Priority: 1}}}})
	e.do(t, "POST", "/v1/responses", e.token, `{"model":"m","input":"hi","store":false}`)
	if second.Load() != 0 {
		t.Fatal("the override made it a stored request, which was then replayed")
	}
	if replaySafe("/responses", map[string]json.RawMessage{"store": json.RawMessage("false"), "tools": json.RawMessage(`[{"type":"mcp","server_url":"x"}]`)}, false) {
		t.Fatal("a hosted MCP tool is a side effect")
	}
	if !replaySafe("/responses", map[string]json.RawMessage{"store": json.RawMessage("false"), "tools": json.RawMessage(`[{"type":"function","name":"f"}]`)}, false) {
		t.Fatal("function tools run on the client")
	}
}

// M5: a body lookup stops at its entry, stops when the caller leaves, and a
// file that can't be read isn't reported as a missing entry.
func TestA23BodyLookup(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	b := openBodyLog(dir)
	id := newBodyID(now)
	b.write(bodyEntry{ID: id, Time: now, Model: "m"})
	b.Close()
	// A broken line after the entry would fail the read if it were reached.
	path := filepath.Join(dir, now.Local().Format("2006-01-02")+".jsonl")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString(strings.Repeat("x", 1<<20) + "\n")
	f.Close()
	sr := &stopReader{r: strings.NewReader("a\nb\n"), ctx: context.Background()}
	if e, err := b.get(context.Background(), id); err != nil || e.ID != id {
		t.Fatalf("lookup: %v %v", e, err)
	}
	sr.stop = true
	if n, err := sr.Read(make([]byte, 4)); n != 0 || err != io.EOF {
		t.Fatalf("stopped reader: %d %v", n, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.get(ctx, newBodyID(now)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled lookup: %v", err)
	}
	// A directory where the day's file should be: a read error, not "no such entry".
	day := now.AddDate(0, 0, -1)
	if err := os.Mkdir(filepath.Join(dir, day.Local().Format("2006-01-02")+".jsonl"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := b.get(context.Background(), newBodyID(day)); err == nil || errors.Is(err, errNoBody) {
		t.Fatalf("unreadable day: %v", err)
	}
	if _, err := b.get(context.Background(), newBodyID(now.AddDate(0, 0, -3))); !errors.Is(err, errNoBody) {
		t.Fatalf("missing day: %v", err)
	}
}

func TestF77Feedback(t *testing.T) {
	s, _ := f77Server(t, "")
	tok, k, _ := s.keys.AddWith(Key{Name: "app"})
	other, _, _ := s.keys.AddWith(Key{Name: "other"})
	if w := f74Do(s, "POST", "/v1/chat/completions", tok, f77Chat("hi", false), "", "X-Request-Id", "req-abc"); w.Code != 200 {
		t.Fatalf("chat: %d", w.Code)
	}
	rate := func(token, body string) *httpRecorder {
		w := f74Do(s, "POST", "/v1/feedback", token, body, "")
		return &httpRecorder{w.Code, w.Body.String()}
	}
	if w := rate(tok, `{"request_id":"req-abc","rating":1,"comment":"good\u0007 answer"}`); w.code != 200 || !strings.Contains(w.body, `"model":"m"`) {
		t.Fatalf("rate: %+v", w)
	}
	for name, tc := range map[string]struct {
		token, body string
		code        int
		errCode     string
	}{
		"another key's request": {other, `{"request_id":"req-abc","rating":1}`, 404, "request_not_found"},
		"unknown request":       {tok, `{"request_id":"req-nope","rating":1}`, 404, "request_not_found"},
		"rating 2":              {tok, `{"request_id":"req-abc","rating":2}`, 400, "invalid_rating"},
		"no rating":             {tok, `{"request_id":"req-abc"}`, 400, "invalid_rating"},
		"no request id":         {tok, `{"rating":1}`, 400, "missing_request_id"},
		"long comment":          {tok, `{"request_id":"req-abc","rating":1,"comment":"` + strings.Repeat("x", 2001) + `"}`, 400, "comment_too_long"},
	} {
		if w := rate(tc.token, tc.body); w.code != tc.code || !strings.Contains(w.body, tc.errCode) {
			t.Errorf("%s: %+v", name, w)
		}
	}
	// A later rating replaces the earlier one.
	if w := rate(tok, `{"request_id":"req-abc","rating":-1,"comment":"changed my mind"}`); w.code != 200 {
		t.Fatalf("re-rate: %+v", w)
	}
	var out struct {
		Summary []feedbackSum   `json:"summary"`
		Recent  []feedbackEntry `json:"recent"`
	}
	f76JSON(t, f74Do(s, "GET", "/admin/feedback", viewerKey, "", ""), &out)
	if len(out.Summary) != 1 || out.Summary[0].Up != 0 || out.Summary[0].Down != 1 || len(out.Recent) != 1 || out.Recent[0].Comment != "changed my mind" || out.Recent[0].KeyID != k.ID {
		t.Fatalf("admin feedback %+v", out)
	}
	// Kept on disk, the latest per request.
	fs := openFeedback(s.cfg.Load().DataDir)
	if got := fs.since(time.Time{}); len(got) != 1 || got[0].Rating != -1 {
		t.Fatalf("reloaded %+v", got)
	}
	data, _ := os.ReadFile(filepath.Join(s.cfg.Load().DataDir, "feedback.jsonl"))
	if strings.Contains(string(data), "\u0007") {
		t.Fatal("a control character was stored")
	}
}

func TestF77ReplayOne(t *testing.T) {
	s, _ := f77Server(t, "")
	tok, k, _ := s.keys.AddWith(Key{Name: "logged", LogBodies: true})
	for _, stream := range []bool{false, true} {
		id := f77Logged(t, s, tok, f77Chat("dessert?", stream))
		w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"`+id+`","model":"m2"}`, "")
		var rep f77Replay
		f76JSON(t, w, &rep)
		if w.Code != 200 || rep.Prompt != "dessert?" || rep.Original.Text != "apple pie" || rep.Original.Model != "m" || rep.Original.CompletionTokens != 2 ||
			rep.Replay.Text != "apple tart" || rep.Replay.Model != "m2" || rep.Replay.Status != 200 || rep.Replay.CompletionTokens != 2 || rep.Identical || rep.Similarity < 0.3 || rep.Similarity > 0.34 {
			t.Fatalf("stream %v: %d %+v", stream, w.Code, rep)
		}
		r := s.usage.Recent(1)[0]
		if r.User != "(replay)" || r.Variant != "replay" || r.ReplayOf != id || r.Model != "m2" || r.Stream {
			t.Fatalf("replay record %+v", r)
		}
	}
	if today, _ := s.usage.KeyTokens(k.ID, time.Now()); today != 10 {
		t.Fatalf("the logging key was charged %d tokens (its own two requests are 10)", today)
	}
	if a := f74Actions(t, s, "?action=replay"); len(a) != 2 || a[0].Detail["model"] != "m2" {
		t.Fatalf("action log: %+v", a)
	}
	// Not replayable, unknown model, a viewer.
	if w := a14Request(s, tok, "/v1/embeddings", `{"model":"m","input":"x"}`); w.Code != 200 {
		t.Fatal(w.Code)
	}
	emb := s.usage.Recent(1)[0].BodyID
	time.Sleep(200 * time.Millisecond)
	if w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"`+emb+`","model":"m2"}`, ""); w.Code != 400 || !strings.Contains(w.Body.String(), "not_replayable") {
		t.Fatalf("embeddings: %d %s", w.Code, w.Body)
	}
	if w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"b-x","model":"nope"}`, ""); w.Code != 400 {
		t.Fatalf("unknown model: %d", w.Code)
	}
	for _, m := range []string{"GET", "POST"} {
		if w := f74Do(s, m, "/admin/replays", viewerKey, `{}`, ""); w.Code != 403 {
			t.Fatalf("viewer %s: %d", m, w.Code)
		}
	}
}

func TestF77ReplayJob(t *testing.T) {
	s, ans := f77Server(t, "")
	tok, _, _ := s.keys.AddWith(Key{Name: "logged", LogBodies: true})
	for i := range 5 {
		f77Logged(t, s, tok, f77Chat(fmt.Sprintf("q%d", i), i%2 == 1))
	}
	if w := f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m2","target":"m","count":3}`, ""); w.Code != 400 || !strings.Contains(w.Body.String(), "nothing_to_replay") {
		t.Fatalf("no logged requests of m2: %d %s", w.Code, w.Body)
	}
	w := f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2","count":3}`, "")
	var job replayJob
	f76JSON(t, w, &job)
	if w.Code != 200 || job.Total != 3 || job.Status != "running" || len(job.Items) != 0 {
		t.Fatalf("create: %d %+v", w.Code, job)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		f76JSON(t, f74Do(s, "GET", "/admin/replays/"+job.ID, adminKey, "", ""), &job)
		if job.Status != "running" || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if job.Status != "done" || job.Done != 3 || len(job.Items) != 3 || job.Summary["original"].Requests != 3 || job.Summary["replay"].Requests != 3 ||
		job.IdenticalRate != 0 || job.MeanSimilarity < 0.3 || job.MeanSimilarity > 0.34 || job.Items[0].Prompt != "q4" || job.Items[0].Replay.Text != "apple tart" {
		t.Fatalf("job %+v", job)
	}
	var list struct {
		Replays []replayJob `json:"replays"`
	}
	f76JSON(t, f74Do(s, "GET", "/admin/replays", adminKey, "", ""), &list)
	if len(list.Replays) != 1 || len(list.Replays[0].Items) != 0 {
		t.Fatalf("list %+v", list)
	}
	// Cancel a running one; delete one.
	h := make(chan struct{})
	ans.hold.Store(&h)
	f76JSON(t, f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2","count":5}`, ""), &job)
	if w := f74Do(s, "POST", "/admin/replays/"+job.ID+"/cancel", adminKey, "", ""); w.Code != 200 {
		t.Fatalf("cancel: %d", w.Code)
	}
	close(h)
	deadline = time.Now().Add(5 * time.Second)
	for {
		f76JSON(t, f74Do(s, "GET", "/admin/replays/"+job.ID, adminKey, "", ""), &job)
		if job.Finished != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if job.Status != "cancelled" || job.Done == 5 {
		t.Fatalf("cancelled job %+v", job)
	}
	if w := f74Do(s, "DELETE", "/admin/replays/"+job.ID, adminKey, "", ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := f74Do(s, "GET", "/admin/replays/"+job.ID, adminKey, "", ""); w.Code != 404 {
		t.Fatalf("deleted: %d", w.Code)
	}
	if _, err := os.Stat(filepath.Join(s.replays.dir, job.ID+".json")); !os.IsNotExist(err) {
		t.Fatal("a deleted job's file is still there")
	}
	// Older than request_log_days: pruned. Running at a stop: interrupted.
	s.replays.prune(time.Now().Add(8*24*time.Hour), 7*24*time.Hour)
	if f76JSON(t, f74Do(s, "GET", "/admin/replays", adminKey, "", ""), &list); len(list.Replays) != 0 {
		t.Fatalf("not pruned: %+v", list)
	}
	os.MkdirAll(s.replays.dir, 0o700)
	os.WriteFile(filepath.Join(s.replays.dir, "rpl_0123456789abcdef.json"), []byte(`{"id":"rpl_0123456789abcdef","status":"running"}`), 0o600)
	if m := newReplayManager(s, s.cfg.Load().DataDir); m.jobs["rpl_0123456789abcdef"].Status != "interrupted" {
		t.Fatalf("%+v", m.jobs["rpl_0123456789abcdef"])
	}
}

func TestF77Helpers(t *testing.T) {
	if txt, fin := answerText(`{"choices":[{"message":{"content":"hi"},"finish_reason":"length"}]}`); txt != "hi" || fin != "length" {
		t.Fatal(txt, fin)
	}
	if txt, _ := answerText(`{"choices":[{"text":"done"}]}`); txt != "done" {
		t.Fatal(txt)
	}
	if txt, _ := answerText("streamed words"); txt != "streamed words" {
		t.Fatal(txt)
	}
	if p := lastPrompt([]byte(`{"messages":[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":[{"type":"text","text":"c"},{"type":"image_url"}]}]}`)); p != "c" {
		t.Fatal(p)
	}
	if p := lastPrompt([]byte(`{"prompt":"complete me"}`)); p != "complete me" {
		t.Fatal(p)
	}
	for _, tc := range []struct {
		a, b string
		want float64
	}{{"apple pie", "apple tart", 1.0 / 3}, {"Same words.", "same, WORDS", 1}, {"", "", 1}, {"x", "", 0}} {
		if got := similarity(tc.a, tc.b); got < tc.want-1e-9 || got > tc.want+1e-9 {
			t.Errorf("similarity(%q, %q) = %v", tc.a, tc.b, got)
		}
	}
}

// f77Answers: gpu.invalid (model m) answers "apple pie", gpu2.invalid
// (model m2) "apple tart"; streamed when asked; gpu2 can be held.
type f77Answers struct {
	hold    atomic.Pointer[chan struct{}]
	replays atomic.Int64 // requests to m2 (gpu2.invalid), the replay target
}

func (f *f77Answers) rt(r *http.Request) (*http.Response, error) {
	b, _ := io.ReadAll(r.Body)
	var body map[string]any
	json.Unmarshal(b, &body)
	text := "apple pie"
	if r.URL.Host == "gpu2.invalid" {
		f.replays.Add(1)
		text = "apple tart"
		if h := f.hold.Load(); h != nil {
			select {
			case <-*h:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
	}
	if strings.HasSuffix(r.URL.Path, "/embeddings") {
		return a14Response(r, "application/json", strings.NewReader(`{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1]}],"usage":{"prompt_tokens":1,"total_tokens":1}}`)), nil
	}
	if body["stream"] == true {
		return a14Response(r, "text/event-stream", strings.NewReader(
			`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"`+text+`"},"finish_reason":null}]}`+"\n\n"+
				`data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\n"+
				`data: {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`+"\n\ndata: [DONE]\n\n")), nil
	}
	return a14Response(r, "application/json", strings.NewReader(`{"id":"x","object":"chat.completion","model":"upstream","choices":[{"index":0,"message":{"role":"assistant","content":"`+text+`"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`)), nil
}

func f77Server(t *testing.T, extra string) (*Server, *f77Answers) {
	t.Helper()
	f := &f77Answers{}
	raw := `{"admin_key":"` + adminKey + `","viewer_key":"` + viewerKey + `",` + a123Limits + extra +
		`"models":[{"name":"m","backends":[{"url":"http://gpu.invalid/v1","max_concurrent":8}]},{"name":"m2","backends":[{"url":"http://gpu2.invalid/v1","max_concurrent":8}]}]}`
	s, _ := a14Server(t, raw, f.rt)
	return s, f
}

type httpRecorder struct {
	code int
	body string
}

// f77Logged sends a request with a logging key and waits for its body.
func f77Logged(t *testing.T, s *Server, tok, body string) string {
	t.Helper()
	before := ""
	if rs := s.usage.Recent(1); len(rs) > 0 {
		before = rs[0].RID
	}
	if w := a14Request(s, tok, "/v1/chat/completions", body); w.Code != 200 {
		t.Fatalf("request: %d %s", w.Code, w.Body)
	}
	r := s.usage.Recent(1)[0]
	if r.RID == before || r.BodyID == "" {
		t.Fatalf("no body logged: %+v", r)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := s.bodies.get(t.Context(), r.BodyID); err == nil {
			return r.BodyID
		}
		if time.Now().After(deadline) {
			t.Fatal("the body never reached the log")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type f77Replay struct {
	Prompt     string     `json:"prompt"`
	Original   replaySide `json:"original"`
	Replay     replaySide `json:"replay"`
	Similarity float64    `json:"similarity"`
	Identical  bool       `json:"identical"`
}

// OBS-007: answers that differ after the 16 KB kept aren't identical, and
// the replay's served_by is the route that answered, not the backend's name
// for its model.
func TestFix0771ReplayComparison(t *testing.T) {
	raw := f75Config("", "", "")
	s, _ := a14Server(t, raw, func(r *http.Request) (*http.Response, error) {
		suffix := "A"
		if r.URL.Host == "next.invalid" {
			suffix = "B"
		}
		body := `{"id":"x","object":"chat.completion","model":"physical","choices":[{"index":0,"message":{"role":"assistant","content":"` + strings.Repeat("x", maxReplayText) + suffix + `"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`
		return a14Response(r, "application/json", strings.NewReader(body)), nil
	})
	tok, _, err := s.keys.AddWith(Key{Name: "fixture", LogBodies: true})
	if err != nil {
		t.Fatal(err)
	}
	id := f77Logged(t, s, tok, f77Chat("fixture", false))
	w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"`+id+`","model":"m2"}`, "")
	var reply f77Replay
	f76JSON(t, w, &reply)
	if w.Code != 200 || reply.Identical || reply.Similarity == 1 && reply.Identical || reply.Replay.ServedBy != "" || !reply.Replay.Clipped || !reply.Original.Clipped {
		t.Fatalf("replay: %d identical=%v served_by=%q clipped=%v/%v", w.Code, reply.Identical, reply.Replay.ServedBy, reply.Original.Clipped, reply.Replay.Clipped)
	}
	if reply.Replay.UpstreamModel == "" {
		t.Fatalf("no upstream model: %+v", reply.Replay)
	}
	// Tool calls count.
	if answerKey(`{"choices":[{"message":{"content":"","tool_calls":[{"function":{"name":"f","arguments":"{\"a\":1}"}}]}}]}`) ==
		answerKey(`{"choices":[{"message":{"content":"","tool_calls":[{"function":{"name":"f","arguments":"{\"a\":2}"}}]}}]}`) {
		t.Fatal("different tool arguments compared equal")
	}
}

// LIFE-007: a job the router stops before it's done is interrupted, not
// done; cancelling a finished job keeps its status.
func TestFix0771InterruptedReplay(t *testing.T) {
	s, _ := f77Server(t, "")
	j := &replayJob{ID: "rpl_0000000000000000", Status: "running", Total: 1, Items: make([]replayItem, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.replays.run(ctx, j, []bodyEntry{{}})
	if j.Status != "interrupted" || j.Done != 0 {
		t.Fatalf("stopped job: %s %d/%d", j.Status, j.Done, j.Total)
	}
	j.Status = "done"
	s.replays.mu.Lock()
	s.replays.jobs[j.ID] = j
	s.replays.mu.Unlock()
	w := f74Do(s, "POST", "/admin/replays/"+j.ID+"/cancel", adminKey, "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"status":"done"`) || j.Status != "done" {
		t.Fatalf("cancel of a finished job: %d %s (%s)", w.Code, w.Body, j.Status)
	}
}

// SEC-007: expired feedback leaves memory and disk; expired replay jobs
// can't be read and are deleted without anyone listing them.
func TestFix0771Retention(t *testing.T) {
	d := t.TempDir()
	old := feedbackEntry{Time: time.Now().Add(-feedbackKeep - time.Hour), Comment: "fixture-old", KeyID: "k", RID: "1"}
	b, _ := json.Marshal(old)
	p := filepath.Join(d, "feedback.jsonl")
	if err := os.WriteFile(p, append(b, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	f := openFeedback(d)
	if onDisk, _ := os.ReadFile(p); len(f.all) != 0 || bytes.Contains(onDisk, []byte("fixture-old")) {
		t.Fatalf("at open: %d in memory, on disk %q", len(f.all), onDisk)
	}
	// One that expires while the router runs.
	if err := f.add(feedbackEntry{Time: time.Now(), Comment: "fixture-new", KeyID: "k", RID: "2"}); err != nil {
		t.Fatal(err)
	}
	f.add(feedbackEntry{Time: time.Now().Add(time.Hour), Comment: "fixture-kept", KeyID: "k", RID: "3"})
	f.prune(time.Now().Add(feedbackKeep + time.Minute))
	onDisk, _ := os.ReadFile(p)
	if len(f.all) != 1 || f.byID["k\x002"] != nil || bytes.Contains(onDisk, []byte("fixture-new")) || !bytes.Contains(onDisk, []byte("fixture-kept")) {
		t.Fatalf("after prune: %d in memory, on disk %q", len(f.all), onDisk)
	}

	s, _ := f77Server(t, "")
	j := &replayJob{ID: "rpl_00000000000000aa", Status: "done", Created: time.Now().Add(-s.replayKeep() - time.Hour)}
	s.replays.mu.Lock()
	s.replays.jobs[j.ID] = j
	s.replays.save(j)
	s.replays.mu.Unlock()
	if w := f74Do(s, "GET", "/admin/replays/"+j.ID, adminKey, "", ""); w.Code != http.StatusNotFound {
		t.Fatalf("expired job read: %d", w.Code)
	}
	s.replays.prune(time.Now(), s.replayKeep()) // as housekeep does
	if _, err := os.Stat(filepath.Join(s.replays.dir, j.ID+".json")); !os.IsNotExist(err) {
		t.Fatalf("expired job still on disk: %v", err)
	}
}

// f786Streamed is a streamed answer's keys as it's logged: its text, and
// its record when one is kept (bodyCapture.answer).
func f786Streamed(events ...string) answerKeys {
	var c bodyCapture
	defer c.release()
	for _, e := range events {
		c.event([]byte("data: " + e + "\n\n"))
	}
	_, k := original(&bodyEntry{Streamed: true, Response: c.response(), Answer: c.answer()})
	return k
}

// OBS-001: a streamed original and its buffered replay compare equal when
// their tool calls are, and different when they aren't.
func TestFix0773ReplayTextAndTool(t *testing.T) {
	capture := f786Streamed
	streamed := capture(`{"choices":[{"index":0,"delta":{"content":"Let me look."}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"lookup","arguments":""}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"q\":1}"}}]}}]}`)
	buffered := func(args string) string {
		return fmt.Sprintf(`{"choices":[{"index":0,"message":{"content":"Let me look.","tool_calls":[{"type":"function","function":{"name":"lookup","arguments":%q}}]},"finish_reason":"tool_calls"}]}`, args)
	}
	if _, same := compareAnswers(streamed, answerKey(buffered(`{"q":1}`))); !same {
		t.Fatalf("equal answers differ: %q vs %q", streamed, answerKey(buffered(`{"q":1}`)))
	}
	if _, same := compareAnswers(streamed, answerKey(buffered(`{"q":2}`))); same {
		t.Fatal("different arguments compared equal")
	}
	text := capture(`{"choices":[{"index":0,"delta":{"content":"hi"}}]}`)
	if _, same := compareAnswers(text, answerKey(`{"choices":[{"message":{"content":"hi"}}]}`)); !same {
		t.Fatal("equal text differs")
	}
}

// SEC-001: a replay item's prompt and answers leave with the logged request
// they came from, in a running job too.
func TestFix0773ReplayItemRetention(t *testing.T) {
	s, _ := f76Server(t, "", &f76Backend{})
	now := time.Now()
	keep := 7 * 24 * time.Hour
	j := &replayJob{ID: "rpl_00000000000000aa", Status: "running", Created: now, Total: 2, Items: []replayItem{
		{Time: now.Add(-8 * 24 * time.Hour), Prompt: "old secret", Original: replaySide{Text: "old answer"}},
		{Time: now.Add(-time.Hour), Prompt: "recent", Original: replaySide{Text: "recent answer"}},
	}}
	s.replays.mu.Lock()
	s.replays.jobs[j.ID] = j
	s.replays.mu.Unlock()
	s.replays.prune(now, keep)
	s.replays.mu.Lock()
	defer s.replays.mu.Unlock()
	if s.replays.jobs[j.ID] == nil {
		t.Fatal("running job deleted")
	}
	old, recent := j.Items[0], j.Items[1]
	if !old.Expired || old.Prompt != "" || old.Original.Text != "" {
		t.Fatalf("expired item kept: %+v", old)
	}
	if recent.Expired || recent.Prompt != "recent" {
		t.Fatalf("recent item blanked: %+v", recent)
	}
}

// OBS-002: feedback is taken on requests from the last 7 days only.
func TestFix0773FeedbackWindow(t *testing.T) {
	x := newReqIndex()
	x.add(&Record{ID: "old", KeyID: "k", Time: time.Now().Add(-8 * 24 * time.Hour)})
	x.add(&Record{ID: "new", KeyID: "k", Time: time.Now().Add(-time.Hour)})
	if _, ok := x.get("k", "old"); ok {
		t.Fatal("an 8-day-old request can be rated")
	}
	if _, ok := x.get("k", "new"); !ok {
		t.Fatal("a recent request can't be rated")
	}
}

// OBS-001: answers given as content parts, or split differently between
// choices, compare by what they say.
func TestFix0774CompareParts(t *testing.T) {
	parts := func(x string) string {
		return `{"choices":[{"message":{"content":[{"type":"text","text":"` + x + `"}]}}]}`
	}
	if _, same := compareAnswers(answerKey(parts("hello")), answerKey(parts("bye"))); same {
		t.Fatal("hello and bye compared identical")
	}
	if _, same := compareAnswers(answerKey(parts("hello")), answerKey(parts("hello"))); !same {
		t.Fatal("equal parts compared different")
	}
	if _, same := compareAnswers(answerKey(parts("hello")), answerKey(`{"choices":[{"message":{"content":"hello"}}]}`)); !same {
		t.Fatal("parts and the same string compared different")
	}
	two := func(a, b string) string {
		return `{"choices":[{"message":{"content":"` + a + `"}},{"message":{"content":"` + b + `"}}]}`
	}
	if _, same := compareAnswers(answerKey(two("ab", "c")), answerKey(two("a", "bc"))); same {
		t.Fatal("choices split differently compared identical")
	}
	img := `{"choices":[{"message":{"content":[{"type":"image_url","image_url":{"url":"x"}}]}}]}`
	img2 := strings.Replace(img, `"x"`, `"y"`, 1)
	if _, same := compareAnswers(answerKey(img), answerKey(img2)); same {
		t.Fatal("different non-text parts compared identical")
	}
	if text, _ := answerText(parts("shown")); text != "shown" {
		t.Fatalf("answerText %q", text)
	}
}

// OBS-002: a body is found by its own id, not one inside another entry.
func TestFix0774BodyLookup(t *testing.T) {
	d := t.TempDir()
	b := &bodyLog{dir: d}
	now := time.Now()
	a, z, absent := newBodyID(now), newBodyID(now), newBodyID(now)
	f, err := os.Create(filepath.Join(d, now.Local().Format("2006-01-02")+".jsonl"))
	f774OK(t, err)
	enc := json.NewEncoder(f)
	f774OK(t, enc.Encode(bodyEntry{ID: a, Request: json.RawMessage(`{"id":"` + z + `","x":{"id":"` + absent + `"}}`)}))
	f774OK(t, enc.Encode(bodyEntry{ID: z}))
	f774OK(t, f.Close())
	got, err := b.get(context.Background(), z)
	f774OK(t, err)
	if got.ID != z {
		t.Fatalf("got %s, want %s", got.ID, z)
	}
	if _, err := b.get(context.Background(), absent); !errors.Is(err, errNoBody) {
		t.Fatalf("absent id: %v", err)
	}
}

// SEC-002, STORAGE-004, CAPACITY-001: expired copies aren't shown or
// replayed, a deletion that failed says so, and one replay job runs at a time.
func TestFix0774Replay(t *testing.T) {
	s, _ := f76Server(t, "", &f76Backend{})
	m := s.replays
	id := "rpl_" + strings.Repeat("1", 16)
	j := &replayJob{ID: id, Status: "done", Created: time.Now(), Items: []replayItem{{Time: time.Now().Add(-s.replayKeep() - time.Hour), Prompt: "synthetic-marker"}}}
	m.mu.Lock()
	m.jobs[id] = j
	m.save(j)
	m.mu.Unlock()
	if w := f74Do(s, "GET", "/admin/replays/"+id, adminKey, "", ""); w.Code != 200 || strings.Contains(w.Body.String(), "synthetic-marker") {
		t.Fatalf("detail: %d %s", w.Code, w.Body)
	}

	// A logged request past retention, though its day's file remains.
	now := time.Now()
	bid := newBodyID(now)
	f774OK(t, os.MkdirAll(s.bodies.dir, 0o700))
	f, err := os.OpenFile(filepath.Join(s.bodies.dir, now.Local().Format("2006-01-02")+".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	f774OK(t, err)
	f774OK(t, json.NewEncoder(f).Encode(bodyEntry{ID: bid, Time: now.Add(-s.replayKeep() - time.Hour), Model: "m", Endpoint: "/chat/completions", Status: 200,
		Request: json.RawMessage(`{"model":"m","messages":[{"role":"user","content":"old"}]}`), Response: `{"choices":[{"message":{"content":"x"}}]}`}))
	f774OK(t, f.Close())
	if w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"`+bid+`","model":"m2"}`, ""); w.Code != 404 {
		t.Fatalf("expired single replay: %d %s", w.Code, w.Body)
	}

	// Deleting while its directory is unavailable: an error, and the job stays.
	dir := m.dir
	f774OK(t, os.Rename(dir, dir+".tmp"))
	f774OK(t, os.WriteFile(dir, nil, 0o600))
	w := f74Do(s, "DELETE", "/admin/replays/"+id, adminKey, "", "")
	f774OK(t, os.Remove(dir))
	f774OK(t, os.Rename(dir+".tmp", dir))
	if w.Code != 500 {
		t.Fatalf("failed delete: %d %s", w.Code, w.Body)
	}
	m.mu.Lock()
	kept := m.jobs[id] != nil
	m.mu.Unlock()
	if !kept {
		t.Fatal("job forgotten after a failed delete")
	}
	if w := f74Do(s, "DELETE", "/admin/replays/"+id, adminKey, "", ""); w.Code != 200 {
		t.Fatalf("delete again: %d %s", w.Code, w.Body)
	}
	if newReplayManager(s, filepath.Dir(dir)).jobs[id] != nil {
		t.Fatal("deleted job back after a restart")
	}

	// One job at a time.
	if !m.claim() {
		t.Fatal("claim")
	}
	if w := f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2"}`, ""); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "replay_running") {
		t.Fatalf("second job: %d %s", w.Code, w.Body)
	}
	m.unclaim()
	// Free again. The only logged request has expired, so it isn't picked
	// (OBS-002) and no job starts: before, this POST started one
	// whose background save could race the temp dir's cleanup (TEST-001).
	if w := f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2"}`, ""); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "nothing_to_replay") {
		t.Fatalf("after the first: %d %s", w.Code, w.Body)
	}
}

// f784WaitJob polls a replay job until it isn't running.
func f784WaitJob(t *testing.T, s *Server, id string) replayJob {
	t.Helper()
	var job replayJob
	deadline := time.Now().Add(10 * time.Second)
	for {
		f76JSON(t, f74Do(s, "GET", "/admin/replays/"+id, adminKey, "", ""), &job)
		if job.Status != "running" {
			return job
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s still running", id)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// f784Block puts a file where dir should be, so nothing can be saved in it;
// the returned func puts dir back.
func f784Block(t *testing.T, dir string) func() {
	t.Helper()
	moved := false
	if _, err := os.Stat(dir); err == nil {
		f774OK(t, os.Rename(dir, dir+".aside"))
		moved = true
	}
	f774OK(t, os.WriteFile(dir, nil, 0o600))
	return func() {
		f774OK(t, os.Remove(dir))
		if moved {
			f774OK(t, os.Rename(dir+".aside", dir))
		}
	}
}

// STORAGE-002: a job that can't be saved isn't started (no
// inference, the claim let go), and one saved again later starts normally.
func TestReplayJobNotStartedUnsaved(t *testing.T) {
	s, ans := f77Server(t, "")
	tok, _, _ := s.keys.AddWith(Key{Name: "logged", LogBodies: true})
	f77Logged(t, s, tok, f77Chat("q", false))
	unblock := f784Block(t, s.replays.dir)
	w := f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2","count":3}`, "")
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "storage_error") {
		unblock()
		t.Fatalf("unsaved job: %d %s", w.Code, w.Body)
	}
	time.Sleep(100 * time.Millisecond)
	s.replays.mu.Lock()
	jobs, busy, unsaved := len(s.replays.jobs), s.replays.busy, len(s.replays.unsaved)
	s.replays.mu.Unlock()
	unblock()
	if n := ans.replays.Load(); n != 0 || jobs != 0 || busy || unsaved != 0 {
		t.Fatalf("after a refused job: %d replayed, %d jobs, busy %v, %d unsaved", n, jobs, busy, unsaved)
	}
	w = f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2","count":3}`, "")
	var job replayJob
	f76JSON(t, w, &job)
	if w.Code != 200 {
		t.Fatalf("with the directory back: %d %s", w.Code, w.Body)
	}
	if job = f784WaitJob(t, s, job.ID); job.Status != "done" || job.Done != 1 || ans.replays.Load() != 1 {
		t.Fatalf("job %+v, %d replayed", job, ans.replays.Load())
	}
	if newReplayManager(s, filepath.Dir(s.replays.dir)).jobs[job.ID] == nil {
		t.Fatal("the job isn't on disk")
	}
}

// STORAGE-002: an item blanked by retention while its job can't
// be saved is blanked on disk too once saving works again, though it's
// already blank in memory.
func TestReplayRedactionRetried(t *testing.T) {
	s, _ := f76Server(t, "", &f76Backend{})
	m, now, keep := s.replays, time.Now(), s.replayKeep()
	j := &replayJob{ID: "rpl_00000000000000bb", Status: "done", Created: now, Total: 1, Done: 1, Items: []replayItem{
		{Time: now.Add(-keep - time.Hour), Prompt: "synthetic-stale", Original: replaySide{Text: "stale answer"}, Done: true},
	}}
	m.mu.Lock()
	m.jobs[j.ID] = j
	f774OK(t, m.save(j))
	m.mu.Unlock()
	path := filepath.Join(m.dir, j.ID+".json")
	unblock := f784Block(t, m.dir)
	m.prune(now, keep)
	unblock()
	m.mu.Lock()
	expired, unsaved := j.Items[0].Expired, m.unsaved[j.ID]
	m.mu.Unlock()
	if onDisk, _ := os.ReadFile(path); !expired || !unsaved || !bytes.Contains(onDisk, []byte("synthetic-stale")) {
		t.Fatalf("failed save: expired %v, unsaved %v, on disk %s", expired, unsaved, onDisk)
	}
	m.prune(now, keep) // the hourly housekeeping
	onDisk, err := os.ReadFile(path)
	f774OK(t, err)
	m.mu.Lock()
	unsaved = m.unsaved[j.ID]
	m.mu.Unlock()
	if bytes.Contains(onDisk, []byte("synthetic-stale")) || bytes.Contains(onDisk, []byte("stale answer")) || unsaved {
		t.Fatalf("after the retry: unsaved %v, on disk %s", unsaved, onDisk)
	}
}

// f784Log appends logged requests of model m to today's body log file.
func f784Log(t *testing.T, s *Server, entries ...bodyEntry) string {
	t.Helper()
	f774OK(t, os.MkdirAll(s.bodies.dir, 0o700))
	path := filepath.Join(s.bodies.dir, time.Now().Local().Format("2006-01-02")+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	f774OK(t, err)
	for _, e := range entries {
		e.ID, e.Model, e.Endpoint, e.Status = newBodyID(time.Now()), "m", "/chat/completions", 200
		e.Request = json.RawMessage(`{"model":"m","messages":[{"role":"user","content":` + strconv.Quote(e.User) + `}]}`)
		e.Response = `{"choices":[{"message":{"content":"x"}}]}`
		f774OK(t, json.NewEncoder(f).Encode(e))
	}
	f774OK(t, f.Close())
	return path
}

// OBS-002: a job picks only logged requests still within
// retention, so its total is what it can replay; one that expires before
// its turn is counted as skipped, not replayed.
func TestReplaySkipsExpiredSources(t *testing.T) {
	s, _ := f76Server(t, "", &f76Backend{})
	keep := s.replayKeep()
	f784Log(t, s, bodyEntry{Time: time.Now().Add(-keep - time.Hour), User: "old"}, bodyEntry{Time: time.Now(), User: "fresh"})
	w := f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2","count":5}`, "")
	var job replayJob
	f76JSON(t, w, &job)
	if w.Code != 200 || job.Total != 1 {
		t.Fatalf("create: %d %+v", w.Code, job)
	}
	if job = f784WaitJob(t, s, job.ID); job.Status != "done" || job.Done != 1 || job.Skipped != 0 || job.Items[0].Prompt != "fresh" {
		t.Fatalf("job %+v", job)
	}

	j := replayJob{Items: []replayItem{
		{Done: true, Skipped: true, Expired: true, Replay: replaySide{Error: "expired"}},
		{Done: true, Original: replaySide{Status: 200}, Replay: replaySide{Status: 200}, Identical: true, Similarity: 1},
	}}
	j.summarize()
	if j.Done != 2 || j.Skipped != 1 || j.Summary["replay"].Requests != 1 || j.Summary["replay"].Errors != 0 || j.IdenticalRate != 1 {
		t.Fatalf("summary %+v", j)
	}
}

// OBS-003: a body log file that can't be read is a storage error,
// not "nothing to replay" (nor a job run on the files that could be read).
func TestReplayUnreadableLog(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads a file whatever its mode")
	}
	s, _ := f76Server(t, "", &f76Backend{})
	path := f784Log(t, s, bodyEntry{Time: time.Now(), User: "fresh"})
	f774OK(t, os.Chmod(path, 0))
	defer os.Chmod(path, 0o600)
	if w := f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2"}`, ""); w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "storage_error") {
		t.Fatalf("unreadable log: %d %s", w.Code, w.Body)
	}
	if !s.replays.claim() {
		t.Fatal("the claim wasn't let go")
	}
	s.replays.unclaim()
}

// OBS-001: a stream whose choices arrive interleaved, or whose
// parallel tool calls do, is logged per choice and per call, so it
// compares equal to the same answer sent whole.
func TestCaptureInterleavedChoices(t *testing.T) {
	capture := f786Streamed
	streamed := capture(`{"choices":[{"index":0,"delta":{"content":"Hel"}}]}`,
		`{"choices":[{"index":1,"delta":{"content":"Wor"}}]}`,
		`{"choices":[{"index":0,"delta":{"content":"lo"}},{"index":1,"delta":{"content":"ld"}}]}`)
	buffered := func(second string) string {
		return `{"choices":[{"index":0,"message":{"content":"Hello"}},{"index":1,"message":{"content":"` + second + `"}}]}`
	}
	if _, same := compareAnswers(streamed, answerKey(buffered("World"))); !same {
		t.Fatalf("equal choices differ: %q vs %q", streamed, answerKey(buffered("World")))
	}
	if _, same := compareAnswers(streamed, answerKey(buffered("Earth"))); same {
		t.Fatal("a different second choice compared equal")
	}
	if one := capture(`{"choices":[{"index":0,"delta":{"content":"Hel"}}]}`, `{"choices":[{"index":0,"delta":{"content":"lo"}}]}`); one.flat != "Hello" {
		t.Fatalf("one choice logged as %q", one)
	}

	tools := capture(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"a","arguments":"{\"x\""}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"name":"b","arguments":"{\"y\""}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":":1}"}},{"index":1,"function":{"arguments":":2}"}}]}}]}`)
	whole := `{"choices":[{"index":0,"message":{"tool_calls":[{"function":{"name":"a","arguments":"{\"x\":1}"}},{"function":{"name":"b","arguments":"{\"y\":2}"}}]}}]}`
	if _, same := compareAnswers(tools, answerKey(whole)); !same {
		t.Fatalf("equal parallel tool calls differ: %q vs %q", tools, answerKey(whole))
	}
}

// STORAGE-001: a damaged line longer than any rating is skipped,
// and the ratings after it still load and stay on disk; a read error
// leaves the file as it is (never rewritten from a partial read).
func TestFeedbackDamagedLine(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "feedback.jsonl")
	line := func(e feedbackEntry) []byte { b, _ := json.Marshal(e); return append(b, '\n') }
	var data []byte
	data = append(data, line(feedbackEntry{Time: time.Now().Add(-feedbackKeep - time.Hour), Comment: "fixture-old", KeyID: "k", RID: "1"})...)
	data = append(data, bytes.Repeat([]byte("z"), 70_000)...)
	data = append(data, '\n')
	data = append(data, line(feedbackEntry{Time: time.Now(), Comment: "fixture-recent", KeyID: "k", RID: "2"})...)
	f774OK(t, os.WriteFile(p, data, 0o600))
	fs := openFeedback(d)
	onDisk, _ := os.ReadFile(p)
	if fs.degraded || len(fs.all) != 1 || fs.byID["k\x002"] == nil || !bytes.Contains(onDisk, []byte("fixture-recent")) ||
		bytes.Contains(onDisk, []byte("fixture-old")) || bytes.Contains(onDisk, []byte("zzz")) {
		t.Fatalf("at open: degraded %v, %d in memory, on disk %q", fs.degraded, len(fs.all), onDisk)
	}
	fs.prune(time.Now())
	if onDisk, _ := os.ReadFile(p); len(fs.all) != 1 || !bytes.Contains(onDisk, []byte("fixture-recent")) {
		t.Fatalf("after prune: %d in memory, on disk %q", len(fs.all), onDisk)
	}

	// The reader: lines in order, nil for the long one, a read error
	// returned (not io.EOF at the end).
	var got []string
	errRead := errors.New("synthetic read error")
	err := eachFeedbackLine(io.MultiReader(strings.NewReader("a\n"), iotest.ErrReader(errRead)), func(l []byte) { got = append(got, string(l)) })
	if !errors.Is(err, errRead) || len(got) != 1 || got[0] != "a\n" {
		t.Fatalf("read error: %v, lines %q", err, got)
	}
	got = nil
	if err := eachFeedbackLine(strings.NewReader("a\n"+strings.Repeat("z", maxFeedbackLine+10)+"\nb"), func(l []byte) { got = append(got, string(l)) }); err != nil || len(got) != 3 || got[0] != "a\n" || got[1] != "" || got[2] != "b" {
		t.Fatalf("lines %q, %v", got, err)
	}

	// Degraded (a read error at open): prune never rewrites the file while
	// it still can't be read whole (STORAGE-003: it reads it again,
	// then deletes what has expired).
	old := line(feedbackEntry{Time: time.Now().Add(-feedbackKeep - time.Hour), Comment: "fixture-kept-as-is", KeyID: "k", RID: "3"})
	recent := line(feedbackEntry{Time: time.Now(), Comment: "fixture-after", KeyID: "k", RID: "4"})
	f774OK(t, os.WriteFile(p, append(old, recent...), 0o600))
	fails := true
	openFeedbackFile = func(name string) (io.ReadCloser, error) {
		f, err := os.Open(name)
		if err != nil || !fails {
			return f, err
		}
		return struct {
			io.Reader
			io.Closer
		}{io.MultiReader(io.LimitReader(f, int64(len(old))), iotest.ErrReader(errRead)), f}, nil
	}
	defer func() { openFeedbackFile = func(name string) (io.ReadCloser, error) { return os.Open(name) } }()
	fs = openFeedback(d)
	fs.prune(time.Now())
	if onDisk, _ := os.ReadFile(p); !fs.degraded || !bytes.Equal(onDisk, append(old, recent...)) || len(fs.since(time.Time{})) != 0 {
		t.Fatalf("degraded store: degraded %v, %d shown, rewrote its file: %q", fs.degraded, len(fs.since(time.Time{})), onDisk)
	}
	fails = false
	fs.prune(time.Now())
	if onDisk, _ := os.ReadFile(p); fs.degraded || bytes.Contains(onDisk, []byte("fixture-kept-as-is")) || !bytes.Contains(onDisk, []byte("fixture-after")) ||
		len(fs.since(time.Time{})) != 1 {
		t.Fatalf("read whole again: degraded %v, %d shown, on disk %q", fs.degraded, len(fs.since(time.Time{})), onDisk)
	}
}

// OBS-001: a buffered answer's choices are compared by their
// index, not the order they were sent in; a stream keeps up to maxChoices
// apart; and a streamed answer's text is compared as it is, even when it
// reads as a JSON response. Through the router to a loopback mock, logged,
// then replayed (buffered).
func TestReplayChoiceOrder(t *testing.T) {
	for _, c := range []struct {
		n                    int
		reversed, moved, raw bool // buffered sent last to first; text moved to the other index; streamed text is a JSON response
		same                 bool
	}{
		{2, false, false, false, true}, {2, true, false, false, true}, {2, true, true, false, false},
		{65, false, false, false, true}, {maxChoices, true, false, false, true}, {1, false, false, true, false},
	} {
		t.Run(fmt.Sprintf("n%d-%v-%v-%v", c.n, c.reversed, c.moved, c.raw), func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var in struct{ Stream bool }
				json.NewDecoder(r.Body).Decode(&in)
				var choices []map[string]any
				if in.Stream {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				for i := range c.n {
					idx, text := i, "answer "+strconv.Itoa(i)
					if !in.Stream && c.reversed {
						idx = c.n - 1 - i
						if !c.moved {
							text = "answer " + strconv.Itoa(idx)
						}
					}
					if in.Stream && c.raw {
						text = `{"choices":[{"message":{"content":"answer 0"}}]}`
					}
					m := map[string]any{"role": "assistant", "content": text}
					if in.Stream {
						b, _ := json.Marshal(map[string]any{"choices": []map[string]any{{"index": idx, "delta": m, "finish_reason": "stop"}}})
						fmt.Fprintf(w, "data: %s\n\n", b)
					} else {
						choices = append(choices, map[string]any{"index": idx, "message": m, "finish_reason": "stop"})
					}
				}
				if in.Stream {
					fmt.Fprint(w, "data: [DONE]\n\n")
				} else {
					w.Header().Set("Content-Type", "application/json")
					json.NewEncoder(w).Encode(map[string]any{"model": "m", "choices": choices})
				}
			}))
			defer up.Close()
			ms := oneBackend("m", up.URL, "m")
			ms[0].Backends[0].MaxConcurrent = maxChoices // n is at most a backend's slots
			e := newTestEnv(t, ms)
			tok, _, err := e.s.keys.AddWith(Key{Name: "logged", LogBodies: true})
			f774OK(t, err)
			id := f77Logged(t, e.s, tok, fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":"hi"}],"n":%d,"stream":true}`, c.n))
			w := f74Do(e.s, "POST", "/admin/replay", adminKey, `{"body_id":"`+id+`","model":"m"}`, "")
			var rep f77Replay
			json.Unmarshal(w.Body.Bytes(), &rep)
			if w.Code != 200 || rep.Replay.Error != "" || rep.Identical != c.same {
				t.Fatalf("%d: identical %v, want %v (%s)", w.Code, rep.Identical, c.same, rep.Replay.Error)
			}
		})
	}

	// An index past what a capture keeps isn't mixed into another choice:
	// the entry is incomplete, so it isn't replayed.
	var c bodyCapture
	defer c.release()
	c.event([]byte(`data: {"choices":[{"index":0,"delta":{"content":"a"}}]}` + "\n\n"))
	c.event([]byte(`data: {"choices":[{"index":` + strconv.Itoa(maxChoices) + `,"delta":{"content":"b","tool_calls":[{"index":0}]}}]}` + "\n\n"))
	c.event([]byte(`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":-1,"function":{"name":"f"}}]}}]}` + "\n\n"))
	if got := c.response(); got != "a" || !c.truncated || !c.streamed {
		t.Fatalf("out of range: %q truncated %v streamed %v", got, c.truncated, c.streamed)
	}
	if why := replayable(&bodyEntry{Endpoint: "/chat/completions", Request: []byte(`{}`), Truncated: true}); why == "" {
		t.Fatal("an incomplete entry is replayable")
	}
	// Older entries (no streamed flag) are read as before.
	if _, key := original(&bodyEntry{Response: `{"choices":[{"message":{"content":"x"}}]}`}); key.flat != "x" || key.key != `[{"index":0,"content":"x"}]` {
		t.Fatalf("legacy entry key %q", key)
	}
}

// OBS-003: a single replay of a request whose day's log can't be
// read is 500 storage_error, not 404, and sends nothing; a request that
// isn't in a readable log is still 404.
func TestReplayOneUnreadableLog(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads a file whatever its mode")
	}
	s, f := f77Server(t, "")
	tok, _, err := s.keys.AddWith(Key{Name: "test", LogBodies: true})
	f774OK(t, err)
	id := f77Logged(t, s, tok, f77Chat("synthetic", false))
	path := filepath.Join(s.bodies.dir, time.Now().Local().Format("2006-01-02")+".jsonl")
	f774OK(t, os.Chmod(path, 0))
	defer os.Chmod(path, 0o600)
	w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"`+id+`","model":"m2"}`, "")
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "storage_error") || f.replays.Load() != 0 {
		t.Fatalf("unreadable: %d %s, %d sent", w.Code, w.Body, f.replays.Load())
	}
	f774OK(t, os.Chmod(path, 0o600))
	if w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"`+id+`","model":"m2"}`, ""); w.Code != 200 || f.replays.Load() != 1 {
		t.Fatalf("readable again: %d %s", w.Code, w.Body)
	}
	missing := "b-" + time.Now().Local().Format("20060102") + "-0000000000000000"
	if w := f74Do(s, "POST", "/admin/replay", adminKey, `{"body_id":"`+missing+`","model":"m2"}`, ""); w.Code != 404 {
		t.Fatalf("absent: %d %s", w.Code, w.Body)
	}
}

// STORAGE-003: replay jobs and ratings that can't be read at
// startup are read at a later prune, once they can be, and retention
// applies to them: expired ones are deleted, current ones show.
func TestStartupUnreadableStores(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads a file whatever its mode")
	}
	for _, deny := range []string{"", "files", "folder"} {
		t.Run("deny-"+deny, func(t *testing.T) {
			d := t.TempDir()
			cfg := filepath.Join(d, "config.json")
			raw, _ := json.Marshal(map[string]any{"admin_key": adminKey, "data_dir": d, "models": oneBackend("m", "http://127.0.0.1:1", "m")})
			f774OK(t, os.WriteFile(cfg, raw, 0o600))
			old := time.Now().Add(-100 * 24 * time.Hour)
			m := newReplayManager(nil, d)
			f774OK(t, m.save(&replayJob{ID: "rpl_00000000000000aa", Created: old, Status: "done", Items: []replayItem{{Time: old, Prompt: "fixture-expired"}}}))
			f774OK(t, m.save(&replayJob{ID: "rpl_00000000000000ab", Created: time.Now(), Status: "running", Items: []replayItem{{Time: time.Now(), Prompt: "fixture-current"}}}))
			fb := openFeedback(d)
			f774OK(t, fb.add(feedbackEntry{Time: old, KeyID: "k", RID: "old", Rating: 1, Comment: "fixture-expired"}))
			f774OK(t, fb.add(feedbackEntry{Time: time.Now(), KeyID: "k", RID: "new", Rating: 1}))
			fbPath := filepath.Join(d, "feedback.jsonl")
			var denied []string
			switch deny {
			case "files":
				denied = []string{filepath.Join(m.dir, "rpl_00000000000000aa.json"), filepath.Join(m.dir, "rpl_00000000000000ab.json"), fbPath}
			case "folder":
				denied = []string{m.dir, fbPath}
			}
			for _, p := range denied {
				f774OK(t, os.Chmod(p, 0))
			}
			s, err := newServer(cfg)
			f774OK(t, err)
			defer closeStores(s)
			if deny != "" && (!s.feedback.degraded || !s.replays.unread || len(s.replays.jobs) != 0) {
				t.Fatalf("denied at startup: feedback degraded %v, replays unread %v, %d jobs", s.feedback.degraded, s.replays.unread, len(s.replays.jobs))
			}
			for _, p := range denied {
				mode := os.FileMode(0o600)
				if p == m.dir {
					mode = 0o700
				}
				f774OK(t, os.Chmod(p, mode))
			}
			s.replays.prune(time.Now(), s.replayKeep())
			s.feedback.prune(time.Now())
			_, errOld := os.Stat(filepath.Join(m.dir, "rpl_00000000000000aa.json"))
			onDisk, _ := os.ReadFile(fbPath)
			current := s.replays.jobs["rpl_00000000000000ab"]
			if !errors.Is(errOld, os.ErrNotExist) || bytes.Contains(onDisk, []byte("fixture-expired")) || s.feedback.degraded || s.replays.unread ||
				current == nil || current.Status != "interrupted" || len(s.feedback.since(time.Time{})) != 1 {
				t.Fatalf("after access returned: expired job %v, ratings file %q, degraded %v, unread %v, current job %+v, %d ratings shown",
					errOld, onDisk, s.feedback.degraded, s.replays.unread, current, len(s.feedback.since(time.Time{})))
			}
		})
	}
}

// OBS-004: answers are compared by each choice's content, refusal
// and calls as separate values, so text that reads like a label the logged
// text writes (a call, a choice's end) isn't taken for one. Streamed
// through the router to a loopback mock, logged, then replayed (buffered).
func TestReplayLabelsInText(t *testing.T) {
	type M = map[string]any
	call := func(name, args string) M {
		return M{"id": "call_1", "type": "function", "function": M{"name": name, "arguments": args}}
	}
	for _, c := range []struct {
		name     string
		streamed [][]M // events, each its choices' deltas
		buffered []M   // messages, one per choice
		same     bool
	}{
		{"control", [][]M{{{"index": 0, "delta": M{"content": "hello"}}}}, []M{{"content": "hello"}}, true},
		{"different", [][]M{{{"index": 0, "delta": M{"content": "hello"}}}}, []M{{"content": "bye"}}, false},
		{"tool label as text", [][]M{{{"index": 0, "delta": M{"content": "[tool call weather] {}"}}}}, []M{{"content": nil, "tool_calls": []M{call("weather", "{}")}}}, false},
		{"choice label as text", [][]M{{{"index": 0, "delta": M{"content": "A"}}}, {{"index": 1, "delta": M{"content": "B\n[choice 1]\nC"}}}},
			[]M{{"content": "A\n[choice 1]\nB"}, {"content": "C"}}, false},
		{"same tool call", [][]M{{{"index": 0, "delta": M{"tool_calls": []M{{"index": 0, "function": M{"name": "weather", "arguments": `{"city":`}}}}}},
			{{"index": 0, "delta": M{"tool_calls": []M{{"index": 0, "function": M{"arguments": `"x"}`}}}}}}},
			[]M{{"content": nil, "tool_calls": []M{call("weather", `{"city":"x"}`)}}}, true},
		{"other arguments", [][]M{{{"index": 0, "delta": M{"tool_calls": []M{{"index": 0, "function": M{"name": "weather", "arguments": `{"city":"x"}`}}}}}}},
			[]M{{"content": nil, "tool_calls": []M{call("weather", `{"city":"y"}`)}}}, false},
		{"refusal as content", [][]M{{{"index": 0, "delta": M{"refusal": "no"}}}}, []M{{"content": "no"}}, false},
		{"same refusal", [][]M{{{"index": 0, "delta": M{"refusal": "no"}}}}, []M{{"content": nil, "refusal": "no"}}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var in struct{ Stream bool }
				json.NewDecoder(r.Body).Decode(&in)
				if in.Stream {
					w.Header().Set("Content-Type", "text/event-stream")
					for _, ev := range c.streamed {
						b, _ := json.Marshal(M{"choices": ev})
						fmt.Fprintf(w, "data: %s\n\n", b)
					}
					fmt.Fprint(w, "data: [DONE]\n\n")
					return
				}
				var choices []M
				for i, m := range c.buffered {
					m["role"] = "assistant"
					finish := "stop"
					if m["tool_calls"] != nil {
						finish = "tool_calls"
					}
					choices = append(choices, M{"index": i, "message": m, "finish_reason": finish})
				}
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(M{"model": "m", "choices": choices})
			}))
			defer up.Close()
			e := newTestEnv(t, oneBackend("m", up.URL, "m"))
			tok, _, err := e.s.keys.AddWith(Key{Name: "logged", LogBodies: true})
			f774OK(t, err)
			id := f77Logged(t, e.s, tok, fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":"hi"}],"n":%d,"stream":true}`, len(c.buffered)))
			w := f74Do(e.s, "POST", "/admin/replay", adminKey, `{"body_id":"`+id+`","model":"m"}`, "")
			var rep f77Replay
			json.Unmarshal(w.Body.Bytes(), &rep)
			if w.Code != 200 || rep.Replay.Error != "" || rep.Identical != c.same {
				t.Fatalf("%d: identical %v, want %v (%s)", w.Code, rep.Identical, c.same, rep.Replay.Error)
			}
		})
	}

	// A record is logged only when the text can't say it all.
	plain := f786Streamed(`{"choices":[{"index":0,"delta":{"content":"hi"}}]}`)
	var c bodyCapture
	defer c.release()
	c.event([]byte(`data: {"choices":[{"index":0,"delta":{"content":"hi"}}]}` + "\n\n"))
	if c.answer() != nil || plain.key != `[{"index":0,"content":"hi"}]` {
		t.Fatalf("plain text: answer %s, key %s", c.answer(), plain.key)
	}
	c.event([]byte(`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{}"}}]}}]}` + "\n\n"))
	if c.answer() == nil {
		t.Fatal("no record for a tool call")
	}
	// Older entries with labels in their text (no record) compare by
	// that text, as in earlier builds.
	for _, e := range []bodyEntry{{Streamed: true, Response: "A\n[choice 1]\nB"}, {Response: "A\n[choice 1]\nB"}} {
		_, k := original(&e)
		if _, same := compareAnswers(k, answerKey(`{"choices":[{"index":0,"message":{"content":"A"}},{"index":1,"message":{"content":"B"}}]}`)); k.key != "" || !same {
			t.Fatalf("older entry %+v: key %q, same %v", e, k.key, same)
		}
	}
}

// STORAGE-004: a rewrite owed for an unreadable line that fails
// (here a read-only folder) is tried again at the next prune, which
// deletes the expired rating once the folder can be written.
func TestFeedbackCompactionRetried(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes a folder whatever its mode")
	}
	for _, damaged := range []bool{false, true} {
		t.Run(fmt.Sprint("damaged-", damaged), func(t *testing.T) {
			d := t.TempDir()
			p := filepath.Join(d, "feedback.jsonl")
			line := func(e feedbackEntry) string { b, _ := json.Marshal(e); return string(b) + "\n" }
			data := line(feedbackEntry{Time: time.Now().Add(-feedbackKeep - time.Hour), KeyID: "k", RID: "1", Comment: "fixture-expired"})
			if damaged {
				data += "not json\n"
			}
			data += line(feedbackEntry{Time: time.Now(), KeyID: "k", RID: "2", Comment: "fixture-current"})
			f774OK(t, os.WriteFile(p, []byte(data), 0o600))
			f774OK(t, os.Chmod(d, 0o500))
			defer os.Chmod(d, 0o700)
			fs := openFeedback(d)
			if onDisk, _ := os.ReadFile(p); string(onDisk) != data || !fs.compact {
				t.Fatalf("read-only folder: compact %v, on disk %q", fs.compact, onDisk)
			}
			f774OK(t, os.Chmod(d, 0o700))
			fs.prune(time.Now().Add(time.Hour))
			onDisk, _ := os.ReadFile(p)
			if fs.compact || strings.Contains(string(onDisk), "fixture-expired") || strings.Contains(string(onDisk), "not json") ||
				!strings.Contains(string(onDisk), "fixture-current") || len(fs.since(time.Time{})) != 1 {
				t.Fatalf("writable again: compact %v, %d shown, on disk %q", fs.compact, len(fs.since(time.Time{})), onDisk)
			}
			if again := openFeedback(d); len(again.all) != 1 || again.compact {
				t.Fatalf("reopened: %d ratings, compact %v", len(again.all), again.compact)
			}
		})
	}
}

// STORAGE-005: deleting a job whose last save failed forgets
// that too, not only the job.
func TestReplayDeleteForgetsUnsaved(t *testing.T) {
	s, _ := f77Server(t, "")
	m := s.replays
	id := "rpl_00000000000000cc"
	m.mu.Lock()
	m.jobs[id] = &replayJob{ID: id, Created: time.Now(), Status: "done"}
	m.unsaved[id] = true // its last save failed; its file was never written
	m.mu.Unlock()
	if w := f74Do(s, "DELETE", "/admin/replays/"+id, adminKey, "", ""); w.Code != 200 {
		t.Fatalf("delete: %d %s", w.Code, w.Body)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.jobs) != 0 || len(m.unsaved) != 0 {
		t.Fatalf("after delete: %d jobs, %d unsaved", len(m.jobs), len(m.unsaved))
	}
}

// OBS-006: a refusal is the same answer whether it comes as the
// message's refusal, a refusal part of its content, or streamed; text (a
// string or a text part) is not a refusal. Streamed through the router,
// logged, then replayed (buffered) each way.
func TestReplayRefusalParts(t *testing.T) {
	type M = map[string]any
	for _, orig := range []string{"content", "refusal"} {
		for _, rep := range []string{"content", "refusal"} {
			for _, part := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s-%s-part%v", orig, rep, part), func(t *testing.T) {
					up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						var in struct{ Stream bool }
						json.NewDecoder(r.Body).Decode(&in)
						if in.Stream {
							w.Header().Set("Content-Type", "text/event-stream")
							b, _ := json.Marshal(M{"choices": []M{{"index": 0, "delta": M{"role": "assistant", orig: "no"}, "finish_reason": "stop"}}})
							fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", b)
							return
						}
						msg := M{"role": "assistant", "content": nil, rep: "no"}
						if part {
							typ := map[string]string{"content": "text", "refusal": "refusal"}[rep]
							msg = M{"role": "assistant", "content": []M{{"type": typ, typ: "no"}}}
						}
						w.Header().Set("Content-Type", "application/json")
						json.NewEncoder(w).Encode(M{"model": "m", "choices": []M{{"index": 0, "message": msg, "finish_reason": "stop"}}})
					}))
					defer up.Close()
					e := newTestEnv(t, oneBackend("m", up.URL, "m"))
					tok, _, err := e.s.keys.AddWith(Key{Name: "logged", LogBodies: true})
					f774OK(t, err)
					id := f77Logged(t, e.s, tok, `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
					w := f74Do(e.s, "POST", "/admin/replay", adminKey, `{"body_id":"`+id+`","model":"m"}`, "")
					var res f77Replay
					json.Unmarshal(w.Body.Bytes(), &res)
					if w.Code != 200 || res.Replay.Error != "" || res.Identical != (orig == rep) {
						t.Fatalf("%d: identical %v, want %v (%s)", w.Code, res.Identical, orig == rep, res.Replay.Error)
					}
				})
			}
		}
	}
	// Text and refusal parts mixed: each kept in order, apart.
	k := answerKey(`{"choices":[{"message":{"content":[{"type":"text","text":"a"},{"type":"refusal","refusal":"r1"},{"type":"text","text":"b"},{"type":"refusal","refusal":"r2"}]}}]}`)
	if k.key != `[{"index":0,"content":"ab","refusal":"r1r2"}]` || k.flat != "ar1br2" {
		t.Fatalf("mixed parts: key %s, flat %q", k.key, k.flat)
	}
}

// OBS-005: every reader of the request log takes what the writer
// writes (maxBodyRow), markup isn't escaped to six times its size, and
// replay selection says how many rows it couldn't read instead of quietly
// picking older requests.
func TestBodyRowLimit(t *testing.T) {
	// A streamed two-choice answer of markup (the regression case: 1.18 MB as
	// written, past what the list and replays read): listed, and the newest
	// is the one replayed.
	type M = map[string]any
	markup := strings.Repeat("<p>x</p>", 21000)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Stream   bool
			Messages []struct{ Content string }
		}
		json.NewDecoder(r.Body).Decode(&in)
		text := markup
		if in.Messages[0].Content == "older" {
			text = "small"
		}
		if !in.Stream {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(M{"model": "m", "choices": []M{{"index": 0, "message": M{"role": "assistant", "content": text}, "finish_reason": "stop"},
				{"index": 1, "message": M{"role": "assistant", "content": "second"}, "finish_reason": "stop"}}})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for i, v := range []string{text, "second"} {
			b, _ := json.Marshal(M{"choices": []M{{"index": i, "delta": M{"role": "assistant", "content": v}, "finish_reason": "stop"}}})
			fmt.Fprintf(w, "data: %s\n\n", b)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer up.Close()
	e := newTestEnv(t, oneBackend("m", up.URL, "m"))
	tok, _, err := e.s.keys.AddWith(Key{Name: "logged", LogBodies: true})
	f774OK(t, err)
	send := func(q string) string {
		return f77Logged(t, e.s, tok, `{"model":"m","stream":true,"n":2,"messages":[{"role":"user","content":"`+q+`"}]}`)
	}
	send("older")
	newest := send("newer")
	day := filepath.Join(e.s.bodies.dir, time.Now().Local().Format("2006-01-02")+".jsonl")
	if raw, _ := os.ReadFile(day); !bytes.Contains(raw, []byte("<p>x</p>")) || len(raw) > 2*len(markup)+64<<10 {
		t.Fatalf("markup written escaped or twice over: %d bytes", len(raw))
	}
	var list struct {
		Partial bool
		Entries []struct{ ID string }
	}
	f76JSON(t, f74Do(e.s, "GET", "/admin/bodies", adminKey, "", ""), &list)
	if list.Partial || len(list.Entries) != 2 || list.Entries[0].ID != newest {
		t.Fatalf("list: %+v", list)
	}
	var job replayJob
	f76JSON(t, f74Do(e.s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m","count":1}`, ""), &job)
	if job = f784WaitJob(t, e.s, job.ID); job.Total != 1 || job.Unreadable != 0 || job.Items[0].BodyID != newest || job.IdenticalRate != 1 {
		t.Fatalf("job: total %d, unreadable %d, items %+v, identical %v", job.Total, job.Unreadable, job.Items, job.IdenticalRate)
	}

	// At the limit: an entry exactly maxBodyRow long is read by all; a
	// damaged row past it is reported (partial list, unreadable on the job),
	// and the job takes the newest it could read.
	s, _ := f76Server(t, "", &f76Backend{})
	entry := bodyEntry{ID: newBodyID(time.Now()), Time: time.Now(), Model: "m", Endpoint: "/chat/completions", Status: 200, User: "fixture",
		Request: json.RawMessage(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`), Response: `{"choices":[{"message":{"content":"x"}}]}`, Reasoning: "a"}
	entry.Reasoning = strings.Repeat("a", 1+maxBodyRow-len(marshalLog(entry)))
	row := bodyRow(entry)
	if len(row) != maxBodyRow+1 { // its newline
		t.Fatalf("row at the limit is %d bytes", len(row))
	}
	f774OK(t, os.MkdirAll(s.bodies.dir, 0o700))
	path := filepath.Join(s.bodies.dir, time.Now().Local().Format("2006-01-02")+".jsonl")
	f774OK(t, os.WriteFile(path, append(row, append(bytes.Repeat([]byte("z"), maxBodyRow+1), '\n')...), 0o600))
	if got, err := s.bodies.get(t.Context(), entry.ID); err != nil || got.ID != entry.ID {
		t.Fatalf("get at the limit: %v", err)
	}
	f76JSON(t, f74Do(s, "GET", "/admin/bodies", adminKey, "", ""), &list)
	if !list.Partial || len(list.Entries) != 1 || list.Entries[0].ID != entry.ID {
		t.Fatalf("list at the limit: %+v", list)
	}
	f76JSON(t, f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2","count":1}`, ""), &job)
	if job = f784WaitJob(t, s, job.ID); job.Unreadable != 1 || job.Total != 1 || job.Items[0].BodyID != entry.ID {
		t.Fatalf("job at the limit: total %d, unreadable %d", job.Total, job.Unreadable)
	}

	// The writer keeps to the limit: without the replay record when that's
	// what's too long (marked truncated: not replayed), not at all if still.
	big := bodyEntry{ID: "b", Response: "x", Answer: json.RawMessage(`"` + strings.Repeat("a", maxBodyRow) + `"`)}
	if row := bodyRow(big); row == nil || bytes.Contains(row, []byte(`"answer"`)) || !bytes.Contains(row, []byte(`"truncated":true`)) {
		t.Fatalf("over the limit with a record: %.200s", row)
	}
	if row := bodyRow(bodyEntry{ID: "b", Response: strings.Repeat("\x01", maxBodyRow/4)}); row != nil {
		t.Fatalf("an entry over the limit was written (%d bytes)", len(row))
	}
}

// OBS-007: a row of the log that isn't an entry (invalid JSON,
// null, {}, or one without an id) is unreadable to replays as to the list:
// counted, never picked; the job takes the newest real entry.
func TestReplayDamagedRows(t *testing.T) {
	for _, c := range []struct{ name, row string }{
		{"invalid", `{"id":`},
		{"null", `null`},
		{"empty object", `{}`},
		{"no id", `{"ts":"` + time.Now().UTC().Format(time.RFC3339Nano) + `","model":"m","endpoint":"/chat/completions","status":200,"user":"newer","request":{"model":"m","messages":[{"role":"user","content":"newer"}]},"response":"{\"choices\":[{\"message\":{\"content\":\"x\"}}]}"}`},
		{"valid", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _ := f76Server(t, "", &f76Backend{})
			path := f784Log(t, s, bodyEntry{Time: time.Now().Add(-time.Minute), User: "older"})
			if c.row == "" {
				f784Log(t, s, bodyEntry{Time: time.Now(), User: "newer"})
			} else {
				f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
				f774OK(t, err)
				fmt.Fprintln(f, c.row)
				f.Close()
			}
			var list struct {
				Partial bool
				Entries []struct{ ID string }
			}
			f76JSON(t, f74Do(s, "GET", "/admin/bodies", adminKey, "", ""), &list)
			var job replayJob
			f76JSON(t, f74Do(s, "POST", "/admin/replays", adminKey, `{"model":"m","target":"m2","count":1}`, ""), &job)
			job = f784WaitJob(t, s, job.ID)
			damaged := c.row != ""
			want := map[bool]string{true: "older", false: "newer"}[damaged]
			if list.Partial != damaged || job.Unreadable != map[bool]int{true: 1}[damaged] || job.Total != 1 || job.Items[0].User != want || job.Items[0].BodyID == "" {
				t.Fatalf("list partial %v (%d), job unreadable %d, picked %+v", list.Partial, len(list.Entries), job.Unreadable, job.Items)
			}
		})
	}
}
