package main

// Replay and compare: run logged requests (the body log, for
// keys with log_bodies) again against another model, and compare the
// answers with the originals: one request side by side, or a set in the
// background (a replay job), with latency, tokens, errors, cut-offs and how
// alike the answers are. Replays run as "(replay)": no client key's quota,
// and recorded as such. Jobs hold prompts and answers, like the body log:
// admin only, and deleted after request_log_days.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"llmodelrouter/internal/rawjson"
)

// replayKey is who replays run as (batch priority for jobs; a single
// replay, which an admin waits for, runs at interactive priority).
var replayKey = &Key{ID: "replay", Name: "(replay)", Priority: "batch"}

var replayEndpoints = map[string]bool{"/chat/completions": true, "/completions": true}

// replaySide is one answer: the original or the replay.
type replaySide struct {
	Model            string `json:"model"`
	ServedBy         string `json:"served_by,omitempty"`      // the route that answered, when not Model (a fallback, or the canary)
	UpstreamModel    string `json:"upstream_model,omitempty"` // a replay's: the model name its backend was sent
	Status           int    `json:"status"`
	Error            string `json:"error,omitempty"`
	Text             string `json:"text"`
	Clipped          bool   `json:"clipped,omitempty"` // Text is the first maxReplayText of a longer answer (comparisons use all of it)
	Finish           string `json:"finish,omitempty"`
	LatencyMs        int64  `json:"latency_ms,omitempty"`
	PromptTokens     int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens int64  `json:"completion_tokens,omitempty"`
}

// replayItem is one request replayed.
type replayItem struct {
	BodyID     string     `json:"body_id"`
	Time       time.Time  `json:"ts"`
	User       string     `json:"user"`
	Prompt     string     `json:"prompt"`
	Original   replaySide `json:"original"`
	Replay     replaySide `json:"replay"`
	Similarity float64    `json:"similarity"`
	Identical  bool       `json:"identical"`
	Done       bool       `json:"done"`
	// Expired: its logged request passed request_log_days, so its prompt
	// and answers were blanked, like the log it came from.
	Expired bool `json:"expired,omitempty"`
	// Skipped: it expired before it was replayed, so it never was. Done,
	// but not counted in either side's figures.
	Skipped bool `json:"skipped,omitempty"`
}

// sourceExpired reports whether the logged request an item copies has
// passed the body log's retention.
func sourceExpired(t, now time.Time, keep time.Duration) bool {
	return t.Add(keep).Before(now)
}

// redact blanks what an item copied from the log; its figures stay.
func (it *replayItem) redact() {
	it.Prompt, it.Original.Text, it.Replay.Text, it.Expired = "", "", "", true
}

// replayStats are one side's figures over a job.
type replayStats struct {
	Requests      int     `json:"requests"`
	Errors        int     `json:"errors"`
	LatencyP50    int64   `json:"latency_p50_ms"`
	LatencyP95    int64   `json:"latency_p95_ms"`
	MeanOutput    float64 `json:"mean_completion_tokens"`
	LengthRate    float64 `json:"finish_length_rate"`
	NoContentRate float64 `json:"no_content_rate"`
}

type replayJob struct {
	ID       string     `json:"id"`
	Source   string     `json:"model"`
	Target   string     `json:"target"`
	Status   string     `json:"status"` // running, done (every item replayed), cancelled, interrupted (the router stopped first)
	Created  time.Time  `json:"created"`
	Finished *time.Time `json:"finished,omitempty"`
	Total    int        `json:"total"`
	Done     int        `json:"done"`    // items finished, Skipped ones too
	Skipped  int        `json:"skipped"` // items that expired before they were replayed
	// Unreadable: logged rows passed over while picking the items, as they
	// couldn't be read: the job may not be the newest.
	Unreadable     int                    `json:"unreadable,omitempty"`
	Summary        map[string]replayStats `json:"summary"` // original, replay
	IdenticalRate  float64                `json:"identical_rate"`
	MeanSimilarity float64                `json:"mean_similarity"`
	Items          []replayItem           `json:"items,omitempty"`
}

var replayIDRe = regexp.MustCompile(`^rpl_[0-9a-f]{16}$`)

// maxReplayText bounds each answer a job keeps (for reading, not replaying).
const maxReplayText = 16 << 10

type replayManager struct {
	s      *Server
	dir    string
	mu     sync.Mutex
	jobs   map[string]*replayJob
	cancel map[string]context.CancelFunc
	busy   bool // a job is being made or running (claim)
	// unsaved: jobs whose last save failed, written again by prune until
	// one works (before, a failed save was only logged, so an
	// item blanked by retention could stay on disk until the job went).
	unsaved map[string]bool
	// unread: the job folder, or a job's file, couldn't be read, so a
	// job on disk may be missing from jobs, where retention never sees it.
	// prune reads the folder again until it's all read
	// (before, such a job stayed on disk, prompts and all, until a restart
	// read it).
	unread bool
}

// claim reserves the one job that may run at a time; unclaim, or the end of
// its run, lets go of it.
func (m *replayManager) claim() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.busy {
		return false
	}
	m.busy = true
	return true
}

func (m *replayManager) unclaim() {
	m.mu.Lock()
	m.busy = false
	m.mu.Unlock()
}

func replayBusy(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "30")
	apiError(w, http.StatusConflict, "invalid_request_error", "replay_running",
		"Another replay job is running; one runs at a time. Wait for it to finish, or cancel it.")
}

func newReplayManager(s *Server, dataDir string) *replayManager {
	m := &replayManager{s: s, dir: filepath.Join(dataDir, "replays"), jobs: map[string]*replayJob{}, cancel: map[string]context.CancelFunc{}, unsaved: map[string]bool{}}
	m.loadLocked()
	return m
}

// loadLocked adds the jobs on disk that aren't in jobs (m.mu held, or
// before m is shared). One that can't be read leaves m.unread set, so prune
// tries again; a file that is read but isn't a job is skipped.
func (m *replayManager) loadLocked() {
	ents, err := os.ReadDir(m.dir)
	m.unread = err != nil && !errors.Is(err, os.ErrNotExist)
	if m.unread {
		log.Printf("replays: reading %s: %v (tried again at the next prune)", m.dir, err)
	}
	for _, e := range ents {
		id, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !replayIDRe.MatchString(id) || m.jobs[id] != nil {
			continue
		}
		data, err := os.ReadFile(filepath.Join(m.dir, e.Name()))
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) { // deleted since: nothing to read
				log.Printf("replays: reading job %s: %v (tried again at the next prune)", id, err)
				m.unread = true
			}
			continue
		}
		var j replayJob
		if json.Unmarshal(data, &j) != nil || j.ID != id {
			log.Printf("replays: %s isn't a replay job; skipped", e.Name())
			continue
		}
		if j.Status == "running" {
			j.Status = "interrupted" // the router stopped while it ran
		}
		m.jobs[id] = &j
	}
}

// save writes j to its file (m.mu held). A failure is logged, returned and
// remembered (unsaved): prune writes the job again until it's saved.
func (m *replayManager) save(j *replayJob) error {
	err := os.MkdirAll(m.dir, 0o700)
	if err == nil {
		data, _ := json.Marshal(j)
		// Not durable yet is saved: the new file is in place, and the
		// directory sync is retried by housekeeping.
		if err = atomicWriteDurable(filepath.Join(m.dir, j.ID+".json"), data, 0o600); errors.Is(err, errNotDurable) {
			err = nil
		}
	}
	if err != nil {
		log.Printf("replays: saving %s: %v (tried again at the next prune)", j.ID, err)
		m.unsaved[j.ID] = true
		return err
	}
	delete(m.unsaved, j.ID)
	return nil
}

// prune deletes jobs older than the body log's retention (they hold its
// prompts and answers): at startup and hourly (housekeep), and before
// jobs are listed. One that can't be deleted stays (hidden: expired) and is
// tried again.
func (m *replayManager) prune(now time.Time, keep time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.unread {
		m.loadLocked() // before retention, so what it reads is pruned too
	}
	for id, j := range m.jobs {
		if !j.expired(now, keep) {
			// Its items leave with the log they came from, running or not.
			dirty := false
			for i := range j.Items {
				if it := &j.Items[i]; !it.Expired && sourceExpired(it.Time, now, keep) {
					it.redact()
					dirty = true
				}
			}
			if dirty || m.unsaved[id] {
				m.save(j)
			}
			continue
		}
		if err := os.Remove(filepath.Join(m.dir, id+".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("replays: deleting expired job %s: %v (tried again in an hour)", id, err)
			continue
		}
		delete(m.jobs, id)
		delete(m.unsaved, id)
	}
}

// expired is a finished job past the body log's retention.
func (j *replayJob) expired(now time.Time, keep time.Duration) bool {
	return j.Status != "running" && j.Created.Add(keep).Before(now)
}

// replayKeep is how long replay jobs are kept: request_log_days.
func (s *Server) replayKeep() time.Duration {
	return time.Duration(s.cfg.Load().RequestLogDays) * 24 * time.Hour
}

// answerText is an answer's text and finish reason: from a JSON body (chat
// or completions), else the text as it is (a streamed answer, logged as
// its text).
func answerText(body string) (text, finish string) {
	b := []byte(strings.TrimSpace(body))
	if !json.Valid(b) || !rawjson.IsKind(b, '{') {
		return body, ""
	}
	var first []byte
	rawjson.EachElem(rawjson.Obj(b, "choices"), func(e []byte) bool { first = e; return false })
	if first == nil {
		return body, ""
	}
	finish, _ = rawjson.String(first, "finish_reason")
	if t, ok := contentText(rawjson.Obj(rawjson.Obj(first, "message"), "content")); ok {
		return t, finish
	}
	if t, ok := rawjson.String(first, "text"); ok {
		return t, finish
	}
	return "", finish
}

// answerKey is what decides whether two answers are the same, in full: a
// streamed answer is logged as its text, tool calls written in as
// "\n[tool call NAME] ARGS" (bodyCapture.event), and a buffered one (every
// replay) is written the same way (before, equal tool calls
// compared different across the two). A buffered one's choices are taken in
// index order, each but choice 0 after "[choice N]", N its index, as a
// stream is logged (before, in the order sent, so the same
// answers sent in another order compared different, and different ones
// could compare the same). That text (flat) is what's shown
// and what words shared is measured on; whether two answers are identical
// is decided by key, each choice's content, refusal and calls as separate
// values, since text can read like those labels.
func answerKey(body string) answerKeys {
	b := []byte(strings.TrimSpace(body))
	if !json.Valid(b) || !rawjson.IsKind(b, '{') {
		return plainAnswerKeys(body)
	}
	var v struct {
		Choices []struct {
			Index   *int   `json:"index"`
			Text    string `json:"text"`
			Message struct {
				Content      json.RawMessage `json:"content"`
				Refusal      string          `json:"refusal"`
				FunctionCall struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function_call"`
				Audio struct {
					Transcript string `json:"transcript"`
				} `json:"audio"`
				ToolCalls []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
					Custom struct {
						Name  string `json:"name"`
						Input string `json:"input"`
					} `json:"custom"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(b, &v) != nil || len(v.Choices) == 0 {
		text, _ := answerText(body)
		return plainAnswerKeys(text)
	}
	// Each choice's index, or its place when any has none (one choice
	// often has none).
	idx := make([]int, len(v.Choices))
	for i, ch := range v.Choices {
		if ch.Index == nil {
			idx = nil
			break
		}
		idx[i] = *ch.Index
	}
	order := make([]int, len(v.Choices))
	for i := range order {
		order[i] = i
	}
	if idx != nil {
		sort.SliceStable(order, func(a, b int) bool { return idx[order[a]] < idx[order[b]] })
	}
	var sb strings.Builder
	var rec []answerChoice
	for n, i := range order {
		ch := v.Choices[i]
		m := ch.Message
		label := n
		if idx != nil {
			label = idx[i]
		}
		a := answerChoice{Index: label}
		if label != 0 {
			// Where one choice ends: the same text split
			// differently between choices isn't the same answer.
			fmt.Fprintf(&sb, "\n[choice %d]\n", label)
		}
		content, _ := contentText(m.Content) // a string or parts (parts were dropped)
		partText, partRefusal := contentParts(m.Content)
		a.Content, a.Refusal = partText+ch.Text+m.Audio.Transcript, partRefusal+m.Refusal
		sb.WriteString(content + m.Refusal + ch.Text + m.Audio.Transcript)
		if m.FunctionCall.Name != "" {
			sb.WriteString("\n[function call " + m.FunctionCall.Name + "] ")
		}
		sb.WriteString(m.FunctionCall.Arguments)
		if m.FunctionCall.Name != "" || m.FunctionCall.Arguments != "" {
			a.Calls = append(a.Calls, answerCall{Type: "function_call", Name: m.FunctionCall.Name, Args: m.FunctionCall.Arguments})
		}
		for _, tc := range m.ToolCalls {
			if tc.Function.Name != "" {
				sb.WriteString("\n[tool call " + tc.Function.Name + "] ")
			}
			if tc.Custom.Name != "" {
				sb.WriteString("\n[tool call " + tc.Custom.Name + "] ")
			}
			sb.WriteString(tc.Function.Arguments + tc.Custom.Input)
			call := answerCall{Type: "function", Name: tc.Function.Name, Args: tc.Function.Arguments}
			if tc.Custom.Name != "" || tc.Custom.Input != "" {
				call = answerCall{Type: "custom", Name: tc.Custom.Name, Args: tc.Custom.Input}
			}
			a.Calls = append(a.Calls, call)
		}
		rec = append(rec, a)
	}
	return answerKeys{flat: strings.TrimSpace(sb.String()), key: recordKey(rec)}
}

// answerKeys is what an answer is compared by: flat, its text as shown
// (choices and calls written in as labels), and key, its choices as typed
// values (recordKey). key is "" for an older streamed entry whose text has
// labels: it can't be read back into choices, so it's compared by flat, as
// in earlier builds.
type answerKeys struct{ flat, key string }

// answerChoice is one choice as compared: its content (or completions
// text, or audio transcript), refusal and calls, apart.
type answerChoice struct {
	Index   int          `json:"index"`
	Content string       `json:"content,omitempty"`
	Refusal string       `json:"refusal,omitempty"`
	Calls   []answerCall `json:"calls,omitempty"`
}

// answerCall is one call a choice makes: a tool's function or custom
// tool, or a legacy function_call.
type answerCall struct {
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
	Args string `json:"args,omitempty"`
}

// recordKey is choices as compared: in index order, content and refusal
// without surrounding space, a choice with nothing in it left out (an empty
// answer is the same streamed or not), as JSON, so no text can read as a
// choice's end or a call.
func recordKey(rec []answerChoice) string {
	out := make([]answerChoice, 0, len(rec))
	for _, c := range rec {
		c.Content, c.Refusal = strings.TrimSpace(c.Content), strings.TrimSpace(c.Refusal)
		if c.Content != "" || c.Refusal != "" || len(c.Calls) > 0 {
			out = append(out, c)
		}
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].Index < out[b].Index })
	b, _ := json.Marshal(out)
	return string(b)
}

// hasAnswerLabel reports text that reads like a label the flat form
// writes: such text, streamed, is logged with its record (bodyEntry.Answer).
func hasAnswerLabel(s string) bool {
	return strings.Contains(s, "[choice ") || strings.Contains(s, "[tool call ") || strings.Contains(s, "[function call ")
}

// plainAnswerKeys is an answer logged as text alone: one choice of that content,
// unless it has labels (an older entry: compared by its text).
func plainAnswerKeys(text string) answerKeys {
	k := answerKeys{flat: strings.TrimSpace(text)}
	if !hasAnswerLabel(text) {
		k.key = recordKey([]answerChoice{{Content: text}})
	}
	return k
}

// contentText is a message's content as text: a string as it is; a list of
// parts as its text parts' text and refusal parts' refusal, in order, with
// any other part written as its JSON, so a difference there still shows
// (before, a list of parts was no text at all, and two
// different answers compared identical). ok is false for null or absent.
func contentText(raw []byte) (string, bool) {
	var sb strings.Builder
	ok := eachContentPart(raw, func(text string, refusal bool) { sb.WriteString(text) })
	return sb.String(), ok
}

// contentParts is a message's content as compared: its text (other parts
// as their JSON) and its refusal parts' refusal, apart, each in order, so
// a refusal sent as a part is the same as one sent as the message's
// refusal or streamed (before, it counted as text).
func contentParts(raw []byte) (content, refusal string) {
	var c, r strings.Builder
	eachContentPart(raw, func(text string, isRefusal bool) {
		if isRefusal {
			r.WriteString(text)
		} else {
			c.WriteString(text)
		}
	})
	return c.String(), r.String()
}

// eachContentPart calls fn with content's text in order: a string whole,
// or each part of a list (a refusal part's refusal marked as such, a part
// other than text or refusal as its JSON). false for null, absent or
// anything else.
func eachContentPart(raw []byte, fn func(text string, refusal bool)) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return false
	}
	if raw[0] == '"' {
		var t string
		if json.Unmarshal(raw, &t) != nil {
			return false
		}
		fn(t, false)
		return true
	}
	if raw[0] != '[' {
		return false
	}
	rawjson.EachElem(raw, func(part []byte) bool {
		typ, _ := rawjson.String(part, "type")
		switch t, ok := rawjson.String(part, typ); {
		case ok && (typ == "text" || typ == "refusal"):
			fn(t, typ == "refusal")
		default:
			var c bytes.Buffer
			if json.Compact(&c, part) == nil {
				fn("["+c.String()+"]", false)
			}
		}
		return true
	})
	return true
}

// compareAnswers is two full answers' similarity and whether they're the
// same (answerKey): never from the clipped text a job keeps. Same is by
// their records, or by their text when one has none (an older entry).
func compareAnswers(orig, rep answerKeys) (float64, bool) {
	sim := similarity(orig.flat, rep.flat)
	if orig.key == "" || rep.key == "" {
		return sim, orig.flat == rep.flat
	}
	return sim, orig.key == rep.key
}

// lastPrompt is the request's last user message (or prompt), for showing.
func lastPrompt(req []byte) string {
	var v struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		Prompt json.RawMessage `json:"prompt"`
	}
	json.Unmarshal(req, &v)
	text := func(raw json.RawMessage) string {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return s
		}
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &parts) == nil {
			var b []string
			for _, p := range parts {
				if p.Text != "" {
					b = append(b, p.Text)
				}
			}
			return strings.Join(b, " ")
		}
		return string(raw)
	}
	for i := len(v.Messages) - 1; i >= 0; i-- {
		if v.Messages[i].Role == "user" {
			return clampUTF8(text(v.Messages[i].Content), 2000)
		}
	}
	if len(v.Prompt) > 0 {
		return clampUTF8(text(v.Prompt), 2000)
	}
	return ""
}

// similarity is how alike two answers' words are (Jaccard, 0 to 1).
func similarity(a, b string) float64 {
	words := func(s string) map[string]bool {
		out := map[string]bool{}
		for _, w := range strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) }) {
			out[w] = true
		}
		return out
	}
	wa, wb := words(a), words(b)
	if len(wa) == 0 && len(wb) == 0 {
		return 1
	}
	inter := 0
	for w := range wa {
		if wb[w] {
			inter++
		}
	}
	return float64(inter) / float64(len(wa)+len(wb)-inter)
}

// replayable reports why a logged entry can't be replayed ("" if it can).
func replayable(e *bodyEntry) string {
	switch {
	case !replayEndpoints[e.Endpoint]:
		return "only chat and completions requests can be replayed"
	case len(e.Request) == 0 || !rawjson.IsKind(e.Request, '{'):
		return "the logged request isn't JSON"
	case e.Truncated:
		return "the logged request or answer wasn't logged in full (over the body log's limit, or a choice index it doesn't keep)"
	}
	return ""
}

// original is a logged entry's own answer, and what it is compared by
// (answerKey).
func original(e *bodyEntry) (replaySide, answerKeys) {
	text, finish := answerText(e.Response)
	key := answerKey(e.Response)
	if e.Streamed {
		// Its text as it is, even when it reads as a JSON response; its
		// record when it was logged with one.
		text, finish, key = e.Response, "", plainAnswerKeys(e.Response)
		var rec []answerChoice
		if len(e.Answer) > 0 && json.Unmarshal(e.Answer, &rec) == nil {
			key.key = recordKey(rec)
		}
	}
	if e.Finish != "" {
		finish = e.Finish
	}
	shown := clampUTF8(text, maxReplayText)
	return replaySide{Model: e.Model, ServedBy: e.ServedBy, Status: e.Status, Text: shown, Clipped: len(shown) < len(text), Finish: finish,
		LatencyMs: e.LatencyMs, PromptTokens: e.PromptTokens, CompletionTokens: e.CompletionTokens}, key
}

// replayOne sends a logged request to target, as "(replay)", not streamed,
// and returns its answer, and what it is compared by (answerKey).
func (s *Server) replayOne(ctx context.Context, e *bodyEntry, target string, interactive bool) (replaySide, answerKeys) {
	var body map[string]json.RawMessage
	if json.Unmarshal(e.Request, &body) != nil {
		return replaySide{Model: target, Error: "the logged request isn't a JSON object"}, answerKeys{}
	}
	name, _ := json.Marshal(target)
	body["model"] = name
	delete(body, "stream")
	delete(body, "stream_options")
	data, _ := json.Marshal(body)
	cfg := s.cfg.Load()
	timeout := time.Duration(cfg.MaxRequestSecs) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.WithValue(ctx, replayCtxKey{}, e.ID), timeout)
	defer cancel()
	ctx, outcome := withOutcome(ctx)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/v1"+e.Endpoint, bytes.NewReader(data))
	if err != nil {
		return replaySide{Model: target, Error: err.Error()}, answerKeys{}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", "replay-"+randHex(8))
	req.RemoteAddr = "127.0.0.1:0"
	key := *replayKey
	if interactive {
		key.Priority = ""
	}
	rt, unpin := s.useRouter()
	cw := &captureWriter{h: http.Header{}, limit: 16 << 20}
	start := time.Now()
	s.proxy(cw, req, &key, rt, false)
	unpin()
	out := replaySide{Model: target, Status: cw.status, LatencyMs: time.Since(start).Milliseconds(), UpstreamModel: outcome.upstream}
	if outcome.servedBy != "" && outcome.servedBy != target {
		out.ServedBy = outcome.servedBy // the route that answered (not the backend's own name for its model)
	}
	b := cw.buf.Bytes()
	switch {
	case cw.status >= 400 || cw.status == 0:
		msg, _ := rawjson.String(rawjson.Obj(b, "error"), "message")
		out.Error = cmpOrStr(msg, fmt.Sprintf("HTTP %d", cw.status))
		return out, answerKeys{}
	case cw.over:
		out.Error = fmt.Sprintf("the answer was over %d MB, so it isn't compared", cw.limit>>20)
		return out, answerKeys{}
	case outcome.done && outcome.fail != "":
		out.Error = "the answer was incomplete (" + outcome.fail + ")"
		return out, answerKeys{}
	}
	text, finish := answerText(string(b))
	out.Text, out.Finish = clampUTF8(text, maxReplayText), finish
	out.Clipped = len(out.Text) < len(text)
	var u struct {
		Usage struct {
			Prompt     int64 `json:"prompt_tokens"`
			Completion int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(b, &u) == nil {
		out.PromptTokens, out.CompletionTokens = u.Usage.Prompt, u.Usage.Completion
	}
	return out, answerKey(string(b))
}

type replayCtxKey struct{}

// replayOf is the logged request a replay runs again ("" if none).
func replayOf(ctx context.Context) string {
	id, _ := ctx.Value(replayCtxKey{}).(string)
	return id
}

// replayCandidates returns the newest logged requests of model that can be
// replayed, at most n, and how many rows it passed that couldn't be read
// (damaged, or too long): which model's they were is unknown, so the
// newest may be among them (before, they were left out
// without a word, and a job could replay older requests than asked for).
func (s *Server) replayCandidates(ctx context.Context, model string, n int) (_ []bodyEntry, unreadable int, _ error) {
	files, err := datedFiles(s.bodies.dir, "", "2006-01-02")
	if err != nil && !os.IsNotExist(err) {
		return nil, 0, err
	}
	sort.Sort(sort.Reverse(sort.StringSlice(files)))
	now, keep := time.Now(), s.replayKeep()
	var out []bodyEntry
	for _, f := range files {
		if len(out) >= n {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		// A file that can't be read is an error, not an empty day (before, the job silently ran on the rest, or found
		// nothing to replay). One deleted by retention meanwhile is gone.
		long, err := eachLineReverse(f, maxBodyRow, func(line []byte) bool {
			var e bodyEntry
			if !decodeBodyRow(line, &e, &e.ID) {
				unreadable++
				return true
			}
			if e.Model != model || e.Status < 200 || e.Status >= 300 || replayable(&e) != "" {
				return true
			}
			if sourceExpired(e.Time, now, keep) {
				// Past the log's retention (still in a day's file): not
				// picked, so a job's Total is what it can replay.
				return true
			}
			out = append(out, e)
			return len(out) < n && ctx.Err() == nil
		})
		unreadable += long
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, 0, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	return out, unreadable, nil
}

func statsOfSides(items []replayItem, pick func(*replayItem) replaySide) replayStats {
	var st replayStats
	var lat []int64
	var out int64
	var length, empty, ok int
	for i := range items {
		if !items[i].Done || items[i].Skipped {
			continue
		}
		s := pick(&items[i])
		st.Requests++
		if s.Error != "" || s.Status >= 400 {
			st.Errors++
			continue
		}
		ok++
		if s.LatencyMs > 0 {
			lat = append(lat, s.LatencyMs)
		}
		out += s.CompletionTokens
		if s.Finish == "length" {
			length++
		}
		if strings.TrimSpace(s.Text) == "" {
			empty++
		}
	}
	if ok > 0 {
		st.MeanOutput = float64(out) / float64(ok)
		st.LengthRate = float64(length) / float64(ok)
		st.NoContentRate = float64(empty) / float64(ok)
	}
	st.LatencyP50, st.LatencyP95 = pct(lat, 0.5), pct(lat, 0.95)
	return st
}

// summarize fills a job's figures from its items (mu held).
func (j *replayJob) summarize() {
	j.Summary = map[string]replayStats{
		"original": statsOfSides(j.Items, func(it *replayItem) replaySide { return it.Original }),
		"replay":   statsOfSides(j.Items, func(it *replayItem) replaySide { return it.Replay }),
	}
	var both, same int
	var sim float64
	j.Done, j.Skipped = 0, 0
	for _, it := range j.Items {
		if !it.Done {
			continue
		}
		j.Done++
		if it.Skipped {
			j.Skipped++
			continue
		}
		if it.Replay.Error == "" && it.Original.Status < 400 {
			both++
			sim += it.Similarity
			if it.Identical {
				same++
			}
		}
	}
	j.IdenticalRate, j.MeanSimilarity = 0, 0
	if both > 0 {
		j.IdenticalRate, j.MeanSimilarity = float64(same)/float64(both), sim/float64(both)
	}
}

// ---- admin API

// handleReplayOne answers POST /admin/replay {body_id, model}: that logged
// request sent to model now, next to its original answer.
func (s *Server) handleReplayOne(w http.ResponseWriter, r *http.Request) {
	var in struct {
		BodyID string `json:"body_id"`
		Model  string `json:"model"`
	}
	noteAction(r, "replay", "")
	if !decodeBody(w, r, &in) {
		return
	}
	setActionTarget(r, in.BodyID)
	setActionDetail(r, "model", in.Model)
	if s.router.Load().exact[in.Model] == nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "model_not_found", fmt.Sprintf("%q isn't a configured model.", in.Model))
		return
	}
	e, err := s.bodies.get(r.Context(), in.BodyID)
	switch {
	case errors.Is(err, errNoBody):
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", "No logged request with that id (logged bodies are kept for request_log_days).")
		return
	case err != nil && r.Context().Err() != nil:
		// The caller went away while its day's log was read.
		apiError(w, 499, "invalid_request_error", "client_closed", "The request was cancelled.")
		return
	case err != nil:
		// A log that can't be read isn't "no such request"
		// (before, every error was a 404), as for a replay job.
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The body log can't be read: "+err.Error())
		return
	}
	if sourceExpired(e.Time, time.Now(), s.replayKeep()) {
		// Its day's file is kept to the day, the request itself only
		// request_log_days to the hour, like a job's copies.
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", "No logged request with that id (logged bodies are kept for request_log_days).")
		return
	}
	if why := replayable(e); why != "" {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "not_replayable", "This request can't be replayed: "+why+".")
		return
	}
	orig, origFull := original(e)
	rep, repFull := s.replayOne(r.Context(), e, in.Model, true)
	sim, same := compareAnswers(origFull, repFull)
	writeJSON(w, http.StatusOK, map[string]any{"body_id": e.ID, "prompt": lastPrompt(e.Request), "original": orig, "replay": rep,
		"similarity": sim, "identical": rep.Error == "" && same})
}

const maxReplayJob = 500

// handleReplayCreate answers POST /admin/replays {model, target, count}: the
// newest `count` logged requests of model replayed against target in the
// background, two at a time.
func (s *Server) handleReplayCreate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Model  string `json:"model"`
		Target string `json:"target"`
		Count  int    `json:"count"`
	}
	noteAction(r, "replay.job", "")
	if !decodeBody(w, r, &in) {
		return
	}
	setActionDetail(r, "model", in.Model)
	setActionDetail(r, "target", in.Target)
	if in.Count <= 0 {
		in.Count = 100
	}
	in.Count = min(in.Count, maxReplayJob)
	if s.router.Load().exact[in.Target] == nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "model_not_found", fmt.Sprintf("%q isn't a configured model.", in.Target))
		return
	}
	m := s.replays
	m.prune(time.Now(), s.replayKeep())
	// One job at a time: each holds up to 500 logged
	// requests in memory while it runs.
	if !m.claim() {
		replayBusy(w)
		return
	}
	claimed := true
	defer func() {
		if claimed {
			m.unclaim()
		}
	}()
	entries, unreadable, err := s.replayCandidates(r.Context(), in.Model, in.Count)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The body log can't be read: "+err.Error())
		return
	}
	if len(entries) == 0 {
		msg := fmt.Sprintf("No logged chat or completions requests of %q to replay. Turn on request logging (log_bodies) for a key that uses it, then come back.", in.Model)
		if unreadable > 0 {
			msg = fmt.Sprintf("No logged chat or completions requests of %q could be read to replay (%d logged rows couldn't be read).", in.Model, unreadable)
		}
		apiError(w, http.StatusBadRequest, "invalid_request_error", "nothing_to_replay", msg)
		return
	}
	j := &replayJob{ID: "rpl_" + randHex(8), Source: in.Model, Target: in.Target, Status: "running", Created: time.Now().UTC(), Total: len(entries), Unreadable: unreadable}
	for _, e := range entries {
		orig, _ := original(&e)
		j.Items = append(j.Items, replayItem{BodyID: e.ID, Time: e.Time, User: e.User, Prompt: lastPrompt(e.Request), Original: orig})
	}
	j.summarize()
	ctx, cancel := context.WithCancel(s.bg)
	m.mu.Lock()
	// Saved before anything is replayed (before, a job that
	// couldn't be saved still ran, and was gone after a restart).
	if err := m.save(j); err != nil {
		delete(m.unsaved, j.ID)
		m.mu.Unlock()
		cancel()
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The replay job can't be saved: "+err.Error())
		return
	}
	m.jobs[j.ID] = j
	m.cancel[j.ID] = cancel
	view := *j
	view.Items = nil
	m.mu.Unlock()
	setActionTarget(r, j.ID)
	setActionDetail(r, "requests", j.Total)
	if s.bgWork.goBG(func() { m.run(ctx, j, entries) }) {
		claimed = false // run lets go of it
	} else {
		// Shutting down: it never starts.
		m.mu.Lock()
		cancel()
		delete(m.cancel, j.ID)
		now := time.Now().UTC()
		j.Status, j.Finished = "interrupted", &now
		m.save(j)
		view.Status, view.Finished = j.Status, j.Finished
		m.mu.Unlock()
	}
	writeJSON(w, http.StatusOK, view)
}

func (m *replayManager) run(ctx context.Context, j *replayJob, entries []bodyEntry) {
	defer func() {
		m.mu.Lock()
		if c := m.cancel[j.ID]; c != nil {
			c()
			delete(m.cancel, j.ID)
		}
		j.summarize()
		if j.Status == "running" {
			// Done only when every item was: else the router is stopping
			// (a cancel set its own status).
			j.Status = "done"
			if j.Done < j.Total {
				j.Status = "interrupted"
			}
		}
		now := time.Now().UTC()
		j.Finished = &now
		if m.jobs[j.ID] == j { // not deleted meanwhile
			m.save(j)
		}
		m.busy = false
		m.mu.Unlock()
	}()
	next := make(chan int)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				if sourceExpired(entries[i].Time, time.Now(), m.s.replayKeep()) {
					// Past the log's retention: not replayed any more.
					m.mu.Lock()
					it := &j.Items[i]
					it.redact()
					it.Replay, it.Done, it.Skipped = replaySide{Model: j.Target, Error: "its logged request expired (request_log_days) before it was replayed"}, true, true
					j.summarize()
					m.mu.Unlock()
					entries[i] = bodyEntry{}
					continue
				}
				rep, repFull := m.s.replayOne(ctx, &entries[i], j.Target, false)
				if ctx.Err() != nil {
					return
				}
				_, origFull := original(&entries[i])
				sim, same := compareAnswers(origFull, repFull)
				m.mu.Lock()
				it := &j.Items[i]
				it.Replay, it.Done = rep, true
				it.Similarity, it.Identical = sim, rep.Error == "" && same
				if it.Expired { // expired while it was being replayed
					it.Replay.Text = ""
				}
				entries[i] = bodyEntry{} // done with its copy of the request
				j.summarize()
				if j.Done%10 == 0 && m.jobs[j.ID] == j {
					m.save(j)
				}
				m.mu.Unlock()
			}
		}()
	}
	for i := range entries {
		select {
		case next <- i:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
	}
	close(next)
	wg.Wait()
}

func (s *Server) handleReplayList(w http.ResponseWriter, r *http.Request) {
	m := s.replays
	now, keep := time.Now(), s.replayKeep()
	m.prune(now, keep)
	m.mu.Lock()
	out := []replayJob{}
	for _, j := range m.jobs {
		if j.expired(now, keep) {
			continue // couldn't be deleted yet
		}
		v := *j
		v.Items = nil
		out = append(out, v)
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Created.After(out[j].Created) })
	writeJSON(w, http.StatusOK, map[string]any{"replays": out})
}

func (s *Server) handleReplayGet(w http.ResponseWriter, r *http.Request) {
	m := s.replays
	// Items whose logged request expired are blanked before they're shown,
	// not at the next hourly prune.
	m.prune(time.Now(), s.replayKeep())
	m.mu.Lock()
	j := m.jobs[r.PathValue("id")]
	if j != nil && j.expired(time.Now(), s.replayKeep()) {
		j = nil // past retention, deleted at the next prune
	}
	var v replayJob
	if j != nil {
		v = *j
		v.Items = append([]replayItem(nil), j.Items...)
	}
	m.mu.Unlock()
	if j == nil {
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", "No replay job with that id.")
		return
	}
	writeJSON(w, http.StatusOK, v)
}

func (s *Server) handleReplayCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	noteAction(r, "replay.cancel", id)
	m := s.replays
	m.mu.Lock()
	j := m.jobs[id]
	var status string
	if j != nil {
		if j.Status == "running" {
			j.Status = "cancelled"
			if c := m.cancel[id]; c != nil {
				c()
			}
		}
		status = j.Status // a job that had ended keeps its status
	}
	m.mu.Unlock()
	if j == nil {
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", "No replay job with that id.")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": status})
}

func (s *Server) handleReplayDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	noteAction(r, "replay.delete", id)
	m := s.replays
	m.mu.Lock()
	j := m.jobs[id]
	var err error
	if j != nil {
		if c := m.cancel[id]; c != nil {
			j.Status = "cancelled"
			c()
		}
		// Forgotten only once its file is gone (before, a
		// file that couldn't be removed came back at the next start, after
		// the delete was reported done).
		if err = os.Remove(filepath.Join(m.dir, id+".json")); err == nil || errors.Is(err, os.ErrNotExist) {
			err = nil
			delete(m.jobs, id)
			delete(m.unsaved, id) // nothing left to save (before, its retry entry stayed)
		}
	}
	m.mu.Unlock()
	if j == nil {
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", "No replay job with that id.")
		return
	}
	if err != nil {
		log.Printf("replays: deleting %s: %v", id, err)
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The replay job couldn't be deleted (its file can't be removed); it was stopped. Try again.")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "deleted": true})
}
