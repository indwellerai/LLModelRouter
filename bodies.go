package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llmodelrouter/internal/sse"
)

// Opt-in request/response logging for debugging, enabled per key
// (Key.LogBodies). Entries go to data/bodies/YYYY-MM-DD.jsonl and are deleted
// after request_log_days (default 7). Bodies are truncated at maxBodyLog.

const maxBodyLog = 256 << 10

// maxBodyRow bounds one entry as written (a line of a day's file), and so
// what every reader of the log takes: an entry by id, the list, replay
// selection (before, the list and replays read at most about
// 1.1 MB, an entry by id 8 MB, and entries in between were left out). Its
// fields are each at most maxBodyLog; JSON escaping can grow them, which
// this leaves room for. One still over it is written without its replay
// record, marked truncated, or else not at all (bodyRow).
const maxBodyRow = 8 << 20

// decodeBodyRow decodes one row of the log into v and reports whether it
// is an entry: JSON with an id (*id, v's), which every entry the router
// writes has. Anything else (damaged, or edited by hand) is unreadable, to
// the list and to replays alike (before, replays took a row
// without an id, and passed over "null" or "{}" without counting them).
func decodeBodyRow(line []byte, v any, id *string) bool {
	return json.Unmarshal(line, v) == nil && *id != ""
}

// marshalLog is v as the log writes it: JSON without HTML escaping, so
// "<", ">" and "&" (markup, code) take 1 byte, not 6.
func marshalLog(v any) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if enc.Encode(v) != nil {
		return nil
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n"))
}

// bodyRow is e as a line of the log, at most maxBodyRow before its
// newline, as the readers take it: without its replay record when that's what makes it too long
// (it's then marked truncated, so it isn't replayed), nil when it's too
// long even so.
func bodyRow(e bodyEntry) []byte {
	line := marshalLog(e)
	if len(line) > maxBodyRow && len(e.Answer) > 0 {
		e.Answer, e.Truncated = nil, true
		line = marshalLog(e)
	}
	if line == nil || len(line) > maxBodyRow {
		return nil
	}
	return append(line, '\n')
}

// Body logging's memory is bounded in bytes, not only per entry: what all
// requests being captured hold at once (maxCaptureBytes; a capture past it is
// truncated) and what waits for the writer (maxQueuedBodyBytes; an entry past
// it is dropped and counted). Both are outside max_buffered_mb, which bounds
// inference buffers. (Vars for tests.)
var (
	maxCaptureBytes    int64        = 64 << 20
	maxQueuedBodyBytes int64        = 64 << 20
	captureBytes       atomic.Int64 // held by captures in progress
)

type bodyEntry struct {
	ID        string          `json:"id"`
	Time      time.Time       `json:"ts"`
	KeyID     string          `json:"key_id"`
	User      string          `json:"user"`
	Model     string          `json:"model"`
	Endpoint  string          `json:"endpoint"`
	Status    int             `json:"status"`
	Request   json.RawMessage `json:"request,omitempty"`      // the client's JSON request
	RequestTx string          `json:"request_text,omitempty"` // non-JSON (multipart summary)
	Response  string          `json:"response"`               // body, or the streamed text
	Reasoning string          `json:"reasoning,omitempty"`    // streamed reasoning text
	Truncated bool            `json:"truncated,omitempty"`
	// Streamed: Response is a streamed answer's text, never a JSON body to
	// read choices from (before, text that happened to be a
	// chat response's JSON was compared as one). Older entries are told
	// apart by their text, as before.
	Streamed bool `json:"streamed,omitempty"`
	// Answer: a streamed answer as replays compare it ([]answerChoice:
	// each choice's content, refusal and calls apart), when its text alone
	// can't say which is which (several choices, a call, a refusal, or text
	// that reads like one of those). Previously, two different
	// answers could be logged as the same text.
	Answer json.RawMessage `json:"answer,omitempty"`
	// How the request went: what replays compare with.
	LatencyMs        int64  `json:"latency_ms,omitempty"`
	PromptTokens     int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens int64  `json:"completion_tokens,omitempty"`
	Finish           string `json:"finish,omitempty"`
	ServedBy         string `json:"served_by,omitempty"`
	Variant          string `json:"variant,omitempty"`
}

// bodyCapture collects the response while it is relayed.
type bodyCapture struct {
	resp strings.Builder // a whole body, or streamed Responses API text
	// choices: streamed chat and completions text, per choice index, so
	// two choices sent interleaved aren't mixed together.
	choices   []*capturedChoice
	respLen   int // bytes in resp and choices together (at most maxBodyLog)
	reasoning strings.Builder
	truncated bool
	streamed  bool  // an SSE stream was captured (bodyEntry.Streamed)
	held      int64 // bytes counted in captureBytes (release gives them back)
}

// capturedChoice is one streamed choice, kept in the parts a buffered one
// has: its content and refusal, a legacy function call, and each tool call
// in index order (parallel calls arrive interleaved).
type capturedChoice struct {
	content, refusal strings.Builder
	fnName, fnArgs   strings.Builder
	tools            []*capturedCall
}

// capturedCall is one streamed tool call.
type capturedCall struct {
	custom     bool // a custom tool's call (input), not a function's (arguments)
	name, args strings.Builder
}

// maxCaptureIndex bounds the choice and tool call indexes a capture keeps
// apart: as many choices as a stream may have (maxChoices). What arrives
// for one outside 0 to it isn't logged, and the entry is marked truncated
// (before, the limit was 63 and a higher index was mixed into
// the last, so two equal answers compared different).
const maxCaptureIndex = maxChoices - 1

// choice is the capture of choice i, nil (and the capture truncated) for
// an index outside 0 to maxCaptureIndex.
func (c *bodyCapture) choice(i int) *capturedChoice {
	if i < 0 || i > maxCaptureIndex {
		c.truncated = true
		return nil
	}
	for len(c.choices) <= i {
		c.choices = append(c.choices, nil)
	}
	if c.choices[i] == nil {
		c.choices[i] = &capturedChoice{}
	}
	return c.choices[i]
}

// tool is the capture of tool call i, nil (and the capture truncated) for
// an index outside 0 to maxCaptureIndex.
func (c *bodyCapture) tool(ch *capturedChoice, i int) *capturedCall {
	if i < 0 || i > maxCaptureIndex {
		c.truncated = true
		return nil
	}
	for len(ch.tools) <= i {
		ch.tools = append(ch.tools, nil)
	}
	if ch.tools[i] == nil {
		ch.tools[i] = &capturedCall{}
	}
	return ch.tools[i]
}

// response is the captured response as logged: a streamed one's choices in
// index order, each but choice 0 after a "[choice N]" line, N its index, as
// answerKey writes a buffered one, so equal answers compare equal however
// they were sent. An index no event named has no line.
func (c *bodyCapture) response() string {
	if len(c.choices) == 0 {
		return c.resp.String()
	}
	var b strings.Builder
	b.WriteString(c.resp.String())
	for i, ch := range c.choices {
		if ch == nil {
			continue
		}
		if i > 0 {
			fmt.Fprintf(&b, "\n[choice %d]\n", i)
		}
		b.WriteString(ch.content.String())
		b.WriteString(ch.refusal.String())
		if ch.fnName.Len() > 0 {
			b.WriteString("\n[function call " + ch.fnName.String() + "] ")
		}
		b.WriteString(ch.fnArgs.String())
		for _, tc := range ch.tools {
			if tc == nil {
				continue
			}
			if tc.name.Len() > 0 {
				b.WriteString("\n[tool call " + tc.name.String() + "] ")
			}
			b.WriteString(tc.args.String())
		}
	}
	return b.String()
}

// record is a streamed answer's choices as replays compare them.
func (c *bodyCapture) record() []answerChoice {
	var out []answerChoice
	for i, ch := range c.choices {
		if ch == nil {
			continue
		}
		a := answerChoice{Index: i, Content: ch.content.String(), Refusal: ch.refusal.String()}
		if ch.fnName.Len() > 0 || ch.fnArgs.Len() > 0 {
			a.Calls = append(a.Calls, answerCall{Type: "function_call", Name: ch.fnName.String(), Args: ch.fnArgs.String()})
		}
		for _, tc := range ch.tools {
			if tc == nil {
				continue
			}
			typ := "function"
			if tc.custom {
				typ = "custom"
			}
			a.Calls = append(a.Calls, answerCall{Type: typ, Name: tc.name.String(), Args: tc.args.String()})
		}
		out = append(out, a)
	}
	return out
}

// answer is bodyEntry.Answer: nil when the logged text says it all (one
// choice, 0, of content alone that doesn't read like a label), when nothing
// was streamed per choice, or when the capture is incomplete (not replayed).
func (c *bodyCapture) answer() json.RawMessage {
	if len(c.choices) == 0 || c.truncated {
		return nil
	}
	rec := c.record()
	if len(rec) == 0 || len(rec) == 1 && rec[0].Index == 0 && rec[0].Refusal == "" && len(rec[0].Calls) == 0 && !hasAnswerLabel(rec[0].Content) {
		return nil
	}
	return marshalLog(rec)
}

// take counts n more captured bytes against maxCaptureBytes: false (and the
// capture marked truncated) when all captures together are at the limit.
func (c *bodyCapture) take(n int) bool {
	if captureBytes.Add(int64(n)) > maxCaptureBytes {
		captureBytes.Add(-int64(n))
		c.truncated = true
		return false
	}
	c.held += int64(n)
	return true
}

// release gives the capture's bytes back (its entry was handed to the writer,
// whose queue counts them from then on).
func (c *bodyCapture) release() {
	captureBytes.Add(-c.held)
	c.held = 0
}

func (c *bodyCapture) add(b *strings.Builder, s string) {
	c.addN(b, s, b.Len())
}

// addResp adds s to a part of the response: its parts share maxBodyLog.
func (c *bodyCapture) addResp(b *strings.Builder, s string) {
	if n := c.addN(b, s, c.respLen); n > 0 {
		c.respLen += n
	}
}

// addN adds what of s fits in maxBodyLog past used, and says how much.
func (c *bodyCapture) addN(b *strings.Builder, s string, used int) int {
	if s == "" {
		return 0
	}
	if used+len(s) > maxBodyLog {
		s = s[:max(0, maxBodyLog-used)]
		c.truncated = true
	}
	if !c.take(len(s)) {
		return 0
	}
	b.WriteString(s)
	return len(s)
}

// event extracts streamed text from one SSE event.
func (c *bodyCapture) event(ev []byte) {
	// One event's data, its data: lines joined as the relay reads them (a
	// JSON object may be split over several lines).
	if data, ok := sse.Data(ev); ok {
		data = bytes.TrimSpace(data)
		var chunk struct {
			Type    string          `json:"type"`  // Responses API events
			Delta   json.RawMessage `json:"delta"` // Responses API: the text delta
			Choices []struct {
				Index int `json:"index"`
				Delta struct {
					Content          string   `json:"content"`
					Refusal          string   `json:"refusal"`
					ReasoningContent string   `json:"reasoning_content"`
					Reasoning        string   `json:"reasoning"`
					FunctionCall     struct { // legacy function calling
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function_call"`
					Audio struct {
						Transcript string `json:"transcript"`
					} `json:"audio"`
					ToolCalls []struct {
						Index    int `json:"index"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
						Custom struct {
							Name  string `json:"name"`
							Input string `json:"input"`
						} `json:"custom"`
					} `json:"tool_calls"`
				} `json:"delta"`
				Text string `json:"text"`
			} `json:"choices"`
		}
		c.streamed = true
		if json.Unmarshal(data, &chunk) != nil {
			return
		}
		for _, ch := range chunk.Choices {
			cc := c.choice(ch.Index)
			if cc == nil {
				continue
			}
			c.addResp(&cc.content, ch.Delta.Content+ch.Text+ch.Delta.Audio.Transcript)
			c.addResp(&cc.refusal, ch.Delta.Refusal)
			if cc.fnName.Len() == 0 { // a name sent again in a later chunk is the same name
				c.addResp(&cc.fnName, ch.Delta.FunctionCall.Name)
			}
			c.addResp(&cc.fnArgs, ch.Delta.FunctionCall.Arguments)
			c.add(&c.reasoning, ch.Delta.ReasoningContent+ch.Delta.Reasoning)
			for _, tc := range ch.Delta.ToolCalls {
				call := c.tool(cc, tc.Index)
				if call == nil {
					continue
				}
				if tc.Custom.Name != "" || tc.Custom.Input != "" {
					call.custom = true
				}
				if call.name.Len() == 0 {
					c.addResp(&call.name, tc.Function.Name+tc.Custom.Name)
				}
				c.addResp(&call.args, tc.Function.Arguments+tc.Custom.Input)
			}
		}
		var delta string
		if strings.HasSuffix(chunk.Type, ".delta") && json.Unmarshal(chunk.Delta, &delta) == nil {
			switch {
			case strings.Contains(chunk.Type, "reasoning"):
				c.add(&c.reasoning, delta)
			case strings.HasPrefix(chunk.Type, "response.output_text"), strings.HasPrefix(chunk.Type, "response.refusal"), strings.HasPrefix(chunk.Type, "response.function_call_arguments"),
				strings.HasPrefix(chunk.Type, "response.custom_tool_call_input"), strings.HasPrefix(chunk.Type, "response.mcp_call_arguments"),
				strings.HasPrefix(chunk.Type, "response.code_interpreter_call_code"), strings.HasPrefix(chunk.Type, "response.audio.transcript"):
				c.addResp(&c.resp, delta)
			}
		}
	}
}

func (c *bodyCapture) whole(data []byte) {
	c.addResp(&c.resp, string(data))
}

var bodyIDPattern = regexp.MustCompile(`^b-(\d{8})-[0-9a-f]{16}$`)

func newBodyID(t time.Time) string { return "b-" + t.Local().Format("20060102") + "-" + randHex(8) }

type bodyLog struct {
	dir  string
	ch   chan bodyEntry
	done chan struct{}

	mu      sync.RWMutex // write sends under RLock; Close closes ch under Lock
	closed  bool
	dropped atomic.Int64
	queued  atomic.Int64 // bytes of the entries waiting (maxQueuedBodyBytes)
}

// size is what an entry holds in memory (its texts).
func (e *bodyEntry) size() int64 {
	return int64(len(e.Request) + len(e.RequestTx) + len(e.Response) + len(e.Reasoning) + len(e.Answer))
}

func openBodyLog(dir string) *bodyLog {
	b := &bodyLog{dir: dir, ch: make(chan bodyEntry, 256), done: make(chan struct{})}
	go b.writer()
	return b
}

func (b *bodyLog) write(e bodyEntry) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		b.dropped.Add(1)
		return
	}
	n := e.size()
	if b.queued.Add(n) > maxQueuedBodyBytes {
		b.queued.Add(-n)
		b.dropped.Add(1)
		log.Printf("request log: %d MB already waiting to be written, dropping %s", maxQueuedBodyBytes>>20, e.ID)
		return
	}
	select {
	case b.ch <- e:
	default:
		b.queued.Add(-n)
		b.dropped.Add(1)
		log.Printf("request log: queue full, dropping %s", e.ID)
	}
}

// Close writes what's queued and stops the writer.
func (b *bodyLog) Close() {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.ch)
	}
	b.mu.Unlock()
	<-b.done
}

func (b *bodyLog) writer() {
	defer close(b.done)
	for e := range b.ch {
		b.queued.Add(-e.size()) // taken off the queue (written or lost below)
		// Every failure loses the entry: count it, so storage health and
		// the Advisor show it, not only the log.
		fail := func(err error) {
			b.dropped.Add(1)
			log.Printf("request log: %v (entry %s lost)", err, e.ID)
		}
		if err := os.MkdirAll(b.dir, 0o700); err != nil {
			fail(err)
			continue
		}
		path := filepath.Join(b.dir, e.Time.Local().Format("2006-01-02")+".jsonl")
		f, repaired, err := openAppendRepaired(path)
		if err != nil {
			fail(err)
			continue
		}
		if repaired {
			// The file ended in a partial entry (a crash or a full disk
			// mid-write): it can't be read back, so it counts as lost.
			b.dropped.Add(1)
			log.Printf("request log: %s ended in a partial entry (lost); the next starts on a new line", filepath.Base(path))
		}
		line := bodyRow(e)
		if line == nil {
			f.Close()
			fail(fmt.Errorf("the entry is over %d MB as written", maxBodyRow>>20))
			continue
		}
		_, werr := f.Write(line)
		if cerr := f.Close(); werr == nil {
			werr = cerr
		}
		if werr != nil {
			fail(werr)
		}
	}
}

// prune deletes day files older than the retention and reports failures.
func (b *bodyLog) prune(days int) error {
	files, err := datedFiles(b.dir, "", "2006-01-02")
	if err != nil {
		if os.IsNotExist(err) {
			return nil // nothing logged yet
		}
		return err
	}
	cutoff := time.Now().AddDate(0, 0, -days).Format("2006-01-02")
	var errs []error
	for _, f := range files {
		if day := strings.TrimSuffix(filepath.Base(f), ".jsonl"); day < cutoff {
			if err := os.Remove(f); err != nil && !os.IsNotExist(err) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (b *bodyLog) get(ctx context.Context, id string) (*bodyEntry, error) {
	m := bodyIDPattern.FindStringSubmatch(id)
	if m == nil {
		return nil, errNoBody
	}
	day, _ := time.Parse("20060102", m[1])
	f, err := os.Open(filepath.Join(b.dir, day.Format("2006-01-02")+".jsonl"))
	if os.IsNotExist(err) {
		return nil, errNoBody
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	needle := []byte(`"id":"` + id + `"`)
	// Stops at the match, or when the caller goes away: a day of large
	// bodies is read only as far as needed.
	var found *bodyEntry
	sr := &stopReader{r: f, ctx: ctx}
	_, err = eachLine(sr, maxBodyRow, func(line []byte) {
		if found == nil && bytes.Contains(line, needle) {
			var e bodyEntry
			// The id may also be inside a logged request or answer: only
			// the entry's own counts.
			if json.Unmarshal(line, &e) == nil && e.ID == id {
				found, sr.stop = &e, true
			}
		}
	})
	if found != nil {
		return found, nil
	}
	if err != nil {
		return nil, err // a read error or cancellation isn't "not found"
	}
	return nil, errNoBody
}

var errNoBody = errors.New("no such entry (it may have expired)")

// stopReader ends a read early: EOF once stop is set, the context's error
// once it's done.
type stopReader struct {
	r    io.Reader
	ctx  context.Context
	stop bool
}

func (s *stopReader) Read(p []byte) (int, error) {
	if s.stop {
		return 0, io.EOF
	}
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	return s.r.Read(p)
}

// requestForLog returns the client's request for the log: JSON as is, or a
// text summary of a multipart form (field values and file sizes, not file contents).
func requestForLog(body []byte, form *multipartForm) (json.RawMessage, string, bool) {
	if form != nil {
		var sb strings.Builder
		for _, p := range form.parts {
			if sb.Len() >= maxBodyLog { // many fields: the same total budget as a JSON body
				return nil, sb.String()[:maxBodyLog], true
			}
			// A file as the MIME parser (and the backend) reads it, by any
			// spelling (filename*=, FILENAME=, filename = ...): only its name
			// and size are logged. Anything that isn't a text field is a file.
			if !textPart(p.header) {
				fmt.Fprintf(&sb, "%s: <file %q, %d bytes>\n", p.name, filenameOf(p.header.Get("Content-Disposition")), len(p.data))
			} else {
				fmt.Fprintf(&sb, "%s: %s\n", p.name, truncate(string(p.data), 2000))
			}
		}
		if sb.Len() > maxBodyLog {
			return nil, sb.String()[:maxBodyLog], true
		}
		return nil, sb.String(), false
	}
	if len(body) > maxBodyLog {
		return nil, string(body[:maxBodyLog]), true
	}
	return json.RawMessage(body), "", false
}

func filenameOf(cd string) string {
	_, params, err := mime.ParseMediaType(cd)
	if err != nil {
		return ""
	}
	return truncate(params["filename"], 256) // filename* decoded too
}

func (s *Server) handleBodyGet(w http.ResponseWriter, r *http.Request) {
	e, err := s.bodies.get(r.Context(), r.PathValue("id"))
	if errors.Is(err, errNoBody) {
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", err.Error())
		return
	}
	if err != nil {
		if r.Context().Err() == nil {
			log.Printf("body log: reading %s: %v", r.PathValue("id"), err)
		}
		apiError(w, http.StatusInternalServerError, "api_error", "read_failed", "The body log couldn't be read; see the router log.")
		return
	}
	writeJSON(w, http.StatusOK, e)
}

// handleBodyList lists logged entries (newest first) for the admin UI.
// maxBodyList is how many entries GET /admin/bodies returns (newest first).
const maxBodyList = 500

func (s *Server) handleBodyList(w http.ResponseWriter, r *http.Request) {
	files, err := datedFiles(s.bodies.dir, "", "2006-01-02")
	if err != nil && !os.IsNotExist(err) {
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The body log can't be listed: "+err.Error())
		return
	}
	sort.Sort(sort.Reverse(sort.StringSlice(files)))
	type item struct {
		ID    string    `json:"id"`
		Time  time.Time `json:"ts"`
		User  string    `json:"user"`
		Model string    `json:"model"`
	}
	// Newest day first, each read from its end, stopping at maxBodyList: a
	// day of large logged bodies is never loaded whole.
	// Rows that can't be read (too large, not JSON) and files that can't be
	// are counted: the answer then says it is partial rather than looking
	// complete.
	out := []item{}
	var skipped int
	var firstErr error
	for _, f := range files {
		if len(out) >= maxBodyList || r.Context().Err() != nil {
			break
		}
		n := 0
		long, err := eachLineReverse(f, maxBodyRow, func(line []byte) bool {
			if n++; n%256 == 0 && r.Context().Err() != nil {
				return false
			}
			var e item
			if !decodeBodyRow(line, &e, &e.ID) {
				skipped++
				return true
			}
			out = append(out, e)
			return len(out) < maxBodyList
		})
		skipped += long
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("%s: %w", filepath.Base(f), err)
		}
	}
	if r.Context().Err() != nil {
		return // the client left
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.After(out[j].Time) })
	res := map[string]any{"entries": out}
	if firstErr == nil && skipped > 0 {
		firstErr = fmt.Errorf("%d unreadable rows skipped", skipped)
	}
	if firstErr != nil {
		res["partial"], res["error"] = true, safeErr(firstErr)
	}
	writeJSON(w, http.StatusOK, res)
}
