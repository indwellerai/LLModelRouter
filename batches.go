package main

// The Batch API: a key uploads a JSONL file of requests
// (/v1/files) and creates a batch of them (/v1/batches); the router runs
// each request itself, through the same path as any other (s.proxy), as the
// key's own request at batch priority, so batches use the GPUs' spare time
// and wait behind interactive work. Results go to an output file and an
// error file, which the key downloads. The objects are OpenAI's, so its SDKs
// work unchanged.
//
// A batch: validating (the input is checked line by line) → in_progress
// (lines run, at most batches.max_inflight router-wide, round-robin over
// batches) → finalizing → completed; or failed (invalid input, or its key
// was revoked), expired (24 hours after creation, unsent lines reported as
// batch_expired), cancelling → cancelled. A line over the key's token quota
// pauses the batch until the quota resets. Lines run at least once: a line
// in flight when the router stops runs again after the restart.

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llmodelrouter/internal/rawjson"
)

// batchEndpoints are the endpoints a batch may run (the client names them
// with /v1): generations and embeddings. Not Responses (stored state lives
// on one backend) or multipart ones.
var batchEndpoints = map[string]bool{"/v1/chat/completions": true, "/v1/completions": true, "/v1/embeddings": true}

const batchWindow = 24 * time.Hour

var batchIDRe = regexp.MustCompile(`^batch_[0-9a-f]{24}$`)

type batchCounts struct {
	Total     int `json:"total"`
	Completed int `json:"completed"`
	Failed    int `json:"failed"`
}

type batchErr struct {
	Code    string  `json:"code"`
	Message string  `json:"message"`
	Param   *string `json:"param"`
	Line    *int    `json:"line"`
}

type batchErrs struct {
	Object string     `json:"object"`
	Data   []batchErr `json:"data"`
}

// batchRec is a batch as OpenAI describes it, plus the router's own fields
// (stripped from what clients see).
type batchRec struct {
	ID               string            `json:"id"`
	Object           string            `json:"object"`
	Endpoint         string            `json:"endpoint"`
	Errors           *batchErrs        `json:"errors"`
	InputFileID      string            `json:"input_file_id"`
	CompletionWindow string            `json:"completion_window"`
	Status           string            `json:"status"`
	OutputFileID     *string           `json:"output_file_id"`
	ErrorFileID      *string           `json:"error_file_id"`
	CreatedAt        int64             `json:"created_at"`
	InProgressAt     *int64            `json:"in_progress_at"`
	ExpiresAt        *int64            `json:"expires_at"`
	FinalizingAt     *int64            `json:"finalizing_at"`
	CompletedAt      *int64            `json:"completed_at"`
	FailedAt         *int64            `json:"failed_at"`
	ExpiredAt        *int64            `json:"expired_at"`
	CancellingAt     *int64            `json:"cancelling_at"`
	CancelledAt      *int64            `json:"cancelled_at"`
	RequestCounts    batchCounts       `json:"request_counts"`
	Metadata         map[string]string `json:"metadata"`

	KeyID       string `json:"key_id,omitempty"`
	KeyName     string `json:"key_name,omitempty"`
	PausedUntil int64  `json:"paused_until,omitempty"` // over the key's token quota until then

	// While finalizing: the status it ends with, and the ids
	// its output and error files get, chosen and saved before either is
	// published, so a restart midway finishes the publishing instead of
	// running the batch's lines again.
	FinalStatus string `json:"final_status,omitempty"`
	OutID       string `json:"out_id,omitempty"`
	ErrID       string `json:"err_id,omitempty"`
	OutDigest   string `json:"out_digest,omitempty"`
	ErrDigest   string `json:"err_digest,omitempty"`
}

func (b batchRec) public() batchRec {
	b.OutDigest, b.ErrDigest = "", ""
	b.KeyID, b.KeyName, b.PausedUntil, b.FinalStatus, b.OutID, b.ErrID = "", "", 0, "", "", ""
	return b
}

func (b *batchRec) terminal() bool {
	switch b.Status {
	case "completed", "failed", "expired", "cancelled":
		return true
	}
	return false
}

// endedAt is when a finished batch finished (0 if it hasn't).
func (b *batchRec) endedAt() int64 {
	for _, t := range []*int64{b.CompletedAt, b.FailedAt, b.ExpiredAt, b.CancelledAt} {
		if t != nil {
			return *t
		}
	}
	return 0
}

func ptr[T any](v T) *T { return &v }

// batchLine is one request of a batch's input: where it is, and its id.
type batchLine struct {
	off      int64
	n        int
	customID string
}

type retryAt struct {
	idx int
	at  time.Time
}

// batchRun is an unfinished batch's working state (guarded by the
// manager's mu).
type batchRun struct {
	rec      *batchRec
	lines    []batchLine
	pending  []int // lines not sent yet, in order
	retries  []retryAt
	tries    map[int]int // retries so far, for the backoff
	gwErrs   map[int]int // gateway errors (500/502/504): at most 3 sends
	inflight int
	stopping string // "cancel", "expire", "fail" or "storage": no more lines are sent
	failCode string
	failMsg  string
	in       *os.File
	out, er  *os.File
	outPath  string
	errPath  string
	dirty    bool
	saved    time.Time
	res      int64     // bytes of its partial files, reserved against its key's key_storage_mb
	sealed   bool      // its files are closed and its final status chosen; publishing them is left (finish)
	intent   bool      // ... and that is saved: publishing may start
	retryAt  time.Time // when publishing, which failed, is tried again
}

// take returns the next line to send: a retry that's due, else the next
// pending one.
func (r *batchRun) take(now time.Time) (int, bool) {
	for i, rt := range r.retries {
		if !rt.at.After(now) {
			r.retries = append(r.retries[:i], r.retries[i+1:]...)
			return rt.idx, true
		}
	}
	if len(r.pending) > 0 {
		idx := r.pending[0]
		r.pending = r.pending[1:]
		return idx, true
	}
	return 0, false
}

type batchManager struct {
	s    *Server
	dir  string
	mu   sync.Mutex
	recs map[string]*batchRec
	runs map[string]*batchRun

	inflight int
	rr       int
	wake     chan struct{}
	ctx      context.Context
	now      func() time.Time // a variable for tests
	// validating lets one input file be validated at a time, router-wide.
	// Each holds a line and its index in memory.
	validating chan struct{}

	ok, failed, retried, expired atomic.Int64
}

func newBatchManager(s *Server, dataDir string) *batchManager {
	m := &batchManager{s: s, dir: filepath.Join(dataDir, "batches"), recs: map[string]*batchRec{}, runs: map[string]*batchRun{},
		wake: make(chan struct{}, 1), now: time.Now, ctx: context.Background(), validating: make(chan struct{}, 1)}
	ents, _ := os.ReadDir(m.dir)
	for _, e := range ents {
		id, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !batchIDRe.MatchString(id) {
			continue
		}
		data, err := os.ReadFile(filepath.Join(m.dir, e.Name()))
		var b batchRec
		if err != nil || json.Unmarshal(data, &b) != nil || b.ID != id {
			log.Printf("batches: %s can't be read; skipped", e.Name())
			continue
		}
		m.recs[id] = &b
	}
	return m
}

func (m *batchManager) poke() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// save writes a batch's record (the caller holds mu).
func (m *batchManager) save(b *batchRec) error {
	err := os.MkdirAll(m.dir, 0o700)
	if err == nil {
		data, _ := json.Marshal(b)
		err = atomicWriteDurable(filepath.Join(m.dir, b.ID+".json"), data, 0o600)
		if errors.Is(err, errNotDurable) {
			err = nil
		}
	}
	if err != nil {
		log.Printf("batches: saving %s: %v", b.ID, err)
	}
	return err
}

// run resumes unfinished batches and runs the scheduler until ctx ends.
func (m *batchManager) run(ctx context.Context) {
	m.mu.Lock()
	m.ctx = ctx
	var resume []*batchRec
	for _, b := range m.recs {
		switch {
		case b.Status == "finalizing":
			// Stopped while its files were being published: finish that
			// (its lines all ran; none is sent again).
			if err := m.publish(b); err != nil {
				log.Printf("batches: %s: publishing its results: %v", b.ID, err)
			}
		case !b.terminal():
			resume = append(resume, b)
		}
	}
	m.mu.Unlock()
	sort.Slice(resume, func(i, j int) bool { return resume[i].CreatedAt < resume[j].CreatedAt })
	for _, b := range resume {
		m.start(b, true)
	}
	m.janitor()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	lastJanitor := time.Now()
	for {
		select {
		case <-ctx.Done():
			m.mu.Lock()
			for _, r := range m.runs {
				m.flush(r)
			}
			m.mu.Unlock()
			return
		case <-tick.C:
		case <-m.wake:
		}
		m.tick()
		if time.Since(lastJanitor) > time.Hour {
			lastJanitor = time.Now()
			m.janitor()
		}
	}
}

// start validates a batch's input and, if it's sound, opens its run
// (resuming one that was running: lines already in its output or error
// file aren't sent again).
func (m *batchManager) start(b *batchRec, resuming bool) {
	m.mu.Lock()
	keyID, input, endpoint, ctx := b.KeyID, b.InputFileID, b.Endpoint, m.ctx
	m.mu.Unlock()
	select {
	case m.validating <- struct{}{}:
	case <-ctx.Done():
		return // shutting down: validated again at the next start
	}
	cfg := m.s.cfg.Load()
	maxLine := int64(cmp.Or(cfg.MaxBodyMB, 64)) << 20
	lines, errs, ioErr := m.validate(keyID, input, endpoint, cfg.batchLimits().MaxRequests, maxLine)
	<-m.validating
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if b.Status == "cancelling" && !resuming || b.Status == "cancelled" {
		b.Status, b.CancelledAt = "cancelled", ptr(now.Unix())
		m.save(b)
		return
	}
	if ioErr != nil || len(errs) > 0 {
		if ioErr != nil {
			errs = []batchErr{{Code: "invalid_input_file", Message: ioErr.Error()}}
		}
		b.Status, b.FailedAt, b.Errors = "failed", ptr(now.Unix()), &batchErrs{Object: "list", Data: errs}
		m.save(b)
		return
	}
	r := &batchRun{rec: b, lines: lines, tries: map[int]int{}, gwErrs: map[int]int{}}
	r.outPath = filepath.Join(m.s.files.dir, b.ID+".output.partial")
	r.errPath = filepath.Join(m.s.files.dir, b.ID+".errors.partial")
	in, err := os.Open(m.s.files.path(input))
	if err == nil {
		err = m.s.files.ensure()
	}
	if err != nil {
		if in != nil {
			in.Close()
		}
		b.Status, b.FailedAt = "failed", ptr(now.Unix())
		b.Errors = &batchErrs{Object: "list", Data: []batchErr{{Code: "invalid_input_file", Message: "the input file can't be read"}}}
		m.save(b)
		return
	}
	r.in = in
	saved := b.RequestCounts
	done := make(map[string]bool, len(lines))
	for _, l := range lines {
		done[l.customID] = false
	}
	b.RequestCounts = batchCounts{Total: len(lines)}
	var unreadable error
	for _, p := range []struct {
		path string
		n    *int
	}{{r.outPath, &b.RequestCounts.Completed}, {r.errPath, &b.RequestCounts.Failed}} {
		ids, _, err := scanResults(p.path, true, len(lines), p.path == r.errPath) // a torn last line (a crash mid-write) is cut off
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			unreadable = cmp.Or(unreadable, err)
		}
		for _, id := range ids {
			if seen, known := done[id]; !known || seen {
				unreadable = cmp.Or(unreadable, errors.New("unknown or duplicate result id"))
				break
			}
			done[id] = true
			*p.n++
		}
	}
	// Files may be ahead of the last checkpoint, but losing a counted
	// result must never put an already executed request back in the queue.
	if resuming && (saved.Total != 0 && saved.Total != len(lines) ||
		saved.Completed > b.RequestCounts.Completed || saved.Failed > b.RequestCounts.Failed) {
		unreadable = cmp.Or(unreadable, errors.New("stored results behind checkpoint"))
	}
	if unreadable == nil {
		for i, l := range lines {
			if !done[l.customID] {
				r.pending = append(r.pending, i)
			}
		}
	}
	for _, p := range []string{r.outPath, r.errPath} {
		if st, err := os.Stat(p); err == nil {
			r.res += st.Size()
		}
	}
	m.s.files.reserve(b.KeyID, r.res, -1)
	if r.out, _, err = openAppendDurable(r.outPath); err == nil {
		r.er, _, err = openAppendDurable(r.errPath)
	}
	if err != nil {
		r.in.Close()
		if r.out != nil {
			r.out.Close()
		}
		m.s.files.release(b.KeyID, r.res)
		b.Status, b.FailedAt = "failed", ptr(now.Unix())
		b.Errors = &batchErrs{Object: "list", Data: []batchErr{{Code: "storage_error", Message: err.Error()}}}
		m.save(b)
		return
	}
	switch {
	case unreadable != nil:
		// Results it stored can't be read back: which of its
		// requests ran is unknown, so none is sent; it ends failed with its
		// files as they are, for the operator to reconcile.
		log.Printf("batches: %s: its stored results can't be read: %v; the batch stops", b.ID, unreadable)
		r.stopping, r.failCode = "storage", "storage_error"
		r.failMsg = "The router couldn't read this batch's stored results after a restart, so it sent no more of its requests. Its output and error files are as they were stored; requests in neither may or may not have run."
		if b.Status != "cancelling" {
			b.Status = "in_progress"
		}
	case b.Status == "cancelling":
		r.stopping = "cancel"
	default:
		b.Status = "in_progress"
		if b.InProgressAt == nil {
			b.InProgressAt = ptr(now.Unix())
		}
	}
	m.runs[b.ID] = r
	m.save(b)
	m.poke()
}

// scanResults checks a partial output (or error) file and returns its
// custom_ids and a sha256 of the lines checked (it replaces
// readDone). Each line must be a result of its kind: a 2xx response in the
// output file, an error with a code in the error file, and no more than
// limit of them. Only a run being resumed (repair) may cut off a torn last
// line; once sealed, even a torn tail is evidence to keep. A missing file is
// os.ErrNotExist. Cost: seal reads each file in full, and publish hashes it
// again after the move, both with the batch lock held.
func scanResults(path string, repair bool, limit int, errorFile bool) ([]string, string, error) {
	flags := os.O_RDONLY
	if repair {
		flags = os.O_RDWR
	}
	f, err := os.OpenFile(path, flags, 0)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	h := sha256.New()
	var ids []string
	rd := bufio.NewReader(f)
	var good int64
	for {
		// A response is at most 256 MiB, plus JSON escaping and envelope.
		line, size, large, err := readLineMax(rd, (6*256+1)<<20)
		if errors.Is(err, io.EOF) {
			if size == 0 {
				break
			}
			if !repair || large {
				return nil, "", errors.New("incomplete batch result")
			}
			if err := f.Truncate(good); err != nil {
				return nil, "", err
			}
			if err := f.Sync(); err != nil {
				return nil, "", err
			}
			break
		}
		if err != nil {
			return nil, "", fmt.Errorf("reading %s: %w", filepath.Base(path), err)
		}
		var v struct {
			CustomID string `json:"custom_id"`
			Response *struct {
				Status int `json:"status_code"`
			} `json:"response"`
			Error *batchOutErr `json:"error"`
		}
		if large || len(ids) >= limit || json.Unmarshal(line, &v) != nil || v.CustomID == "" || len(v.CustomID) > 512 ||
			errorFile && (v.Error == nil || v.Error.Code == "") ||
			!errorFile && (v.Error != nil || v.Response == nil || v.Response.Status < 200 || v.Response.Status >= 300) {
			return nil, "", fmt.Errorf("%s: invalid result at byte %d", filepath.Base(path), good)
		}
		ids = append(ids, v.CustomID)
		h.Write(line)
		good += size
	}
	return ids, fmt.Sprintf("%x", h.Sum(nil)), nil
}

// One shared set catches duplicates across the output and error files.
// Only the ids expected for this batch may appear.
func remainingIDs(lines []batchLine) map[string]bool {
	left := make(map[string]bool, len(lines))
	for _, l := range lines {
		left[l.customID] = true
	}
	return left
}

func checkIDs(left map[string]bool, ids []string) bool {
	for _, id := range ids {
		if !left[id] {
			return false
		}
		delete(left, id)
	}
	return true
}

func matchesDigest(path, digest string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	h := sha256.New()
	_, err = io.Copy(h, f)
	return err == nil && fmt.Sprintf("%x", h.Sum(nil)) == digest
}

// validate reads a batch's input: each line JSON with a unique custom_id,
// method POST, url the batch's endpoint, and a body with a model and
// without stream. It returns the lines, or what's wrong (the first 100).
func (m *batchManager) validate(keyID, fileID, endpoint string, maxRequests int, maxLine int64) ([]batchLine, []batchErr, error) {
	if _, err := m.s.files.owned(fileID, keyID); err != nil {
		return nil, nil, fmt.Errorf("input file %s doesn't exist (any more)", fileID)
	}
	f, err := os.Open(m.s.files.path(fileID))
	if err != nil {
		return nil, nil, fmt.Errorf("input file %s can't be read", fileID)
	}
	defer f.Close()
	var lines []batchLine
	var errs []batchErr
	seen := map[string]bool{}
	bad := func(n int, code, msg string) {
		if len(errs) < 100 {
			errs = append(errs, batchErr{Code: code, Message: msg, Line: ptr(n)})
		}
	}
	rd := bufio.NewReaderSize(f, 1<<20)
	var off int64
	for n := 1; ; n++ {
		raw, size, tooBig, err := readLineMax(rd, maxLine)
		if err != nil && !errors.Is(err, io.EOF) {
			// Not the end of the file: the rest of its requests can't be
			// known, so none runs (before, the lines read so
			// far were taken for all of it).
			return nil, nil, fmt.Errorf("input file %s can't be read: %v", fileID, err)
		}
		if size == 0 && err != nil {
			break
		}
		start := off
		off += size
		line := bytes.TrimSpace(raw)
		if len(line) == 0 && !tooBig {
			continue
		}
		if len(lines) >= maxRequests {
			bad(n, "too_many_requests", fmt.Sprintf("A batch can have at most %d requests (batches.max_requests).", maxRequests))
			break
		}
		// The body stays raw JSON: checked, not decoded into a tree (a large prompt took about 3 times its size).
		var v struct {
			CustomID *string         `json:"custom_id"`
			Method   string          `json:"method"`
			URL      string          `json:"url"`
			Body     json.RawMessage `json:"body"`
		}
		switch {
		case tooBig:
			bad(n, "line_too_large", fmt.Sprintf("This request is larger than %d MB (max_body_mb), more than the router accepts.", maxLine>>20))
		case json.Unmarshal(line, &v) != nil:
			bad(n, "invalid_json_line", "This line isn't a JSON object.")
		case v.CustomID == nil || *v.CustomID == "" || len(*v.CustomID) > 512:
			bad(n, "missing_custom_id", "Each request needs a custom_id (a string of at most 512 characters).")
		case seen[*v.CustomID]:
			bad(n, "duplicate_custom_id", fmt.Sprintf("custom_id %q is used by an earlier line.", *v.CustomID))
		case v.Method != "POST":
			bad(n, "invalid_method", "method must be \"POST\".")
		case v.URL != endpoint:
			bad(n, "mismatched_endpoint", fmt.Sprintf("url is %q; this batch's endpoint is %q.", v.URL, endpoint))
		case !rawjson.IsKind(v.Body, '{'):
			bad(n, "missing_body", "body must be a JSON object.")
		case func() bool { s, ok := rawjson.String(v.Body, "model"); return !ok || s == "" }():
			bad(n, "missing_model", "body.model must name a model.")
		case string(bytes.TrimSpace(rawjson.Obj(v.Body, "stream"))) == "true":
			bad(n, "stream_not_supported", "A batch request can't stream (body.stream).")
		default:
			seen[*v.CustomID] = true
			lines = append(lines, batchLine{off: start, n: int(size), customID: *v.CustomID})
		}
		if err != nil {
			break
		}
	}
	if len(lines) == 0 && len(errs) == 0 {
		errs = append(errs, batchErr{Code: "empty_file", Message: "The input file has no requests."})
	}
	return lines, errs, nil
}

// readLineMax reads one line (with its newline) holding at most max bytes
// of it: size is the line's full length; past max, tooBig, and the rest is
// read and dropped, never held.
func readLineMax(rd *bufio.Reader, max int64) (line []byte, size int64, tooBig bool, err error) {
	for {
		chunk, e := rd.ReadSlice('\n')
		size += int64(len(chunk))
		if !tooBig {
			if int64(len(line)+len(chunk)) > max {
				tooBig, line = true, nil
			} else {
				line = append(line, chunk...)
			}
		}
		if e != bufio.ErrBufferFull {
			return line, size, tooBig, e
		}
	}
}

// tick moves batches on: ends the ones that are done, expired, cancelled or
// failed, then sends lines while there's room, round-robin.
func (m *batchManager) tick() {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	runs := make([]*batchRun, 0, len(m.runs))
	for _, r := range m.runs {
		runs = append(runs, r)
	}
	sort.Slice(runs, func(i, j int) bool {
		return runs[i].rec.CreatedAt < runs[j].rec.CreatedAt || runs[i].rec.CreatedAt == runs[j].rec.CreatedAt && runs[i].rec.ID < runs[j].rec.ID
	})
	lim := m.s.cfg.Load().batchLimits()
	var full, low bool // the key's files at key_storage_mb; the disk nearly full
	if len(runs) > 0 {
		low = diskLow(m.s.files.dir, 0)
	}
	var live []*batchRun
	for _, r := range runs {
		b := r.rec
		if r.sealed {
			if !now.Before(r.retryAt) {
				m.finish(r)
			}
			continue
		}
		if r.stopping == "" && b.ExpiresAt != nil && now.Unix() >= *b.ExpiresAt {
			r.stopping = "expire"
		}
		// Results take room: a batch stops when its key's files reach
		// key_storage_mb, or the disk is nearly full (the answers of the
		// lines in flight are still kept).
		if full = r.stopping == "" && m.s.files.over(b.KeyID, int64(lim.KeyStorageMB)<<20); full || r.stopping == "" && low {
			r.stopping, r.failCode, r.failMsg = "fail", "insufficient_storage", "The router's disk is nearly full; the batch stopped."
			if full {
				r.failCode, r.failMsg = "storage_limit", fmt.Sprintf("This key's files reached %d MB (batches.key_storage_mb); the batch stopped. Delete some files and send the rest again.", lim.KeyStorageMB)
			}
			log.Printf("batches: %s: %s", b.ID, r.failMsg)
		}
		if b.PausedUntil != 0 && now.Unix() >= b.PausedUntil {
			b.PausedUntil, r.dirty = 0, true
		}
		switch {
		case r.stopping != "" && r.inflight == 0:
			m.finish(r)
			continue
		case r.stopping == "" && len(r.pending) == 0 && len(r.retries) == 0 && r.inflight == 0:
			m.finish(r)
			continue
		}
		if r.dirty && now.Sub(r.saved) >= 5*time.Second {
			m.flush(r)
		}
		live = append(live, r)
	}
	max := lim.MaxInflight
	for m.inflight < max && len(live) > 0 {
		sent := false
		for i := range live {
			r := live[(m.rr+i)%len(live)]
			if r.stopping != "" || r.rec.PausedUntil > now.Unix() {
				continue
			}
			idx, ok := r.take(now)
			if !ok {
				continue
			}
			sent = true
			m.send(r, idx)
			if m.inflight >= max {
				break
			}
		}
		m.rr++
		if !sent {
			break
		}
	}
}

// flush syncs a run's files and saves its record (mu held).
func (m *batchManager) flush(r *batchRun) {
	if r.out != nil && !r.sealed {
		for _, f := range []*os.File{r.out, r.er} {
			if err := f.Sync(); err != nil {
				m.storageFailed(r, err)
			}
		}
	}
	m.save(r.rec)
	r.dirty, r.saved = false, m.now()
}

// finish ends a run (mu held): seal, then publish. Publishing that fails is
// tried again (tick) and, after a restart, by run.
func (m *batchManager) finish(r *batchRun) {
	b := r.rec
	if !r.sealed {
		m.seal(r)
	}
	if !r.intent {
		// Nothing is published until the record saying which ids the
		// files get is saved.
		if m.save(b) != nil {
			r.retryAt = m.now().Add(30 * time.Second)
			return
		}
		r.intent = true
	}
	if err := m.publish(b); err != nil {
		log.Printf("batches: %s: publishing its results: %v (tried again in 30s)", b.ID, err)
		r.retryAt = m.now().Add(30 * time.Second)
		return
	}
	m.s.files.release(b.KeyID, r.res)
	delete(m.runs, b.ID)
}

// seal ends a run's work (mu held): unsent lines go to the error file when
// it expired or failed, both files are synced and closed, and the batch is
// "finalizing" with its final status and its files' ids chosen, saved
// before either file is published (publish).
func (m *batchManager) seal(r *batchRun) {
	b, now := r.rec, m.now()
	rest := append([]int(nil), r.pending...)
	for _, rt := range r.retries {
		rest = append(rest, rt.idx)
	}
	switch r.stopping {
	case "expire", "fail":
		code, msg := r.failCode, r.failMsg
		if r.stopping == "expire" {
			code, msg = "batch_expired", "This request could not be executed before the completion window expired."
		}
		for _, idx := range rest {
			if m.writeErr(r, idx, nil, code, msg) != nil {
				break // storage failed: the batch fails as storage_error
			}
			if r.stopping == "expire" {
				m.expired.Add(1)
			}
		}
	}
	r.pending, r.retries = nil, nil
	r.in.Close()
	type part struct {
		f          *os.File
		path       string
		id, digest *string
		want       int
	}
	parts := []part{{r.out, r.outPath, &b.OutID, &b.OutDigest, b.RequestCounts.Completed},
		{r.er, r.errPath, &b.ErrID, &b.ErrDigest, b.RequestCounts.Failed}}
	for _, p := range parts {
		if err := p.f.Sync(); err != nil {
			m.storageFailed(r, err)
		}
		if err := p.f.Close(); err != nil {
			m.storageFailed(r, err)
		}
	}
	// Each file must hold the results counted: one removed
	// or emptied before now (by hand, a cleanup) would otherwise be taken
	// for "none", and the batch completed without them.
	left := remainingIDs(r.lines)
	lost := false
	for _, p := range parts {
		ids, digest, err := scanResults(p.path, false, b.RequestCounts.Total, p.path == r.errPath)
		switch {
		case err != nil && !errors.Is(err, os.ErrNotExist):
			log.Printf("batches: %s: checking its results: %v", b.ID, err)
			lost = true
		case len(ids) == 0:
			lost = lost || p.want > 0
			os.Remove(p.path)
			continue
		default:
			if len(ids) != p.want || !checkIDs(left, ids) {
				lost = true
			}
		}
		*p.digest = digest
		*p.id = "file-" + randHex(12)
	}
	switch r.stopping {
	case "expire":
		b.FinalStatus = "expired"
	case "fail", "storage":
		b.FinalStatus = "failed"
		b.Errors = &batchErrs{Object: "list", Data: []batchErr{{Code: r.failCode, Message: r.failMsg}}}
	case "cancel":
		b.FinalStatus = "cancelled"
	default:
		b.FinalStatus = "completed"
	}
	if lost || b.FinalStatus == "completed" && len(left) != 0 {
		addResultsLost(b)
		b.FinalStatus = "failed"
	}
	b.Status, b.FinalizingAt = "finalizing", ptr(now.Unix())
	r.sealed = true
	r.intent = m.save(b) == nil
}

// publish makes a finalizing batch's partial files its key's files, under
// the ids chosen for them, then gives it its final status (mu held). Any
// step done already (before a restart) is skipped, so it can run again.
func (m *batchManager) publish(b *batchRec) error {
	nb, now := *b, m.now()
	exp := now.Add(retention(m.s.cfg.Load())).Unix()
	lost := false
	// Pre-upgrade intents have no digests. Reconcile their files against
	// the original input once. Never enqueue work during publication.
	var legacy map[string]bool
	if b.FinalStatus != "failed" && (b.OutID != "" && b.OutDigest == "" || b.ErrID != "" && b.ErrDigest == "") {
		cfg := m.s.cfg.Load()
		lines, errs, err := m.validate(b.KeyID, b.InputFileID, b.Endpoint, cfg.batchLimits().MaxRequests, int64(cmp.Or(cfg.MaxBodyMB, 64))<<20)
		lost = err != nil || len(errs) != 0 || len(lines) != b.RequestCounts.Total
		legacy = remainingIDs(lines)
	}
	for _, p := range []struct {
		id, partial, name, digest string
		want                      int
		target                    **string
	}{
		{b.OutID, filepath.Join(m.s.files.dir, b.ID+".output.partial"), b.ID + "_output.jsonl", b.OutDigest, b.RequestCounts.Completed, &nb.OutputFileID},
		{b.ErrID, filepath.Join(m.s.files.dir, b.ID+".errors.partial"), b.ID + "_error.jsonl", b.ErrDigest, b.RequestCounts.Failed, &nb.ErrorFileID},
	} {
		if p.id == "" {
			lost = lost || p.want != 0
			continue
		}
		_, err := m.s.files.place(p.id, p.partial, fileObj{CreatedAt: now.Unix(), ExpiresAt: exp, Filename: p.name,
			Purpose: "batch_output", KeyID: b.KeyID, BatchID: b.ID})
		switch {
		case errors.Is(err, errFileNotFound):
			// Neither its partial nor its published file exists (removed by
			// hand): reported, never waited for.
			log.Printf("batches: %s: its result file %s is gone", b.ID, p.id)
			lost = true
			continue
		case err != nil:
			return err
		}
		*p.target = ptr(p.id)
		path := m.s.files.path(p.id)
		if legacy != nil {
			ids, _, err := scanResults(path, false, p.want, p.id == b.ErrID)
			if err != nil || len(ids) != p.want || !checkIDs(legacy, ids) {
				lost = true
			}
		} else if p.digest != "" && !matchesDigest(path, p.digest) {
			lost = true
		}
	}
	nb.Status = cmpOrStr(b.FinalStatus, "completed")
	if lost || nb.Status == "completed" && b.RequestCounts.Completed+b.RequestCounts.Failed != b.RequestCounts.Total {
		addResultsLost(&nb)
		// Never completed without its results: the requests
		// counted did run, but what they answered can't be downloaded.
		nb.Status = "failed"
	}
	switch nb.Status {
	case "completed":
		nb.CompletedAt = ptr(now.Unix())
	case "failed":
		nb.FailedAt = ptr(now.Unix())
	case "expired":
		nb.ExpiredAt = ptr(now.Unix())
	case "cancelled":
		nb.CancelledAt = ptr(now.Unix())
	}
	nb.OutDigest, nb.ErrDigest = "", ""
	nb.FinalStatus, nb.OutID, nb.ErrID = "", "", ""
	if err := m.save(&nb); err != nil {
		return err
	}
	*b = nb
	return nil
}

// addResultsLost notes on b that results it counted were lost (once).
func addResultsLost(b *batchRec) {
	errs := &batchErrs{Object: "list"}
	if b.Errors != nil {
		for _, e := range b.Errors.Data {
			if e.Code == "results_lost" {
				return
			}
		}
		errs.Data = append(errs.Data, b.Errors.Data...)
	}
	b.Errors = &batchErrs{Object: "list", Data: append(errs.Data, batchErr{Code: "results_lost", Message: "Results of this batch were lost or failed verification before they were published (a result file removed, emptied, changed or unreadable, or a backup restored without data/files); its requests aren't run again."})}
}

// storageFailed stops a run whose results can't be written (mu held): no
// more lines are sent, and it ends failed (storage_error) with the results
// it stored.
func (m *batchManager) storageFailed(r *batchRun, err error) {
	if r.stopping == "storage" {
		return
	}
	log.Printf("batches: %s: storing its results: %v; the batch stops", r.rec.ID, err)
	r.stopping, r.failCode = "storage", "storage_error"
	r.failMsg = "The router couldn't store this batch's results, so it stopped. The results it stored are in its output and error files; the requests not in either weren't run, or their results were lost."
}

// lineResult is how one line ended.
type lineResult struct {
	kind      string // ok, error, retry, retry_limited, pause, key_gone, interrupted
	status    int
	reqID     string
	body      []byte
	code, msg string
	wait      time.Duration
}

// send starts a line (mu held).
func (m *batchManager) send(r *batchRun, idx int) {
	m.inflight++
	r.inflight++
	b := r.rec
	keyID, batchID, line := b.KeyID, b.ID, r.lines[idx]
	in := r.in
	ok := m.s.bgWork.goBG(func() {
		res := m.execute(in, line, keyID, batchID)
		m.mu.Lock()
		m.lineDone(r, idx, res)
		m.mu.Unlock()
		m.poke()
	})
	if !ok {
		m.inflight--
		r.inflight--
		r.pending = append([]int{idx}, r.pending...)
	}
}

type batchLineInfo struct{ batch, custom string }

type batchCtxKey struct{}

func batchLineOf(ctx context.Context) *batchLineInfo {
	bi, _ := ctx.Value(batchCtxKey{}).(*batchLineInfo)
	return bi
}

// captureWriter is a batch line's client: the answer kept, up to a limit.
type captureWriter struct {
	h      http.Header
	status int
	buf    bytes.Buffer
	limit  int
	over   bool
}

func (c *captureWriter) Header() http.Header { return c.h }
func (c *captureWriter) WriteHeader(code int) {
	if c.status == 0 {
		c.status = code
	}
}
func (c *captureWriter) Write(p []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	if c.buf.Len()+len(p) > c.limit {
		c.over = true
		return len(p), nil
	}
	return c.buf.Write(p)
}
func (c *captureWriter) Flush() {}

// execute runs one line as its key's request (outside mu).
func (m *batchManager) execute(in *os.File, line batchLine, keyID, batchID string) lineResult {
	s := m.s
	key := s.keys.ByID(keyID)
	switch {
	case key == nil:
		return lineResult{kind: "key_gone", code: "key_revoked", msg: "The batch's API key was revoked."}
	case key.expired(time.Now()):
		return lineResult{kind: "key_gone", code: "key_expired", msg: "The batch's API key expired."}
	case !key.Batches:
		return lineResult{kind: "key_gone", code: "batches_not_enabled", msg: "The batch's API key can no longer use the Batch API."}
	}
	key.Priority = "batch" // behind interactive work, whatever the key's own priority
	raw := make([]byte, line.n)
	if _, err := in.ReadAt(raw, line.off); err != nil && err != io.EOF {
		return lineResult{kind: "error", code: "input_unreadable", msg: "The request couldn't be read from the input file."}
	}
	var v struct {
		URL  string          `json:"url"`
		Body json.RawMessage `json:"body"`
	}
	if json.Unmarshal(bytes.TrimSpace(raw), &v) != nil {
		return lineResult{kind: "error", code: "input_unreadable", msg: "The request's line isn't JSON any more."}
	}
	cfg := s.cfg.Load()
	timeout := time.Duration(cfg.MaxRequestSecs) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	m.mu.Lock()
	base := m.ctx
	m.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithValue(base, batchCtxKey{}, &batchLineInfo{batch: batchID, custom: line.customID}), timeout)
	defer cancel()
	ctx, outcome := withOutcome(ctx)
	reqID := "batch_req_" + randHex(12)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, v.URL, bytes.NewReader(v.Body))
	if err != nil {
		return lineResult{kind: "error", code: "invalid_request", msg: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", reqID)
	req.RemoteAddr = "127.0.0.1:0"
	rt, unpin := s.useRouter()
	cw := &captureWriter{h: http.Header{}, limit: cfg.batchLimits().MaxResponseMB << 20}
	s.proxy(cw, req, key, rt, false)
	unpin()
	if base.Err() != nil {
		return lineResult{kind: "interrupted"}
	}
	res := lineResult{status: cw.status, reqID: reqID, body: cw.buf.Bytes()}
	errObj := rawjson.Obj(res.body, "error")
	res.code, _ = rawjson.String(errObj, "code")
	res.msg, _ = rawjson.String(errObj, "message")
	switch st := cw.status; {
	case st >= 200 && st < 300 && cw.over:
		res.kind, res.code, res.msg = "error", "response_too_large", fmt.Sprintf("The answer was larger than %d MB (batches.max_response_mb).", cfg.batchLimits().MaxResponseMB)
	case st >= 200 && st < 300:
		res.kind = "ok"
	case st == http.StatusTooManyRequests && res.code == "quota_exceeded" && !outcome.backend429:
		// The key's own quota (a backend's 429 with that code is below).
		res.kind = "pause"
		res.wait = time.Minute
		if n, err := strconv.Atoi(cw.h.Get("Retry-After")); err == nil && n > 0 {
			res.wait = time.Duration(n) * time.Second
		}
	case st == http.StatusUnauthorized:
		res.kind = "key_gone"
		if res.code == "" {
			res.code = "key_revoked"
		}
	case (st == 0 || st >= 300) && outcome.maybeRan && !outcome.replay:
		// The backend may have carried it out before it failed (any 5xx on
		// a priced model, a gateway error on a local one), and doing it
		// again isn't safe (a stored chat completion): the proxy didn't
		// fail it over, and the batch doesn't send it again either.
		// Checked before the 503/429 retry.
		res.kind = "error"
		res.msg = cmpOrStr(res.msg, fmt.Sprintf("The request answered HTTP %d.", st)) + " It wasn't tried again: it may have been carried out already."
	case st == http.StatusTooManyRequests && outcome.backend429 && !outcome.replay:
		// A backend's (a provider's gateway's) 429 isn't proof the work
		// wasn't done, and doing it again isn't safe: like the proxy, which
		// fails a 429 over only when it is (retryable), the batch doesn't
		// send it again (before, every 429 was retried).
		res.kind = "error"
		res.msg = cmpOrStr(res.msg, "The request answered HTTP 429.") + " It wasn't tried again: a backend's 429 may come after the work, and this request isn't safe to send twice."
	case st == 0 || st == http.StatusServiceUnavailable || st == http.StatusTooManyRequests:
		// Refused before any work (a local engine's 503, the router with no
		// backend free, a rate limit): waits and retries, not counted
		// toward the 3 sends.
		res.kind = "retry"
	case st == http.StatusBadGateway || st == http.StatusGatewayTimeout || st == http.StatusInternalServerError:
		res.kind = "retry_limited"
	default:
		res.kind = "error"
	}
	return res
}

// lineDone records how a line ended (mu held).
func (m *batchManager) lineDone(r *batchRun, idx int, res lineResult) {
	m.inflight--
	r.inflight--
	r.dirty = true
	b, now := r.rec, m.now()
	switch res.kind {
	case "ok":
		if m.writeOut(r, idx, res) == nil {
			m.ok.Add(1)
		}
	case "pause":
		// Over the key's token quota: the batch waits for the reset.
		b.PausedUntil = now.Add(res.wait).Unix()
		r.pending = append([]int{idx}, r.pending...)
		m.flush(r)
	case "retry", "retry_limited":
		// Only gateway errors count toward the 3 sends: a 503 or 429 refused
		// the work before it started (from a local engine, or the router
		// with no backend free); one that may have come after the work is
		// an error above.
		r.tries[idx]++
		if res.kind == "retry_limited" {
			r.gwErrs[idx]++
		}
		if r.gwErrs[idx] >= 3 {
			if m.writeErr(r, idx, &res, cmpOrStr(res.code, "server_error"), cmpOrStr(res.msg, "The request failed on every try.")) == nil {
				m.failed.Add(1)
			}
			return
		}
		wait := min(5*time.Second<<min(r.tries[idx]-1, 5), 2*time.Minute)
		r.retries = append(r.retries, retryAt{idx: idx, at: now.Add(wait)})
		m.retried.Add(1)
	case "key_gone":
		if r.stopping == "" {
			r.stopping, r.failCode, r.failMsg = "fail", res.code, cmpOrStr(res.msg, "The batch's API key can't be used any more.")
		}
		r.pending = append([]int{idx}, r.pending...)
	case "interrupted":
		r.pending = append([]int{idx}, r.pending...)
	default:
		if m.writeErr(r, idx, &res, cmpOrStr(res.code, "request_failed"), cmpOrStr(res.msg, fmt.Sprintf("The request answered HTTP %d.", res.status))) == nil {
			m.failed.Add(1)
		}
	}
}

type batchOutResp struct {
	StatusCode int             `json:"status_code"`
	RequestID  string          `json:"request_id"`
	Body       json.RawMessage `json:"body"`
}

type batchOutErr struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type batchOutLine struct {
	ID       string        `json:"id"`
	CustomID string        `json:"custom_id"`
	Response *batchOutResp `json:"response"`
	Error    *batchOutErr  `json:"error"`
}

func bodyJSON(b []byte) json.RawMessage {
	if json.Valid(b) && len(bytes.TrimSpace(b)) > 0 {
		return json.RawMessage(bytes.TrimSpace(b))
	}
	q, _ := json.Marshal(string(b))
	return q
}

// writeOut appends a line's answer to the output file; it counts as
// completed only once written (mu held). A write that fails stops the batch
// (storageFailed).
func (m *batchManager) writeOut(r *batchRun, idx int, res lineResult) error {
	line, _ := json.Marshal(batchOutLine{ID: res.reqID, CustomID: r.lines[idx].customID,
		Response: &batchOutResp{StatusCode: res.status, RequestID: res.reqID, Body: bodyJSON(res.body)}})
	if err := m.append(r, r.out, line); err != nil {
		return err
	}
	r.rec.RequestCounts.Completed++
	return nil
}

// append writes one line to a run's partial file, reserving its bytes
// against the key's files (mu held).
func (m *batchManager) append(r *batchRun, f *os.File, line []byte) error {
	if r.stopping == "storage" {
		return errors.New("the batch's storage failed")
	}
	n, err := f.Write(append(line, '\n'))
	r.res += int64(n)
	m.s.files.reserve(r.rec.KeyID, int64(n), -1)
	if err != nil {
		m.storageFailed(r, err)
	}
	return err
}

func (m *batchManager) writeErr(r *batchRun, idx int, res *lineResult, code, msg string) error {
	out := batchOutLine{ID: "batch_req_" + randHex(12), CustomID: r.lines[idx].customID, Error: &batchOutErr{Code: code, Message: msg}}
	if res != nil && res.status != 0 {
		out.ID = cmpOrStr(res.reqID, out.ID)
		out.Response = &batchOutResp{StatusCode: res.status, RequestID: res.reqID, Body: bodyJSON(res.body)}
	}
	line, _ := json.Marshal(out)
	if err := m.append(r, r.er, line); err != nil {
		return err
	}
	r.rec.RequestCounts.Failed++
	return nil
}

// janitor deletes finished batches (and their result files) and files past
// batches.retention_days.
func (m *batchManager) janitor() {
	now := m.now()
	ret := retention(m.s.cfg.Load())
	m.mu.Lock()
	for _, b := range m.recs {
		// One whose publishing failed at startup (with no run to retry it).
		if b.Status == "finalizing" && m.runs[b.ID] == nil {
			if err := m.publish(b); err != nil {
				log.Printf("batches: %s: publishing its results: %v (tried again in an hour)", b.ID, err)
			}
		}
	}
	var gone []*batchRec
	for id, b := range m.recs {
		if t := b.endedAt(); b.terminal() && t > 0 && time.Unix(t, 0).Add(ret).Before(now) {
			gone = append(gone, b)
			delete(m.recs, id)
			os.Remove(filepath.Join(m.dir, id+".json"))
		}
	}
	for _, b := range gone {
		for _, f := range []*string{b.OutputFileID, b.ErrorFileID} {
			if f != nil {
				m.s.files.remove(*f)
			}
		}
	}
	// Results of a batch whose record is gone (one that failed while
	// recovering, then passed retention): nothing will publish them.
	if ents, err := os.ReadDir(m.s.files.dir); err == nil {
		for _, e := range ents {
			name := e.Name()
			id, ok := strings.CutSuffix(name, ".output.partial")
			if !ok {
				id, ok = strings.CutSuffix(name, ".errors.partial")
			}
			if ok && m.recs[id] == nil {
				if os.Remove(filepath.Join(m.s.files.dir, name)) == nil {
					log.Printf("batches: removed %s (its batch is gone)", name)
				}
			}
		}
	}
	// Under mu: a batch created meanwhile can't claim a file being deleted.
	m.s.files.janitor(now, ret, func(id string) bool { return m.usingFileLocked(id) != "" })
	m.mu.Unlock()
}

// usingFileLocked is the unfinished batch that needs file id, or "" (mu
// held): its input, or the results a finalizing batch is publishing.
func (m *batchManager) usingFileLocked(id string) string {
	for _, b := range m.recs {
		if !b.terminal() && (b.InputFileID == id || b.OutID == id || b.ErrID == id) {
			return b.ID
		}
	}
	return ""
}

// removeFile deletes file id unless an unfinished batch needs it (then it
// returns that batch). One step under mu, so a batch created at the same
// time either claims the file first (and it stays) or finds it gone.
func (m *batchManager) removeFile(id string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b := m.usingFileLocked(id); b != "" {
		return b, nil
	}
	return "", m.s.files.remove(id)
}

func (m *batchManager) active(keyID string) int {
	n := 0
	for _, b := range m.recs {
		if b.KeyID == keyID && !b.terminal() {
			n++
		}
	}
	return n
}

// cancel asks a batch to stop: no more lines are sent, those in flight
// finish, then it's cancelled with what it has. A finished batch is as it was.
// The error is a cancellation that couldn't be saved (before,
// it was reported done, and a restart ran the batch again): it applies until
// the router restarts, the scheduler keeps trying to save it, and cancelling
// again tries at once.
func (m *batchManager) cancel(id string) (batchRec, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.recs[id]
	if b == nil {
		return batchRec{}, false, nil
	}
	if b.terminal() || b.Status == "finalizing" {
		return *b, true, nil
	}
	r := m.runs[id]
	if b.Status != "cancelling" {
		b.Status, b.CancellingAt = "cancelling", ptr(m.now().Unix())
		if r != nil && r.stopping == "" {
			// A stop already under way (a storage failure, an expiry, a
			// revoked key) keeps its reason.
			r.stopping = "cancel"
		}
		m.poke()
	}
	if err := m.save(b); err != nil {
		if r != nil {
			r.dirty = true
		}
		return *b, true, err
	}
	return *b, true, nil
}

func (m *batchManager) get(id string) (batchRec, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.recs[id]
	if b == nil {
		return batchRec{}, false
	}
	return *b, true
}

// list returns batches (keyID "": all), newest first.
func (m *batchManager) list(keyID string) []batchRec {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []batchRec
	for _, b := range m.recs {
		if keyID == "" || b.KeyID == keyID {
			out = append(out, *b)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt > out[j].CreatedAt
		}
		return out[i].ID > out[j].ID
	})
	return out
}

// ---- API

// handleBatches serves /v1/batches for key.
func (s *Server) handleBatches(w http.ResponseWriter, r *http.Request, key *Key, cfg *Config) {
	if !batchesAllowed(w, key) {
		return
	}
	done, ok := s.keyAPI(w, r, key, cfg)
	if !ok {
		return
	}
	defer done()
	rest := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/v1/batches"), "/")
	id, sub, _ := strings.Cut(rest, "/")
	switch {
	case rest == "" && r.Method == http.MethodPost:
		s.createBatch(w, r, key, cfg)
	case rest == "" && r.Method == http.MethodGet:
		s.listBatches(w, r, key)
	case id != "" && sub == "" && r.Method == http.MethodGet:
		b, ok := s.batches.get(id)
		if !ok || b.KeyID != key.ID {
			apiError(w, http.StatusNotFound, "invalid_request_error", "batch_not_found", fmt.Sprintf("No batch with id %q.", id))
			return
		}
		writeJSON(w, http.StatusOK, b.public())
	case id != "" && sub == "cancel" && r.Method == http.MethodPost:
		if b, ok := s.batches.get(id); !ok || b.KeyID != key.ID {
			apiError(w, http.StatusNotFound, "invalid_request_error", "batch_not_found", fmt.Sprintf("No batch with id %q.", id))
			return
		}
		b, _, err := s.batches.cancel(id)
		if err != nil {
			cancelNotSaved(w)
			return
		}
		writeJSON(w, http.StatusOK, b.public())
	default:
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", fmt.Sprintf("Unknown endpoint %s %s.", r.Method, r.URL.Path))
	}
}

func (s *Server) createBatch(w http.ResponseWriter, r *http.Request, key *Key, cfg *Config) {
	var in struct {
		InputFileID      string            `json:"input_file_id"`
		Endpoint         string            `json:"endpoint"`
		CompletionWindow string            `json:"completion_window"`
		Metadata         map[string]string `json:"metadata"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	lim := cfg.batchLimits()
	switch {
	case !batchEndpoints[in.Endpoint]:
		apiError(w, http.StatusBadRequest, "invalid_request_error", "unsupported_endpoint", fmt.Sprintf("endpoint must be /v1/chat/completions, /v1/completions or /v1/embeddings, not %q.", in.Endpoint))
		return
	case in.CompletionWindow != "24h":
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_completion_window", "completion_window must be \"24h\".")
		return
	case len(in.Metadata) > 16:
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_metadata", "metadata can have at most 16 pairs.")
		return
	}
	for k, v := range in.Metadata {
		if len(k) > 64 || len(v) > 512 {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_metadata", "metadata keys are at most 64 characters, values at most 512.")
			return
		}
	}
	f, err := s.files.owned(in.InputFileID, key.ID)
	if fileErr(w, err, in.InputFileID) {
		return
	}
	if f.Purpose != "batch" {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_input_file", "The input file's purpose must be \"batch\".")
		return
	}
	m := s.batches
	m.mu.Lock()
	if _, err := s.files.owned(f.ID, key.ID); err != nil {
		// Deleted since it was looked up: under mu, a delete either came
		// before this (and the file is gone) or sees this batch.
		m.mu.Unlock()
		fileErr(w, err, in.InputFileID)
		return
	}
	if m.active(key.ID) >= lim.MaxActivePerKey {
		m.mu.Unlock()
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", "batch_limit", fmt.Sprintf("This key has %d batches that haven't finished (batches.max_active_per_key). Wait for one, or cancel one.", lim.MaxActivePerKey))
		return
	}
	now := m.now()
	b := &batchRec{ID: "batch_" + randHex(12), Object: "batch", Endpoint: in.Endpoint, InputFileID: f.ID, CompletionWindow: "24h",
		Status: "validating", CreatedAt: now.Unix(), ExpiresAt: ptr(now.Add(batchWindow).Unix()), Metadata: in.Metadata,
		KeyID: key.ID, KeyName: key.Name}
	if err := m.save(b); err != nil {
		m.mu.Unlock()
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The batch couldn't be saved, so it wasn't created.")
		return
	}
	m.recs[b.ID] = b
	out := *b
	m.mu.Unlock()
	if !s.bgWork.goBG(func() { m.start(b, false) }) {
		m.mu.Lock()
		b.Status, b.FailedAt = "failed", ptr(m.now().Unix())
		b.Errors = &batchErrs{Object: "list", Data: []batchErr{{Code: "shutting_down", Message: "The router is shutting down."}}}
		m.save(b)
		m.mu.Unlock()
	}
	writeJSON(w, http.StatusOK, out.public())
}

func (s *Server) listBatches(w http.ResponseWriter, r *http.Request, key *Key) {
	q := r.URL.Query()
	limit := 20
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = min(n, 100)
		}
	}
	after := q.Get("after")
	data := []batchRec{}
	seen, more := after == "", false
	for _, b := range s.batches.list(key.ID) {
		if !seen {
			seen = b.ID == after
			continue
		}
		if len(data) == limit {
			more = true
			break
		}
		data = append(data, b.public())
	}
	out := map[string]any{"object": "list", "data": data, "has_more": more}
	if len(data) > 0 {
		out["first_id"], out["last_id"] = data[0].ID, data[len(data)-1].ID
	}
	writeJSON(w, http.StatusOK, out)
}

// ---- admin

func (s *Server) handleAdminBatches(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"batches": s.batches.list("")})
}

func (s *Server) handleAdminBatchCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	noteAction(r, "batch.cancel", id)
	b, ok, err := s.batches.cancel(id)
	if !ok {
		apiError(w, http.StatusNotFound, "invalid_request_error", "batch_not_found", fmt.Sprintf("No batch with id %q.", id))
		return
	}
	setActionDetail(r, "key", b.KeyName)
	setActionDetail(r, "status", b.Status)
	if err != nil {
		cancelNotSaved(w)
		return
	}
	writeJSON(w, http.StatusOK, b)
}

// cancelNotSaved answers a cancellation that stopped the batch but couldn't
// be saved.
func cancelNotSaved(w http.ResponseWriter) {
	apiError(w, http.StatusInternalServerError, "api_error", "storage_error",
		"The batch stopped sending requests, but its cancellation couldn't be saved: it applies until the router restarts. Cancel it again once storage is working.")
}

func (s *Server) handleAdminFileDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	noteAction(r, "file.delete", id)
	f, err := s.files.get(id)
	if fileErr(w, err, id) {
		return
	}
	setActionDetail(r, "key_id", f.KeyID)
	b, err := s.batches.removeFile(id)
	if b != "" {
		apiError(w, http.StatusConflict, "invalid_request_error", "file_in_use", fmt.Sprintf("File %s is the input of batch %s, which hasn't finished. Cancel the batch first.", id, b))
		return
	}
	if fileErr(w, err, id) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "object": "file", "deleted": true})
}

// batchGauges are the batches by status, and the bytes of stored files:
// counted in memory, not read from disk at every scrape.
func (s *Server) batchGauges() (map[string]int, int64) {
	return s.batches.statusCounts(), s.files.totalBytes()
}

// statusCounts is how many batches there are of each status.
func (m *batchManager) statusCounts() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int{}
	for _, b := range m.recs {
		out[b.Status]++
	}
	return out
}
