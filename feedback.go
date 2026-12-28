package main

// Feedback: an app tells the router how good an answer was,
// thumbs up or down with an optional comment, by the request ID it got
// (X-Request-Id). Each rating is tied to what served the request (model,
// fallback, canary), so models and experiments can be compared on what
// people thought of their answers. A key rates only its own requests, from
// the last week or so (reqIndex). Ratings are one line each in
// data/feedback.jsonl; a later one for the same request replaces it.

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

// reqRef is what feedback needs of a finished request.
type reqRef struct {
	RID      string
	Model    string
	ServedBy string
	Variant  string
	Time     time.Time
}

// reqIndex remembers the last requests per key and ID (bounded: the oldest
// are forgotten first), so feedback can be checked and tied to them.
type reqIndex struct {
	mu   sync.Mutex
	m    map[string]reqRef
	ring []string
	next int
}

const reqIndexSize = 200000

func newReqIndex() *reqIndex {
	return &reqIndex{m: map[string]reqRef{}, ring: make([]string, reqIndexSize)}
}

func (x *reqIndex) add(r *Record) {
	if r.ID == "" || r.KeyID == "" || r.KeyID == shadowKey.ID || r.KeyID == replayKey.ID {
		return
	}
	k := r.KeyID + "\x00" + r.ID
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, ok := x.m[k]; !ok {
		if old := x.ring[x.next]; old != "" {
			delete(x.m, old)
		}
		x.ring[x.next] = k
		x.next = (x.next + 1) % len(x.ring)
	}
	x.m[k] = reqRef{RID: r.RID, Model: r.Model, ServedBy: r.ServedBy, Variant: r.Variant, Time: r.Time}
}

// feedbackWindow is how old a request can be rated (before,
// only the index's size limited it).
const feedbackWindow = 7 * 24 * time.Hour

func (x *reqIndex) get(keyID, id string) (reqRef, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	r, ok := x.m[keyID+"\x00"+id]
	if ok && !r.Time.IsZero() && time.Since(r.Time) > feedbackWindow {
		return reqRef{}, false
	}
	return r, ok
}

// feedbackEntry is one rating.
type feedbackEntry struct {
	Time      time.Time `json:"ts"`
	KeyID     string    `json:"key_id"`
	User      string    `json:"user"`
	RequestID string    `json:"request_id"`
	RID       string    `json:"rid"`
	ReqTime   time.Time `json:"request_ts"`
	Model     string    `json:"model"`
	ServedBy  string    `json:"served_by,omitempty"`
	Variant   string    `json:"variant,omitempty"`
	Rating    int       `json:"rating"` // 1 or -1
	Comment   string    `json:"comment,omitempty"`
}

// feedbackKeep is how long ratings are kept.
const feedbackKeep = 90 * 24 * time.Hour

// feedbackStore holds the last feedbackKeep of ratings in memory (the latest
// per request) and appends new ones to data/feedback.jsonl.
type feedbackStore struct {
	path string
	mu   sync.Mutex
	byID map[string]*feedbackEntry // key id + rid
	all  []*feedbackEntry
	// oldest is the time of the file's oldest line (replaced ones too):
	// once that is past feedbackKeep, prune writes the file again without
	// the expired lines.
	oldest time.Time
	// degraded: the file couldn't be opened, or read to its end. Memory
	// then lacks the unread part, so the file is never written again from
	// it (before, that rewrite deleted every rating after a
	// read error), and prune reads it again until it's all read, then
	// deletes what has expired (before, only a restart read
	// it again, and a failed open wasn't degraded at all, so expired
	// ratings stayed on disk and recent ones didn't show).
	degraded bool
	// compact: the file has lines to drop (unreadable, expired or
	// replaced) and the rewrite that drops them is owed: set when it's
	// found or a rewrite fails, cleared only when one works
	// (before, a failed rewrite after an unreadable line was never tried
	// again, so expired ratings stayed on disk until a restart).
	compact bool
}

// openFeedbackFile opens the ratings file (a var for tests).
var openFeedbackFile = func(name string) (io.ReadCloser, error) { return os.Open(name) }

// maxFeedbackLine bounds one line of feedback.jsonl: far longer than any
// rating (a comment is at most a few KB), so a longer one is damage.
const maxFeedbackLine = 64 << 10

// eachFeedbackLine calls fn with each line of r (its newline included), or
// with nil for a line longer than maxFeedbackLine, which is skipped to its
// end so the lines after it are still read (before, reading
// stopped there). The error is a read error, never io.EOF.
func eachFeedbackLine(r io.Reader, fn func(line []byte)) error {
	rd := bufio.NewReaderSize(r, maxFeedbackLine)
	for {
		line, err := rd.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			for errors.Is(err, bufio.ErrBufferFull) {
				_, err = rd.ReadSlice('\n')
			}
			fn(nil)
		} else if len(line) > 0 {
			fn(line)
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func openFeedback(dataDir string) *feedbackStore {
	fs := &feedbackStore{path: filepath.Join(dataDir, "feedback.jsonl"), byID: map[string]*feedbackEntry{}}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.loadLocked(time.Now())
	return fs
}

// loadLocked reads the file into memory, then writes it again without its
// expired and unreadable lines when there are any (mu held). Read whole, it
// replaces what memory holds: every rating in memory was read from the file
// or appended to it. When it can't be opened or read to its end, the store
// is degraded and memory is kept (at startup, what was read before the
// error), for prune to try again.
func (fs *feedbackStore) loadLocked(now time.Time) {
	f, err := openFeedbackFile(fs.path)
	if errors.Is(err, os.ErrNotExist) {
		fs.degraded = false // nothing to read: memory is all there is
		return
	}
	if err != nil {
		if !fs.degraded {
			log.Printf("feedback: opening %s: %v (not compacted, and tried again at the next prune)", fs.path, err)
		}
		fs.degraded = true
		return
	}
	defer f.Close()
	cut := now.Add(-feedbackKeep)
	read := &feedbackStore{byID: map[string]*feedbackEntry{}}
	lines, kept := 0, 0
	err = eachFeedbackLine(f, func(line []byte) {
		lines++
		var e feedbackEntry
		if line == nil || json.Unmarshal(line, &e) != nil {
			read.compact = true // unreadable: written again without it
			return
		}
		if read.oldest.IsZero() || e.Time.Before(read.oldest) {
			read.oldest = e.Time
		}
		if e.Time.Before(cut) {
			return
		}
		read.put(&e)
		kept++
	})
	if err != nil {
		// Part of the file is unread, so memory isn't all of it: it is
		// never written again from memory until the file is read whole.
		// New ratings are still appended.
		if !fs.degraded {
			log.Printf("feedback: reading %s: %v (left as it is, not compacted, and read again at the next prune)", fs.path, err)
		}
		if len(fs.all) == 0 { // at startup: what could be read
			fs.byID, fs.all = read.byID, read.all
		}
		fs.degraded = true
		return
	}
	if fs.degraded {
		log.Printf("feedback: %s read whole again (%d ratings)", fs.path, len(read.all))
	}
	fs.byID, fs.all, fs.oldest, fs.degraded = read.byID, read.all, read.oldest, false
	fs.compact = fs.compact || lines > kept && (read.compact || fs.oldest.Before(cut) || lines > 1000 && len(fs.all) < lines/2)
	if fs.compact {
		// Unreadable and expired lines are deleted now, not kept until
		// the file is mostly old; mostly replaced lines are compacted too.
		fs.rewriteLocked()
	}
}

// rewriteLocked writes the file again with only the ratings in memory (mu
// held).
func (fs *feedbackStore) rewriteLocked() {
	var b strings.Builder
	oldest := time.Now()
	for _, e := range fs.all {
		line, _ := json.Marshal(e)
		b.Write(line)
		b.WriteByte('\n')
		if e.Time.Before(oldest) {
			oldest = e.Time
		}
	}
	if err := atomicWriteDurable(fs.path, []byte(b.String()), 0o600); err != nil && !errors.Is(err, errNotDurable) {
		log.Printf("feedback: rewriting %s without expired ratings: %v (tried again at the next prune)", fs.path, err)
		fs.compact = true
		return
	}
	fs.oldest, fs.compact = oldest, false
}

// prune forgets ratings older than feedbackKeep, and deletes them from the
// file (the housekeeper, hourly).
func (fs *feedbackStore) prune(now time.Time) {
	cut := now.Add(-feedbackKeep)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.degraded {
		fs.loadLocked(now) // compacts too, once it's read whole
	}
	kept := fs.all[:0]
	for _, e := range fs.all {
		if e.Time.Before(cut) {
			delete(fs.byID, e.KeyID+"\x00"+e.RID)
			continue
		}
		kept = append(kept, e)
	}
	clear(fs.all[len(kept):])
	fs.all = kept
	if !fs.degraded && (fs.compact || !fs.oldest.IsZero() && fs.oldest.Before(cut)) {
		fs.rewriteLocked()
	}
}

// put adds e, replacing an earlier rating of the same request (mu held, or
// before the store is shared).
func (fs *feedbackStore) put(e *feedbackEntry) {
	k := e.KeyID + "\x00" + e.RID
	if old := fs.byID[k]; old != nil {
		*old = *e
		return
	}
	fs.byID[k] = e
	fs.all = append(fs.all, e)
}

func (fs *feedbackStore) add(e feedbackEntry) error {
	line, _ := json.Marshal(e)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	f, err := os.OpenFile(fs.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(line, '\n'))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if fs.oldest.IsZero() || e.Time.Before(fs.oldest) {
		fs.oldest = e.Time
	}
	fs.put(&e)
	return nil
}

// since returns the ratings given after t, newest first.
func (fs *feedbackStore) since(t time.Time) []feedbackEntry {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var out []feedbackEntry
	for _, e := range fs.all {
		if e.Time.After(t) {
			out = append(out, *e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.After(out[j].Time) })
	return out
}

const maxFeedbackComment = 2000

// handleFeedback answers POST /v1/feedback: {request_id, rating: 1 or -1,
// comment?} for one of the key's recent requests.
func (s *Server) handleFeedback(w http.ResponseWriter, r *http.Request, key *Key, cfg *Config) {
	if r.Method != http.MethodPost {
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", fmt.Sprintf("Unknown endpoint %s %s.", r.Method, r.URL.Path))
		return
	}
	done, ok := s.keyAPI(w, r, key, cfg)
	if !ok {
		return
	}
	defer done()
	var in struct {
		RequestID string `json:"request_id"`
		Rating    *int   `json:"rating"`
		Comment   string `json:"comment"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	switch {
	case in.RequestID == "":
		apiError(w, http.StatusBadRequest, "invalid_request_error", "missing_request_id", "request_id is required: the X-Request-Id of the answer being rated.")
		return
	case in.Rating == nil || (*in.Rating != 1 && *in.Rating != -1):
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_rating", "rating must be 1 (good) or -1 (bad).")
		return
	case len([]rune(in.Comment)) > maxFeedbackComment:
		apiError(w, http.StatusBadRequest, "invalid_request_error", "comment_too_long", fmt.Sprintf("comment can be at most %d characters.", maxFeedbackComment))
		return
	}
	comment := strings.Map(func(c rune) rune {
		if c == '\n' || c == '\t' || !unicode.IsControl(c) {
			return c
		}
		return -1
	}, strings.TrimSpace(in.Comment))
	ref, ok := s.reqIndex.get(key.ID, in.RequestID)
	if !ok {
		apiError(w, http.StatusNotFound, "invalid_request_error", "request_not_found",
			"No recent request of this key has that ID (request_id is the answer's X-Request-Id; requests are rated within about a week, and since the router last started).")
		return
	}
	e := feedbackEntry{Time: time.Now().UTC(), KeyID: key.ID, User: key.Name, RequestID: in.RequestID, RID: ref.RID, ReqTime: ref.Time,
		Model: ref.Model, ServedBy: ref.ServedBy, Variant: ref.Variant, Rating: *in.Rating, Comment: comment}
	if err := s.feedback.add(e); err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The rating couldn't be saved: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "feedback", "request_id": in.RequestID, "rating": *in.Rating, "model": ref.Model})
}

// feedbackSum is the ratings of one model (and variant: "", "canary").
type feedbackSum struct {
	Model    string `json:"model"`
	ServedBy string `json:"served_by,omitempty"`
	Variant  string `json:"variant,omitempty"`
	Up       int    `json:"up"`
	Down     int    `json:"down"`
}

// handleAdminFeedback answers GET /admin/feedback?days=7: ratings per model
// (and what served them), and the latest ones with comments.
func (s *Server) handleAdminFeedback(w http.ResponseWriter, r *http.Request) {
	days := 7
	if v := r.URL.Query().Get("days"); v != "" {
		fmt.Sscan(v, &days)
		days = min(max(days, 1), 90)
	}
	list := s.feedback.since(time.Now().Add(-time.Duration(days) * 24 * time.Hour))
	sums := map[[3]string]*feedbackSum{}
	for _, e := range list {
		k := [3]string{e.Model, e.ServedBy, e.Variant}
		f := sums[k]
		if f == nil {
			f = &feedbackSum{Model: e.Model, ServedBy: e.ServedBy, Variant: e.Variant}
			sums[k] = f
		}
		if e.Rating > 0 {
			f.Up++
		} else {
			f.Down++
		}
	}
	out := make([]feedbackSum, 0, len(sums))
	for _, f := range sums {
		out = append(out, *f)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		return a.Model+"\x00"+a.ServedBy+"\x00"+a.Variant < b.Model+"\x00"+b.ServedBy+"\x00"+b.Variant
	})
	recent := []feedbackEntry{}
	for _, e := range list {
		if len(recent) == 200 {
			break
		}
		recent = append(recent, e)
	}
	writeJSON(w, http.StatusOK, map[string]any{"days": days, "summary": out, "recent": recent})
}
