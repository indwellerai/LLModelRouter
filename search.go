package main

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Searching the request log on disk (data/usage/usage-YYYY-MM.jsonl), newest
// first, beyond the latest records kept in memory.

type searchQuery struct {
	From, To    string // local days YYYY-MM-DD, inclusive
	User, Model string
	EndUser     string // the person behind a shared key (Record.EndUser)
	Status      string // "", "errors", "ok"
	Text        string // case-insensitive, in id/trace_id/error/backend/applied/endpoint/served_by/model/user/status
	Before      time.Time
	BeforeID    string // with Before: the last record of the previous page (records are ordered by time, then ID, then RID)
	BeforeRID   string
	Limit       int
	Ctx         context.Context // the search stops when it ends (the client left); nil = never
}

func (q *searchQuery) match(r *Record) bool {
	day := dayOf(r.Time)
	if (q.From != "" && day < q.From) || (q.To != "" && day > q.To) {
		return false
	}
	if !q.Before.IsZero() && !q.older(r) {
		return false
	}
	if (q.User != "" && r.User != q.User) || (q.Model != "" && r.Model != q.Model) || (q.EndUser != "" && r.EndUser != q.EndUser) {
		return false
	}
	failed := r.incomplete()
	if (q.Status == "errors" && !failed) || (q.Status == "ok" && failed) {
		return false
	}
	if q.Text != "" {
		hay := strings.ToLower(strings.Join([]string{r.ID, r.TraceID, r.Error, r.Backend, r.Applied, r.Endpoint, r.ServedBy, r.Model, r.User, strconv.Itoa(r.Status)}, " "))
		if !strings.Contains(hay, strings.ToLower(q.Text)) {
			return false
		}
	}
	return true
}

// Search returns up to q.Limit matching records, newest first, and whether more exist.
func (u *Usage) Search(q searchQuery) ([]Record, bool) {
	recs, more, _ := u.SearchErr(q)
	return recs, more
}

// SearchErr is Search that also reports why results may be incomplete: a
// file that couldn't be read, rows in it that couldn't (too large, or not
// JSON), or the search being cancelled.
func (u *Usage) SearchErr(q searchQuery) ([]Record, bool, error) {
	if q.Ctx == nil {
		q.Ctx = context.Background()
	}
	var firstErr error
	files, err := datedFiles(u.dir, "usage-", "2006-01")
	if err != nil {
		firstErr = err // nothing to search: said, not an empty result that looks complete
	}
	var months []string
	for _, f := range files {
		m := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(f), "usage-"), ".jsonl")
		// Files are split by UTC month but From/To are local days, so a local
		// month's last evening can sit in the next file: widen by a month.
		if (q.From == "" || m >= shiftMonth(q.From[:7], -1)) && (q.To == "" || m <= shiftMonth(q.To[:7], 1)) {
			months = append(months, m)
		}
	}
	sortDesc(months) // newest month first
	out := []Record{}
	for _, m := range months {
		// A month file holds records by start time, appended about when
		// they end, but not in any order a scan could stop on: a priced
		// record's settlement can be retried for minutes, and the ordinary
		// and synced queues interleave. So the whole file is read (memory
		// stays bounded by the page). Files are by start month, so an older
		// file can't hold a newer record: the scan stops between months.
		need := q.Limit + 1 - len(out)
		// Only the newest need matches are kept (a heap with the oldest of
		// them on top): however many records match, the page costs need
		// records of memory, and its oldest start time decides when the
		// rest of the file can't change the page any more.
		batch := &recordHeap{}
		n := 0
		skipped := 0 // rows left out: too large (counted by the reader) or not JSON
		// A priced record may be on disk twice (a usage-file sync that
		// failed, then a retry): one request, shown once, as replay counts
		// it. Only router transaction ids; never the client's request id.
		// Both copies sort alike, so they are in the page together or not
		// at all: only the page's own transactions are remembered (memory
		// bounded by the page, not by the month scanned).
		inPage := map[string]bool{}
		long, err := eachLineReverse(filepath.Join(u.dir, "usage-"+m+".jsonl"), maxRecordBytes, func(line []byte) bool {
			n++ // every line, readable or not: a run of broken lines still checks for cancellation
			if n%256 == 0 && q.Ctx.Err() != nil {
				return false
			}
			var r Record
			if json.Unmarshal(line, &r) != nil {
				skipped++ // a broken row: the page may be missing it
				return true
			}
			if q.match(&r) && (r.Tx == "" || !inPage[r.Tx]) {
				switch {
				case batch.Len() < need:
					heap.Push(batch, r)
					inPage[r.Tx] = r.Tx != ""
				case newerRecord(&r, &(*batch)[0]):
					delete(inPage, (*batch)[0].Tx)
					(*batch)[0] = r
					heap.Fix(batch, 0)
					inPage[r.Tx] = r.Tx != ""
				}
			}
			return true
		})
		if err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
		if skipped += long; skipped > 0 && firstErr == nil {
			// Rows too large or not JSON are left out: the page says so
			// rather than looking complete.
			firstErr = fmt.Errorf("usage-%s.jsonl: %d unreadable rows skipped", m, skipped)
		}
		if err := q.Ctx.Err(); err != nil {
			return out, false, err
		}
		page := []Record(*batch)
		sort.Slice(page, func(i, j int) bool { return newerRecord(&page[i], &page[j]) })
		for _, r := range page {
			if len(out) == q.Limit {
				return out, true, firstErr
			}
			out = append(out, r)
		}
	}
	return out, false, firstErr
}

// recordHeap holds a page of search matches with the oldest on top
// (container/heap).
type recordHeap []Record

func (h recordHeap) Len() int           { return len(h) }
func (h recordHeap) Less(i, j int) bool { return newerRecord(&h[j], &h[i]) }
func (h recordHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *recordHeap) Push(x any)        { *h = append(*h, x.(Record)) }
func (h *recordHeap) Pop() any {
	old := *h
	r := old[len(old)-1]
	*h = old[:len(old)-1]
	return r
}

// eachLineReverse calls fn for each non-empty line of a file, last line
// first, reading 64 KB at a time from the end; fn returns false to stop.
// Lines longer than maxLine are skipped (and counted) without being held in
// memory, so a corrupt file can't make a reader buffer it whole. Each chunk
// is searched once, and a line longer than a chunk is kept as its pieces
// and put together once, when its start is found (before,
// every chunk copied and searched the whole line so far again, so an 8 MB
// line cost about 550 MB of copying).
func eachLineReverse(path string, maxLine int, fn func(line []byte) bool) (skipped int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	const chunk = 64 << 10
	pos := st.Size()
	// The line being read, from its end back: pieces from later chunks,
	// in the order read (each earlier in the file than the one before).
	var pieces [][]byte
	held := 0         // bytes in pieces
	skipping := false // inside an over-long line: drop bytes until its start
	// line ends the current line with start (its first bytes, in this
	// chunk): false when fn says to stop.
	line := func(start []byte) bool {
		n := len(start) + held
		over := skipping || n > maxLine
		var l []byte
		switch {
		case over:
		case len(pieces) == 0:
			l = start
		default:
			l = make([]byte, 0, n)
			l = append(l, start...)
			for i := len(pieces) - 1; i >= 0; i-- {
				l = append(l, pieces[i]...)
			}
		}
		pieces, held, skipping = pieces[:0], 0, false
		if over {
			skipped++
			return true
		}
		return len(l) == 0 || fn(l)
	}
	for pos > 0 {
		n := int64(chunk)
		if pos < n {
			n = pos
		}
		pos -= n
		buf := make([]byte, n) // fresh: fn may keep the lines it's given
		if _, err := f.ReadAt(buf, pos); err != nil {
			return skipped, err
		}
		for {
			i := bytes.LastIndexByte(buf, '\n')
			if i < 0 {
				break
			}
			if !line(buf[i+1:]) {
				return skipped, nil
			}
			buf = buf[:i]
		}
		// What's left continues in the chunk before.
		switch {
		case skipping:
		case held+len(buf) > maxLine:
			pieces, held, skipping = pieces[:0], 0, true
		case len(buf) > 0:
			pieces = append(pieces, buf)
			held += len(buf)
		}
	}
	if skipping || held > 0 {
		line(nil) // the file's first line
	}
	return skipped, nil
}

// shiftMonth moves a YYYY-MM string by n months.
func shiftMonth(m string, n int) string {
	t, err := time.Parse("2006-01", m)
	if err != nil {
		return m
	}
	return t.AddDate(0, n, 0).Format("2006-01")
}

func sortDesc(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] > s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// newerRecord orders records newest first: by start time, then by ID, then
// by the router's own RID, so records that started at the same moment, even
// with one client request id, still have one order to page by.
func newerRecord(a, b *Record) bool {
	if !a.Time.Equal(b.Time) {
		return a.Time.After(b.Time)
	}
	if a.ID != b.ID {
		return a.ID > b.ID
	}
	return a.RID > b.RID
}

// older reports whether r comes after the cursor (Before, BeforeID,
// BeforeRID) in newerRecord's order. A bare time cursor takes everything
// older than it; one without a RID (legacy format) everything past its ID.
func (q *searchQuery) older(r *Record) bool {
	if !r.Time.Equal(q.Before) {
		return r.Time.Before(q.Before)
	}
	if q.BeforeID == "" {
		return false
	}
	if r.ID != q.BeforeID {
		return r.ID < q.BeforeID
	}
	return q.BeforeRID != "" && r.RID < q.BeforeRID
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	v := r.URL.Query()
	q := searchQuery{From: v.Get("from"), To: v.Get("to"), User: v.Get("user"), EndUser: v.Get("end_user"), Model: v.Get("model"), Status: v.Get("status"), Text: strings.TrimSpace(v.Get("q")), Limit: 100}
	for _, d := range []string{q.From, q.To} {
		if d != "" {
			if _, err := time.Parse("2006-01-02", d); err != nil {
				apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_date", "Dates must look like 2026-09-26.")
				return
			}
		}
	}
	if n, err := strconv.Atoi(v.Get("limit")); err == nil && n > 0 {
		q.Limit = min(n, 1000)
	}
	if b := v.Get("before"); b != "" {
		// "TIME|ID|RID" (next_before; "TIME|ID" in earlier builds), or a bare
		// time for everything older.
		var rest string
		b, rest, _ = strings.Cut(b, "|")
		q.BeforeID, q.BeforeRID, _ = strings.Cut(rest, "|")
		t, err := time.Parse(time.RFC3339Nano, b)
		if err != nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_cursor", "Invalid before cursor.")
			return
		}
		q.Before = t
	}
	q.Ctx = r.Context()
	ferr := s.usage.flush(r.Context())
	recs, more, err := s.usage.SearchErr(q)
	if r.Context().Err() != nil {
		return // the client left; nothing to answer
	}
	res := map[string]any{"records": recs, "more": more}
	if err == nil {
		err = ferr
	}
	if err != nil {
		// Some records may be missing: say so instead of a silent partial page.
		res["partial"], res["error"] = true, safeErr(err)
	}
	if more && len(recs) > 0 {
		last := recs[len(recs)-1]
		next := last.Time.Format(time.RFC3339Nano)
		if last.ID != "" || last.RID != "" {
			next += "|" + last.ID
			if last.RID != "" {
				next += "|" + last.RID
			}
		}
		res["next_before"] = next
	}
	writeJSON(w, http.StatusOK, res)
}
