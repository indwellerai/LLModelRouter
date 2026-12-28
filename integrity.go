package main

// Accounting integrity (the principal audit's H3).
//
// A start that finds usage rows it can't read, or unreadable lines in the
// ledger's journal, has lost track of some usage: quotas may then count
// less than was used. By default (accounting "soft") that is reported, as
// before, and the router carries on. With accounting "strict" the finding is
// kept in accounting.json until an admin acknowledges it (after repairing or
// accepting the loss), and meanwhile priced models and keys with token
// quotas aren't served, as while usage records are being lost: free work for
// keys without quotas still is. A finding outlives restarts: the journal's
// unreadable lines are moved aside at the start that found them, so the
// next start wouldn't see them again.

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// integrityState is accounting.json.
type integrityState struct {
	Degraded bool      `json:"degraded"`
	Since    time.Time `json:"since,omitzero"`
	Reasons  []string  `json:"reasons,omitempty"`
	// AckedSkips: the unreadable rows per usage file an admin accepted:
	// only more than these is a new finding at a later start.
	AckedSkips map[string]int64 `json:"acknowledged_skips,omitempty"`
	AckedAt    time.Time        `json:"acknowledged_at,omitzero"`
}

// maxIntegrityReasons bounds the findings kept.
const maxIntegrityReasons = 32

type integrity struct {
	mu       sync.Mutex
	path     string
	st       integrityState
	degraded atomic.Bool
}

// openIntegrity reads path; one that exists but can't be read is itself a
// finding (the record of earlier ones is gone).
func openIntegrity(path string) *integrity {
	g := &integrity{path: path}
	data, err := os.ReadFile(path)
	switch {
	case os.IsNotExist(err):
	case err != nil || json.Unmarshal(data, &g.st) != nil:
		g.st = integrityState{Degraded: true, Since: time.Now(), Reasons: []string{fmt.Sprintf("%s couldn't be read: earlier findings may be lost", path)}}
	}
	g.degraded.Store(g.st.Degraded)
	return g
}

// check notes what a start found: each usage file with more unreadable rows
// (skipped) than were acknowledged, and unreadable journal lines.
func (g *integrity) check(skipped map[string]int64, journalCorrupt int64, now time.Time) {
	if g == nil {
		return
	}
	var reasons []string
	for _, f := range slices.Sorted(maps.Keys(skipped)) {
		g.mu.Lock()
		acked := g.st.AckedSkips[f]
		g.mu.Unlock()
		if n := skipped[f]; n > acked {
			reasons = append(reasons, fmt.Sprintf("%s: %d usage rows couldn't be read (%d acknowledged)", f, n, acked))
		}
	}
	if journalCorrupt > 0 {
		reasons = append(reasons, journalReason(journalCorrupt))
	}
	if len(reasons) == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.st.Degraded {
		g.st.Since = now
	}
	g.st.Degraded = true
	g.st.Reasons = append(g.st.Reasons, reasons...)
	if n := len(g.st.Reasons); n > maxIntegrityReasons {
		g.st.Reasons = g.st.Reasons[n-maxIntegrityReasons:]
	}
	g.degraded.Store(true)
	if err := g.saveLocked(); err != nil {
		log.Printf("accounting: can't save %s: %v", g.path, err)
	}
	for _, r := range reasons {
		log.Printf("accounting: usage history is incomplete: %s", r)
	}
}

// noteJournal keeps a finding of n unreadable ledger journal lines, saved
// before the ledger moves the journal aside (its error stops the move). The
// same finding noted again (a recovery retried after a failed move, or a
// crash between this save and the move) isn't repeated.
func (g *integrity) noteJournal(n int64) error {
	if g == nil || n <= 0 {
		return nil
	}
	reason := journalReason(n)
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.st.Degraded && slices.Contains(g.st.Reasons, reason) {
		// Saved again: the last try may have failed (the move waited).
		if err := g.saveLocked(); err != nil && !errors.Is(err, errNotDurable) {
			return err
		}
		return nil
	}
	next := g.st
	next.Reasons = slices.Clone(g.st.Reasons)
	if !next.Degraded {
		next.Since = time.Now()
	}
	next.Degraded = true
	next.Reasons = append(next.Reasons, reason)
	if k := len(next.Reasons); k > maxIntegrityReasons {
		next.Reasons = next.Reasons[k-maxIntegrityReasons:]
	}
	// The fence goes up whether or not the save works: the finding is real
	// either way. A save that fails stops the journal's move (retried).
	g.st = next
	g.degraded.Store(true)
	if err := g.saveLocked(); err != nil && !errors.Is(err, errNotDurable) {
		return err
	}
	log.Printf("accounting: usage history is incomplete: %s", reason)
	return nil
}

func journalReason(n int64) string {
	return fmt.Sprintf("ledger journal: %d unreadable lines (moved aside to ledger-corrupt-*.jsonl); holds in them weren't recovered", n)
}

// ack clears the finding: skipped (the current unreadable rows per usage
// file) is what is accepted from now on. The cleared state is saved first and
// takes effect only once accounting.json was replaced (before,
// a save that failed answered 500 but had already lifted the fence). With
// errNotDurable the file was replaced, so the acknowledgement is in effect.
func (g *integrity) ack(skipped map[string]int64, now time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	next := integrityState{AckedSkips: maps.Clone(skipped), AckedAt: now}
	err := saveIntegrity(g.path, next)
	if err != nil && !errors.Is(err, errNotDurable) {
		return err
	}
	g.st = next
	g.degraded.Store(false)
	return err
}

func (g *integrity) saveLocked() error { return saveIntegrity(g.path, g.st) }

func saveIntegrity(path string, st integrityState) error {
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteDurable(path, data, 0o600)
}

// view is the state for /admin/status.
func (g *integrity) view() integrityState {
	if g == nil {
		return integrityState{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	v := g.st
	v.Reasons = slices.Clone(v.Reasons)
	v.AckedSkips = maps.Clone(v.AckedSkips)
	return v
}

// unsound reports a finding not yet acknowledged.
func (g *integrity) unsound() bool { return g != nil && g.degraded.Load() }

// recordingRefused reports whether priced work and keys with token quotas
// are refused now: usage records are being lost (storage), or (accounting
// "strict") the usage history is known to be incomplete (unsound).
func (s *Server) recordingRefused(cfg *Config) (refused, unsound bool) {
	if s.usage.losing() || s.ledger.failingNow() {
		return true, false
	}
	if cfg != nil && cfg.Accounting == "strict" && s.integrity.unsound() {
		return true, true
	}
	return false, false
}

// handleAccountingAck clears an accounting-integrity finding (POST
// /admin/accounting/ack): the admin repaired the usage files or accepts the
// loss. The unreadable rows there now are accepted from then on.
func (s *Server) handleAccountingAck(w http.ResponseWriter, r *http.Request) {
	noteAction(r, "accounting.ack", "accounting")
	if s.integrity != nil {
		setActionDetail(r, "reasons", s.integrity.view().Reasons)
	}
	if s.integrity == nil {
		apiError(w, http.StatusServiceUnavailable, "api_error", "unavailable", "Accounting integrity isn't tracked by this server.")
		return
	}
	err := s.integrity.ack(s.usage.replaySkippedCopy(), time.Now())
	if err != nil && !errors.Is(err, errNotDurable) {
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The acknowledgement couldn't be saved, and the finding still applies: "+err.Error())
		return
	}
	log.Printf("accounting: an admin acknowledged the incomplete usage history")
	writeJSON(w, http.StatusOK, durability(s.accountingView(), err))
}

// accountingView is /admin/status "accounting".
func (s *Server) accountingView() map[string]any {
	mode := "soft"
	if cfg := s.cfg.Load(); cfg != nil && cfg.Accounting != "" {
		mode = cfg.Accounting
	}
	v := s.integrity.view()
	return map[string]any{"mode": mode, "degraded": v.Degraded, "since": timeOrNull(v.Since), "reasons": nonNil(v.Reasons),
		"enforced": v.Degraded && mode == "strict", "acknowledged_at": timeOrNull(v.AckedAt)}
}

// timeOrNull is t, or nil (JSON null) when it was never set: earlier builds showed an unset time as "0001-01-01T00:00:00Z".
func timeOrNull(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
