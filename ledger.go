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
	"maps"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// The ledger makes priced work, and any work of a key with token quotas,
// survive a crash (proxyCall.durable). Usage records are otherwise written
// after a request ends, asynchronously and best-effort: a router killed (or a
// machine losing power) while such generations run would forget them, and the
// money they cost and the quota they used would be free again after the
// restart. It guards quotas as much as spend.
//
// So each such request gets a transaction id of its own (tx: never the
// client's X-Request-Id, which two requests may share). Before an attempt
// that is durable is sent, a hold for it (its quota reservation) is appended
// to data/ledger.jsonl and synced to disk; the request waits for that, within
// its own deadline. When the request ends, its record goes to the ledger,
// which writes it to the usage file and syncs that (Usage.writeDurable), and
// only then appends the hold's settlement. A hold whose request never got
// that far is charged at the next start: a record is written for it, marked
// charged_hold, with the hold as its tokens, unless the usage file already
// has a record with its tx.
//
// Free work for keys without token quotas skips all of this: nothing is spent
// or counted there that a restart could give back. (Free work for a key with
// quotas doesn't: what it used counts against them.) Holds and settlements
// are grouped: requests arriving together share one sync. A failure (a full
// disk, a stuck volume) refuses durable work until a retry, every
// ledgerRetry, finds the journal writable again.

// maxLedgerLine bounds one ledger entry as read back (they are a few hundred
// bytes): a longer line is corrupt, and isn't held in memory whole.
const maxLedgerLine = 64 << 10

// ledgerWait bounds how long a priced request waits for its hold to reach
// the disk; past it (a stuck disk), it isn't sent. ledgerRetry is how often a
// failing ledger tries again. (Vars for tests.)
var (
	ledgerWait  = 5 * time.Second
	ledgerRetry = 5 * time.Second
)

// ledgerCompactBytes: once nothing is open, a journal past this size starts
// over empty.
const ledgerCompactBytes = 1 << 20

// ledgerEntry is one journal line: a hold ("hold", possibly raised by a later
// attempt of the same request), its settlement ("done": the record is on
// disk) or its withdrawal ("abort": the attempt wasn't sent after all).
type ledgerEntry struct {
	Op     string    `json:"op"`
	Tx     string    `json:"tx"`
	ID     string    `json:"id,omitempty"` // the request's id, for the record
	KeyID  string    `json:"key,omitempty"`
	User   string    `json:"user,omitempty"`
	Model  string    `json:"model,omitempty"`
	Tokens int64     `json:"tokens,omitempty"`
	Time   time.Time `json:"ts,omitzero"`
	// Cost: whether a hold's work is priced ("priced": a priced attempt was or
	// is being sent) or not ("free"), so a recovered charge says its cost is
	// unknown. Absent (an older hold): taken as unknown.
	Cost string `json:"cost,omitempty"`
}

type ledgerReq struct {
	e    ledgerEntry
	rec  *Record    // a settlement's record, written before its "done"
	done chan error // a hold's answer (nil: not waited for)
}

type ledger struct {
	path    string
	u       *Usage
	ch      chan ledgerReq
	quit    chan struct{}
	stopped chan struct{}
	once    sync.Once

	failing atomic.Bool // the journal can't be written: priced work isn't sent
	// busySince is when the writer started its current batch (unix nanos;
	// 0: idle). A batch older than ledgerWait is a stall (stalled): a
	// write or sync that hasn't returned fails nothing, so failing alone
	// would never say so.
	busySince  atomic.Int64
	stallNoted atomic.Bool // the stall was logged (once, until progress)
	// recovered is what recoveries in this run charged, per local day
	// (charged holds: requests and tokens), for inspect.
	recovered    atomic.Pointer[map[string]recoveredDay]
	recovery     atomic.Bool // what a previous run left open isn't charged yet: neither is
	openN        atomic.Int64
	journalBytes atomic.Int64
	oldestOpen   atomic.Int64 // unix nanos of the oldest open hold's start (0: none)
	deferred     atomic.Int64 // settlements the queue had no room for (recorded the usual way; holds left open)
	compactNs    atomic.Int64 // how long the last checkpoint took
	corrupt      atomic.Int64 // unreadable lines found in the middle of a journal
	// onCorrupt keeps a finding of n unreadable journal lines (accounting
	// integrity) before the journal is moved aside, at the start or a
	// retried recovery: the moved file is the only other trace of it. An
	// error fails the recovery (retried; priced work waits meanwhile).
	onCorrupt func(n int64) error
	errs      atomic.Int64
	lastErr   atomic.Pointer[string]

	// Withdrawals (abort): kept here, not queued, so a full queue can't lose
	// one; the writer takes them on its next batch or tick (wake). queued
	// counts each transaction's holds sent to the writer and not taken by it
	// yet: a withdrawal lasts until those are, however long the writer is
	// stuck (a clock would let a late hold through).
	wmu       sync.Mutex
	withdrawn map[string]time.Time
	queued    map[string]int
	wake      chan struct{}

	// Settlements whose records the usage file didn't take (a failed or
	// late sync): priced work waits until one goes through, since the
	// usage writer, not the journal, is what is stuck.
	settleFailing atomic.Bool
	pendingN      atomic.Int64
	pendingSince  atomic.Int64 // unix nanos of the oldest pending settlement (0: none)

	// The writer's own.
	f       *os.File
	open    map[string]ledgerEntry // holds that may be on disk (written, or in a write that failed: it may have got there), each transaction's latest
	pending []ledgerReq            // settlements whose records aren't on disk yet
	closeQ  []ledgerEntry          // settlements whose records are, and withdrawals: journaled until it works
	// unapplied: recovery charges whose write didn't answer in time. The
	// write may still land: when a later recovery finds the record, the
	// charge is counted in memory then, once.
	unapplied map[string]Record
}

// maxLedgerPending bounds the settlements waiting for the usage file. Past
// it, a settlement goes the usual way (Usage.enqueue) and its hold stays
// open: the next start finds its record by tx, or charges the hold. (A var
// for tests.)
var maxLedgerPending = 4096

// openLedger charges what a previous run left open (recoverLedger), then
// starts the journal's writer. A recovery that fails is retried by it;
// priced work waits until then.
func openLedger(path string, u *Usage) *ledger { return openLedgerNoting(path, u, nil) }

// openLedgerNoting is openLedger with onCorrupt.
func openLedgerNoting(path string, u *Usage, onCorrupt func(n int64) error) *ledger {
	l := &ledger{path: path, u: u, ch: make(chan ledgerReq, 1024), quit: make(chan struct{}), stopped: make(chan struct{}), open: map[string]ledgerEntry{},
		withdrawn: map[string]time.Time{}, wake: make(chan struct{}, 1), unapplied: map[string]Record{}, onCorrupt: onCorrupt}
	// Files a previous run created may have had their directory sync fail
	// (openAppendDurable): their names are made durable now.
	if err := syncDirDurable(filepath.Dir(path)); err != nil {
		log.Printf("ledger: %v", err)
	}
	if err := l.recover(); err != nil {
		l.recovery.Store(true)
		l.fail(fmt.Errorf("recovering: %w", err))
	}
	go l.writer()
	return l
}

// fail notes a failure (logged when it starts one).
func (l *ledger) fail(err error) {
	l.errs.Add(1)
	msg := err.Error()
	l.lastErr.Store(&msg)
	if l.failing.CompareAndSwap(false, true) {
		log.Printf("ledger: %v (priced models aren't served until it can be written; retrying every %s)", err, ledgerRetry)
	}
}

// recoveredDay is what a recovery charged on one day.
type recoveredDay struct {
	Requests int64 `json:"requests"`
	Tokens   int64 `json:"total_tokens"`
}

// noteRecovered adds a charge a recovery counted to recovered. Only the
// recovery runs it (before the writer starts, or by the writer).
func (l *ledger) noteRecovered(r Record) {
	m := map[string]recoveredDay{}
	if p := l.recovered.Load(); p != nil {
		maps.Copy(m, *p)
	}
	d := m[dayOf(r.Time)]
	d.Requests++
	d.Tokens = satAdd(d.Tokens, r.TotalTokens)
	m[dayOf(r.Time)] = d
	l.recovered.Store(&m)
}

// recoveredByDay is what recoveries in this run charged, per local day.
func (l *ledger) recoveredByDay() map[string]recoveredDay {
	if l == nil {
		return nil
	}
	if p := l.recovered.Load(); p != nil {
		return *p
	}
	return nil
}

// recover charges every hold the journal left open whose transaction has no
// usage record, writes those charges to disk, and only then starts the
// journal over. Run before the writer starts, or by it.
func (l *ledger) recover() error {
	open, corrupt, err := readLedger(l.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading %s: %w", l.path, err)
	}
	if len(open) > 0 {
		recorded, err := l.u.recordedTx(open)
		if err != nil {
			return err // not knowing which were recorded, none is charged yet
		}
		var charges []Record
		for tx, e := range open {
			if recorded[tx] {
				if r, ok := l.unapplied[tx]; ok {
					// An earlier recovery's charge, written after it gave up
					// waiting: on disk, but not counted in memory yet.
					l.u.addMemory(r)
					l.noteRecovered(r)
					delete(l.unapplied, tx)
				}
				continue // its record was written: counted already
			}
			// What the interrupted work cost is unknown: priced work may have
			// run (and been billed), and the journal can't price it (today's
			// config may price it otherwise). Partial, not a known zero.
			partial := e.Cost != "free"
			msg := "the router stopped (crash, kill or power loss) before this priced request finished: charged what it held"
			if partial {
				msg += "; its cost is unknown"
			}
			charges = append(charges, Record{ID: e.ID, RID: randHex(8), Tx: tx, Time: e.Time.UTC(), KeyID: e.KeyID, User: e.User, Model: e.Model, Status: 500,
				TotalTokens: e.Tokens, Estimated: true, ChargedHold: true, CostPartial: partial, Fail: failRouter, Error: msg})
		}
		if err := l.u.writeDurable(charges); err != nil {
			// They may still be written (a late sync): counted in memory
			// by the recovery that finds them, or written again (once: the
			// usage writer skips a tx it already appended) by the next.
			for _, r := range charges {
				l.unapplied[r.Tx] = r
			}
			return fmt.Errorf("writing recovered charges: %w", err)
		}
		for _, r := range charges {
			l.u.addMemory(r)
			l.noteRecovered(r)
			delete(l.unapplied, r.Tx)
		}
		if len(charges) > 0 {
			log.Printf("ledger: charged %d priced request(s) the last run didn't finish recording", len(charges))
		}
	}
	if corrupt > 0 {
		// Lines in the middle that can't be read may have been holds:
		// kept for a look, not erased. The finding is kept first (before, only a start's own recovery reported it, after
		// the move, so a retried recovery or a crash in between lost it).
		if l.onCorrupt != nil {
			if err := l.onCorrupt(int64(corrupt)); err != nil {
				return fmt.Errorf("keeping the finding of %d unreadable journal line(s): %w", corrupt, err)
			}
		}
		aside := fmt.Sprintf("%s-corrupt-%s.jsonl", l.path[:len(l.path)-len(filepath.Ext(l.path))], time.Now().UTC().Format("20060102-150405"))
		if err := os.Rename(l.path, aside); err != nil {
			return err
		}
		l.corrupt.Add(int64(corrupt)) // once: a failed move is read (and counted) again
		if err := syncDirDurable(filepath.Dir(l.path)); err != nil {
			return err
		}
		log.Printf("ledger: %d unreadable line(s) (or unknown operations) in the journal; the readable holds were charged and the file kept as %s", corrupt, aside)
		return nil
	}
	f, err := os.OpenFile(l.path, os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// readLedger returns the holds a journal leaves open (each transaction's
// last hold, if it wasn't settled or withdrawn), and how many lines in it
// couldn't be read. A last line without its newline is a write cut off by a
// crash, not counted.
func readLedger(path string) (open map[string]ledgerEntry, corrupt int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	open = map[string]ledgerEntry{}
	r := bufio.NewReader(f)
	for {
		line, over, torn, err := readBoundedLine(r, maxLedgerLine) // torn: no newline, the last write was cut off
		if over && !torn {
			corrupt++ // not an entry this router wrote: not kept whole to find out
		}
		if !over && len(bytes.TrimSpace(line)) > 0 {
			var e ledgerEntry
			if json.Unmarshal(line, &e) != nil || e.Tx == "" {
				if !torn {
					corrupt++
				}
			} else {
				switch e.Op {
				case "hold":
					open[e.Tx] = e
				case "done", "abort":
					delete(open, e.Tx)
				default:
					// An operation this router doesn't write (another
					// version's, or damage): it may have been a hold, so
					// it isn't read as nothing; the journal is kept aside.
					if !torn {
						corrupt++
					}
				}
			}
		}
		if err == io.EOF {
			return open, corrupt, nil
		}
		if err != nil {
			return nil, 0, err
		}
	}
}

// send queues r within deadline, unless ctx ends or the ledger closes
// first. Nothing is locked meanwhile.
func (l *ledger) send(ctx context.Context, r ledgerReq, deadline time.Time) bool {
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case l.ch <- r:
		return true
	case <-l.quit:
	case <-ctx.Done():
	case <-t.C:
	}
	return false
}

// hold writes (or raises) a transaction's hold and waits until it is on
// disk, until deadline at most. An error means it may not be: the attempt
// mustn't be sent, and the caller withdraws it (abort).
func (l *ledger) hold(ctx context.Context, e ledgerEntry, deadline time.Time) error {
	if l == nil {
		return nil
	}
	e.Op = "hold"
	// A hold recovery couldn't read back (over maxLedgerLine) would be
	// acknowledged but lost in a crash: it isn't taken.
	if line, _ := json.Marshal(e); len(line)+1 > maxLedgerLine {
		return errHoldTooLarge
	}
	done := make(chan error, 1)
	l.noteQueued(e.Tx, 1) // before it can be taken
	if !l.send(ctx, ledgerReq{e: e, done: done}, deadline) {
		l.noteQueued(e.Tx, -1)
		return errHoldNotQueued
	}
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return errors.New("ledger: the disk didn't take the hold in time")
	case <-l.quit:
		return errors.New("ledger closed")
	}
}

// errHoldNotQueued: the hold never reached the writer's queue, so there is
// nothing of it to withdraw (abort would only leave a tombstone behind,
// one per request for as long as the writer is stuck).
var errHoldNotQueued = errors.New("ledger: the hold couldn't be queued in time")

// errHoldTooLarge: the hold is too large to be read back, so it isn't
// queued (nothing to withdraw either).
var errHoldTooLarge = errors.New("ledger: the hold is too large to journal")

// noteQueued counts a transaction's holds on their way to the writer.
func (l *ledger) noteQueued(tx string, d int) {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	if l.queued == nil {
		l.queued = map[string]int{}
	}
	if l.queued[tx] += d; l.queued[tx] <= 0 {
		delete(l.queued, tx)
	}
}

// abort withdraws a hold whose attempt wasn't sent. It never waits and is
// never lost: the writer drops the hold if it is still queued (however long
// that takes), and closes it if it was written, or may have been.
func (l *ledger) abort(tx string) {
	if l == nil {
		return
	}
	l.wmu.Lock()
	l.withdrawn[tx] = time.Now()
	l.wmu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default: // a wake is pending already
	}
}

// takeWithdrawals returns the withdrawals to apply now: those whose hold is
// open (written, or maybe), as abort entries, and reports which transactions
// are withdrawn (a hold for one of them isn't written). A withdrawal whose
// hold is still queued is kept until the writer has taken it; one with no
// hold open or queued is done (its hold never got that far).
func (l *ledger) takeWithdrawals() (closes []ledgerEntry, gone map[string]bool) {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	if len(l.withdrawn) == 0 {
		return nil, nil
	}
	gone = map[string]bool{}
	for tx := range l.withdrawn {
		gone[tx] = true
		switch {
		case l.isOpen(tx):
			closes = append(closes, ledgerEntry{Op: "abort", Tx: tx})
			delete(l.withdrawn, tx)
		case l.queued[tx] == 0:
			delete(l.withdrawn, tx)
		}
	}
	return closes, gone
}

// settle hands a finished transaction's record to the ledger, which writes
// it to disk and then settles the hold. Not waited for, not even for room
// in the queue: a full queue (a stalled disk) would otherwise hold each
// finished request, its slots and its client for up to a second more. False:
// it couldn't be queued; the caller records it the usual way, and the hold
// stays open (the next start finds the record by its tx, or charges the
// hold).
func (l *ledger) settle(tx string, rec Record) bool {
	if l == nil {
		return false
	}
	select {
	case <-l.quit:
		return false
	default:
	}
	select {
	case l.ch <- ledgerReq{e: ledgerEntry{Op: "done", Tx: tx}, rec: &rec}:
		return true
	default:
		l.deferred.Add(1)
		return false
	}
}

// writer appends entries in batches: everything queued is written, synced
// once, then every waiting hold is answered. A tick retries what failed.
func (l *ledger) writer() {
	defer close(l.stopped)
	defer func() {
		if l.f != nil {
			l.f.Close()
		}
	}()
	tick := time.NewTicker(ledgerRetry)
	defer tick.Stop()
	for {
		select {
		case r := <-l.ch:
			l.batch(r)
		case <-l.wake:
			l.process(nil)
		case <-tick.C:
			l.retry()
		case <-l.quit:
			// What is queued is written before closing.
			for {
				select {
				case r := <-l.ch:
					l.batch(r)
				default:
					if len(l.pending) > 0 || len(l.closeQ) > 0 {
						l.process(nil)
					}
					return
				}
			}
		}
	}
}

// batch processes r and whatever else is queued with it.
func (l *ledger) batch(r ledgerReq) {
	reqs := []ledgerReq{r}
	for len(reqs) < 512 {
		select {
		case r := <-l.ch:
			reqs = append(reqs, r)
			continue
		default:
		}
		break
	}
	l.process(reqs)
}

// process writes one batch: settlements' records first (synced), then the
// journal lines, synced, then the answers.
func (l *ledger) process(reqs []ledgerReq) {
	l.busySince.Store(time.Now().UnixNano())
	defer func() {
		l.busySince.Store(0)
		if l.stallNoted.Swap(false) {
			log.Printf("ledger: the writer is making progress again; priced work resumes")
		}
	}()
	var lines []ledgerReq
	closes, gone := l.takeWithdrawals()
	l.closeQ = append(l.closeQ, closes...)
	for _, r := range reqs {
		if r.e.Op == "hold" {
			l.noteQueued(r.e.Tx, -1) // taken: gone (above) already says whether it was withdrawn
		}
		switch {
		case r.rec != nil && len(l.pending) >= maxLedgerPending:
			// The usage file has been stuck long enough to back this many
			// up: not held here too. Its hold stays open.
			l.u.enqueue(*r.rec)
		case r.rec != nil:
			if len(l.pending) == 0 {
				l.pendingSince.Store(time.Now().UnixNano())
			}
			l.pending = append(l.pending, r)
		case r.e.Op == "hold" && gone[r.e.Tx] && !l.isOpen(r.e.Tx):
			// Withdrawn before it was written: never written.
			if r.done != nil {
				r.done <- errors.New("ledger: hold withdrawn")
			}
		default:
			lines = append(lines, r)
		}
	}
	if len(l.pending) > 0 {
		recs := make([]Record, len(l.pending))
		for i, r := range l.pending {
			recs[i] = *r.rec
		}
		if err := l.u.writeDurable(recs); err == nil {
			for _, r := range l.pending {
				l.closeQ = append(l.closeQ, r.e)
			}
			l.pending = nil
			l.pendingSince.Store(0)
			if l.settleFailing.CompareAndSwap(true, false) {
				log.Printf("ledger: usage records written again; priced work resumes")
			}
		} else {
			// The holds stay open: retried at the next tick, and found (or
			// charged) at the next start if never written. Priced work
			// waits meanwhile: the usage file, not the journal, is stuck.
			l.errs.Add(1)
			msg := "settling: " + err.Error()
			l.lastErr.Store(&msg)
			if !l.settleFailing.Swap(true) {
				log.Printf("ledger: %s (priced models aren't served until usage records are written; retrying every %s)", msg, ledgerRetry)
			}
		}
	}
	l.pendingN.Store(int64(len(l.pending)))
	if l.recovery.Load() {
		// Holds aren't taken until what the last run left open is charged.
		err := errors.New("ledger: recovery pending")
		for _, r := range lines {
			if r.done != nil {
				r.done <- err
			}
		}
		return
	}
	var buf bytes.Buffer
	for _, r := range lines {
		line, _ := json.Marshal(r.e)
		buf.Write(append(line, '\n'))
	}
	for _, e := range l.closeQ {
		line, _ := json.Marshal(e)
		buf.Write(append(line, '\n'))
	}
	err := l.write(buf.Bytes())
	if err == nil {
		// The journal's state changes only once it is on disk.
		for _, r := range lines {
			if r.e.Op == "hold" {
				l.open[r.e.Tx] = r.e
			} else {
				delete(l.open, r.e.Tx)
			}
		}
		for _, e := range l.closeQ {
			delete(l.open, e.Tx)
		}
		l.closeQ = nil
		l.noteOpen()
		if l.failing.CompareAndSwap(true, false) {
			log.Printf("ledger: writing again")
		}
		l.compact()
	} else {
		// A failed write or sync may have put the holds on disk anyway: a
		// withdrawal of one then writes its abort (takeWithdrawals), or the
		// next start would charge work that was never sent.
		for _, r := range lines {
			if r.e.Op == "hold" {
				l.open[r.e.Tx] = r.e
			}
		}
		l.noteOpen()
	}
	for _, r := range lines {
		if r.done != nil {
			r.done <- err
		}
	}
}

// write appends p and syncs it. After a failure the file is closed: the next
// write reopens it, ending a line a failed write left cut off first, so new
// entries never join an unfinished one.
func (l *ledger) write(p []byte) error {
	if l.f == nil {
		f, _, err := openAppendDurable(l.path)
		if err != nil {
			l.fail(err)
			return err
		}
		l.f = f
	}
	var err error
	if len(p) > 0 {
		_, err = l.f.Write(p)
	}
	if err == nil {
		err = syncJournal(l.f)
	}
	if err != nil {
		l.f.Close()
		l.f = nil
		l.fail(err)
	}
	return err
}

// syncJournal syncs the journal (a variable for tests).
var syncJournal = func(f *os.File) error { return f.Sync() }

// compact starts a long journal over: once it is past ledgerCompactBytes, a
// checkpoint holding only the open holds replaces it (written whole,
// synced, renamed over it), whatever is in flight. Holds whose record is
// synced to disk already (a settlement that took the usual way, see
// maxLedgerPending and Usage.writeOrdinary) are settled at once, by the
// same checkpoint, whatever the journal's size (before, only
// once it passed ledgerCompactBytes, so such a hold could stay open for
// months and be charged in full at a restart after retention had deleted
// the record that settles it).
func (l *ledger) compact() {
	if l.f == nil {
		return
	}
	st, err := l.f.Stat()
	if err != nil {
		return
	}
	l.journalBytes.Store(st.Size())
	// Holds whose record took the usual way and is synced now: no file is
	// read for them (a scan here would hold up every priced admission).
	settled := l.u.takeSynced(l.open)
	if st.Size() <= ledgerCompactBytes && len(settled) == 0 {
		return
	}
	start := time.Now()
	defer func() { l.compactNs.Store(int64(time.Since(start))) }()
	for _, tx := range settled {
		delete(l.open, tx)
	}
	var buf bytes.Buffer
	for _, e := range l.open {
		line, _ := json.Marshal(e)
		buf.Write(append(line, '\n'))
	}
	// Closed first: the next write opens the checkpoint for appending.
	l.f.Close()
	l.f = nil
	if err := atomicWriteDurable(l.path, buf.Bytes(), 0o600); err != nil && !errors.Is(err, errNotDurable) {
		log.Printf("ledger: compacting: %v (the journal keeps growing until it works)", err)
		return
	}
	l.journalBytes.Store(int64(buf.Len()))
	l.noteOpen()
}

// noteOpen publishes the open holds' count and oldest start (health).
func (l *ledger) noteOpen() {
	l.openN.Store(int64(len(l.open)))
	var oldest int64
	for _, e := range l.open {
		if t := e.Time.UnixNano(); !e.Time.IsZero() && (oldest == 0 || t < oldest) {
			oldest = t
		}
	}
	l.oldestOpen.Store(oldest)
}

// isOpen reports whether tx's hold may be on disk.
func (l *ledger) isOpen(tx string) bool {
	_, ok := l.open[tx]
	return ok
}

// retry runs on each tick: a pending recovery, records not yet on disk, and
// a journal that failed, until they work.
func (l *ledger) retry() {
	if l.recovery.Load() {
		if l.f != nil {
			l.f.Close()
			l.f = nil
		}
		if err := l.recover(); err != nil {
			l.fail(fmt.Errorf("recovering: %w", err))
			return
		}
		l.recovery.Store(false)
		log.Printf("ledger: recovered")
	}
	if l.failing.Load() || len(l.pending) > 0 || len(l.closeQ) > 0 {
		l.process(nil) // an empty write still reopens and syncs the journal
	}
}

// Close writes what is queued and stops the writer. Sends after it are
// refused, never a panic: the channel itself stays open.
func (l *ledger) Close() {
	if l == nil {
		return
	}
	l.once.Do(func() { close(l.quit) })
	<-l.stopped
}

// failingNow reports whether holds can't be taken (priced work waits): the
// journal failing, a recovery pending, the usage file not taking priced
// records, or the writer stuck in a batch (stalled).
func (l *ledger) failingNow() bool {
	return l != nil && (l.failing.Load() || l.recovery.Load() || l.settleFailing.Load() || l.stalled())
}

// stalled reports a writer that has been in one batch (a write, a sync, a
// settlement) longer than a hold may wait: holds queued now wouldn't be
// answered in time, and each would leave a withdrawal behind. New priced
// work is refused, and readiness says so, until the batch returns.
func (l *ledger) stalled() bool {
	since := l.busySince.Load()
	if since == 0 || time.Since(time.Unix(0, since)) <= ledgerWait {
		return false
	}
	if !l.stallNoted.Swap(true) {
		log.Printf("ledger: the writer has been stuck for over %s (a write or sync that doesn't return); priced models aren't served until it makes progress", ledgerWait)
	}
	return true
}

// ledgerHealth is the ledger's part of /admin/status storage.
type ledgerHealth struct {
	Failing          bool    `json:"failing,omitempty"`
	Stalled          bool    `json:"stalled,omitempty"`      // the writer is stuck in one batch past ledgerWait (stalled)
	StalledSecs      float64 `json:"stalled_secs,omitempty"` // how long its current batch has run, while stalled
	RecoveryPending  bool    `json:"recovery_pending,omitempty"`
	SettleFailing    bool    `json:"settle_failing,omitempty"` // the usage file isn't taking priced records
	SettlePending    int64   `json:"settle_pending,omitempty"`
	SettleOldestSecs float64 `json:"settle_oldest_secs,omitempty"`
	Open             int64   `json:"open_holds"`
	OldestOpenSecs   float64 `json:"oldest_open_secs,omitempty"` // the oldest hold still open: a long one is a stuck request, or a settlement that went astray
	JournalBytes     int64   `json:"journal_bytes,omitempty"`
	CompactSecs      float64 `json:"compact_secs,omitempty"` // how long the last checkpoint took (priced admissions wait for it)
	CorruptLines     int64   `json:"corrupt_lines,omitempty"`
	SettleDeferred   int64   `json:"settle_deferred,omitempty"` // settlements the full queue couldn't take: recorded the usual way, their holds open until the next start
	Errors           int64   `json:"errors,omitempty"`
	LastError        string  `json:"last_error,omitempty"`
}

func (l *ledger) health() ledgerHealth {
	if l == nil {
		return ledgerHealth{}
	}
	h := ledgerHealth{Failing: l.failing.Load(), RecoveryPending: l.recovery.Load(), SettleFailing: l.settleFailing.Load(),
		SettlePending: l.pendingN.Load(), Open: l.openN.Load(), CorruptLines: l.corrupt.Load(), Errors: l.errs.Load(),
		SettleDeferred: l.deferred.Load()}
	if l.stalled() {
		h.Stalled = true
		h.StalledSecs = time.Since(time.Unix(0, l.busySince.Load())).Seconds()
	}
	h.JournalBytes = l.journalBytes.Load()
	h.CompactSecs = time.Duration(l.compactNs.Load()).Seconds()
	if t := l.oldestOpen.Load(); t > 0 {
		h.OldestOpenSecs = time.Since(time.Unix(0, t)).Seconds()
	}
	if since := l.pendingSince.Load(); since > 0 {
		h.SettleOldestSecs = time.Since(time.Unix(0, since)).Seconds()
	}
	if p := l.lastErr.Load(); p != nil {
		h.LastError = *p
	}
	return h
}

// recordedTx reports which open holds have a usage record: looked for by tx
// in the month file of each hold's own start (a record is filed by its
// start, which the hold carries). A record stands for a hold only if replay
// can count it (it decodes whole, as loadFileWith reads it) and it is the
// hold's key's: a row that merely mentions the tx (a damaged or restored
// file) doesn't free the hold, which is then charged. A file that can't be
// read is an error, not "no records": recovery then waits rather than
// charging twice.
func (u *Usage) recordedTx(open map[string]ledgerEntry) (map[string]bool, error) {
	found := map[string]bool{}
	months := map[string]bool{}
	for _, e := range open {
		months[e.Time.UTC().Format("2006-01")] = true
	}
	unusable := 0
	for m := range months {
		_, err := eachLineReverse(filepath.Join(u.dir, "usage-"+m+".jsonl"), maxRecordBytes, func(line []byte) bool {
			if !bytes.Contains(line, []byte(`"tx"`)) {
				return true
			}
			var id struct {
				Tx string `json:"tx"`
			}
			if json.Unmarshal(line, &id) != nil {
				return true
			}
			e, ok := open[id.Tx]
			if !ok {
				return true
			}
			var r Record
			if json.Unmarshal(line, &r) != nil || r.KeyID != e.KeyID {
				unusable++
				return true
			}
			found[id.Tx] = true
			return true
		})
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("usage-%s.jsonl: %w", m, err)
		}
	}
	if unusable > 0 {
		log.Printf("ledger: %d usage row(s) name an open hold's transaction but can't stand for it (unreadable, or another key's): those holds are charged", unusable)
	}
	return found, nil
}
