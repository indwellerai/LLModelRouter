package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// storageError is a failure to read or write the router's own files (a full
// or read-only disk, a lock, a damaged file): the server's fault, not the
// request's, so the admin API answers it 500, not 400 or 404.
type storageError struct{ err error }

func (e *storageError) Error() string { return e.err.Error() }
func (e *storageError) Unwrap() error { return e.err }

// storageErr wraps err (nil stays nil).
func storageErr(err error) error {
	if err == nil {
		return nil
	}
	return &storageError{err}
}

// isStorageErr reports whether err is (or wraps) a storageError.
func isStorageErr(err error) bool {
	var se *storageError
	return errors.As(err, &se)
}

// unchanged reports whether a watched file still holds what was loaded from
// it. A different modification time means it changed. The same time isn't
// proof: Linux stamps files with a coarse clock (one tick, ~4 ms), and cp -p,
// rsync -t or a restore keep the old time on new content. So the content is
// compared too (the files watched are small).
func unchanged(path string, mtime, seen time.Time, sum [32]byte) bool {
	if !mtime.Equal(seen) {
		return false
	}
	data, err := os.ReadFile(path)
	return err == nil && sha256.Sum256(data) == sum
}

// atomicWrite replaces path with data: a uniquely named temp file in the same
// directory, synced, then renamed over the target. Concurrent writers never
// share a temp file, and readers see either the old or the new content. The
// directory is synced after the rename so the replacement survives power loss.
//
// A directory sync that fails is owed: retried before the next replacement
// in that directory and by housekeeping (retryOwedDirSyncs) until it works.
// atomicWrite then still reports success (the new content is in place);
// atomicWriteDurable reports errNotDurable, for changes whose caller must
// say a power loss could still undo them (keys, sessions).
func atomicWrite(path string, data []byte, mode os.FileMode) error {
	if err := atomicWriteDurable(path, data, mode); err != nil && !errors.Is(err, errNotDurable) {
		return err
	}
	return nil
}

// errNotDurable: the file was replaced (the change is in effect), but its
// directory couldn't be synced yet, so a power loss could undo it.
var errNotDurable = errors.New("saved, but not yet safe from a power loss (the directory sync failed; retried)")

// notDurableWarning is what an admin answer says about such a change.
const notDurableWarning = "The change is saved and in effect, but the data directory couldn't be synced to disk: a power loss before the router's retry succeeds (see /admin/status storage.dir_syncs_owed) could undo it."

func atomicWriteDurable(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	retryOwedDir(dir) // an earlier replacement here first: its sync covers this one too
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp) // no-op after a successful rename
	if err := f.Chmod(mode); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// The rename, its directory's sync and the debt that sync settles are
	// one step per directory (dirLock): a success clears only a debt for
	// renames before it, never one a rename after its sync left owed.
	mu := dirLock(dir)
	mu.Lock()
	defer mu.Unlock()
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil && !syncUnsupported(err) {
		// The new content is in place, but whether the rename survives a
		// power loss isn't certain: said, counted (storage health) and
		// owed, not a failed write.
		dirSyncErrs.Add(1)
		owedDirSyncs.Store(dir, true)
		log.Printf("storage: %s was replaced, but syncing %s failed: %v (the change may not survive a power loss; retried)", filepath.Base(path), dir, err)
		return fmt.Errorf("%w: %v", errNotDurable, err)
	}
	owedDirSyncs.Delete(dir)
	return nil
}

// owedDirSyncs: directories a replacement was renamed into whose sync
// failed, until one succeeds.
var owedDirSyncs sync.Map

// dirLocks orders, per directory, each change of its entries that is
// promised durable (a rename, a file created for appending) with the sync
// that makes it so and the debt that sync settles. Without it, a sync that
// succeeded, then a rename whose own sync failed (owed), then the first
// one's clearing of the debt would forget the second: no retry, no
// dir_syncs_owed, and a power loss could undo it.
var dirLocks sync.Map

func dirLock(dir string) *sync.Mutex {
	if mu, ok := dirLocks.Load(dir); ok {
		return mu.(*sync.Mutex)
	}
	mu, _ := dirLocks.LoadOrStore(dir, new(sync.Mutex))
	return mu.(*sync.Mutex)
}

// retryOwedDir syncs dir if a sync of it is owed. A directory that is gone
// owes nothing any more.
func retryOwedDir(dir string) {
	if _, ok := owedDirSyncs.Load(dir); !ok {
		return
	}
	mu := dirLock(dir)
	mu.Lock()
	defer mu.Unlock()
	switch err := syncDirDurable(dir); {
	case err == nil:
		owedDirSyncs.Delete(dir)
		log.Printf("storage: %s synced: earlier changes there are safe from a power loss now", dir)
	case errors.Is(err, os.ErrNotExist):
		owedDirSyncs.Delete(dir)
	}
}

// dirSyncOwedFor reports whether dir is still owed a sync.
func dirSyncOwedFor(dir string) bool {
	_, ok := owedDirSyncs.Load(dir)
	return ok
}

// retryOwedDirSyncs retries every owed directory sync (housekeeping).
func retryOwedDirSyncs() {
	owedDirSyncs.Range(func(k, _ any) bool {
		retryOwedDir(k.(string))
		return true
	})
}

// dirSyncsOwed counts the directories still owed a sync.
func dirSyncsOwed() int64 {
	n := int64(0)
	owedDirSyncs.Range(func(_, _ any) bool { n++; return true })
	return n
}

// dirSyncErrs counts directory syncs after a rename that failed (not those a
// platform doesn't support).
var dirSyncErrs atomic.Int64

// syncDir syncs a directory (a var for tests).
var syncDir = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// openAppendDurable is openAppendRepaired for files whose records are
// promised to be on disk (the ledger, usage files): a file it creates has
// its directory synced too, since a synced file whose name the directory
// hasn't kept is lost on a power cut with everything in it.
// A file whose directory sync failed is still there when it is opened
// again, so it is remembered until a sync of its directory succeeds; and a
// file replaced in a directory still owed a sync (atomicWriteDurable's
// errNotDurable: a checkpoint) may not keep its name either. Either way,
// nothing is appended (and acknowledged) until the directory is synced.
func openAppendDurable(path string) (*os.File, bool, error) {
	_, statErr := os.Stat(path)
	f, repaired, err := openAppendRepaired(path)
	if err != nil {
		return nil, false, err
	}
	if err := settleDirDebt(path, errors.Is(statErr, os.ErrNotExist)); err != nil {
		f.Close()
		return nil, false, err
	}
	return f, repaired, nil
}

// settleDirDebt syncs path's directory if path is new (created), or a sync
// is owed for it or its directory, and clears those debts once one works.
// A failure is owed for path, and returned: what was written to it isn't
// durable yet.
func settleDirDebt(path string, created bool) error {
	dir := filepath.Dir(path)
	if !created && !dirSyncOwed(path) && !dirSyncOwedFor(dir) {
		return nil
	}
	mu := dirLock(dir) // the sync and the debts it settles, as one step (dirLocks)
	mu.Lock()
	defer mu.Unlock()
	if err := syncDirDurable(dir); err != nil {
		owedDirs.Store(path, true)
		return err
	}
	owedDirs.Delete(path)
	owedDirSyncs.Delete(dir)
	return nil
}

// owedDirs holds the files openAppendDurable created whose directory sync
// hasn't succeeded yet.
var owedDirs sync.Map

func dirSyncOwed(path string) bool {
	_, ok := owedDirs.Load(path)
	return ok
}

// syncDirDurable syncs a directory for a durability promise: an error is
// one, unless the platform doesn't do directory syncs.
func syncDirDurable(dir string) error {
	if err := syncDir(dir); err != nil && !syncUnsupported(err) {
		return fmt.Errorf("syncing directory %s: %w", dir, err)
	}
	return nil
}

// syncUnsupported reports a directory sync the platform or filesystem doesn't
// do (Windows, some network filesystems): nothing to worry about.
func syncUnsupported(err error) bool {
	return runtime.GOOS == "windows" || errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EBADF)
}

// eachLine calls fn with every line of r (without the newline). Lines longer
// than max are skipped and counted rather than ending the read, so one bad
// record can't hide the rest of a file or stop the router from starting.
func eachLine(r io.Reader, max int, fn func(line []byte)) (skipped int, err error) {
	return eachLineUntil(r, max, func(line []byte) bool { fn(line); return true })
}

// eachLineUntil is eachLine, stopping (with a nil error) as soon as fn
// returns false: the rest of r isn't read.
func eachLineUntil(r io.Reader, max int, fn func(line []byte) bool) (skipped int, err error) {
	br := bufio.NewReaderSize(r, 64<<10)
	var buf []byte
	over := false
	for {
		chunk, err := br.ReadSlice('\n')
		if !over {
			if len(buf)+len(chunk) > max+1 { // +1: the newline
				over, buf = true, buf[:0]
			} else {
				buf = append(buf, chunk...)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if over {
			skipped++
		} else if line := trimEOL(buf); len(line) > 0 && !fn(line) {
			return skipped, nil
		}
		buf, over = buf[:0], false
		if err == io.EOF {
			return skipped, nil
		}
		if err != nil {
			return skipped, err
		}
	}
}

// readBoundedLine reads one line from br (with its newline, if it had one),
// keeping at most max bytes of it: the rest of a longer line is read and
// dropped (over), so a corrupt file can't make the reader hold it all. torn:
// the line ended at EOF without a newline (a write cut off). err is io.EOF
// after the last line.
func readBoundedLine(br *bufio.Reader, max int) (line []byte, over, torn bool, err error) {
	for {
		chunk, rerr := br.ReadSlice('\n')
		if !over {
			if len(line)+len(chunk) > max {
				over, line = true, nil
			} else {
				line = append(line, chunk...)
			}
		}
		if errors.Is(rerr, bufio.ErrBufferFull) {
			continue
		}
		if rerr == io.EOF {
			// Whatever this line held, not just the last read: one that
			// filled the buffer exactly ends with an empty chunk.
			torn = len(line) > 0 || over
			if !torn {
				return nil, false, false, io.EOF
			}
			return line, over, torn, nil
		}
		return line, over, false, rerr
	}
}

func trimEOL(b []byte) []byte {
	if n := len(b); n > 0 && b[n-1] == '\n' {
		b = b[:n-1]
	}
	if n := len(b); n > 0 && b[n-1] == '\r' {
		b = b[:n-1]
	}
	return b
}

// gate bounds how many goroutines of one kind run at once.
type gate chan struct{}

func newGate(n int) gate { return make(gate, n) }

func (g gate) enter() { g <- struct{}{} }
func (g gate) leave() { <-g }

// enterWithin waits for room until ctx ends or d passes; false if none came.
func (g gate) enterWithin(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case g <- struct{}{}:
		return true
	case <-ctx.Done():
	case <-t.C:
	}
	return false
}

func (g gate) tryEnter() bool {
	select {
	case g <- struct{}{}:
		return true
	default:
		return false
	}
}

// bgTracker counts the server's background goroutines (watchers, health
// checks, discovery, alerts) so shutdown can wait for them before closing the
// stores and the log. Once closed it starts nothing more: a goroutine that
// would start during shutdown is skipped, which a WaitGroup can't express
// (Add while Wait is running is a misuse).
type bgTracker struct {
	mu     sync.Mutex
	n      int
	closed bool
	idle   chan struct{} // closed when n drops to 0 after close
}

// goBG runs fn in a tracked goroutine; false (and nothing run) after close.
func (t *bgTracker) goBG(fn func()) bool {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	t.n++
	t.mu.Unlock()
	go func() {
		defer t.done()
		fn()
	}()
	return true
}

func (t *bgTracker) done() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.n--; t.n == 0 && t.idle != nil {
		close(t.idle)
		t.idle = nil
	}
}

// close stops new goroutines and waits up to d for the running ones.
func (t *bgTracker) close(d time.Duration) bool {
	t.mu.Lock()
	t.closed = true
	if t.n == 0 {
		t.mu.Unlock()
		return true
	}
	if t.idle == nil {
		t.idle = make(chan struct{})
	}
	idle := t.idle
	t.mu.Unlock()
	select {
	case <-idle:
		return true
	case <-time.After(d):
		return false
	}
}

// errLocked: another process holds a lock tryLockFile asked for.
var errLocked = errors.New("locked by another process")

// chmodFile changes an open file's permissions (a var: tests make it fail).
var chmodFile = func(f *os.File, mode os.FileMode) error { return f.Chmod(mode) }

// openAppendRepaired opens a JSONL file for appending (created 0600). If the
// file ends in a partial line (a write cut off by a crash or a full disk), a
// newline is added first so the next record starts on its own line instead
// of being glued to the fragment and lost with it; repaired says so (the
// fragment's record is lost).
func openAppendRepaired(path string) (f *os.File, repaired bool, err error) {
	f, err = os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, false, err
	}
	// Files from earlier builds were created world-readable. One whose mode
	// can't be fixed (another owner, a filesystem that refuses) isn't
	// appended to while others can read it: a storage error, reported.
	if cerr := chmodFile(f, 0o600); cerr != nil {
		if st, err := f.Stat(); err != nil || st.Mode().Perm()&0o077 != 0 {
			f.Close()
			return nil, false, fmt.Errorf("%s is readable by others and its permissions can't be fixed: %w", path, cerr)
		}
	}
	if st, err := f.Stat(); err == nil && st.Size() > 0 {
		last := make([]byte, 1)
		if _, err := f.ReadAt(last, st.Size()-1); err == nil && last[0] != '\n' {
			if _, err := f.Write([]byte{'\n'}); err != nil {
				f.Close()
				return nil, false, err
			}
			repaired = true
		}
	}
	return f, repaired, nil
}
