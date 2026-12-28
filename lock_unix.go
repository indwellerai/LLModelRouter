//go:build unix

package main

import (
	"errors"
	"os"
	"syscall"
)

// lockFile takes an exclusive advisory lock on path (created if missing), so
// the CLI and a running server don't interleave read-modify-write cycles on
// the same store. The returned func releases it.
func lockFile(path string) (func(), error) { return flockPath(path, syscall.LOCK_EX) }

// tryLockFile is lockFile that fails at once (errLocked) when another
// process holds the lock, instead of waiting for it.
func tryLockFile(path string) (func(), error) {
	unlock, err := flockPath(path, syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil, errLocked
	}
	return unlock, err
}

func flockPath(path string, how int) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), how); err != nil {
		f.Close()
		return nil, err
	}
	return func() {
		syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}, nil
}
