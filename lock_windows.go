//go:build windows

package main

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

var (
	kernel32         = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = kernel32.NewProc("LockFileEx")
	procUnlockFileEx = kernel32.NewProc("UnlockFileEx")
)

const lockfileExclusiveLock = 0x2

// lockFile takes an exclusive lock on path (created if missing) with
// LockFileEx, so the CLI and a running server don't interleave
// read-modify-write cycles on the same store. The returned func releases it.
func lockFile(path string) (func(), error) { return lockFileEx(path, lockfileExclusiveLock) }

// tryLockFile is lockFile that fails at once (errLocked) when another
// process holds the lock, instead of waiting for it.
func tryLockFile(path string) (func(), error) {
	unlock, err := lockFileEx(path, lockfileExclusiveLock|lockfileFailImmediately)
	if err != nil && errors.Is(err, syscall.Errno(33)) { // ERROR_LOCK_VIOLATION
		return nil, errLocked
	}
	return unlock, err
}

const lockfileFailImmediately = 0x1

func lockFileEx(path string, flags uintptr) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	h := f.Fd()
	ol := new(syscall.Overlapped)
	if r, _, e := procLockFileEx.Call(h, flags, 0, 1, 0, uintptr(unsafe.Pointer(ol))); r == 0 {
		f.Close()
		return nil, e
	}
	return func() {
		procUnlockFileEx.Call(h, 0, 1, 0, uintptr(unsafe.Pointer(ol)))
		f.Close()
	}, nil
}
