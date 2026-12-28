//go:build !unix && !windows

package main

import (
	"fmt"
	"runtime"
)

// errNoFileLock: where the OS has no file lock the standard library can reach
// (Plan 9, WebAssembly), the router can't make sure it has its data
// directory (and keys.json) to itself, which its store relies on. It refuses
// to start, and the CLI to change keys, rather than run without.
var errNoFileLock = fmt.Errorf("file locking isn't supported on %s: the router can't make sure it has its data directory to itself here (run it on Linux, macOS or Windows)", runtime.GOOS)

func lockFile(string) (func(), error) { return nil, errNoFileLock }

func tryLockFile(string) (func(), error) { return nil, errNoFileLock }
