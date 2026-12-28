package main

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
)

// The router's own buffers are bounded (max_buffered_mb), but the process is
// more than them: parsing, HTTP buffers, the usage window and Advisor runs
// come on top. Inside a container with a memory limit, the Go runtime is told
// that limit (less a margin for what it doesn't count), so it collects
// garbage harder as memory nears it instead of being killed first.

// memLimitShare is the part of the container's limit given to the Go heap
// (the rest: thread stacks, cgo, what the kernel counts that Go doesn't).
const memLimitShare = 0.85

// cgroupMemFiles are where a container's memory limit is read: cgroup v2,
// then v1. (A var for tests.)
var cgroupMemFiles = []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"}

// containerMemLimit is the container's memory limit in bytes (0: none, or
// not in a container).
func containerMemLimit() int64 {
	for _, f := range cgroupMemFiles {
		data, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		v := strings.TrimSpace(string(data))
		if v == "max" {
			return 0
		}
		n, err := strconv.ParseInt(v, 10, 64)
		// cgroup v1 reports "no limit" as a huge number near 2^63.
		if err != nil || n <= 0 || n >= math.MaxInt64/2 {
			return 0
		}
		return n
	}
	return 0
}

// memoryPlan is the startup memory setup: the container limit, the soft
// limit given to Go (0: Go's default), and a warning when the limit looks too
// small for the config.
type memoryPlan struct {
	Container int64  `json:"container_limit_bytes,omitempty"`
	GoLimit   int64  `json:"go_limit_bytes,omitempty"`
	FromEnv   bool   `json:"from_env,omitempty"` // GOMEMLIMIT set by the operator: left alone
	Warning   string `json:"warning,omitempty"`
}

// planMemory works out the memory setup for cfg (without applying it).
// envLimit is GOMEMLIMIT as set ("" if not).
func planMemory(cfg *Config, container int64, envLimit string) memoryPlan {
	p := memoryPlan{Container: container, FromEnv: envLimit != ""}
	if container > 0 && !p.FromEnv {
		p.GoLimit = int64(float64(container) * memLimitShare)
	}
	// Bodies at max_buffered_mb, about as much again in copies and parsing,
	// and ~500 MB for the usage window, an Advisor run and the rest.
	need := 2*(int64(cfg.MaxBufferedMB)<<20) + 500<<20
	if container > 0 && container < need {
		p.Warning = fmt.Sprintf("the container's memory limit (%d MB) is under what max_buffered_mb %d needs with headroom (about %d MB: twice it, plus 500 MB): raise the limit or lower max_buffered_mb",
			container>>20, cfg.MaxBufferedMB, need>>20)
	}
	return p
}

// applyMemory sets Go's soft memory limit from the plan.
func applyMemory(p memoryPlan) {
	if p.GoLimit > 0 {
		debug.SetMemoryLimit(p.GoLimit)
	}
}

// memoryStatus is the memory part of /admin/status.
func (p memoryPlan) status() map[string]any {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	out := map[string]any{"go_sys_bytes": ms.Sys, "heap_bytes": ms.HeapAlloc}
	if p.Container > 0 {
		out["container_limit_bytes"] = p.Container
	}
	if l := debug.SetMemoryLimit(-1); l != math.MaxInt64 {
		out["go_limit_bytes"] = l
	}
	if p.Warning != "" {
		out["warning"] = p.Warning
	}
	return out
}
