package main

import (
	"os"
	"testing"
	"time"
)

// TestMain runs the package's tests with require_limits off when unset: most
// of their configs predate the current default and leave GPU limits out on
// purpose. Tests of the default itself set requireLimitsDefault back
// (TestA38RequireLimitsDefault, TestAudit76ProductionLimits); new fixtures
// should be complete configs, or say "require_limits": false.
//
// /ready isn't cached either (readyFor): many tests change a backend and
// read /ready again at once. TestAudit125ReadyCached tests the cache.
func TestMain(m *testing.M) {
	requireLimitsDefault = false
	readyFor = 0
	os.Exit(m.Run())
}

// fullWindow is the window as full records, for tests that check what was
// recorded (Usage.Window gives the advisor's compact view).
func (u *Usage) fullWindow() []Record {
	u.mu.RLock()
	defer u.mu.RUnlock()
	cut := time.Now().Add(-windowSpan)
	var out []Record
	for _, c := range u.window.chunks {
		for i := range c {
			if c[i].Time.After(cut) {
				out = append(out, c[i])
			}
		}
	}
	return out
}
