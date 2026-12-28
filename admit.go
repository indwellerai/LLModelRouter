package main

import (
	"errors"
	"io"
	"sync/atomic"
)

// Router-wide admission control. Per-key and per-server limits are opt-in;
// these two are always on, so no mix of clients can make the router itself
// run out of memory or flood its backends:
//
//   - max_inflight (default 256): requests being proxied at once. Beyond it a
//     request gets 503 router_overloaded before its body is read.
//   - max_buffered_mb (default 512): bodies held in memory at once: request
//     bodies (kept for the whole request, for failover), the parsed request,
//     the payload rebuilt for each attempt, non-streamed answers (buffered
//     whole) and stream events being assembled. Whatever would go over it is
//     refused with 503 router_overloaded (in-band once a stream has started).
type admission struct {
	buffered atomic.Int64 // bytes held right now
	rejected atomic.Int64 // requests refused by either limit, since start
}

var errOverBudget = errors.New("router request-body budget exhausted")

// budgetReader reserves every byte it reads from the router's body budget;
// held counts what this request reserved, for release at its end.
type budgetReader struct {
	r     io.Reader
	adm   *admission
	limit int64
	held  int64
}

func (b *budgetReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if n > 0 {
		b.held += int64(n)
		if b.adm.buffered.Add(int64(n)) > b.limit {
			return n, errOverBudget
		}
	}
	return n, err
}

// release returns the request's reservation.
func (b *budgetReader) release() { b.adm.buffered.Add(-b.held) }

// reserve takes n bytes from the budget unless that would go over limit.
func (a *admission) reserve(n, limit int64) bool {
	if a.buffered.Add(n) > limit {
		a.buffered.Add(-n)
		return false
	}
	return true
}

// hold is a reservation that can grow and is released as a whole.
type hold struct {
	adm   *admission
	limit int64
	n     int64
}

// grow adds n bytes to the reservation, or reports false (holding nothing
// more) when the budget can't take them.
func (h *hold) grow(n int64) bool {
	if !h.adm.reserve(n, h.limit) {
		return false
	}
	h.n += n
	return true
}

// set makes the reservation exactly n bytes (growing or shrinking it), or
// reports false, unchanged, when the budget can't take the growth.
func (h *hold) set(n int64) bool {
	if n > h.n {
		return h.grow(n - h.n)
	}
	h.adm.buffered.Add(n - h.n)
	h.n = n
	return true
}

// reserve is set as an error (errOverBudget): a reader's reservation
// (sse.ReadLine).
func (h *hold) reserve(n int64) error {
	if !h.set(n) {
		return errOverBudget
	}
	return nil
}

func (h *hold) release() {
	h.adm.buffered.Add(-h.n)
	h.n = 0
}
