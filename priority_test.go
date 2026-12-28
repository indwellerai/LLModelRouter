package main

import (
	"strings"
	"sync"
	"testing"
	"time"
)

// TestPriorityHead checks the order a busy server's slots go out in:
// interactive tickets first (FIFO among them), batch after batchEvery
// interactive slots in a row, and plain FIFO when no batch key waits.
func TestPriorityHead(t *testing.T) {
	wake := make(chan struct{}, 1)
	add := func(p *pool, tk uint64, batch bool) {
		t.Helper()
		if !p.hold(tk, 0, false) {
			t.Fatalf("ticket %d not queued", tk)
		}
		p.wakeOn(tk, wake, batch)
	}
	serve := func(p *pool, tk uint64) {
		t.Helper()
		if !p.mayTake(tk) {
			h, _ := p.headLocked()
			t.Fatalf("ticket %d should be next, head is %d", tk, h)
		}
		p.served(tk)
		p.dequeue(tk)
	}

	// No batch keys: the oldest first, as before.
	fifo := &pool{}
	for tk := uint64(1); tk <= 3; tk++ {
		add(fifo, tk, false)
	}
	for tk := uint64(1); tk <= 3; tk++ {
		serve(fifo, tk)
	}

	// Batch ticket 1 arrived first; interactive 2..7 after it.
	p := &pool{}
	add(p, 1, true)
	for tk := uint64(2); tk <= 7; tk++ {
		add(p, tk, false)
	}
	if p.mayTake(1) {
		t.Fatal("batch went before waiting interactive work")
	}
	for tk := uint64(2); tk < 2+batchEvery; tk++ {
		serve(p, tk)
	}
	serve(p, 1) // its guaranteed share, after batchEvery interactive slots
	serve(p, 6)
	serve(p, 7)
	if _, ok := p.headLocked(); ok || len(p.batch) != 0 {
		t.Fatalf("queue not empty: %v, batch %v", p.queue, p.batch)
	}

	// Only batch work waiting: FIFO among it, no debt left behind.
	b := &pool{}
	add(b, 10, true)
	add(b, 11, true)
	serve(b, 10)
	serve(b, 11)
	if b.batchSkips != 0 {
		t.Fatalf("batchSkips %d", b.batchSkips)
	}
}

// TestPriorityThroughRouter: a batch key floods a one-slot server, then an
// interactive request arrives. It is served next, not after the batch
// backlog, and the wait is recorded by class.
func TestPriorityThroughRouter(t *testing.T) {
	up, peak := slowUpstream(t, 120*time.Millisecond)
	e := newTestEnv(t, nil)
	writeConfig(t, e, `{"admin_key":"`+adminKey+`","queue_seconds":10,"models":[{"name":"m","backends":[{"url":"`+up.URL+`/v1","max_concurrent":1,"metrics":"off"}]}]}`)
	batchTok, _, err := e.s.keys.AddWith(Key{Name: "pipeline", Priority: "batch"})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var order []string
	done := func(who string) {
		mu.Lock()
		order = append(order, who)
		mu.Unlock()
	}
	var wg sync.WaitGroup
	const batchN = 6
	for range batchN {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp, body := e.do(t, "POST", "/v1/chat/completions", batchTok, `{"model":"m"}`); resp.StatusCode != 200 {
				t.Errorf("batch: %d %s", resp.StatusCode, body)
			}
			done("batch")
		}()
		time.Sleep(10 * time.Millisecond) // arrive in order
	}
	time.Sleep(30 * time.Millisecond) // the batch backlog is queued
	if resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"m"}`); resp.StatusCode != 200 {
		t.Fatalf("interactive: %d %s", resp.StatusCode, body)
	}
	done("interactive")
	wg.Wait()

	if peak.Load() != 1 {
		t.Fatalf("upstream saw %d at once, limit 1", peak.Load())
	}
	pos := -1
	for i, who := range order {
		if who == "interactive" {
			pos = i
		}
	}
	// FIFO would make it last (position batchN). One batch request holds the
	// slot when it arrives, so it should finish second, third at worst.
	if pos < 0 || pos > 2 {
		t.Fatalf("interactive request finished at position %d of %d: %v", pos, len(order), order)
	}

	e.waitUsage(t, "pipeline", batchN)
	_, metrics := e.do(t, "GET", "/metrics", adminKey, "")
	if !strings.Contains(metrics, `llmodelrouter_queue_class_seconds_count{class="batch"}`) ||
		!strings.Contains(metrics, `llmodelrouter_queue_class_seconds_count{class="interactive"} 1`) {
		t.Fatalf("queue wait by class missing:\n%s", grepLines(metrics, "queue_class"))
	}
}

// TestPriorityValidation: only the two classes load, from any source.
func TestPriorityValidation(t *testing.T) {
	for _, ok := range []string{"", "interactive", "batch"} {
		if err := validateLimits(&Key{Priority: ok}); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	if err := validateLimits(&Key{Priority: "urgent"}); err == nil {
		t.Error(`"urgent" accepted`)
	}
}
