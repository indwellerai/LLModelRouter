package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// asyncWriter is the process's log output when serving: a write is queued
// and returns at once, and one goroutine copies the queue to stderr. A slow
// or stuck log consumer (a stalled collector, a full pipe) then can't hold
// up the requests and health checks that log, which the standard logger
// would (it writes under a lock). When the queue is full, lines are
// dropped and counted (llmodelrouter_log_dropped_total).
type asyncWriter struct {
	ch        chan logItem
	done      chan struct{} // closed by close: the worker stops
	stopped   chan struct{} // closed when the worker has returned
	stop      sync.Once
	out       io.Writer
	dropped   atomic.Int64
	writeErrs atomic.Int64 // the output failed or wrote short (the line is lost)
}

// logItem is a line to write, or (ack set) a flush barrier: everything
// queued before it has been written once ack is closed.
type logItem struct {
	line []byte
	ack  chan struct{}
}

// safeLog is what the standard logger writes to when serving, in front of
// procLog. The router's own lines are already safe (errors classed or
// masked where they are made), but the standard library logs through the
// same logger, and one of its lines quotes what a peer sent: net/http's
// "Unsolicited response received on idle HTTP channel starting with …",
// bytes a backend sent after a complete answer, which can echo the key it
// was given or the prompt. That line keeps its first words only (libLines).
// And every line has the backend credentials masked (the strong ones, as in
// answers: maskable), whatever wrote it.
type safeLog struct {
	next io.Writer
	mu   sync.Mutex
	// known: every credential remembered, by the learn round it was last in
	// a config (the current config's are in the latest round).
	known   map[string]uint64
	round   uint64
	secrets atomic.Pointer[logSecrets] // the same, for Write (no lock)
}

// logSecret is a credential with its written forms, built once (learn).
type logSecret struct {
	s     string
	forms [][]byte
}

// logSecrets is what Write masks: the credentials, and every form of each
// indexed by its first four bytes (every form is at least 4 bytes: shorter
// keys are never masked), so a line is scanned once whatever the number of
// credentials (before, each credential's forms were searched
// in turn: 21.5 µs a clean line at 1,024 credentials).
type logSecrets struct {
	list     []logSecret
	byPrefix map[uint32][]formRef
	// first2: the forms' first two bytes, a filter checked before the map.
	first2 [1 << 16 / 64]uint64
}

// formRef is one written form of list[secret].
type formRef struct {
	secret int
	form   []byte
}

func newLogSecrets(keys []string) *logSecrets {
	ls := &logSecrets{byPrefix: map[uint32][]formRef{}}
	for _, k := range keys {
		if len(k) < 4 {
			continue
		}
		i := len(ls.list)
		ls.list = append(ls.list, logSecret{s: k})
		for _, f := range secretForms(k) {
			b := []byte(f)
			ls.list[i].forms = append(ls.list[i].forms, b)
			p := binary.LittleEndian.Uint32(b)
			ls.byPrefix[p] = append(ls.byPrefix[p], formRef{i, b})
			two := uint16(p)
			ls.first2[two/64] |= 1 << (two % 64)
		}
	}
	return ls
}

// holding calls fn with each credential one of whose forms is in line.
func (ls *logSecrets) holding(line []byte, fn func(i int)) {
	var seen uint64 // the first 64 credentials found (more: fn dedups by masking twice harmlessly)
	for i := 0; i+4 <= len(line); i++ {
		two := binary.LittleEndian.Uint16(line[i:])
		if ls.first2[two/64]&(1<<(two%64)) == 0 {
			continue
		}
		for _, r := range ls.byPrefix[binary.LittleEndian.Uint32(line[i:])] {
			if bytes.HasPrefix(line[i:], r.form) {
				if r.secret < 64 {
					if seen&(1<<r.secret) != 0 {
						continue
					}
					seen |= 1 << r.secret
				}
				fn(r.secret)
			}
		}
	}
}

// maxLogSecrets bounds the credentials remembered for masking beyond the
// current config's: those of configs since replaced (requests may still use
// them). Past it, the ones replaced longest ago are forgotten, and the log
// says so; the current config's are always masked, however many (before, past it no new credential went in, current ones included).
const maxLogSecrets = 1024

// libLines are standard-library log lines that quote peer bytes: kept as
// their opening words and what they mean, without the bytes. (net/http's
// other lines, and HTTP/2's outside GODEBUG=http2debug, name types and
// states, never content.)
var libLines = [][2][]byte{
	{[]byte("Unsolicited response received on idle HTTP channel"), []byte("Unsolicited response received on idle HTTP channel (a backend sent bytes after a complete answer; not logged)")},
}

// procSafe is the serving process's safeLog (nil before serve, and in tests).
var procSafe *safeLog

func newSafeLog(next io.Writer) *safeLog {
	l := &safeLog{next: next, known: map[string]uint64{}}
	l.secrets.Store(newLogSecrets(nil))
	return l
}

// learn adds cfg's backend credentials (the maskable ones) to what's masked,
// as the current ones.
func (l *safeLog) learn(cfg *Config) {
	forgot := l.learnLocked(cfg)
	if forgot > 0 {
		// After the lock: this line goes through Write too.
		log.Printf("log masking: %d credentials of replaced configs are no longer masked in the log (more than %d remembered)", forgot, maxLogSecrets)
	}
}

func (l *safeLog) learnLocked(cfg *Config) (forgot int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.round++
	changed := false
	for _, m := range cfg.Models {
		for _, b := range m.Backends {
			if k := maskable(b.APIKey); k != "" {
				if _, ok := l.known[k]; !ok {
					changed = true
				}
				l.known[k] = l.round
			}
		}
	}
	if len(l.known) > maxLogSecrets {
		// Forget the retired ones replaced longest ago (never a current one).
		var retired []string
		for k, r := range l.known {
			if r < l.round {
				retired = append(retired, k)
			}
		}
		sort.Slice(retired, func(i, j int) bool { return l.known[retired[i]] < l.known[retired[j]] })
		for _, k := range retired {
			if len(l.known) <= maxLogSecrets {
				break
			}
			delete(l.known, k)
			forgot++
		}
		changed = changed || forgot > 0
	}
	if changed {
		keys := make([]string, 0, len(l.known))
		for k := range l.known {
			keys = append(keys, k)
		}
		l.secrets.Store(newLogSecrets(keys))
	}
	return forgot
}

func (l *safeLog) Write(p []byte) (int, error) {
	line := p
	for _, c := range libLines {
		// At the start of the message: after the logger's date and time.
		if i := bytes.Index(line, c[0]); i >= 0 && i <= 32 {
			line = append(append(bytes.Clone(line[:i]), c[1]...), '\n')
			break
		}
	}
	if ls := l.secrets.Load(); len(ls.list) > 0 {
		// What maskText does. A line with a \u00XX escape (rare) may hold a
		// credential in a spelling the forms don't cover: each is checked by
		// decoding (maskBytes). Otherwise one scan finds the credentials whose
		// forms it holds, and only those are masked; a clean line is untouched.
		if asciiEscape.Match(line) {
			for _, s := range ls.list {
				line = maskBytes(line, s.s) // new bytes when it masks: it never writes into line
			}
		} else {
			orig := line
			ls.holding(orig, func(i int) { line = maskBytes(line, ls.list[i].s) })
		}
	}
	if _, err := l.next.Write(line); err != nil {
		return 0, err
	}
	return len(p), nil
}

// logQueue is how many lines may wait for a slow log consumer.
const logQueue = 4096

// procLog is the serving process's log writer (nil before serve, and in tests).
var procLog *asyncWriter

func newAsyncWriter(out io.Writer) *asyncWriter {
	a := &asyncWriter{ch: make(chan logItem, logQueue), done: make(chan struct{}), stopped: make(chan struct{}), out: out}
	go func() {
		defer close(a.stopped)
		for {
			var it logItem
			select {
			case <-a.done:
				return
			case it = <-a.ch:
			}
			if it.ack != nil {
				close(it.ack)
				continue
			}
			// Errors can't be logged (that's this output): they're counted.
			if n, err := a.out.Write(it.line); err != nil || n < len(it.line) {
				a.writeErrs.Add(1)
			}
		}
	}()
	return a
}

// close stops the worker and waits up to d for it to return (it may be in a
// write to a stuck output; then it's left, and reports false). Lines not yet
// written are dropped: flush first. Writes after close are dropped too.
func (a *asyncWriter) close(d time.Duration) bool {
	a.stop.Do(func() { close(a.done) })
	select {
	case <-a.stopped:
		return true
	case <-time.After(d):
		return false
	}
}

func (a *asyncWriter) Write(p []byte) (int, error) {
	select {
	case <-a.done:
		a.dropped.Add(1) // closed
		return len(p), nil
	default:
	}
	select {
	case a.ch <- logItem{line: append([]byte(nil), p...)}: // the logger reuses p
	default:
		a.dropped.Add(1)
	}
	return len(p), nil
}

// flush waits up to d for the lines queued so far to be written (shutdown,
// tests). Lines written meanwhile may or may not be included.
func (a *asyncWriter) flush(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	ack := make(chan struct{})
	select {
	case a.ch <- logItem{ack: ack}:
	case <-t.C:
		return false
	}
	select {
	case <-ack:
		return true
	case <-t.C:
		return false
	}
}

// logDropped is how many log lines have been dropped, and how many the
// output failed to take (0 when not serving).
func logDropped() (dropped, failed int64) {
	if procLog == nil {
		return 0, 0
	}
	return procLog.dropped.Load(), procLog.writeErrs.Load()
}

// logRecord writes the one-line summary of a finished request: plain text,
// or a JSON object with log_format "json" (for log pipelines). Values a
// client chose (model names) are quoted, so they can't forge lines.
func logRecord(r *Record, format string) {
	if format == "json" {
		// A bare JSON object per line (its own "ts"), so log pipelines can
		// parse it; the standard prefix would break that.
		fmt.Fprintln(log.Writer(), formatRecord(r, format))
		return
	}
	log.Print(formatRecord(r, format))
}

func formatRecord(r *Record, format string) string {
	if format == "json" {
		v := map[string]any{"ts": time.Now().UTC().Format(time.RFC3339Nano), "msg": "request", "id": r.ID, "user": r.User, "endpoint": r.Endpoint, "model": r.Model,
			"backend": r.Backend, "status": r.Status, "latency_ms": r.LatencyMs, "prompt_tokens": r.PromptTokens,
			"completion_tokens": r.CompletionTokens}
		for k, x := range map[string]any{"attempts": r.Attempts, "error": r.Error, "ttft_ms": r.TTFTMs, "upstream_ttft_ms": r.UpstreamTTFTMs, "attempt_ttft_ms": r.AttemptTTFTMs, "queue_ms": r.QueueMs,
			"header_ms": r.HeaderMs, "upstream_id": r.UpstreamID, "estimated": r.Estimated, "tokens_unknown": r.TokensUnknown,
			"uncounted_attempts": r.Uncounted, "served_by": r.ServedBy, "trace_id": r.TraceID,
			"fail": r.Fail, "missing_choices": r.MissingChoices, "null_finish": r.NullFinish, "missing_finish": r.MissingFinish, "withheld_chars": r.WithheldChars,
			"tokenized": r.Tokenized, "tokenize_failed": r.TokenizeFailed, "tokenize_failures": r.TokenizeFailures, "tokenize_skipped": r.TokenizeSkipped} {
			switch y := x.(type) {
			case int:
				if y != 0 {
					v[k] = y
				}
			case int64:
				if y != 0 {
					v[k] = y
				}
			case string:
				if y != "" {
					v[k] = truncate(y, 200)
				}
			case bool:
				if y {
					v[k] = y
				}
			}
		}
		b, _ := json.Marshal(v)
		return string(b)
	}
	msg := fmt.Sprintf("%s %s %s %q -> %s %d %dms tokens=%d/%d", r.ID, r.User, r.Endpoint, r.Model, r.Backend, r.Status, r.LatencyMs, r.PromptTokens, r.CompletionTokens)
	if r.Attempts > 1 {
		msg += fmt.Sprintf(" attempts=%d", r.Attempts)
	}
	if r.Error != "" {
		msg += " err=" + strconv.Quote(truncate(r.Error, 120))
	}
	if r.Fail == failPartial {
		// A 200 with no error text: nothing else on the line says it.
		if r.MissingChoices > 0 || !(r.NullFinish || r.MissingFinish) {
			msg += fmt.Sprintf(" partial=-%d", r.MissingChoices)
		}
		if r.NullFinish {
			msg += " partial=finish_null"
		}
		if r.MissingFinish {
			msg += " partial=finish_missing"
		}
	}
	if r.WithheldChars > 0 {
		// Text cut by older builds (withheld_text); records since
		// have none.
		msg += fmt.Sprintf(" withheld=%d", r.WithheldChars)
	}
	if r.Tokenized > 0 {
		msg += fmt.Sprintf(" tokenized=%d", r.Tokenized)
		if r.TokenizeFailures > 1 {
			msg += fmt.Sprintf(" tokenize_failed=%d", r.TokenizeFailures)
		} else if r.TokenizeFailed {
			msg += " tokenize_failed"
		}
	}
	if r.TokenizeSkipped {
		msg += " tokenize_skipped"
	}
	if r.TraceID != "" {
		msg += " trace=" + r.TraceID
	}
	return msg
}
