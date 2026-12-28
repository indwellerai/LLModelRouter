// Package sse frames Server-Sent Events as backends stream them: lines of
// bounded size (CR, LF and CRLF endings alike), the data lines that carry an
// answer, and an event's data. What the events mean is the caller's.
package sse

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

// ErrEventTooLarge is an SSE line (ReadLine) or event over its limit.
var ErrEventTooLarge = errors.New("upstream SSE event too large")

// ReadLine reads one line (ending in '\n', or the rest at EOF) of at most
// limit bytes. The returned slice is owned by the caller. With reserve, the
// line's memory is reserved before it grows (reserve is then given the
// line's capacity): an error from it ends the read, and is returned as is.
func ReadLine(br *bufio.Reader, limit int, reserve func(n int64) error) ([]byte, error) {
	var line []byte
	for {
		frag, err := br.ReadSlice('\n')
		if reserve != nil {
			if rerr := reserve(int64(max(cap(line), len(line)+len(frag)))); rerr != nil {
				return line, rerr
			}
		}
		line = append(line, frag...)
		if reserve != nil {
			if rerr := reserve(int64(cap(line))); rerr != nil {
				return line, rerr
			}
		}
		if len(line) > limit {
			return line, ErrEventTooLarge
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		return line, err
	}
}

// Lines makes every SSE line ending a "\n": the standard also allows a
// lone "\r", which a line reader waiting for "\n" would never see the end
// of. "\r\n" becomes "\n" too (a CR at the end of one read is matched with
// an LF at the start of the next).
//
// onData, when set, is called after a read that brought bytes of a data line
// ("data:..." or a bare "data"), complete or not: a large event arriving
// slowly is the backend making progress, though the line reader only sees it
// once it ends. Comments and other fields (event:, id:, database:) don't call
// it; the field name is decided once its fifth byte (or the line end) is in,
// however the reads split it. A UTF-8 BOM opening the stream (allowed, and
// stripped later by the relay) is passed on but isn't part of the first
// line's name (in earlier builds it hid that line's progress, so a slow first
// event could be cut off as stalled).
type Lines struct {
	r      io.Reader
	cr     bool // the previous byte was a CR, already written as "\n"
	onData func()
	head   [5]byte // the current line's first bytes
	hn     int
	bom    int  // bytes of an opening BOM seen so far
	begun  bool // past where an opening BOM could be
}

// NewLines reads r's lines with "\n" endings, calling onData (if set) as
// data lines arrive.
func NewLines(r io.Reader, onData func()) *Lines { return &Lines{r: r, onData: onData} }

func (s *Lines) Read(p []byte) (int, error) {
	for {
		n, err := s.r.Read(p)
		out, data := 0, false
		for _, c := range p[:n] {
			if s.cr {
				s.cr = false
				if c == '\n' {
					continue
				}
			}
			if c == '\r' {
				c, s.cr = '\n', true
			}
			p[out] = c
			out++
			if !s.begun {
				if c == BOM[s.bom] {
					if s.bom++; s.bom == len(BOM) {
						s.begun = true
					}
					continue
				}
				s.begun = true
			}
			switch {
			case c == '\n':
				// A bare "data" line is a data field too.
				data = data || (s.hn == 4 && string(s.head[:4]) == "data")
				s.hn = 0
			case s.hn < len(s.head):
				s.head[s.hn] = c
				s.hn++
				data = data || (s.hn == len(s.head) && string(s.head[:]) == "data:")
			default:
				data = data || string(s.head[:]) == "data:"
			}
		}
		if data && s.onData != nil {
			s.onData()
		}
		if out > 0 || err != nil || n == 0 {
			return out, err
		}
	}
}

// BOM may start a stream; the SSE standard says to ignore it.
var BOM = []byte("\xEF\xBB\xBF")

// IsDataLine reports whether an SSE line carries data ("data:..." or a bare
// "data"), the only field that delivers an answer. Comments (": keep-alive")
// and metadata (event:, id:, retry:, unknown fields) prove the connection,
// not progress: an "event: ping" every second must not hold off the idle
// watchdog forever.
func IsDataLine(line []byte) bool {
	l := bytes.TrimRight(line, "\r\n")
	rest, ok := bytes.CutPrefix(l, []byte("data"))
	return ok && (len(rest) == 0 || rest[0] == ':')
}

// Event returns an SSE event's name: its last event: field's value (the SSE
// rule: a later field replaces an earlier one), "" without one. A bare
// "event" line (no colon) names it "", as the standard reads it.
func Event(ev []byte) string {
	name := ""
	for line := range bytes.Lines(ev) {
		line = bytes.TrimRight(line, "\r\n")
		rest, ok := bytes.CutPrefix(line, []byte("event"))
		if !ok || (len(rest) > 0 && rest[0] != ':') {
			continue
		}
		rest, _ = bytes.CutPrefix(rest, []byte(":"))
		rest, _ = bytes.CutPrefix(rest, []byte(" "))
		name = string(rest)
	}
	return name
}

// Data returns an SSE event's data: lines joined with "\n" (the SSE
// rule for multi-line data), and whether it had any. A bare "data" line (no
// colon) is a data field with an empty value, as the SSE standard reads it
// and as IsDataLine counts it (before, it was skipped).
func Data(ev []byte) ([]byte, bool) {
	var out []byte
	found := false
	for line := range bytes.Lines(ev) {
		line = bytes.TrimRight(line, "\r\n")
		if !IsDataLine(line) {
			continue
		}
		v := line[len("data"):]
		v, _ = bytes.CutPrefix(v, []byte(":"))
		v, _ = bytes.CutPrefix(v, []byte(" "))
		if found {
			out = append(out, '\n')
		}
		out = append(out, v...)
		found = true
	}
	return out, found
}
