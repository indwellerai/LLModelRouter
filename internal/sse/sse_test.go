package sse

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// Lines ending in CR, CRLF or LF all come out as LF, however the reads split
// them.
func TestLineEndings(t *testing.T) {
	got, _ := io.ReadAll(NewLines(iotest.OneByteReader(strings.NewReader("a\r\nb\rc\n\r\rd")), nil))
	if string(got) != "a\nb\nc\n\n\nd" {
		t.Fatalf("%q", got)
	}
}

// Only a whole "data" field name is progress: "database: ping" isn't,
// however the reads split the line.
func TestDataFieldName(t *testing.T) {
	for in, want := range map[string]int{
		"data: x\n": 1, "data\n": 1, "data:x\n": 1, "database: ping\n": 0, "dat\n": 0, "event: data\n": 0, ": data\n": 0, "datum: x\n": 0,
	} {
		var calls int
		io.ReadAll(NewLines(iotest.OneByteReader(strings.NewReader(in)), func() { calls++ }))
		if (calls > 0) != (want > 0) {
			t.Errorf("%q: onData called %d times", in, calls)
		}
	}
}

// A BOM opening the stream doesn't hide its first data line's progress, and
// doesn't make a comment count as progress.
func TestBOMDataProgress(t *testing.T) {
	for _, c := range []struct {
		wire string
		want bool
	}{
		{"data: {\"a\":1}", true},
		{"\xEF\xBB\xBFdata: {\"a\":1}", true},
		{"\xEF\xBB\xBF: keep-alive\n", false},
	} {
		calls := 0
		io.Copy(io.Discard, NewLines(iotest.OneByteReader(strings.NewReader(c.wire)), func() { calls++ }))
		if got := calls > 0; got != c.want {
			t.Fatalf("%q: progress %v (%d), want %v", c.wire, got, calls, c.want)
		}
	}
}

func TestIsDataLine(t *testing.T) {
	for line, want := range map[string]bool{"data: x": true, "data:x": true, "data": true, "data\r\n": true, "datum: x": false, "event: ping": false, ": c": false, "id: 1": false} {
		if IsDataLine([]byte(line)) != want {
			t.Errorf("IsDataLine(%q) = %v", line, !want)
		}
	}
}

// An event's data lines are joined with "\n", one space after the colon
// dropped; other fields are skipped.
func TestData(t *testing.T) {
	for in, want := range map[string]string{
		"data: a\ndata:b\r\nevent: x\ndata:  c\n\n": "a\nb\n c",
		// A bare "data" is a field with an empty value (L1).
		"data\n\n":                  "",
		"data:\n\n":                 "",
		"data: \n\n":                "",
		"data: {\"a\":1}\ndata\n\n": "{\"a\":1}\n",
		"data\r\ndata: x\r\n\r\n":   "\nx",
		"database: no\ndata: y\n\n": "y",
	} {
		if got, ok := Data([]byte(in)); string(got) != want || !ok {
			t.Errorf("%q: %q %v, want %q", in, got, ok, want)
		}
	}
	if _, ok := Data([]byte("event: x\n: c\n\n")); ok {
		t.Error("an event without data had data")
	}
}

// ReadLine stops at its limit, and reserves each line's memory before it
// grows: a reservation's error ends the read as is.
func TestReadLine(t *testing.T) {
	long := strings.Repeat("x", 100)
	if _, err := ReadLine(bufio.NewReaderSize(strings.NewReader(long+"\n"), 16), 50, nil); !errors.Is(err, ErrEventTooLarge) {
		t.Fatalf("over the limit: %v", err)
	}
	line, err := ReadLine(bufio.NewReaderSize(strings.NewReader(long+"\nnext"), 16), 200, nil)
	if string(line) != long+"\n" || err != nil {
		t.Fatalf("%q %v", line, err)
	}
	full := errors.New("full")
	var asked []int64
	_, err = ReadLine(bufio.NewReaderSize(strings.NewReader(long+"\n"), 16), 200, func(n int64) error {
		asked = append(asked, n)
		if n > 40 {
			return full
		}
		return nil
	})
	if err != full || len(asked) == 0 || asked[len(asked)-1] <= 40 {
		t.Fatalf("reservation: %v %v", err, asked)
	}
}

// FuzzLines: however the stream is cut into reads, every CR, CRLF and LF
// line ending comes out as one LF and nothing else changes.
func FuzzLines(f *testing.F) {
	f.Add([]byte("data: a\r\n\r\ndata: b\r\rdata: c\n\n"), uint8(1))
	f.Add([]byte("\r"), uint8(3))
	f.Fuzz(func(t *testing.T, in []byte, chunk uint8) {
		want := strings.ReplaceAll(strings.ReplaceAll(string(in), "\r\n", "\n"), "\r", "\n")
		got, err := io.ReadAll(NewLines(&chunkReader{b: in, n: int(chunk%16) + 1}, nil))
		if err != nil || string(got) != want {
			t.Fatalf("%q in reads of %d: got %q, want %q", in, chunk%16+1, got, want)
		}
	})
}

type chunkReader struct {
	b []byte
	n int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(c.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p[:min(len(p), c.n)], c.b)
	c.b = c.b[n:]
	return n, nil
}

// The framer and the extractor agree (L1): every line IsDataLine
// counts is a field Data joins, and no other.
func FuzzData(f *testing.F) {
	for _, s := range []string{"data: a\ndata\n", "data\n", "database: x\n", "event: data\ndata:x\r\n", ": data\n"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, ev string) {
		fields := 0
		for _, line := range strings.SplitAfter(ev, "\n") {
			if IsDataLine([]byte(line)) {
				fields++
			}
		}
		got, ok := Data([]byte(ev))
		if ok != (fields > 0) {
			t.Fatalf("%q: %d data lines, Data found %v", ev, fields, ok)
		}
		if ok && strings.Count(string(got), "\n") < fields-1 {
			t.Fatalf("%q: %d data lines joined into %q", ev, fields, got)
		}
	})
}
