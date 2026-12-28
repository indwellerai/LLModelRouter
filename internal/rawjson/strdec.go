package rawjson

import (
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// StrDec decodes the strings of JSON text that arrives in fragments (a
// tool call's arguments, JSON-mode content): fed each fragment in order, it
// returns the decoded contents of the strings in it, escapes resolved, each
// string ended by a NUL. A key the client only sees once it parses the joined
// text ({"v":"\u0073k-..."} written with an escape) is then plain in what the
// split-key guard follows. Its state is bounded: whether it's inside a
// string, an escape of at most 6 bytes, and a high surrogate waiting for its
// pair.
type StrDec struct {
	inStr bool
	esc   []byte // a started escape: the backslash and what followed so far
	hi    rune   // a high surrogate waiting for a low one (0: none)
}

// StrEnd separates strings in StrDec's output.
const StrEnd = "\x00"

// Feed decodes the next fragment: the strings' contents in it, each
// string ended by StrEnd.
func (d *StrDec) Feed(frag string) string {
	var out strings.Builder
	for i := 0; i < len(frag); i++ {
		c := frag[i]
		if !d.inStr {
			if c == '"' {
				d.inStr = true
			}
			continue
		}
		if d.esc != nil {
			d.esc = append(d.esc, c)
			d.escape(&out)
			continue
		}
		switch c {
		case '\\':
			d.esc = []byte{c}
		case '"':
			d.flushHi(&out)
			d.inStr = false
			out.WriteString(StrEnd)
		default:
			d.flushHi(&out)
			out.WriteByte(c)
		}
	}
	return out.String()
}

// escape completes d.esc if it can: a one-letter escape, or a full 4-digit
// one; a surrogate pair is joined, a lone surrogate becomes U+FFFD (as Go's
// and most JSON decoders read it).
func (d *StrDec) escape(out *strings.Builder) {
	if len(d.esc) < 2 {
		return
	}
	if d.esc[1] != 'u' {
		d.flushHi(out)
		switch d.esc[1] {
		case '"', '\\', '/':
			out.WriteByte(d.esc[1])
		case 'b':
			out.WriteByte('\b')
		case 'f':
			out.WriteByte('\f')
		case 'n':
			out.WriteByte('\n')
		case 'r':
			out.WriteByte('\r')
		case 't':
			out.WriteByte('\t')
		default:
			out.Write(d.esc) // not JSON: passed on as written
		}
		d.esc = nil
		return
	}
	if len(d.esc) < 6 {
		return
	}
	n, err := strconv.ParseUint(string(d.esc[2:6]), 16, 16)
	if err != nil {
		d.flushHi(out)
		out.Write(d.esc)
		d.esc = nil
		return
	}
	d.esc = nil
	r := rune(n)
	switch {
	case utf16.IsSurrogate(r) && r < 0xDC00:
		d.flushHi(out)
		d.hi = r
	case utf16.IsSurrogate(r):
		if d.hi != 0 {
			out.WriteRune(utf16.DecodeRune(d.hi, r))
			d.hi = 0
		} else {
			out.WriteRune(utf8.RuneError)
		}
	default:
		d.flushHi(out)
		out.WriteRune(r)
	}
}

// flushHi writes a high surrogate that didn't get its pair.
func (d *StrDec) flushHi(out *strings.Builder) {
	if d.hi != 0 {
		out.WriteRune(utf8.RuneError)
		d.hi = 0
	}
}

// NestedDec follows structured text two levels deep: the strings of the JSON
// text itself, and the strings of JSON written inside those strings (an
// argument whose value is JSON again), which clients decode too. Each
// first-level string starts the second level afresh.
type NestedDec struct {
	l1, l2 StrDec
}

// feed returns the first- and second-level decoded text of the next fragment.
func (n *NestedDec) Feed(frag string) (string, string) {
	t1 := n.l1.Feed(frag)
	var t2 strings.Builder
	rest := t1
	for len(rest) > 0 {
		part, after, ended := strings.Cut(rest, StrEnd)
		t2.WriteString(n.l2.Feed(part))
		if !ended {
			break
		}
		n.l2 = StrDec{} // the first-level string ended: so does any JSON inside it
		t2.WriteString(StrEnd)
		rest = after
	}
	return t1, t2.String()
}
