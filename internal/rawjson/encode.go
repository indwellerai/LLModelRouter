package rawjson

import (
	"bytes"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"unicode/utf8"
)

// Plain encodes v without escaping <, > and & (as the backend sent the
// rest of the event, rather than \u003c...).
func Plain(v any) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if enc.Encode(v) != nil {
		return []byte("null")
	}
	return bytes.TrimRight(b.Bytes(), "\n")
}

// Encode encodes a request body as json.Marshal would (keys sorted,
// values compacted) but without HTML-escaping its values: a "<" stays one
// byte rather than six, so the payload is never larger than EncodedSize, nor
// than the request it was built from. False: a value isn't valid JSON.
func Encode(body map[string]json.RawMessage) ([]byte, bool) {
	var buf bytes.Buffer
	buf.Grow(int(min(EncodedSize(body), math.MaxInt32)))
	buf.WriteByte('{')
	for i, k := range slices.Sorted(maps.Keys(body)) {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(Plain(k))
		buf.WriteByte(':')
		if v := body[k]; len(v) == 0 {
			buf.WriteString("null")
		} else if json.Compact(&buf, v) != nil {
			return nil, false
		}
	}
	buf.WriteByte('}')
	return buf.Bytes(), true
}

// EncodedSize is at most how many bytes Encode writes for body: each key
// as Plain quotes it (quotedLen), each value no more than it is
// (compacting only removes space; "null" for an empty one). Counted without
// allocating, so the payload's memory is reserved before it exists; and
// tight, since Encode allocates this much and the payload keeps it.
func EncodedSize(body map[string]json.RawMessage) int64 {
	n := int64(2)
	for k, v := range body {
		n += quotedLen(k) + 2 + max(int64(len(v)), 4)
	}
	return n
}

// quotedLen is at most the length of k quoted as JSON by Plain (no HTML
// escaping), counted without building it: \" \\ \n \r \t are two bytes,
// other control bytes and U+2028/U+2029 six, an invalid UTF-8 byte three
// (written as U+FFFD).
func quotedLen(k string) int64 {
	n := int64(2)
	for i := 0; i < len(k); {
		c := k[i]
		if c < utf8.RuneSelf {
			switch {
			case c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t':
				n += 2
			case c < 0x20:
				n += 6
			default:
				n++
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(k[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			n += 3
		case r == '\u2028' || r == '\u2029':
			n += 6
		default:
			n += int64(size)
		}
		i += size
	}
	return n
}
