// Package rawjson reads and writes JSON at the byte level: a field of an
// object without decoding it, an array's elements, a string's contents,
// counts and depths, an exact encoding of a request body, and strings of
// text that arrives in fragments. The router's readers of requests, answers
// and streams are built on it. It knows nothing about any API, and reads
// JSON that may be untrusted: every function bounds its work by its input.
package rawjson

import (
	"bytes"
	"encoding/json"
	"math"
	"unicode/utf16"
	"unicode/utf8"
)

// IsNull reports a JSON null (surrounding space allowed).
func IsNull(v json.RawMessage) bool { return string(bytes.TrimSpace(v)) == "null" }

// IsSpace reports a JSON whitespace byte.
func IsSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

// SkipSpace returns the index of the first non-space byte at or after i.
func SkipSpace(data []byte, i int) int {
	for i < len(data) && IsSpace(data[i]) {
		i++
	}
	return i
}

// SkipValue returns the index just past the JSON value at data[i] (-1 if
// it doesn't end).
func SkipValue(data []byte, i int) int {
	if i >= len(data) {
		return -1
	}
	switch data[i] {
	case '"':
		end, _ := StringEnd(data, i)
		if end < 0 {
			return -1
		}
		return end + 1
	case '{', '[':
		depth := 0
		for j := i; j < len(data); j++ {
			switch data[j] {
			case '"':
				end, _ := StringEnd(data, j)
				if end < 0 {
					return -1
				}
				j = end
			case '{', '[':
				depth++
			case '}', ']':
				if depth--; depth == 0 {
					return j + 1
				}
			}
		}
		return -1
	}
	j := i
	for j < len(data) && !IsSpace(data[j]) && data[j] != ',' && data[j] != '}' && data[j] != ']' {
		j++
	}
	if j == i {
		// No value here (a stray "}" or "]" in malformed input): -1, so no
		// caller loops on an offset that doesn't move.
		return -1
	}
	return j
}

// StringEnd returns the index of the quote closing the JSON string that
// opens at data[start] (-1 if it never closes), and whether the string has
// a \u escape.
func StringEnd(data []byte, start int) (end int, unicode bool) {
	esc := false
	for j := start + 1; j < len(data); j++ {
		c := data[j]
		switch {
		case esc:
			unicode = unicode || c == 'u'
			esc = false
		case c == '\\':
			esc = true
		case c == '"':
			return j, unicode
		}
	}
	return -1, unicode
}

// AppendUnquoted appends the JSON string body raw (without its quotes),
// decoded, to buf. It reports false for an escape JSON doesn't have. A lone
// surrogate becomes U+FFFD, as encoding/json does.
func AppendUnquoted(buf, raw []byte) ([]byte, bool) {
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c != '\\' {
			buf = append(buf, c)
			continue
		}
		if i+1 >= len(raw) {
			return buf, false
		}
		i++
		switch raw[i] {
		case '"', '\\', '/':
			buf = append(buf, raw[i])
		case 'b':
			buf = append(buf, '\b')
		case 'f':
			buf = append(buf, '\f')
		case 'n':
			buf = append(buf, '\n')
		case 'r':
			buf = append(buf, '\r')
		case 't':
			buf = append(buf, '\t')
		case 'u':
			if i+4 >= len(raw) {
				return buf, false
			}
			r := rune(HexRune(raw[i+1 : i+5])) // (bad hex reads as U+FFFD)
			i += 4
			if utf16.IsSurrogate(r) {
				r2 := rune(-1)
				if i+6 < len(raw) && raw[i+1] == '\\' && raw[i+2] == 'u' {
					r2 = rune(HexRune(raw[i+3 : i+7]))
				}
				if dec := utf16.DecodeRune(r, r2); dec != utf8.RuneError {
					r, i = dec, i+6
				} else {
					r = utf8.RuneError
				}
			}
			buf = utf8.AppendRune(buf, r)
		default:
			return buf, false
		}
	}
	return buf, true
}

// HexRune reads the four hex digits of a \u escape (U+FFFD for a bad digit).
func HexRune(h []byte) int {
	r := 0
	for _, c := range h {
		switch {
		case c >= '0' && c <= '9':
			r = r*16 + int(c-'0')
		case c >= 'a' && c <= 'f':
			r = r*16 + int(c-'a'+10)
		case c >= 'A' && c <= 'F':
			r = r*16 + int(c-'A'+10)
		default:
			return 0xFFFD
		}
	}
	return r
}

// answerShape checks a successful answer has the part an SDK reads, per
// endpoint: chat and completions a choices list, Responses an output list
// or a status, embeddings a data list, moderations a results list. Nothing
// else is checked: extension fields stay the backend's business.
// Field returns the raw value of a field of the JSON object data,
// in place (a slice of data, never a copy, nothing decoded), and whether it
// is there. A repeated key gives the last value, as decoding does. data is
// already known to be valid JSON.
func Field(data []byte, key string) ([]byte, bool) {
	var val []byte
	found := false
	i := SkipSpace(data, 0)
	if i >= len(data) || data[i] != '{' {
		return nil, false
	}
	i++
	for {
		i = SkipSpace(data, i)
		if i >= len(data) || data[i] == '}' {
			return val, found
		}
		if data[i] == ',' {
			i++
			continue
		}
		if data[i] != '"' {
			return val, found
		}
		end, _ := StringEnd(data, i)
		if end < 0 {
			return val, found
		}
		k := data[i+1 : end]
		i = SkipSpace(data, end+1)
		if i >= len(data) || data[i] != ':' {
			return val, found
		}
		i = SkipSpace(data, i+1)
		vEnd := SkipValue(data, i)
		if vEnd < 0 {
			return val, found
		}
		if bytes.IndexByte(k, '\\') >= 0 {
			// An escaped key ("\u0063hoices") is the same key to a decoder:
			// compare it decoded, or a bound checked here could be dodged.
			if dk, ok := AppendUnquoted(nil, k); ok {
				k = dk
			}
		}
		if string(k) == key {
			val, found = data[i:vEnd], true
		}
		i = vEnd
	}
}

// String reads obj's field key as a JSON string, as a provider or client
// reads it: the exact key (escapes decoded), the last one if repeated. Never
// decode a field that decides trust (ownership, replay, routing, the
// credential guard) through a struct: Go matches struct fields case-
// insensitively, so {"id":"x","ID":""} would read as no id while the
// request sent upstream still says "x".
func String(obj []byte, key string) (string, bool) {
	v, ok := Field(obj, key)
	if !ok || IsNull(v) {
		return "", false // null is no string (Go would decode it as "")
	}
	var s string
	if json.Unmarshal(v, &s) != nil {
		return "", false
	}
	return s, true
}

// Obj is Field of a value already known to be valid JSON: the
// raw field of an object, nil for anything else.
func Obj(v []byte, key string) []byte {
	i := SkipSpace(v, 0)
	if i >= len(v) || v[i] != '{' {
		return nil
	}
	f, _ := Field(v, key)
	return f
}

// EachField calls fn with each key (decoded when escaped) and raw value of
// the JSON object obj, in place, until fn returns false. obj is already
// known to be valid JSON.
func EachField(obj []byte, fn func(key, val []byte) bool) {
	i := SkipSpace(obj, 0)
	if i >= len(obj) || obj[i] != '{' {
		return
	}
	i++
	for {
		i = SkipSpace(obj, i)
		if i >= len(obj) || obj[i] == '}' {
			return
		}
		if obj[i] == ',' {
			i++
			continue
		}
		if obj[i] != '"' {
			return
		}
		end, _ := StringEnd(obj, i)
		if end < 0 {
			return
		}
		k := obj[i+1 : end]
		i = SkipSpace(obj, end+1)
		if i >= len(obj) || obj[i] != ':' {
			return
		}
		i = SkipSpace(obj, i+1)
		vEnd := SkipValue(obj, i)
		if vEnd < 0 {
			return
		}
		if bytes.IndexByte(k, '\\') >= 0 {
			if dk, ok := AppendUnquoted(nil, k); ok {
				k = dk
			}
		}
		if !fn(k, obj[i:vEnd]) {
			return
		}
		i = vEnd
	}
}

// Without returns the JSON object obj (already known to be valid JSON)
// with every member named key removed, repeats included, its key compared
// decoded as EachField does. The other members are kept as they were, in
// order. removed is false, and obj returned as is, when obj isn't an object
// or has no such member. One pass to look and, only when something goes,
// one to copy: no structure is built, whatever the object's size.
func Without(obj []byte, key string) (out []byte, removed bool) {
	members(obj, func(_, _ int, k []byte) bool {
		removed = string(k) == key
		return !removed
	})
	if !removed {
		return obj, false
	}
	out = make([]byte, 0, len(obj))
	out = append(out, '{')
	if !members(obj, func(start, end int, k []byte) bool {
		if string(k) != key {
			if len(out) > 1 {
				out = append(out, ',')
			}
			out = append(out, obj[start:end]...)
		}
		return true
	}) {
		return obj, false
	}
	return append(out, '}'), true
}

// members calls fn with the span of each member of the object obj (key
// through value) and its key, decoded when escaped, until fn returns
// false. false: obj isn't a well-formed object.
func members(obj []byte, fn func(start, end int, key []byte) bool) bool {
	i := SkipSpace(obj, 0)
	if i >= len(obj) || obj[i] != '{' {
		return false
	}
	i++
	for {
		i = SkipSpace(obj, i)
		if i >= len(obj) {
			return false
		}
		if obj[i] == '}' {
			return true
		}
		if obj[i] == ',' {
			i++
			continue
		}
		if obj[i] != '"' {
			return false
		}
		start := i
		end, _ := StringEnd(obj, i)
		if end < 0 {
			return false
		}
		k := obj[i+1 : end]
		i = SkipSpace(obj, end+1)
		if i >= len(obj) || obj[i] != ':' {
			return false
		}
		i = SkipSpace(obj, i+1)
		vEnd := SkipValue(obj, i)
		if vEnd < 0 {
			return false
		}
		if bytes.IndexByte(k, '\\') >= 0 {
			if dk, ok := AppendUnquoted(nil, k); ok {
				k = dk
			}
		}
		if !fn(start, vEnd, k) {
			return true
		}
		i = vEnd
	}
}

// EachElem calls fn with each element of the JSON array raw, in place,
// until fn returns false.
func EachElem(raw []byte, fn func(elem []byte) bool) {
	i := SkipSpace(raw, 0)
	if i >= len(raw) || raw[i] != '[' {
		return
	}
	i++
	for {
		i = SkipSpace(raw, i)
		if i >= len(raw) || raw[i] == ']' {
			return
		}
		if raw[i] == ',' {
			i++
			continue
		}
		end := SkipValue(raw, i)
		if end <= i || !fn(raw[i:end]) { // end <= i: malformed, never loop
			return
		}
		i = end
	}
}

// EachObject reports whether every element of a JSON array is an object
// (null or a bare value is no result) that passes ok, when given.
func EachObject(list []byte, ok func(item []byte) bool) bool {
	good := true
	EachElem(list, func(item []byte) bool {
		good = IsObject(item) && (ok == nil || ok(item))
		return good
	})
	return good
}

// IsObject reports a valid JSON object (what Field needs).
func IsObject(data []byte) bool {
	i := SkipSpace(data, 0)
	return i < len(data) && data[i] == '{' && json.Valid(data)
}

// For embeddings, each item's vector must be a list, or a string (base64)
// when the request asked for that (base64). A Responses status must be one
// the API has, and a finished response (completed, incomplete) needs its
// output list.
// IsNumberField reports whether an object's field k is a finite JSON number
// (not null, which decodes as 0).
func IsNumberField(obj []byte, k string) bool {
	v, ok := Field(obj, k)
	if !ok || IsNull(v) {
		return false
	}
	var f float64
	return json.Unmarshal(v, &f) == nil && !math.IsInf(f, 0) && !math.IsNaN(f)
}

// NonEmptyString reports an object field that is a string other than "".
func NonEmptyString(obj []byte, k string) bool {
	s, ok := String(obj, k)
	return ok && s != ""
}

// LooksJSON reports data that starts like a JSON object or list.
func LooksJSON(data []byte) bool {
	i := SkipSpace(data, 0)
	return i < len(data) && (data[i] == '{' || data[i] == '[')
}

// Some reports a value with something in it: not absent, null, or an
// empty array or object, however spaced ("[ ]", "{\n}").
func Some(v json.RawMessage) bool {
	v = bytes.TrimSpace(v)
	if len(v) == 0 || IsNull(v) {
		return false
	}
	if (v[0] == '[' && v[len(v)-1] == ']') || (v[0] == '{' && v[len(v)-1] == '}') {
		return len(bytes.TrimSpace(v[1:len(v)-1])) > 0
	}
	return true
}

// IsKind reports a JSON value that starts as kind does (null doesn't).
func IsKind(v []byte, kind byte) bool {
	v = bytes.TrimSpace(v)
	return len(v) > 0 && v[0] == kind
}

// ValueAfter calls fn with what follows each "key": in ev, whatever the
// whitespace around the colon (any valid JSON spacing), until fn says true.
func ValueAfter(ev []byte, key string, fn func(v []byte) bool) bool {
	mark := []byte(`"` + key + `"`)
	for i := 0; ; {
		j := bytes.Index(ev[i:], mark)
		if j < 0 {
			return false
		}
		k := i + j + len(mark)
		i = k
		for k < len(ev) && IsSpace(ev[k]) {
			k++
		}
		if k >= len(ev) || ev[k] != ':' {
			continue
		}
		k++
		for k < len(ev) && IsSpace(ev[k]) {
			k++
		}
		if fn(ev[k:]) {
			return true
		}
	}
}
