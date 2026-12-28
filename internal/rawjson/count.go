package rawjson

import (
	"bytes"
)

// ArrayLen counts the elements of a JSON array (raw, already known to be
// valid JSON) without decoding it, stopping once past limit, and returns its
// first element's first byte. ok is false if raw isn't an array.
func ArrayLen(raw []byte, limit int) (n int, first byte, ok bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '[' {
		return 0, 0, false
	}
	depth, inStr, esc, inElem := 0, false, false, false
	for _, c := range raw {
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case ' ', '\t', '\n', '\r':
			continue
		case ',':
			if depth == 1 {
				inElem = false
			}
			continue
		case ']', '}':
			depth--
			continue
		}
		if depth == 1 && !inElem {
			inElem = true
			if n++; n == 1 {
				first = c
			}
			if n > limit {
				return n, first, true
			}
		}
		switch c {
		case '"':
			inStr = true
		case '[', '{':
			depth++
		}
	}
	return n, first, true
}

// CountValues counts the values in JSON text (objects, arrays and scalars,
// roughly: openings plus separators), stopping once past limit. It never
// decodes anything.
func CountValues(raw []byte, limit int) int {
	n, inStr, esc := 0, false, false
	for _, c := range raw {
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{', '[', ',', ':':
			if n++; n > limit {
				return n
			}
		}
	}
	return n
}

// CountFields counts the fields of a JSON object without decoding it,
// stopping once it has seen more than limit. It doesn't validate the JSON
// (json.Unmarshal does that next); a body that isn't an object counts 0.
func CountFields(data []byte, limit int) int {
	depth, n := 0, 0
	inStr, esc := false, false
	for _, c := range data {
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		case ':':
			if depth == 1 {
				if n++; n > limit {
					return n
				}
			}
		}
	}
	return n
}

// FieldCount counts an object's fields (up to a few).
func FieldCount(obj []byte) int { return CountFields(obj, 4) }

// Depth is how deep a valid JSON value nests objects and arrays (0 for a
// scalar).
func Depth(v []byte) int {
	depth, deepest, inStr, esc := 0, 0, false, false
	for _, c := range v {
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{', '[':
			depth++
			deepest = max(deepest, depth)
		case '}', ']':
			depth--
		}
	}
	return deepest
}

// ObjectDepth is how deep a valid JSON value nests objects directly in
// objects from its top: the levels a merge can recurse through. An array
// ends a path (what is in it is replaced, not merged).
func ObjectDepth(v []byte) int {
	var chain []bool // per open container: on the top's object chain
	deepest, inStr, esc := 0, false, false
	for _, c := range v {
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			on := len(chain) == 0 || chain[len(chain)-1]
			chain = append(chain, on)
			if on {
				deepest = max(deepest, len(chain)) // every container below is an object
			}
		case '[':
			chain = append(chain, false)
		case '}', ']':
			if len(chain) > 0 {
				chain = chain[:len(chain)-1]
			}
		}
	}
	return deepest
}
