package rawjson

import (
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

// Go's json decoder matches object keys to struct fields case-insensitively
// ("Type" fills the field tagged "type"), but providers, clients and SDKs
// read keys exactly. Where the router still decodes an upstream answer into a
// struct (the stream observer, answer checks), an object holding a case
// variant of a field it reads could make the router see something else than
// the client: {"type":"response.output_text.delta","Type":"response.completed"}
// ended a stream as complete while the client got a text delta. Inexact
// finds such keys before the decode, so the answer is refused instead of
// misread. (Fields that decide trust in requests are read exactly instead:
// String.)

// Inexact reports whether data, decoded into v (a pointer), has an object
// with a key the decoder would match to one of the struct's fields though it
// isn't that field's exact name, or holds one of those fields twice (the
// decoder merges a repeated object; clients keep the last). It follows the
// struct's shape: nested structs, pointers to them and slices of them;
// json.RawMessage and maps aren't entered (what reads them later reads exact
// keys).
func Inexact(data []byte, v any) bool {
	t := reflect.TypeOf(v)
	if t == nil || t.Kind() != reflect.Pointer {
		return false
	}
	return inexactValue(data, t.Elem(), 0)
}

// maxExactDepth bounds how deep Inexact follows a value (the structs it
// is used with are a few levels deep).
const maxExactDepth = 16

func inexactValue(data []byte, t reflect.Type, depth int) bool {
	if depth > maxExactDepth {
		return false
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == rawMessageType:
		return false
	case t.Kind() == reflect.Slice || t.Kind() == reflect.Array:
		inexact := false
		EachElem(data, func(e []byte) bool {
			inexact = inexactValue(e, t.Elem(), depth+1)
			return !inexact
		})
		return inexact
	case t.Kind() != reflect.Struct:
		return false
	}
	fields := structFields(t)
	inexact := false
	var seen map[string]bool
	EachField(data, func(k, val []byte) bool {
		key := string(k)
		if f, ok := fields.exact[key]; ok {
			// A field given twice: the decoder merges a repeated object
			// into what it already filled ({"response":{…completed…},
			// "response":{}} kept "completed"), while clients keep only the
			// last. Refused, whatever its type.
			if seen[key] {
				inexact = true
				return false
			}
			if seen == nil {
				seen = map[string]bool{}
			}
			seen[key] = true
			inexact = inexactValue(val, f, depth+1)
			return !inexact
		}
		for _, name := range fields.names {
			if strings.EqualFold(key, name) { // what the decoder would take for it
				inexact = true
				return false
			}
		}
		return true
	})
	return inexact
}

var rawMessageType = reflect.TypeOf(json.RawMessage(nil))

// jsonFields are a struct type's decoded field names and their types.
type jsonFields struct {
	exact map[string]reflect.Type
	names []string
}

// Repeated reports a member given twice in data decoded into v (a pointer),
// and where ("models[1].backends[0].url"): the decoder keeps the last of the
// two (or merges two objects), while a person or another tool reading the
// file sees the first, so control-plane JSON (the config, admin bodies) with
// one is refused rather than read one way. In an object v's
// type decodes into a struct, two keys are the same member when the decoder
// matches both to one field ("models" and "Models", or an escaped spelling of
// the name); in a map, or a value read raw (json.RawMessage, any), when they
// are equal decoded. A case variant alone isn't a repeat. data is already
// known to be valid JSON; deeper than maxExactDepth isn't looked at.
func Repeated(data []byte, v any) (path string, found bool) {
	t := reflect.TypeOf(v)
	if t == nil || t.Kind() != reflect.Pointer {
		return "", false
	}
	return repeatedValue(data, t.Elem(), "", 0)
}

func repeatedValue(data []byte, t reflect.Type, path string, depth int) (string, bool) {
	if depth > maxExactDepth {
		return "", false
	}
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	i := SkipSpace(data, 0)
	if i >= len(data) {
		return "", false
	}
	var elem reflect.Type // what the members' or elements' values decode into (nil: read raw)
	var fields map[string]reflect.Type
	var names []string
	if t != nil && t != rawMessageType {
		switch t.Kind() {
		case reflect.Struct:
			fields, names = repeatFields(t)
		case reflect.Map, reflect.Slice, reflect.Array:
			elem = t.Elem()
		}
	}
	switch data[i] {
	case '[':
		var where string
		found, n := false, 0
		EachElem(data, func(e []byte) bool {
			where, found = repeatedValue(e, elem, path+"["+strconv.Itoa(n)+"]", depth+1)
			n++
			return !found
		})
		return where, found
	case '{':
		seen := map[string]bool{}
		var where string
		found := false
		EachField(data, func(k, val []byte) bool {
			key, vt := string(k), elem
			if fields != nil {
				vt = nil
				if ft, ok := fields[key]; ok {
					vt = ft
				} else {
					for _, name := range names {
						if strings.EqualFold(key, name) { // the field the decoder fills
							key, vt = name, fields[name]
							break
						}
					}
				}
			}
			at := key
			if path != "" {
				at = path + "." + key
			}
			if seen[key] {
				where, found = at, true
				return false
			}
			seen[key] = true
			where, found = repeatedValue(val, vt, at, depth+1)
			return !found
		})
		return where, found
	}
	return "", false
}

// repeatFields is a struct type's decoded field names, the fields of an
// embedded struct without a name of its own among them (the decoder fills
// those as the outer struct's), and their types.
func repeatFields(t reflect.Type) (map[string]reflect.Type, []string) {
	fields := map[string]reflect.Type{}
	var names []string
	var add func(t reflect.Type, depth int)
	add = func(t reflect.Type, depth int) {
		for i := range t.NumField() {
			sf := t.Field(i)
			tag, _, _ := strings.Cut(sf.Tag.Get("json"), ",")
			if tag == "-" {
				continue
			}
			ft := sf.Type
			for ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if sf.Anonymous && tag == "" && ft.Kind() == reflect.Struct && depth < 4 {
				add(ft, depth+1)
				continue
			}
			if !sf.IsExported() {
				continue
			}
			if tag == "" {
				tag = sf.Name
			}
			if _, ok := fields[tag]; !ok {
				fields[tag] = sf.Type
				names = append(names, tag)
			}
		}
	}
	add(t, 0)
	return fields, names
}

var fieldCache sync.Map // reflect.Type -> jsonFields

func structFields(t reflect.Type) jsonFields {
	if f, ok := fieldCache.Load(t); ok {
		return f.(jsonFields)
	}
	f := jsonFields{exact: map[string]reflect.Type{}}
	for i := range t.NumField() {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(sf.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		f.exact[name] = sf.Type
		f.names = append(f.names, name)
	}
	fieldCache.Store(t, f)
	return f
}

// Fold is name as a case-insensitive JSON decoder matches it: ASCII letters
// lowercased, and the two other letters whose case folds reach ASCII, the
// Kelvin sign K (U+212A, k) and the long s ſ (U+017F, s). Two names are the
// same field to Go's encoding/json (strings.EqualFold) exactly when their
// Folds are equal, for names a request's fields are compared with (ASCII).
// A name already folded is returned as is, without allocating.
func Fold(name string) string {
	if !strings.ContainsFunc(name, foldable) {
		return name
	}
	var b strings.Builder
	b.Grow(len(name))
	for _, r := range name {
		switch {
		case 'A' <= r && r <= 'Z':
			r += 'a' - 'A'
		case r == 'K':
			r = 'k'
		case r == 'ſ':
			r = 's'
		}
		b.WriteRune(r)
	}
	return b.String()
}

func foldable(r rune) bool { return 'A' <= r && r <= 'Z' || r == 'K' || r == 'ſ' }
