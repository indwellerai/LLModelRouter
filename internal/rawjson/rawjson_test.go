package rawjson

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand"
	"strings"
	"testing"
	"unicode/utf8"
)

// C1: fields are counted without decoding.
func TestCountFields(t *testing.T) {
	for body, want := range map[string]int{
		`{"a":1,"b":{"c":2,"d":[{"e":3}]},"f":"x:y"}`: 3,
		`{"k\"ey":"v:\\"}`: 1,
		`[{"a":1}]`:        0,
		`{}`:               0,
	} {
		if got := CountFields([]byte(body), 100); got != want {
			t.Errorf("%s: %d fields, want %d", body, got, want)
		}
	}
	var b strings.Builder
	b.WriteString("{")
	for i := range 5000 {
		fmt.Fprintf(&b, `"f%d":0,`, i)
	}
	b.WriteString(`"z":0}`)
	if got := CountFields([]byte(b.String()), 1024); got != 1024+1 {
		t.Fatalf("stops counting at limit+1: %d", got)
	}
}

// A decoder accepts null for a slice, but null isn't a JSON array.
func TestArrayLenRejectsNull(t *testing.T) {
	if _, _, ok := ArrayLen([]byte("null"), 100); ok {
		t.Fatal("null counted as an array")
	}
}

// FuzzArrayLen: the counter agrees with a decoder on valid arrays.
func FuzzArrayLen(f *testing.F) {
	for _, s := range []string{`[]`, `[1,2,3]`, `["a,b","c]"]`, `[[1,[2,3]],{"a":[1,2]},"\"]"]`, `[ "x" , [] , {} ]`, `[null,true,false,-1.5e3]`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		var parts []json.RawMessage
		if json.Unmarshal([]byte(s), &parts) != nil || IsNull([]byte(s)) {
			return // (null decodes as no slice; callers check for null first)
		}
		n, first, ok := ArrayLen([]byte(s), 1<<20)
		if !ok || n != len(parts) {
			t.Fatalf("%q: counted %d (ok %v), decoder %d", s, n, ok, len(parts))
		}
		if n > 0 && first != bytes.TrimSpace(parts[0])[0] {
			t.Fatalf("%q: first %q, decoder %q", s, first, parts[0])
		}
	})
}

// FuzzField: the in-place field finder agrees with a decoder on
// which value a top-level key has (escaped keys and repeats included).
func FuzzField(f *testing.F) {
	f.Add(`{"choices":[1,2],"x":{"choices":3}}`, "choices")
	f.Add(`{"choices":[],"\u0063hoices":[{}]}`, "choices")
	f.Add(`{"error":{"message":"m"},"a":"}"}`, "error")
	f.Fuzz(func(t *testing.T, s, key string) {
		var m map[string]json.RawMessage
		if !utf8.ValidString(s) || !utf8.ValidString(key) || json.Unmarshal([]byte(s), &m) != nil || m == nil {
			return // (invalid UTF-8 decodes to U+FFFD; the keys looked up are ASCII)
		}
		want, wok := m[key]
		got, gok := Field([]byte(s), key)
		if wok != gok {
			t.Fatalf("%q key %q: found %v, decoder %v", s, key, gok, wok)
		}
		if wok {
			var a, b any
			if json.Unmarshal(want, &a) != nil || json.Unmarshal(got, &b) != nil || fmt.Sprint(a) != fmt.Sprint(b) {
				t.Fatalf("%q key %q: %q, decoder %q", s, key, got, want)
			}
		}
	})
}

// The decoder reads strings as a JSON decoder does, however the text is
// split: random strings (escapes, surrogate pairs, lone surrogates, UTF-8)
// encoded with random escapes and cut at random points.
func TestStrDecMatchesJSON(t *testing.T) {
	rng := rand.New(rand.NewSource(45))
	alphabet := []rune{'a', 'k', '-', '"', rune(92), '/', '\n', '\t', 'é', '漢', '😀', 0x1, 0xD800, 0xDC00}
	for range 3000 {
		var want []string
		var enc strings.Builder
		enc.WriteString("{")
		for f := range 1 + rng.Intn(3) {
			var s []rune
			for range rng.Intn(12) {
				s = append(s, alphabet[rng.Intn(len(alphabet))])
			}
			var raw strings.Builder
			raw.WriteByte('"')
			var dec strings.Builder
			for _, r := range s {
				switch {
				case r == 0xD800 || r == 0xDC00: // a lone surrogate, only writable escaped
					fmt.Fprintf(&raw, "%cu%04X", rune(92), r)
					dec.WriteRune(utf8.RuneError)
				case r == '"' || r == rune(92) || r < 0x20 || rng.Intn(3) == 0:
					if r > 0xFFFF {
						r1, r2 := rune(0xD83D), rune(0xDE00) // the one astral rune in the alphabet
						fmt.Fprintf(&raw, "%cu%04X%cu%04X", rune(92), r1, rune(92), r2)
					} else {
						fmt.Fprintf(&raw, "%cu%04X", rune(92), r)
					}
					dec.WriteRune(r)
				default:
					raw.WriteRune(r)
					dec.WriteRune(r)
				}
			}
			raw.WriteByte('"')
			if f > 0 {
				enc.WriteString(",")
			}
			fmt.Fprintf(&enc, `"k%d":%s`, f, raw.String())
			want = append(want, dec.String())
		}
		enc.WriteString("}")
		text := enc.String()
		var d StrDec
		var got strings.Builder
		for i := 0; i < len(text); {
			n := 1 + rng.Intn(6)
			end := min(len(text), i+n)
			got.WriteString(d.Feed(text[i:end]))
			i = end
		}
		parts := strings.Split(strings.TrimSuffix(got.String(), StrEnd), StrEnd)
		// Keys and values alternate: the values are every second string.
		var vals []string
		for i := 1; i < len(parts); i += 2 {
			vals = append(vals, parts[i])
		}
		// encoding/json is the reference (it joins adjacent surrogates into
		// a pair, as the decoder must).
		var ref map[string]string
		if err := json.Unmarshal([]byte(text), &ref); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		want = want[:0]
		for f := range len(ref) {
			want = append(want, ref[fmt.Sprintf("k%d", f)])
		}
		if fmt.Sprint(vals) != fmt.Sprint(want) {
			t.Fatalf("%s: got %q, want %q", text, vals, want)
		}
	}
}

// EncodedSize is never less than what Encode writes, and quotedLen is
// exactly how long Plain quotes a key.
func TestEncodedSize(t *testing.T) {
	for _, k := range []string{"model", `a"b\c`, "tab\there\nnl", "\x01\x1f", "bad\xffutf8", "line sep ", "é漢字", strings.Repeat("k", 200)} {
		if got, want := quotedLen(k), int64(len(Plain(k))); got != want {
			t.Errorf("quotedLen(%q) = %d, Plain %d", k, got, want)
		}
	}
	body := map[string]json.RawMessage{"model": json.RawMessage(`"m"`), strings.Repeat("k", 200): json.RawMessage(`1`), "messages": json.RawMessage(`[{"role":"user","content":"hi"}]`)}
	out, ok := Encode(body)
	if !ok || int64(cap(out)) > EncodedSize(body)+64 || cap(out)-len(out) > 1024 {
		t.Fatalf("len %d cap %d EncodedSize %d", len(out), cap(out), EncodedSize(body))
	}
}

// FuzzEncode: Encode writes what encoding/json writes for the same body,
// HTML escaping off, and never more than EncodedSize reserved for it.
func FuzzEncode(f *testing.F) {
	f.Add(`{"model":"m","messages":[{"role":"user","content":"<b>&é</b>"}],"n":1}`)
	f.Add(`{"a\u2028":"\u0000","k\"ey":[1, 2 ,{ }],"z":null}`)
	f.Fuzz(func(t *testing.T, s string) {
		var body map[string]json.RawMessage
		if json.Unmarshal([]byte(s), &body) != nil || body == nil {
			return
		}
		got, ok := Encode(body)
		if !ok {
			t.Fatalf("%q: not encoded", s)
		}
		var want bytes.Buffer
		enc := json.NewEncoder(&want)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(body); err != nil {
			t.Fatalf("%q: %v", s, err)
		}
		if string(got) != strings.TrimSuffix(want.String(), "\n") {
			t.Fatalf("%q:\n got %s\nwant %s", s, got, want.String())
		}
		if int64(len(got)) > EncodedSize(body) {
			t.Fatalf("%q: %d bytes, EncodedSize %d", s, len(got), EncodedSize(body))
		}
	})
}

// withoutAgrees checks Without against encoding/json: the result is valid
// JSON, decodes to obj's members less key, and is obj itself when nothing
// went.
func withoutAgrees(t *testing.T, obj, key string) {
	t.Helper()
	var want map[string]json.RawMessage
	if json.Unmarshal([]byte(obj), &want) != nil || want == nil {
		if out, removed := Without([]byte(obj), key); removed || string(out) != obj {
			t.Fatalf("%q: not an object, yet %q %v", obj, out, removed)
		}
		return
	}
	_, had := want[key]
	delete(want, key)
	out, removed := Without([]byte(obj), key)
	if removed != had {
		t.Fatalf("%q without %q: removed %v, had %v", obj, key, removed, had)
	}
	if !removed && string(out) != obj {
		t.Fatalf("%q: changed with nothing removed: %q", obj, out)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("%q without %q: %q: %v", obj, key, out, err)
	}
	if !maps.EqualFunc(got, want, func(a, b json.RawMessage) bool { return bytes.Equal(a, b) }) {
		t.Fatalf("%q without %q: %q", obj, key, out)
	}
}

// H1: a member is cut out of an object in place.
func TestWithout(t *testing.T) {
	for _, c := range []struct{ obj, out string }{
		{`{"chat_template":"x"}`, `{}`},
		{`{"chat_template":"x","enable_thinking":false}`, `{"enable_thinking":false}`},
		{`{"a":1,"chat_template":"x","b":2}`, `{"a":1,"b":2}`},
		{`{"a":1,"chat_template":{"x":[1,2]}}`, `{"a":1}`},
		{` { "a" : 1 , "chat_template" : "x" , "b" : "<&>" } `, `{"a" : 1,"b" : "<&>"}`},
		{`{"chat_template":"x","a":1,"chat_template":"y"}`, `{"a":1}`},
		{`{"chat_template":"x","a":1}`, `{"a":1}`},
		{`{"a":{"chat_template":"x"}}`, `{"a":{"chat_template":"x"}}`},
		{`{"Chat_Template":"x"}`, `{"Chat_Template":"x"}`},
		{`"chat_template"`, `"chat_template"`},
		{`["chat_template"]`, `["chat_template"]`},
		{`{}`, `{}`},
	} {
		if out, _ := Without([]byte(c.obj), "chat_template"); string(out) != c.out {
			t.Errorf("%s: %s, want %s", c.obj, out, c.out)
		}
		withoutAgrees(t, c.obj, "chat_template")
	}
	// Nothing found: no copy, whatever the size.
	wide := []byte(`{"a0":0` + strings.Repeat(`,"a":0`, 10000) + `}`)
	if n := testing.AllocsPerRun(10, func() { Without(wide, "chat_template") }); n != 0 {
		t.Fatalf("%v allocations with nothing to remove", n)
	}
}

func FuzzWithout(f *testing.F) {
	for _, s := range []string{`{"chat_template":"x","a":1}`, `{"a":1,"a":2}`, `{"a":1}`, `{"a":{"a":1}}`, `[]`, `{}`, `{"a":"\ud800"}`} {
		f.Add(s, "a")
		f.Add(s, "chat_template")
	}
	f.Fuzz(func(t *testing.T, obj, key string) {
		if !json.Valid([]byte(obj)) || !utf8.ValidString(key) {
			return
		}
		withoutAgrees(t, obj, key)
	})
}

// TestFold: Fold agrees with what encoding/json decodes into a field (case
// insensitively, Unicode folds included) for the ASCII names requests use.
func TestFold(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"max_tokens", "max_tokens"}, {"N", "n"}, {"Max_Tokens", "max_tokens"}, {"MODEL", "model"},
		{"KV_transfer", "kv_transfer"}, {"ſtream", "stream"}, {"IMAGE_URL", "image_url"}, {"naïve", "naïve"}, {"", ""},
	} {
		if got := Fold(c.in); got != c.want {
			t.Errorf("Fold(%q) = %q, want %q", c.in, got, c.want)
		}
	}
	// The decoder fills a field from exactly the names that Fold to it.
	type target struct {
		Kv     string `json:"kv_transfer"`
		Stream string `json:"stream"`
	}
	for _, name := range []string{"kv_transfer", "KV_Transfer", "Kv_transfer", "ſtream", "STREAM", "streаm" /* Cyrillic а */} {
		var v target
		if err := json.Unmarshal([]byte(`{"`+name+`":"x"}`), &v); err != nil {
			t.Fatal(err)
		}
		filled := v.Kv == "x" || v.Stream == "x"
		folds := Fold(name) == "kv_transfer" || Fold(name) == "stream"
		if filled != folds {
			t.Errorf("%q: decoder fills a field %v, Fold matches %v", name, filled, folds)
		}
	}
	if s := "already_folded"; Fold(s) != s || testing.AllocsPerRun(10, func() { Fold(s) }) != 0 {
		t.Error("a folded name should come back as is, without allocating")
	}
}
