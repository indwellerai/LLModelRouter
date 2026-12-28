package main

// Fuzz targets for the parsers at the router's protocol boundaries. `go test`
// runs each on its seed corpus; `go test -fuzz=FuzzName` explores further.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"llmodelrouter/internal/rawjson"
	"llmodelrouter/internal/sse"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func FuzzStreamObserver(f *testing.F) {
	for _, s := range []string{
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n",
		"data: [DONE]\n\n",
		"data: {\"type\":\"response.completed\"}\n\n",
		"event: x\ndata: {\"choices\":[{\"index\":9999999,\"finish_reason\":\"stop\"}]}\n\n",
		"data: {\"error\":{\"message\":\"boom\"}}\n\n",
		": keep-alive\n\n",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var o streamObserver
		var rec Record
		br := bufio.NewReader(bytes.NewReader(data))
		var ev []byte
		for {
			line, err := sse.ReadLine(br, 1<<20, nil)
			ev = append(ev, line...)
			if len(bytes.TrimRight(line, "\r\n")) == 0 || err != nil {
				o.event(ev)
				inspectEvent(ev, &rec, true)
				ev = ev[:0]
			}
			if err != nil {
				break
			}
		}
		if len(o.choices) > maxChoices {
			t.Fatalf("choices map grew to %d", len(o.choices))
		}
		if rec.PromptTokens < 0 || rec.CompletionTokens < 0 {
			t.Fatalf("negative usage %+v", rec)
		}
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add([]byte(`{"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`))
	f.Add([]byte(`{"trusted_proxies":["10.0.0.0/8"],"tls_cert":"a","tls_key":"b","models":[]}`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, data []byte) {
		c, err := parseConfig(data)
		if err != nil {
			return
		}
		// Whatever parses must round-trip through a save.
		out, _ := json.Marshal(c)
		if _, err := parseConfig(out); err != nil {
			t.Fatalf("a valid config didn't round-trip: %v\n%s", err, out)
		}
	})
}

func FuzzApplyParams(f *testing.F) {
	f.Add(`{"temperature":0.2,"chat_template_kwargs":{"a":1}}`, `{"chat_template_kwargs":{"b":2}}`, `{"top_p":null}`)
	f.Fuzz(func(t *testing.T, req, defs, ovs string) {
		var r, d, o map[string]json.RawMessage
		if json.Unmarshal([]byte(req), &r) != nil || json.Unmarshal([]byte(defs), &d) != nil || json.Unmarshal([]byte(ovs), &o) != nil || r == nil {
			return
		}
		applyParams(r, "/chat/completions", d, o)
		if _, err := json.Marshal(r); err != nil {
			t.Fatalf("result isn't valid JSON: %v", err)
		}
		for k, v := range o {
			if _, ok := r[k]; ok == rawjson.IsNull(v) && !isJSONObject(v) {
				t.Fatalf("override %s not applied", k)
			}
		}
	})
}

func FuzzMultipart(f *testing.F) {
	f.Add("--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nwhisper\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.wav\"\r\n\r\nRIFF\r\n--b--\r\n", "b")
	f.Fuzz(func(t *testing.T, body, boundary string) {
		form, err := parseMultipartForm([]byte(body), boundary)
		if err != nil {
			return
		}
		out, ctype, err := form.build("upstream-model")
		if err != nil {
			return
		}
		_, params, _ := strings.Cut(ctype, "boundary=")
		again, err := parseMultipartForm(out, params)
		if err != nil {
			t.Fatalf("rebuilt form doesn't parse: %v", err)
		}
		if form.value("model") != "" && again.value("model") != "upstream-model" {
			t.Fatalf("model not rewritten: %q", again.value("model"))
		}
	})
}

func FuzzEachLineReverse(f *testing.F) {
	f.Add([]byte("a\nb\n\nccc\n"), 2)
	f.Add([]byte(strings.Repeat("x", 70000)+"\nend"), 100)
	f.Fuzz(func(t *testing.T, data []byte, maxLine int) {
		if maxLine < 1 || maxLine > 1<<20 {
			return
		}
		path := filepath.Join(t.TempDir(), "f")
		os.WriteFile(path, data, 0o600)
		var want []string
		for _, l := range strings.Split(string(data), "\n") {
			if l != "" && len(l) <= maxLine {
				want = append([]string{l}, want...)
			}
		}
		var got []string
		if _, err := eachLineReverse(path, maxLine, func(l []byte) bool { got = append(got, string(l)); return true }); err != nil {
			t.Fatal(err)
		}
		if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
			t.Fatalf("got %q want %q", got, want)
		}
	})
}

// FuzzHostedScan: the in-place hosted-reference scan never misses a
// reference that decoding the field into a tree (the original approach, with the same
// schema exception) finds. It may find more (a repeated key), never less.
func FuzzHostedScan(f *testing.F) {
	for _, s := range []string{
		`[{"role":"user","content":[{"type":"file","file":{"file_id":"file-1"}}]}]`,
		`[{"type":"file_search","vector_store_ids":["vs_1"]}]`,
		`[{"type":"function","function":{"parameters":{"examples":[{"file_id":"x"}]}}}]`,
		`[{"a":{"file@@u005fid":"x"}}]`,
		`{"code_interpreter":{"file_ids":["f"]}}`,
		`[{"type":"code_interpreter","container":"cntr_1"}]`,
		`[{"type":"code_interpreter_call","container_id":"cntr_1"}]`,
		`[{"role":"assistant","audio":{"id":"audio_1"}}]`,
		`[{"role":"assistant","audio":{"id":"audio_1","Id":""}}]`,
		`[{"role":"assistant","audio":{"i@@u0064":"audio_1"}}]`,
	} {
		f.Add(strings.ReplaceAll(s, "@@", "\\"), false)
		f.Add(strings.ReplaceAll(s, "@@", "\\"), true)
	}
	var ref func(v any, tools bool, depth int) bool
	ref = func(v any, tools bool, depth int) bool {
		switch t := v.(type) {
		case map[string]any:
			for k, x := range t {
				switch k {
				case "file_id":
					if s, ok := x.(string); ok && s != "" {
						return true
					}
				case "file_ids", "vector_store_ids":
					if l, ok := x.([]any); ok && len(l) > 0 {
						return true
					}
				case "container", "container_id":
					if s, ok := x.(string); ok && s != "" && (k == "container_id" || tools) {
						return true
					}
				case "audio":
					if o, ok := x.(map[string]any); ok {
						if s, ok := o["id"].(string); ok && s != "" {
							return true
						}
					}
				}
				if tools && clientSchemaKeys[k] {
					continue
				}
				if ref(x, tools, depth+1) {
					return true
				}
			}
		case []any:
			for _, x := range t {
				if ref(x, tools, depth+1) {
					return true
				}
			}
		}
		return false
	}
	f.Fuzz(func(t *testing.T, s string, tools bool) {
		if len(s) > 1<<16 || !json.Valid([]byte(s)) {
			return
		}
		field := "messages"
		if tools {
			field = "tools"
		}
		got, err := hostedRef(map[string]json.RawMessage{field: json.RawMessage(s)})
		if err != nil {
			return // refused: nothing passes unchecked
		}
		var v any
		json.Unmarshal([]byte(s), &v)
		if ref(v, tools, 0) && got == "" {
			t.Fatalf("missed a reference in %s", s)
		}
	})
}

// FuzzSplitGuard: however a text containing the key is cut into stream
// deltas, the deltas the guard lets through never join into the key.
func FuzzSplitGuard(f *testing.F) {
	const key = "sk-FUZZKEY-0123456789"
	f.Add("before "+key+" after", uint8(3), uint8(7))
	f.Add(key+key, uint8(1), uint8(2))
	// A repeated suffix after the full synthetic key crosses chunk boundaries.
	f.Add(key+key[7:], uint8('K'), uint8(2))
	f.Fuzz(func(t *testing.T, text string, a, b uint8) {
		g := newSplitGuard(key)
		var sent strings.Builder
		cuts := []int{int(a), int(b)}
		for i := 0; len(text) > 0; i++ {
			n := min(len(text), cuts[i%2]%12+1)
			frag := text[:n]
			text = text[n:]
			data, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]string{"content": frag}}}})
			if strings.Contains(frag, key) {
				continue // a key inside one event is maskEvent's job
			}
			// As the relay drives it: held until enough text
			// followed, dropped if the key completes, sent unchanged at the end.
			if _, cut := g.check(data); cut {
				continue
			}
			g.push([]byte(frag), false, true)
			for p := g.next(false); p != nil; p = g.next(false) {
				sent.Write(p)
			}
		}
		for p := g.next(true); p != nil; p = g.next(true) {
			sent.Write(p)
		}
		if strings.Contains(sent.String(), key) {
			t.Fatalf("the key got through: %q", sent.String())
		}
	})
}

// FuzzSplitGuardStreams: across interleaved streams (content, tool
// arguments, Responses items), the text the guard lets through never holds
// the key in any one stream.
func FuzzSplitGuardStreams(f *testing.F) {
	f.Add(auditKey+" and "+auditKey, uint8(5), uint8(3), uint8(7))
	f.Fuzz(func(t *testing.T, text string, a, b, c uint8) {
		g := newSplitGuard(auditKey)
		sent := map[string]*strings.Builder{}
		type held struct{ stream, frag string }
		var pending []held
		cuts := []int{int(a), int(b), int(c)}
		streams := []string{"content", "tool", "responses"}
		for i := 0; len(text) > 0; i++ {
			n := min(len(text), cuts[i%3]%9+1)
			frag := text[:n]
			text = text[n:]
			if strings.Contains(frag, auditKey) {
				continue
			}
			st := streams[(i/2)%3]
			var data []byte
			switch st {
			case "content":
				data, _ = json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]string{"content": frag}}}})
			case "tool":
				data, _ = json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"tool_calls": []any{map[string]any{"index": 1, "function": map[string]string{"arguments": frag}}}}}}})
			default:
				data, _ = json.Marshal(map[string]any{"type": "response.output_text.delta", "item_id": "it", "delta": frag})
			}
			hold, cut := g.check(data)
			switch {
			case cut:
				pending = nil
			case hold:
				pending = append(pending, held{st, frag})
			default:
				for _, p := range append(pending, held{st, frag}) {
					if sent[p.stream] == nil {
						sent[p.stream] = &strings.Builder{}
					}
					sent[p.stream].WriteString(p.frag)
				}
				pending = nil
			}
		}
		for st, s := range sent {
			if strings.Contains(s.String(), auditKey) {
				t.Fatalf("stream %s got the key: %q", st, s.String())
			}
		}
	})
}

func FuzzPromptScan(f *testing.F) {
	f.Add(`"\uD800"`) // Unpaired surrogate in a JSON string.
	f.Add(`[{"role":"user","content":[{"type":"text","text":"h\u00e9llo \ud83d\ude00 \"q\" \\ \/"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAA"}}]}]`)
	f.Add(`[1,2,[3,4.5e3]]`)
	f.Add(`{"data":"x","url":"y","n":-1,"t":true,"z":null}`)
	f.Fuzz(func(t *testing.T, s string) {
		// Invalid UTF-8 decodes to U+FFFD (3 bytes) in the tree walk; the
		// scanner counts the byte. Prompts are UTF-8: compare those only.
		if !json.Valid([]byte(s)) || len(s) > 4096 || !utf8.ValidString(s) {
			return
		}
		for _, k := range []string{"messages", "prompt", "tools"} {
			req := map[string]json.RawMessage{k: json.RawMessage(s)}
			if strings.Count(s, "[")+strings.Count(s, "{") > scanMaxDepth {
				continue // counted by size instead
			}
			if got, want := promptChars("/chat/completions", req), tokenPromptChars(req); got != want {
				t.Fatalf("%s under %q: scanner %d, decoder %d", s, k, got, want)
			}
		}
	})
}

// tokenPromptChars counts like the original tree walk, but over json.Decoder
// tokens, so duplicate keys count as the scanner sees them (a map keeps one).
// It's the oracle for the scanner.
func tokenPromptChars(req map[string]json.RawMessage) int {
	n := 0
	for _, k := range promptFields {
		raw, ok := req[k]
		if !ok {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		schema := k == "tools" || k == "functions" // keys and literals count too
		var value func(key string) int
		value = func(key string) int {
			tok, err := dec.Token()
			if err != nil {
				return 0
			}
			switch x := tok.(type) {
			case json.Delim:
				c := 0
				if x == '[' {
					for dec.More() {
						c += value(key)
					}
				} else {
					for dec.More() {
						kt, _ := dec.Token()
						if schema {
							c += len(kt.(string))
						}
						c += value(kt.(string))
					}
				}
				dec.Token() // closing delimiter
				return c
			case string:
				if !schema && isMedia(key, x) { // a schema holds no media
					if inlineText(key, x) { // a data: URL that isn't base64 counts its text too
						return mediaChars + len(x)
					}
					return mediaChars
				}
				return len(x)
			case json.Number:
				if schema {
					return len(x.String())
				}
				if key == "prompt" || key == "input" {
					return 4
				}
			case bool:
				if schema {
					return len(strconv.FormatBool(x))
				}
			case nil:
				if schema {
					return 4
				}
			}
			return 0
		}
		n += value(k)
	}
	return n
}

// FuzzSplitGuardShort is FuzzSplitGuard for a short key (H4).
func FuzzSplitGuardShort(f *testing.F) {
	const key = "pass1234"
	f.Add("my "+key+" ok", uint8(3), uint8(4))
	f.Add(key+key, uint8(1), uint8(2))
	f.Add("pass pass1 pass12 "+key, uint8(0), uint8(5))
	f.Fuzz(func(t *testing.T, text string, a, b uint8) {
		g := newSplitGuard(key)
		var sent strings.Builder
		cuts := []int{int(a), int(b)}
		for i := 0; len(text) > 0; i++ {
			n := min(len(text), cuts[i%2]%6+1)
			frag := text[:n]
			text = text[n:]
			data, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]string{"content": frag}}}})
			if strings.Contains(frag, key) {
				continue // a key inside one event is maskEvent's job
			}
			// As the relay drives it: held until enough text
			// followed, dropped if the key completes, sent unchanged at the end.
			if _, cut := g.check(data); cut {
				continue
			}
			g.push([]byte(frag), false, true)
			for p := g.next(false); p != nil; p = g.next(false) {
				sent.Write(p)
			}
		}
		for p := g.next(true); p != nil; p = g.next(true) {
			sent.Write(p)
		}
		if strings.Contains(sent.String(), key) {
			t.Fatalf("the key got through: %q", sent.String())
		}
	})
}

// FuzzMonthSum: a summary that passes valid() never breaks merging.
func FuzzMonthSum(f *testing.F) {
	f.Add(`{"key_aggs":{"k":{"2026-01-01":null}}}`)
	f.Add(`{"days":[{"day":"2026-01-01","user":"u","model":"m","agg":{"requests":1}}],"key_days":{"k":{"2026-01-01":3}}}`)
	f.Fuzz(func(t *testing.T, s string) {
		var sum monthSum
		if json.Unmarshal([]byte(s), &sum) != nil || !sum.valid() {
			return
		}
		u := &Usage{days: map[aggKey]*Agg{}, lastUsed: map[string]time.Time{}, keyDays: map[string]map[string]int64{}}
		u.mergeSum(&sum)
	})
}

// FuzzMaskJSON: masking keeps valid JSON valid and leaves no string (or
// key) holding the key, however it was escaped.
func FuzzMaskJSON(f *testing.F) {
	f.Add(`{"a":"sk-fuzz-key-1","b":["x","\u0073k-fuzz-key-1"]}`)
	f.Add(`{"\u0073k-fuzz-key-1":1}`)
	f.Add(`["sk-fuzz-k\u0065y-1 and more", 2, null]`)
	f.Fuzz(func(t *testing.T, s string) {
		const key = "sk-fuzz-key-1"
		if !json.Valid([]byte(s)) {
			return
		}
		out := maskSecret([]byte(s), key)
		if !json.Valid(out) {
			t.Fatalf("%q became invalid: %q", s, out)
		}
		var walk func(any)
		walk = func(v any) {
			switch x := v.(type) {
			case string:
				if strings.Contains(x, key) {
					t.Fatalf("%q: key left in %q", s, out)
				}
			case []any:
				for _, e := range x {
					walk(e)
				}
			case map[string]any:
				for k, e := range x {
					walk(k)
					walk(e)
				}
			}
		}
		var v any
		d := json.NewDecoder(bytes.NewReader(out))
		d.UseNumber()
		if d.Decode(&v) == nil {
			walk(v)
		}
	})
}

// FuzzSplitGuardManyStreams: however many streams end like the key, and
// whichever one completes it, what the guard lets through never holds the key.
func FuzzSplitGuardManyStreams(f *testing.F) {
	f.Add(uint16(300), uint16(299), uint8(3))
	f.Add(uint16(10), uint16(3), uint8(5))
	f.Add(uint16(257), uint16(256), uint8(3))
	f.Fuzz(func(t *testing.T, streams, target uint16, cut uint8) {
		const key = "sk-FUZZ-MANY-0123456789"
		n := int(streams%400) + 1
		c := int(cut)%(len(key)-1) + 1
		g := newSplitGuard(key)
		sent := map[int]string{}
		var held [][2]string
		send := func(i int, frag string) bool {
			data := []byte(fmt.Sprintf(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":%d,"function":{"arguments":%q}}]}}]}`, i, frag))
			hold, drop := g.check(data)
			switch {
			case drop:
				held = nil
				return !g.overflow
			case hold:
				held = append(held, [2]string{fmt.Sprint(i), frag})
			default:
				for _, h := range held {
					var j int
					fmt.Sscan(h[0], &j)
					sent[j] += h[1]
				}
				held = nil
				sent[i] += frag
			}
			return true
		}
		for i := range n {
			if !send(i, key[:c]) {
				return // the stream was ended: nothing more reaches the client
			}
		}
		if !send(int(target)%n, key[c:]) {
			return
		}
		for i, s := range sent {
			if strings.Contains(s, key) {
				t.Fatalf("stream %d got the key", i)
			}
		}
	})
}

// usableChoices never lets more than maxToolCalls through, and an answer it
// accepts is one answerFacts can read.
func FuzzUsableChoices(f *testing.F) {
	for _, s := range []string{
		`[{"index":0,"message":{"content":"hi","tool_calls":[{},{}]}}]`,
		`[{"index":0,"message":"x"}]`,
		`[{"message":{"content":[{"text":"a"}],"reasoning":{"a":1}}},{"text":"b"}]`,
		`[{"index":0,"message":{"tool_calls":[{}],"tool_calls":null}}]`,
		`[{"index":0,"message":{"Tool_Calls":[{},{}],"content":"hi"}}]`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if !json.Valid(raw) || !usableChoices(raw, "") {
			return
		}
		var rec Record
		body := append(append([]byte(`{"choices":`), raw...), '}')
		answerFacts(body, &rec)
		var e struct {
			Choices []struct {
				Message *struct {
					ToolCalls listSize `json:"tool_calls"`
				} `json:"message"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(body, &e); err != nil {
			t.Fatalf("accepted %s, which doesn't decode: %v", raw, err)
		}
		n := 0
		for _, c := range e.Choices {
			if c.Message != nil {
				n += c.Message.ToolCalls.n
			}
		}
		if n > maxToolCalls {
			t.Fatalf("%d tool calls accepted", n)
		}
	})
}

// listSize measures a JSON list where it lies: how many elements and bytes.
// A struct-decode reference for the tool-call bound above (the router reads
// answers in place, not through it).
type listSize struct{ n, bytes int }

func (l *listSize) UnmarshalJSON(b []byte) error {
	if rawjson.IsNull(b) {
		*l = listSize{}
		return nil
	}
	n, _, _ := rawjson.ArrayLen(b, maxToolCalls)
	*l = listSize{n, len(b)}
	return nil
}

// Whole answers (any mix of endpoint fields, repeated keys) are read within
// their size, and what's read is what answerShape checked.
func FuzzAnswerEnvelope(f *testing.F) {
	for _, s := range []string{
		`{"choices":[{"index":0,"message":{"content":"a"}}],"output":[{"content":[{"text":"b"}]}]}`,
		`{"choices":[{"message":{"content":"x"}}],"choices":[{"text":"y","finish_reason":"stop"}],"usage":{"total_tokens":3}}`,
		`{"output":[{"type":"reasoning","content":[{"text":"r"}]}],"status":"completed","usage":{"input_tokens":1}}`,
		`{"Choices":[{"message":{"content":"z"}}],"choices":[]}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if !json.Valid(data) {
			return
		}
		for _, ep := range []string{"/chat/completions", "/responses", ""} {
			var rec Record
			n := answerFactsAt(data, ep, &rec)
			if n < 0 || n > len(data) {
				t.Fatalf("%s: measured %d of a %d-byte answer", ep, n, len(data))
			}
		}
		parseFinish(data)
		bufferedUsage(data)
	})
}

// FuzzExactReaders: what the trust checks read agrees with an exact decode
// of the same JSON (map keys are exact; the last repeated key wins).
func FuzzExactReaders(f *testing.F) {
	for _, s := range []string{
		`{"type":"item_reference","id":"a","ID":""}`,
		`{"id":"a","Id":"b","iD":"c"}`,
		`{"type":"mcp","Type":"function"}`,
		`{"id":"x","id":"y"}`,
		`{"type":"json_schema","TYPE":"text"}`,
		`{"content":"x","Content":""}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) > 4096 || !json.Valid([]byte(s)) {
			return
		}
		var m map[string]json.RawMessage
		if json.Unmarshal([]byte(s), &m) != nil {
			return
		}
		for _, k := range []string{"id", "type", "content"} {
			var want string
			wantOK := false
			if v, ok := m[k]; ok {
				wantOK = json.Unmarshal(v, &want) == nil
			}
			got, gotOK := rawjson.String([]byte(s), k)
			if gotOK != wantOK || got != want {
				t.Fatalf("%s in %s: got %q,%v want %q,%v", k, s, got, gotOK, want, wantOK)
			}
		}
		wantID, _ := rawjson.String([]byte(s), "id")
		if got := convID(json.RawMessage(s)); got != wantID {
			t.Fatalf("convID %q, want %q", got, wantID)
		}
	})
}

// FuzzObserverExact: the observer only ends a Responses stream on an event
// whose exact type is terminal, whatever case variants it carries.
func FuzzObserverExact(f *testing.F) {
	for _, s := range []string{
		`{"type":"response.output_text.delta","Type":"response.completed","delta":"x","response":{"status":"completed","output":[]}}`,
		`{"type":"response.completed","response":{"status":"completed","output":[]}}`,
		`{"TYPE":"response.completed","response":{"status":"completed","output":[]}}`,
		`{"type":"response.completed","response":{"status":"completed","Status":"x","output":[]}}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) > 4096 || strings.ContainsAny(s, "\r\n") {
			return
		}
		var o streamObserver
		o.endpoint = "/responses"
		o.event([]byte("data: " + s + "\n\n"))
		if !o.terminal || o.errMsg != "" {
			return
		}
		typ, _ := rawjson.String([]byte(s), "type")
		if typ != "response.completed" && typ != "response.incomplete" && typ != "response.failed" && s != "[DONE]" {
			t.Fatalf("ended on %q (exact type %q)", s, typ)
		}
	})
}

// FuzzModelIDs: any bytes end at once, and a valid list reads as an exact
// decode of its data[].id would.
func FuzzModelIDs(f *testing.F) {
	for _, s := range []string{`{"data":[}}`, `{"data":[{"id":"a"}]}`, `{"data":[],"Data":[{"id":"x"}]}`, `{"data":[{"id":"a","aliases":["b"]}]}x`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 1<<14 {
			return
		}
		done := make(chan struct{})
		var ids []string
		var err error
		go func() { var l modelList; l, err = parseModelList(b); ids = l.ids; close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("parseModelList looped on %q", b)
		}
		if err != nil {
			return
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(b, &m) != nil {
			t.Fatalf("accepted invalid JSON %q", b)
		}
		var want []string
		var elems []json.RawMessage
		if json.Unmarshal(m["data"], &elems) == nil {
			for _, e := range elems {
				var obj map[string]json.RawMessage
				var id string
				if json.Unmarshal(e, &obj) == nil && json.Unmarshal(obj["id"], &id) == nil {
					want = append(want, id)
				} else {
					// A list is accepted only when every entry
					// has an id (parseModelList).
					t.Fatalf("%q: accepted an entry without an id: %s", b, e)
				}
			}
		}
		if fmt.Sprint(ids) != fmt.Sprint(want) && !(len(ids) == 0 && len(want) == 0) {
			t.Fatalf("%q: ids %q, want %q", b, ids, want)
		}
	})
}

// L1: Repeated finds every exact repeat in a raw value, at any depth.
func FuzzRepeated(f *testing.F) {
	for _, s := range []string{`{"a":1,"a":2}`, `{"a":{"b":1,"b":1}}`, `[{"x":1},{"x":1,"y":[{"z":1,"\u007a":2}]}]`, `{"a":1}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 1<<12 || !json.Valid(b) || rawjson.Depth(b) > 12 {
			return
		}
		var v any
		_, found := rawjson.Repeated(b, &v)
		if want := a116HasRepeat(json.NewDecoder(bytes.NewReader(b))); found != want {
			t.Fatalf("%q: found %v, want %v", b, found, want)
		}
	})
}

// a116HasRepeat scans one JSON value with the decoder's tokens for an
// object holding a key twice.
func a116HasRepeat(dec *json.Decoder) bool {
	tok, err := dec.Token()
	if err != nil {
		return false
	}
	switch tok {
	case json.Delim('{'):
		seen := map[string]bool{}
		repeat := false
		for dec.More() {
			k, _ := dec.Token()
			key := k.(string)
			if seen[key] {
				repeat = true
			}
			seen[key] = true
			if a116HasRepeat(dec) {
				repeat = true
			}
		}
		dec.Token()
		return repeat
	case json.Delim('['):
		repeat := false
		for dec.More() {
			if a116HasRepeat(dec) {
				repeat = true
			}
		}
		dec.Token()
		return repeat
	}
	return false
}
