package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"hash/fnv"
	"log"
	"os"
	"path/filepath"
	"strings"

	"llmodelrouter/internal/rawjson"
)

// Facts about requests and answers the advisor uses beyond token counts:
// whether a request asked for tools or greedy sampling, a hash to spot
// identical retries, and what an answer actually contained (visible text,
// reasoning, tool calls, tool calls left as raw text).

// recFacts are the request-side Record fields: whether the request asked
// for tools or greedy sampling, and a hash to spot identical retries. Read
// from the body as sent (readFacts), so a model's defaults and overrides
// count.
type recFacts struct {
	tools, toolRequired, greedy bool
	// reqSum: an FNV-1a of the request's messages, prompt and input (has:
	// there was one). Never stored as it is: finish keys it per API key with
	// the data directory's secret (reqDigest), so a stored req_hash can't be
	// matched against guessed prompts, nor across keys.
	reqSum uint64
	has    bool
}

// readRecFacts reads recFacts from a JSON body.
func readRecFacts(req map[string]json.RawMessage) recFacts {
	var f recFacts
	f.tools = usesTools(req) // as routing reads it
	if raw, ok := req["tool_choice"]; ok {
		f.toolRequired = toolChoiceRequired(raw)
	}
	if raw, ok := req["temperature"]; ok && !rawjson.IsNull(raw) { // null is the default, not 0
		var t float64
		if json.Unmarshal(raw, &t) == nil && t == 0 {
			f.greedy = true
		}
	}
	h := fnv.New64a()
	n := 0
	for _, k := range []string{"messages", "prompt", "input"} {
		if raw, ok := req[k]; ok {
			h.Write([]byte(k))
			h.Write(raw)
			n += len(raw)
		}
	}
	if n > 0 {
		f.reqSum, f.has = h.Sum64(), true
	}
	return f
}

// toolChoiceRequired reports a tool_choice that requires a tool call:
// "required", or an object naming one tool (a function, a custom tool, a
// Responses built-in). An allowed_tools object only narrows the choice: it
// requires a call when its mode (Chat: allowed_tools.mode; Responses: mode)
// is "required" (before, every object counted). An object
// without a type doesn't.
func toolChoiceRequired(raw json.RawMessage) bool {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s == "required"
	}
	var c struct {
		Type    json.RawMessage `json:"type"`
		Mode    json.RawMessage `json:"mode"`
		Allowed struct {
			Mode json.RawMessage `json:"mode"`
		} `json:"allowed_tools"`
	}
	var typ string
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) || json.Unmarshal(raw, &c) != nil || json.Unmarshal(c.Type, &typ) != nil || typ == "" {
		return false
	}
	if typ != "allowed_tools" {
		return true
	}
	m := c.Allowed.Mode
	if len(m) == 0 {
		m = c.Mode
	}
	var mode string
	return json.Unmarshal(m, &mode) == nil && mode == "required"
}

// record sets the Record's request facts.
func (f recFacts) record(rec *Record) {
	rec.Tools, rec.ToolRequired, rec.Greedy = f.tools, f.toolRequired, f.greedy
	rec.reqSum, rec.hasReqSum = f.reqSum, f.has
}

// reqDigest is a request's stored fingerprint (Record.ReqHash): HMAC-SHA256
// of its sum under secret, scoped to the API key, the first 8 bytes in hex.
// The retry insights compare it within one key's records only.
func reqDigest(secret []byte, keyID string, sum uint64) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(keyID))
	mac.Write([]byte{0})
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], sum)
	mac.Write(b[:])
	return hex.EncodeToString(mac.Sum(nil)[:8])
}

// fingerprintKeyFile holds the secret reqDigest keys with, in the data
// directory: kept across restarts so a client's fingerprints stay comparable.
const fingerprintKeyFile = "fingerprint.key"

// loadFingerprintKey reads the data directory's fingerprint secret, making
// it (32 random bytes, mode 0600) on first start. One that can't be kept
// (a read-only directory) is made for this run only, and the log says so.
func loadFingerprintKey(dataDir string) []byte {
	path := filepath.Join(dataDir, fingerprintKeyFile)
	if b, err := os.ReadFile(path); err == nil && len(b) == 32 {
		return b
	}
	b := make([]byte, 32)
	rand.Read(b)
	if err := atomicWriteDurable(path, b, 0o600); err != nil {
		log.Printf("request fingerprints: %v; a secret for this run only is used (fingerprints won't match across restarts)", err)
	}
	return b
}

// requestFacts fills the request-side Record fields from a JSON body.
func requestFacts(req map[string]json.RawMessage, rec *Record) {
	readRecFacts(req).record(rec)
	if rec.hasReqSum {
		rec.ReqHash = reqDigest(nil, rec.KeyID, rec.reqSum)
	}
}

// Raw tool-call markup of common chat templates. When it shows up in the
// visible text, the server didn't parse the model's tool call.
var toolTextMarks = [][]byte{[]byte("<tool_call>"), []byte("\\u003ctool_call\\u003e"), []byte("<|tool_call"), []byte("\\u003c|tool_call"), []byte("[TOOL_CALLS]"), []byte("<function=")}

func hasToolText(b []byte) bool {
	for _, m := range toolTextMarks {
		if bytes.Contains(b, m) {
			return true
		}
	}
	return false
}

// The JSON keys whose values say what an event carried.
var (
	textKeys      = []string{"content", "text", "delta", "refusal", "transcript"} // transcript: a spoken answer's (Chat audio deltas)
	reasoningKeys = []string{"reasoning_content", "reasoning"}
)

// nonEmpty reports one of keys holding a non-empty string.
func nonEmpty(ev []byte, keys []string) bool {
	for _, k := range keys {
		if rawjson.ValueAfter(ev, k, func(v []byte) bool { return len(v) > 1 && v[0] == '"' && v[1] != '"' }) {
			return true
		}
	}
	return false
}

// hasToolCall reports a tool call: "tool_calls" holding an object, or a
// Responses function_call or custom_tool_call item.
func hasToolCall(ev []byte) bool {
	return rawjson.ValueAfter(ev, "tool_calls", func(v []byte) bool {
		if len(v) == 0 || v[0] != '[' {
			return false
		}
		v = bytes.TrimLeft(v[1:], " \t\r\n")
		return len(v) > 0 && v[0] == '{'
	}) || rawjson.ValueAfter(ev, "type", func(v []byte) bool {
		return bytes.HasPrefix(v, []byte(`"function_call"`)) || bytes.HasPrefix(v, []byte(`"custom_tool_call"`))
	})
}

// answerTally accumulates what a streamed answer contained.
type answerTally struct {
	text, reasoning int64 // events carrying visible text / reasoning (≈ tokens)
	tools, toolText bool
	audio           bool // chat audio data (an answer spoken without a transcript isn't empty)
}

func (a *answerTally) event(ev []byte) {
	// Responses API reasoning deltas use "delta" too; tell them apart by type.
	reasoningEv := rawjson.ValueAfter(ev, "type", func(v []byte) bool { return bytes.HasPrefix(v, []byte(`"response.reasoning`)) })
	if nonEmpty(ev, reasoningKeys) || (reasoningEv && nonEmpty(ev, textKeys)) {
		a.reasoning++
	} else if nonEmpty(ev, textKeys) {
		a.text++
		if hasToolText(ev) {
			a.toolText = true
		}
	}
	if !a.tools && hasToolCall(ev) {
		a.tools = true
	}
	if !a.audio && rawjson.ValueAfter(ev, "audio", func(v []byte) bool {
		d, _ := rawjson.String(v, "data")
		return d != ""
	}) {
		a.audio = true
	}
}

// apply sets the answer fields of a finished, successful record.
func (a *answerTally) apply(rec *Record) {
	if rec.ReasoningTokens == 0 && a.reasoning > 0 {
		rec.ReasoningTokens, rec.ReasoningEstimated = a.reasoning, true
		if rec.CompletionTokens > 0 {
			rec.ReasoningTokens = min(rec.ReasoningTokens, rec.CompletionTokens)
		}
	}
	rec.ToolText = a.toolText
	rec.NoContent = a.text == 0 && !a.tools && !a.audio // audio
}

// answerFacts reads a non-streamed answer: chat (choices[0].message),
// completions (choices[0].text) or Responses API (output items). It returns
// the size of what was generated (text, reasoning, tool calls), for an
// estimate when the backend reported no usage. Text fields of another type
// than expected (content as a list of parts, an extension's reasoning
// object) are measured, not a reason to read nothing.
func answerFacts(data []byte, rec *Record) int { return answerFactsAt(data, "", rec) }

// answerFactsAt is answerFacts for an endpoint's answer: chat and completions
// read only their choices, Responses only its output ("" reads whichever is
// there). Nothing is decoded into structures: every field is found in place
// (the last of a repeated key, as answerShape checked it) and only text is
// copied, so an answer costs its size however it is shaped, and fields the
// endpoint doesn't use (or answerShape didn't bound) are never read.
func answerFactsAt(data []byte, endpoint string, rec *Record) int {
	if !rawjson.IsObject(data) {
		return 0
	}
	choices := rawjson.Obj(data, "choices")
	output := rawjson.Obj(data, "output")
	useChoices := endpoint == "/chat/completions" || endpoint == "/completions"
	if endpoint == "" {
		n, _, _ := rawjson.ArrayLen(choices, 1)
		useChoices = n > 0
	}
	// Builders, not +=: an answer of many small parts must cost its size, not
	// its size squared.
	var text, reasoning strings.Builder
	tools, toolBytes, seen, audio := false, 0, false, false
	if useChoices {
		// Every choice was generated (n > 1), not only the first.
		rawjson.EachElem(choices, func(c []byte) bool {
			seen = true
			if m := rawjson.Obj(c, "message"); m != nil && !rawjson.IsNull(m) {
				appendJSONText(&text, rawjson.Obj(m, "content"))
				appendJSONText(&text, rawjson.Obj(m, "refusal")) // generated too: counted and not "no content"
				if au := rawjson.Obj(m, "audio"); au != nil && !rawjson.IsNull(au) {
					// Spoken answers come with content null: their
					// transcript is the text generated, and audio-only
					// isn't an empty answer even without one.
					appendJSONText(&text, rawjson.Obj(au, "transcript"))
					audio = true
				}
				if rc := rawjson.Obj(m, "reasoning_content"); rc != nil && !rawjson.IsNull(rc) {
					appendJSONText(&reasoning, rc)
				} else {
					appendJSONText(&reasoning, rawjson.Obj(m, "reasoning"))
				}
				if tc := rawjson.Obj(m, "tool_calls"); tc != nil && !rawjson.IsNull(tc) {
					if n, _, _ := rawjson.ArrayLen(tc, 1); n > 0 {
						tools = true
					}
					toolBytes += len(tc)
				}
				if fc := rawjson.Obj(m, "function_call"); fc != nil && !rawjson.IsNull(fc) {
					tools = true
					var args strings.Builder
					appendJSONText(&args, rawjson.Obj(fc, "arguments"))
					toolBytes += args.Len()
				}
			} else {
				appendJSONText(&text, rawjson.Obj(c, "text"))
			}
			return true
		})
	} else if endpoint == "/responses" || endpoint == "" {
		rawjson.EachElem(output, func(o []byte) bool {
			seen = true
			var typ strings.Builder
			appendJSONText(&typ, rawjson.Obj(o, "type"))
			into := &text
			if typ.String() == "reasoning" {
				into = &reasoning
			}
			rawjson.EachElem(rawjson.Obj(o, "content"), func(part []byte) bool {
				appendJSONText(into, rawjson.Obj(part, "text"))
				appendJSONText(into, rawjson.Obj(part, "refusal")) // a {"type":"refusal"} part
				return true
			})
			if into == &reasoning {
				// A reasoning item's text is usually its summary (the
				// reasoning itself stays with the provider): generated too.
				rawjson.EachElem(rawjson.Obj(o, "summary"), func(part []byte) bool {
					appendJSONText(into, rawjson.Obj(part, "text"))
					return true
				})
			}
			switch typ.String() {
			case "function_call":
				tools = true
				var args strings.Builder
				appendJSONText(&args, rawjson.Obj(o, "arguments"))
				toolBytes += args.Len()
			case "custom_tool_call":
				// A custom tool's call carries free-form input instead of JSON
				// arguments: generated all the same (streams count its deltas).
				tools = true
				var in strings.Builder
				appendJSONText(&in, rawjson.Obj(o, "input"))
				toolBytes += in.Len()
			}
			return true
		})
	}
	if !seen {
		return 0
	}
	if rec.ReasoningTokens == 0 && reasoning.Len() > 0 {
		rec.ReasoningTokens, rec.ReasoningEstimated = int64(reasoning.Len()+3)/4, true
		if rec.CompletionTokens > 0 {
			rec.ReasoningTokens = min(rec.ReasoningTokens, rec.CompletionTokens)
		}
	}
	rec.ToolText = hasToolText([]byte(text.String()))
	rec.NoContent = strings.TrimSpace(text.String()) == "" && !tools && !audio
	return text.Len() + reasoning.Len() + toolBytes
}

// appendJSONText adds a raw JSON value to b as text: a string as itself
// (decoded), null or nothing as nothing, anything else as its raw text (an
// unexpected shape is measured rather than failing the whole read).
func appendJSONText(b *strings.Builder, raw []byte) {
	raw = bytes.TrimSpace(raw)
	switch {
	case len(raw) == 0 || rawjson.IsNull(raw):
	case len(raw) > 1 && raw[0] == '"' && bytes.IndexByte(raw, '\\') < 0:
		b.Write(raw[1 : len(raw)-1])
	case raw[0] == '"':
		var s string
		if json.Unmarshal(raw, &s) == nil {
			b.WriteString(s)
		}
	default:
		b.Write(raw)
	}
}

// strictTools reports a tools list with a function asking for strict
// (schema-constrained) arguments: "strict": true on the function (Chat
// Completions) or on the tool itself (Responses). Counted in place, the
// list bounded by maxTools.
func strictTools(raw []byte) bool {
	strict := false
	rawjson.EachElem(raw, func(t []byte) bool {
		isTrue := func(v []byte) bool { return string(bytes.TrimSpace(v)) == "true" }
		if isTrue(rawjson.Obj(t, "strict")) || isTrue(rawjson.Obj(rawjson.Obj(t, "function"), "strict")) {
			strict = true
			return false
		}
		return true
	})
	return strict
}

// usesTools reports a request with tools (or legacy functions): a list with
// an element, read as a list ([ ] and [] alike); any other value (an object,
// a string: malformed) counts too, so it never reaches a backend without
// tools.
func usesTools(req map[string]json.RawMessage) bool {
	for _, k := range []string{"tools", "functions"} {
		if raw, ok := req[k]; ok && len(bytes.TrimSpace(raw)) > 0 && !rawjson.IsNull(raw) {
			if n, _, isArr := rawjson.ArrayLen(raw, maxTools); !isArr || n > 0 {
				return true
			}
		}
	}
	return false
}

// requestNeeds lists the request features of capabilities it uses: tools
// (or legacy functions), images in the input (vision), and a JSON schema
// for the answer (structured_output).
func requestNeeds(req map[string]json.RawMessage) []string {
	var need []string
	if usesTools(req) {
		need = append(need, "tools")
	}
	if raw, ok := req["tools"]; ok && strictTools(raw) {
		need = append(need, "strict_tools")
	}
	for _, k := range []string{"messages", "input", "prompt"} {
		// Structural, so escapes ("\u0069mage_url") don't hide an image.
		// A prompt too deep or large to read in full may hold an image past
		// where the scan stopped: it needs vision too (fail closed).
		if raw, ok := req[k]; ok {
			if sp := scanPrompt(raw, k); sp.image || sp.over {
				need = append(need, "vision")
				break
			}
		}
	}
	// Format types read exactly (rawjson.String), as the backend reads them:
	// {"type":"json_schema","Type":"text"} still needs structured output.
	if t, _ := rawjson.String(req["response_format"], "type"); t == "json_schema" {
		need = append(need, "structured_output")
	} else if t, _ := rawjson.String(rawjson.Obj(req["text"], "format"), "type"); t == "json_schema" {
		need = append(need, "structured_output")
	}
	return need
}
