package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"llmodelrouter/internal/rawjson"
)

// jsonAnswers are the endpoints whose successful answer is always a JSON
// object (or an SSE stream). Anything else from them (an HTML error page
// behind a 200, plain text, null) is relayed as an upstream error, never
// passed through as binary. (A rerank answer may also be a bare list:
// TEI-style servers send one.)
var jsonAnswers = map[string]bool{
	"/chat/completions": true, "/completions": true, "/responses": true, "/embeddings": true, "/moderations": true,
	"/rerank": true, "/score": true, "/images/generations": true, "/images/edits": true, "/images/variations": true,
}

// errorEnvelope reports whether a JSON answer is only an error (a non-null
// top-level "error" and none of the result fields of the jsonAnswers
// endpoints), and its message.
func errorEnvelope(data []byte) (string, bool) {
	errRaw, ok := rawjson.Field(data, "error")
	if !ok || len(errRaw) == 0 || rawjson.IsNull(errRaw) {
		return "", false
	}
	for _, k := range []string{"choices", "output", "data", "results", "text"} { // text: a transcription's
		if v, ok := rawjson.Field(data, k); ok && len(v) > 0 && !rawjson.IsNull(v) { // "text": null is no result
			return "", false
		}
	}
	return errorMessage(errRaw), true
}

// textTranscript are the transcription response_format values answered as
// text rather than JSON.
var textTranscript = map[string]bool{"text": true, "srt": true, "vtt": true}

// transcriptOK reports a JSON transcription or translation: an object whose
// text is a string.
func transcriptOK(data []byte) bool {
	_, ok := rawjson.String(data, "text")
	return ok && rawjson.IsObject(data)
}

// validAnswer reports whether a buffered answer is valid JSON, and for a
// success from the jsonAnswers endpoints, a JSON object. A success must be
// valid UTF-8 too: json.Valid takes any bytes inside a
// string, and the answer is relayed as it came, so a client's strict decoder
// would fail on what the router counted as a success.
func validAnswer(data []byte, endpoint string, status int) bool {
	if !json.Valid(data) || (status < 300 && !utf8.Valid(data)) {
		return false
	}
	if !jsonAnswers[endpoint] || status >= 300 {
		return true
	}
	t := bytes.TrimLeft(data, " \t\r\n")
	return bytes.HasPrefix(t, []byte("{")) || (endpoint == "/rerank" && bytes.HasPrefix(t, []byte("[")))
}

// isEventStream reports a text/event-stream Content-Type, in any case (media
// types are case-insensitive: TEXT/EVENT-STREAM is one too).
func isEventStream(ctype string) bool {
	return strings.EqualFold(mediaType(ctype), "text/event-stream")
}

// isJSONType reports a JSON Content-Type: application/json and the
// structured forms (application/problem+json, ...), in any case, its
// parameters aside. APPLICATION/JSON is JSON too: read as binary, an error
// body would be relayed as a success.
func isJSONType(ctype string) bool {
	return strings.Contains(strings.ToLower(mediaType(ctype)), "json")
}

// mediaType is a Content-Type without its parameters.
func mediaType(ctype string) string {
	t, _, _ := strings.Cut(ctype, ";")
	return strings.TrimSpace(t)
}

// inferenceEndpoints are the POST endpoints (below /v1) the router forwards.
// An API key grants inference, not whatever else a backend exposes under /v1;
// config extra_endpoints opts in more.
var inferenceEndpoints = map[string]bool{
	"/chat/completions": true, "/completions": true, "/responses": true, "/embeddings": true, "/moderations": true,
	"/audio/transcriptions": true, "/audio/translations": true, "/audio/speech": true,
	"/images/generations": true, "/images/edits": true, "/images/variations": true,
	"/rerank": true, "/score": true,
}

func endpointAllowed(ep string, cfg *Config) bool {
	return inferenceEndpoints[ep] || slicesContains(cfg.ExtraEndpoints, ep)
}

// upstreamID is the backend's own ID for a request (x-request-id, as OpenAI
// and many servers send it), kept so its operators can find the request.
// Only a short run of plain characters is kept.
func upstreamID(h http.Header, secret string) string {
	for _, k := range []string{"X-Request-Id", "Request-Id", "Openai-Request-Id"} {
		v := h.Get(k)
		if v == "" || len(v) > 128 || holdsSecret(v, secret) {
			continue // (an ID echoing the backend's key would end up in records and logs)
		}
		ok := true
		for _, c := range v {
			if c <= ' ' || c > '~' {
				ok = false
				break
			}
		}
		if ok {
			return v
		}
	}
	return ""
}

// outputItemsOK reports a Responses output list whose items are what an SDK
// reads: objects with a non-empty string type, and for the kinds SDKs decode into
// fixed types (outputItemOK), the fields they read of the right types. Other
// kinds and extra fields are the provider's. An empty list is fine; [null]
// or [42] isn't. Used for buffered answers and terminal stream events alike.
func outputItemsOK(output []byte) bool {
	ok := true
	rawjson.EachElem(output, func(item []byte) bool {
		typ, typed := rawjson.String(item, "type")
		ok = rawjson.IsObject(item) && typed && typ != "" && outputItemOK(typ, item)
		return ok
	})
	return ok
}

// outputItemOK checks the known fields of a message (content: a list of
// parts with a type; an output_text part's text and a refusal part's refusal
// strings) and of a function or custom tool call (name, call_id, and
// arguments or input strings). Every caller checks a finished item (the
// final output, output_item.done), so a message needs its content whatever
// its status says (an in_progress one was let through, and
// certified a final answer without one). Bounded: it reads those fields in
// place, building nothing.
func outputItemOK(typ string, item []byte) bool {
	switch typ {
	case "message":
		content, has := rawjson.Field(item, "content")
		if !has {
			return false // (an empty list is a message: one that says nothing)
		}
		if !bytes.HasPrefix(bytes.TrimSpace(content), []byte("[")) {
			return false
		}
		ok := true
		rawjson.EachElem(content, func(part []byte) bool {
			ok = contentPartOK(part)
			return ok
		})
		return ok
	case "function_call", "custom_tool_call":
		// A call the client can run (its name) and answer: the result goes
		// back with the call's call_id.
		input := "arguments"
		if typ == "custom_tool_call" {
			input = "input"
		}
		args, hasArgs := rawjson.Field(item, input)
		return rawjson.NonEmptyString(item, "name") && rawjson.NonEmptyString(item, "call_id") && hasArgs && rawString(args)
	}
	return true
}

// contentPartOK checks a message's content part as SDKs read it: an object
// with a string type, an output_text part's text and a refusal part's
// refusal strings. Other part types are the provider's. Used for parts in a
// finished output item and for response.content_part.done alike. The data
// is already valid JSON: an object is one that starts so.
func contentPartOK(part []byte) bool {
	ptype, typed := rawjson.Field(part, "type")
	if !bytes.HasPrefix(bytes.TrimSpace(part), []byte("{")) || !typed || !rawString(ptype) || isJSONString(ptype, "") {
		return false
	}
	field := ""
	switch {
	case isJSONString(ptype, "output_text"):
		field = "text"
	case isJSONString(ptype, "refusal"):
		field = "refusal"
	default:
		return true
	}
	v, has := rawjson.Field(part, field)
	return has && rawString(v)
}

// isJSONString reports a JSON string value that decodes to want: compared
// in place unless it has escapes ("out\u0070ut_text" is "output_text" too),
// decoded then.
func isJSONString(v []byte, want string) bool {
	v = bytes.TrimSpace(v)
	if bytes.IndexByte(v, '\\') < 0 {
		return len(v) == len(want)+2 && v[0] == '"' && string(v[1:len(v)-1]) == want
	}
	var s string
	return json.Unmarshal(v, &s) == nil && s == want
}

// rawString reports a JSON value that is a string (read in place: the
// value is already known to be valid JSON).
func rawString(v []byte) bool {
	v = bytes.TrimSpace(v)
	return len(v) >= 2 && v[0] == '"'
}

// embeddingInputs counts the inputs of an embeddings request: a list is one
// per element (strings, token lists, llama.cpp's multimodal objects, or any
// other element), except a list of only token IDs, which is one input; any
// other value is one. 0 only when there is none (no input, an empty list):
// the answer's count isn't checked then. Previously, a shape it didn't
// know was 0 too, which passed max_batch_inputs and took one slot however
// many inputs it held.
func embeddingInputs(raw json.RawMessage) int {
	raw = bytes.TrimSpace(raw)
	switch {
	case len(raw) == 0 || rawjson.IsNull(raw):
		return 0
	case raw[0] != '[':
		return 1
	}
	n, first, ok := rawjson.ArrayLen(raw, 1<<20)
	switch {
	case !ok || n == 0:
		return 0
	case first == '-' || (first >= '0' && first <= '9'):
		numbers := true
		rawjson.EachElem(raw, func(e []byte) bool {
			e = bytes.TrimSpace(e)
			numbers = len(e) > 0 && (e[0] == '-' || (e[0] >= '0' && e[0] <= '9'))
			return numbers
		})
		if numbers {
			return 1 // one input given as token IDs
		}
	}
	return n
}

// rerankDocs is a rerank request's documents: documents (the OpenAI-style
// APIs: vLLM, Cohere, Jina), or texts (Hugging Face TEI's own API). Both in
// one request are refused (prepareFrom).
func rerankDocs(req map[string]json.RawMessage) json.RawMessage {
	if raw, ok := req["documents"]; ok {
		return raw
	}
	return req["texts"]
}

// rerankWant reads what a rerank request says of its answer: how many
// documents it ranks, and top_n (0 when absent or unreadable).
func rerankWant(req map[string]json.RawMessage) (docs, topN int) {
	if n, _, ok := rawjson.ArrayLen(rerankDocs(req), 1<<20); ok {
		docs = n
	}
	json.Unmarshal(req["top_n"], &topN)
	return docs, max(topN, 0)
}

// scorePairs counts the pairs a score request scores: text_1 against text_2
// (or queries against documents), a string against a string one pair, a
// list against one text or a list of the same length one each. 0: can't
// tell.
func scorePairs(req map[string]json.RawMessage) int {
	count := func(raw json.RawMessage) (int, bool) {
		raw = bytes.TrimSpace(raw)
		switch {
		case len(raw) == 0:
			return 0, false
		case raw[0] == '"':
			return 1, false
		case raw[0] == '[':
			n, _, ok := rawjson.ArrayLen(raw, 1<<20)
			return n, ok
		}
		return 0, false
	}
	for _, k := range [][2]string{{"text_1", "text_2"}, {"queries", "documents"}} {
		a, aList := count(req[k[0]])
		b, bList := count(req[k[1]])
		switch {
		case a == 0 || b == 0:
			continue
		case aList && bList && a != b && a != 1 && b != 1:
			return 0 // a backend may refuse it, or pair them otherwise (one against many pairs with each)
		case aList || bList:
			return max(a, b)
		default:
			return 1
		}
	}
	return 0
}

// scoreLists is the length of a score request's longest list (text_1,
// text_2, queries, documents), counted up to just past rawjson.ArrayLen's bound.
func scoreLists(req map[string]json.RawMessage) int {
	n := 0
	for _, k := range []string{"text_1", "text_2", "queries", "documents"} {
		if m, _, ok := rawjson.ArrayLen(req[k], 1<<20); ok {
			n = max(n, m)
		}
	}
	return n
}

// moderationInputs counts the inputs of a moderation request, each one result
// in the answer: a string is one, a list of strings one each, and a list of
// content parts (text and images: objects) one input together. 0: can't
// tell (the answer is then only required to have a result).
func moderationInputs(raw json.RawMessage) int {
	raw = bytes.TrimSpace(raw)
	switch {
	case len(raw) == 0:
		return 0
	case raw[0] == '"':
		return 1
	case raw[0] != '[':
		return 0
	}
	n, first, ok := rawjson.ArrayLen(raw, 1<<20)
	switch {
	case !ok || n == 0:
		return 0
	case first == '"':
		return n
	case first == '{':
		return 1
	}
	return 0
}

// maxOutputItems bounds the output items of a Responses answer.
const maxOutputItems = 16384

// hasChoices reports a choices list with at least one element: a whole
// (buffered) chat or completions answer without one has no result, however
// it is shaped, and neither does an auth probe's (probeAnswerOK). A stream
// chunk may have none (the usage chunk), so usableChoices allows an empty
// list and the buffered relay asks this too (before which an
// empty answer was relayed as a partial 200 and counted as a success).
func hasChoices(raw json.RawMessage) bool {
	n, _, ok := rawjson.ArrayLen(raw, maxChoices)
	return ok && n > 0
}

// unfinishedChoice reports a buffered chat or completions answer with a
// choice whose finish_reason is given as null (null: a stream's in-progress
// value, not the end of an answer), and one with none at all or an empty one
// (missing: no reason an SDK can read).
func unfinishedChoice(data []byte) (null, missing bool) {
	rawjson.EachElem(rawjson.Obj(data, "choices"), func(c []byte) bool {
		v, ok := rawjson.Field(c, "finish_reason")
		switch {
		case ok && rawjson.IsNull(v):
			null = true
		case !ok || string(bytes.TrimSpace(v)) == `""`:
			missing = true
		}
		return !(null && missing)
	})
	return null, missing
}

// maxToolCalls bounds the tool calls of one chat answer, over every choice:
// they are counted in place before anything decodes the answer, so an answer
// of many tiny calls can't cost many times its size.
const maxToolCalls = 4096

// usableChoices checks the choices of a chat or completions answer before
// anything else decodes them: at most maxChoices (counted without decoding),
// and each an object holding a result (message, text or delta; its content
// may be null, as with a tool call or a refusal) of the type an SDK reads,
// with an index, if given, in range. A message is an object whose content is
// a string, null or a list of parts, whose tool_calls a list (at most
// maxToolCalls over the answer) and whose function_call an object. No
// choices at all is allowed here (a stream's usage chunk has none); a whole
// buffered answer must have one (hasChoices).
//
// Each choice must also carry its endpoint's result: a message object for
// Chat (whose content may be null), a text string for legacy completions. A
// "message": null is no answer, whatever the status says.
func usableChoices(raw json.RawMessage, endpoint string) bool {
	n, _, ok := rawjson.ArrayLen(raw, maxChoices)
	if !ok || n > maxChoices {
		return false
	}
	var choices []struct {
		Index        *int            `json:"index"`
		Message      json.RawMessage `json:"message"`
		Text         json.RawMessage `json:"text"`
		Delta        json.RawMessage `json:"delta"`
		FinishReason json.RawMessage `json:"finish_reason"`
	}
	if rawjson.Inexact(raw, &choices) || json.Unmarshal(raw, &choices) != nil {
		return false // a case-variant key in a choice is no answer an SDK reads (see rawjson.Inexact)
	}
	calls := 0
	for _, c := range choices {
		if c.Message == nil && c.Text == nil && c.Delta == nil {
			return false
		}
		if c.Index != nil && (*c.Index < 0 || *c.Index >= maxChoices) {
			return false
		}
		if !jsonIs(c.Text, '"') || !jsonIs(c.Delta, '{') || !jsonIs(c.Message, '{') || !jsonIs(c.FinishReason, '"') {
			return false
		}
		switch endpoint {
		case "/chat/completions":
			if c.Message == nil || rawjson.IsNull(c.Message) {
				return false
			}
		case "/completions":
			if c.Text == nil || rawjson.IsNull(c.Text) {
				return false
			}
		}
		if c.Message == nil || rawjson.IsNull(c.Message) {
			continue
		}
		m := c.Message
		field := func(k string) []byte { v, _ := rawjson.Field(m, k); return v }
		if !jsonIs(field("role"), '"') || !jsonIs(field("refusal"), '"') {
			return false // what a typed client decodes as strings
		}
		// A message carries its result in one of these (content may be
		// null, with a tool call or refusal): {} carries none.
		has := false
		for _, k := range []string{"content", "refusal", "tool_calls", "function_call", "audio"} {
			if _, ok := rawjson.Field(m, k); ok {
				has = true
				break
			}
		}
		if !has {
			return false
		}
		if !jsonIs(field("content"), '"', '[') || !jsonIs(field("function_call"), '{') || !jsonIs(field("audio"), '{') {
			return false
		}
		if !contentPartsOK(field("content")) || !answerAudioOK(field("audio")) {
			return false
		}
		// Known tool-call fields have their types, as in a stream (validToolDelta),
		// and each call names itself: a client can't run one without its name,
		// nor send its result back without its id.
		if !validToolDelta(field("tool_calls"), true, false) || !validToolDelta(field("function_call"), false, false) {
			return false
		}
		if !toolCallsNamed(field("tool_calls")) {
			return false
		}
		// A tool finish says a tool was called: a call must be there (in
		// either form: engines pair the finishes and forms loosely).
		var finish string
		json.Unmarshal(c.FinishReason, &finish)
		if finish == "tool_calls" || finish == "function_call" {
			n, _, _ := rawjson.ArrayLen(field("tool_calls"), 1)
			if fc := field("function_call"); n == 0 && (fc == nil || !rawjson.IsObject(fc)) {
				return false
			}
		}
		if fc := field("function_call"); fc != nil && !rawjson.IsNull(fc) {
			if s, _ := rawjson.String(fc, "name"); s == "" {
				return false
			}
			if _, ok := rawjson.String(fc, "arguments"); !ok {
				return false // a legacy call's arguments, as a tool call's (toolPayload)
			}
		}
		if tc := field("tool_calls"); tc != nil && !rawjson.IsNull(tc) {
			k, _, ok := rawjson.ArrayLen(tc, maxToolCalls-calls)
			if calls += k; !ok || calls > maxToolCalls {
				return false
			}
		}
	}
	return true
}

// contentPartsOK checks a message's content when it's a list of parts: each
// an object with its type (a string), a text part's text and a refusal
// part's refusal strings when present, and there when the type names them
// ({"type":"text"} is a text part without its text). Other
// part types and fields are a provider's business. A string or null content
// is fine.
func contentPartsOK(raw []byte) bool {
	if v := bytes.TrimSpace(raw); len(v) == 0 || v[0] != '[' {
		return jsonIs(raw, '"') // a string, null or absent
	}
	if n, _, ok := rawjson.ArrayLen(raw, maxOutputItems); !ok || n > maxOutputItems {
		return false
	}
	ok := true
	rawjson.EachElem(raw, func(part []byte) bool {
		typ, isStr := rawjson.String(part, "type")
		ok = rawjson.IsObject(part) && isStr && typ != "" && jsonIs(rawjson.Obj(part, "text"), '"') && jsonIs(rawjson.Obj(part, "refusal"), '"')
		if ok && (typ == "text" || typ == "refusal") {
			v, has := rawjson.Field(part, typ)
			ok = has && rawString(v)
		}
		return ok
	})
	return ok
}

// answerAudioOK checks a message's audio, when there: an object whose id,
// data and transcript are strings and expires_at a timestamp, when present;
// data, when not empty, base64 a client can decode (before,
// "!!!" was relayed as audio and recorded as a success).
func answerAudioOK(raw []byte) bool {
	if len(bytes.TrimSpace(raw)) == 0 || rawjson.IsNull(raw) {
		return true
	}
	if !rawjson.IsObject(raw) {
		return false
	}
	for _, k := range []string{"id", "data", "transcript"} {
		if !jsonIs(rawjson.Obj(raw, k), '"') {
			return false
		}
	}
	if data, ok := rawjson.String(raw, "data"); ok && data != "" && !validBase64(data) {
		return false
	}
	return timestampOK(rawjson.Obj(raw, "expires_at"))
}

// toolCallsNamed reports whether every call in a buffered tool_calls list
// has its id and its name (function.name, or custom.name for a custom tool),
// non-empty, and its payload (toolPayload). Types were checked before
// (validToolDelta).
func toolCallsNamed(raw []byte) bool {
	if len(bytes.TrimSpace(raw)) == 0 || rawjson.IsNull(raw) {
		return true
	}
	ok := true
	rawjson.EachElem(raw, func(call []byte) bool {
		id, _ := rawjson.String(call, "id")
		ok = id != "" && toolName(call) != "" && toolPayload(call)
		return ok
	})
	return ok
}

// toolPayload reports a tool call (or fragment) carrying its payload as a
// string: function.arguments, or custom.input for a custom tool ("" is a
// payload; missing or null isn't). What the client runs the tool with.
func toolPayload(call []byte) bool {
	if o := rawjson.Obj(call, "function"); o != nil && rawjson.IsObject(o) {
		if _, ok := rawjson.String(o, "arguments"); ok {
			return true
		}
	}
	if o := rawjson.Obj(call, "custom"); o != nil && rawjson.IsObject(o) {
		if _, ok := rawjson.String(o, "input"); ok {
			return true
		}
	}
	return false
}

// toolName is a tool call's (or fragment's) name: function.name, or
// custom.name ("" when neither is there).
func toolName(call []byte) string {
	for _, k := range []string{"function", "custom"} {
		if o := rawjson.Obj(call, k); o != nil && rawjson.IsObject(o) {
			if s, _ := rawjson.String(o, "name"); s != "" {
				return s
			}
		}
	}
	return ""
}

// choiceCount counts a buffered answer's choices and reports an index given
// twice (each choice is a separate answer: two with one index is a broken
// one). An index that is null names no choice, and one left out is only the
// first choice's when there is one choice (some engines leave it out then):
// with several, asked for or sent, the client couldn't tell them apart.
// Bounded by answerShape's maxChoices check before it.
func choiceCount(data []byte, want int) (n int, bad bool) {
	raw, _ := rawjson.Field(data, "choices")
	seen := map[int]bool{}
	missing := false
	rawjson.EachElem(raw, func(c []byte) bool {
		n++
		v, ok := rawjson.Field(c, "index")
		if !ok {
			missing = true
			return true
		}
		var i int
		if rawjson.IsNull(v) {
			bad = true
		} else if json.Unmarshal(v, &i) == nil {
			// One index twice, or one outside the choices asked for
			// (0 to want-1), as a stream's choices are checked.
			bad = bad || seen[i] || i < 0 || i >= want
			seen[i] = true
		}
		return true
	})
	return n, bad || (missing && (n > 1 || want > 1))
}

// numberList reports whether v (a JSON list) holds only numbers: an
// embedding's vector. A byte scan, no decoding: vectors can be large. Only a
// number that could be too large for a float (it has an exponent, or more
// digits than a float holds) is parsed: 1e999 is a number no client can use.
func numberList(v []byte) bool {
	v = bytes.TrimSpace(v)
	if len(v) < 2 || v[0] != '[' || v[len(v)-1] != ']' {
		return false
	}
	v = v[1 : len(v)-1]
	digits := false
	start, exp := 0, false
	finite := func(end int) bool {
		if !exp && end-start <= 32 {
			return true
		}
		f, err := strconv.ParseFloat(string(bytes.TrimSpace(v[start:end])), 64)
		return err == nil && !math.IsInf(f, 0) && !math.IsNaN(f)
	}
	for i, c := range v {
		switch {
		case c >= '0' && c <= '9':
			digits = true
		case c == 'e', c == 'E':
			exp = true
		case c == ',':
			if !finite(i) {
				return false
			}
			start, exp = i+1, false
		case c == '-', c == '+', c == '.', c == ' ', c == '\t', c == '\n', c == '\r':
		default:
			return false
		}
	}
	return digits && finite(len(v)) // an empty vector is no embedding
}

// base64Vector reports whether v (a JSON string) is a base64 embedding: it
// decodes, to a whole, non-zero number of 4-byte floats, each of them finite.
func base64Vector(v []byte) int {
	var s string
	if len(v) == 0 || v[0] != '"' || json.Unmarshal(v, &s) != nil {
		return -1
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(b) == 0 || len(b)%4 != 0 {
		return -1
	}
	for i := 3; i < len(b); i += 4 {
		// Little-endian float32: every exponent bit set is an infinity or NaN.
		if b[i]&0x7f == 0x7f && b[i-1]&0x80 != 0 {
			return -1
		}
	}
	return len(b) / 4 // its dimensions
}

// jsonIs reports whether the raw JSON value v is absent, null, or starts
// with one of kinds ('"' a string, '{' an object, '[' a list).
// completionIdentity checks a completion's common fields, when present: an
// id, object and model that are strings, a created time that is a whole number. Clients
// rely on them; one of another type is a broken answer, not passed as good.
func completionIdentity(data []byte) bool {
	field := func(k string) []byte { v, _ := rawjson.Field(data, k); return v }
	return jsonIs(field("id"), '"') && jsonIs(field("object"), '"') && jsonIs(field("model"), '"') &&
		timestampOK(field("created"))
}

// responseIdentity checks a Responses object's identity fields, as
// completionIdentity does for chat: id, object and model strings, created_at
// a number, when present (local engines leave some out).
func responseIdentity(data []byte) bool {
	field := func(k string) []byte { v, _ := rawjson.Field(data, k); return v }
	return jsonIs(field("id"), '"') && jsonIs(field("object"), '"') && jsonIs(field("model"), '"') &&
		timestampOK(field("created_at"))
}

// timestampOK checks a Unix-seconds timestamp, when present: a whole number
// from 0 that a typed client (an int64, a JavaScript number) reads exactly,
// not 1.5 or 1e100.
func timestampOK(v []byte) bool {
	v = bytes.TrimSpace(v)
	if len(v) == 0 || string(v) == "null" {
		return true
	}
	_, ok := sequenceNumber(v)
	return ok
}

func jsonIs(v []byte, kinds ...byte) bool {
	v = bytes.TrimSpace(v)
	if len(v) == 0 || string(v) == "null" {
		return true
	}
	return bytes.IndexByte(kinds, v[0]) >= 0
}

// indexField reports whether an object's field k is a position: a whole
// number, 0 or more.
func indexField(obj []byte, k string) bool {
	if !rawjson.IsNumberField(obj, k) {
		return false
	}
	v, _ := rawjson.Field(obj, k)
	var f float64
	json.Unmarshal(v, &f)
	return f >= 0 && f == math.Trunc(f) && f <= math.MaxInt32
}

func answerShape(data []byte, endpoint string, base64 bool, inputs int) bool {
	return answerShapeWant(data, endpoint, base64, answerWant{inputs: inputs})
}

// answerWant is what the request says its answer must hold, where it says
// (0: can't tell): inputs, one result each (embeddings, moderations); the
// documents a rerank ranks and its top_n; the pairs a score request scores;
// the dimensions asked of each embedding.
type answerWant struct {
	inputs, docs, topN, pairs, dims int
}

// indexOnce reports whether item's field k is a position below n not seen
// before (marking it in seen): results that name their input name each
// once, and only inputs there were.
func indexOnce(item []byte, k string, n int, seen map[int]bool) bool {
	v, ok := rawjson.Field(item, k)
	var i int
	if !ok || rawjson.IsNull(v) || json.Unmarshal(v, &i) != nil || i < 0 || i >= n || seen[i] {
		return false
	}
	seen[i] = true
	return true
}

// answerWant is everything the request says its answer must hold.
func (r *Record) answerWant() answerWant {
	w := r.want
	if w.inputs == 0 {
		w.inputs = r.embedInputs
	}
	return w
}

func answerShapeWant(data []byte, endpoint string, base64 bool, want answerWant) bool {
	inputs, embedInputs := want.inputs, want.inputs
	// The fields are found in place (no copies): an answer may be many MB.
	field := func(k string) json.RawMessage { v, _ := rawjson.Field(data, k); return v }
	e := struct{ Choices, Output, Status, Data, Results json.RawMessage }{
		field("choices"), field("output"), field("status"), field("data"), field("results")}
	list := func(raw json.RawMessage) bool { return bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) }
	switch endpoint {
	case "/chat/completions", "/completions":
		return list(e.Choices) && usableChoices(e.Choices, endpoint) && completionIdentity(data)
	case "/responses":
		if n, _, ok := rawjson.ArrayLen(e.Output, maxOutputItems); ok && n > maxOutputItems {
			return false // more items than any answer has: refused before anything decodes them
		}
		// Each item's content parts too, in place: they're decoded later
		// (answer facts), and one item can hold any number of them.
		if !outputItemsOK(e.Output) || !responseIdentity(data) {
			return false
		}
		parts := 0
		rawjson.EachElem(e.Output, func(item []byte) bool {
			if c, ok := rawjson.Field(item, "content"); ok {
				n, _, _ := rawjson.ArrayLen(c, maxOutputItems)
				parts += n
			}
			return parts <= maxOutputItems
		})
		if parts > maxOutputItems {
			return false
		}
		var status string
		if e.Status != nil && json.Unmarshal(e.Status, &status) != nil {
			return false
		}
		switch status {
		case "", "completed", "incomplete":
			return list(e.Output)
		case "failed", "in_progress", "queued", "cancelled":
			return e.Output == nil || rawjson.IsNull(e.Output) || list(e.Output)
		}
		return false // not a status the API has
	case "/embeddings":
		if !list(e.Data) {
			return false
		}
		good, n, dim := true, 0, -1
		var index map[int]bool
		rawjson.EachElem(e.Data, func(item []byte) bool {
			n++
			v, _ := rawjson.Field(item, "embedding")
			v = bytes.TrimSpace(v)
			d := -1
			if numberList(v) {
				d, _, _ = rawjson.ArrayLen(v, 1<<24)
			} else if base64 {
				d = base64Vector(v)
			}
			// Every vector as long as the others, and as dimensions asked
			// (a store rejects, or a lenient client misreads, any other).
			good = d > 0 && (dim < 0 || d == dim) && (want.dims == 0 || d == want.dims)
			dim = d
			if iv, ok := rawjson.Field(item, "index"); good && embedInputs > 0 {
				// An index names the input it's for: there, in range, once
				// each (clients match vectors to inputs by it).
				var i int
				if !ok || rawjson.IsNull(iv) || json.Unmarshal(iv, &i) != nil || i < 0 || i >= embedInputs || index[i] {
					good = false
				}
				if index == nil {
					index = map[int]bool{}
				}
				index[i] = true
			}
			return good
		})
		// One embedding per input sent: fewer (data: [] for "hello") is an
		// answer missing its result, not a success.
		return good && (embedInputs == 0 || n == embedInputs)
	case "/moderations":
		// Each result says whether its input was flagged: true or false.
		// One result per input sent (inputs, when the request says): none,
		// fewer or more is a classification missing, never a clean one.
		n, _, _ := rawjson.ArrayLen(e.Results, 1<<20)
		if n == 0 || (inputs > 0 && n != inputs) {
			return false
		}
		return list(e.Results) && rawjson.EachObject(e.Results, func(item []byte) bool {
			v, _ := rawjson.Field(item, "flagged")
			t := string(bytes.TrimSpace(v))
			return t == "true" || t == "false"
		})
	case "/rerank":
		// Each result names the document it ranks (index: one there was,
		// once) and its score. Documents to rank get at least one result,
		// and no more than top_n (or the documents) of them.
		seen := map[int]bool{}
		ranked := func(item []byte) bool {
			if !indexField(item, "index") || !(rawjson.IsNumberField(item, "relevance_score") || rawjson.IsNumberField(item, "score")) {
				return false
			}
			return want.docs == 0 || indexOnce(item, "index", want.docs, seen)
		}
		results := data
		if !list(results) {
			results = e.Results
		}
		if !list(results) {
			return false
		}
		if want.docs > 0 {
			most := want.docs
			if want.topN > 0 {
				most = min(most, want.topN)
			}
			if n, _, _ := rawjson.ArrayLen(results, 1<<20); n == 0 || n > most {
				return false
			}
		}
		return rawjson.EachObject(results, ranked)
	case "/score":
		// One score per pair sent (when the request says how many), each
		// naming its pair once if it names one.
		if !list(e.Data) {
			return false
		}
		if n, _, _ := rawjson.ArrayLen(e.Data, 1<<20); n == 0 || (want.pairs > 0 && n != want.pairs) {
			return false
		}
		seen := map[int]bool{}
		return rawjson.EachObject(e.Data, func(item []byte) bool {
			if !rawjson.IsNumberField(item, "score") {
				return false
			}
			if _, has := rawjson.Field(item, "index"); has && want.pairs > 0 {
				return indexOnce(item, "index", want.pairs, seen)
			}
			return true
		})
	case "/images/generations", "/images/edits", "/images/variations":
		// At least one image (each asked for one or more), each its data or
		// a link to it.
		if n, _, ok := rawjson.ArrayLen(e.Data, 1<<20); !ok || n == 0 {
			return false
		}
		return list(e.Data) && rawjson.EachObject(e.Data, func(item []byte) bool {
			b, _ := rawjson.String(item, "b64_json")
			u, _ := rawjson.String(item, "url")
			return imageResult(b, u)
		})
	}
	return true
}
