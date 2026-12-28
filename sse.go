package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"llmodelrouter/internal/sse"

	"llmodelrouter/internal/rawjson"
)

// maxSSEEvent bounds one SSE line or event from a backend (a var for tests).
// Real events are a few hundred bytes; a backend that never ends a line or an
// event must not grow memory without limit.
var maxSSEEvent = 8 << 20

// maxChoices bounds the choice indices a stream observer tracks (n is small
// in practice; a broken backend could send arbitrary indices).
const maxChoices = 256

// streamObserver follows a streamed answer structurally: which choices have
// finished, terminal Responses events, [DONE], error events and how many
// events carried generated content. It never changes what is forwarded.
type streamObserver struct {
	endpoint   string        // the API asked (events of another API's family are invalid)
	choices    map[int]bool  // choice index -> finished
	done       bool          // the answer is complete
	terminal   bool          // the protocol says the stream is over ([DONE], a terminal Responses event, an error)
	finish     string        // finish reason (choice 0's when there are several)
	failFinish string        // the first failure finish reason a choice ended with (failedFinish)
	errMsg     string        // the backend reported an error in-band
	errKind    string        // what kind: errServer, errRateLimit, errClient or "" (unknown)
	content    int64         // events that carried generated text or tool calls
	usageEnd   bool          // the usage-only chunk arrived (sent after every choice ended)
	invalid    int64         // complete events whose data wasn't JSON (nor [DONE])
	why        string        // what was wrong with the last invalid event, when more than its JSON ("" otherwise)
	id, model  string        // a chat/completions stream's identity: the first id and model a chunk carried (at most maxIdentity bytes each)
	respID     string        // a Responses stream's response id, from the first event that carried one (at most maxIdentity bytes)
	bytes      int64         // generated text, reasoning and tool-call bytes, over all choices
	expect     int           // choices the request asked for (n); the answer isn't done before they all finish
	seq        int64         // the highest Responses sequence_number seen (an error the router adds follows it)
	seqSeen    bool          // a sequence_number was seen (each later one must be greater)
	audio      int64         // speech.audio.delta events that carried audio (speech.audio.done needs one)
	images     int           // image_*.completed events with their image (n of them complete the stream)
	tools      map[int]uint8 // tool call (toolKey) -> toolID|toolNamed|...: what its fragments have said so far (at most maxToolCalls)
	// cutShort: choices that ended "length" or "content_filter": the answer
	// was cut off, so a tool call in it may be partial (no arguments yet),
	// and the client is told so by the finish reason. Not held to toolsWhole
	// (before, such a stream was ended as invalid and the
	// backend cooled down for a request's own max_tokens).
	cutShort map[int]bool
	mixed    bool            // a tool call's fragments said both function and custom (noteTools)
	produced bool            // a choice carried output (text, a tool call, audio): [DONE] can end one choice without its finish_reason
	b64      map[int]b64Tail // choice -> its chat audio so far (at most maxChoices, as choices)
}

// What a streamed tool call's fragments have carried (streamObserver.tools).
const (
	toolID     uint8 = 1 << iota // a non-empty id
	toolNamed                    // a non-empty name (function.name, custom.name; a legacy function_call's name)
	toolArgs                     // its payload as a string (toolPayload; a legacy function_call's arguments)
	toolFn                       // a function call (its type, or a function object)
	toolCustom                   // a custom tool call (its type, or a custom object)

	toolWhole = toolID | toolNamed | toolArgs
)

// toolKey names choice's tool call i; i == maxToolCalls is the choice's
// legacy function_call.
func toolKey(choice, i int) int { return choice*(maxToolCalls+1) + i }

// noteTools records what a delta's tool-call fragments say about each call's
// id and name. More calls than maxToolCalls over the stream is false.
func (o *streamObserver) noteTools(choice int, d *choiceDelta) bool {
	mark := func(key int, bits uint8) bool {
		if _, ok := o.tools[key]; !ok && len(o.tools) >= maxToolCalls {
			return false
		}
		if o.tools == nil {
			o.tools = map[int]uint8{}
		}
		o.tools[key] |= bits
		return true
	}
	ok := true
	if len(d.ToolCalls) > 0 && !rawjson.IsNull(d.ToolCalls) {
		rawjson.EachElem(d.ToolCalls, func(call []byte) bool {
			iv, _ := rawjson.Field(call, "index")
			i, _ := strconv.Atoi(string(bytes.TrimSpace(iv))) // checked by validToolDelta
			var bits uint8
			if id, _ := rawjson.String(call, "id"); id != "" {
				bits |= toolID
			}
			if toolName(call) != "" {
				bits |= toolNamed
			}
			if toolPayload(call) {
				bits |= toolArgs
			}
			typ, _ := rawjson.String(call, "type")
			has := func(k string) bool { o := rawjson.Obj(call, k); return o != nil && rawjson.IsObject(o) } // null is no payload
			if typ == "function" || has("function") {
				bits |= toolFn
			}
			if typ == "custom" || has("custom") {
				bits |= toolCustom
			}
			ok = mark(toolKey(choice, i), bits)
			if b := o.tools[toolKey(choice, i)]; ok && b&toolFn != 0 && b&toolCustom != 0 {
				// One fragment said function, another custom: no client
				// can put that call together.
				o.mixed = true
				ok = false
			}
			return ok
		})
	}
	if ok && len(d.FunctionCall) > 0 && !rawjson.IsNull(d.FunctionCall) {
		bits := toolID // a legacy function call has no id
		if name, _ := rawjson.String(d.FunctionCall, "name"); name != "" {
			bits |= toolNamed
		}
		if _, ok := rawjson.String(d.FunctionCall, "arguments"); ok {
			bits |= toolArgs
		}
		ok = mark(toolKey(choice, maxToolCalls), bits)
	}
	return ok
}

// calledFor reports whether choice's finish reason is borne out by its tool
// calls: a tool finish ("tool_calls", "function_call") says a tool was
// called, so the choice needs a call (in either form: engines pair the
// finishes and forms loosely). Other reasons need none.
func (o *streamObserver) calledFor(choice int, finish string) bool {
	if finish != "tool_calls" && finish != "function_call" {
		return true
	}
	for k := range o.tools {
		if k/(maxToolCalls+1) == choice {
			return true
		}
	}
	return false
}

// toolsWhole reports whether every tool call choice started (every choice:
// -1) has had its id, name and payload: a finished call without them is one
// a client can't run.
func (o *streamObserver) toolsWhole(choice int) bool {
	for k, bits := range o.tools {
		c := k / (maxToolCalls + 1)
		if (choice < 0 || c == choice) && !o.cutShort[c] && bits&toolWhole != toolWhole {
			return false
		}
	}
	return true
}

// audioWhole reports whether a choice's chat audio (every choice's, for
// choice < 0) decodes as it stands: checked as the choice ends, by its
// finish_reason or [DONE]. A cut-off choice isn't excused: an encoder sends
// whole groups, so half a group decodes for no one.
func (o *streamObserver) audioWhole(choice int) bool {
	for c, t := range o.b64 {
		if (choice < 0 || c == choice) && !t.whole() {
			return false
		}
	}
	return true
}

// cutOff reports a finish reason that ends an answer before it was done:
// the output limit or a content filter. Whatever it held may be partial.
func cutOff(finish string) bool { return finish == "length" || finish == "content_filter" }

type sseChunk struct {
	Type       string          `json:"type"` // Responses API events
	RawChoices json.RawMessage `json:"choices"`
	Choices    []sseChoice     `json:"-"` // decoded from RawChoices once counted (see decodeChoices)
	noIndex    bool            // a choice came without an index (read as choice 0: fine only when one was asked for)
	Usage      json.RawMessage `json:"usage"`
	Error      json.RawMessage `json:"error"`
	Delta      json.RawMessage `json:"delta"`    // Responses API text deltas (a string)
	Audio      json.RawMessage `json:"audio"`    // speech.audio.delta: a chunk of audio (base64)
	Text       json.RawMessage `json:"text"`     // transcript.text.done: the transcription (a string, empty for silence)
	B64        json.RawMessage `json:"b64_json"` // image_*.completed: the image (base64)
	URL        json.RawMessage `json:"url"`      // or its URL
	Message    json.RawMessage `json:"message"`  // Responses API "error" event (a string)
	Code       json.RawMessage `json:"code"`     // its code
	Seq        json.RawMessage `json:"sequence_number"`
	Response   *struct {
		Status            string          `json:"status"`
		Output            json.RawMessage `json:"output"`
		IncompleteDetails *struct {
			Reason string `json:"reason"`
		} `json:"incomplete_details"`
		Error *struct {
			Message string          `json:"message"`
			Code    json.RawMessage `json:"code"`
		} `json:"error"`
	} `json:"response"`
}

// decodeChoices decodes the choices once their number is known to be sane:
// decoding first and counting after would let one small event of 100,000
// empty choices allocate ~70 MB. More than maxChoices (or not an array) is
// an invalid event.
func (c *sseChunk) decodeChoices(endpoint string) bool {
	if len(c.RawChoices) == 0 || rawjson.IsNull(c.RawChoices) {
		return true
	}
	n, _, ok := rawjson.ArrayLen(c.RawChoices, maxChoices)
	if !ok || n > maxChoices {
		return false
	}
	// Each choice is an object of its API's shape before it's decoded:
	// null would decode to a zero choice 0, and a legacy completions
	// choice (text) in a chat stream is nothing a chat SDK reads.
	shaped := true
	rawjson.EachElem(c.RawChoices, func(ch []byte) bool {
		switch {
		case !rawjson.IsObject(ch):
			shaped = false
		case endpoint == "/chat/completions":
			d, has := rawjson.Field(ch, "delta")
			shaped = has && rawjson.IsObject(d)
		case endpoint == "/completions":
			_, shaped = rawjson.String(ch, "text")
		}
		if iv, has := rawjson.Field(ch, "index"); !has {
			c.noIndex = true
		} else if rawjson.IsNull(iv) {
			shaped = false // null names no choice (it would decode to choice 0)
		}
		return shaped
	})
	if !shaped || (c.noIndex && n > 1) {
		return false // several choices in one event, and nothing to tell them apart by
	}
	if rawjson.Inexact(c.RawChoices, &c.Choices) || json.Unmarshal(c.RawChoices, &c.Choices) != nil {
		return false // a case-variant key in a choice is invalid (see rawjson.Inexact)
	}
	for _, ch := range c.Choices {
		if !validToolDelta(ch.Delta.ToolCalls, true, true) || !validToolDelta(ch.Delta.FunctionCall, false, true) {
			return false
		}
	}
	return true
}

// validToolDelta reports whether a delta's tool_calls (list) or legacy
// function_call (one object) has the shape an SDK reads: objects whose known
// fields have their types (index a number; id, type, name, arguments, input
// strings; function and custom objects). Unknown fields are a provider's
// business. null or absent is fine.
func validToolDelta(raw json.RawMessage, list, stream bool) bool {
	if len(raw) == 0 || rawjson.IsNull(raw) {
		return true
	}
	type fn struct {
		Name      *string `json:"name"`
		Arguments *string `json:"arguments"`
	}
	type call struct {
		Index    json.RawMessage `json:"index"`
		ID       *string         `json:"id"`
		Type     *string         `json:"type"`
		Function *fn             `json:"function"`
		Custom   *struct {
			Name  *string `json:"name"`
			Input *string `json:"input"`
		} `json:"custom"`
	}
	if !list {
		var f fn
		return rawjson.IsObject(raw) && !rawjson.Inexact(raw, &f) && json.Unmarshal(raw, &f) == nil
	}
	n, _, ok := rawjson.ArrayLen(raw, maxToolCalls)
	if !ok || n > maxToolCalls {
		return false
	}
	var calls []json.RawMessage
	if json.Unmarshal(raw, &calls) != nil {
		return false
	}
	for _, c := range calls {
		var v call
		if !rawjson.IsObject(c) || rawjson.Inexact(c, &v) || json.Unmarshal(c, &v) != nil {
			return false
		}
		// The call's kind (type, when given) and its payload agree: a
		// "function" call carries function, a "custom" one custom, and
		// chat has no other kind. A typed client goes by type.
		if v.Type != nil && *v.Type != "function" && *v.Type != "custom" {
			return false
		}
		if v.Function != nil && v.Custom != nil || v.Type != nil && (*v.Type == "function" && v.Custom != nil || *v.Type == "custom" && v.Function != nil) {
			return false
		}
		if stream && (len(v.Index) == 0 || rawjson.IsNull(v.Index)) {
			// A streamed tool call is joined by its index (SDKs require one):
			// without it the pieces can't be put together.
			return false
		}
		if len(v.Index) > 0 && !rawjson.IsNull(v.Index) {
			// A whole number an SDK (and the split-credential guard, which
			// reads it as an int) can use as a position: not 1.5, -1, 1e9
			// or "1".
			if i, err := strconv.Atoi(string(bytes.TrimSpace(v.Index))); err != nil || i < 0 || i >= maxToolCalls {
				return false
			}
		}
	}
	return true
}

type sseChoice struct {
	Index        int         `json:"index"`
	FinishReason *string     `json:"finish_reason"`
	Text         string      `json:"text"`
	Delta        choiceDelta `json:"delta"`
}

// choiceDelta is a chat stream chunk's delta. Every reader of generated text
// (the stream observer, the split-key guard) takes its text fields from
// texts(), so a field one of them follows can't be missed by another.
type choiceDelta struct {
	Role             string          `json:"role"` // only type-checked: a number here is a chunk an SDK can't read
	Content          string          `json:"content"`
	ReasoningContent string          `json:"reasoning_content"`
	Reasoning        string          `json:"reasoning"`
	Refusal          string          `json:"refusal"`
	ToolCalls        json.RawMessage `json:"tool_calls"`
	FunctionCall     json.RawMessage `json:"function_call"` // legacy (pre-tools) function calling
	Audio            *struct {
		Transcript string `json:"transcript"`
		Data       string `json:"data"` // base64 audio: output, but not text (kept out of texts)
		// Only type-checked, as in a buffered answer (answerAudioOK): a
		// string id and a numeric expires_at, when present.
		ID        string   `json:"id"`
		ExpiresAt *float64 `json:"expires_at"`
	} `json:"audio"`
}

// texts are the delta's plain text fields, by name (tool and function-call
// arguments, which are JSON, are read on their own).
func (d *choiceDelta) texts() [5][2]string {
	audio := ""
	if d.Audio != nil {
		audio = d.Audio.Transcript
	}
	return [5][2]string{{"content", d.Content}, {"reasoning_content", d.ReasoningContent}, {"reasoning", d.Reasoning},
		{"refusal", d.Refusal}, {"audio", audio}}
}

// eventFits reports whether an event type belongs to endpoint's API, or is
// of no family the router knows (left alone: extensions are a provider's
// business). "error" events fit everywhere.
func eventFits(typ, endpoint string) bool {
	switch {
	case strings.HasPrefix(typ, "response."):
		return endpoint == "/responses"
	case strings.HasPrefix(typ, "transcript.text."):
		return endpoint == "/audio/transcriptions" || endpoint == "/audio/translations"
	case strings.HasPrefix(typ, "speech.audio."):
		return endpoint == "/audio/speech"
	case strings.HasPrefix(typ, "image_generation."):
		return endpoint == "/images/generations" // not an edit's
	case strings.HasPrefix(typ, "image_edit."):
		return endpoint == "/images/edits"
	}
	return true
}

// event inspects one complete SSE event.
func (o *streamObserver) event(ev []byte) {
	if !utf8.Valid(ev) {
		// Relayed as it came, so a client's strict decoder would fail on it
		// (json.Unmarshal below would only replace the bad bytes in its own
		// copy). Checked on the whole event, so a character split across
		// reads is fine.
		o.invalid++
		o.why = "upstream sent an event that isn't valid UTF-8"
		return
	}
	data, ok := sse.Data(ev)
	if !ok {
		return
	}
	data = bytes.TrimSpace(data)
	if bytes.Equal(data, []byte("[DONE]")) {
		// The stream is over either way; the answer is complete only if every
		// choice asked for finished. With one choice [DONE] alone will do
		// (some engines send no finish_reason); with n > 1, a missing choice
		// is a missing answer. A Responses stream is complete only with its
		// terminal event (response.completed or .incomplete), never [DONE].
		if !o.toolsWhole(-1) {
			// [DONE] ends every tool call started, as a finish_reason does:
			// each has had its id and name by now, or the client can't run it.
			o.invalid++
			o.why = "upstream ended a tool call without its id, name or arguments"
			return
		}
		if !o.audioWhole(-1) {
			// [DONE] ends every choice's audio, as a finish_reason does.
			o.invalid++
			o.why = "upstream ended chat audio partway through a base64 group"
			return
		}
		o.terminal = true
		if o.endpoint == "/responses" {
			return
		}
		// One choice may end with [DONE] alone, but only once it has
		// arrived: [DONE] (or {} then [DONE]) with no choice at all is no
		// answer on chat or completions.
		// Arrived means with something in it: a role-only chunk (or one of
		// empty deltas) is a choice opened and never answered, so [DONE]
		// after it is a stream cut short, not an empty answer (before, it was recorded as a success). An empty answer
		// that is one ends with its finish_reason (allFinished).
		one := o.expect <= 1 && (o.produced || (o.endpoint != "/chat/completions" && o.endpoint != "/completions" && !mediaStreams[o.endpoint]))
		if mediaStreams[o.endpoint] {
			// Media: [DONE] ends the stream, but completes it only after
			// its result: audio (speech), a chat-shaped transcription's
			// choices (vLLM), or the terminal event that carried it.
			one = o.expect <= 1 && (o.audio > 0 || (len(o.choices) > 0 && !strings.HasPrefix(o.endpoint, "/images/")))
		}
		o.done = o.done || o.usageEnd || one || o.allFinished()
		return
	}
	var c sseChunk
	if rawjson.Inexact(data, &c) {
		// A case variant of a field the observer reads ("Type" beside
		// "type"): it would see another event than the client gets (a
		// false response.completed ended streams early). Refused, never
		// reinterpreted.
		o.invalid++
		return
	}
	if bytes.Equal(data, []byte("null")) || json.Unmarshal(data, &c) != nil || !c.decodeChoices(o.endpoint) || !o.indicesOK(c.Choices) || !o.indexed(&c) {
		// Not JSON, or JSON whose known fields have the wrong types (a
		// number for delta.content): a client's SDK can't read it either.
		if len(data) > 0 {
			o.invalid++
		}
		return
	}
	if name := sse.Event(ev); name != "" && name != "message" {
		// No name, or "message" (the same by the SSE standard), is a
		// data-only event: local engines send those. Any other name must be
		// the data's type: a typed event under another name (event: ping
		// carrying a response.completed) is refused, and an
		// untyped one under any name (a chat chunk as event: error or ping).
		// A client dispatching on the name reads another
		// stream than the one read here, or none. An upstream error object
		// isn't refused here: it fails the stream below with its own
		// message. [DONE] is handled above whatever its name (the SDKs
		// check it before the name). The messages name neither value
		// (error_detail).
		switch {
		case c.Type != "" && name != c.Type:
			o.invalid++
			o.why = "upstream sent an event whose event: name differs from its data's type"
			return
		case c.Type == "" && (len(c.Error) == 0 || rawjson.IsNull(c.Error)):
			o.invalid++
			o.why = "upstream sent a named event where this endpoint's events are unnamed"
			return
		}
	}
	if len(c.Seq) > 0 {
		// A Responses event's sequence_number is a whole number when
		// present (absent is fine: local engines leave it out). Anything
		// else (a string, null, a fraction) a typed client rejects.
		seq, ok := sequenceNumber(c.Seq)
		if !ok {
			o.invalid++
			o.why = "upstream sent an event whose sequence_number isn't a whole number"
			return
		}
		if o.seqSeen && seq <= o.seq {
			// Numbered events come in order, each once: a repeat or a step
			// back is a replayed or reordered stream (its text twice, or
			// out of place), not more of the answer. Gaps are fine.
			o.invalid++
			o.why = "upstream sent an event out of order (sequence_number " + strconv.FormatInt(seq, 10) + " after " + strconv.FormatInt(o.seq, 10) + ")"
			return
		}
		o.seq, o.seqSeen = seq, true
	}
	if c.Type == "" && (o.endpoint == "/chat/completions" || o.endpoint == "/completions") {
		if !completionIdentity(data) {
			// A chunk's id, object, created or model of the wrong type (as a
			// buffered answer's are checked): typed clients reject it. Missing
			// ones are fine (local engines leave some out).
			o.invalid++
			return
		}
		// Every chunk of one completion carries its id and model: a chunk
		// with others is another completion's (a backend or proxy mixing
		// streams up), not this answer's. Missing ones are fine; created
		// isn't compared (llama.cpp stamps each chunk with its own time).
		// Only identities up to maxIdentity are read and kept: the observer
		// holds them for the whole stream, outside the body budget. The
		// messages name the field, never its value (error_detail).
		for _, f := range []struct {
			name string
			seen *string
		}{{"id", &o.id}, {"model", &o.model}} {
			v, _ := rawjson.Field(data, f.name)
			got, present, ok := identityString(v)
			if !present {
				continue
			}
			if !ok {
				o.invalid++
				o.why = "upstream sent a completion " + f.name + " longer than 256 bytes"
				return
			}
			if *f.seen == "" {
				*f.seen = got
			} else if got != *f.seen {
				o.invalid++
				o.why = "upstream changed the completion's " + f.name + " mid-stream"
				return
			}
		}
	}
	if len(c.Error) > 0 && !rawjson.IsNull(c.Error) {
		o.fail(errorMessage(c.Error), errorKind(c.Error))
		return
	}
	if (c.Type != "" && o.endpoint != "" && !eventFits(c.Type, o.endpoint)) || (o.endpoint == "/responses" && len(c.Choices) > 0) {
		// A recognised event of another API (a Responses event in a chat
		// stream, a chat chunk in a Responses one): the client's SDK can't
		// read it as its own.
		o.invalid++
		return
	}
	if strings.HasPrefix(c.Type, "response.") {
		// One stream is one response: every lifecycle event that carries
		// it (created, in_progress, completed...) names the same one.
		if resp, ok := rawjson.Field(data, "response"); ok {
			id, _ := rawjson.Field(resp, "id")
			got, present, ok := identityString(id)
			switch {
			case !present:
			case !ok:
				o.invalid++
				o.why = "upstream sent a response id longer than 256 bytes"
				return
			case o.respID == "":
				o.respID = got
			case got != o.respID:
				o.invalid++
				o.why = "upstream changed the response id mid-stream"
				return
			}
		}
	}
	switch c.Type {
	case "response.completed", "response.incomplete":
		resp, _ := rawjson.Field(data, "response")
		if c.Response == nil || "response."+c.Response.Status != c.Type || !bytes.HasPrefix(bytes.TrimSpace(c.Response.Output), []byte("[")) || !outputItemsOK(c.Response.Output) || !responseIdentity(resp) {
			// A terminal event without the response it ends (or with one
			// that isn't an object, isn't in the state the event names, has
			// no output list, or an id, model... of the wrong type:
			// response:{}, "output": 42, "id": {}): not an answer a client
			// can use.
			o.invalid++
			return
		}
	}
	switch c.Type {
	case "response.completed":
		o.done, o.terminal = true, true
		if o.finish == "" {
			o.finish = "stop"
		}
	case "response.incomplete":
		o.done, o.terminal = true, true
		reason := "incomplete"
		if c.Response != nil && c.Response.IncompleteDetails != nil && c.Response.IncompleteDetails.Reason != "" {
			reason = c.Response.IncompleteDetails.Reason
		}
		if reason == "max_output_tokens" {
			reason = "length"
		}
		o.finish = reason
	case "speech.audio.done":
		if o.audio == 0 {
			// The end of speech that carried none: no result, whatever the
			// event says (a done-only stream isn't audio).
			o.invalid++
			return
		}
		o.done, o.terminal = true, true
		if o.finish == "" {
			o.finish = "stop"
		}
	case "transcript.text.done", "image_generation.completed", "image_edit.completed":
		// Audio transcription and image streams end with these, which
		// carry their result (and may send no usage and no [DONE]); so does
		// speech (stream_format: "sse") above, after its audio. Without
		// the result (a transcript's text, a string, empty for silence; an
		// image's b64_json or url) the end is no answer.
		if !mediaResult(&c) {
			o.invalid++
			return
		}
		if c.Type != "transcript.text.done" {
			// One completed event per image: the stream is complete with
			// the n asked for (ended sooner, it is partial: relay). One
			// more than asked is a broken stream.
			if want := max(o.expect, 1); o.images >= want {
				o.invalid++
				return
			} else if o.images++; o.images < want {
				return
			}
		}
		o.done, o.terminal = true, true
		if o.finish == "" {
			o.finish = "stop"
		}
	case "response.failed":
		msg, kind := "the response failed", ""
		if c.Response != nil && c.Response.Error != nil {
			if c.Response.Error.Message != "" {
				msg = c.Response.Error.Message
			}
			kind = codeKind(c.Response.Error.Code)
		}
		o.fail(msg, kind)
		return
	case "error":
		o.fail(errorMessage(c.Message), codeKind(c.Code))
		return
	}
	if f, ok := essentialFields[c.Type]; ok {
		// A known Responses event's payload, which it must carry: an output
		// item or content part is an object, a finished text a string. An
		// SDK accumulating the answer stops on one it lacks or can't read.
		v, has := rawjson.Field(data, f.name)
		if !has {
			o.invalid++
			o.why = "upstream sent a " + c.Type + " event without its " + f.name
			return
		}
		if !rawjson.IsKind(v, f.kind) {
			o.invalid++
			o.why = "upstream sent a " + c.Type + " event whose " + f.name + " has the wrong type"
			return
		}
		if why := deltaPlace(data, eventNeeds[c.Type]...); why != "" {
			o.invalid++
			o.why = why
			return
		}
		if c.Type == "response.output_item.done" || c.Type == "response.content_part.done" {
			// A finished item or part says what it is (a client builds it by
			// its type), as in the final output; a finished item is whole: a
			// function call has its name and call_id (only .added may come
			// without).
			v := rawjson.Obj(data, f.name)
			typ, ok := rawjson.String(v, "type")
			if !ok || typ == "" {
				o.invalid++
				o.why = "upstream finished an output " + f.name + " without its type"
				return
			}
			if c.Type == "response.output_item.done" && !outputItemOK(typ, v) {
				o.invalid++
				o.why = "upstream finished an output item without its known fields (a call without its name or call_id)"
				return
			}
			if c.Type == "response.content_part.done" && !contentPartOK(v) {
				o.invalid++
				o.why = "upstream finished a content part without its known fields (a text part's text, a refusal part's refusal)"
				return
			}
		}
	}
	if textDeltas[c.Type] && strings.HasPrefix(c.Type, "response.") {
		// A known Responses delta's item_id and indices: an item_id
		// string, output_index, content_index and summary_index whole
		// numbers, those the event has (deltaNeeds) required. An SDK files
		// the delta by them; one it can't read, or without them, is no delta.
		if why := deltaPlace(data, eventNeeds[c.Type]...); why != "" {
			o.invalid++
			o.why = why
			return
		}
	}
	if strings.HasSuffix(c.Type, ".delta") {
		var s string
		if textDeltas[c.Type] && (len(c.Delta) == 0 || rawjson.IsNull(c.Delta) || json.Unmarshal(c.Delta, &s) != nil) {
			// A known text or argument delta whose delta isn't a string
			// (42, an object, null, missing): no SDK can append it.
			o.invalid++
			return
		}
		if json.Unmarshal(c.Delta, &s) == nil && s != "" {
			o.content++
			o.bytes += int64(len(s))
		} else if c.Type == "speech.audio.delta" && json.Unmarshal(c.Audio, &s) == nil && s != "" {
			if !validBase64(s) {
				// Not audio a client can decode ("!"): no progress, and the
				// speech.audio.done after it ends no audio.
				o.invalid++
				return
			}
			o.content++ // audio, not text: progress, but no text bytes
			o.audio++
		}
	}
	if len(c.Choices) == 0 && len(c.Usage) > 0 && !rawjson.IsNull(c.Usage) && usageCounts(c.Usage) && o.allFinished() {
		// The usage-only chunk comes after every choice has finished. One
		// that doesn't count anything ({}), or arrives while a choice is still
		// open, isn't the end: if the stream stops there, it's incomplete.
		o.usageEnd = true
		o.done = true
	}
	for _, ch := range c.Choices {
		// A finished choice is closed: more of its output (text, a tool
		// call, audio) is a second ending a client that acted on the first
		// never sees, or appends ("firstlate"). Empty deltas after the end
		// are fine (some engines send them).
		if o.choices[ch.Index] && choiceOutput(ch) {
			o.invalid++
			o.why = "upstream sent more of a choice after it finished"
			return
		}
	}
	for i := range c.Choices {
		// A tool call's id and name may come in any of its fragments, but
		// by the choice's end it has had both.
		ch := &c.Choices[i]
		if !o.noteTools(ch.Index, &ch.Delta) {
			o.invalid++
			o.why = "upstream sent more tool calls than an answer may hold"
			if o.mixed {
				o.why = "upstream mixed a function and a custom tool call"
			}
			return
		}
		if ch.FinishReason != nil && cutOff(*ch.FinishReason) {
			if o.cutShort == nil {
				o.cutShort = map[int]bool{}
			}
			o.cutShort[ch.Index] = true
		}
		if ch.FinishReason != nil && *ch.FinishReason != "" && !o.toolsWhole(ch.Index) {
			o.invalid++
			o.why = "upstream finished a tool call without its id, name or arguments"
			return
		}
		if ch.FinishReason != nil && !o.calledFor(ch.Index, *ch.FinishReason) {
			o.invalid++
			o.why = "upstream finished with " + *ch.FinishReason + " but sent no tool call"
			return
		}
	}
	counted := false
	for _, ch := range c.Choices {
		if o.choices == nil {
			o.choices = map[int]bool{}
		}
		if _, seen := o.choices[ch.Index]; !seen {
			if len(o.choices) >= maxChoices {
				continue // a malformed stream can't grow this without limit
			}
			o.choices[ch.Index] = false
		}
		d := ch.Delta
		text := ch.Text != ""
		o.bytes += int64(len(ch.Text))
		for _, t := range d.texts() {
			o.bytes += int64(len(t[1]))
			text = text || t[1] != ""
		}
		// The same test as choiceOutput's (before, `[]` or
		// `{}` here counted as output, and [DONE] after it as an answer).
		tools := rawjson.Some(d.ToolCalls) || rawjson.Some(d.FunctionCall)
		if tools {
			o.bytes += int64(len(d.ToolCalls) + len(d.FunctionCall))
		}
		audio := d.Audio != nil && d.Audio.Data != "" // an audio-only answer is output too
		if audio {
			if o.b64 == nil {
				o.b64 = map[int]b64Tail{}
			}
			t := o.b64[ch.Index]
			if !t.feed(d.Audio.Data) {
				// Not audio a client can decode ("!!!"), as speech.audio.delta
				// is checked (before, relayed as a success).
				o.invalid++
				o.why = "upstream sent chat audio that isn't base64"
				return
			}
			o.b64[ch.Index] = t
		}
		if ch.FinishReason != nil && *ch.FinishReason != "" && !o.audioWhole(ch.Index) {
			o.invalid++
			o.why = "upstream ended chat audio partway through a base64 group"
			return
		}
		if text || tools || audio {
			o.produced = true
		}
		if !counted && (text || tools || audio) {
			o.content++
			counted = true
		}
		if ch.FinishReason != nil && *ch.FinishReason != "" {
			o.choices[ch.Index] = true
			reason := *ch.FinishReason
			if len(reason) > maxFinishLen {
				reason = "<oversized>" // kept with the record: not the backend's to size (boundRecord)
			}
			if o.failFinish == "" && failedFinish(reason) {
				o.failFinish = reason
			}
			if o.finish == "" || ch.Index == 0 {
				o.finish = reason
			}
		}
	}
	// Recomputed on every event, not sticky: with n > 1 a choice can start
	// after the ones seen so far have finished. Only the usage-only chunk and
	// terminal events end the answer for good.
	// With n > 1, a choice that never showed up isn't finished either: the
	// answer is complete only once as many choices as requested have ended.
	if !o.terminal && !o.usageEnd && len(o.choices) > 0 {
		all := len(o.choices) >= o.expect
		for _, f := range o.choices {
			all = all && f
		}
		o.done = all
	}
}

// indicesOK reports choice indices the request can have: 0 to n-1 (n per
// prompt for a completions batch), or below maxChoices when n isn't known.
// An index outside that can't be one of the answers the client asked for,
// and counting it would let a stream look complete without them.
func (o *streamObserver) indicesOK(choices []sseChoice) bool {
	limit := maxChoices
	if o.expect > 0 {
		limit = o.expect
	}
	var seen [maxChoices]bool // one event names each choice once
	for _, ch := range choices {
		if ch.Index < 0 || ch.Index >= limit || ch.Index >= maxChoices || seen[ch.Index] {
			return false
		}
		seen[ch.Index] = true
	}
	return true
}

// indexed reports whether c's choices can be told apart: each has its index,
// or only one choice was asked for (an engine may leave the index out then).
func (o *streamObserver) indexed(c *sseChunk) bool { return !c.noIndex || o.expect <= 1 }

// allFinished reports whether every choice the request asked for has a
// finish reason.
func (o *streamObserver) allFinished() bool {
	if len(o.choices) < max(o.expect, 1) {
		return false
	}
	for _, f := range o.choices {
		if !f {
			return false
		}
	}
	return true
}

// usageCounts reports a usage block with at least one token count in it: one
// accounting can read (usageJSON), so a whole number, not null or 0.5. A
// block without one isn't the usage the stream is waited for.
func usageCounts(raw json.RawMessage) bool {
	var u map[string]json.RawMessage
	if json.Unmarshal(raw, &u) != nil {
		return false
	}
	for _, k := range []string{"prompt_tokens", "completion_tokens", "total_tokens", "input_tokens", "output_tokens"} {
		var n int64
		if v, ok := u[k]; ok && !rawjson.IsNull(v) && json.Unmarshal(v, &n) == nil && validTokens(n) {
			return true
		}
	}
	return false
}

func (o *streamObserver) fail(msg, kind string) {
	if msg == "" {
		msg = "unknown error"
	}
	o.errMsg = truncate(safeSummary(msg), 200)
	o.errKind = kind
	o.done, o.terminal = true, true
}

// Kinds of in-band errors, for the backend's health: a server error counts
// like an HTTP 500 (a stream's 200 was sent before its worker failed), a rate
// limit like a 429, and the client's own mistakes not at all. An aborted
// generation (an engine restarting, a request it dropped) fails the request
// but leaves the backend's health as it was.
const (
	errServer    = "server"
	errRateLimit = "rate_limit"
	errClient    = "client"
	errAborted   = "aborted"
)

// textDeltas are the Responses (and transcription) events whose delta is a
// string a client appends: text, refusals, reasoning, tool arguments and
// inputs, transcripts, audio. Other delta events are passed on unchecked.
var textDeltas = map[string]bool{
	"response.output_text.delta":                true,
	"response.refusal.delta":                    true,
	"response.reasoning_text.delta":             true,
	"response.reasoning_summary_text.delta":     true,
	"response.function_call_arguments.delta":    true,
	"response.custom_tool_call_input.delta":     true,
	"response.mcp_call_arguments.delta":         true,
	"response.code_interpreter_call_code.delta": true,
	"response.audio.delta":                      true,
	"response.audio.transcript.delta":           true,
	"transcript.text.delta":                     true,
}

// failedFinish reports a finish reason that means the generation failed
// rather than ended: vLLM's "error" and "abort". Other reasons ("stop",
// "length", "tool_calls", "content_filter", an engine's own) are endings.
func failedFinish(r string) bool { return r == "error" || r == "abort" }

// failedFinishError is the record's error, and its in-band kind, for a
// choice that ended with the failure reason r.
func failedFinishError(r string) (msg, kind string) {
	kind = errServer
	if r == "abort" {
		kind = errAborted
	}
	return "upstream error: the generation ended with finish_reason " + strconv.Quote(r), kind
}

// failedChoice returns the first failure finish reason (failedFinish) of
// a non-streamed answer's choices, read in place; "" if none.
func failedChoice(data []byte) string {
	var r string
	n := 0
	rawjson.EachElem(rawjson.Obj(data, "choices"), func(c []byte) bool {
		var s string
		if f := rawjson.Obj(c, "finish_reason"); len(f) > 0 && json.Unmarshal(f, &s) == nil && failedFinish(s) {
			r = s
		}
		n++
		return r == "" && n < maxChoices
	})
	return r
}

// errorKind classifies an OpenAI-style error value by its code, type or
// status: {"code":500} (vLLM, llama.cpp), {"type":"server_error"},
// {"code":"rate_limit_exceeded"}. Unknown stays "": not held against the
// backend.
func errorKind(raw json.RawMessage) string {
	if !rawjson.IsObject(raw) {
		return ""
	}
	for _, v := range []json.RawMessage{rawjson.Obj(raw, "code"), rawjson.Obj(raw, "status"), rawjson.Obj(raw, "type")} { // exact keys
		if k := codeKind(v); k != "" {
			return k
		}
	}
	return ""
}

// codeKind classifies one error code: an HTTP status (a number, or digits in
// a string) or a name.
func codeKind(raw json.RawMessage) string {
	if len(raw) == 0 || rawjson.IsNull(raw) {
		return ""
	}
	var n float64
	var name string
	if json.Unmarshal(raw, &n) != nil {
		if json.Unmarshal(raw, &name) != nil {
			return ""
		}
		if v, err := strconv.Atoi(strings.TrimSpace(name)); err == nil {
			n = float64(v)
		}
	}
	switch {
	case n == 429:
		return errRateLimit
	case n >= 500 && n < 600:
		return errServer
	case n >= 400 && n < 500:
		return errClient
	}
	name = strings.ToLower(name)
	switch {
	case name == "":
		return ""
	case strings.Contains(name, "rate_limit") || strings.Contains(name, "ratelimit") || strings.Contains(name, "too_many") || strings.Contains(name, "toomany"):
		return errRateLimit
	case strings.Contains(name, "server") || strings.Contains(name, "internal") || strings.Contains(name, "overload") ||
		strings.Contains(name, "unavailable") || strings.Contains(name, "engine") || strings.Contains(name, "timeout"):
		return errServer
	case strings.Contains(name, "invalid") || strings.Contains(name, "badrequest") || strings.Contains(name, "bad_request") ||
		strings.Contains(name, "context_length") || strings.Contains(name, "not_found") || strings.Contains(name, "notfound") ||
		strings.Contains(name, "permission") || strings.Contains(name, "auth") || strings.Contains(name, "content_filter") ||
		strings.Contains(name, "policy"):
		return errClient
	}
	return ""
}

// errorMessage reads an OpenAI-style error value: {"message":...} or a string.
func errorMessage(raw json.RawMessage) string {
	if m, _ := rawjson.String(raw, "message"); m != "" { // exact key
		return m
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return string(raw)
}

// mediaStreams are the media endpoints that may stream (speech with
// stream_format "sse", images and transcriptions with stream: true): their
// stream is complete only with a result (streamObserver), and a success in
// the other representation than the one asked for is refused (relay).
var mediaStreams = map[string]bool{"/audio/speech": true, "/audio/transcriptions": true, "/audio/translations": true,
	"/images/generations": true, "/images/edits": true}

// mediaResult reports whether a media stream's terminal event carries its
// result: a transcript's text (a string, empty for silence), an image's
// b64_json or url (a nonempty string).
func mediaResult(c *sseChunk) bool {
	var s string
	if c.Type == "transcript.text.done" {
		return rawString(c.Text) && json.Unmarshal(c.Text, &s) == nil // null is no transcript
	}
	var b, u string
	if len(c.B64) > 0 && json.Unmarshal(c.B64, &b) != nil {
		b = ""
	}
	if len(c.URL) > 0 && json.Unmarshal(c.URL, &u) != nil {
		u = ""
	}
	return imageResult(b, u)
}

// imageResult reports a usable image result: base64 data that decodes
// (checked in small pieces, nothing kept; valid base64 isn't proof of a
// valid image), or a link the client can follow (http, https, or a data:
// URL), never fetched. Either one is enough.
func imageResult(b64, link string) bool {
	if b64 != "" && validBase64(b64) {
		return true
	}
	if link == "" {
		return false
	}
	u, err := url.Parse(link)
	if err != nil {
		return false
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		return u.Host != ""
	case "data":
		// Something after the comma: "data:" or "data:image/png;base64,"
		// alone is no image.
		_, payload, ok := strings.Cut(u.Opaque, ",")
		return ok && strings.TrimSpace(payload) != ""
	}
	return false
}

// validBase64 reports standard base64 (speech audio; padded, or not as some
// engines send it) of at least one byte, checked as it is decoded in small
// pieces: no decoded copy of the audio is kept. Line breaks alone decode to
// nothing, and nothing is no result.
func validBase64(s string) bool {
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding} {
		if n, err := io.Copy(io.Discard, base64.NewDecoder(enc, strings.NewReader(s))); err == nil {
			return n > 0
		}
	}
	return false
}

// b64Tail follows one choice's streamed chat audio as base64, a delta at a
// time, keeping only where the last 4-character group stands: rem data
// characters into it, and need "=" still owed to close it. A stream whose
// chunks are each padded ("UklG" then "Rg==") and one split anywhere ("Ukl"
// then "GRg==", or "Ug=" then "=") both read as base64; whole says whether
// what has come so far decodes (before, each delta was
// judged alone, and an answer ending "A" or "AA=" was a success).
type b64Tail struct{ rem, need uint8 }

// feed takes a delta's data: the standard alphabet, with line breaks
// skipped as validBase64's decoder skips them (spaces and tabs are not), and
// "=" only where it closes a group. It reports false for data that can't be
// base64 whatever follows, and for a delta with no base64 in it.
func (t *b64Tail) feed(s string) bool {
	some, padded := false, false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\n' || c == '\r':
			continue
		case c == '=':
			if t.need == 0 {
				switch t.rem {
				case 2:
					t.need = 2
				case 3:
					t.need = 1
				default:
					return false // no group to close
				}
			}
			if t.need--; t.need == 0 {
				t.rem = 0
			}
			padded = true
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == '+', c == '/':
			if t.need > 0 || padded {
				return false // data after padding
			}
			t.rem = (t.rem + 1) % 4
		default:
			return false
		}
		some = true
	}
	return some
}

// whole reports the audio so far as base64 that decodes: no group left
// half-padded, nor one data character alone (2 or 3 unpadded are fine, as
// validBase64 reads them).
func (t b64Tail) whole() bool { return t.need == 0 && t.rem != 1 }

// maxSequence bounds a sequence_number (and an output or content index):
// the largest integer a JavaScript client reads exactly, and room for the
// router's own error event to follow it (seq+1) without overflowing.
const maxSequence = 1<<53 - 1

// sequenceNumber reads a Responses event's sequence_number: a whole number
// from 0 to maxSequence, written as one (not 1.0, 1e3 or -1).
func sequenceNumber(raw json.RawMessage) (int64, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || len(raw) > 16 {
		return 0, false
	}
	for _, b := range raw {
		if b < '0' || b > '9' {
			return 0, false
		}
	}
	var n int64
	if json.Unmarshal(raw, &n) != nil || n > maxSequence {
		return 0, false
	}
	return n, true
}

// identityString reads an identity field (an id, a model name) that may be
// absent: present is false for no field or null, ok false for one that
// isn't a string or is over maxIdentity bytes. A long one is refused from
// its raw length, before decoding it (a string can be escaped up to six
// bytes a character).
func identityString(raw []byte) (s string, present, ok bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || rawjson.IsNull(raw) {
		return "", false, false
	}
	if len(raw) > 6*maxIdentity+2 || json.Unmarshal(raw, &s) != nil || len(s) > maxIdentity {
		return "", true, false
	}
	return s, true, true
}

// eventNeeds are the placement fields each known Responses delta and
// lifecycle event carries (the API's schema): an SDK files the event by
// them. The audio deltas have none.
var eventNeeds = map[string][]string{
	"response.output_item.added":                {"output_index"},
	"response.output_item.done":                 {"output_index"},
	"response.content_part.added":               {"item_id", "output_index", "content_index"},
	"response.content_part.done":                {"item_id", "output_index", "content_index"},
	"response.output_text.done":                 {"item_id", "output_index", "content_index"},
	"response.refusal.done":                     {"item_id", "output_index", "content_index"},
	"response.reasoning_text.done":              {"item_id", "output_index", "content_index"},
	"response.reasoning_summary_part.added":     {"item_id", "output_index", "summary_index"},
	"response.reasoning_summary_part.done":      {"item_id", "output_index", "summary_index"},
	"response.reasoning_summary_text.done":      {"item_id", "output_index", "summary_index"},
	"response.function_call_arguments.done":     {"item_id", "output_index"},
	"response.custom_tool_call_input.done":      {"item_id", "output_index"},
	"response.mcp_call_arguments.done":          {"item_id", "output_index"},
	"response.output_text.delta":                {"item_id", "output_index", "content_index"},
	"response.refusal.delta":                    {"item_id", "output_index", "content_index"},
	"response.reasoning_text.delta":             {"item_id", "output_index", "content_index"},
	"response.reasoning_summary_text.delta":     {"item_id", "output_index", "summary_index"},
	"response.function_call_arguments.delta":    {"item_id", "output_index"},
	"response.custom_tool_call_input.delta":     {"item_id", "output_index"},
	"response.mcp_call_arguments.delta":         {"item_id", "output_index"},
	"response.code_interpreter_call_code.delta": {"item_id", "output_index"},
}

// deltaPlace checks a Responses event's item_id (a string up to
// maxIdentity bytes) and output_index, content_index and summary_index
// (whole numbers), each when present, and that the fields in need are: ""
// if they're fine, else what's wrong (naming the field, never its value).
func deltaPlace(data []byte, need ...string) string {
	for _, k := range need {
		if _, has := rawjson.Field(data, k); !has {
			return "upstream sent a Responses event without its " + k
		}
	}
	if v, has := rawjson.Field(data, "item_id"); has {
		if _, present, ok := identityString(v); !ok {
			if present && bytes.HasPrefix(bytes.TrimSpace(v), []byte(`"`)) {
				return "upstream sent a Responses delta whose item_id is longer than 256 bytes"
			}
			return "upstream sent a Responses delta whose item_id isn't a string"
		}
	}
	for _, k := range []string{"output_index", "content_index", "summary_index"} {
		if v, has := rawjson.Field(data, k); has {
			if _, ok := sequenceNumber(v); !ok {
				return "upstream sent a Responses delta whose " + k + " isn't a whole number"
			}
		}
	}
	return ""
}

// essentialFields are known Responses events' payloads, checked when
// present: their kind ('{' an object, '"' a string); null is no payload.
var essentialFields = map[string]struct {
	name string
	kind byte
}{
	"response.output_item.added":            {"item", '{'},
	"response.output_item.done":             {"item", '{'},
	"response.content_part.added":           {"part", '{'},
	"response.content_part.done":            {"part", '{'},
	"response.output_text.done":             {"text", '"'},
	"response.reasoning_text.done":          {"text", '"'},
	"response.refusal.done":                 {"refusal", '"'},
	"response.function_call_arguments.done": {"arguments", '"'},
	"response.custom_tool_call_input.done":  {"input", '"'},
	"response.mcp_call_arguments.done":      {"arguments", '"'},
	"response.reasoning_summary_text.done":  {"text", '"'},
	"response.reasoning_summary_part.added": {"part", '{'},
	"response.reasoning_summary_part.done":  {"part", '{'},
}

// choiceOutput reports a chunk choice that carries output: text, a tool or
// function call, or audio.
func choiceOutput(ch sseChoice) bool {
	if ch.Text != "" {
		return true
	}
	for _, t := range ch.Delta.texts() {
		if t[1] != "" {
			return true
		}
	}
	d := ch.Delta
	return rawjson.Some(d.ToolCalls) || rawjson.Some(d.FunctionCall) || (d.Audio != nil && d.Audio.Data != "")
}
