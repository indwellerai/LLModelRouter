package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"

	"llmodelrouter/internal/rawjson"
)

// isBackground reports whether a Responses body may ask for background mode:
// anything but absent, null or false (a backend may read 1 or "true" as
// true), so a value the router can't read is refused, not forwarded.
func isBackground(body map[string]json.RawMessage) bool {
	return !falseOrAbsent(body["background"])
}

// falseOrAbsent reports whether a boolean field is missing, null or false.
func falseOrAbsent(v json.RawMessage) bool {
	t := string(bytes.TrimSpace(v))
	return t == "" || t == "null" || t == "false"
}

// hasResponseState reports whether a Responses body refers to state stored
// on a backend.
func hasResponseState(body map[string]json.RawMessage) bool {
	for _, k := range []string{"previous_response_id", "conversation"} {
		if v, ok := body[k]; ok && !rawjson.IsNull(v) && string(bytes.TrimSpace(v)) != `""` {
			return true
		}
	}
	ids, ok := stateRefs(body) // input item references count too (the same reader the ownership check uses)
	return len(ids) > 0 || !ok
}

// maxRequestFields bounds a JSON request's top-level fields (real requests
// have a few dozen at most).
const maxRequestFields = 1024

// maxFieldName bounds a top-level field's name (an API's are a few dozen
// bytes): the payload copies every name, and checks scan them.
const maxFieldName = 256

// longFieldName returns a top-level field (or form part) name longer than
// maxFieldName, or "".
func longFieldName(req map[string]json.RawMessage, form *multipartForm) string {
	for k := range req {
		if len(k) > maxFieldName {
			return k
		}
	}
	if form != nil {
		for _, p := range form.parts {
			if len(p.name) > maxFieldName {
				return p.name
			}
		}
	}
	return ""
}

// routerReadFields are the top-level fields the router reads on every
// endpoint, extra_endpoints included.
var routerReadFields = map[string]bool{"model": true, "stream": true, "stream_options": true}

// foldedFieldName returns a top-level JSON field whose name isn't its own
// rawjson.Fold (the first in order), or "": the name a case-insensitive
// decoder (Go's encoding/json) reads as another field than the router does.
// On the built-in endpoints (strict) every such name counts: the OpenAI API
// and the engines name their fields in lowercase, and the router reads,
// counts or removes many (n, the caps, engine fields), so a variant could
// carry what it didn't see. On extra_endpoints, which may be any API, only
// a variant of a field the router reads there, or of another field in the
// request, counts.
func foldedFieldName(req map[string]json.RawMessage, strict bool) string {
	found := ""
	for k := range req {
		f := rawjson.Fold(k)
		if f == k || found != "" && k > found {
			continue
		}
		if _, beside := req[f]; strict || beside || routerReadFields[f] {
			found = k
		}
	}
	return found
}

// fieldOverhead is what one decoded top-level field costs beyond its bytes
// (map entry, key string, slice header), reserved per field.
const fieldOverhead = 256

// endpointCapKeys are the output-cap fields each endpoint actually reads,
// the first being the one the router adds. A field from another endpoint's
// API (max_tokens on /responses) is ignored by the backend, so it must not
// count as a cap.
var endpointCapKeys = map[string][]string{
	"/chat/completions": {"max_tokens", "max_completion_tokens"},
	"/completions":      {"max_tokens"},
	"/responses":        {"max_output_tokens"},
}

// normalizeNative rewrites llama.cpp's own spellings of the output cap and
// the completion count into the OpenAI ones the router counts, and removes
// them: n_predict becomes the endpoint's cap (max_tokens, max_output_tokens),
// n_cmpl becomes n. llama.cpp reads its own spelling first, so passed on as
// they were they decided the work while the router held, capped and checked
// what the OpenAI fields said (before, max_tokens 1 with
// n_predict -1 was reserved as one token and generated without a limit, and
// n 1 with n_cmpl 16 held one slot for 16 sequences). Both spellings with
// different values is a client error. Returns what it did, for applied.
//
// n_predict 0 asks llama.cpp to evaluate the prompt and generate nothing:
// max_tokens 0 on legacy completions (scoring); chat and Responses can't ask
// for that, so it's refused (before, 0 was dropped as "no
// limit"). Below 0 (-1 no limit, -2 until the context is full) is no cap.
//
// config: body is a route's defaults or overrides, translated on its own
// before it's merged with the request (so precedence works on one spelling):
// there n_cmpl on Responses is dropped, as n is (notForEndpoint).
func normalizeNative(body map[string]json.RawMessage, endpoint string, config ...bool) (string, *prepError) {
	fromConfig := len(config) > 0 && config[0]
	if !paramEndpoints[endpoint] {
		return "", nil
	}
	var notes []string
	conflict := func(native, std string) *prepError {
		return &prepError{status: http.StatusBadRequest, code: "conflicting_parameters", msg: fmt.Sprintf(
			"Invalid request: `%s` and `%s` disagree. Send one of them.", native, std)}
	}
	if raw, ok := body["n_predict"]; ok {
		delete(body, "n_predict")
		if !rawjson.IsNull(raw) {
			n, err := capValue("n_predict", raw)
			if err != nil {
				return "", &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: "Invalid request: " + err.Error() + "."}
			}
			std := endpointCapKeys[endpoint][0]
			var have int64
			found := false
			for _, k := range endpointCapKeys[endpoint] {
				if v, ok := body[k]; ok && !rawjson.IsNull(v) {
					if c, err := capValue(k, v); err == nil {
						have, found, std = c, true, k
						break
					}
				}
			}
			switch {
			case n == 0 && !zeroCapOK(endpoint):
				return "", &prepError{status: http.StatusBadRequest, code: "unsupported_parameter", msg: fmt.Sprintf(
					"Invalid request: `n_predict: 0` (generate nothing) isn't something %s can do; it scores a prompt on /v1/completions only.", endpoint)}
			case found && n >= 0 && have != n:
				return "", conflict("n_predict", std)
			case !found && n >= 0:
				body[std] = json.RawMessage(strconv.FormatInt(n, 10))
				notes = append(notes, "n_predict→"+std)
			default:
				notes = append(notes, "n_predict removed") // no limit, or the same one: the cap (or ceiling) decides
			}
		}
	}
	if raw, ok := body["n_cmpl"]; ok {
		delete(body, "n_cmpl")
		if !rawjson.IsNull(raw) {
			var n float64
			if json.Unmarshal(raw, &n) != nil || n != math.Trunc(n) || n < 1 || n > maxChoices {
				return "", &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: fmt.Sprintf("Invalid request: `n_cmpl` must be a whole number from 1 to %d.", maxChoices)}
			}
			if endpoint == "/responses" && fromConfig {
				notes = append(notes, "n_cmpl skipped") // not a Responses field, as n isn't
			} else if endpoint == "/responses" {
				if n != 1 {
					return "", &prepError{status: http.StatusBadRequest, code: "unsupported_parameter", msg: "Invalid request: the Responses API makes one answer; `n_cmpl` isn't supported."}
				}
			} else if v, ok := body["n"]; ok && !rawjson.IsNull(v) {
				var have float64
				if json.Unmarshal(v, &have) != nil || have != n {
					return "", conflict("n_cmpl", "n")
				}
			} else {
				body["n"] = json.RawMessage(strconv.FormatInt(int64(n), 10))
				notes = append(notes, "n_cmpl→n")
			}
		}
	}
	return strings.Join(notes, ", "), nil
}

// applyCeiling enforces a model's max_output_tokens: client caps above it are
// lowered, a request without a cap the endpoint reads gets one, and caps of
// zero or below (some engines read -1 as "no limit") are replaced by it. A cap
// that isn't a whole number is an error. Returns what it did, for Record.Applied.
func applyCeiling(body map[string]json.RawMessage, endpoint string, ceiling int64, capField string) (string, error) {
	var changed []string
	valid := endpointCapKeys[endpoint]
	found := false
	for _, k := range capKeys { // every spelling is checked and lowered, not only the endpoint's
		raw, ok := body[k]
		if !ok || rawjson.IsNull(raw) {
			continue
		}
		n, err := capValue(k, raw)
		if err != nil {
			return "", err
		}
		if slicesContains(valid, k) {
			found = true
		}
		if n > ceiling || n < 0 || (n == 0 && !zeroCapOK(endpoint)) {
			body[k] = json.RawMessage(strconv.FormatInt(ceiling, 10))
			changed = append(changed, fmt.Sprintf("ceiling %s %s→%d", k, strings.TrimSpace(string(raw)), ceiling))
		}
	}
	if !found && len(valid) > 0 {
		k := valid[0]
		if endpoint == "/chat/completions" && capField != "" {
			k = capField
		}
		body[k] = json.RawMessage(strconv.FormatInt(ceiling, 10))
		changed = append(changed, fmt.Sprintf("ceiling %s %d", k, ceiling))
	} else if found && endpoint == "/chat/completions" && capField != "" {
		// The backend reads one spelling, and may reject the other (OpenAI's
		// reasoning models refuse max_tokens): the tightest cap given (already
		// lowered to the ceiling above) goes in its field, the other is removed.
		n := ceiling
		for _, k := range valid {
			if raw, ok := body[k]; ok && !rawjson.IsNull(raw) {
				if v, err := capValue(k, raw); err == nil && v < n {
					n = v
				}
			}
		}
		for _, k := range valid {
			if _, ok := body[k]; ok && k != capField {
				delete(body, k)
				changed = append(changed, fmt.Sprintf("%s→%s", k, capField))
			}
		}
		if raw, ok := body[capField]; !ok || rawjson.IsNull(raw) || string(raw) != strconv.FormatInt(n, 10) {
			body[capField] = json.RawMessage(strconv.FormatInt(n, 10))
			changed = append(changed, fmt.Sprintf("ceiling %s %d", capField, n))
		}
	}
	return strings.Join(changed, ", "), nil
}

// normalizeCap leaves a chat request with only the cap spelling the backend
// reads (cap_field), holding the tightest cap given: a backend may ignore
// the other spelling, or reject it (OpenAI's reasoning models refuse
// max_tokens).
func normalizeCap(body map[string]json.RawMessage, capField string) string {
	if capField == "" {
		return ""
	}
	var n int64
	var other string
	for _, k := range endpointCapKeys["/chat/completions"] {
		raw, ok := body[k]
		if !ok {
			continue
		}
		if k != capField {
			other = k
			delete(body, k)
		}
		if v, err := capValue(k, raw); err == nil && !rawjson.IsNull(raw) && v > 0 && (n == 0 || v < n) {
			n = v
		}
	}
	if other == "" {
		return ""
	}
	if n > 0 {
		body[capField] = json.RawMessage(strconv.FormatInt(n, 10))
	}
	return fmt.Sprintf("%s→%s", other, capField)
}

// capValue reads an output cap: a whole number (written as 100 or 100.0).
func capValue(k string, raw json.RawMessage) (int64, error) {
	var n float64
	if json.Unmarshal(raw, &n) != nil {
		return 0, fmt.Errorf("`%s` must be a number", k)
	}
	if n != math.Trunc(n) || math.Abs(n) > 1e15 {
		return 0, fmt.Errorf("`%s` must be a whole number", k)
	}
	return int64(n), nil
}

// outputCap returns the output-token cap the endpoint will apply, and
// whether there is one: 0 is a cap only where the endpoint allows it
// (zeroCapOK: prompt scoring that generates nothing), otherwise it's none.
func outputCap(body map[string]json.RawMessage, endpoint string) (int64, bool) {
	keys := endpointCapKeys[endpoint]
	if keys == nil {
		keys = capKeys
	}
	for _, k := range keys {
		if raw, ok := body[k]; ok && !rawjson.IsNull(raw) { // null is no cap (it would decode as 0)
			var n float64
			if json.Unmarshal(raw, &n) == nil && (n > 0 || (n == 0 && zeroCapOK(endpoint))) {
				return int64(min(n, 1e15)), true // validated on the way in; config values are clamped
			}
		}
	}
	return 0, false
}

// prepared is one attempt's request, as it is sent to that backend: the
// serving model's defaults, overrides and ceiling applied, the cap in the
// backend's spelling, the upstream model name set.
type prepared struct {
	reqFacts
	payload  []byte
	body     map[string]json.RawMessage // a JSON request's body as sent, until encodePayload makes it payload
	ctype    string
	applied  string // what the router changed, for Record.Applied
	injected bool   // stream_options.include_usage was added by the router
	usage    bool   // a stream that asks for the usage chunk (the client's or injected)
	replay   bool   // safe to send to another backend after an ambiguous failure
}

// reqFacts is what a request asks of its backend, read once (readFacts) from
// the body as it is sent: defaults, overrides, the ceiling and llama.cpp's
// spellings applied. Planning, holds, the context check, answer checks and
// the Record all read it, never the client's body.
//
// It depends on the route, not the backend: what prepareFrom does per
// backend (engine_fields, cap_field) never changes a fact, so planning's
// facts (factsFor, once per route) are the sent request's.
type reqFacts struct {
	jsonOut   bool     // the request asks for JSON output (jsonFormat)
	maxTokens int64    // output cap sent (0 = none, unless capped)
	minTokens int64    // vLLM's min_tokens: output the engine generates at least (0 = none)
	capped    bool     // there is a cap (maxTokens 0 is one only on legacy completions: zeroCapOK)
	choices   int      // completions returned (n per prompt; 1 when not set)
	gens      int      // completions generated: choices, or best_of per prompt (what the cap applies to)
	batch     int      // inputs an embeddings, rerank or score request has the engine run (0: not a batch endpoint)
	needs     []string // capabilities the request uses (requestNeeds)
	echoN     int      // legacy completions with echo: completions per prompt, each repeating it (0: no echo)
	rec       recFacts // the Record's request facts (generation endpoints only)
}

// readFacts reads a JSON request's facts from body, its final form. A value
// the router can't read (n, best_of, a cap) is refused, whoever set it.
func readFacts(body map[string]json.RawMessage, endpoint string) (reqFacts, *prepError) {
	var p reqFacts
	p.jsonOut = jsonFormat(endpoint, body)
	p.needs = requestNeeds(body)
	if paramEndpoints[endpoint] {
		p.rec = readRecFacts(body)
	}
	p.choices = 1
	if raw, ok := body["n"]; ok && !rawjson.IsNull(raw) && endpoint != "/responses" {
		var n float64
		if json.Unmarshal(raw, &n) != nil || n != math.Trunc(n) || n < 1 || n > maxChoices {
			return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: fmt.Sprintf("Invalid request: `n` must be a whole number from 1 to %d.", maxChoices)}
		}
		p.choices = int(n)
	}
	if endpoint == "/completions" {
		// echo repeats each prompt before each of its completions.
		var echo bool
		if json.Unmarshal(body["echo"], &echo) == nil && echo {
			p.echoN = p.choices
		}
	}
	p.gens = p.choices
	switch endpoint {
	// Each input of a batch is a sequence the engine runs, as n
	// completions are: it takes that many of the server's max_concurrent
	// (gensOf), though never more than all of them.
	case "/embeddings":
		p.batch = embeddingInputs(body["input"])
	case "/rerank":
		_, docs := body["documents"]
		if _, texts := body["texts"]; docs && texts {
			return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: "Invalid request: send the documents to rank as `documents` or as `texts`, not both."}
		}
		p.batch, _ = rerankWant(body)
	case "/moderations":
		p.batch = moderationInputs(body["input"])
	case "/score":
		if p.batch = scorePairs(body); p.batch == 0 {
			// Lists that don't pair up (the backend may refuse them, or
			// pair them its own way): the longer list is what is sent.
			p.batch = scoreLists(body)
		}
	}
	if endpoint == "/completions" || endpoint == "/chat/completions" {
		// best_of candidates generated (n of them returned), for each prompt
		// of a legacy batch. Chat too: an engine that reads
		// it there (vLLM's V0 engine does) generates that many, and before,
		// the router held one slot and one hold for all of them. One that
		// ignores it is only reserved for more than it runs.
		prompts, best := 1, p.choices
		if raw, ok := body["prompt"]; ok && endpoint == "/completions" {
			prompts = promptCount(raw)
		}
		if raw, ok := body["best_of"]; ok && !rawjson.IsNull(raw) {
			var b float64
			if json.Unmarshal(raw, &b) != nil || b != math.Trunc(b) || b < 1 || b > maxChoices {
				return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: fmt.Sprintf("Invalid request: `best_of` must be a whole number from 1 to %d.", maxChoices)}
			}
			if int(b) < p.choices {
				return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: "Invalid request: `best_of` must be at least `n`."}
			}
			best = int(b)
		}
		if prompts*best > maxChoices {
			return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: fmt.Sprintf(
				"Invalid request: %d prompts × %d completions each is %d; the router allows at most %d in one request.", prompts, best, prompts*best, maxChoices)}
		}
		p.choices, p.gens = p.choices*prompts, best*prompts
	}
	for _, k := range capKeys {
		// Caps a default or override set are checked like the client's.
		if raw, ok := body[k]; ok && !rawjson.IsNull(raw) {
			if _, err := capValue(k, raw); err != nil {
				return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: "Invalid request: " + err.Error() + "."}
			}
		}
	}
	p.maxTokens, p.capped = outputCap(body, endpoint)
	// vLLM's min_tokens is a floor on output: counted (context, quota hold),
	// and refused above the cap the request is sent with, which the engine
	// would refuse too, only after the slot and hold.
	if raw, ok := body["min_tokens"]; ok && !rawjson.IsNull(raw) && paramEndpoints[endpoint] {
		var n float64
		if json.Unmarshal(raw, &n) != nil || n != math.Trunc(n) || n < 0 || n > 1e15 {
			return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: "Invalid request: `min_tokens` must be a whole number, 0 or more."}
		}
		if p.capped && int64(n) > p.maxTokens {
			return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: fmt.Sprintf(
				"Invalid request: `min_tokens` (%d) is more than the output cap the request is sent with (%d).", int64(n), p.maxTokens)}
		}
		p.minTokens = int64(n)
	}
	return p, nil
}

// zeroCapOK reports an endpoint where an output cap of 0 is a real request:
// legacy completions with echo (and logprobs) score the prompt without
// generating anything.
func zeroCapOK(endpoint string) bool { return endpoint == "/completions" }

// prepError is a problem with the request itself found while preparing it:
// answered to the client, not counted against the backend.
type prepError struct {
	status   int
	code     string
	msg      string
	stateful bool // a default or override added stored Responses state (see stateful)
}

// prepareAttempt builds what one attempt sends. The same steps decide the
// quota reservation (with marshal false: nothing is encoded), so a
// reservation and the request it covers can't disagree. domains is how many
// state domains the request could reach (stateful Responses need one).
func prepareAttempt(req map[string]json.RawMessage, form *multipartForm, endpoint string, route *Route, b *binding, upstream string, stream bool, domains int, marshal bool) (prepared, *prepError) {
	p, perr := prepareFrom(bodyOf(req, endpoint, route), form, endpoint, route, b, upstream, stream, domains, marshal)
	if perr == nil && marshal {
		perr = p.encodePayload()
	}
	return p, perr
}

// prepareFrom is prepareAttempt from the request as the route sends it
// (bodyOf), merged once by the caller for every check that reads it.
func prepareFrom(rb routeBody, form *multipartForm, endpoint string, route *Route, b *binding, upstream string, stream bool, domains int, marshal bool) (prepared, *prepError) {
	p := prepared{ctype: "application/json"}
	if form != nil {
		p.replay = replaySafe(endpoint, nil, false)
		// n is what decides the work, as with JSON: image edits and
		// variations make n images. It takes that many of max_concurrent.
		p.gens, p.choices = 1, 1
		if v := form.value("n"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > maxChoices {
				return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: fmt.Sprintf("Invalid request: `n` must be a whole number from 1 to %d.", maxChoices)}
			}
			p.gens, p.choices = n, n
		}
		if marshal {
			var err error
			if p.payload, p.ctype, err = form.build(upstream); err != nil {
				return p, &prepError{status: http.StatusBadRequest, code: "invalid_form", msg: "Could not rebuild the multipart form."}
			}
		}
		return p, nil
	}
	body := make(map[string]json.RawMessage, len(rb.body)+2) // edited below: rb is shared
	for k, v := range rb.body {
		body[k] = v
	}
	note := func(c string) {
		if c != "" {
			p.applied = strings.TrimPrefix(p.applied+", "+c, ", ")
		}
	}
	note(rb.applied)
	// Defaults and overrides may set llama.cpp's spellings too: counted (and
	// removed) like a client's, before the ceiling and the counts below.
	if c, perr := normalizeNative(body, endpoint); perr != nil {
		return p, perr
	} else {
		note(c)
	}
	// Engine-only fields this backend isn't to be sent (engine_fields): the
	// client's, a default's or an override's alike. body is this attempt's
	// copy, so another backend still gets what it allows.
	note(stripEngineFields(body, b.engineOK))
	if paramEndpoints[endpoint] && route.Ceiling > 0 {
		c, err := applyCeiling(body, endpoint, route.Ceiling, b.capField)
		if err != nil {
			return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: "Invalid request: " + err.Error() + "."}
		}
		note(c)
	}
	if paramEndpoints[endpoint] {
		// A negative cap (or 0 outside legacy completions) means nothing to
		// OpenAI (it refuses it) and something different to each engine (-1
		// is "no limit" to llama.cpp): with a ceiling it was replaced above,
		// deliberately; otherwise it's refused rather than passed on or lost.
		// 0 on /completions is passed on as is (see zeroCapOK).
		for _, k := range capKeys {
			if raw, ok := body[k]; ok && !rawjson.IsNull(raw) {
				if v, err := capValue(k, raw); err == nil && (v < 0 || (v == 0 && !zeroCapOK(endpoint))) {
					least := 1
					if zeroCapOK(endpoint) {
						least = 0
					}
					return p, &prepError{status: http.StatusBadRequest, code: "invalid_value", msg: fmt.Sprintf("Invalid request: `%s` must be at least %d.", k, least)}
				}
			}
		}
	}
	if endpoint == "/chat/completions" {
		note(normalizeCap(body, b.capField))
	}
	if endpoint == "/responses" && domains > 1 && hasResponseState(body) {
		return p, &prepError{stateful: true} // a model default or override added the state reference
	}
	if endpoint == "/responses" && isBackground(body) {
		// Checked again on what is actually sent, whatever set it.
		return p, &prepError{status: http.StatusBadRequest, code: "unsupported_parameter", msg: "Background responses aren't supported through the router."}
	}
	p.replay = replaySafe(endpoint, body, b.openAI) // after defaults/overrides: what is sent is what counts
	if stream && (endpoint == "/chat/completions" || endpoint == "/completions") {
		if route.StreamUsage {
			p.injected = ensureStreamUsage(body)
		}
		p.usage = p.injected || includesUsage(body)
	}
	// Last, on the body as it is sent: nothing below changes it.
	f, perr := readFacts(body, endpoint)
	if perr != nil {
		return p, perr
	}
	p.reqFacts = f
	if marshal {
		// Encoded by the caller (encodePayload), once the payload's memory
		// is reserved (rawjson.EncodedSize).
		body["model"] = rawjson.Plain(upstream)
		p.body = body
	}
	return p, nil
}

// encodePayload builds a prepared JSON request's payload from its body.
func (p *prepared) encodePayload() *prepError {
	if p.body == nil || p.payload != nil {
		return nil
	}
	var ok bool
	if p.payload, ok = rawjson.Encode(p.body); !ok {
		return &prepError{status: http.StatusBadRequest, code: "invalid_json", msg: "Request body is not valid JSON."}
	}
	return nil
}

// jsonFormat reports a request for JSON output: Chat's response_format, or
// the Responses API's text.format, of type json_object or json_schema. Text
// dropped from such an answer leaves the client invalid JSON.
func jsonFormat(endpoint string, body map[string]json.RawMessage) bool {
	var f []byte
	switch endpoint {
	case "/chat/completions", "/completions":
		f = body["response_format"]
	case "/responses":
		f = rawjson.Obj(body["text"], "format")
	}
	t, _ := rawjson.String(f, "type") // exact, as the backend reads it
	return t == "json_object" || t == "json_schema"
}
