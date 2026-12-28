package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"

	"llmodelrouter/internal/rawjson"
)

// Per-model request parameters.
//
//   - defaults fill in fields the client didn't send. When both sides are JSON
//     objects (e.g. chat_template_kwargs) they are merged and the client's
//     values win.
//   - overrides always apply. Objects are merged with the override winning; a
//     null override removes the field from the request.
//
// They apply only to generation endpoints, so a chat-only field never breaks
// an embeddings call on the same model name.

// reservedParams can't be set by defaults or overrides: the router manages
// them, or (background) it can't support them: a background response keeps
// running upstream outside the router's limits, tracking and cancellation.
var reservedParams = map[string]bool{"model": true, "stream": true, "stream_options": true, "background": true}

var paramEndpoints = map[string]bool{"/chat/completions": true, "/completions": true, "/responses": true}

func validateParams(model, kind string, p map[string]json.RawMessage) error {
	for k, v := range p {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("model %q %s: empty parameter name", model, kind)
		}
		if f := rawjson.Fold(k); f != k {
			// A backend decoding with Go's encoding/json reads "N" as n and
			// "Background" as background, while the router counts and
			// checks the exact names: refused, as in requests
			// (principal audit, H2).
			return fmt.Errorf("model %q %s: %q differs from %q only in case, which backends may read as the same field; write it as %q", model, kind, k, f, f)
		}
		if reservedParams[k] {
			return fmt.Errorf("model %q %s: %q is managed by the router and can't be set here", model, kind, k)
		}
		if !json.Valid(v) {
			return fmt.Errorf("model %q %s: %q is not valid JSON", model, kind, k)
		}
		if d := rawjson.ObjectDepth(v); d > maxMergeDepth {
			return fmt.Errorf("model %q %s: %q nests objects %d levels deep (merged into the request's), more than the %d allowed", model, kind, k, d, maxMergeDepth)
		}
		if d := rawjson.Depth(v); d > maxHostedDepth {
			return fmt.Errorf("model %q %s: %q is nested %d levels deep, more than the %d allowed (every request would be too deep to check)", model, kind, k, d, maxHostedDepth)
		}
		if err := checkManaged(k, v); err != nil {
			return fmt.Errorf("model %q %s: %v", model, kind, err)
		}
	}
	// Chat's two cap spellings are one field (applyParams): one source giving
	// both with different values says two things, and only one could win.
	a, okA := p["max_tokens"]
	b, okB := p["max_completion_tokens"]
	if okA && okB && !rawjson.IsNull(a) && !rawjson.IsNull(b) {
		x, _ := capValue("max_tokens", a)
		y, _ := capValue("max_completion_tokens", b)
		if x != y {
			return fmt.Errorf("model %q %s: max_tokens (%d) and max_completion_tokens (%d) are the same cap on chat; set one", model, kind, x, y)
		}
	}
	// llama.cpp's n_predict and n_cmpl are translated per request: one that
	// can't be (not a whole number, or disagreeing with max_tokens or n set
	// beside it) is refused here rather than on every request.
	for endpoint := range paramEndpoints {
		c := maps.Clone(p)
		if _, perr := normalizeNative(c, endpoint, true); perr != nil && perr.code != "unsupported_parameter" {
			return fmt.Errorf("model %q %s: %s", model, kind, strings.TrimPrefix(perr.msg, "Invalid request: "))
		}
	}
	return nil
}

// checkParamPolicy refuses a model whose defaults and overrides make every
// request that sets none of those fields fail: it builds that minimal request
// for each endpoint with the request path's own steps (bodyOf's merge, with
// canonicalParams and null removal; normalizeNative; each backend's
// applyCeiling; readFacts) and refuses what they refuse, such as best_of below
// n or min_tokens above the cap the request is sent with. One implementation
// of those rules, so the load check can't drift from what requests get
// (an earlier build re-derived them, and refused a cap a null
// override removes).
func checkParamPolicy(m ModelConfig) error {
	if checkParamPolicyOff || (len(m.Defaults) == 0 && len(m.Overrides) == 0) {
		return nil
	}
	for _, ep := range []string{"/chat/completions", "/completions", "/responses"} {
		if err := checkPolicyFor(m, ep); err != nil {
			return err
		}
	}
	return nil
}

// checkParamPolicyOff skips checkParamPolicy (a var: a test compares its
// verdicts with what the request path alone does).
var checkParamPolicyOff bool

func checkPolicyFor(m ModelConfig, ep string) error {
	body := map[string]json.RawMessage{}
	applyParams(body, ep, canonicalParams(m.Defaults, ep, false), canonicalParams(m.Overrides, ep, true))
	refuse := func(perr *prepError) error {
		why := strings.TrimSuffix(strings.TrimPrefix(perr.msg, "Invalid request: "), ".")
		if src := capSource(m, ep, body); src != "" && strings.Contains(why, "cap") {
			why += " (" + src + ")"
		}
		return fmt.Errorf("model %q: every request to %s that sets none of these fields would be refused: %s", m.Name, ep, why)
	}
	if _, perr := normalizeNative(body, ep); perr != nil {
		return refuse(perr)
	}
	for _, bc := range m.Backends {
		if len(bc.Endpoints) > 0 && !slices.ContainsFunc(bc.Endpoints, func(e string) bool { return strings.TrimPrefix(e, "/v1") == ep }) {
			continue // this backend doesn't serve ep
		}
		sent := maps.Clone(body)
		if m.MaxOutputTokens > 0 {
			if _, err := applyCeiling(sent, ep, int64(m.MaxOutputTokens), capFieldFor(m, bc)); err != nil {
				return refuse(&prepError{msg: err.Error()})
			}
		}
		if _, perr := readFacts(sent, ep); perr != nil {
			return refuse(perr)
		}
	}
	return nil
}

// capSource says where the cap of the minimal request body came from, for
// the message: the default or override (in the spelling written) that set
// it, or the ceiling.
func capSource(m ModelConfig, ep string, body map[string]json.RawMessage) string {
	for _, k := range endpointCapKeys[ep] {
		v, ok := body[k]
		if !ok || rawjson.IsNull(v) {
			continue
		}
		if c, err := capValue(k, v); err == nil && m.MaxOutputTokens > 0 && c > int64(m.MaxOutputTokens) {
			break // lowered to the ceiling
		}
		for _, src := range []struct {
			p    map[string]json.RawMessage
			kind string
		}{{m.Overrides, "override"}, {m.Defaults, "default"}} {
			if w, ok := src.p[k]; ok && !rawjson.IsNull(w) {
				return fmt.Sprintf("the %s %s", k, src.kind)
			}
			if w, ok := src.p["n_predict"]; ok && !rawjson.IsNull(w) {
				return "the n_predict " + src.kind
			}
		}
	}
	if m.MaxOutputTokens > 0 {
		return fmt.Sprintf("max_output_tokens %d, the ceiling", m.MaxOutputTokens)
	}
	return ""
}

// checkManaged type-checks the parameters the router itself reads (output
// caps, n, min_tokens, store, background): a default or override of the wrong type
// would otherwise load fine and break every request of the model. null is
// always allowed (an override's way to remove the field); other fields are
// the backend's business.
// managedBools are the boolean request fields checked on what clients send,
// per endpoint (checkManaged).
var managedBools = map[string][]string{"/responses": {"store", "background"}, "/chat/completions": {"store"}}

func checkManaged(k string, v json.RawMessage) error {
	if rawjson.IsNull(v) {
		return nil
	}
	switch k {
	case "max_tokens", "max_completion_tokens", "max_output_tokens":
		n, err := capValue(k, v)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("`%s` must be at least 1", k)
		}
	case "n", "best_of":
		var n float64
		if json.Unmarshal(v, &n) != nil || n != math.Trunc(n) || n < 1 || n > maxChoices {
			return fmt.Errorf("`%s` must be a whole number from 1 to %d", k, maxChoices)
		}
	case "min_tokens":
		// As readFacts reads it on every request (before,
		// one of another type loaded, and every request got a 400).
		var n float64
		if json.Unmarshal(v, &n) != nil || n != math.Trunc(n) || n < 0 || n > 1e15 {
			return fmt.Errorf("`min_tokens` must be a whole number, 0 or more")
		}
	case "store", "background":
		var b bool
		if json.Unmarshal(v, &b) != nil {
			return fmt.Errorf("`%s` must be true or false", k)
		}
	}
	return nil
}

// maxMergeDepth bounds how deep a default or override nests objects in
// objects (rawjson.ObjectDepth). A merge into the request recurses only where both
// sides hold an object, so this bounds how many times it reads what lies
// under (each level scans its subtree): real ones (chat_template_kwargs,
// extra_body) are a level or two, a response_format schema a dozen. Arrays
// (tools) are replaced whole, never merged, so they don't count; any value's
// overall nesting is bounded separately by maxHostedDepth, how deep the
// hosted-reference scan reads a request (a default deeper than that would
// make every request too deep to check).
const maxMergeDepth = 16

func isJSONObject(v json.RawMessage) bool {
	v = bytes.TrimSpace(v)
	return len(v) > 0 && v[0] == '{'
}

// maxMergeValues bounds a request object the router merges defaults or
// overrides into: merging decodes it, and a request field of 30,000 members
// mustn't cost a hundred times its size. Real parameter objects
// (chat_template_kwargs, extra_body) hold a handful.
const maxMergeValues = 4096

func tooBigToMerge(v json.RawMessage) bool {
	return rawjson.CountValues(v, maxMergeValues) > maxMergeValues
}

// mergeObjects merges two JSON objects recursively. On a conflict between
// non-object values, top wins. Its output is what rawjson.Encode of the merged
// map would be (keys sorted, values compacted, nothing HTML-escaped: never
// larger than base and top together).
//
// One pass: both objects are read in place (rawjson.EachField) and the result is
// written once into one buffer, recursing only where both sides hold an
// object. Decoding and re-encoding each level instead cost the depth times
// the size of what lay under it: a deep matching shape with a large value
// at the bottom turned a small request into hundreds of MB of work.
func mergeObjects(base, top json.RawMessage) json.RawMessage {
	var buf bytes.Buffer
	buf.Grow(len(base) + len(top))
	if !writeMerged(&buf, base, top) {
		return top
	}
	return buf.Bytes()
}

// objectFields reads an object's fields in place (null: none), the last of
// a repeated key winning (as json.Unmarshal into a map). false: not an object.
func objectFields(obj []byte) (map[string][]byte, bool) {
	m := map[string][]byte{}
	if rawjson.IsNull(obj) {
		return m, true
	}
	if !isJSONObject(obj) {
		return nil, false
	}
	rawjson.EachField(obj, func(k, v []byte) bool {
		m[string(k)] = v
		return true
	})
	return m, true
}

func writeMerged(buf *bytes.Buffer, base, top []byte) bool {
	a, okA := objectFields(base)
	b, okB := objectFields(top)
	if !okA || !okB {
		return false
	}
	both := map[string]bool{}
	for k, bv := range b {
		if av, ok := a[k]; ok && isJSONObject(av) && isJSONObject(bv) {
			both[k] = true
			continue
		}
		a[k] = bv
	}
	buf.WriteByte('{')
	for i, k := range slices.Sorted(maps.Keys(a)) {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(rawjson.Plain(k))
		buf.WriteByte(':')
		if both[k] {
			if !writeMerged(buf, a[k], b[k]) {
				return false
			}
			continue
		}
		if json.Compact(buf, a[k]) != nil {
			return false
		}
	}
	buf.WriteByte('}')
	return true
}

// mergeAdds reports whether merging def under top (mergeObjects(def, top):
// top's values win) adds anything to top: a key of def that top lacks, at
// any level both hold an object. If not, the merge is top in canonical form,
// and needn't be made. Keys are read as mergeObjects reads them (decoded,
// the last of a repeated key winning).
func mergeAdds(def, top []byte) bool {
	d, okD := objectFields(def)
	t, okT := objectFields(top)
	if !okD || !okT {
		return true // not objects after all: left to mergeObjects
	}
	for k, dv := range d {
		tv, ok := t[k]
		if !ok || (isJSONObject(tv) && isJSONObject(dv) && mergeAdds(dv, tv)) {
			return true
		}
	}
	return false
}

// notForEndpoint reports a default or override field the endpoint doesn't
// read: an output-cap spelling of another API (max_completion_tokens on
// legacy /completions, max_tokens on /responses, max_output_tokens on the
// others), or n on /responses (one response per request). One model's
// defaults and overrides serve all three APIs; a field meant for one isn't
// sent to another (the model's max_output_tokens ceiling caps them all, each
// in its own field).
func notForEndpoint(endpoint, k string) bool {
	if valid, ok := endpointCapKeys[endpoint]; ok && slices.Contains(capKeys, k) {
		return !slices.Contains(valid, k)
	}
	return endpoint == "/responses" && (k == "n" || k == "n_cmpl")
}

// capSiblings are the endpoint's other spellings of the output cap when k is
// one of them (max_completion_tokens for max_tokens on chat), else none.
func capSiblings(endpoint, k string) []string {
	valid := endpointCapKeys[endpoint]
	if !slices.Contains(valid, k) {
		return nil
	}
	var out []string
	for _, s := range valid {
		if s != k {
			out = append(out, s)
		}
	}
	return out
}

// capSet is the first of keys body sets to something other than null ("" if
// none).
func capSet(body map[string]json.RawMessage, keys []string) string {
	for _, k := range keys {
		if v, ok := body[k]; ok && !rawjson.IsNull(v) {
			return k
		}
	}
	return ""
}

// applyParams edits the request in place and returns a short description of
// what changed (for the request log), e.g. "default max_tokens, override temperature".
func applyParams(req map[string]json.RawMessage, endpoint string, defaults, overrides map[string]json.RawMessage) string {
	var applied []string
	for _, k := range sortedKeys(defaults) {
		v := defaults[k]
		cur, ok := req[k]
		switch {
		case notForEndpoint(endpoint, k):
			applied = append(applied, "skipped default "+k+" (not a "+endpoint+" field)")
		case capSet(req, capSiblings(endpoint, k)) != "":
			// The client's cap in the other spelling: it's the same field,
			// so the default yields to it as to its own spelling.
		case !ok || rawjson.IsNull(cur):
			req[k] = v
			applied = append(applied, "default "+k)
		case isJSONObject(cur) && isJSONObject(v) && tooBigToMerge(cur):
			applied = append(applied, "default "+k+" not merged (the request's object is too large)")
		case isJSONObject(cur) && isJSONObject(v):
			// Merged only if the default adds something (client values
			// win): otherwise the request's object is sent as it came, and
			// nothing is copied.
			if mergeAdds(v, cur) {
				req[k] = mergeObjects(v, cur)
				applied = append(applied, "default "+k)
			}
		}
	}
	for _, k := range sortedKeys(overrides) {
		v := overrides[k]
		if notForEndpoint(endpoint, k) && !rawjson.IsNull(v) {
			applied = append(applied, "skipped override "+k+" (not a "+endpoint+" field)")
			continue
		}
		// An output cap is one field in any of the endpoint's spellings: an
		// override (or its null) replaces the client's cap however it was
		// spelt, not only in its own spelling (before, the
		// client's other spelling stayed beside it, and the smaller won).
		for _, s := range capSiblings(endpoint, k) {
			if _, has := req[s]; has {
				delete(req, s)
				applied = append(applied, "removed "+s)
			}
		}
		cur, ok := req[k]
		switch {
		case rawjson.IsNull(v):
			if ok {
				delete(req, k)
				applied = append(applied, "removed "+k)
			}
		case ok && isJSONObject(cur) && isJSONObject(v) && tooBigToMerge(cur):
			req[k] = v // the override wins whole: the request's object is too large to merge
			applied = append(applied, "override "+k+" (replaced, not merged)")
		case ok && isJSONObject(cur) && isJSONObject(v):
			req[k] = mergeObjects(cur, v) // override values win
			applied = append(applied, "override "+k)
		default:
			req[k] = v
			applied = append(applied, "override "+k)
		}
	}
	return strings.Join(applied, ", ")
}

func sortedKeys(m map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
