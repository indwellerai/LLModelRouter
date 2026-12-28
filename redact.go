package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"unicode"

	"llmodelrouter/internal/sse"

	"llmodelrouter/internal/rawjson"
)

// Secrets live in more places than api_key fields: webhook URLs carry tokens
// in their path or query, Telegram puts the bot token in the path, and Go's
// HTTP errors quote the full URL. Everything that reaches logs, usage records
// or the browser goes through these helpers.

var botToken = regexp.MustCompile(`/bot[^/]+`)

// safeURL returns u without userinfo, query or fragment, and with
// secret-looking path parts (Telegram's /bot<token>) masked. Webhook paths
// (Slack/Discord) are tokens too, so for those only the host is kept.
func safeURL(u string) string {
	p, err := url.Parse(u)
	if err != nil || p.Host == "" {
		return redactText(u)
	}
	p.User, p.RawQuery, p.Fragment, p.RawFragment = nil, "", "", ""
	host := strings.ToLower(p.Hostname())
	switch {
	case strings.Contains(host, "hooks.slack.com"), strings.Contains(host, "discord.com"), strings.Contains(host, "discordapp.com"):
		p.Path, p.RawPath = "/…", ""
	default:
		p.Path = botToken.ReplaceAllString(p.Path, "/bot…")
		p.RawPath = ""
	}
	return p.String()
}

// urlInText finds URLs inside free text (error messages).
var urlInText = regexp.MustCompile(`https?://[^\s"']+`)

func redactText(s string) string {
	return urlInText.ReplaceAllStringFunc(s, func(u string) string {
		if p, err := url.Parse(u); err == nil && p.Host != "" {
			return safeURL(u)
		}
		return "…"
	})
}

// safeErr renders err for logs and API answers: URLs are reduced with
// safeURL and the given secrets are masked wherever they appear.
func safeErr(err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	var ue *url.Error
	if errors.As(err, &ue) {
		msg = ue.Op + " " + safeURL(ue.URL) + ": " + ue.Err.Error()
	}
	msg = redactText(msg)
	return maskText(msg, secrets...)
}

// maskText masks every written form of each secret (see maskBytes) in a
// message about to be published: a transport error can quote bytes the
// backend sent (a malformed status line or trailer), so an error is never
// shown, logged or stored raw.
func maskText(msg string, secrets ...string) string {
	for _, s := range secrets {
		if len(s) >= 4 && mayHold([]byte(msg), s) {
			msg = string(maskBytes([]byte(msg), s))
		}
	}
	return msg
}

// maskSecret removes a backend's credential from an answer before the client
// sees it: a provider can echo the key it was sent (in an auth error, say),
// and a client key must not reveal the backend key behind it. JSON escapes of
// the key are matched too: the common forms by bytes, and any other (\u0041
// for A) by decoding JSON that escapes ASCII.
//
// A JSON answer is masked inside its strings only (maskJSONStrings): a key
// that happens to read like a number or a field name ("1234" in
// "prompt_tokens":1234) must not break the JSON around it. Other answers, and
// JSON whose structure holds the key, are masked by bytes.
func maskSecret(data []byte, secret string) []byte {
	if len(secret) < 4 || !mayHold(data, secret) {
		return data
	}
	if rawjson.LooksJSON(data) {
		if m, ok := maskJSONStrings(data, secret); ok {
			return m
		}
	}
	return maskBytes(data, secret)
}

// maskBreaksJSON reports whether masking secret in data would corrupt JSON
// the client parses from a string: a tool call's arguments, JSON-mode
// content. Such a string, once decoded, is itself valid JSON; with the key
// replaced it may not be (a short local key like "true" or "null" is JSON
// syntax). The answer is then refused (upstream_credential_in_output)
// rather than relayed broken. Text that isn't JSON is masked as usual.
func maskBreaksJSON(data []byte, secret string) bool {
	if len(secret) < 4 || !mayHold(data, secret) {
		return false
	}
	var scratch []byte
	for i := 0; i < len(data); i++ {
		if data[i] != '"' {
			continue
		}
		end, _ := rawjson.StringEnd(data, i)
		if end < 0 {
			return false
		}
		body := data[i+1 : end]
		i = end
		var ok bool
		if scratch, ok = rawjson.AppendUnquoted(scratch[:0], body); !ok || !bytes.Contains(scratch, []byte(secret)) {
			continue
		}
		if json.Valid(scratch) && !json.Valid(bytes.ReplaceAll(scratch, []byte(secret), []byte("…"))) {
			return true
		}
	}
	return false
}

// maskBreaksStream reports whether masking secret in one stream event would
// change structured text the client reassembles from fragments: tool or
// function-call arguments, a custom tool's input, shell/command output, or
// (jsonOut) a JSON-mode answer's text. A fragment can't be checked as JSON on
// its own (a key standing for a number, or in the middle of a literal, leaves
// the joined text unparseable), so any key in such text ends the answer
// instead (upstream_credential_in_output). Other text is masked as usual.
func maskBreaksStream(data []byte, secret string, jsonOut bool) bool {
	if len(secret) < 4 || !mayHold(data, secret) {
		return false
	}
	for _, f := range eventTexts(data) {
		if !strings.Contains(f.text, secret) {
			continue
		}
		if structured(f.stream) || (jsonOut && !strings.Contains(f.stream, "reasoning")) {
			return true
		}
	}
	return false
}

// maskBytes masks every written form of secret anywhere in data.
func maskBytes(data []byte, secret string) []byte {
	data = maskForms(data, secret)
	if asciiEscape.Match(data) {
		if m, ok := maskJSON(data, secret); ok {
			data = m
		}
	}
	return data
}

// mayHold reports whether data could hold secret: one of its written forms,
// or a \u escape that could hide it. Most answers don't, and are left as is.
func mayHold(data []byte, secret string) bool {
	for _, f := range secretForms(secret) {
		if bytes.Contains(data, []byte(f)) {
			return true
		}
	}
	return asciiEscape.Match(data)
}

// maskEvent is maskSecret for one SSE event, whose data is the JSON.
func maskEvent(ev []byte, secret string) []byte {
	if len(secret) < 4 || !mayHold(ev, secret) {
		return ev
	}
	data, found := sse.Data(ev)
	if !found || !rawjson.LooksJSON(data) {
		return maskBytes(ev, secret)
	}
	m, ok := maskJSONStrings(data, secret)
	if !ok {
		m = maskBytes(data, secret)
	}
	// Rebuild the event: its other fields (masked by bytes: they aren't
	// JSON), then the masked data on one line.
	var out []byte
	for line := range bytes.Lines(ev) {
		if t := bytes.TrimRight(line, "\r\n"); len(t) > 0 && !bytes.HasPrefix(t, []byte("data:")) {
			out = append(out, maskForms(line, secret)...)
		}
	}
	// Data that spanned several data: lines (valid SSE: JSON with line
	// breaks) comes back as one: compacted when it's JSON, otherwise each of
	// its lines gets its own data: prefix.
	var c bytes.Buffer
	if json.Compact(&c, m) == nil {
		m = c.Bytes()
	}
	for line := range bytes.Lines(m) {
		out = append(out, "data: "...)
		out = append(out, bytes.TrimRight(line, "\r\n")...)
		out = append(out, '\n')
	}
	return append(out, '\n')
}

// maskJSONStrings masks secret inside the JSON strings of data: each string
// holding it in any form (as written, or once decoded) is decoded, masked and
// encoded again, so the JSON stays valid; numbers, literals and structure are
// never touched. It reports false when an object key holds the secret (it
// can't be masked without changing what the object means: the caller masks
// by bytes instead) or a string can't be decoded.
func maskJSONStrings(data []byte, secret string) ([]byte, bool) {
	return maskJSONStringsAt(data, secret, 0)
}

// maskNestDepth is how many levels of JSON inside JSON strings are looked
// into (tool-call arguments are JSON text in a string; their own strings can
// hide the key behind \u escapes that only show once both levels decode).
const maskNestDepth = 2

func maskJSONStringsAt(data []byte, secret string, depth int) ([]byte, bool) {
	forms := secretForms(secret)
	var out, scratch []byte
	last := 0
	for i := 0; i < len(data); i++ {
		if data[i] != '"' {
			continue
		}
		end, unicode := rawjson.StringEnd(data, i)
		if end < 0 {
			break // an unterminated string: nothing more to look at
		}
		start := i
		i = end
		body := data[start+1 : end]
		hit := false
		for _, f := range forms {
			if bytes.Contains(body, []byte(f)) {
				hit = true
				break
			}
		}
		// JSON text inside this string with escapes of its own ("\\u0073"
		// as written here) may hide the key one level down.
		nested := depth < maskNestDepth && len(body) >= len(secret) && bytes.Contains(body, []byte(`\\u`))
		if !hit && !nested && (!unicode || len(body) < len(secret)) {
			continue
		}
		var ok bool
		if scratch, ok = rawjson.AppendUnquoted(scratch[:0], body); !ok {
			return nil, false
		}
		var masked string
		switch {
		case bytes.Contains(scratch, []byte(secret)):
			masked = strings.ReplaceAll(string(scratch), secret, "…")
		case nested && rawjson.LooksJSON(scratch):
			inner, ok := maskJSONStringsAt(scratch, secret, depth+1)
			if !ok {
				inner = maskBytes(bytes.Clone(scratch), secret)
			}
			if bytes.Equal(inner, scratch) {
				if hit {
					return nil, false
				}
				continue
			}
			masked = string(inner)
		default:
			if hit {
				return nil, false // a written form that isn't the key once decoded: don't guess
			}
			continue
		}
		if k := rawjson.SkipSpace(data, end+1); k < len(data) && data[k] == ':' {
			return nil, false // an object key
		}
		var enc bytes.Buffer
		e := json.NewEncoder(&enc)
		e.SetEscapeHTML(false)
		if e.Encode(masked) != nil {
			return nil, false
		}
		out = append(out, data[last:start]...)
		out = append(out, bytes.TrimRight(enc.Bytes(), "\n")...)
		last = end + 1
	}
	if out == nil {
		return data, true
	}
	return append(out, data[last:]...), true
}

// asciiEscape finds a JSON \u escape of an ASCII character: the only way a
// key (ASCII) can hide from the byte match. Escaped non-Latin text doesn't
// match, so ordinary answers aren't decoded.
var asciiEscape = regexp.MustCompile(`\\u00[0-7][0-9a-fA-F]`)

// holdsSecret reports whether s contains secret in any of its written forms
// (keys under 4 characters aren't looked for, as everywhere).
func holdsSecret(s, secret string) bool {
	if len(secret) < 4 {
		return false
	}
	for _, f := range secretForms(secret) {
		if strings.Contains(s, f) {
			return true
		}
	}
	return false
}

// secretForms is how a key can appear written out: as is, with JSON's
// escaped slash, and JSON-escaped.
func secretForms(secret string) []string {
	forms := []string{secret, strings.ReplaceAll(secret, "/", `\/`)}
	if esc, err := json.Marshal(secret); err == nil {
		forms = append(forms, string(esc[1:len(esc)-1]))
	}
	return forms
}

func maskForms(data []byte, secret string) []byte {
	if len(secret) < 4 {
		return data
	}
	for _, f := range secretForms(secret) {
		if bytes.Contains(data, []byte(f)) {
			data = bytes.ReplaceAll(data, []byte(f), []byte("…"))
		}
	}
	return data
}

// maskJSON masks secret in every JSON string of data (keys included) that
// hides it behind \u escapes, which the byte match (maskForms) can't see. It
// walks the raw text and decodes only the strings that have such escapes,
// one at a time, re-encoding just those that held the key: linear, no tree,
// so a huge answer (embeddings, many choices) costs its size, not many times
// it. The rest of the text is left exactly as it was. It reports false when
// nothing was masked.
func maskJSON(data []byte, secret string) ([]byte, bool) {
	var out, scratch []byte
	last := 0
	for i := 0; i < len(data); i++ {
		if data[i] != '"' {
			continue
		}
		end, unicode := rawjson.StringEnd(data, i)
		if end < 0 {
			break // an unterminated string: nothing more to look at
		}
		start := i
		i = end
		if !unicode {
			continue
		}
		// Decoding only shortens a string, so one shorter than the key can't
		// hold it; the rest are decoded into one reused buffer.
		if end-start-1 < len(secret) {
			continue
		}
		var ok bool
		if scratch, ok = rawjson.AppendUnquoted(scratch[:0], data[start+1:end]); !ok || !bytes.Contains(scratch, []byte(secret)) {
			continue
		}
		enc, err := json.Marshal(strings.ReplaceAll(string(scratch), secret, "…"))
		if err != nil {
			continue
		}
		out = append(out, data[last:start]...)
		out = append(out, enc...)
		last = end + 1
	}
	if out == nil {
		return nil, false
	}
	return append(out, data[last:]...), true
}

// Backend error messages go into usage records and logs for every key, so
// they're reduced to something safe to keep there: providers echo parts of
// the prompt or tool arguments in quotes, and can quote credentials. Short
// quoted values ("required", 'auto') stay, since they make the message
// useful (and the Advisor reads it); long quoted passages and anything shaped
// like a credential are removed. The full answer is only kept in the opt-in
// request log.
var (
	// Personal data a provider may quote back from the prompt, unquoted:
	// e-mail addresses, US SSNs, card-length digit runs and phone numbers
	// written with separators. Plain numbers ("163840 tokens") stay.
	piiShaped  = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}|\b\d{3}-\d{2}-\d{4}\b|\b(?:\d[ \-]?){12,18}\d\b|(?:\+\d{1,3}[ .\-]?)?\(?\b\d{3}\)?[ .\-]\d{3}[ .\-]\d{4}\b`)
	longQuoted = regexp.MustCompile("\"[^\"]{24,}\"|'[^']{24,}'|`[^`]{24,}`")
	credShaped = regexp.MustCompile(`(?i)\b(?:sk|pk|rk|xox[abp])-[A-Za-z0-9_\-]{8,}|\bbearer\s+\S+|\b(api[_-]?key|token|secret|password|authorization)(\s*[:=]\s*)\S+|\b[A-Za-z0-9+/_\-]{40,}={0,2}`)
)

// safeSummary makes a backend's error message safe for ordinary telemetry
// (see above); secrets are additionally masked wherever they appear.
func safeSummary(msg string, secrets ...string) string {
	for _, s := range secrets {
		if len(s) >= 4 {
			msg = strings.ReplaceAll(msg, s, "…")
		}
	}
	msg = redactText(msg)
	msg = piiShaped.ReplaceAllString(msg, "…")
	msg = longQuoted.ReplaceAllString(msg, `"…"`)
	msg = credShaped.ReplaceAllStringFunc(msg, func(m string) string {
		if sub := credShaped.FindStringSubmatch(m); sub[1] != "" {
			return sub[1] + sub[2] + "…"
		}
		return "…"
	})
	return msg
}

// errDetail applies error_detail to a backend's error text before it's kept:
// "summary" keeps the reduced message (safeSummary); "class" keeps only what
// kind of error it was, so no provider free text (which can quote the
// prompt) is stored at all. The class names keep the words the Advisor
// recognises, so its advice still works. A request parameter the text names
// (reasoning_effort, say) is kept beside the class: a name from a fixed list
// (errParams), never the backend's own words, so the record says what was
// refused without quoting anything.
func errDetail(mode, msg string) string {
	if mode != "class" || msg == "" {
		return msg
	}
	l := strings.ToLower(msg)
	switch {
	case strings.Contains(l, "tool-call-parser") || strings.Contains(l, "auto-tool-choice") || strings.Contains(l, "auto tool choice"):
		return "[class] auto tool choice not enabled"
	case strings.Contains(l, "context length") || strings.Contains(l, "context_length") || strings.Contains(l, "exceed_context") ||
		strings.Contains(l, "exceeds the available context") || strings.Contains(l, "too many tokens") || strings.Contains(l, "maximum context") ||
		strings.Contains(l, "context size"):
		return "[class] context size exceeded"
	case strings.Contains(l, "model") && (strings.Contains(l, "does not exist") || strings.Contains(l, "not found")):
		return "[class] model does not exist"
	case strings.Contains(l, "extra inputs are not permitted") || strings.Contains(l, "unrecognized") || strings.Contains(l, "unknown field") || strings.Contains(l, "not supported") ||
		strings.Contains(l, "unsupported") || strings.Contains(l, "does not support") || strings.Contains(l, "doesn't support"):
		if p := paramsNamed(l); p != "" {
			return "[class] parameter not supported: " + p
		}
		return "[class] parameter not supported"
	case strings.Contains(l, "api key") || strings.Contains(l, "api_key") || strings.Contains(l, "unauthorized") || strings.Contains(l, "authentication"):
		return "[class] authentication failed"
	case strings.Contains(l, "rate limit") || strings.Contains(l, "quota"):
		return "[class] rate limited"
	}
	if p := paramsNamed(l); p != "" {
		return "[class] backend error naming " + p + " (text withheld: error_detail class)"
	}
	return "[class] backend error (text withheld: error_detail class)"
}

// errParams are the request parameters a backend's error is searched for:
// the names clients send that engines differ on. Longer names come before
// the ones they contain.
var errParams = []string{
	"reasoning_effort", "thinking_budget", "enable_thinking", "chat_template_kwargs", "reasoning", "thinking", "verbosity",
	"max_completion_tokens", "max_output_tokens", "max_tokens", "temperature", "top_logprobs", "logprobs", "top_p", "top_k", "min_p",
	"parallel_tool_calls", "tool_choice", "tools", "response_format", "json_schema", "stream_options",
	"frequency_penalty", "presence_penalty", "repetition_penalty", "logit_bias", "seed", "service_tier", "modalities", "prediction",
	"previous_response_id", "truncation", "include", "dimensions", "encoding_format",
}

// paramsNamed lists (up to 3 of) the errParams that l, a lower-cased error
// text, names as whole words: "reasoning_effort", not the "tools" in "stools".
func paramsNamed(l string) string {
	word := func(c byte) bool { return c == '_' || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') }
	var found []string
	for _, p := range errParams {
		for from := 0; len(found) < 3; {
			i := strings.Index(l[from:], p)
			if i < 0 {
				break
			}
			i += from
			from = i + len(p)
			if (i > 0 && word(l[i-1])) || (from < len(l) && word(l[from])) {
				continue // part of a longer word (or of a longer parameter, listed earlier)
			}
			found = append(found, p)
			break
		}
	}
	return strings.Join(found, ", ")
}

// upstreamErrorText reduces an upstream error body to what's useful in usage
// records and logs: the provider's error message (JSON) or a short excerpt.
// Full bodies can echo prompts; those only belong in the opt-in body log.
func upstreamErrorText(body []byte) string {
	var e struct {
		Error   json.RawMessage `json:"error"`
		Message string          `json:"message"`
		Detail  string          `json:"detail"`
	}
	if json.Unmarshal(body, &e) == nil {
		var msg string
		var obj struct {
			Message string `json:"message"`
		}
		switch {
		case len(e.Error) > 0 && json.Unmarshal(e.Error, &obj) == nil && obj.Message != "":
			msg = obj.Message
		case len(e.Error) > 0 && json.Unmarshal(e.Error, &msg) == nil && msg != "":
		case e.Message != "":
			msg = e.Message
		case e.Detail != "":
			msg = e.Detail
		}
		if msg != "" {
			return truncate(safeSummary(msg), 200)
		}
	}
	return truncate(safeSummary(string(body)), 120)
}

// splitGuard catches a backend key split across stream events: each event is
// masked on its own (maskEvent), but a client joins the deltas. It follows the
// generated text per choice and field; if the key completes, the completing
// event and every event still held are dropped.
//
// What it holds back doesn't depend on what the text says: every event waits
// in order (queue) until window bytes of text (one byte short of the key)
// have followed it, the stream ends, or no more may be held, and then goes
// out exactly as the backend wrote it. A key that completes was therefore
// still held whole, and nothing the client sees, or when, tells it whether
// its text began like the key: an earlier guard held and cut only text that
// matched the key's start, which let a caller who could have text echoed
// learn the key a character at a time.
type splitGuard struct {
	secret   string
	tails    map[string]string   // text stream -> the end of its text (held events included) that could start the key
	sent     map[string]string   // the same, for the text the client has actually been sent
	streams  map[string]struct{} // every text stream seen (guardKey), whatever its text: bounded by maxGuardStreams
	touched  []string            // the streams (guardKey) the event check last read carries text for
	queue    []heldEvent         // events held back, in order
	queued   int64               // their bytes
	lossy    int                 // how many of them carry structured text (structuredIn): dropping one breaks a tool call
	read     int64               // bytes of text read so far (every stream)
	window   int                 // how much text must follow an event before it goes: len(secret)-1
	masked   int                 // keys removed
	cutIn    string              // the stream the last removed key was in
	hold     int                 // how much of the key's start check reports as showing (tests; nothing acts on it)
	overflow bool                // more text streams came than can be followed: the stream ends
	wide     bool                // overflow because an object delta had more fields than can be followed
	decFull  bool                // overflow because more structured streams came than can be decoded (maxDecoders)
	longID   bool                // overflow because an event's identity (type, item_id, segment_id) was too long
	gen      bool                // the event next last released carries generated output
	jsonOut  bool                // the answer is JSON-mode: its text streams are JSON, decoded like tool arguments
	// decs decode the strings of each structured stream (tool arguments,
	// JSON-mode text), as the client reads them once it parses the joined
	// text: a key written with escapes inside them ("\u0073k-...") is only
	// whole after that. Their text is followed as streams of their own.
	decs map[string]*rawjson.NestedDec
}

// heldEvent is an event the guard holds back.
type heldEvent struct {
	ev    []byte
	lossy bool              // it carries structured text
	end   int64             // the guard's read once this event was in
	text  bool              // it carries text
	gen   bool              // it carries generated output (the observer's content: relay's ttft_ms)
	tails map[string]string // its streams' tails after it ("" for none): what the client has once it is sent
}

// maxGuardStreams bounds the text streams one answer may carry (choices and
// their fields, tool calls, Responses parts, decoded tool arguments): each
// is counted whatever its text, so where the bound falls says nothing about
// the key.
const maxGuardStreams = 4096

// maxHeldEvents bounds the events held back at once; past it (or
// maxHeldBytes) the oldest goes, whatever it says.
const maxHeldEvents = 256

// splitHold is how much of a key's start check reports as showing (shorter
// starts, like "sk-", are common in ordinary text); shortHold for a short
// key. Only tests read it: holding goes by window.
const (
	splitHold = 8
	shortHold = 4
)

func newSplitGuard(secret string) *splitGuard {
	if len(secret) < 4 {
		return nil // not masked at all (see maskSecret)
	}
	hold := splitHold
	if len(secret) <= splitHold {
		hold = min(shortHold, len(secret)-1)
	}
	return &splitGuard{secret: secret, tails: map[string]string{}, sent: map[string]string{}, streams: map[string]struct{}{},
		hold: hold, window: len(secret) - 1, decs: map[string]*rawjson.NestedDec{}}
}

// check classifies the next event: hold it back, drop it (and everything
// held) because it completes the key, or send it (after what was held).
func (g *splitGuard) check(data []byte) (hold, drop bool) {
	g.touched = g.touched[:0]
	for _, f := range eventTexts(data) {
		k, frag := f.stream, f.text
		g.read += int64(len(frag))
		if k == wideStream {
			// Fields beyond what can be followed: any of them may carry
			// part of the key. Fail closed, as on too many streams.
			g.wide = true
			g.overflow = true
			g.discard()
			return false, true
		}
		if k == longIdentity {
			g.longID, g.overflow = true, true
			g.discard()
			return false, true
		}
		if g.follow(k, frag) {
			return false, true
		}
		if !g.decoded(k) {
			continue
		}
		hk := guardKey(k)
		d := g.decs[hk]
		if d == nil {
			if len(g.decs) >= maxDecoders {
				// More structured streams than can be decoded (beyond any
				// answer's tool calls): fail closed.
				g.overflow, g.decFull = true, true
				g.discard()
				return false, true
			}
			d = &rawjson.NestedDec{}
			g.decs[hk] = d
		}
		t1, t2 := d.Feed(frag)
		if g.follow(k+"\x00d1", t1) || g.follow(k+"\x00d2", t2) {
			return false, true
		}
	}
	for _, t := range g.tails {
		if len(t) >= g.hold {
			return true, false
		}
	}
	return false, false
}

// follow adds frag to stream k's text: true if that completes the key (the
// event is dropped: cutIn names the stream), or if the answer has one more
// text stream than can be followed (overflow: fail closed). Every stream
// counts, whatever its text: whether an answer overflows says nothing about
// the key.
func (g *splitGuard) follow(name, frag string) bool {
	if frag == "" {
		return false
	}
	k := guardKey(name)
	if _, ok := g.streams[k]; !ok {
		if len(g.streams) >= maxGuardStreams {
			// Not an answer, and following none of it would let a key
			// through. Fail closed: the stream is ended.
			g.overflow = true
			g.discard()
			return true
		}
		g.streams[k] = struct{}{}
	}
	if !slices.Contains(g.touched, k) {
		g.touched = append(g.touched, k)
	}
	s := g.tails[k] + frag
	if strings.Contains(s, g.secret) {
		g.masked++
		g.cutIn = name
		g.discard()
		return true
	}
	if t := keyPrefixSuffix(s, g.secret); t != "" {
		g.tails[k] = t
	} else {
		delete(g.tails, k) // only streams that end like the key's start are kept
	}
	return false
}

// guardKey is the fixed-size form a stream name is kept under in the guard's
// maps (16 bytes, whatever the provider's ids): what the guard holds for an
// answer grows with its streams, not with their names. Two names sharing a
// key would only have their tails followed together: the guard holds or cuts
// more, never less.
func guardKey(name string) string {
	h := sha256.Sum256([]byte(name))
	return string(h[:16])
}

// structured reports whether a stream carries tool or function-call
// arguments: dropping part of those leaves the client unparseable JSON.
// structuredIn reports whether any of the events (their SSE data) carries
// structured text: dropping such an event leaves the client a broken tool
// call, whatever stream the key was in.
func structuredIn(events ...[]byte) bool {
	for _, ev := range events {
		data, ok := sse.Data(ev)
		if !ok {
			data = ev
		}
		for _, f := range eventTexts(bytes.TrimSpace(data)) {
			if structured(f.stream) {
				return true
			}
		}
	}
	return false
}

func structured(stream string) bool {
	return strings.Contains(stream, ".tool") || strings.Contains(stream, ".function") || strings.Contains(stream, "function_call_arguments") ||
		strings.Contains(stream, "shell") || strings.Contains(stream, "command") ||
		// Responses tool families whose deltas the client joins and parses:
		// MCP call arguments (JSON), a custom tool's input, code for the
		// code interpreter.
		strings.Contains(stream, "mcp_call_arguments") || strings.Contains(stream, "custom_tool_call_input") ||
		strings.Contains(stream, "code_interpreter_call_code")
}

// decoded reports a stream whose text is JSON (or code) the client parses,
// so the guard also follows its decoded strings (rawjson.NestedDec): tool and
// function-call arguments, custom input, Responses tool deltas, and JSON-mode
// text. Ids and names are structured but plain: following them decoded only
// costs a decoder each.
func (g *splitGuard) decoded(k string) bool {
	if structured(k) {
		return !strings.HasSuffix(k, ".id") && !strings.HasSuffix(k, ".name")
	}
	return g.jsonOut && !strings.Contains(k, "reasoning")
}

// maxDecoders bounds the structured streams decoded at once: a little state
// each (rawjson.NestedDec), enough for every tool call an answer may carry
// (maxToolCalls) twice over.
const maxDecoders = 2 * maxToolCalls

// push holds back ev, the event check just read and didn't cut; lossy: it
// carries structured text.
func (g *splitGuard) push(ev []byte, lossy, gen bool) {
	h := heldEvent{ev: ev, lossy: lossy, gen: gen, end: g.read, text: len(g.touched) > 0}
	if lossy {
		g.lossy++
	}
	if h.text {
		h.tails = make(map[string]string, len(g.touched))
		for _, k := range g.touched {
			h.tails[k] = g.tails[k]
		}
	}
	g.queue = append(g.queue, h)
	g.queued += int64(len(ev))
}

// next releases the oldest held event, unchanged, if it may go: it carries
// no text, window bytes of text have followed it (a key that ends after it
// would already be whole), or all (the stream's end, no room to hold more).
// Nil if nothing may go. Only lengths decide, never what the text says.
func (g *splitGuard) next(all bool) []byte {
	if len(g.queue) == 0 {
		return nil
	}
	h := g.queue[0]
	if !all && h.text && g.read-h.end < int64(g.window) {
		return nil
	}
	g.queue[0] = heldEvent{}
	g.queue = g.queue[1:]
	g.gen = h.gen
	g.queued -= int64(len(h.ev))
	if h.lossy {
		g.lossy--
	}
	for k, t := range h.tails {
		if t == "" {
			delete(g.sent, k)
		} else {
			g.sent[k] = t
		}
	}
	return h.ev
}

// full reports a queue past what may be held (maxHeldEvents, maxHeldBytes).
func (g *splitGuard) full() bool {
	return len(g.queue) > maxHeldEvents || g.queued > maxHeldBytes
}

// held is the events held back, in order.
func (g *splitGuard) held() [][]byte {
	out := make([][]byte, len(g.queue))
	for i, h := range g.queue {
		out[i] = h.ev
	}
	return out
}

// discard drops the held events (a key completed): the client's text ends
// where it was last sent, and the key may still be completed from there.
func (g *splitGuard) discard() {
	g.queue, g.queued, g.lossy = nil, 0, 0
	g.tails = maps.Clone(g.sent)
}

// keyPrefixSuffix returns the longest end of s that is a start of key
// (shorter than key itself). It is returned as a piece of key, not of s: the
// guard keeps it, and a piece of s would keep the whole fragment (megabytes,
// for one byte) from being freed.
func keyPrefixSuffix(s, key string) string {
	for l := min(len(s), len(key)-1); l > 0; l-- {
		if strings.HasSuffix(s, key[:l]) {
			return key[:l]
		}
	}
	return ""
}

// eventTexts returns the generated text in one event's data, keyed by the
// stream it belongs to: per choice, each of its delta's text fields (content,
// reasoning, refusal, audio transcript: choiceDelta.texts, as the stream
// observer reads them), its text, each tool call's arguments or custom input (by tool index)
// and legacy function-call arguments; for the Responses API, per event type,
// item, output and content index. Each stream is followed on its own: text
// from one can't complete or hide a key in another.
func eventTexts(data []byte) []textFrag {
	// Every field is read exactly (rawjson.String, rawjson.Obj), as the client
	// reads the event it gets: a struct decode matches keys case-insensitively,
	// so {"content":"abcdSEC","Content":""} would hide "abcdSEC" from the
	// guard while the client still sees it.
	if !rawjson.IsObject(data) {
		return nil
	}
	var out []textFrag
	put := func(k, v string) {
		if v != "" {
			out = append(out, textFrag{k, v})
		}
	}
	str := func(obj []byte, key string) string {
		v, _ := rawjson.String(obj, key)
		return v
	}
	index := func(obj []byte) int {
		var i int
		if v, ok := rawjson.Field(obj, "index"); ok && json.Unmarshal(v, &i) == nil {
			return i
		}
		return 0
	}
	rawjson.EachElem(rawjson.Obj(data, "choices"), func(ch []byte) bool {
		p := "c" + strconv.Itoa(index(ch)) + "."
		d := rawjson.Obj(ch, "delta")
		for _, t := range deltaTexts(d) {
			put(p+t[0], t[1])
		}
		put(p+"text", str(ch, "text"))
		// In order: two fragments of one tool in one event are one
		// stream's text, the second after the first. A name can come in
		// fragments too (SDKs join them like arguments).
		rawjson.EachElem(rawjson.Obj(d, "tool_calls"), func(t []byte) bool {
			tp := p + "tool" + strconv.Itoa(index(t))
			fn, cu := rawjson.Obj(t, "function"), rawjson.Obj(t, "custom")
			// The id too: clients join its pieces like the other fields.
			put(tp+".id", str(t, "id"))
			put(tp+".name", str(fn, "name"))
			put(tp, str(fn, "arguments"))
			put(tp+".custom.name", str(cu, "name"))
			put(tp+".custom", str(cu, "input")) // a custom (free-form) tool's input
			return true
		})
		if fn := rawjson.Obj(d, "function_call"); fn != nil {
			put(p+"function.name", str(fn, "name"))
			put(p+"function", str(fn, "arguments"))
		}
		return true
	})
	delta, ok := rawjson.Field(data, "delta")
	if !ok {
		return out
	}
	// A Responses stream is named by every index its event carries (two
	// commands of one shell call are two streams); a transcription segment
	// (diarized: several interleave) by its segment_id.
	key, ok := responsesKey(data)
	if !ok {
		// Identities no real stream has: the guard would keep each one for
		// the whole answer (longIdentity: refused).
		return append(out, textFrag{longIdentity, "*"})
	}
	var s string
	if json.Unmarshal(delta, &s) == nil {
		put(key, s)
		return out
	}
	// An object delta (a shell call's {"stdout": ..., "stderr": ...}): each
	// string field is a stream of its own (exact keys; a repeated one
	// counts as its last value, as the client reads it).
	// One pass collects each key's last value (rescanning the object per key
	// was quadratic: 4,000 fields cost ~250 ms). A delta with more fields
	// than any real one can't be followed field by field, and its raw text
	// isn't what the client reassembles (quotes and commas between the
	// values hide a key split across events): it's reported as wideStream,
	// which the guard refuses (the stream is ended).
	if rawjson.IsObject(delta) {
		vals := map[string][]byte{}
		over := false
		rawjson.EachField(delta, func(k, v []byte) bool {
			if _, ok := vals[string(k)]; !ok && len(vals) >= maxDeltaFields {
				over = true
				return false
			}
			vals[string(k)] = v
			return true
		})
		if over {
			out = append(out, textFrag{wideStream, "*"})
			return out
		}
		for _, f := range slices.Sorted(maps.Keys(vals)) {
			var s string
			if json.Unmarshal(vals[f], &s) == nil {
				put(key+":"+f, s)
			}
		}
	}
	return out
}

// responsesKey names a Responses event's text stream by every index it
// carries. False: an identity longer than any real one (maxIdentity).
func responsesKey(data []byte) (string, bool) {
	str := func(key string) string {
		v, _ := rawjson.String(data, key)
		return v
	}
	typ, item, seg := str("type"), str("item_id"), str("segment_id")
	if len(typ) > maxIdentity || len(item) > maxIdentity || len(seg) > maxIdentity {
		return "", false
	}
	key := "r:" + typ + ":" + item + ":" + seg
	for _, f := range []string{"output_index", "content_index", "summary_index", "command_index"} {
		key += ":"
		var ix int
		if v, ok := rawjson.Field(data, f); ok && json.Unmarshal(v, &ix) == nil {
			key += strconv.Itoa(ix)
		}
	}
	return key, true
}

// maxDeltaFields bounds the fields of an object delta followed one by one (a
// shell call's has two or three).
const maxDeltaFields = 256

// wideStream is the stream eventTexts reports for an object delta of more than
// maxDeltaFields fields: text that can't be followed (see splitGuard.check).
const wideStream = "\x00wide"

// longIdentity is the stream eventTexts reports for an event whose type,
// item_id or segment_id is longer than maxIdentity bytes: the guard ends the
// answer rather than follow it.
const longIdentity = "\x00long"

// maxIdentity bounds a Responses event's type, item_id and segment_id
// (real ones are tens of bytes).
const maxIdentity = 256

// deltaTexts are a Chat delta's plain text fields, by name, read exactly
// (tool and function-call arguments, which are JSON, are read on their own).
func deltaTexts(d []byte) [5][2]string {
	str := func(obj []byte, key string) string {
		v, _ := rawjson.String(obj, key)
		return v
	}
	return [5][2]string{{"content", str(d, "content")}, {"reasoning_content", str(d, "reasoning_content")},
		{"reasoning", str(d, "reasoning")}, {"refusal", str(d, "refusal")}, {"audio", str(rawjson.Obj(d, "audio"), "transcript")}}
}

// textFrag is one piece of generated text and the stream it belongs to.
type textFrag struct{ stream, text string }

// weakKey reports a backend key too weak to tell apart from ordinary text:
// shorter than 8 characters, or shorter than 12 and all letters (a word, like
// a local server's "pass" or "llama"). Masking such a key in answers mostly
// catches ordinary words (a 4-letter key turns up in tool arguments, file
// names and prose), and since a match inside tool arguments ends the answer,
// it would cut off real work for almost no protection. Such keys aren't
// masked in what's relayed (maskable); the router says so at startup. Error
// texts still mask them (harmless there).
func weakKey(k string) bool {
	if len(k) >= 12 {
		return false
	}
	if len(k) < 8 {
		return true
	}
	for _, c := range k {
		if !unicode.IsLetter(c) {
			return false
		}
	}
	return true
}

// maskable is the backend key to mask in answers, model lists and upstream
// ids: "" (nothing masked) for a weak one (weakKey).
func maskable(k string) string {
	if weakKey(k) {
		return ""
	}
	return k
}

// errorEvent reports a stream event that carries an error (an "error"
// object, or a Responses "error"/"response.failed" event): masked with the
// backend's key whatever its strength, like any other error.
func errorEvent(data []byte) bool {
	if v := rawjson.Obj(data, "error"); v != nil && !rawjson.IsNull(v) {
		return true
	}
	t, _ := rawjson.String(data, "type")
	return t == "error" || t == "response.failed"
}

// maskBreaksBuffered reports a whole (buffered) answer holding secret in
// structured output the client parses: tool or function-call arguments, a
// custom tool's input, a Responses function/MCP call's arguments or custom
// input, or (jsonOut) JSON-mode text. Masking it would change what a tool is
// called with, so the answer is refused, as a stream is (maskBreaksStream).
// Each value is also read decoded (strings inside the JSON, escapes
// resolved), as the client reads it. Prose is masked as usual.
func maskBreaksBuffered(data []byte, secret string, jsonOut bool) bool {
	if len(secret) < 4 || !mayHold(data, secret) {
		return false
	}
	hit := func(v string) bool {
		if strings.Contains(v, secret) {
			return true
		}
		var d rawjson.NestedDec
		t1, t2 := d.Feed(v)
		return strings.Contains(t1, secret) || strings.Contains(t2, secret)
	}
	str := func(obj []byte, key string) string { v, _ := rawjson.String(obj, key); return v }
	found := false
	rawjson.EachElem(rawjson.Obj(data, "choices"), func(ch []byte) bool {
		msg := rawjson.Obj(ch, "message")
		rawjson.EachElem(rawjson.Obj(msg, "tool_calls"), func(t []byte) bool {
			found = found || hit(str(rawjson.Obj(t, "function"), "arguments")) || hit(str(rawjson.Obj(t, "custom"), "input"))
			return !found
		})
		found = found || hit(str(rawjson.Obj(msg, "function_call"), "arguments"))
		if jsonOut {
			found = found || hit(str(msg, "content")) || hit(str(ch, "text"))
		}
		return !found
	})
	if found {
		return true // once found, nothing later (an output list beside the choices) clears it
	}
	rawjson.EachElem(rawjson.Obj(data, "output"), func(it []byte) bool {
		switch str(it, "type") {
		case "function_call", "mcp_call":
			found = found || hit(str(it, "arguments"))
		case "custom_tool_call":
			found = found || hit(str(it, "input"))
		case "message":
			if jsonOut {
				rawjson.EachElem(rawjson.Obj(it, "content"), func(p []byte) bool {
					found = found || hit(str(p, "text"))
					return !found
				})
			}
		}
		return !found
	})
	return found
}

// upstreamErr renders a transport or read error from a backend for records,
// logs and answers. Its text can carry bytes the backend (or something in
// between) sent: a malformed status line quotes them, and they may quote the
// prompt. So, as with the backend's error answers, error_detail "class" (the
// default) keeps only what kind of failure it was and which configured URL
// it was at; "summary" keeps the text (URLs reduced, secrets masked).
func upstreamErr(mode string, err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	if mode == "summary" {
		return safeErr(err, secrets...)
	}
	class := transportClass(err)
	var ue *url.Error
	if errors.As(err, &ue) {
		return maskText(ue.Op+" "+safeURL(ue.URL)+": "+class, secrets...)
	}
	return class
}

// transportClass names a transport failure from its type, never its text
// (but for net/http's own malformed-response messages, which have no type).
func transportClass(err error) string {
	var dns *net.DNSError
	var ne net.Error
	var rec tls.RecordHeaderError
	var cv *tls.CertificateVerificationError
	var ae tls.AlertError
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case errors.As(err, &dns):
		return "DNS lookup failed"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
		return "connection reset"
	case errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		return "host unreachable"
	case errors.As(err, &cv), errors.As(err, &rec), errors.As(err, &ae):
		return "TLS failure"
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return "connection closed early"
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "malformed HTTP"), strings.Contains(msg, "malformed MIME"), strings.Contains(msg, "invalid header"),
		strings.Contains(msg, "server sent GOAWAY"), strings.Contains(msg, "stream error"), strings.Contains(msg, "unexpected EOF"):
		return "malformed or broken HTTP response"
	case strings.Contains(msg, "tls:"), strings.Contains(msg, "x509:"):
		return "TLS failure"
	}
	return "transport error"
}
