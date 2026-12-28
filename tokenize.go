package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"llmodelrouter/internal/rawjson"
)

// An engine's tokenizer counts a prompt exactly, where the router can only
// estimate (a learned characters-to-tokens ratio). A backend that sets
// tokenizer has a chat or completions prompt counted by its engine before
// the context check and the quota hold, so neither is off by the estimate's
// error. Only plain text prompts are counted (media still takes
// media_tokens; a completions batch or token IDs are measured as before),
// and a count that fails falls back to the estimate: counting is a better
// number, never a new way for a request to fail.
//
// A count is sent before the request has a backend slot, so it is kept
// small and checked like a request: at most one per request
// (the first candidate that can serve now; the others estimate), only while
// the request is planned, only for a key still allowed and a backend still
// in service, within the request's time limit, at most maxTokenizeAt at a
// time per server, and with its answer read in place within the body
// budget (max_buffered_mb). The key and backend are checked
// again before each POST (after waiting for the gate, and between
// llama.cpp's two calls), and the count follows generation's preprocessing:
// vLLM gets add_special_tokens and its truncate_prompt_tokens caps the count
// (-1 is estimated); llama.cpp's prompt is tokenized with special tokens, as
// for generation.

// tokenCount is one deployment's count of a request's prompt.
type tokenCount struct {
	n  int64
	ok bool
}

// tokenizeTimeout bounds one count (a var for tests), within the request's
// own time limit.
var tokenizeTimeout = 3 * time.Second

// maxTokenizeAnswer bounds a tokenizer's answer (or a template's): it can
// list every token, but the count is all that is read.
const maxTokenizeAnswer = 4 << 20

// maxTokenizeAt is how many counts one server is sent at once.
const maxTokenizeAt = 2

// templateFields are request fields that change the chat template's output.
// vLLM's /tokenize takes them (passed on); llama.cpp's /apply-template
// doesn't document them, so a request with any is estimated instead of
// counted without them.
var templateFields = []string{"tools", "functions", "chat_template", "chat_template_kwargs", "continue_final_message", "add_generation_prompt", "add_special_tokens", "documents", "response_format"}

// vllmTokenizeFields are those vLLM's chat /tokenize request takes.
var vllmTokenizeFields = []string{"tools", "chat_template", "chat_template_kwargs", "continue_final_message", "add_generation_prompt", "add_special_tokens", "documents"}

// countBlocker says why attempt a's prompt can't be counted exactly by its
// backend's tokenizer, whatever the server's state; "" when it can be.
func (c *proxyCall) countBlocker(a attempt) string {
	b := a.backend
	switch {
	case b.tokenizer == "":
		return "its backend has no tokenizer"
	case c.form != nil || (c.endpoint != "/chat/completions" && c.endpoint != "/completions"):
		return "only chat and completions prompts are counted (not " + c.endpoint + ")"
	}
	size := c.sizeFor(a.route)
	switch {
	case size.total.media > 0:
		return "it has images, audio or files, which tokenizers don't count"
	case size.total.tokens > 0:
		return "it sends token IDs"
	case size.total != size.largest:
		return "it is a batch of prompts"
	}
	body := c.bodyFor(a.route).body
	if b.tokenizer == "llamacpp" && c.endpoint == "/chat/completions" && hasAny(body, templateFields) {
		return "it uses fields llama.cpp's template endpoint can't apply (tools, response_format, a chat template, ...)" // estimated, not miscounted
	}
	if _, ok := truncateAt(body); b.tokenizer == "vllm" && !ok {
		return "it is truncated to a length only the engine knows (truncate_prompt_tokens)"
	}
	return ""
}

// countedFor is attempt a's prompt counted by its backend's tokenizer; ok
// false when it isn't counted (no tokenizer, a prompt it doesn't count, a
// request already counted elsewhere, not planning, or a failed count).
func (c *proxyCall) countedFor(a attempt) (int64, bool) {
	b := a.backend
	if c.countBlocker(a) != "" {
		return 0, false
	}
	key := b.calScope() + "\x00" + a.upstream + "\x00" + a.route.paramsKey()
	if t, ok := c.counted[key]; ok {
		return t.n, t.ok
	}
	// One count per request, sent while it is planned: never for a
	// fallback the first candidate makes unneeded, never after the answer
	// (usage estimation reads the estimate). A model with
	// strict_token_count is counted for each candidate when the key has
	// token quotas: it may only be used counted then. A key
	// without quotas keeps the one count (earlier builds counted each candidate for every key).
	if !c.planning || (c.countTried && !(a.route.StrictCount && keyHasQuota(c.key))) {
		return 0, false
	}
	if !usableNow(b) {
		return 0, false // a later candidate that can serve is counted instead
	}
	body := c.bodyFor(a.route).body
	c.countTried = true
	if c.counted == nil {
		c.counted = map[string]tokenCount{}
	}
	if !c.mayPreflight(a) {
		c.counted[key] = tokenCount{}
		return 0, false // the attempt itself is refused later, as it would be anyway
	}
	n, sent, err := c.countPrompt(a, body)
	// Tokenized is a prompt sent to be counted; one that never was (the
	// server's gate busy, no time, the budget, the key or backend refused
	// meanwhile) is skipped (before, it was a failed count).
	switch {
	case sent:
		// Each count's result kept: with several counted (strict_token_count
		// and a key with token quotas), a later success hid a failure
		// (the engineering audit's OBS-001).
		c.rec.Tokenized++
		if err != nil {
			c.rec.TokenizeFailures++
			c.rec.TokenizeFailed = true
		}
	case err != nil:
		c.rec.TokenizeSkipped = true
	}
	if err != nil {
		b.tokenizeFailed(err)
	}
	t := tokenCount{n, err == nil}
	c.counted[key] = t
	return t.n, t.ok
}

// usableNow reports a backend a count may go to: enabled, its server not
// down, and not cooling.
func usableNow(b *binding) bool {
	if b.disabled || b.coolingAt(time.Now().UnixNano()) {
		return false
	}
	e := b.eng.Load()
	return e == nil || e.healthy.Load() != 2
}

// truncateAt reads vLLM's truncate_prompt_tokens: the prompt is cut to its
// last k tokens before generation, so a count is at most k. ok false for a
// value other than a positive whole number (-1 cuts to the model's length,
// which the router doesn't know); k 0 when there is none.
func truncateAt(body map[string]json.RawMessage) (k int64, ok bool) {
	raw, has := body["truncate_prompt_tokens"]
	if !has || rawjson.IsNull(raw) {
		return 0, true
	}
	if n, ok := sequenceNumber(raw); ok && n > 0 {
		return n, true
	}
	return 0, false
}

// hasAny reports a request with any of fields.
func hasAny(body map[string]json.RawMessage, fields []string) bool {
	for _, f := range fields {
		if _, ok := body[f]; ok {
			return true
		}
	}
	return false
}

// mayPreflight checks, as an attempt is checked just before it is sent
// (sendable), that the backend is still in service and the key still allowed
// this model: the prompt goes to no server the request couldn't be sent to.
func (c *proxyCall) mayPreflight(a attempt) bool {
	if !c.s.router.Load().dispatchable(a) {
		return false
	}
	if c.key.Hash == "" {
		return true // the admin playground's: checked by its session
	}
	k := c.s.keys.current(c.key.Hash)
	return k != nil && !k.expired(time.Now()) && k.allows(c.model) && c.routeAllowed(k, a)
}

// tokenizeFailed logs a failed count, at most once a minute per deployment.
func (b *Backend) tokenizeFailed(err error) {
	now := time.Now().UnixNano()
	if last := b.tokenizeLog.Load(); now-last < int64(time.Minute) || !b.tokenizeLog.CompareAndSwap(last, now) {
		return
	}
	log.Printf("%s: tokenizer count failed, estimating instead: %s", safeURL(b.URL), safeErr(err, b.APIKey))
}

var errTokenizeBusy = errors.New("the server's tokenizer is busy with other counts")

// countPrompt asks a's engine how many tokens body's prompt is, within the
// request's time limit, the server's count gate and the body budget. sent:
// a POST was sent.
func (c *proxyCall) countPrompt(a attempt, body map[string]json.RawMessage) (n int64, sent bool, err error) {
	b := a.backend
	deadline := time.Now().Add(tokenizeTimeout)
	if !c.requestBy.IsZero() && c.requestBy.Before(deadline) {
		deadline = c.requestBy
	}
	if !time.Now().Before(deadline) {
		return 0, false, errors.New("no time left in the request")
	}
	ctx, cancel := context.WithDeadline(c.r.Context(), deadline)
	defer cancel()
	gate := c.s.tokenizeGate(originOf(b.URL))
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return 0, false, errTokenizeBusy
	}
	h := &hold{adm: &c.s.adm, limit: int64(c.cfg.MaxBufferedMB) << 20}
	defer h.release()
	// Checked again before each POST, as an attempt is just before it is
	// sent: a key revoked or a backend taken out of service
	// while the count waited for its gate, or between llama.cpp's two
	// calls, has nothing more sent.
	may := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !c.mayPreflight(a) {
			return errPreflightRefused
		}
		sent = true // postJSON sends right after
		return nil
	}
	n, err = countPrompt(ctx, c.s.client, h, b, may, a.upstream, c.endpoint, body)
	return n, sent, err
}

var errPreflightRefused = errors.New("the key or backend is no longer allowed")

// tokenizeGate is origin's count gate (maxTokenizeAt at a time).
func (s *Server) tokenizeGate(origin string) chan struct{} {
	g, _ := s.tokenizeGates.LoadOrStore(origin, make(chan struct{}, maxTokenizeAt))
	return g.(chan struct{})
}

// retireTokenizeGates drops the gates of servers rt counts nothing on
// (before, every origin ever counted on kept one). A gate in
// use stays: a count on an older snapshot holds it, and the next publish
// drops it.
func (s *Server) retireTokenizeGates(rt *Router) {
	live := map[string]bool{}
	for _, r := range rt.routes {
		for _, b := range r.Backends {
			if b.tokenizer != "" {
				live[originOf(b.URL)] = true
			}
		}
	}
	s.tokenizeGates.Range(func(k, v any) bool {
		if !live[k.(string)] && len(v.(chan struct{})) == 0 {
			s.tokenizeGates.Delete(k)
		}
		return true
	})
}

// countPrompt asks b's engine how many tokens body's prompt is for model.
// What it sends and reads is reserved in h; may is asked before each POST.
func countPrompt(ctx context.Context, client *http.Client, h *hold, b *binding, may func() error, model, endpoint string, body map[string]json.RawMessage) (int64, error) {
	root := strings.TrimSuffix(b.URL, "/v1") // the engines serve these beside /v1, not under it
	chat := endpoint == "/chat/completions"
	field := "prompt"
	if chat {
		field = "messages"
	}
	prompt, ok := body[field]
	if !ok {
		return 0, fmt.Errorf("no %s to count", field)
	}
	var req map[string]any
	switch b.tokenizer {
	case "vllm":
		req = map[string]any{"model": model}
		if chat {
			// The prompt as generation builds it: the chat template with
			// the controls the request sends (add_generation_prompt true
			// unless it says otherwise, as for generation).
			req["messages"], req["add_generation_prompt"] = prompt, true
			// As they're sent to this backend: a chat_template it isn't
			// sent (engine_fields) doesn't shape the count either.
			fields := map[string]json.RawMessage{}
			for _, k := range vllmTokenizeFields {
				if v, ok := body[k]; ok {
					fields[k] = v
				}
			}
			stripEngineFields(fields, b.engineOK)
			for k, v := range fields {
				req[k] = v
			}
		} else {
			req["prompt"] = prompt
			if v, ok := body["add_special_tokens"]; ok {
				req["add_special_tokens"] = v
			}
		}
	case "llamacpp":
		text := ""
		if chat {
			// llama.cpp tokenizes text: the template is applied first.
			answer, err := postJSON(ctx, client, h, b, may, root+"/apply-template", map[string]any{"messages": prompt})
			if err != nil {
				return 0, err
			}
			p, ok := rawjson.String(answer, "prompt")
			if !ok {
				return 0, fmt.Errorf("apply-template answered without a prompt")
			}
			text = p
		} else if json.Unmarshal(prompt, &text) != nil {
			return 0, fmt.Errorf("prompt isn't a single string")
		}
		// Special tokens as generation tokenizes the prompt (the
		// endpoint's own default leaves BOS out).
		req = map[string]any{"content": text, "add_special": true, "parse_special": true}
	default:
		return 0, fmt.Errorf("unknown tokenizer %q", b.tokenizer)
	}
	answer, err := postJSON(ctx, client, h, b, may, root+"/tokenize", req)
	if err != nil {
		return 0, err
	}
	n, err := tokenizeCount(answer)
	if k, _ := truncateAt(body); err == nil && b.tokenizer == "vllm" && k > 0 {
		n = min(n, k) // generation keeps the last k
	}
	return n, err
}

// encodedBound is at most how long v's JSON is: raw values as they are
// (encoding compacts them), strings as escaped at most (stringBound), and
// booleans.
func encodedBound(v map[string]any) int64 {
	n := int64(2)
	for k, x := range v {
		n += stringBound(k) + 2
		switch x := x.(type) {
		case json.RawMessage:
			n += int64(len(x))
		case string:
			n += stringBound(x)
		default:
			n += 8
		}
	}
	return n
}

// stringBound is at most how long s is as a JSON string: a control byte
// escaped (\u00XX), '"' and '\' escaped, and 3 bytes for any other non-ASCII
// byte (an invalid one becomes U+FFFD; U+2028 and U+2029, 3 bytes, become 6).
func stringBound(s string) int64 {
	n := int64(2)
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c < 0x20:
			n += 6
		case c == '"' || c == '\\':
			n += 2
		case c >= 0x80:
			n += 3
		default:
			n++
		}
	}
	return n
}

// plainJSONSized is rawjson.Plain into a buffer of size bytes (its bound).
func plainJSONSized(v any, size int) []byte {
	b := bytes.NewBuffer(make([]byte, 0, size))
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	if enc.Encode(v) != nil {
		return []byte("null")
	}
	return bytes.TrimRight(b.Bytes(), "\n")
}

// tokenizeCount reads a tokenizer's answer: vLLM's count, else the length of
// the token list (llama.cpp).
func tokenizeCount(answer []byte) (int64, error) {
	// Read in place, never decoded into a list.
	if v, ok := rawjson.Field(answer, "count"); ok {
		if n, ok := sequenceNumber(v); ok {
			return n, nil
		}
		return 0, fmt.Errorf("tokenize answered a count that isn't a whole number")
	}
	if v, ok := rawjson.Field(answer, "tokens"); ok && bytes.HasPrefix(bytes.TrimSpace(v), []byte("[")) {
		n := 0
		rawjson.EachElem(v, func([]byte) bool { n++; return true })
		return int64(n), nil
	}
	return 0, fmt.Errorf("tokenize answered without a count")
}

// postJSON posts v to url with b's credential, if may still allows it, and
// returns a 200 answer's JSON object, both reserved in h (the body budget)
// before they are allocated, the answer at most
// maxTokenizeAnswer.
func postJSON(ctx context.Context, client *http.Client, h *hold, b *binding, may func() error, url string, v map[string]any) ([]byte, error) {
	bound := encodedBound(v)
	if !h.grow(bound) {
		return nil, errOverBudget
	}
	data := plainJSONSized(v, int(bound)) // as the client's own text, not with <, > and & escaped
	if err := may(); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	b.cred().setAuth(req.Header)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("%s answered HTTP %d", url[strings.LastIndexByte(url, '/'):], resp.StatusCode)
	}
	// The answer is read into a buffer whose capacity is reserved before it
	// is allocated: it doubles (from the chunk size), and the old one's
	// reservation goes once its bytes are copied.
	const chunkSize = 32 << 10
	if !h.grow(chunkSize) {
		return nil, errOverBudget
	}
	chunk := make([]byte, chunkSize)
	var out []byte
	for {
		n, err := resp.Body.Read(chunk)
		if n > 0 {
			if len(out)+n > maxTokenizeAnswer {
				return nil, fmt.Errorf("%s answered more than %d MB", url[strings.LastIndexByte(url, '/'):], maxTokenizeAnswer>>20)
			}
			if len(out)+n > cap(out) {
				size := min(max(2*cap(out), len(out)+n, chunkSize), maxTokenizeAnswer)
				if !h.grow(int64(size)) {
					return nil, errOverBudget
				}
				old := cap(out)
				out = append(make([]byte, 0, size), out...)
				h.set(h.n - int64(old))
			}
			out = append(out, chunk[:n]...)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	answer := bytes.TrimSpace(out)
	if !rawjson.IsObject(answer) {
		return nil, fmt.Errorf("%s didn't answer a JSON object", url[strings.LastIndexByte(url, '/'):])
	}
	return answer, nil
}
