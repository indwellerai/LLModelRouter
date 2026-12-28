package main

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"llmodelrouter/internal/rawjson"
)

// Prompt size estimation, for max_prompt_tokens. The router has no tokenizer,
// so it counts the characters a request sends as prompt and converts them with
// a per-model ratio learned from the prompt_tokens the backend reports back
// (starting at 4 characters per token).

const (
	defaultTokensPerChar = 0.25
	mediaChars           = 4000 // an inline image or audio clip, counted as ~1,000 tokens
)

// promptFields are the request fields whose text becomes the prompt. A
// response schema (chat response_format, Responses text.format) counts too:
// engines that can't constrain decoding put it in the prompt, and counting it
// keeps estimates on the safe side for those that can.
var promptFields = []string{"messages", "input", "prompt", "tools", "functions", "system", "instructions", "response_format", "text"}

// endpointPromptFields are the input fields of endpoints whose input isn't a
// chat or completion prompt: rerank (query, documents), score (text_1/text_2,
// or queries/documents in newer servers), and an image edit (its prompt, and
// the images and mask it edits, each one media item). The media URL policy
// reads the same fields (mediaFields).
var endpointPromptFields = map[string][]string{
	"/rerank":       {"query", "documents", "texts"}, // texts: TEI's name for documents
	"/score":        {"text_1", "text_2", "queries", "documents"},
	"/images/edits": {"prompt", "images", "mask"},
}

// promptChars counts the prompt text in a request. Inline media (data: URLs,
// base64 blobs) would be wildly overcounted by length, so each counts as
// mediaChars. The JSON is scanned in place, never decoded into a tree: a
// huge token-ID array or deeply nested input costs no memory to count.
func promptChars(endpoint string, req map[string]json.RawMessage) int {
	return measurePrompt(endpoint, req).legacy()
}

// promptMeasure is a prompt's size as two parts: text characters (and media,
// as characters), which a learned ratio turns into tokens, and token IDs
// sent as numbers, which are tokens already: exact, never recalibrated.
type promptMeasure struct{ chars, tokens, media int }

// legacy is the size in characters alone (a token ID as 4, a media item as
// mediaChars).
func (m promptMeasure) legacy() int { return m.chars + 4*m.tokens + mediaChars*m.media }

func measurePrompt(endpoint string, req map[string]json.RawMessage) promptMeasure {
	var m promptMeasure
	fields := promptFields
	if f, ok := endpointPromptFields[endpoint]; ok {
		fields = f
	}
	for _, k := range fields {
		if raw, ok := req[k]; ok {
			sc := scanPrompt(raw, k)
			m.chars += sc.chars
			m.tokens += sc.tokens
			m.media += sc.media
		}
	}
	return addMeasure(m, broadcastExtra(endpoint, req))
}

// broadcastExtra is the work of a rerank or score batch beyond its text
// counted once: a cross-encoder reads one side with each item of the other,
// so a query ranked against n documents is read n times (n-1 more than
// measured), as is one text scored against a list of n. Pairs of equal
// lists are each read once. (Real usage, when the backend reports it, is
// what's counted.)
func broadcastExtra(endpoint string, req map[string]json.RawMessage) promptMeasure {
	repeat := func(one json.RawMessage, key string, n int) promptMeasure {
		if n < 2 || len(one) == 0 {
			return promptMeasure{}
		}
		sc := scanPrompt(one, key)
		return promptMeasure{satMulInt(sc.chars, n-1), satMulInt(sc.tokens, n-1), satMulInt(sc.media, n-1)}
	}
	items := func(raw json.RawMessage) (int, bool) {
		raw = bytes.TrimSpace(raw)
		if len(raw) == 0 || raw[0] != '[' {
			return 1, false
		}
		n, _, ok := rawjson.ArrayLen(raw, 1<<20)
		return n, ok
	}
	switch endpoint {
	case "/rerank":
		docs := rerankDocs(req)
		if n, ok := items(docs); ok {
			return repeat(req["query"], "query", n)
		}
	case "/score":
		for _, k := range [][2]string{{"text_1", "text_2"}, {"queries", "documents"}} {
			a, b := req[k[0]], req[k[1]]
			if len(a) == 0 || len(b) == 0 {
				continue
			}
			na, aList := items(a)
			nb, bList := items(b)
			switch {
			case !aList || na == 1:
				return repeat(singleItem(a), k[0], nb)
			case !bList || nb == 1:
				return repeat(singleItem(b), k[1], na)
			}
			return promptMeasure{}
		}
	}
	return promptMeasure{}
}

// singleItem is a value that is one input: itself, or a list's only item.
func singleItem(raw json.RawMessage) json.RawMessage {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || t[0] != '[' {
		return raw
	}
	var one []json.RawMessage
	if json.Unmarshal(t, &one) != nil || len(one) != 1 {
		return raw
	}
	return one[0]
}

// satMulInt is a*b, at most math.MaxInt32 (sizes, never wrapping negative).
func satMulInt(a, b int) int {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt32/b {
		return math.MaxInt32
	}
	return a * b
}

// largestPrompt is promptChars for the biggest single prompt of a request:
// a legacy completions batch (prompt: an array of prompts) is several
// requests to the engine, each of which must fit the context and the prompt
// limit on its own. Quotas count the whole batch (promptChars).
func largestPrompt(endpoint string, req map[string]json.RawMessage) int {
	return largestMeasure(endpoint, req).legacy()
}

// batchFields: the field holding a list of independent inputs, per
// endpoint, and the most items split: as many as max_batch_inputs may allow
// (maxBatchInputsLimit; a route's own limit refuses more before planning),
// so a batch an operator allows past the API's 2048 is still sized per input.
var batchFields = map[string]struct {
	key string
	max int
}{"/completions": {"prompt", maxChoices}, "/embeddings": {"input", maxBatchInputsLimit}, "/moderations": {"input", maxBatchInputsLimit}}

// largestMeasure is measurePrompt for the biggest single prompt of a batch
// (the largest text and the most token IDs: a batch is one or the other). A
// legacy completions prompt list and an embeddings input list are batches:
// each item is a separate input to the engine, and must fit on its own.
func largestMeasure(endpoint string, req map[string]json.RawMessage) promptMeasure {
	total := measurePrompt(endpoint, req)
	switch endpoint {
	case "/rerank":
		// A cross-encoder runs the query with each document: the largest
		// sequence is the query and the largest document.
		docKey := "documents"
		if _, ok := req[docKey]; !ok {
			docKey = "texts"
		}
		return addMeasure(largestItem(req["query"], "query"), largestItem(req[docKey], docKey))
	case "/score":
		// Each pair is one sequence: the largest of each side, together.
		var largest promptMeasure
		for _, k := range [][2]string{{"text_1", "text_2"}, {"queries", "documents"}} {
			p := addMeasure(largestItem(req[k[0]], k[0]), largestItem(req[k[1]], k[1]))
			largest.chars, largest.tokens, largest.media = max(largest.chars, p.chars), max(largest.tokens, p.tokens), max(largest.media, p.media)
		}
		return largest
	}
	b, isBatch := batchFields[endpoint]
	raw, ok := req[b.key]
	if !isBatch || !ok {
		return total
	}
	n, first, _ := rawjson.ArrayLen(raw, b.max+1)
	// An embeddings list of objects (llama.cpp's multimodal inputs) is a
	// batch too, one input per object (before, it was
	// measured whole against one input's limits).
	split := first == '"' || first == '[' || (first == '{' && endpoint == "/embeddings")
	if n < 2 || n > b.max || !split {
		return total // one input (text or token IDs), or a batch too big to split (counted whole)
	}
	largest := largestElem(raw, b.key)
	whole := scanPrompt(raw, b.key)
	return promptMeasure{total.chars - whole.chars + largest.chars, total.tokens - whole.tokens + largest.tokens, total.media - whole.media + largest.media}
}

// largestItem measures the largest item of a list of strings (each an
// input of its own), or raw whole when it is anything else.
func largestItem(raw json.RawMessage, key string) promptMeasure {
	if len(raw) == 0 {
		return promptMeasure{}
	}
	n, first, _ := rawjson.ArrayLen(raw, 1<<16)
	if n < 2 || first != '"' {
		sc := scanPrompt(raw, key)
		return promptMeasure{sc.chars, sc.tokens, sc.media}
	}
	return largestElem(raw, key)
}

// largestElem measures each element of the list raw where it lies (no
// copy of the list or its strings: scanPrompt reads a string's decoded
// length in place) and keeps the largest of each measure.
func largestElem(raw []byte, key string) promptMeasure {
	var largest promptMeasure
	rawjson.EachElem(raw, func(p []byte) bool {
		sc := scanPrompt(p, key)
		largest.chars, largest.tokens, largest.media = max(largest.chars, sc.chars), max(largest.tokens, sc.tokens), max(largest.media, sc.media)
		return true
	})
	return largest
}

func addMeasure(a, b promptMeasure) promptMeasure {
	return promptMeasure{min(a.chars+b.chars, math.MaxInt32), min(a.tokens+b.tokens, math.MaxInt32), min(a.media+b.media, math.MaxInt32)}
}

// promptCount is how many prompts a legacy completions prompt holds: an array
// of strings or of token-ID arrays is a batch; a string or one token-ID array
// is one prompt.
func promptCount(raw json.RawMessage) int {
	n, first, ok := rawjson.ArrayLen(raw, maxChoices+1)
	if !ok || (first != '"' && first != '[') {
		return 1
	}
	return max(n, 1)
}

// maxEventValues bounds the JSON values in one stream event (a chunk holds a
// few dozen; logprobs a few thousand).
const maxEventValues = 1 << 16

// promptScan is what scanning one field found.
type promptScan struct {
	chars  int  // prompt text characters (media apart)
	tokens int  // token IDs given as numbers (a legacy prompt or embeddings input)
	media  int  // inline or linked images, audio clips and files (each an allowance: media_tokens)
	image  bool // an image part: {"type":"image_url"|"input_image"} or such a key
	over   bool // too deep or too many elements to read in full: image may have been missed
}

// scanLimits: past these the structure isn't counted in detail. What was
// counted is kept, and the rest is bounded from its size: every token ID takes
// at least two bytes (a digit and a comma), so the unread bytes over two are
// more tokens than they can hold, whatever they are (an overestimate, never
// an allocation).
const (
	scanMaxDepth = 64
	scanMaxElems = 1 << 20
)

func scanPrompt(raw []byte, key string) promptScan {
	// A tool schema is all prompt: its property names and literals go into
	// the template as text, not just its string values.
	sc := jsonScanner{b: raw, schema: key == "tools" || key == "functions" || key == "response_format" || key == "text"}
	sc.value(key, 0)
	if sc.over {
		rest := max(0, len(raw)-sc.i)
		return promptScan{chars: sc.chars, tokens: sc.tokens + (rest+1)/2, media: sc.media, image: sc.image, over: true}
	}
	return promptScan{chars: sc.chars, tokens: sc.tokens, media: sc.media, image: sc.image}
}

type jsonScanner struct {
	b      []byte
	i      int
	elems  int
	chars  int
	tokens int
	media  int
	image  bool
	over   bool   // too deep or too many elements: counted by size instead
	schema bool   // count keys and literals too (tools, functions)
	in     string // the key of the object being scanned (image_url for image_url.url)
}

func (s *jsonScanner) ws() {
	for s.i < len(s.b) && (s.b[s.i] == ' ' || s.b[s.i] == '\t' || s.b[s.i] == '\n' || s.b[s.i] == '\r') {
		s.i++
	}
}

// str scans a string at s.i (at its quote) and returns its raw contents and
// decoded length in bytes.
// mediaKeys are the fields inline media sit in: image_url.url (chat),
// image_url and file_data (Responses), input_audio.data and audio, and
// vLLM's video_url / audio_url.
var mediaKeys = map[string]bool{"url": true, "image_url": true, "file_url": true, "file_data": true, "data": true, "audio": true,
	"video_url": true, "audio_url": true}

// isMedia reports a string that is inline media, counted as one media item
// rather than by length: in a media field, and a data: URL (its scheme read
// as the media URL policy reads it, mediaScheme: "DATA:" and " data:" too),
// or a long run of base64 for raw audio data. Text anywhere else, whatever
// it starts with, counts in full: a message beginning "data:" is still a
// prompt. s is the decoded string.
func isMedia(key, s string) bool {
	if !mediaKeys[key] {
		return false
	}
	if mediaScheme(s) == "data" {
		return true
	}
	if key == "url" {
		return false // a link (https://...): its length is what's sent
	}
	return len(s) >= 64 && base64ish(s)
}

// inlineText reports media (isMedia) whose text counts too: a data: URL
// that isn't base64 (data:text/plain,…) may carry any text, which counted
// as one media item alone would shrink the estimate.
func inlineText(key, s string) bool {
	if !isMedia(key, s) || mediaScheme(s) != "data" {
		return false
	}
	_, rest, _ := strings.Cut(s, ":")
	head := strings.ToLower(rest[:min(len(rest), 256)])
	i := strings.Index(head, ";base64,")
	return i < 0 || !base64ish(rest[i+len(";base64,"):])
}

// mediaScheme is the lowercased scheme of a link or data URL ("data",
// "https"), leading space ignored, as url.Parse reads it after the trimming
// mediaLinkAllowed does: one reading for the media count and the media URL
// policy. "" when s doesn't start with one. Read from its first bytes only.
func mediaScheme(s string) string {
	s = strings.TrimLeftFunc(s[:min(len(s), 64)], unicode.IsSpace)
	for i := 0; i < len(s) && i < 16; i++ {
		switch c := s[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case i > 0 && (c >= '0' && c <= '9' || c == '+' || c == '-' || c == '.'):
		case c == ':' && i > 0:
			return strings.ToLower(s[:i])
		default:
			return ""
		}
	}
	return ""
}

// base64ish reports a run of the base64 alphabet (standard or URL-safe;
// some encoders wrap lines).
func base64ish(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '+', c == '/', c == '=', c == '-', c == '_', c == '\n', c == '\r':
		default:
			return false
		}
	}
	return true
}

// mediaString reports whether the quoted string q, under key, is inline
// media, and whether its text counts too (inlineText). Only strings in media fields are decoded (escapes included, so
// "d\u0061ta:" is "data:"), one at a time.
func (s *jsonScanner) mediaString(key string, q []byte) (media, text bool) {
	// A schema holds no media: a "data" or "url" in it is text the template
	// carries (an example, a default), counted in full.
	if s.schema || !mediaKeys[key] {
		return false, false
	}
	var str string
	if json.Unmarshal(q, &str) != nil {
		return false, false
	}
	if isMedia(key, str) {
		return true, inlineText(key, str)
	}
	return mediaLink(key, s.in, str), false
}

// mediaLink reports a link to media in a media part: the keys the media URL
// policy checks (mediaLinkKey: image_url.url, a Responses image_url or
// file_url, a video or audio link). Its work is the image's, file's or
// clip's, which the URL's length says nothing of (and the router doesn't
// fetch it to find out): it counts as inline media does, an allowance
// (media_tokens) rather than a measurement.
func mediaLink(key, in, s string) bool {
	key, in = rawjson.Fold(key), rawjson.Fold(in) // as the policy check reads them (refusedIn)
	if mediaSourceKey(key, in) {
		return mediaDataLink(s) // an audio or video source given by link or path (llama.cpp)
	}
	if !mediaLinkKey(key, in) {
		return false
	}
	scheme := mediaScheme(s)
	return scheme == "https" || scheme == "http"
}

func (s *jsonScanner) str() (raw []byte, n int) {
	s.i++ // opening quote
	start := s.i
	for s.i < len(s.b) {
		c := s.b[s.i]
		switch {
		case c == '"':
			raw = s.b[start:s.i]
			s.i++
			return raw, n
		case c == '\\' && s.i+1 < len(s.b):
			if s.b[s.i+1] == 'u' && s.i+5 < len(s.b) {
				r := rawjson.HexRune(s.b[s.i+2 : s.i+6])
				s.i += 6
				if r >= 0xD800 && r < 0xDC00 && s.i+5 < len(s.b) && s.b[s.i] == '\\' && s.b[s.i+1] == 'u' {
					if lo := rawjson.HexRune(s.b[s.i+2 : s.i+6]); lo >= 0xDC00 && lo < 0xE000 {
						s.i += 6 // a surrogate pair: one 4-byte character
						n += 4
						continue
					}
				}
				if l := utf8.RuneLen(rune(r)); l > 0 {
					n += l
				} else {
					n += 3 // a lone surrogate decodes to U+FFFD
				}
				continue
			}
			s.i += 2
			n++
		default:
			s.i++
			n++
		}
	}
	return s.b[start:], n
}

// text decodes a short string's raw contents (escapes included) for
// comparing keys and type names; long ones aren't needed. Short means 64
// bytes once decoded: written entirely as \u escapes, such a name is up to
// six times longer, and must still be recognised ("input_image" in escapes is
// "input_image").
func text(raw []byte) string {
	if len(raw) > 6*64 || (len(raw) > 64 && !bytes.ContainsRune(raw, '\\')) {
		return ""
	}
	if !bytes.ContainsRune(raw, '\\') {
		return string(raw)
	}
	var v string
	if json.Unmarshal(append(append([]byte{'"'}, raw...), '"'), &v) != nil || len(v) > 64 {
		return ""
	}
	return v
}

// value scans one JSON value under key (the enclosing object key, inherited
// through arrays) and counts it like the old tree walk did.
func (s *jsonScanner) value(key string, depth int) {
	if s.over {
		return
	}
	if s.elems++; s.elems > scanMaxElems || depth > scanMaxDepth {
		s.over = true
		return
	}
	s.ws()
	if s.i >= len(s.b) {
		return
	}
	switch c := s.b[s.i]; {
	case c == '"':
		start := s.i
		_, n := s.str()
		media, text := s.mediaString(key, s.b[start:s.i])
		if media {
			s.media++
		}
		if !media || text {
			s.chars += n
		}
	case c == '{':
		s.i++
		outer := s.in
		s.in = key
		defer func() { s.in = outer }()
		for !s.over {
			s.ws()
			if s.i >= len(s.b) || s.b[s.i] == '}' {
				s.i++
				return
			}
			if s.b[s.i] == ',' {
				s.i++
				continue
			}
			if s.b[s.i] != '"' {
				s.over = true
				return
			}
			kraw, kn := s.str()
			if s.schema {
				s.chars += kn
			}
			k := text(kraw)
			if k == "image_url" || k == "input_image" {
				s.image = true
			}
			s.ws()
			if s.i < len(s.b) && s.b[s.i] == ':' {
				s.i++
			}
			s.ws()
			if k == "type" && s.i < len(s.b) && s.b[s.i] == '"' {
				vraw, n := s.str()
				if t := text(vraw); t == "image_url" || t == "input_image" {
					s.image = true
				}
				s.chars += n
				continue
			}
			s.value(k, depth+1)
		}
	case c == '[':
		s.i++
		for !s.over {
			s.ws()
			if s.i >= len(s.b) || s.b[s.i] == ']' {
				s.i++
				return
			}
			if s.b[s.i] == ',' {
				s.i++
				continue
			}
			s.value(key, depth+1)
		}
	case c == '-' || (c >= '0' && c <= '9'):
		start := s.i
		for s.i < len(s.b) && strings.IndexByte("+-.eE0123456789", s.b[s.i]) >= 0 {
			s.i++
		}
		if s.schema {
			s.chars += s.i - start
		}
		// Token IDs: a legacy completions prompt (or embeddings input) can
		// be [1, 2, …] or [[…], …]; each is one token, ~4 characters.
		if key == "prompt" || key == "input" {
			s.tokens++ // exact: never scaled by the learned text ratio
		}
	default: // true, false, null
		start := s.i
		for s.i < len(s.b) && s.b[s.i] >= 'a' && s.b[s.i] <= 'z' {
			s.i++
		}
		if s.i == start {
			s.over = true // not JSON this scanner understands: count by size, don't spin
		}
		if s.schema {
			s.chars += s.i - start
		}
	}
}

// promptCalibration learns tokens-per-character per deployment (calKey):
// one route can mix models with different tokenizers, and a route whose
// upstream model changes must not keep the old model's ratio.
type promptCalibration struct {
	mu    sync.Mutex
	ratio map[string]float64
	order []string // keys in the order they were first learned (may hold pruned ones until the next prune)
}

// maxCalibrations bounds the ratios kept: a prefix route learns one per
// model name asked, and those names are the client's choice. The oldest
// learned is forgotten first (it starts from the default again).
const maxCalibrations = 4096

// size reports how many ratios are kept.
func (c *promptCalibration) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.ratio)
}

// estimateSize is estimate for a measured prompt: its text through the
// learned ratio, its token IDs as they are, and mediaTokens for each media
// item (an allowance: the router can't see an image's size or a clip's
// length).
func (c *promptCalibration) estimateSize(model string, m promptMeasure, mediaTokens int64) int64 {
	return satAdd(satAdd(c.estimate(model, m.chars), int64(m.tokens)), satMul(int64(m.media), mediaTokens))
}

// calKey names attempt a's deployment for calibration: its route, backend
// scope (calScope: URL and credentials) and upstream model. A deployment not
// seen yet starts from the default ratio, never another one's, and another
// account's (key, organization, project) is another deployment.
func calKey(a attempt) string {
	return a.route.Name + "\x00" + a.backend.calScope() + "\x00" + a.upstream
}

// calScope is the part of a calibration key a prefix route's backend has
// whatever model it serves: its URL and credentials, hashed (credTag) so the
// key is never kept in the map.
func (b *Backend) calScope() string {
	return credTag(b.URL + "\x00" + b.APIKey + "\x00" + b.Org + "\x00" + b.Project)
}

// prune forgets the ratios of deployments not in live: live holds exact
// deployments' whole calKeys, and "route\x00scope\x00" for a prefix route's
// backends (whose upstream models are discovered, any of them live).
func (c *promptCalibration) prune(live map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.ratio {
		if live[k] {
			continue
		}
		if i := strings.LastIndexByte(k, 0); i >= 0 && live[k[:i+1]] {
			continue
		}
		delete(c.ratio, k)
	}
	kept := c.order[:0:0]
	for _, k := range c.order {
		if _, ok := c.ratio[k]; ok {
			kept = append(kept, k)
		}
	}
	c.order = kept
}

func (c *promptCalibration) estimate(model string, chars int) int64 {
	c.mu.Lock()
	r, ok := c.ratio[model]
	c.mu.Unlock()
	if !ok {
		r = defaultTokensPerChar
	}
	// Rounded up: nonempty text is at least a token (truncated, 1–3
	// characters were 0, and work reported without usage was free).
	return int64(math.Ceil(float64(chars) * r))
}

// learn folds in a request whose real prompt_tokens came back. Small prompts
// are dominated by chat-template overhead, so only sizeable ones count.
func (c *promptCalibration) learn(model string, chars int, promptTokens int64) {
	if chars < 2000 || promptTokens < 500 {
		return
	}
	r := min(max(float64(promptTokens)/float64(chars), 0.05), 1.5)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ratio == nil {
		c.ratio = map[string]float64{}
	}
	if old, ok := c.ratio[model]; ok {
		r = 0.8*old + 0.2*r
	} else {
		for len(c.ratio) >= maxCalibrations && len(c.order) > 0 {
			delete(c.ratio, c.order[0]) // the oldest (a pruned one costs nothing)
			c.order = c.order[1:]
		}
		c.order = append(c.order, model)
	}
	c.ratio[model] = r
}
