package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"llmodelrouter/internal/sse"

	"llmodelrouter/internal/rawjson"
)

// maxHeldBytes bounds the stream events held back while a split key may be
// forming (see splitGuard); beyond it the oldest are sent.
const maxHeldBytes = 64 << 10

// Deadlines for the client side of a request (vars for tests): a request
// body that stops arriving, and a client that stops reading.
var (
	bodyIdle  = 30 * time.Second
	writeIdle = 60 * time.Second
)

// deadlineReader extends a rolling read deadline before every read, so a
// client that stops sending its request body is cut off after bodyIdle
// without limiting how long a large, steadily arriving upload may take.
// A handler can also set until, a fixed deadline the rolling one never passes.
type deadlineReader struct {
	r     io.Reader
	rc    *http.ResponseController
	d     time.Duration
	until time.Time
}

func (d *deadlineReader) Read(p []byte) (int, error) {
	dl := time.Now().Add(d.d)
	if !d.until.IsZero() && d.until.Before(dl) {
		dl = d.until
	}
	d.rc.SetReadDeadline(dl)
	return d.r.Read(p)
}

// guardedBody is a request body under guardBodies' deadline.
type guardedBody struct {
	*deadlineReader
	io.Closer
}

// idleClock is an answer's upstream idle deadline: pushed out by data from
// the backend (data), and by exactly as long as writes to the client take
// (write), never by anything else. When its watchdog fires, the attempt is
// cancelled (errStalled). Used from the relaying goroutine only.
type idleClock struct {
	watchdog *time.Timer
	idle     time.Duration
	by       time.Time
}

func newIdleClock(idle time.Duration, cancel context.CancelCauseFunc) *idleClock {
	return &idleClock{watchdog: time.AfterFunc(idle, func() { cancel(errStalled) }), idle: idle, by: time.Now().Add(idle)}
}

// data notes bytes from the backend: a fresh idle period.
func (c *idleClock) data() {
	c.by = time.Now().Add(c.idle)
	c.watchdog.Reset(c.idle)
}

// write runs fn (a write or flush to the client) with the watchdog paused: a
// client that reads slowly (bounded by its own write deadline) mustn't look
// like a backend that stopped sending, and get it cooled down. The deadline
// moves by the time fn took, not to a fresh idle period: a heartbeat written
// out holds nothing off.
func (c *idleClock) write(fn func() error) error {
	c.watchdog.Stop()
	t0 := time.Now()
	defer func() {
		c.by = c.by.Add(time.Since(t0))
		c.watchdog.Reset(max(time.Until(c.by), 0))
	}()
	return fn()
}

func (c *idleClock) stop() { c.watchdog.Stop() }

// idleReader notes every successful read from an upstream body on its
// clock; when the clock's watchdog fires the blocked read returns.
type idleReader struct {
	r        io.Reader
	clock    *idleClock
	lastByte *atomic.Int64
}

func (ir *idleReader) Read(p []byte) (int, error) {
	n, err := ir.r.Read(p)
	if n > 0 {
		ir.clock.data()
		ir.lastByte.Store(time.Now().UnixNano())
	}
	return n, err
}

// relay copies the upstream response to the client. Streams are forwarded
// event by event with a flush after each, and token usage is captured on the
// way through. It returns how many content deltas were streamed, and whether
// the backend misbehaved (stalled or went down) so the caller can cool it down.
func (s *Server) relay(w http.ResponseWriter, resp *http.Response, rec *Record, injected, wantUsage bool, start time.Time, capture *bodyCapture, idle time.Duration, ctx context.Context, cancel context.CancelCauseFunc, lastByte *atomic.Int64, key string, cfg *Config, progress func()) (streamed int64, stalled bool) {
	defer resp.Body.Close()
	// key is the backend's credential: every error the client or the record
	// gets is masked with it. secret is what's masked in a successful answer:
	// nothing for a key too weak to tell from ordinary words (maskable). An
	// error answer is masked with the key itself.
	secret := maskable(key)
	if resp.StatusCode >= 400 {
		secret = key
	}
	progressed := func() { // the answer is really coming (see the half-open probe in proxy)
		if progress != nil {
			progress()
			progress = nil
		}
	}
	rec.Status = resp.StatusCode
	copyHeaders(w.Header(), resp.Header, key)
	// Writes and flushes are bounded by writeIdle each (writeDeadlines), and
	// nothing is armed while waiting for the backend.
	rc := http.NewResponseController(w)
	// A backend that stops sending (host frozen, GPU hung) would otherwise hold
	// the request open until TCP gives up, or forever.
	clock := newIdleClock(idle, cancel)
	defer clock.stop()
	body := &idleReader{r: resp.Body, clock: clock, lastByte: lastByte}
	// stallMsg explains a read that ended because of what cancelled it: the
	// message, its class (Record.Fail) and whether the backend is at fault.
	stallMsg := func(err error) (string, string, bool) {
		switch cause := context.Cause(ctx); {
		case errors.Is(cause, errStalled):
			return fmt.Sprintf("upstream stalled: no data for %s", idle), failStalled, true
		case errors.Is(cause, errBackendDown):
			return "upstream down: the backend stopped answering health checks mid-answer", failStalled, true
		case errors.Is(cause, errShutdown):
			return "router shutting down: the answer was cut off", failRouter, false
		case errors.Is(cause, errHeaderTimeout):
			// The header timer fired just as the answer started.
			return "upstream timeout: the answer started too late and was cut off", failHeaderTimeout, false
		case errors.Is(cause, errRequestLimit):
			return fmt.Sprintf("request time limit: the answer was cut off %ds into the request (max_request_seconds)", cfg.MaxRequestSecs), failTimeout, false
		case errors.Is(cause, errGenerationLimit):
			return fmt.Sprintf("generation time limit: the answer was cut off after %ds (max_generation_seconds)", cfg.MaxGenerationSecs), failTimeout, false
		case errors.Is(err, context.Canceled):
			return "client disconnected", failClientGone, false
		}
		return "", "", false
	}

	ctype := resp.Header.Get("Content-Type")
	evStream := isEventStream(ctype)
	if evStream && !streamShaped[rec.Endpoint] {
		rec.Stream = true // asked for another way (speech: stream_format "sse"): the record says what was relayed
	}
	want := rec.Stream
	if mediaStreams[rec.Endpoint] {
		want = rec.wantSSE // rec.Stream says what is relayed (set above), not what was asked
	}
	transcript := rec.Endpoint == "/audio/transcriptions" || rec.Endpoint == "/audio/translations"
	if transcript && want && !evStream && isJSONType(ctype) {
		// stream is ignored by some models (whisper-1, as documented):
		// their whole JSON transcription answers it, and is checked as one
		// below. Events where JSON was asked for are still refused.
		want = false
	}
	if resp.StatusCode < 300 && (streamShaped[rec.Endpoint] || mediaStreams[rec.Endpoint]) && evStream != want {
		// A success in the other representation than the one asked for (a
		// JSON answer to stream: true, or events to stream: false): the
		// client's SDK parses what it asked for and would fail or come up
		// empty. A protocol failure, like invalid JSON: not retried (the
		// work may be done), and the backend cools down. (The deferred close
		// of the body ends the attempt.) Media too: speech asked for as
		// events (stream_format "sse") or audio, images and transcriptions
		// with stream: true or not.
		got, want := "a JSON answer", "a stream"
		if evStream {
			got, want = "a stream", "a JSON answer"
		}
		rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
		rec.Error = maskText(fmt.Sprintf("upstream sent %s (%s) where %s was asked for", got, cmp.Or(mediaType(ctype), "no content type"), want), key)
		rec.Fail = failProtocol
		apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend answered in the wrong format: "+rec.Error+".")
		return 0, true
	}
	if resp.StatusCode < 300 && evStream && neverStreamed[rec.Endpoint] {
		// Events where only a JSON answer exists (an embedding, a
		// moderation, a ranking): nothing in them is checked as an answer,
		// and an SDK can't read them. Refused like invalid JSON.
		rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
		rec.Error = fmt.Sprintf("upstream sent a stream where %s only answers with JSON", rec.Endpoint)
		rec.Fail = failProtocol
		apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend answered in the wrong format: "+rec.Error+".")
		return 0, true
	}
	if !evStream || resp.StatusCode >= 400 {
		// An error is answered as JSON, the API's error shape, whatever the
		// backend labelled it: one sent as events is buffered like any other
		// (its error event read out below), not relayed as a stream.
		if resp.StatusCode < 300 && rec.Endpoint == "/audio/speech" && textualType(ctype) && !isJSONType(ctype) {
			// Speech is audio: a text body (an error page, a message) holds
			// none, and a client would save it as a sound file.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent text (%s) where speech audio was expected (HTTP %d)", mediaType(ctype), resp.StatusCode)
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no audio in it.")
			return 0, true
		}
		if resp.StatusCode < 300 && transcript && ctype != "" && !isJSONType(ctype) && (!rec.textOut || mediaType(ctype) == "text/html") {
			// A JSON transcription asked for (the default) answered with
			// something else, or any transcription with a web page: an
			// error page behind a 200, not a result. text, srt and vtt
			// asked for come as text.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent %s where a transcription was expected (HTTP %d)", mediaType(ctype), resp.StatusCode)
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no result in it.")
			return 0, true
		}
		var src io.Reader = body
		if resp.StatusCode < 300 && transcript && rec.textOut && ctype != "" && !isJSONType(ctype) && !textualType(ctype) {
			// text, srt or vtt asked for: a text answer. One labeled as an
			// image, audio or other file is something else (a misrouted
			// service); an unlabeled file type (octet-stream) passes only if
			// it starts as text does.
			var peek []byte
			if mediaType(ctype) == "application/octet-stream" {
				peek, _ = io.ReadAll(io.LimitReader(body, 4<<10))
				src = io.MultiReader(bytes.NewReader(peek), body)
			}
			if mediaType(ctype) != "application/octet-stream" || !looksLikeText(peek) {
				rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
				rec.Error = fmt.Sprintf("upstream sent %s where a text transcription was expected (HTTP %d)", mediaType(ctype), resp.StatusCode)
				rec.Fail = failProtocol
				apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no transcription in it.")
				return 0, true
			}
		}
		if ctype != "" && !isJSONType(ctype) && resp.StatusCode < 400 && !(jsonAnswers[rec.Endpoint] && resp.StatusCode < 300) {
			// Files and audio aren't checked further; their first bytes
			// are the progress (headers alone prove nothing: relayBinary).
			return s.relayBinary(w, rc, src, clock, rec, capture, stallMsg, textualType(ctype) || rec.textOut, secret, key, progressed)
		}
		// The answer is buffered whole, under max_response_mb and the
		// router's body budget (held until it has been written). cfg is the
		// request's own snapshot: one request never mixes two configs.
		maxResp := int64(cfg.MaxResponseMB) << 20
		buf := &budgetReader{r: io.LimitReader(body, maxResp+1), adm: &s.adm, limit: int64(cfg.MaxBufferedMB) << 20}
		defer buf.release()
		data, err := io.ReadAll(buf)
		if err == nil && int64(len(data)) <= maxResp {
			// Masking and reading usage and answer facts copy and decode the
			// body: reserved as a second copy for as long as the answer is held.
			parse := &hold{adm: &s.adm, limit: int64(cfg.MaxBufferedMB) << 20}
			defer parse.release()
			if !parse.grow(int64(len(data))) {
				err = errOverBudget
			}
		}
		if errors.Is(err, errOverBudget) {
			s.adm.rejected.Add(1)
			rec.Status, rec.Error, rec.TokensUnknown = http.StatusServiceUnavailable, "router body budget exhausted (max_buffered_mb) while buffering the answer", true
			rec.Fail = failRouter
			w.Header().Set("Retry-After", "2")
			apiError(w, http.StatusServiceUnavailable, "api_error", "router_overloaded", fmt.Sprintf(
				"The router is holding %d MB of request and response bodies (max_buffered_mb), so it couldn't buffer this answer. Retry shortly.", cfg.MaxBufferedMB))
			return 0, false
		}
		if (err != nil || int64(len(data)) > maxResp) && (rec.counts || paramEndpoints[rec.Endpoint] || tokenEndpoints[rec.Endpoint]) {
			// The backend did the work (it was answering), but the answer
			// and its usage were lost: uncounted, not a known zero (images
			// and transcriptions too, on a model with request_tokens).
			rec.TokensUnknown = true
		}
		if err == nil && int64(len(data)) > maxResp {
			rec.Status, rec.Error = http.StatusBadGateway, fmt.Sprintf("upstream answer larger than %d MB (max_response_mb)", cfg.MaxResponseMB)
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_response_too_large", "The backend's answer is too large to relay ("+rec.Error+").")
			return 0, false
		}
		if err != nil {
			msg, fail, bad := stallMsg(err)
			if msg == "" {
				// The backend itself broke off the answer (not the client, a
				// router limit or shutdown): a failure like a stall, which
				// cools it down, or every request would keep failing on it.
				msg, fail, bad = "reading upstream: "+upstreamErr(rec.errMode, err, key), failTransport, true
			}
			status, code := http.StatusBadGateway, "upstream_read_failed"
			switch {
			case errors.Is(context.Cause(ctx), errRequestLimit):
				status, code = http.StatusGatewayTimeout, "request_timeout"
			case errors.Is(context.Cause(ctx), errGenerationLimit):
				status, code = http.StatusGatewayTimeout, "generation_timeout"
			case errors.Is(context.Cause(ctx), errShutdown):
				status, code = http.StatusServiceUnavailable, "router_shutting_down"
			case msg == "client disconnected":
				status = 499 // the client left, not a gateway failure (as before headers)
			}
			rec.Status, rec.Error = status, maskText(msg, key)
			rec.Fail = fail
			apiError(w, status, "api_error", code, rec.Error)
			return 0, bad
		}
		if evStream && resp.StatusCode >= 400 {
			// An error sent as events: its first event with an error object
			// is the error, as JSON, before it is masked and captured (as
			// JSON, so masking reads its strings: one in raw event framing
			// is masked only byte by byte).
			if env := sseErrorEnvelope(data); env != nil {
				data = env
			}
		}
		if maskBreaksJSON(data, secret) || maskBreaksBuffered(data, secret, rec.jsonOut) {
			// The key inside JSON the client parses: masking would hand it
			// broken arguments or JSON-mode content. Not relayed.
			rec.Masked++
			rec.Status, rec.Error, rec.TokensUnknown = http.StatusBadGateway, "upstream sent the backend's credential in structured output (tool-call arguments or JSON); the answer wasn't relayed", true
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_credential_in_output", "The backend's answer contained its credential inside structured output; it wasn't passed on.")
			return 0, false
		}
		data = maskSecret(data, secret)
		if capture != nil {
			capture.whole(data)
		}
		if resp.StatusCode < 400 && (isJSONType(ctype) || (jsonAnswers[rec.Endpoint] && resp.StatusCode < 300)) && !validAnswer(data, rec.Endpoint, resp.StatusCode) {
			// The backend says JSON but sent something else (a crashed worker,
			// a proxy error page), or an endpoint that only answers with a JSON
			// object sent HTML, text or a bare null: a protocol failure, not an
			// answer. The work may have been done, so it isn't retried; the
			// backend cools down.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent invalid JSON (HTTP %d, %s, %d bytes)", resp.StatusCode, cmp.Or(mediaType(ctype), "no content type"), len(data))
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer wasn't valid JSON.")
			return 0, true
		}
		if msg, ok := errorEnvelope(data); ok && resp.StatusCode < 300 && inferenceEndpoints[rec.Endpoint] {
			// A success status around an error body: some servers report a
			// failed generation this way. It's an upstream error, not an
			// answer (the client couldn't use it as one). Every inference
			// endpoint (audio too: a JSON body there is an answer or this),
			// not only those that always answer JSON.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = "upstream error (HTTP 200): " + errDetail(cfg.ErrorDetail, safeSummary(msg, key))
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_error", "The backend answered with an error instead of a result.")
			return 0, true
		}
		if resp.StatusCode < 300 && rec.Endpoint == "/audio/speech" && (isJSONType(ctype) || (ctype == "" && !untypedAudio(data))) {
			// Speech is audio (or its events, stream_format "sse"): a JSON
			// success body ({}, an object of anything) holds none, labeled
			// JSON or not labeled at all; nor do no bytes.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent JSON where speech audio was expected (HTTP %d, %d bytes)", resp.StatusCode, len(data))
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no audio in it.")
			return 0, true
		}
		if resp.StatusCode < 300 && transcript && rec.textOut && !looksLikeText(data[:min(len(data), 4<<10)]) {
			// An unlabeled answer to a text transcription: text, or nothing.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent binary data where a text transcription was expected (HTTP %d, %d bytes)", resp.StatusCode, len(data))
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no transcription in it.")
			return 0, true
		}
		if resp.StatusCode < 300 && transcript && !rec.textOut && !transcriptOK(data) {
			// A JSON transcription is an object with its text (empty for
			// silence; verbose and diarized forms have it too): {}, null or a
			// text that isn't a string is no result.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent a transcription without its text (HTTP %d, %d bytes)", resp.StatusCode, len(data))
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no result in it.")
			return 0, true
		}
		if resp.StatusCode < 300 && jsonAnswers[rec.Endpoint] && !answerShapeWant(data, rec.Endpoint, rec.base64Embed, rec.answerWant()) {
			// Valid JSON without the result an SDK reads ({}, choices that
			// aren't a list): unusable, like invalid JSON.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent an answer without its result (HTTP %d, %d bytes)", resp.StatusCode, len(data))
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no result in it.")
			return 0, true
		}
		if (rec.Endpoint == "/chat/completions" || rec.Endpoint == "/completions") && resp.StatusCode < 300 && !hasChoices(rawjson.Obj(data, "choices")) {
			// No choice at all: nothing generated, whatever the status (before which it was relayed as a partial 200 and
			// counted as a success, ending a refused credential's cooldown).
			// Unusable, like an answer without its result.
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = fmt.Sprintf("upstream sent no choices (HTTP %d, %d bytes)", resp.StatusCode, len(data))
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no choices in it.")
			return 0, true
		}
		if (rec.Endpoint == "/chat/completions" || rec.Endpoint == "/completions") && resp.StatusCode < 300 && rec.wantChoices > 0 {
			// As many choices as asked for (n): more, one index twice, or one
			// outside the choices asked for is a broken answer; fewer but some
			// (an engine that ignores n) is relayed but partial.
			got, bad := choiceCount(data, rec.wantChoices)
			if got > rec.wantChoices || bad {
				rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
				rec.Error = fmt.Sprintf("upstream sent %d choices for %d asked (or one index twice, missing, or outside 0-%d)", got, rec.wantChoices, rec.wantChoices-1)
				rec.Fail = failProtocol
				apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had the wrong number of choices.")
				return 0, true
			}
			if got < rec.wantChoices {
				// Relayed (the work is done, and replaying it would
				// repeat it), but not counted as a whole answer: the record
				// and metrics say partial, and so does a header the client
				// can check.
				rec.MissingChoices = rec.wantChoices - got
				rec.Fail = failPartial
				w.Header().Set("X-LLModelRouter-Partial", fmt.Sprintf("choices %d/%d", got, rec.wantChoices))
			}
		}
		if (rec.Endpoint == "/chat/completions" || rec.Endpoint == "/completions") && resp.StatusCode < 300 {
			// A choice whose finish_reason is null, the value of a stream's
			// chunks before the end, or that has none (unless the backend sets lenient_finish: an engine that
			// never sends one): the backend didn't say this answer is whole.
			// Relayed (the work is done) but partial, as with fewer choices.
			// A stream is different: its [DONE] says it ended.
			null, missing := unfinishedChoice(data)
			if null {
				rec.NullFinish = true
				rec.Fail = failPartial
				w.Header().Add("X-LLModelRouter-Partial", "finish_reason null")
			}
			if missing && !rec.lenientFinish {
				rec.MissingFinish = true
				rec.Fail = failPartial
				w.Header().Add("X-LLModelRouter-Partial", "finish_reason missing")
			}
		}
		if strings.HasPrefix(rec.Endpoint, "/images/") && resp.StatusCode < 300 && rec.wantChoices > 0 {
			// As many images as asked for (n), as with choices: more is a
			// broken answer; fewer (an engine that ignores n) is relayed
			// (never made again elsewhere) but partial, and request_tokens
			// charges the images delivered (rec.results).
			got, _, _ := rawjson.ArrayLen(rawjson.Obj(data, "data"), maxChoices+1)
			if got > rec.wantChoices {
				rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
				rec.Error = fmt.Sprintf("upstream sent %d images for %d asked", got, rec.wantChoices)
				rec.Fail = failProtocol
				apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had the wrong number of images.")
				return 0, true
			}
			rec.results = got
			if got < rec.wantChoices {
				rec.MissingChoices = rec.wantChoices - got
				rec.Fail = failPartial
				w.Header().Set("X-LLModelRouter-Partial", fmt.Sprintf("images %d/%d", got, rec.wantChoices))
			}
		}
		if rec.Endpoint == "/rerank" && resp.StatusCode < 300 && rec.want.docs > 0 {
			// One result per document, or top_n of them: fewer (an engine
			// filtering by score, or one that lost some) is relayed, as fewer
			// choices are, but partial (answerShape refused more).
			want := rec.want.docs
			if rec.want.topN > 0 {
				want = min(want, rec.want.topN)
			}
			results := data
			if v := bytes.TrimSpace(data); len(v) == 0 || v[0] != '[' {
				results = rawjson.Obj(data, "results")
			}
			if got, _, _ := rawjson.ArrayLen(results, 1<<20); got < want {
				rec.MissingChoices = want - got
				rec.Fail = failPartial
				w.Header().Set("X-LLModelRouter-Partial", fmt.Sprintf("results %d/%d", got, want))
			}
		}
		if rec.Endpoint == "/responses" && resp.StatusCode < 300 {
			s.owners.recordResponse(data, rec.stateDomain, rec.KeyID, &rec.convTurn)
			// A Responses object can report its own failure with a 200
			// (status "failed"): relayed as it is, a valid answer the client
			// reads, but recorded (and counted against the backend) as the
			// failed generation it is.
			// The status is compared decoded, as answerShape and a client's SDK
			// read it: "\u0066ailed" is "failed" too.
			var status string
			if st, ok := rawjson.Field(data, "status"); ok {
				json.Unmarshal(st, &status)
			}
			switch status {
			case "queued", "in_progress":
				// Not finished: the backend went on in the background, which
				// the router refuses (it can't track, fetch or cancel such a
				// response), and the slot this request held would be given
				// back while the work goes on. A protocol failure.
				rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
				rec.Error = maskText(fmt.Sprintf("upstream sent an unfinished response (status %q) to a foreground request", status), key)
				rec.Fail = failProtocol
				apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response",
					"The backend answered with a response that isn't finished yet; background responses aren't supported through the router.")
				return 0, true
			case "cancelled":
				// Nobody here asked to cancel it: not an answer, though not
				// the backend misbehaving either.
				rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
				rec.Error = "upstream cancelled the response"
				rec.Fail = failProtocol
				apiError(w, http.StatusBadGateway, "api_error", "upstream_cancelled", "The backend cancelled the response before it finished.")
				return 0, false
			}
			if status == "failed" {
				errRaw, _ := rawjson.Field(data, "error")
				msg := "the response failed"
				if len(errRaw) > 0 && !rawjson.IsNull(errRaw) {
					msg = cmp.Or(errorMessage(errRaw), msg)
				}
				rec.Error = "upstream error: " + errDetail(cfg.ErrorDetail, safeSummary(msg, key))
				rec.Fail = failUpstream
				rec.inband = errorKind(errRaw)
			}
		}
		if paramEndpoints[rec.Endpoint] && resp.StatusCode < 300 && rec.Error == "" {
			// A choice the engine ended with "error" or "abort" is a failed
			// generation, whatever the status said: relayed as it is (the
			// client sees the reason), recorded as the failure it is.
			if r := failedChoice(data); r != "" {
				rec.Error, rec.inband = failedFinishError(r)
				rec.Fail = failUpstream
			}
		}
		if resp.StatusCode < 400 {
			if rec.inband == "" && rec.Error == "" {
				progressed() // a failed generation isn't progress for a probe
			}
			if e, ok := bufferedUsage(data); ok {
				rec.UsageUnreadable = e.bad
				if u := e.usageFor(rec.Endpoint, false); u != nil {
					u.apply(rec)
				}
				e.cacheTimings(rec)
			}
			if rec.TotalTokens == 0 && (paramEndpoints[rec.Endpoint] || tokenEndpoints[rec.Endpoint]) {
				// The answer was generated but not counted (no usage, an
				// empty one, or one that couldn't be read): say so, and
				// estimate it, rather than record a known zero.
				rec.TokensUnknown = true
			}
			rec.Finish = parseFinish(data)
			if paramEndpoints[rec.Endpoint] {
				n := max(int64(answerFactsAt(data, rec.Endpoint, rec))-rec.echoChars, 0) // an echoed prompt isn't output
				if rec.TokensUnknown && (rec.outputUnknown || rec.CompletionTokens == 0) {
					// Count the answer at ~4 characters a token rather than
					// nothing, so quotas see it; the caller adds the prompt.
					rec.CompletionTokens, rec.Estimated = (n+3)/4, true
				}
			}
		} else {
			rec.Error = errDetail(cfg.ErrorDetail, upstreamErrorText(data))
			rec.Fail = failUpstream
			// What the backend says went wrong reaches the client without
			// where: URLs, IP addresses and the configured backends' host
			// names read "backend", as on /v1/me (before, a
			// backend's internal addresses in its error text reached every
			// key holder). The record and the request log keep it as sent;
			// so does the admin playground.
			if !rec.rawErrors {
				data = scrubErrorBody(data, configHosts(cfg))
			}
			if !rawjson.IsObject(data) || !openAIErrorBody(data) {
				// An error page (HTML from a proxy, a stack trace, plain text)
				// or another server's JSON error ({"detail": ...}, vLLM's
				// {"object": "error", "message": ...}): the client gets the
				// API's error shape with the same status. A JSON error's own
				// message, type and code are kept; a page isn't shown. The
				// record keeps what error_detail allows.
				for _, h := range []string{"Content-Type", "Content-Disposition", "Content-Language", "Content-Length"} {
					w.Header().Del(h)
				}
				msg, typ, code := fmt.Sprintf("The backend answered HTTP %d without a JSON error.", resp.StatusCode), "api_error", "upstream_error"
				if rawjson.IsObject(data) {
					var e struct {
						Message, Detail json.RawMessage
						Type, Code      json.RawMessage
					}
					json.Unmarshal(data, &e)
					var str string
					if json.Unmarshal(e.Message, &str) == nil && str != "" || json.Unmarshal(e.Detail, &str) == nil && str != "" {
						msg = truncate(str, 2000)
					} else {
						msg = fmt.Sprintf("The backend answered HTTP %d.", resp.StatusCode)
					}
					if json.Unmarshal(e.Type, &str) == nil && str != "" {
						typ = truncate(str, 100)
					}
					if json.Unmarshal(e.Code, &str) == nil && str != "" {
						code = truncate(str, 100)
					}
				}
				apiError(w, resp.StatusCode, typ, code, msg)
				return 0, false
			}
			// The backend's own API error, relayed as it is: JSON, whatever
			// it was labelled (an error sent as events was read out above).
			w.Header().Del("Content-Disposition")
			w.Header().Del("Content-Language")
			w.Header().Set("Content-Type", "application/json")
		}
		if jsonAnswers[rec.Endpoint] && resp.StatusCode < 300 && !strings.EqualFold(mediaType(ctype), "application/json") {
			// A JSON answer (checked above) labelled text/html or
			// octet-stream: strict clients go by the label.
			w.Header().Set("Content-Type", "application/json")
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(resp.StatusCode)
		if _, err := w.Write(data); err != nil && rec.Error == "" {
			rec.Error = "client disconnected" // generated (and counted) but not delivered
			rec.Fail = failClientGone
		}
		return 0, false
	}

	s.streams.Add(1)
	defer s.streams.Add(-1)
	w.Header().Del("Content-Length")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	// A client slow to take the headers is the client's time, not the
	// backend's silence: the idle clock is paused as for every later write.
	if err := clock.write(func() error {
		w.WriteHeader(resp.StatusCode)
		return rc.Flush()
	}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		rec.Error = "client disconnected" // like a later write that fails: the caller ends the attempt
		rec.Fail = failClientGone
		return 0, false
	}

	// Bytes of a data line hold off the idle watchdog as they arrive, not
	// only once the line is complete (a large event may trickle in).
	br := bufio.NewReaderSize(sse.NewLines(resp.Body, func() {
		clock.data()
		lastByte.Store(time.Now().UnixNano()) // watchDown's "quiet" clock: the same progress
	}), 32<<10)
	firstLine := true
	var ev []byte
	evHold := &hold{adm: &s.adm, limit: int64(cfg.MaxBufferedMB) << 20}   // the event being assembled (its capacity)
	lineHold := &hold{adm: &s.adm, limit: int64(cfg.MaxBufferedMB) << 20} // the line just read
	defer evHold.release()
	defer lineHold.release()
	first := true
	// obs.done: the answer is complete (every choice finished, a terminal
	// Responses event, usage or [DONE]). Many clients hang up right after the
	// final chunk without waiting for [DONE]; that is not an error.
	obs := streamObserver{expect: rec.choices, endpoint: rec.Endpoint}
	var tally answerTally
	// Without usage from the backend, the answer is estimated from what was
	// generated: ~4 bytes a token, or one token per content event if that's
	// more (engines send about one each). Counting events alone undercounts
	// a backend that sends big chunks.
	var streamedBytes int64
	// finalBytes: what a Responses stream's terminal event says was
	// generated (its response's output). A stream that sends it without the
	// deltas (or only some) is estimated from it, never from the deltas
	// alone; the larger counts, so text both carry isn't counted twice.
	var finalBytes int64
	defer func() {
		streamedBytes = max(streamedBytes, finalBytes)
		if rec.echoChars > 0 {
			// The echoed prompt streamed too (as text and as events): only
			// what follows it was generated.
			streamedBytes = max(streamedBytes-rec.echoChars, 0)
			streamed = 0
		}
		streamed = max(streamed, (streamedBytes+3)/4)
	}()
	if paramEndpoints[rec.Endpoint] {
		defer func() {
			if obs.done && rec.Status < 400 && rec.Error == "" {
				tally.apply(rec)
			}
		}()
	}
	badEvent, credEvent := false, false
	heldLost := false // credEvent because held tool-call pieces had to be dropped
	// lost: output the client needed (content, or the event that completed
	// the answer) couldn't be written to it. The answer may be complete
	// upstream (obs.done) and still not delivered: a client_gone, not a
	// success (before, a final chunk carrying both content
	// and finish_reason that failed to write was recorded as a success).
	lost := false
	guard := newSplitGuard(secret)
	if guard != nil {
		guard.jsonOut = rec.jsonOut
	}
	pendHold := &hold{adm: &s.adm, limit: int64(cfg.MaxBufferedMB) << 20} // events the guard holds back
	defer pendHold.release()
	// writeOut sends to the client with the upstream idle watchdog paused.
	writeOut := func(b []byte, flush bool) error {
		return clock.write(func() error {
			if _, err := w.Write(b); err != nil {
				return err
			}
			if flush {
				return rc.Flush()
			}
			return nil
		})
	}
	// sendDone writes the [DONE] a backend didn't send. The answer was
	// complete, and clients often hang up before it, so not getting it there
	// is no failure: the record notes it (before, a failed
	// write or flush went unnoticed).
	sendDone := func() {
		if err := writeOut([]byte("data: [DONE]\n\n"), true); err != nil {
			rec.Applied = strings.TrimPrefix(rec.Applied+", [DONE] not delivered", ", ")
		}
	}
	// send passes one event on to the client (and the request log, which
	// keeps what the client got).
	send := func(p []byte) bool {
		if capture != nil {
			capture.event(p)
		}
		if err := writeOut(p, true); err != nil {
			return false
		}
		if first {
			rec.FirstByteMs, first = max(1, time.Since(start).Milliseconds()), false
		}
		return true
	}
	// release sends what the guard lets go: every held event once all is
	// set, and the oldest past what may be held (its count and bytes, or the
	// body budget).
	release := func(all bool) bool {
		for {
			p := guard.next(all || guard.full() || !pendHold.set(guard.queued))
			if p == nil {
				break
			}
			if !send(p) {
				lost = true // the guard holds only events with text
				return false
			}
			if guard.gen && rec.TTFTMs == 0 {
				rec.TTFTMs = max(1, time.Since(start).Milliseconds())
			}
		}
		pendHold.set(guard.queued) // shrinking: always fits
		return true
	}
	emit := func() bool {
		if len(ev) == 0 {
			return true
		}
		// Bytes are budgeted, but decoding (masking, the observer) builds
		// structures many times larger: an event of more JSON values than
		// any real chunk has is refused before anything decodes it.
		if data, _ := sse.Data(ev); rawjson.CountValues(data, maxEventValues) > maxEventValues {
			badEvent = true
			return false
		}
		if d, ok := sse.Data(ev); ok && (maskBreaksJSON(bytes.TrimSpace(d), secret) || maskBreaksStream(bytes.TrimSpace(d), secret, rec.jsonOut)) {
			// The key inside JSON the client parses (tool arguments,
			// JSON-mode text, whole or a fragment of it): masking it would
			// corrupt that JSON. End the answer instead, as a key split
			// across tool-call pieces does.
			rec.Masked++
			credEvent = true
			return false
		}
		var scrubbed []byte // an in-band error's data without its addresses, for the client
		if d, ok := sse.Data(ev); ok && errorEvent(bytes.TrimSpace(d)) {
			// An error the backend reports in-band: masked like any error,
			// and the client's copy without its addresses, as a buffered
			// error (principal audit, M1). The record
			// keeps it as sent; so does the admin playground.
			if t := bytes.TrimSpace(d); !rec.rawErrors {
				if clean := scrubErrorBody(t, configHosts(cfg)); !bytes.Equal(clean, t) {
					scrubbed = clean
				}
			}
			ev = maskEvent(ev, key)
		} else {
			ev = maskEvent(ev, secret)
		}
		// Count what this event generated unless the stream had already
		// ended for good. ("done" alone isn't final: with n > 1 a choice can
		// start after the others finished, and its text must still count.)
		wasOver, wasDone := obs.terminal || obs.usageEnd, obs.done
		before, beforeBytes, invalid := obs.content, obs.bytes, obs.invalid
		obs.event(ev)
		if scrubbed != nil {
			ev = maskEvent(withEventData(ev, scrubbed), key)
		}
		// The backend's time to first token: the first event carrying
		// generated text, reasoning or a tool call, not the role-only chunk
		// some servers send before the prompt is even processed. Taken as
		// it arrives, before the guard holds it or the client is written to
		// (a slow client isn't the backend's time, it was
		// after the write): ttft_ms is when the client got it.
		if rec.UpstreamTTFTMs == 0 && obs.content > 0 {
			rec.UpstreamTTFTMs = max(1, time.Since(start).Milliseconds())
		}
		if strings.HasPrefix(rec.Endpoint, "/images/") {
			rec.results = obs.images // request_tokens charges the images delivered
		}
		if obs.invalid > invalid {
			// Not JSON: a broken backend (or proxy) in the middle of the
			// stream. It isn't passed on; the caller ends the stream with an
			// in-band error and the backend cools down.
			badEvent = true
			return false
		}
		if !wasOver {
			streamed += obs.content - before
			streamedBytes += obs.bytes - beforeBytes
			tally.event(ev)
		}
		if rec.Endpoint == "/responses" {
			// The stored response (conversation, items) this stream creates
			// belongs to this key (see stateOwners). The type is decoded, so
			// "response.\u0063reated" counts like the observer reads it.
			if data, ok := sse.Data(ev); ok {
				data = bytes.TrimSpace(data)
				var typ string
				if v, ok := rawjson.Field(data, "type"); ok && json.Unmarshal(v, &typ) == nil {
					switch typ {
					case "response.created", "response.in_progress", "response.completed", "response.incomplete", "response.failed":
						s.owners.recordResponse(rawjson.Obj(data, "response"), rec.stateDomain, rec.KeyID, &rec.convTurn)
						if typ == "response.completed" || typ == "response.incomplete" {
							var scratch Record // its facts only: the stream's own are tallied from its events
							finalBytes = max(finalBytes, int64(answerFactsAt(rawjson.Obj(data, "response"), "/responses", &scratch)))
						}
					case "response.output_item.added", "response.output_item.done":
						// An item's id reaches the client here first: it's
						// recorded before the event is sent on (below).
						if id, ok := rawjson.String(rawjson.Obj(data, "item"), "id"); ok {
							s.owners.add(rec.stateDomain, id, rec.KeyID)
						}
					}
				}
			}
		}
		if obs.errMsg != "" && rec.Error == "" {
			rec.Error = "upstream error: " + errDetail(cfg.ErrorDetail, obs.errMsg)
			rec.Fail = failUpstream
			rec.inband = obs.errKind
		}
		if obs.failFinish != "" && rec.Error == "" {
			rec.Error, rec.inband = failedFinishError(obs.failFinish)
			rec.Fail = failUpstream
		}
		if rec.Finish == "" && obs.finish != "" {
			rec.Finish = obs.finish
		}
		drop := false
		// The byte test is only a shortcut: a key may be written escaped
		// ("usage" is "usage" to a decoder, and to rawjson.Obj), so an
		// event with any \u escape is inspected too.
		if bytes.Contains(ev, []byte(`"usage"`)) || bytes.Contains(ev, []byte(`"timings"`)) || bytes.Contains(ev, []byte(`\u`)) {
			drop = inspectEvent(ev, rec, injected)
		}
		if obs.terminal && !obs.done && doneMarker(ev) {
			// [DONE] before every choice asked for finished: the caller ends
			// the stream with an upstream_incomplete error instead. Sent
			// first, [DONE] would let clients (which stop reading there) take
			// the partial answer for a whole one.
			drop = true
		}
		held := false // the guard took the event: it goes out when the guard lets it
		if !drop && guard != nil {
			// A key split over several events: every event waits until
			// enough text has followed it (whatever that text says), and
			// those still waiting are dropped if a key completes.
			data, _ := sse.Data(ev)
			// What would be dropped with this event: whether any of it is a
			// tool call's piece (check discards the held events on a cut).
			evLossy := structuredIn(ev)
			lossy := guard.lossy > 0 || evLossy
			// In a JSON-mode answer any text dropped breaks the JSON: as
			// lossy as a tool call's piece.
			jsonLoss := rec.jsonOut && (len(guard.queue) > 0 || len(eventTexts(bytes.TrimSpace(data))) > 0)
			lossy = lossy || jsonLoss
			_, cut := guard.check(bytes.TrimSpace(data))
			drop = true
			if cut {
				rec.Masked = guard.masked
				pendHold.release()
				if guard.overflow || structured(guard.cutIn) || lossy {
					heldLost = lossy && !structured(guard.cutIn)
					// Tool-call arguments with a piece missing would reach the
					// client as broken JSON: end the answer instead.
					credEvent = true
					return false
				}
			} else {
				guard.push(bytes.Clone(ev), evLossy, obs.content > before)
				held = true
				// At the stream's end nothing more is held.
				if !release(obs.terminal || obs.usageEnd) {
					return false
				}
			}
		}
		if !drop && !send(ev) {
			// A [DONE], usage chunk or comment after a delivered answer is
			// no loss; content, or the event that completed the answer, is.
			lost = lost || obs.content > before || (obs.done && !wasDone && !doneMarker(ev))
			return false
		}
		// Time to first token, as the client got it: the first event with
		// generated output written out (one the guard held is timed in
		// release, when it goes).
		if !drop && rec.TTFTMs == 0 && obs.content > before {
			rec.TTFTMs = max(1, time.Since(start).Milliseconds())
		}
		if !drop || held {
			// A probe passes on real progress only: generated output, or an
			// answer that completed. Not a comment (a heartbeat comes from a
			// frontend whose worker may be stuck), a role-only chunk (sent
			// before the prompt is processed) or an error event. Output the
			// guard still holds is the backend's progress all the same.
			// Nor a choice ended "error" or "abort": the generation failed
			// (it counted as completed, so a failing worker's
			// probe ended its cooldown: principal audit, H8).
			if obs.errMsg == "" && obs.failFinish == "" && (obs.content > 0 || (obs.done && !doneMarker(ev))) {
				progressed()
			}
		}
		// A buffer that grew for a big event is dropped, not kept for the
		// rest of the stream: an idle stream holds little, and what it
		// holds is what's reserved.
		if cap(ev) > 64<<10 {
			ev = nil
		} else {
			ev = ev[:0]
		}
		evHold.set(int64(cap(ev)))
		return true
	}
	// flushHeld sends what the guard still holds, unchanged: when a whole
	// answer's stream ends without another event (the backend closed it, or
	// never sent [DONE]), or before an in-band error ends it.
	flushHeld := func() {
		if guard != nil && len(guard.queue) > 0 {
			release(true)
		}
	}
	inband := func(code string) {
		flushHeld()
		// Tell the client in-band; OpenAI SDKs raise on an "error" event.
		// (Masked here too: no error text reaches the client raw.)
		rec.Error = maskText(rec.Error, key)
		if rec.Endpoint == "/responses" {
			// A Responses stream's own error event: typed, and numbered
			// after the last event the backend sent.
			msg, _ := json.Marshal(map[string]any{"type": "error", "code": code, "message": rec.Error, "param": nil, "sequence_number": obs.seq + 1})
			fmt.Fprintf(w, "event: error\ndata: %s\n\n", msg)
		} else {
			msg, _ := json.Marshal(map[string]any{"error": map[string]any{"message": rec.Error, "type": "api_error", "code": code}})
			fmt.Fprintf(w, "data: %s\n\n", msg)
		}
		rc.Flush()
	}
	// emitFailed ends the stream after emit refused an event: a credential
	// in tool arguments, an invalid event, or a client that stopped reading.
	emitFailed := func() (int64, bool) {
		switch {
		case credEvent && guard != nil && guard.wide:
			cancel(errInvalidEvent)
			rec.Error = fmt.Sprintf("upstream sent an object delta of more than %d fields, too many to check for the backend's credential; the answer was ended", maxDeltaFields)
			rec.Fail = failProtocol
			inband("upstream_credential_in_output")
			return streamed, false
		case credEvent && guard != nil && guard.longID:
			cancel(errInvalidEvent)
			rec.Error = fmt.Sprintf("upstream sent a stream event whose type, item_id or segment_id is longer than %d bytes; the answer was ended", maxIdentity)
			rec.Fail = failProtocol
			inband("upstream_invalid_event")
			return streamed, false
		case credEvent && guard != nil && guard.decFull:
			cancel(errInvalidEvent)
			rec.Error = fmt.Sprintf("upstream sent more than %d structured text streams (tool-call arguments, JSON), more than the credential check can follow; the answer was ended", maxDecoders)
			rec.Fail = failProtocol
			inband("upstream_invalid_event")
			return streamed, false
		case credEvent && guard != nil && guard.overflow:
			cancel(errInvalidEvent)
			rec.Error = fmt.Sprintf("upstream opened more than %d text streams ending like the backend's credential; the answer was ended", maxGuardStreams)
			rec.Fail = failProtocol
			inband("upstream_credential_in_output")
			return streamed, false
		case credEvent && heldLost && rec.jsonOut:
			cancel(errInvalidEvent)
			rec.Error = "upstream output that may hold the backend's credential had to be dropped from a JSON-mode answer; the answer was ended (dropping part of it would corrupt the JSON)"
			rec.Fail = failProtocol
			inband("upstream_credential_in_output")
			return streamed, false
		case credEvent && heldLost:
			cancel(errInvalidEvent)
			rec.Error = "upstream output that may hold the backend's credential was held back together with tool-call pieces; the answer was ended (dropping only part of a tool call would corrupt it)"
			rec.Fail = failProtocol
			inband("upstream_credential_in_output")
			return streamed, false
		case credEvent:
			cancel(errInvalidEvent)
			rec.Error = "upstream sent the backend's credential in structured output (tool-call arguments or JSON); the answer was ended"
			rec.Fail = failProtocol
			inband("upstream_credential_in_output")
			return streamed, false
		case badEvent:
			cancel(errInvalidEvent)
			rec.Error = cmp.Or(obs.why, "upstream sent an invalid SSE event (not JSON, or known fields of the wrong type)")
			rec.Fail = failProtocol
			inband("upstream_invalid_event")
			return streamed, true
		}
		if !obs.done || lost {
			rec.Error = "client disconnected"
			rec.Fail = failClientGone
		}
		return streamed, false
	}
	// undelivered records a complete answer whose held output couldn't be
	// written at its end (flushHeld): the client is gone.
	undelivered := func() {
		if lost && rec.Error == "" {
			rec.Error = "client disconnected"
			rec.Fail = failClientGone
		}
	}
	var doneWait *time.Timer // set once the answer is complete without [DONE]
	awaitingUsage := false   // doneWait is the longer wait for a usage chunk asked for
	defer func() {
		if doneWait != nil {
			doneWait.Stop()
		}
	}()
	for {
		lineHold.release() // the previous line has been copied into ev
		line, err := sse.ReadLine(br, maxSSEEvent, lineHold.reserve)
		if firstLine && len(line) > 0 {
			line, firstLine = bytes.TrimPrefix(line, sse.BOM), false
		}
		if errors.Is(err, errOverBudget) {
			cancel(errOverBudget)
			s.adm.rejected.Add(1)
			rec.Error = "router body budget exhausted (max_buffered_mb) mid-stream"
			rec.Fail = failRouter
			inband("router_overloaded")
			return streamed, false
		}
		if len(line) > 0 && sse.IsDataLine(line) {
			// Comments (": keep-alive") and metadata lines (event: ping)
			// prove the connection, not progress: they hold off neither the
			// idle watchdog nor, watchDown's quiet clock.
			lastByte.Store(time.Now().UnixNano())
			clock.data()
		}
		if (err == nil || errors.Is(err, io.EOF)) && len(ev)+len(line) > maxSSEEvent {
			// A last line at EOF joins its event too (and is passed on if
			// the event is whole, below): the whole of it must fit.
			err = sse.ErrEventTooLarge
		}
		if errors.Is(err, sse.ErrEventTooLarge) {
			cancel(err)
			rec.Error = fmt.Sprintf("upstream sent an SSE event larger than %d MB", maxSSEEvent>>20)
			rec.Fail = failProtocol
			inband("upstream_event_too_large")
			return streamed, true
		}
		if need := len(ev) + len(line); len(line) > 0 && need > cap(ev) {
			// Grown by hand, so the capacity held is exactly what's reserved.
			c := max(need, min(max(2*cap(ev), 4<<10), maxSSEEvent))
			if !evHold.set(int64(c)) {
				cancel(errOverBudget)
				s.adm.rejected.Add(1)
				rec.Error = "router body budget exhausted (max_buffered_mb) mid-stream"
				rec.Fail = failRouter
				inband("router_overloaded")
				return streamed, false
			}
			ev = append(make([]byte, 0, c), ev...)
		}
		if len(line) > 0 {
			ev = append(ev, line...)
			if len(bytes.TrimRight(line, "\r\n")) == 0 {
				if !emit() {
					return emitFailed()
				}
				if obs.terminal {
					// [DONE] or a terminal event: the stream is over even if the
					// backend keeps the connection open, so free the slot now.
					if !obs.done && rec.Error == "" && !partialImages(&obs, rec) {
						// ...but not every choice asked for came: an incomplete
						// answer, said so in-band like a stream cut short.
						rec.Error = "upstream ended the stream before finishing"
						rec.Fail = failProtocol
						inband("upstream_incomplete")
						return streamed, true
					}
					return
				}
				if (obs.usageEnd || (obs.done && obs.allFinished())) && doneWait == nil {
					// Every choice finished (and maybe the usage chunk came):
					// the answer is complete. Usage and [DONE] normally follow
					// at once; if they don't, the router ends the stream
					// itself instead of holding the slot until the backend
					// closes or idles out. A usage chunk the stream asked for
					// gets longer (a backend may count before sending it):
					// it is what the client, and the quota, are billed by.
					grace := doneGrace
					if awaitingUsage = wantUsage && !obs.usageEnd; awaitingUsage {
						grace = usageGrace
					}
					doneWait = time.AfterFunc(grace, func() { cancel(errStreamDone) })
				} else if awaitingUsage && obs.usageEnd {
					// It came: only [DONE] is left.
					awaitingUsage = false
					doneWait.Stop()
					doneWait = time.AfterFunc(doneGrace, func() { cancel(errStreamDone) })
				}
			}
		}
		if err != nil && errors.Is(context.Cause(ctx), errStreamDone) {
			if awaitingUsage {
				// Complete, but uncounted by the backend: estimated instead.
				rec.Applied = strings.TrimPrefix(rec.Applied+", usage chunk not received", ", ")
			}
			flushHeld()
			undelivered()
			sendDone() // what the backend didn't send
			return streamed, false
		}
		if err != nil {
			if len(ev) > 0 {
				// A last event without its blank line: pass it on only if it is
				// whole (a cut-off JSON line would just confuse the client).
				if len(ev) <= maxSSEEvent && completeEvent(ev) { // cut off by another error: never past the bound either
					ev = append(bytes.TrimRight(ev, "\r\n"), "\n\n"...)
					if !emit() {
						return emitFailed() // judged like any other event
					}
				}
				ev = nil
			}
			if msg, fail, bad := stallMsg(err); bad && !(obs.done && rec.Error == "") {
				rec.Error = msg
				rec.Fail = fail
				code := "upstream_stalled"
				if errors.Is(context.Cause(ctx), errBackendDown) {
					code = "upstream_down"
				}
				inband(code)
				return streamed, true
			}
			switch {
			case obs.done && rec.Error == "":
				// The answer was complete; whatever ended the stream after that
				// isn't a failure. A chat or completions stream the backend
				// closed without [DONE] still ends with it, as it does when the
				// router stops waiting for one (errStreamDone): clients that
				// read to the marker see the same end either way.
				if clientGone(ctx) {
					if guard != nil && len(guard.queue) > 0 {
						// Output the guard still held never reached the client,
						// though no write was even tried (before,
						// it was dropped and the request counted a success). The
						// guard holds only events with text.
						lost = true
					}
				} else {
					flushHeld()
				}
				undelivered()
				if !obs.terminal && (rec.Endpoint == "/chat/completions" || rec.Endpoint == "/completions") && !clientGone(ctx) {
					sendDone()
				}
			case rec.Error != "":
			case errors.Is(context.Cause(ctx), errShutdown):
				rec.Error, rec.Fail, _ = stallMsg(err)
				inband("router_shutdown")
			case errors.Is(context.Cause(ctx), errHeaderTimeout):
				rec.Error, rec.Fail, _ = stallMsg(err)
				inband("upstream_timeout")
			case errors.Is(context.Cause(ctx), errRequestLimit):
				rec.Error, rec.Fail, _ = stallMsg(err)
				inband("request_timeout")
			case errors.Is(context.Cause(ctx), errGenerationLimit):
				rec.Error, rec.Fail, _ = stallMsg(err)
				inband("generation_timeout")
			case errors.Is(err, context.Canceled) || clientGone(ctx):
				rec.Error = "client disconnected"
				rec.Fail = failClientGone
			case err == io.EOF && partialImages(&obs, rec):
			case err == io.EOF:
				// A backend that cuts answers off cools down like one that
				// stalls; a successful probe must not end its cooldown.
				rec.Error = "upstream ended the stream before finishing"
				rec.Fail = failProtocol
				inband("upstream_incomplete")
				return streamed, true
			default:
				rec.Error = "upstream stream: " + upstreamErr(rec.errMode, err, key)
				rec.Fail = failTransport
				inband("upstream_error")
				return streamed, true
			}
			return
		}
	}
}

// completeEvent reports whether an event's data is whole: [DONE] or valid JSON.
func completeEvent(ev []byte) bool {
	data, ok := sse.Data(ev)
	data = bytes.TrimSpace(data)
	return ok && (bytes.Equal(data, []byte("[DONE]")) || json.Valid(data))
}

// clientGone reports whether the attempt's context ended for a reason other
// than a stall or down signal (in practice: the client went away).
func clientGone(ctx context.Context) bool {
	c := context.Cause(ctx)
	return c != nil && !errors.Is(c, errStalled) && !errors.Is(c, errBackendDown) && !errors.Is(c, errShutdown) && !errors.Is(c, errHeaderTimeout) &&
		!errors.Is(c, errInvalidEvent) && !errors.Is(c, errGenerationLimit)
}

// relayBinary streams a non-JSON answer (audio, images) through without
// buffering it, under the same idle and write deadlines.
//
// A textual answer (a text or SRT transcription, say) has the backend's
// credential masked like a JSON one, as it streams: the last bytes that could
// start the key are held back until the next read shows whether they do.
// Media (audio, images, octet-stream) are passed on byte for byte: replacing
// bytes inside a file would corrupt it, so they're outside the masking.
func (s *Server) relayBinary(w http.ResponseWriter, rc *http.ResponseController, body io.Reader, clock *idleClock, rec *Record, capture *bodyCapture, stallMsg func(error) (string, string, bool), text bool, secret, key string, progressed func()) (int64, bool) {
	// The status goes out with the first bytes (or at the end): a speech
	// answer of no bytes at all is an error, which can still be said then.
	wrote := false
	header := func() {
		if !wrote {
			w.WriteHeader(rec.Status)
			wrote = true
		}
	}
	buf := make([]byte, 32<<10)
	var n int64
	mask := text && len(secret) >= 4
	keep := 0 // bytes held back: one less than the longest written form of the key
	if mask {
		for _, f := range secretForms(secret) {
			keep = max(keep, len(f)-1)
		}
	}
	var carry []byte
	// Each read is what the backend has produced so far (speech arrives in
	// small chunks): passed on now, not when a buffer fills, with the
	// upstream idle watchdog paused while the client takes it (see
	// idleClock.write).
	send := func(b []byte) bool {
		header()
		err := clock.write(func() error {
			if _, err := w.Write(b); err != nil {
				return err
			}
			return rc.Flush()
		})
		if err != nil {
			rec.Error = "client disconnected"
			rec.Fail = failClientGone
			return false
		}
		return true
	}
	for {
		k, err := body.Read(buf)
		if k > 0 {
			if n == 0 {
				progressed() // the backend is producing the file (a probe has its answer)
			}
			n += int64(k)
			out := buf[:k]
			if mask {
				carry = maskForms(append(carry, out...), secret)
				cut := max(0, len(carry)-keep)
				out = carry[:cut]
				carry = append([]byte(nil), carry[cut:]...)
			}
			if len(out) > 0 && !send(out) {
				return 0, false
			}
		}
		if err == io.EOF && len(carry) > 0 && !send(carry) {
			return 0, false
		}
		if err == io.EOF && n == 0 && rec.Endpoint == "/audio/speech" && rec.Status < 300 {
			// Speech of no bytes: no audio, whatever the status said. A
			// protocol failure, not a result (nothing to charge as one).
			for _, h := range []string{"Content-Disposition", "Content-Language", "Cache-Control"} {
				w.Header().Del(h)
			}
			rec.Status, rec.TokensUnknown = http.StatusBadGateway, true
			rec.Error = "upstream sent an empty speech answer (0 bytes)"
			rec.Fail = failProtocol
			apiError(w, http.StatusBadGateway, "api_error", "upstream_invalid_response", "The backend's answer had no audio in it.")
			return 0, true
		}
		if err == io.EOF {
			header()
			if capture != nil {
				capture.whole([]byte(fmt.Sprintf("[%s, %d bytes]", w.Header().Get("Content-Type"), n)))
			}
			return 0, false
		}
		if err != nil {
			msg, fail, bad := stallMsg(err)
			if msg == "" {
				// The backend broke off the file (as in the buffered case): it
				// cools down, or every request would keep getting half a file.
				msg, fail, bad = "reading upstream: "+upstreamErr(rec.errMode, err, key), failTransport, true
			}
			rec.Error = msg
			rec.Fail = fail
			header()
			// The status (200) and maybe part of the answer are already out. A
			// normal end would look like a complete file: the caller aborts
			// the connection so the client sees the transfer was cut off.
			rec.abort = true
			return 0, bad
		}
	}
}

// partialImages reports an image stream that ended (EOF, [DONE]) after some
// but not all of the n images asked for: the images delivered are whole
// answers, so the stream ends as it is, recorded partial (missing_choices),
// and request_tokens charges what came (rec.results). Never made again
// elsewhere. Without any image, it is an incomplete stream.
func partialImages(obs *streamObserver, rec *Record) bool {
	if !strings.HasPrefix(rec.Endpoint, "/images/") || obs.images == 0 || obs.images >= max(obs.expect, 1) {
		return false
	}
	rec.results = obs.images
	rec.MissingChoices = max(obs.expect, 1) - obs.images
	rec.Fail = failPartial
	return true
}

// untypedAudio reports whether a speech answer sent without a content type
// can be audio (headerless PCM, say): some bytes, and not JSON.
func untypedAudio(data []byte) bool {
	t := bytes.TrimSpace(data)
	if len(data) == 0 {
		return false
	}
	return len(t) == 0 || (t[0] != '{' && t[0] != '[') || !json.Valid(t)
}

// scrubErrorBody returns a backend's JSON error body with the addresses in
// its message text replaced (scrubAddrs: URLs, IP addresses, hosts): the
// message of an "error" object, an "error" string, and the top-level
// "message" and "detail" strings other servers use (vLLM, FastAPI). Every
// other field is kept. A body with nothing to replace, or that isn't a JSON
// object, comes back as it is, byte for byte.
func scrubErrorBody(data []byte, hosts []string) []byte {
	var outer map[string]json.RawMessage
	if json.Unmarshal(data, &outer) != nil || outer == nil {
		return data
	}
	// scrub replaces m[k] when it is a string that names an address.
	scrub := func(m map[string]json.RawMessage, k string) bool {
		var s string
		if v, ok := m[k]; !ok || json.Unmarshal(v, &s) != nil {
			return false
		}
		clean := scrubAddrs(s, hosts)
		if clean == s {
			return false
		}
		m[k], _ = json.Marshal(clean)
		return true
	}
	changed := scrub(outer, "message")
	changed = scrub(outer, "detail") || changed
	changed = scrub(outer, "error") || changed
	// scrubIn scrubs m[k]'s "message" when m[k] is an object.
	scrubIn := func(m map[string]json.RawMessage, k string) bool {
		var inner map[string]json.RawMessage
		if v, ok := m[k]; !ok || json.Unmarshal(v, &inner) != nil || inner == nil || !scrub(inner, "message") {
			return false
		}
		m[k], _ = json.Marshal(inner)
		return true
	}
	changed = scrubIn(outer, "error") || changed
	// A Responses response.failed event: {"response": {"error": {"message"}}}.
	var resp map[string]json.RawMessage
	if v, ok := outer["response"]; ok && json.Unmarshal(v, &resp) == nil && resp != nil && scrubIn(resp, "error") {
		outer["response"], _ = json.Marshal(resp)
		changed = true
	}
	if !changed {
		return data
	}
	out, err := json.Marshal(outer)
	if err != nil {
		return data
	}
	return out
}

// withEventData returns the SSE event ev with its data replaced by data
// (JSON on one line): its other fields (event:, id:, comments) as they were,
// then one data line.
func withEventData(ev, data []byte) []byte {
	var out []byte
	for line := range bytes.Lines(ev) {
		if t := bytes.TrimRight(line, "\r\n"); len(t) > 0 && !sse.IsDataLine(t) {
			out = append(out, t...)
			out = append(out, '\n')
		}
	}
	out = append(out, "data: "...)
	out = append(out, data...)
	return append(out, '\n', '\n')
}

// openAIErrorBody reports an error body already in the API's shape: an
// "error" object (or string), which clients' SDKs read as it is.
func openAIErrorBody(data []byte) bool {
	v, ok := rawjson.Field(data, "error")
	v = bytes.TrimSpace(v)
	return ok && len(v) > 0 && (v[0] == '{' || v[0] == '"')
}

// The bounds of sseErrorEnvelope: an error comes first in its body, so only
// its start is read, and one event's data is kept up to a size an error has.
const (
	maxSSEErrorScan  = 1 << 20
	maxSSEErrorEvent = 64 << 10
)

// sseErrorEnvelope finds the error in an error status's body sent as events:
// the first event whose data is an API error ({"error": ...}) as it is, or
// a Responses error event ({"type": "error", "message", "code"}) in that
// shape. nil when no event holds one. It reads the body in place, line by
// line as an SSE client does (a leading BOM skipped; LF, CRLF or a lone CR
// ending a line; data lines joined with "\n"; a last event without its blank
// line counted), only the first maxSSEErrorScan bytes, keeping one event's
// data (up to maxSSEErrorEvent: a larger one is skipped) and stopping at
// the first error: what it allocates doesn't grow with the body.
func sseErrorEnvelope(body []byte) []byte {
	body = bytes.TrimPrefix(body[:min(len(body), maxSSEErrorScan)], sse.BOM)
	var data []byte
	has, over := false, false
	end := func() []byte {
		defer func() { data, has, over = data[:0], false, false }()
		if !has || over {
			return nil
		}
		return sseErrorIn(bytes.TrimSpace(data))
	}
	for len(body) > 0 {
		line, next := body, len(body)
		if i := bytes.IndexAny(body, "\r\n"); i >= 0 {
			line, next = body[:i], i+1
			if body[i] == '\r' && next < len(body) && body[next] == '\n' {
				next++
			}
		}
		body = body[next:]
		if len(line) == 0 {
			if env := end(); env != nil {
				return env
			}
			continue
		}
		v, ok := bytes.CutPrefix(line, []byte("data"))
		if !ok || len(v) > 0 && v[0] != ':' {
			continue // a comment or another field
		}
		v, _ = bytes.CutPrefix(v, []byte(":"))
		v, _ = bytes.CutPrefix(v, []byte(" "))
		if has {
			data = append(data, '\n')
		}
		has = true
		if over = over || len(data)+len(v) > maxSSEErrorEvent; !over {
			data = append(data, v...)
		}
	}
	return end()
}

// sseErrorIn is the API error one event's data holds, as an {"error": ...}
// body, or nil.
func sseErrorIn(data []byte) []byte {
	if !rawjson.IsObject(data) {
		return nil
	}
	if openAIErrorBody(data) {
		return bytes.Clone(data)
	}
	if typ, _ := rawjson.String(data, "type"); typ == "error" {
		msg, _ := rawjson.String(data, "message")
		code, _ := rawjson.String(data, "code")
		if msg == "" {
			return nil
		}
		env, err := json.Marshal(map[string]any{"error": map[string]any{"message": msg, "type": cmp.Or(code, "api_error"), "code": code}})
		if err == nil {
			return env
		}
	}
	return nil
}

// doneMarker reports the bare [DONE] event (the end, not an answer).
func doneMarker(ev []byte) bool {
	data, _ := sse.Data(ev)
	return bytes.Equal(bytes.TrimSpace(data), []byte("[DONE]"))
}

// textualType reports a content type that is text a client reads (and so may
// carry an echoed credential), not media.
func textualType(ctype string) bool {
	mt, _, err := mime.ParseMediaType(ctype)
	if err != nil {
		mt = strings.ToLower(strings.TrimSpace(ctype))
	}
	return strings.HasPrefix(mt, "text/") || strings.Contains(mt, "json") || strings.Contains(mt, "xml") ||
		mt == "application/x-www-form-urlencoded" || mt == "application/javascript"
}

// streamShaped are the endpoints whose successful answer is a stream exactly
// when the request says stream: true.
var streamShaped = map[string]bool{"/chat/completions": true, "/completions": true, "/responses": true}

// neverStreamed are endpoints whose only answer is JSON (images and audio can
// stream; these can't).
var neverStreamed = map[string]bool{"/embeddings": true, "/moderations": true, "/rerank": true, "/score": true}

// doneGrace is how long a complete stream (every choice finished, usage
// sent) may take to send [DONE] before the router ends it (a var for tests).
var doneGrace = 2 * time.Second

// usageGrace is how long a complete stream that asked for usage
// (stream_options.include_usage) may take to send it (a var for tests).
var usageGrace = 15 * time.Second

var (
	errStreamDone      = errors.New("stream complete")
	errInvalidEvent    = errors.New("upstream sent an invalid event")
	errGenerationLimit = errors.New("generation time limit reached")
	// errRequestLimit is max_request_seconds running out during an attempt:
	// handled like errGenerationLimit (the request's own budget, not the
	// backend's fault), which it wraps, but named for what ran out.
	errRequestLimit  = fmt.Errorf("request time limit reached: %w", errGenerationLimit)
	errStalled       = errors.New("upstream stalled")
	errHeaderTimeout = errors.New("upstream response header timeout")
	errBackendDown   = errors.New("backend went down")
	errShutdown      = errors.New("router shutting down")
)

// When the health checks mark a backend down, requests to it that have been
// quiet for quietOnDown are ended (vars for tests). A request still receiving
// data is left alone: the backend is evidently alive. A definite down
// (connection refused, model loading) ends them at once; a down from timeouts
// only once it has lasted softDownGrace, because an overloaded but working
// server can miss a few checks, and ending its work (a non-streamed answer is
// quiet until it's done) would throw that work away and replay it elsewhere.
var (
	quietOnDown   = 10 * time.Second
	quietCheck    = time.Second
	softDownGrace = 30 * time.Second
)

// watchDown ends an attempt with errBackendDown once the server is down (see
// above) and no data has arrived for quietOnDown. If the server comes back
// first it keeps watching for the next outage. It stops when the attempt's
// context ends.
func watchDown(ctx context.Context, e *engineState, lastByte *atomic.Int64, cancel context.CancelCauseFunc) {
	down := e.downSignal()
	if down == nil {
		return
	}
	quiet, every, grace := quietOnDown, quietCheck, softDownGrace
	go func() {
		for {
			select {
			case <-down:
			case <-ctx.Done():
				return
			}
			t := time.NewTicker(every)
			for e.isDown() {
				if time.Since(time.Unix(0, lastByte.Load())) >= quiet && (e.hardDown.Load() || e.downFor() >= grace) {
					t.Stop()
					cancel(errBackendDown)
					return
				}
				select {
				case <-t.C:
				case <-ctx.Done():
					t.Stop()
					return
				}
			}
			t.Stop()
			// Back up before the grace ran out: watch for the next outage (if it
			// went down again in between, downSignal is already closed).
			down = e.downSignal()
		}
	}()
}

// passHeaders are the upstream response headers a client gets (besides
// passPrefixes). Everything else (Set-Cookie, Server, CORS, the backend's own
// request id) stays behind the router.
var passHeaders = map[string]bool{
	"Content-Type": true, "Content-Disposition": true, "Content-Language": true, "Retry-After": true, "Cache-Control": true,
}

var passPrefixes = []string{"X-Ratelimit-"}

// passOpenAI are OpenAI's informational response headers. Not every Openai-*
// header: a backend could echo its credential in one.
var passOpenAI = map[string]bool{"Openai-Organization": true, "Openai-Project": true, "Openai-Processing-Ms": true, "Openai-Version": true}

// copyHeaders passes the allowed backend response headers on, with the
// backend's key masked in their values.
func copyHeaders(dst, src http.Header, secret string) {
	for k, vs := range src {
		ok := passHeaders[k] || passOpenAI[k]
		for _, p := range passPrefixes {
			ok = ok || strings.HasPrefix(k, p)
		}
		if ok {
			out := make([]string, len(vs))
			for i, v := range vs {
				out[i] = string(maskForms([]byte(v), secret))
			}
			dst[k] = out
		}
	}
}

// looksLikeText reports the start of a body that reads as text: UTF-8 with
// no NUL byte (a rune cut off by where the peek ended is allowed).
func looksLikeText(b []byte) bool {
	if bytes.IndexByte(b, 0) >= 0 {
		return false
	}
	for len(b) > 0 {
		r, n := utf8.DecodeRune(b)
		if r == utf8.RuneError && n <= 1 {
			return len(b) < utf8.UTFMax && !utf8.FullRune(b) // only a rune cut short at the end
		}
		b = b[n:]
	}
	return true
}
