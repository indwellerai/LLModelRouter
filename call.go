package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"llmodelrouter/internal/rawjson"
)

// formEndpoints take a multipart form (an upload): OpenAI's audio
// transcription and translation, image edits and variations. Every other
// built-in endpoint takes JSON; extra_endpoints take either.
var formEndpoints = map[string]bool{"/audio/transcriptions": true, "/audio/translations": true, "/images/edits": true, "/images/variations": true}

// proxyCall is one /v1 request on its way through the router: the state its
// phases share (see Server.proxy). Each phase writes the client's answer
// itself when it ends the request, and says so by returning false.
type proxyCall struct {
	// nativeNote: what normalizeNative changed in the client's request (as
	// read), told to the client with the attempt's own changes.
	nativeNote string
	s          *Server
	w          http.ResponseWriter
	r          *http.Request
	key        *Key
	rt         *Router
	cfg        *Config // the config this routing snapshot was built from
	debug      bool    // admin playground: the answer names the backend

	start               time.Time
	reqID, traceID      string
	requestBy           time.Time // max_request_seconds: see newCall
	closers             []func()  // given back when the request ends, last first (see close)
	bufLimit            int64
	endpoint            string
	body                []byte
	req                 map[string]json.RawMessage // the JSON request (nil for a form)
	form                *multipartForm
	model               string
	route               *Route
	rest                string // what a prefix route's pattern matched
	recModel, requested string
	stream              bool

	rec       Record
	price     *Pricing // pricing of the model that actually served the request
	quotaHeld int64    // tokens reserved against the key's quotas while the request runs
	// lostUnknown: a failed attempt may have run (it is in rec.Uncounted) and
	// no answer has been served since. Kept apart from rec.TokensUnknown,
	// which the last attempt sets for itself, so finish can tell whether the
	// hold it charges stands for one of the Uncounted or for another.
	lostUnknown bool
	// extraHeld is what failovers reserved on top of quotaHeld: one more hold
	// for each attempt that may have run (extraHolds of them), taken before
	// the next attempt is sent, so the key's quota covers both. quotaOut is
	// why a failover stopped for want of it.
	extraHeld  int64
	extraHolds int
	quotaOut   string
	storageOut bool   // a priced attempt was skipped: usage records are being lost
	unsound    bool   // ... or (accounting "strict") the usage history is known incomplete
	fenced     bool   // an attempt was skipped: its backend was disabled or removed after the plan
	pricedTry  bool   // a priced attempt was sent (its cost may be incomplete: finish)
	journaled  bool   // a hold was written to the ledger: settled in finish
	tx         string // the ledger transaction (priced requests only)
	quotaRetry time.Duration
	capture    *bodyCapture
	domains    int                   // upstream state domains the request could reach (Responses)
	promptOf   map[string]promptSize // per route parameters (paramsKey): the prompt depends on nothing else
	counted    map[string]tokenCount // exact prompt counts by deployment and parameters (countedFor)
	countTried bool                  // a count was sent (or refused): one per request
	refsOf     map[*Route]stateProj  // the stored state each route's request names (stored)
	// While planning (see bodyFor): the last route body merged, and its
	// paramsKey. One at a time: the next route with other parameters
	// replaces it, so planning holds one merged copy, not one per route.
	planning bool
	planKey  string
	planBody routeBody
	stopped  bool // planning stopped: the client left or max_request_seconds ran out (planOver)
	// convSnaps: what the request was admitted on, for each conversation it
	// continues (ownerKey of domain and id): read once, checked again when a
	// turn is claimed for it (claimConversation).
	convSnaps map[string]convSnap
	prepOf    map[*Route]prepFact
	attempts  []attempt
	// The request's variants (chooseVariants): its model's
	// canary, tried first; the model a copy goes to once it's answered.
	canary   *Route
	shadowTo string

	// The attempt loop (see run).
	idle, headerWait time.Duration
	queueUntil       time.Time // set when the request first has to queue
	lastErr          string
	// lastStatus and lastRetryAfter are the last failed attempt's answer
	// (0 for no answer), and budgetOut that the retry budget stopped the
	// failover: the final error says what the client should do about it.
	lastStatus     int
	lastRetryAfter string
	budgetOut      bool
	cancels        []context.CancelCauseFunc
	tries          int
	// held is the backend slot this request holds. Every path gives it back
	// through releaseSlot, and run's deferred call covers the rest (a panic in
	// relay included), so a slot can never leak.
	held      *binding
	heldUnits int64 // max_concurrent units it holds (see acquireN)
	heldAt    time.Time
	sendEpoch int64 // the serving backend's epoch at the last check before sending (lastCheck)
	// slotMs is the slot time held per deployment URL (units × time held,
	// releaseSlot): the record's SlotMs is its serving deployment's.
	slotMs map[string]int64
	// probing is the cooling backend this request is probing, if any: only
	// one request at a time may probe a backend in cooldown (half-open), so an
	// outage doesn't send one probe per incoming request.
	probing     *Backend
	replay      bool   // set per attempt, from the payload actually sent
	upstream    string // the model name the serving attempt sent (callOutcome)
	backend429  bool   // a backend answered an attempt 429 (callOutcome)
	payloadHold *hold  // the payload of the current attempt
	chars       int    // prompt characters of the serving attempt, for calibration
}

// promptSize is a prompt's measure as one route would send it: all of it
// (quotas) and its largest single prompt (a completions batch: each must fit).
type promptSize struct{ total, largest promptMeasure }

// prepFact is what a candidate route would send, without encoding it: the
// capabilities it uses, its output cap and n.
type prepFact struct {
	p   prepared
	bad bool       // can't be prepared: left out of the plan
	err *prepError // why (the answer when no other attempt is left)
}

// step is how an attempt-loop phase leaves the loop.
type step int

const (
	stepOn   step = iota // carry on with this attempt
	stepNext             // on to the next planned attempt (continue)
	stepQuit             // no more attempts: answer with the last failure (break)
	stepDone             // the request is answered (return)
)

func (s *Server) newCall(w http.ResponseWriter, r *http.Request, key *Key, rt *Router, debug bool) *proxyCall {
	c := &proxyCall{s: s, w: w, r: r, key: key, rt: rt, cfg: rt.cfg, debug: debug, start: time.Now()}
	c.reqID = requestID(r)
	r.Header.Set("X-Request-Id", c.reqID) // forwarded upstream (see forwardHeaders)
	w.Header().Set("X-Request-Id", c.reqID)
	c.traceID = traceContext(r) // traceparent is forwarded upstream too
	w.Header().Set("X-Trace-Id", c.traceID)
	// requestBy is max_request_seconds: one deadline for the whole request,
	// from its arrival (the upload included) through queueing and every
	// attempt (zero: none). Each phase's own limits still apply within it.
	if c.cfg.MaxRequestSecs > 0 {
		c.requestBy = c.start.Add(time.Duration(c.cfg.MaxRequestSecs) * time.Second)
		if dw := writerOf(r.Context()); dw != nil {
			dw.limit(c.requestBy.Add(writeGrace)) // writes to the client end with the request too
		}
	}
	c.bufLimit = int64(c.cfg.MaxBufferedMB) << 20
	c.endpoint = strings.TrimPrefix(r.URL.Path, "/v1")
	return c
}

// close gives back what the request held (admission, key slot, body
// budgets), last taken first.
func (c *proxyCall) close() {
	for i := len(c.closers) - 1; i >= 0; i-- {
		c.closers[i]()
	}
}

// admit takes the request's places (router-wide, the key's) and checks the
// key's quotas, all before the body is read.
func (c *proxyCall) admit() bool {
	s, w, r, key, cfg := c.s, c.w, c.r, c.key, c.cfg
	done, ok := s.admitInflight(w, r, cfg)
	c.closers = append(c.closers, done)
	if !ok {
		return false
	}
	if !endpointAllowed(c.endpoint, cfg) {
		rejectEarly(w, r)
		apiError(w, http.StatusNotFound, "invalid_request_error", "unsupported_endpoint", fmt.Sprintf(
			"Unknown endpoint POST %s. The router forwards inference endpoints only; add others to extra_endpoints in config.json.", r.URL.Path))
		return false
	}

	// Per-key concurrency and quotas are checked before the body is read, so
	// a key over its limits can't make the router buffer (or slowly receive)
	// more request bodies.
	release, ok := s.keys.acquire(key, keyShareLimit(cfg))
	if !ok {
		rejectEarly(w, r)
		msg := fmt.Sprintf("Too many concurrent requests for this key (max %d).", key.MaxConcurrent)
		if key.MaxConcurrent <= 0 {
			msg = fmt.Sprintf("Too many concurrent requests for this key: a key without its own limit may use %d of the router's %d slots (key_share).", keyShareLimit(cfg), cfg.MaxInflight)
		}
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", msg)
		return false
	}
	c.closers = append(c.closers, release)
	if msg, code, retry := s.overQuota(key, c.start); msg != "" {
		rejectEarly(w, r)
		if strings.Contains(msg, "token quota") {
			s.alert("quota_reached", "Key quota reached: "+key.Name, msg, "quota:"+key.ID+":"+dayOf(c.start), 24*time.Hour)
		}
		if retry > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(retry.Seconds()+0.999)))
		}
		// The body isn't read, so the model is unknown: the record has none.
		s.usage.Record(Record{ID: c.reqID, RID: randHex(8), Time: c.start.UTC(), KeyID: key.ID, User: key.Name, Endpoint: c.endpoint, Status: http.StatusTooManyRequests, Error: msg})
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", code, msg)
		return false
	}
	return true
}

// readBody receives the request body, bounded in size, in time and by the
// router's body budget.
func (c *proxyCall) readBody() bool {
	s, w, r, cfg := c.s, c.w, c.r, c.cfg
	// The body gets bodyIdle between reads and max_upload_seconds in total,
	// so a client trickling it can't hold its slot indefinitely.
	brc := http.NewResponseController(w)
	until := c.start.Add(time.Duration(cfg.MaxUploadSecs) * time.Second)
	if !c.requestBy.IsZero() && c.requestBy.Before(until) {
		until = c.requestBy
	}
	if g, ok := r.Body.(guardedBody); ok {
		g.until = until
	}
	budget := &budgetReader{r: http.MaxBytesReader(w, io.NopCloser(&deadlineReader{r: r.Body, rc: brc, d: bodyIdle, until: until}), int64(cfg.MaxBodyMB)<<20),
		adm: &s.adm, limit: c.bufLimit}
	c.closers = append(c.closers, budget.release)
	body, err := io.ReadAll(budget)
	if err != nil {
		// Leave the expired deadline in place and close the connection: the
		// server would otherwise wait for the rest of the body before answering.
		w.Header().Set("Connection", "close")
		if errors.Is(err, errOverBudget) {
			s.adm.rejected.Add(1)
			w.Header().Set("Retry-After", "2")
			apiError(w, http.StatusServiceUnavailable, "api_error", "router_overloaded", fmt.Sprintf(
				"The router is holding %d MB of request bodies (max_buffered_mb). Retry shortly.", cfg.MaxBufferedMB))
			return false
		}
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			apiError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", fmt.Sprintf("Request body exceeds %d MB.", cfg.MaxBodyMB))
			return false
		}
		if errors.Is(err, os.ErrDeadlineExceeded) && !c.requestBy.IsZero() && !time.Now().Before(c.requestBy) {
			apiError(w, http.StatusGatewayTimeout, "api_error", "request_timeout", fmt.Sprintf(
				"The request didn't finish within %ds, the router's limit for one request (max_request_seconds): its body was still arriving.", cfg.MaxRequestSecs))
			return false
		}
		if errors.Is(err, os.ErrDeadlineExceeded) {
			msg := fmt.Sprintf("The request body stopped arriving for %s.", bodyIdle)
			if !time.Now().Before(until) {
				msg = fmt.Sprintf("The request body took longer than %ds to arrive (max_upload_seconds).", cfg.MaxUploadSecs)
			}
			apiError(w, http.StatusRequestTimeout, "invalid_request_error", "request_timeout", msg)
			return false
		}
		apiError(w, http.StatusBadRequest, "invalid_request_error", "bad_request", "Could not read request body.")
		return false
	}
	brc.SetReadDeadline(time.Time{})
	c.body = body
	return true
}

// parse decodes the request (JSON or a multipart form), resolves its model
// and checks the key may use it, and validates the fields the router reads.
func (c *proxyCall) parse() bool {
	s, w, r, key, cfg, rt := c.s, c.w, c.r, c.key, c.cfg, c.rt
	body := c.body
	// The parsed request (or multipart form) is a second copy of the body,
	// and its map costs more than the bytes: each field is a map entry, a
	// key string and a value slice. Fields are counted before anything is
	// decoded, so a flood of tiny fields is refused without being built.
	mt, mtParams, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mt == "multipart/form-data" && !formEndpoints[c.endpoint] && !slices.Contains(cfg.ExtraEndpoints, c.endpoint) {
		// A form is read by the upload branch, which applies none of a JSON
		// endpoint's policy (defaults, overrides, the ceiling, llama.cpp's
		// spellings, engine fields): refused, not forwarded around it
		apiError(w, http.StatusUnsupportedMediaType, "invalid_request_error", "unsupported_media_type", fmt.Sprintf(
			"POST %s takes a JSON body, not a multipart form.", r.URL.Path))
		return false
	}
	fields := 0
	if mt != "multipart/form-data" {
		if fields = rawjson.CountFields(body, maxRequestFields); fields > maxRequestFields {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", fmt.Sprintf(
				"The request has more than %d top-level fields.", maxRequestFields))
			return false
		}
	}
	parsed := &hold{adm: &s.adm, limit: c.bufLimit}
	c.closers = append(c.closers, parsed.release)
	if !parsed.grow(2*int64(len(body)) + int64(fields)*fieldOverhead) {
		s.adm.rejected.Add(1)
		w.Header().Set("Retry-After", "2")
		apiError(w, http.StatusServiceUnavailable, "api_error", "router_overloaded", fmt.Sprintf(
			"The router is holding %d MB of request and response bodies (max_buffered_mb). Retry shortly.", cfg.MaxBufferedMB))
		return false
	}
	var model string
	if mt == "multipart/form-data" {
		form, err := parseMultipartForm(body, mtParams["boundary"])
		if err != nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_form", "Could not read multipart form: "+err.Error())
			return false
		}
		if k := form.duplicateControl(); k != "" {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_form", fmt.Sprintf("The form has more than one `%s` field.", k))
			return false
		}
		if k := form.controlTooLarge(); k != "" {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_form", fmt.Sprintf("The form's `%s` field is over %d bytes.", k, maxControlPart))
			return false
		}
		c.form = form
		model = form.value("model")
	} else {
		if err := json.Unmarshal(body, &c.req); err != nil || c.req == nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Request body must be a JSON object.")
			return false
		}
		if raw, ok := c.req["model"]; ok {
			_ = json.Unmarshal(raw, &model)
		}
	}
	req, form := c.req, c.form
	if k := longFieldName(req, form); k != "" {
		// Real parameter names are a few dozen bytes. A huge one would be
		// copied into the payload, and scanned by every field check.
		apiError(w, http.StatusBadRequest, "invalid_request_error", "field_name_too_long", fmt.Sprintf(
			"The request has a field whose name is longer than %d bytes (%q).", maxFieldName, truncate(k, 40)))
		return false
	}
	if k := foldedFieldName(req, inferenceEndpoints[c.endpoint]); k != "" {
		// The router reads fields by their exact name; a backend decoding
		// with Go's encoding/json matches them case-insensitively. "N": 8
		// was counted as one choice and passed on, and "LoRA" kept an engine
		// field the router removes. Refused, never reinterpreted.
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_field_name", fmt.Sprintf(
			"The request's field %q differs from %q only in case, which backends may read as the same field. Send it as %[2]q.", truncate(k, 40), truncate(rawjson.Fold(k), 40)))
		return false
	}
	if k := stateFieldVariant(req); k != "" && c.endpoint == "/responses" {
		// The same inside a stored-state reference: the ownership check
		// reads conversation.id and an input item's id and type exactly
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_field_name", fmt.Sprintf(
			"The request's conversation or input item has a field %q that differs from %q only in case, which backends may read as the same field. Send it as %[2]q.", truncate(k, 40), truncate(rawjson.Fold(k), 40)))
		return false
	}
	if model == "" && strings.HasSuffix(r.URL.Path, "/moderations") && cfg.ModerationModel != "" {
		model = cfg.ModerationModel // optional on OpenAI's API; the config names the default
	}
	if model == "" {
		msg := "The `model` field is required."
		if strings.HasSuffix(r.URL.Path, "/moderations") {
			msg = "The `model` field is required: the router picks a backend by model. Name the moderation model, or set moderation_model in config.json to make it optional."
		}
		apiError(w, http.StatusBadRequest, "invalid_request_error", "missing_model", msg)
		return false
	}
	// Model names end up in usage records and aggregates: bound them before
	// routing, so a wildcard route can't be used to write huge records.
	if len(model) > maxModelName {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_value", fmt.Sprintf("The `model` name is longer than %d bytes.", maxModelName))
		return false
	}
	c.model = model
	// llama.cpp's own spellings of the cap and the count, as the OpenAI ones,
	// before anything reads either (quota holds, planning, the context check).
	if req != nil {
		note, perr := normalizeNative(req, c.endpoint)
		if perr != nil {
			apiError(w, perr.status, "invalid_request_error", perr.code, perr.msg)
			return false
		}
		c.nativeNote = note
	}
	// Booleans that decide storage and background work are checked as the
	// API types them: a backend may read 1 or "true" as true, which the
	// router's own checks wouldn't. Image requests' background is a string.
	for _, k := range managedBools[c.endpoint] {
		if err := checkManaged(k, req[k]); req[k] != nil && err != nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_value", "Invalid request: "+err.Error()+".")
			return false
		}
	}
	// Background responses keep generating upstream after the router has
	// answered and released its slots, and can't be fetched or cancelled
	// through it (see /v1/responses/{id} above).
	if c.endpoint == "/responses" && isBackground(req) {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "unsupported_parameter",
			"Background responses aren't supported through the router (it can't track, fetch or cancel them). Use stream: true instead.")
		return false
	}
	route, rest := rt.resolve(model)
	if route == nil {
		apiError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf("The model `%s` does not exist.", model))
		return false
	}
	if !key.allows(model) {
		// Answered as an unknown model: a key mustn't learn which names
		// exist outside its allowlist (as /v1/models hides them), so this
		// comes before discovery's more telling answer below. The record
		// keeps the reason for the operator, and so does the process log
		// (the request ends before it is recorded; the name is bounded).
		c.rec.Error = "model not in this key's allowlist"
		log.Printf("%s %s %s %q -> 404 model not in this key's allowlist", c.reqID, key.Name, c.endpoint, model)
		apiError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf("The model `%s` does not exist.", model))
		return false
	}
	// A prefix route takes any name. Once its backends have listed their
	// models, a name they don't serve is unknown: answered at once (not tried
	// on every backend), and it never becomes a usage aggregate of its own.
	if route.wildcard && !pinsModel(route) {
		if listed, known := s.disc.knows(route, rest); known && !listed {
			s.disc.refreshSoon()
			apiError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf(
				"The model `%s` does not exist (the backends behind `%s` don't list it).", model, route.Name))
			return false
		}
	}
	c.route, c.rest = route, rest

	// On a prefix route, a name its backends haven't listed (a pinned route
	// takes any name; discovery may not have answered yet) is accounted under
	// the route, so made-up names can't grow the usage aggregates without
	// bound. The name asked for stays in the record.
	c.recModel = model
	if route.wildcard {
		if listed, _ := s.disc.knows(route, rest); pinsModel(route) || !listed {
			c.recModel, c.requested = route.Name, model
		}
	}

	if form != nil {
		// Read as upstreams read a form's boolean ("true", "True", "1"):
		// relay checks the answer is in the representation asked for. A
		// value that isn't one is refused, not read as false: a backend
		// could read it otherwise, and answer in the form the router then
		// takes for a broken backend.
		if v := form.value("stream"); v != "" {
			var err error
			if c.stream, err = strconv.ParseBool(v); err != nil {
				apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_value", "The form's `stream` field must be true or false.")
				return false
			}
		}
	} else if raw, ok := req["stream"]; ok && !rawjson.IsNull(raw) {
		if json.Unmarshal(raw, &c.stream) != nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_type", "`stream` must be a boolean.")
			return false
		}
	}
	for _, k := range capKeys {
		// Output caps feed quota reservations and the ceiling: a value that
		// isn't a whole number in range is refused here, before any of that.
		if raw, ok := req[k]; ok && !rawjson.IsNull(raw) {
			if _, err := capValue(k, raw); err != nil {
				apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_value", "Invalid request: "+err.Error()+".")
				return false
			}
		}
	}
	for _, k := range []string{"tools", "functions"} {
		// Tool lists are read (capabilities, replay safety) and estimated: a
		// real one has a few dozen entries.
		if raw, ok := req[k]; ok && !rawjson.IsNull(raw) {
			if n, _, isArr := rawjson.ArrayLen(raw, maxTools); isArr && n > maxTools {
				apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_value", fmt.Sprintf("`%s` has more than %d entries.", k, maxTools))
				return false
			}
		}
	}
	if raw, ok := req["stream_options"]; ok && !rawjson.IsNull(raw) {
		if rawjson.CountValues(raw, maxStreamOptionValues) > maxStreamOptionValues {
			// The router decodes and rewrites stream_options (include_usage):
			// a real one has a field or two.
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_value", fmt.Sprintf("`stream_options` has more than %d values.", maxStreamOptionValues))
			return false
		}
		// The router reads and may add include_usage: a value of the wrong
		// type is rejected here, not silently replaced.
		// Read by its exact key, as the backend and ensureStreamUsage read
		// it: another spelling ("Include_Usage") is just a field passed on.
		var include bool
		v, has := rawjson.Field(raw, "include_usage")
		if !rawjson.IsObject(raw) || (has && !rawjson.IsNull(v) && json.Unmarshal(v, &include) != nil) {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_type", "`stream_options` must be an object, and `stream_options.include_usage` a boolean.")
			return false
		}
	}
	check := mediaURLRefused(c.endpoint, req, cmp.Or(cfg.MediaURLs, "public"), cfg.MediaURLHosts...)
	if check.incomplete {
		// Too deep or too large to read in full: what wasn't read can't be
		// passed on as checked (mediaurl.go).
		apiError(w, http.StatusBadRequest, "invalid_request_error", "media_scan_incomplete", fmt.Sprintf(
			"This request is nested more than %d levels deep or has more than %d values, too many to check its media links (media_urls). Send less, or flatter, JSON.", scanMaxDepth, scanMaxElems))
		return false
	}
	if link := check.link; link != "" {
		// The backend would fetch it, from its own network (mediaurl.go).
		why, fix := "links to a host that isn't public (loopback, private, link-local, or a local name)", "Send the media inline as a data: URL (media_urls)."
		switch {
		case cfg.MediaURLs == "none":
			why = "links to media, and this router accepts media inline only"
		case len(cfg.MediaURLHosts) > 0 && !mediaLinkAllowed(link, "any", cfg.MediaURLHosts...):
			why = "links to a host this router doesn't accept media from"
			fix = "Link to an allowed host (media_url_hosts), or send the media inline as a data: URL."
		}
		apiError(w, http.StatusBadRequest, "invalid_request_error", "media_url_not_allowed", fmt.Sprintf(
			"This request %s: %q. %s", why, truncate(link, 120), fix))
		return false
	}
	return true
}

// begin starts the request's record: from here on it is recorded (finish)
// and observed.
func (c *proxyCall) begin() {
	req, endpoint, route := c.req, c.endpoint, c.route
	c.rec = Record{ID: c.reqID, RID: randHex(8), Time: c.start.UTC(), KeyID: c.key.ID, User: c.key.Name, Model: c.recModel, Requested: c.requested, Endpoint: endpoint, Stream: c.stream, TraceID: c.traceID, Batch: c.key.batch(), EndUser: endUserOf(c.r, c.req), PrevToken: c.key.viaPrev}
	rec := &c.rec
	rec.rawErrors = c.debug // the playground shows backends' errors as sent; API keys get them without addresses
	var encoding string
	json.Unmarshal(req["encoding_format"], &encoding) // decoded: "base64" is "base64" too
	rec.base64Embed = endpoint == "/embeddings" && encoding == "base64"
	if endpoint == "/embeddings" {
		rec.embedInputs = embeddingInputs(req["input"])
	}
	switch endpoint {
	case "/moderations":
		rec.want.inputs = moderationInputs(req["input"])
	case "/rerank":
		rec.want.docs, rec.want.topN = rerankWant(req)
	case "/score":
		rec.want.pairs = scorePairs(req)
	case "/embeddings":
		var dims int
		if json.Unmarshal(req["dimensions"], &dims) == nil && dims > 0 {
			rec.want.dims = dims
		}
	}
	if c.recModel != route.Name {
		rec.Route = route.Name // a discovered name: the Advisor groups it under its route
	}
	markObserved(c.w) // recorded and observed from here on
	if req != nil && paramEndpoints[endpoint] {
		// The primary route's request as it would be sent, so a request
		// refused before an attempt has them too; each attempt sets its own
		// (prepare). rec.choices is the attempt's too.
		readRecFacts(c.bodyFor(route).body).record(rec)
	}
	if c.key.LogBodies {
		c.capture = &bodyCapture{}
		rec.BodyID = newBodyID(c.start)
	}
}

// interrupted marks the record of a request whose serving panicked: a
// failure (500 unless it already says worse), and, once anything was sent,
// of unknown usage.
func (c *proxyCall) interrupted() {
	rec := &c.rec
	if rec.Status < 400 {
		rec.Status = http.StatusInternalServerError
	}
	rec.failed(failRouter, "internal error while serving the request")
	if c.tries > 0 {
		rec.TokensUnknown = true
	}
}

// finish records the request: usage, cost, the body log, metrics and the
// log line, and gives back its quota reservation.
func (c *proxyCall) finish() {
	s, rec, key := c.s, &c.rec, c.key
	rec.LatencyMs = time.Since(c.start).Milliseconds()
	c.releaseSlot() // given back by now on every path; its time counted
	if rec.Backend != "" {
		rec.SlotMs = c.slotMs[rec.Backend]
	}
	checkDetails(rec)
	if c.capture != nil {
		reqJSON, reqText, trunc := requestForLog(c.body, c.form)
		s.bodies.write(bodyEntry{ID: rec.BodyID, Time: rec.Time, KeyID: key.ID, User: key.Name, Model: c.model, Endpoint: c.endpoint,
			Status: rec.Status, Request: reqJSON, RequestTx: reqText, Response: c.capture.response(), Reasoning: c.capture.reasoning.String(),
			Truncated: trunc || c.capture.truncated, Streamed: c.capture.streamed, Answer: c.capture.answer(), LatencyMs: rec.LatencyMs, PromptTokens: rec.PromptTokens, CompletionTokens: rec.CompletionTokens,
			Finish: rec.Finish, ServedBy: rec.ServedBy, Variant: rec.Variant})
		c.capture.release()
	}
	st := settle(settleIn{held: c.quotaHeld, total: rec.TotalTokens, ownUnknown: rec.TokensUnknown, lostUnknown: c.lostUnknown,
		uncounted: rec.Uncounted, chargedHold: rec.ChargedHold, priced: c.pricedTry, requestCharged: rec.RequestCharged, usageMismatch: rec.UsageMismatch})
	rec.TotalTokens, rec.UncountedTokens, rec.TokensUnknown, rec.ChargedHold = st.total, st.uncountedTokens, st.tokensUnknown, st.chargedHold
	rec.Estimated = rec.Estimated || st.estimated
	if c.price != nil {
		rec.Cost = c.price.cost(rec)
	}
	rec.CostPartial = st.costPartial
	if rec.hasReqSum {
		rec.ReqHash = reqDigest(s.fpKey, key.ID, rec.reqSum)
	}
	if !c.journaled {
		if rec.RID == "" {
			rec.RID = randHex(8)
		}
		boundRecord(rec) // as Usage.Record
	}
	// Counted in memory and the hold released in one step (the record
	// counts the real tokens now); disk work after.
	if c.quotaHeld > 0 {
		s.holds.settle(key.ID, dayOf(c.start), satAdd(c.quotaHeld, c.extraHeld), func() { s.usage.addMemory(*rec) })
	} else {
		s.usage.addMemory(*rec)
	}
	// A journaled record is on disk (synced) before its hold is settled, by
	// the ledger. If the ledger can't take it, the usual way: the hold then
	// stays open, and the next start finds this record by its tx or charges
	// the hold.
	if !c.journaled || !s.ledger.settle(c.tx, *rec) {
		s.usage.enqueue(*rec)
	}
	s.obs.observe(c.route.Name, rec)
	s.reqIndex.add(rec) // for feedback on it
	if o := outcomeOf(c.r.Context()); o != nil {
		*o = callOutcome{done: true, status: rec.Status, fail: rec.Fail, replay: c.replay, upstream: c.upstream,
			maybeRan: c.lostUnknown || rec.Uncounted > 0 || rec.TokensUnknown, servedBy: cmp.Or(rec.ServedBy, rec.Model),
			backend429: c.backend429}
	}
	logRecord(rec, c.cfg.LogFormat)
}

// stateful answers a Responses request that continues stored state
// (previous_response_id, conversation) on a model n deployments serve: it
// only works on the deployment holding that state, and the router doesn't
// track which one that is. Checked again on the payload actually sent.
func (c *proxyCall) stateful(n int) {
	c.rec.Status, c.rec.Error = http.StatusBadRequest, "stateful Responses request on a model served by several deployments"
	apiError(c.w, http.StatusBadRequest, "invalid_request_error", "unsupported_parameter", fmt.Sprintf(
		"`%s` is served by %d deployments, and the router can't tell which one holds the stored response or conversation. Send the conversation history with store: false instead of previous_response_id / conversation.", c.model, n))
}

// sizeFor measures the prompt as route r would send it (its model's defaults
// and overrides applied), once per route. A legacy completions batch is
// several prompts: each must fit on its own (largest), all of them count for
// quotas (total).
func (c *proxyCall) sizeFor(r *Route) promptSize {
	key := r.paramsKey()
	if p, ok := c.promptOf[key]; ok {
		return p
	}
	if c.promptOf == nil {
		c.promptOf = map[string]promptSize{}
	}
	if c.form != nil {
		// A form's prompt is its prompt field (image edits, a
		// transcription's hint): text, counted like any other. An image
		// edit's or variation's files (images, mask) are media items, as
		// in a JSON edit; a transcription's audio is its work, charged by
		// its own rule.
		p, _ := c.form.field("prompt") // as forwarded: whitespace counts too
		m := promptMeasure{chars: len(p)}
		if c.endpoint == "/images/edits" || c.endpoint == "/images/variations" {
			m.media = c.form.files()
		}
		c.promptOf[key] = promptSize{m, m}
		return c.promptOf[key]
	}
	body := c.bodyFor(r).body
	c.promptOf[key] = promptSize{measurePrompt(c.endpoint, body), largestMeasure(c.endpoint, body)}
	return c.promptOf[key]
}

// bodyFor is the request as route r sends it (bodyOf). While planning, the
// last one merged is kept for the next route with the same parameters
// (paramsKey: a fallback chain of models with equal defaults merges once);
// otherwise, and for a route with other parameters, it is merged anew.
// Each route's facts (sizeFor, factsFor, its hosted reference) are read
// from it once and kept; the body isn't.
func (c *proxyCall) bodyFor(r *Route) routeBody {
	key := r.paramsKey()
	if key == "" || c.req == nil {
		return routeBody{body: c.req}
	}
	if c.planning && c.planBody.body != nil && c.planKey == key {
		return c.planBody
	}
	rb := bodyOf(c.req, c.endpoint, r)
	if c.planning {
		c.planKey, c.planBody = key, rb
	}
	return rb
}

// planOver reports a request that ended before its plan did: its client
// left, or its max_request_seconds ran out. Planning stops there (checked
// before each candidate): what is left of it (merging each route's
// parameters into the request, measuring it) is work nobody waits for, and
// a long fallback chain over a large request is much of it.
func (c *proxyCall) planOver() bool {
	if !c.stopped {
		c.stopped = c.r.Context().Err() != nil || c.requestSpent()
	}
	return c.stopped
}

// planStopped answers a request planOver stopped.
func (c *proxyCall) planStopped() {
	if c.r.Context().Err() != nil {
		c.rec.Status, c.rec.Error = 499, "client closed request (planning)"
		return
	}
	c.requestTimeout()
}

// estFor and largestFor are the estimates in tokens for attempt a: text
// through the learned ratio of its deployment (calKey), token IDs as given.
// A backend with a tokenizer counts the prompt itself (countedFor): exact
// rather than estimated, when the count succeeds.
func (c *proxyCall) estFor(a attempt) int64 {
	if n, ok := c.countedFor(a); ok {
		return satAdd(n, c.storedFor(a))
	}
	return satAdd(c.s.promptCal.estimateSize(calKey(a), c.sizeFor(a.route).total, a.route.MediaTok), c.storedFor(a))
}
func (c *proxyCall) largestFor(a attempt) int64 {
	if n, ok := c.countedFor(a); ok { // counted only for a single prompt: the largest is the whole
		return satAdd(n, c.storedFor(a))
	}
	return satAdd(c.s.promptCal.estimateSize(calKey(a), c.sizeFor(a.route).largest, a.route.MediaTok), c.storedFor(a))
}

// storedFor is the stored history a Responses continuation makes attempt
// a's backend read again: the size (total tokens) of the response named by
// previous_response_id (or the conversation's latest response), if the router
// saw it in that backend's state domain (sizes are saved with ownership).
// It counts toward the prompt limit, the context check and the quota hold
// like what the request sends, and so does each stored item the input
// references (item_reference): at most its response's output.
// A response or item the router didn't see adds nothing (unsizedRefs).
func (c *proxyCall) storedFor(a attempt) int64 {
	n, _ := c.stored(a)
	return n
}

// unsizedRefs reports whether attempt a's request references a stored item
// whose size the router doesn't know (seen before items were sized, or its
// response reported no usage).
func (c *proxyCall) unsizedRefs(a attempt) bool {
	_, unsized := c.stored(a)
	return unsized
}

func (c *proxyCall) stored(a attempt) (int64, bool) {
	if c.endpoint != "/responses" || c.req == nil {
		return 0, false
	}
	p := c.projOf(a.route)
	domain := a.backend.stateID()
	var n int64
	unsized := false
	// The history a continuation makes the backend read again: unknown is
	// not empty (a quota key is refused, see plan).
	if p.prev != "" {
		size, ok := c.s.owners.sizeKnown(domain, p.prev)
		n, unsized = size, !ok
	}
	if p.conv != "" {
		snap := c.convSnap(domain, p.conv)
		n, unsized = max(n, snap.n), unsized || !snap.known
	}
	for _, id := range p.items {
		size, ok := c.s.owners.sizeKnown(domain, id)
		n = satAdd(n, size)
		unsized = unsized || !ok
	}
	return n, unsized
}

// stateProj is the stored state a route's request names: its
// previous_response_id, conversation and input item references; and
// whether it refers to stored state at all (hasResponseState) or names a
// saved prompt.
type stateProj struct {
	prev, conv string
	items      []string
	state      bool
	prompt     bool
}

// projOf is stateProjFor, once per route.
func (c *proxyCall) projOf(r *Route) stateProj {
	p, ok := c.refsOf[r]
	if !ok {
		p = c.stateProjFor(r)
		if c.refsOf == nil {
			c.refsOf = map[*Route]stateProj{}
		}
		c.refsOf[r] = p
	}
	return p
}

// stateProjFor reads what route r's request names (its defaults and
// overrides applied: a default can add a continuation, an override replace
// or remove one). Only the fields that name stored state are taken through
// the route's parameters, so nothing else is merged or kept: a whole
// effective body per fallback route was a copy of each object it merged,
// held for the whole request outside the body budget.
func (c *proxyCall) stateProjFor(r *Route) stateProj {
	body := make(map[string]json.RawMessage, 4)
	for _, k := range []string{"previous_response_id", "conversation", "input", "prompt"} {
		if v, ok := c.req[k]; ok {
			body[k] = v
		}
	}
	if len(r.Defaults) > 0 || len(r.Overrides) > 0 {
		applyParams(body, c.endpoint, r.Defaults, r.Overrides)
	}
	var p stateProj
	if json.Unmarshal(body["previous_response_id"], &p.prev) != nil {
		p.prev = ""
	}
	p.conv = convID(body["conversation"])
	p.state = hasResponseState(body)
	p.prompt = len(body["prompt"]) > 0 && !rawjson.IsNull(body["prompt"])
	if input := body["input"]; len(input) > 0 && input[0] == '[' {
		p.items, _ = stateRefs(map[string]json.RawMessage{"input": input}) // the input's item references only
	}
	return p
}

// convSnap is the state of a conversation the request was admitted on:
// read the first time it is asked for, then the same for the whole request
// (a conversation can change while it waits; claimConversation checks).
func (c *proxyCall) convSnap(domain, conv string) convSnap {
	k := ownerKey(domain, conv)
	if snap, ok := c.convSnaps[k]; ok {
		return snap
	}
	if c.convSnaps == nil {
		c.convSnaps = map[string]convSnap{}
	}
	c.convSnaps[k] = c.s.owners.convState(domain, conv)
	return c.convSnaps[k]
}

// convBusy reports whether a conversation the request continues had a turn
// in flight when it was admitted.
func (c *proxyCall) convBusy() bool {
	for _, snap := range c.convSnaps {
		if snap.busy {
			return true
		}
	}
	return false
}

// conversationBusy answers a request whose conversation has another turn in
// flight, where its size must be known: it will be once that turn ends.
func (c *proxyCall) conversationBusy() {
	msg := "Another turn on this conversation is still running, and the router needs the conversation's size (a quota, or the model's prompt or context limit) to admit this one. Retry when it has finished."
	c.rec.Status, c.rec.Error = http.StatusConflict, msg
	c.w.Header().Set("Retry-After", "1")
	apiError(c.w, http.StatusConflict, "invalid_request_error", "conversation_busy", msg)
}

// workCost is what an attempt may use, in tokens: its prompt estimate and
// output cap (times n), and for images, transcriptions and speech the
// model's request_tokens per result. Both the quota reservation and the
// ledger's hold use it, so a crash charges the same whether or not the key
// has quotas.
func (c *proxyCall) workCost(a attempt, f prepFact) int64 {
	if !inferenceEndpoints[c.endpoint] {
		// An extra endpoint is charged its request_tokens alone: what its
		// body's fields (a max_tokens, a prompt) mean is its backend's to say.
		return satMul(a.route.ReqTokens, int64(max(f.p.choices, 1)))
	}
	cost := satAdd(satMul(max(f.p.maxTokens, f.p.minTokens), int64(f.p.gens)), c.estFor(a)) // each deployment's own ratio
	if unmetered(c.endpoint) || c.endpoint == "/audio/speech" {
		cost = satAdd(cost, satMul(a.route.ReqTokens, int64(max(f.p.choices, 1))))
	}
	return cost
}

// factsFor is what attempt a's route would send (prepared once per route).
func (c *proxyCall) factsFor(a attempt) prepFact {
	if f, ok := c.prepOf[a.route]; ok {
		return f
	}
	if c.prepOf == nil {
		c.prepOf = map[*Route]prepFact{}
	}
	p, perr := prepareFrom(c.bodyFor(a.route), c.form, c.endpoint, a.route, a.backend, a.upstream, c.stream, c.domains, false)
	c.prepOf[a.route] = prepFact{p, perr != nil, perr}
	return c.prepOf[a.route]
}

// gensOf is how many sequences an attempt asks the engine for at once: what
// it takes of the server's max_concurrent.
func (c *proxyCall) gensOf(a attempt) int64 {
	f := c.factsFor(a)
	if f.bad {
		return 1
	}
	if n := int64(f.p.batch); n > 1 {
		// A batch fills the server, at most: it isn't refused for being
		// larger (the engine runs it in turns), it waits for room.
		if hard := a.backend.limitOf(a.backend.pool()); hard > 0 {
			return min(n, hard)
		}
		return n
	}
	return max(int64(f.p.gens), 1)
}

// hostedRefused answers a request naming a hosted resource (ref) that no
// backend it could go to allows.
func (c *proxyCall) hostedRefused(ref string) {
	c.rec.Status, c.rec.Error = http.StatusForbidden, "hosted resource reference refused: "+ref
	apiError(c.w, http.StatusForbidden, "permission_error", "hosted_resource_not_allowed", fmt.Sprintf(
		"This request refers to a hosted file, vector store, container, audio or saved prompt (%s) of the provider account behind `%s`, which every API key of the router shares. That isn't allowed for this model (hosted_resources).", ref, c.model))
}

// prepRefused answers a request its attempt can't be prepared for.
func (c *proxyCall) prepRefused(perr *prepError) {
	if perr.stateful {
		c.stateful(c.domains)
		return
	}
	c.rec.Status, c.rec.Error = perr.status, perr.msg
	apiError(c.w, perr.status, "invalid_request_error", perr.code, perr.msg)
}

// quotaUnfit is why attempt a can't serve a key with token quotas (its work
// couldn't be counted against them), as the answer to give if no attempt
// can; busy is a conversation with a turn in flight, whose stored items will
// have a size again (answered conversationBusy).
func (c *proxyCall) quotaUnfit(a attempt, f prepFact) (why func(), busy bool) {
	w, rec, endpoint := c.w, &c.rec, c.endpoint
	switch {
	case unmetered(endpoint) && a.route.ReqTokens == 0:
		// Its work couldn't come off the quota: refused rather than free.
		msg := fmt.Sprintf("This API key has token quotas, and `%s` has no request_tokens, so its %s work can't be counted against them. Ask the operator to set request_tokens on the model, or use a key without token quotas.", a.route.Name, endpoint)
		return func() {
			rec.Status, rec.Error = http.StatusForbidden, msg
			apiError(w, http.StatusForbidden, "permission_error", "quota_unmetered", msg)
		}, false
	case c.sizeFor(a.route).total.media > 0 && a.route.MediaTok == 0:
		// media_tokens 0: media isn't counted, so it isn't taken from keys
		// whose quotas would have to count it.
		msg := fmt.Sprintf("This API key has token quotas, and `%s` counts no tokens for images, audio or files (media_tokens: 0), so this request's media can't be counted against them. Send text only, or use a key without token quotas.", a.route.Name)
		return func() {
			rec.Status, rec.Error = http.StatusBadRequest, msg
			apiError(w, http.StatusBadRequest, "invalid_request_error", "media_unmeasured", msg)
		}, false
	case c.unsizedRefs(a):
		// A stored item the router can't size: counted as nothing, it could
		// be any size. Refused, as an uncapped request is.
		if c.convBusy() {
			return nil, true
		}
		return func() {
			msg := "This API key has token quotas, and the request continues or references a stored response, conversation or item whose size the router doesn't know (stored before the router sized it, or its response reported no usage), so it can't be counted. Send its content instead of a reference, or use a key without token quotas."
			rec.Status, rec.Error = http.StatusBadRequest, msg
			apiError(w, http.StatusBadRequest, "invalid_request_error", "item_size_unknown", msg)
		}, false
	case paramEndpoints[endpoint] && !f.p.capped:
		// No cap from the client and none on the model: the hold would be
		// the prompt alone, and one answer could use many times the quota
		// before it is counted. (0 is a cap where it generates nothing:
		// legacy completions' scoring.)
		msg := fmt.Sprintf("This API key has token quotas, and `%s` has no max_output_tokens: send max_tokens (or ask the operator to set max_output_tokens on the model).", a.route.Name)
		return func() {
			rec.Status, rec.Error = http.StatusBadRequest, msg
			apiError(w, http.StatusBadRequest, "invalid_request_error", "max_tokens_required", msg)
		}, false
	}
	return nil, false
}

// plan picks the attempts that can serve the request, reserves its token
// quota, and fails fast when every option is down.
func (c *proxyCall) plan() bool {
	s, w, key, rt, route, endpoint, model, rec := c.s, c.w, c.key, c.rt, c.route, c.endpoint, c.model, &c.rec
	if c.planOver() {
		c.planStopped()
		return false
	}
	c.planning = true
	defer func() { c.planning, c.planKey, c.planBody = false, "", routeBody{} }()
	if endpoint == "/responses" {
		c.domains = len(stateDomains(rt, route, key, endpoint))
	}
	if endpoint == "/responses" && c.req != nil && c.projOf(route).state && c.domains > 1 {
		// As the primary route sends it: an override can remove the state
		// reference (or a default add one; each attempt checks again).
		c.stateful(c.domains)
		return false
	}
	// Candidates that can't serve this request are left out of the plan
	// before availability decides between the rest:
	//   - max_prompt_tokens: the model's prompt limit (protects its backend);
	//   - endpoints: the endpoints the deployment serves;
	//   - unsupported: features the deployment lacks (tools, vision, ...);
	//   - context_tokens: the prompt plus the output cap must fit;
	//   - either limit, with stored history of unknown size (unsizedRefs):
	//     it can't be shown to fit, so it doesn't go there;
	//   - hosted_resources: a request naming a hosted file (or the like) only
	//     goes where that is allowed, so the answer doesn't depend on which
	//     backend's turn it is (prepare still checks the one picked);
	//   - pricing: a model that costs money isn't served while usage records
	//     are being lost (a full or failing disk): what it spent would come
	//     off no quota after a restart. Free models still are.
	// What excluded the last one is kept for the answer if none is left.
	var lacking, hostedDenied, toolDenied string
	toolOf := map[string]string{}   // the provider-run tool a route's request names (providerTool), once per route parameters
	hostedOf := map[string]string{} // the reference a route's request names, once per route parameters
	var noEndpoint, unrecorded, unsizedLimit, uncounted bool
	var uncountable string // why a strict_token_count model's prompt can't be counted exactly
	var promptLimit, promptEst, ctxNeed, ctxHave, gensNeed, gensHave, batchNeed, batchHave int64
	losing, unsound := s.recordingRefused(c.cfg)
	// A candidate the request can't be prepared for (its model's ceiling
	// below min_tokens, ...), and one a quota key can't be served on, are
	// left out of the plan without taking their deployment's place: another
	// route on the same deployment (a fallback with its own cap) is then
	// still considered (engineering audit, ROUTE-003:
	// they took it, and the request was refused though the fallback could
	// serve it). The first of each is kept for the answer if none is left.
	quota := key.DailyTokens > 0 || key.MonthlyTokens > 0
	var firstBad *attempt
	var quotaRefuse func()
	var quotaConvBusy bool
	eligible := func(a attempt) bool {
		if c.planOver() {
			return false // answered below
		}
		if losing && c.durable(a) {
			unrecorded = true
			return false
		}
		if sv := a.backend.serves; len(sv) > 0 && !slicesContains(sv, endpoint) {
			noEndpoint = true
			return false
		}
		if (a.route.PromptMax > 0 || a.backend.context > 0) && c.unsizedRefs(a) {
			unsizedLimit = true
			return false
		}
		if !a.backend.hosted && c.req != nil {
			ref, ok := hostedOf[a.route.paramsKey()]
			if !ok {
				// One too deep to check is refused when prepared, not here.
				ref, _ = hostedRef(c.bodyFor(a.route).body)
				hostedOf[a.route.paramsKey()] = ref
			}
			if ref != "" {
				hostedDenied = ref
				return false
			}
		}
		if !a.backend.provTools && endpoint == "/responses" && c.req != nil {
			tool, ok := toolOf[a.route.paramsKey()]
			if !ok {
				tool = providerTool(c.bodyFor(a.route).body)
				toolOf[a.route.paramsKey()] = tool
			}
			if tool != "" {
				toolDenied = tool
				return false
			}
		}
		// The checks that need nothing sent first: the prompt limit below may
		// send the prompt to the backend's tokenizer (countedFor), which a
		// backend this request can't go to mustn't get, and which would use
		// up the request's one count (the engineering
		// audit's ROUTE-002: it was counted before these).
		f := c.factsFor(a)
		if f.bad {
			// Before anything that may count the prompt: a backend the
			// request can't be prepared for doesn't get it
			// (engineering audit, ROUTE-004: its prompt limit sent
			// it to the tokenizer first).
			if firstBad == nil {
				firstBad = &a
			}
			return false
		}
		if l := firstLacking(a.backend.lacks, f.p.needs); l != "" {
			lacking = l
			return false
		}
		// max_batch_inputs: a batch's inputs are sequences the engine
		// takes on together, while the request holds at most
		// max_concurrent of the server (gensOf); past the model's limit
		// it isn't sent.
		if b := int64(f.p.batch); a.route.BatchMax > 0 && b > a.route.BatchMax {
			batchNeed, batchHave = b, a.route.BatchMax
			return false
		}
		// max_concurrent is a hard limit on sequences: a request
		// generating more at once (n, a batch, best_of) than the server
		// may run can't go there at all (a larger fallback still can).
		if g := int64(f.p.gens); g > 1 {
			if hard := a.backend.limitOf(a.backend.pool()); hard > 0 && g > hard {
				gensNeed, gensHave = g, hard
				return false
			}
		}
		if quota {
			if why, busy := c.quotaUnfit(a, f); busy {
				quotaConvBusy = true
				return false
			} else if why != nil {
				if quotaRefuse == nil {
					quotaRefuse = why
				}
				return false
			}
		}
		if a.route.PromptMax > 0 {
			if e := c.largestFor(a); e > a.route.PromptMax {
				if promptLimit == 0 || a.route.PromptMax < promptLimit {
					promptLimit, promptEst = a.route.PromptMax, e
				}
				return false
			}
		}
		if cw := a.backend.context; cw > 0 {
			if need := satAdd(c.largestFor(a), c.outputNeed(f)); need > cw {
				ctxNeed, ctxHave = need, cw
				return false
			}
		}
		// strict_token_count: a key with token quotas is only served on a
		// prompt counted exactly, so its hold bounds what it uses (principal audit, M2).
		if a.route.StrictCount && keyHasQuota(key) {
			if why := c.countBlocker(a); why != "" {
				uncountable = why
				return false
			}
			if _, ok := c.countedFor(a); !ok {
				uncounted = true
				return false
			}
		}
		return true
	}
	var affRes string
	c.attempts, affRes = planAttemptsAff(rt, route, c.rest, key, &s.disc, eligible, affinityKey(route.Affinity, c.r, c.req), c.canary)
	c.rec.Affinity = affRes
	if c.stopped {
		c.attempts = nil
		c.planStopped()
		return false
	}
	// A candidate the request can't be prepared for (its model's ceiling
	// below the request's min_tokens, ...) is left out while another can
	// take it: the request is refused with that error only when none can
	// (the primary's 400 ended the request though an
	// authorized fallback could serve it: principal audit, M8). It
	// is prepared again when sent, and answers with its error.
	if len(c.attempts) == 0 && firstBad != nil {
		// Answered here, not sent: nothing would be (it went
		// through the attempt loop, where a cooling backend skipped it and
		// the answer was a 503 instead of its error).
		c.prepRefused(c.factsFor(*firstBad).err)
		return false
	}
	if len(c.attempts) == 0 {
		switch {
		case quotaConvBusy:
			// A conversation with a turn in flight: the stored item it
			// references will have a size again.
			c.conversationBusy()
			return false
		case quotaRefuse != nil:
			// An otherwise eligible candidate a quota key can't be served on.
			quotaRefuse()
			return false
		}
		switch {
		case hostedDenied != "":
			c.hostedRefused(hostedDenied)
		case toolDenied != "":
			rec.Status, rec.Error = http.StatusBadRequest, "provider-run tool refused: "+toolDenied
			apiError(w, http.StatusBadRequest, "permission_error", "provider_tools_not_allowed", fmt.Sprintf(
				"This request asks the provider to run a `%s` tool itself (MCP, web search, code interpreter and the like), which no backend of `%s` allows (provider_tools): the router can't check where such a tool connects.", toolDenied, model))
		case unrecorded:
			c.unsound = unsound
			c.storageFailing()
		case uncountable != "":
			rec.Status, rec.Error = http.StatusBadRequest, "prompt can't be counted exactly (strict_token_count): "+uncountable
			apiError(w, http.StatusBadRequest, "invalid_request_error", "exact_count_unavailable", fmt.Sprintf(
				"`%s` admits requests from keys with token quotas only on a prompt counted exactly (strict_token_count), and this one can't be: %s.", model, uncountable))
		case uncounted:
			rec.Status, rec.Error = http.StatusServiceUnavailable, "prompt not counted: the tokenizer failed or couldn't be reached (strict_token_count)"
			w.Header().Set("Retry-After", "5")
			apiError(w, http.StatusServiceUnavailable, "api_error", "token_count_unavailable", fmt.Sprintf(
				"`%s` admits requests from keys with token quotas only on a prompt counted exactly (strict_token_count), and its tokenizer couldn't count this one right now. Retry shortly.", model))
		case lacking != "":
			rec.Status, rec.Error = http.StatusBadRequest, "no backend supports "+lacking
			apiError(w, http.StatusBadRequest, "invalid_request_error", "unsupported_feature", fmt.Sprintf(
				"No backend for `%s` supports %s, which this request uses.", model, strings.ReplaceAll(lacking, "_", " ")))
		case batchHave > 0:
			rec.Status, rec.Error = http.StatusBadRequest, fmt.Sprintf("too many inputs: %d > max_batch_inputs %d", batchNeed, batchHave)
			apiError(w, http.StatusBadRequest, "invalid_request_error", "too_many_inputs", fmt.Sprintf(
				"This request has %d inputs, but `%s` takes at most %d in one request (max_batch_inputs). Send them in smaller batches.", batchNeed, model, batchHave))
		case gensHave > 0:
			rec.Status, rec.Error = http.StatusBadRequest, fmt.Sprintf("too many generations: %d at once > max_concurrent %d", gensNeed, gensHave)
			apiError(w, http.StatusBadRequest, "invalid_request_error", "too_many_generations", fmt.Sprintf(
				"This request asks for %d completions at once (n, prompts or best_of), but the backends of `%s` run at most %d. Ask for fewer, or send several requests.", gensNeed, model, gensHave))
		case unsizedLimit && c.convBusy():
			c.conversationBusy()
		case unsizedLimit:
			c.sizeUnknownForLimit()
		case ctxHave > 0:
			c.contextTooLarge(ctxNeed, ctxHave)
		case promptLimit > 0:
			c.promptTooLarge(promptEst, promptLimit)
		case noEndpoint:
			rec.Status, rec.Error = http.StatusBadRequest, "no backend serves "+endpoint
			apiError(w, http.StatusBadRequest, "invalid_request_error", "unsupported_endpoint", fmt.Sprintf(
				"No backend for `%s` serves %s.", model, endpoint))
		default:
			rec.Status, rec.Error = http.StatusServiceUnavailable, "all backends disabled"
			apiError(w, http.StatusServiceUnavailable, "api_error", "model_unavailable", fmt.Sprintf("Every backend for `%s` is disabled.", model))
		}
		return false
	}
	if c.planOver() {
		c.planStopped() // before anything is reserved
		return false
	}
	if quota {
		// Token quotas count requests in flight too, by what they may use (the
		// prompt estimate plus the output cap), so a burst of requests can't
		// all pass the check before any of them is counted.
		// The check and the reservation are one step (per key), and the
		// reservation is for the costliest attempt the request may make: its
		// model's defaults, overrides and ceiling applied, times n.
		// An attempt whose work couldn't be counted was left out of the plan
		// (quotaUnfit, in eligible): a fallback without a cap mustn't keep a
		// capped primary from serving, nor take its deployment's place.
		need := int64(0)
		for _, a := range c.attempts {
			if f := c.factsFor(a); !f.bad { // a bad one is refused when prepared for real
				need = max(need, c.workCost(a, f))
			}
		}
		if msg := quotaTooSmall(key, need); msg != "" {
			// Not a 429: waiting for the reset wouldn't make it fit.
			rec.Status, rec.Error = http.StatusBadRequest, msg
			apiError(w, http.StatusBadRequest, "invalid_request_error", "quota_too_small", msg)
			return false
		}
		var msg string
		var retry time.Duration
		if !s.holds.reserve(key.ID, c.start, need, func(day, month int64) bool {
			msg, retry = s.tokenQuotaAt(key, c.start, time.Now(), day, month, need) // the arrival's period: the one it's settled into
			return msg == ""
		}) {
			rec.Status, rec.Error = http.StatusTooManyRequests, msg
			w.Header().Set("Retry-After", strconv.Itoa(int(retry.Seconds()+0.999)))
			apiError(w, http.StatusTooManyRequests, "rate_limit_error", "quota_exceeded", msg)
			return false
		}
		c.quotaHeld = need
	}
	// Fail fast when every option is failing its health checks: trying anyway
	// would make the client wait out connect timeouts for a certain error.
	if msg := allDown(c.attempts); msg != "" {
		rec.Status, rec.Error = http.StatusServiceUnavailable, msg
		w.Header().Set("Retry-After", "10")
		apiError(w, http.StatusServiceUnavailable, "api_error", "backend_down", fmt.Sprintf("`%s` is unavailable: %s. Retry shortly.", model, publicMsg(msg, c.attempts)))
		return false
	}
	return true
}

// sizeUnknownForLimit answers a request whose stored history has no known
// size, on a model whose limits it must be shown to fit.
func (c *proxyCall) sizeUnknownForLimit() {
	msg := fmt.Sprintf("The request continues or references a stored response, conversation or item whose size the router doesn't know (stored before the router sized it, or its response reported no usage), and `%s` has a prompt or context limit the request must fit. Send its content instead of a reference.", c.model)
	c.rec.Status, c.rec.Error = http.StatusBadRequest, msg
	apiError(c.w, http.StatusBadRequest, "invalid_request_error", "item_size_unknown", msg)
}

// outputNeed is the output a context check makes room for: the cap, or
// without one, on an endpoint that generates, a single token
// (before, nothing, so a prompt filling the window fitted, and went where no
// answer could follow). An engine's own default (vLLM's and llama.cpp's: the
// rest of the window) isn't known, but it needs at least that. A cap of 0 is
// one (scoring on legacy completions generates nothing), and endpoints that
// don't generate need none.
func (c *proxyCall) outputNeed(f prepFact) int64 {
	switch {
	case f.p.capped:
		return f.p.maxTokens // min_tokens is refused above it (prepareFrom)
	case paramEndpoints[c.endpoint]:
		return max(1, f.p.minTokens) // generates at least min_tokens (vLLM)
	}
	return 0
}

// contextTooLarge answers a request whose prompt and output cap (or the one
// token an uncapped answer needs: outputNeed) don't fit the backend's
// context_tokens.
func (c *proxyCall) contextTooLarge(need, have int64) {
	rec := &c.rec
	rec.Status, rec.RequestedTokens = http.StatusBadRequest, need // nothing was sent: no tokens used
	rec.Error = fmt.Sprintf("request too large: ~%d tokens with the output cap (at least 1) > context_tokens %d", need, have)
	apiError(c.w, http.StatusBadRequest, "invalid_request_error", "context_length_exceeded", fmt.Sprintf(
		"This model's maximum context length is %d tokens. However, you requested about %d tokens (prompt plus max_tokens). Please reduce the length of the messages or the output cap.", have, need))
}

// promptTooLarge answers a request over the model's max_prompt_tokens,
// like OpenAI does for an oversized prompt, so agent frameworks that
// compact on context_length_exceeded do so.
func (c *proxyCall) promptTooLarge(est, limit int64) {
	rec := &c.rec
	rec.Status, rec.RequestedTokens = http.StatusBadRequest, est // nothing was sent: no tokens used
	rec.failed(failPromptLimit, fmt.Sprintf("prompt too large: ~%d tokens > max_prompt_tokens %d", est, limit))
	apiError(c.w, http.StatusBadRequest, "invalid_request_error", "context_length_exceeded", fmt.Sprintf(
		"This model's maximum context length is %d tokens. However, your messages resulted in about %d tokens. Please reduce the length of the messages (limit set on the router for `%s` to protect its backend).", limit, est, c.model))
}

// claimConversation claims attempt a's turn on the conversation it
// continues, just before it is sent. Where the conversation's size protects
// something (protected), the claim checks it is still what the request was
// admitted on: another turn in flight is a 409 (conversation_busy); a size
// that changed while the request waited is checked again (prompt and
// context limits, the quota hold raised by the difference) before it is
// claimed. It sets rec.convTurn.
func (c *proxyCall) claimConversation(a attempt) step {
	s, rec := c.s, &c.rec
	conv := c.projOf(a.route).conv
	if conv == "" {
		return stepOn
	}
	protected := c.key.DailyTokens > 0 || c.key.MonthlyTokens > 0 || a.route.PromptMax > 0 || a.backend.context > 0
	domain := rec.stateDomain
	for range 3 {
		ref, now, res := s.owners.claimTurn(domain, conv, c.convSnap(domain, conv), protected)
		switch res {
		case claimOK:
			if ref.dropped {
				// The size it dropped must not come back after a crash: on
				// disk before the turn is sent, within the request's own
				// limits. Whatever the key: a later protected request would
				// trust the old size. Not sent otherwise.
				deadline := time.Now().Add(ledgerWait)
				if !c.requestBy.IsZero() && c.requestBy.Before(deadline) {
					deadline = c.requestBy
				}
				if err := s.owners.journalTurn(c.r.Context(), ref, deadline); err != nil {
					s.owners.abandonTurn(ref)
					c.releaseSlot()
					switch {
					case c.shuttingDown():
						c.shutdownAnswer("recording the conversation turn")
					case c.r.Context().Err() != nil:
						rec.Status = 499
						rec.failed(failClientGone, "client closed request (recording the conversation turn)")
					case c.requestSpent():
						c.requestTimeout()
					default:
						msg := "The router couldn't record this conversation turn on disk in time, and the conversation's size must survive a restart. Retry shortly."
						rec.Status, rec.Error = http.StatusServiceUnavailable, msg+" ("+err.Error()+")"
						c.w.Header().Set("Retry-After", "5")
						apiError(c.w, http.StatusServiceUnavailable, "api_error", "storage_unavailable", msg)
					}
					return stepDone
				}
			}
			rec.convTurn = ref
			return stepOn
		case claimBusy:
			c.releaseSlot()
			c.conversationBusy()
			return stepDone
		}
		// Changed while it waited: admitted again on what it is now.
		c.convSnaps[ownerKey(domain, conv)] = now
		if st := c.refit(a); st != stepOn {
			return st
		}
	}
	c.releaseSlot()
	c.conversationBusy() // it kept changing
	return stepDone
}

// refit checks attempt a again with the stored history as it is now: the
// unknown-size, prompt and context checks of plan, and the quota hold.
func (c *proxyCall) refit(a attempt) step {
	if c.unsizedRefs(a) {
		c.releaseSlot()
		c.sizeUnknownForLimit()
		return stepDone
	}
	if a.route.PromptMax > 0 {
		if e := c.largestFor(a); e > a.route.PromptMax {
			c.releaseSlot()
			c.promptTooLarge(e, a.route.PromptMax)
			return stepDone
		}
	}
	f := c.factsFor(a)
	if f.bad {
		return stepOn
	}
	if cw := a.backend.context; cw > 0 {
		if need := satAdd(c.largestFor(a), c.outputNeed(f)); need > cw {
			c.releaseSlot()
			c.contextTooLarge(need, cw)
			return stepDone
		}
	}
	if c.quotaHeld > 0 {
		if need := c.workCost(a, f); need > c.quotaHeld {
			more := need - c.quotaHeld
			var msg string
			var retry time.Duration
			if !c.s.holds.reserve(c.key.ID, c.start, more, func(day, month int64) bool {
				msg, retry = c.s.tokenQuotaAt(c.key, c.start, time.Now(), day, month, more)
				return msg == ""
			}) {
				c.releaseSlot()
				c.rec.Status, c.rec.Error = http.StatusTooManyRequests, msg
				c.w.Header().Set("Retry-After", strconv.Itoa(int(retry.Seconds()+0.999)))
				apiError(c.w, http.StatusTooManyRequests, "rate_limit_error", "quota_exceeded", msg)
				return stepDone
			}
			c.quotaHeld = need
		}
	}
	return stepOn
}

// requestTimeout answers a request whose max_request_seconds ran out.
func (c *proxyCall) requestTimeout() {
	c.rec.Status = http.StatusGatewayTimeout
	c.rec.failed(failTimeout, fmt.Sprintf("request time limit: no answer within %ds (max_request_seconds)", c.cfg.MaxRequestSecs))
	if c.lastErr != "" {
		c.rec.Error += "; last attempt: " + c.lastErr
	}
	apiError(c.w, http.StatusGatewayTimeout, "api_error", "request_timeout", fmt.Sprintf(
		"`%s` didn't answer within %ds, the router's limit for one request (max_request_seconds), retries included.", c.model, c.cfg.MaxRequestSecs))
}

// requestSpent reports max_request_seconds run out.
func (c *proxyCall) requestSpent() bool {
	return !c.requestBy.IsZero() && !time.Now().Before(c.requestBy)
}

func (c *proxyCall) releaseSlot() {
	if c.held != nil {
		if c.slotMs == nil {
			c.slotMs = map[string]int64{}
		}
		ms := max(1, time.Since(c.heldAt).Milliseconds()) * max(c.heldUnits, 1)
		c.slotMs[c.held.URL] = satAdd(c.slotMs[c.held.URL], ms)
		c.held.releaseN(c.heldUnits)
		c.held = nil
	}
}

func (c *proxyCall) endProbe() {
	if c.probing != nil {
		c.probing.probing.Store(false)
		c.probing = nil
	}
}

func (c *proxyCall) noteErr(msg string) {
	c.lastErr = msg
	if len(c.rec.AttemptErrors) < 3 {
		c.rec.AttemptErrors = append(c.rec.AttemptErrors, truncate(msg, 200))
	}
}

// attemptDone records how one upstream call ended: in the metrics and in the
// request's attempt log (every call, in order; max_attempts bounds it).
func (c *proxyCall) attemptDone(a attempt, b *binding, o attemptOutcome, status int, sentAt time.Time, msg string) {
	c.s.obs.attempt(a.route.Name, b.label, o)
	if b.APIKey != "" {
		msg = strings.ReplaceAll(msg, b.APIKey, "…")
	}
	msg = strings.TrimPrefix(msg, b.URL+": ") // the entry names the backend already
	c.rec.AttemptLog = append(c.rec.AttemptLog, AttemptInfo{Backend: safeURL(b.URL), Outcome: string(o), Status: status,
		Ms: time.Since(sentAt).Milliseconds(), Error: truncate(msg, 200)})
}

// cutWrites gives the client writeGrace more to take what is written: a
// time limit ended the request (no attempt follows), and cancelling the
// backend doesn't end a write blocked on a client that stopped reading.
func (c *proxyCall) cutWrites() {
	if dw := writerOf(c.r.Context()); dw != nil {
		dw.cut(time.Now().Add(writeGrace))
	}
}

// draining answers a request whose planned backends were all disabled or
// removed (a drain) before it was sent to any of them.
func (c *proxyCall) draining() {
	c.rec.Status = http.StatusServiceUnavailable
	c.rec.failed(failRouter, "every backend planned for the request was disabled or removed before it was sent (drain)")
	c.w.Header().Set("Retry-After", "5")
	apiError(c.w, http.StatusServiceUnavailable, "api_error", "backend_draining", fmt.Sprintf(
		"The backends that `%s` was going to use were taken out of service while this request waited. Send it again.", c.model))
}

// sendable reports whether attempt a may still be sent: the plan is the
// arrival snapshot's, but what has been switched off since isn't started (a
// drain: disabled, or removed, while this request uploaded or waited), nor
// sent for a key revoked or no longer allowed the model meanwhile. Work
// already running is left to finish. Checked before the attempt's journal
// work and again after it (lastCheck). Releases the slot when not.
func (c *proxyCall) sendable(a attempt) step {
	if !c.s.router.Load().dispatchable(a) {
		c.releaseSlot()
		c.fenced = true
		return stepNext
	}
	return c.keyStillValid(a)
}

// lastCheck is sendable after the journal waits, with the client and the
// request's time checked again too.
func (c *proxyCall) lastCheck(a attempt) step {
	if c.r.Context().Err() != nil || c.requestSpent() {
		c.releaseSlot()
		switch {
		case c.shuttingDown():
			c.shutdownAnswer("before the request was sent")
		case c.r.Context().Err() != nil:
			c.rec.Status = 499
			c.rec.failed(failClientGone, "client closed request (before it was sent)")
		default:
			c.requestTimeout()
		}
		return stepDone
	}
	// A 429 noted while this request took its slot or waited on the journal
	// (after the slot's busy check): its window is honored here, and the
	// epoch an answer counts against is read with it, so a success can't
	// clear a newer 429 (principal audit, M7). The slot
	// goes back and the attempt goes last, where it waits or is answered
	// as any busy backend's.
	epoch, busy := a.backend.admission(time.Now().UnixNano())
	if busy && !a.probe {
		c.releaseSlot()
		a.full = true
		c.attempts = append(c.attempts, a)
		return stepNext
	}
	c.sendEpoch = epoch
	return c.sendable(a)
}

// keyStillValid checks the request's key again just before an attempt is
// sent: one revoked meanwhile is refused (401), one no longer allowed the
// model, or this fallback, answered as admission would (404). Nothing is
// sent either way.
func (c *proxyCall) keyStillValid(a attempt) step {
	if c.key.Hash == "" {
		return stepOn // not a stored key: the admin playground's, checked by its session
	}
	k := c.s.keys.current(c.key.Hash)
	if k != nil && k.expired(time.Now()) {
		c.releaseSlot()
		c.rec.Status = http.StatusUnauthorized
		c.rec.failed(failRefused, "the key expired while the request waited")
		apiError(c.w, http.StatusUnauthorized, "invalid_request_error", "key_expired", "The API key expired while this request waited.")
		return stepDone
	}
	if k != nil && k.allows(c.model) && c.routeAllowed(k, a) {
		if k.DailyTokens != c.key.DailyTokens || k.MonthlyTokens != c.key.MonthlyTokens {
			return c.quotaChanged(a, k)
		}
		return stepOn
	}
	c.releaseSlot()
	rec, w := &c.rec, c.w
	if k == nil {
		rec.Status = http.StatusUnauthorized
		rec.failed(failRefused, "the key was revoked while the request waited")
		apiError(w, http.StatusUnauthorized, "invalid_request_error", "invalid_api_key", "The API key was revoked while this request waited.")
		return stepDone
	}
	rec.Status = http.StatusNotFound
	rec.failed(failRefused, "model not in this key's allowlist (changed while the request waited)")
	apiError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf("The model `%s` does not exist.", c.model))
	return stepDone
}

// quotaChanged applies the key's token quotas as they are now (k) to a
// request admitted under others, before it is sent. A
// request admitted with a quota was checked against admission's rules for
// quota-bound work (a cap, a charging unit, measured media and history) and
// holds its costliest attempt: only the count is checked again, its own hold
// counted once; over: 429, as at admission. One admitted without a quota was
// never checked against those rules nor sized for its fallbacks, so it isn't
// sent: 429 quota_changed, and sent again it is admitted in full (an earlier build held the current attempt's count and sent it, uncapped,
// unmetered or with a costlier fallback). Concurrency and RPM were taken at
// admission and stay as they were.
func (c *proxyCall) quotaChanged(a attempt, k *Key) step {
	cur := *c.key
	cur.DailyTokens, cur.MonthlyTokens = k.DailyTokens, k.MonthlyTokens
	switch {
	case keyHasQuota(&cur) && !keyHasQuota(c.key):
		c.releaseSlot()
		c.rec.Status = http.StatusTooManyRequests
		c.rec.failed(failRefused, "token quota added while the request waited")
		c.w.Header().Set("Retry-After", "1")
		apiError(c.w, http.StatusTooManyRequests, "rate_limit_error", "quota_changed",
			"This API key was given token quotas while the request waited; send it again so it is checked against them.")
		return stepDone
	case keyHasQuota(&cur):
		own := satAdd(c.quotaHeld, c.extraHeld)
		var msg string
		var retry time.Duration
		if !c.s.holds.reserve(c.key.ID, c.start, 0, func(day, month int64) bool {
			msg, retry = c.s.tokenQuotaAt(&cur, c.start, time.Now(), max(day-own, 0), max(month-own, 0), own)
			return msg == ""
		}) {
			c.releaseSlot()
			c.rec.Status, c.rec.Error = http.StatusTooManyRequests, msg+" (the key's quota changed while the request waited)"
			c.w.Header().Set("Retry-After", strconv.Itoa(int(retry.Seconds()+0.999)))
			apiError(c.w, http.StatusTooManyRequests, "rate_limit_error", "quota_exceeded", msg)
			return stepDone
		}
	}
	c.key.DailyTokens, c.key.MonthlyTokens = cur.DailyTokens, cur.MonthlyTokens
	return stepOn
}

// storageFailing answers a request for a priced model while usage records
// are being lost.
func (c *proxyCall) storageFailing() {
	if c.unsound {
		c.accountingDegraded()
		return
	}
	c.rec.Status = http.StatusServiceUnavailable
	c.rec.failed(failRouter, "usage records are being lost (storage); priced models and keys with token quotas aren't served meanwhile")
	c.w.Header().Set("Retry-After", "30")
	why := fmt.Sprintf("`%s` costs money per token", c.model)
	if keyHasQuota(c.key) {
		why = "This API key has token quotas"
	}
	apiError(c.w, http.StatusServiceUnavailable, "api_error", "usage_storage_failing", why+
		", and the router can't record usage right now (its storage is full or failing), so it isn't served until that recovers. Unpriced models, for keys without token quotas, still are.")
}

// accountingDegraded answers priced work, or a key with token quotas, while
// the usage history is known incomplete and accounting is "strict".
func (c *proxyCall) accountingDegraded() {
	c.rec.Status = http.StatusServiceUnavailable
	c.rec.failed(failRouter, "usage history incomplete (accounting strict); priced models and keys with token quotas aren't served until an admin acknowledges it")
	c.w.Header().Set("Retry-After", "300")
	why := fmt.Sprintf("`%s` costs money per token", c.model)
	if keyHasQuota(c.key) {
		why = "This API key has token quotas"
	}
	apiError(c.w, http.StatusServiceUnavailable, "api_error", "accounting_degraded", why+
		", and the router found part of its usage history unreadable, so quotas and spend can't be trusted (accounting: strict). It isn't served until an admin repairs or acknowledges that. Unpriced models, for keys without token quotas, still are.")
}

// durable reports whether attempt a is held in the ledger (on disk before it
// is sent, charged after a crash): priced work, and any work of a key with
// token quotas, whose charges a crash mustn't forget either.
func (c *proxyCall) durable(a attempt) bool {
	return a.route.Pricing.paid() || keyHasQuota(c.key)
}

func keyHasQuota(k *Key) bool { return k != nil && (k.DailyTokens > 0 || k.MonthlyTokens > 0) }

// overloaded answers a request the body budget can't take an attempt's
// payload for.
func (c *proxyCall) overloaded() {
	c.releaseSlot()
	c.s.adm.rejected.Add(1)
	c.rec.Status, c.rec.Error = http.StatusServiceUnavailable, "router body budget exhausted (max_buffered_mb)"
	c.w.Header().Set("Retry-After", "2")
	apiError(c.w, http.StatusServiceUnavailable, "api_error", "router_overloaded", fmt.Sprintf(
		"The router is holding %d MB of request and response bodies (max_buffered_mb). Retry shortly.", c.cfg.MaxBufferedMB))
}

// run tries the planned attempts in order until one answers, failover
// bounded by max_attempts and the retry budget.
func (c *proxyCall) run() {
	c.idle = time.Duration(c.cfg.StreamIdleSecs) * time.Second
	c.headerWait = time.Duration(c.cfg.HeaderSecs) * time.Second
	c.payloadHold = &hold{adm: &c.s.adm, limit: c.bufLimit}
	defer func() {
		for _, cancel := range c.cancels {
			cancel(nil)
		}
	}()
	defer func() { c.rec.Attempts = c.tries }()
	defer c.releaseSlot()
	defer c.endProbe()
	defer c.payloadHold.release()
loop:
	for i := 0; i < len(c.attempts); i++ {
		// Failover is bounded per request (max_attempts) and server-wide (retry
		// budget, charged below once an attempt is really sent), so an outage
		// can't multiply upstream work.
		if c.tries > 0 && c.tries >= c.cfg.MaxAttempts {
			break
		}
		if c.requestSpent() {
			// The request's time is spent (a slow failover, a long queue): no
			// further attempt gets a fresh allowance.
			c.releaseSlot()
			c.requestTimeout()
			return
		}
		switch c.takeSlot(i) {
		case stepNext:
			continue
		case stepDone:
			return
		}
		switch c.attempt(i, c.attempts[i]) {
		case stepNext:
			continue
		case stepQuit:
			break loop
		case stepDone:
			return
		}
	}
	rec, w := &c.rec, c.w
	if c.tries == 0 && c.storageOut {
		c.storageFailing() // usage storage started failing after the plan
		return
	}
	if c.tries == 0 && c.fenced {
		c.draining() // its backends were disabled or removed after the plan
		return
	}
	if c.tries == 0 {
		// Every planned backend failed elsewhere before this request reached it.
		rec.Status, rec.Error = http.StatusServiceUnavailable, "every backend went down or into cooldown before the request was sent"
		w.Header().Set("Retry-After", "10")
		apiError(w, http.StatusServiceUnavailable, "api_error", "backend_cooling", fmt.Sprintf(
			"Every backend for `%s` failed recently and is being re-checked. Retry shortly.", c.model))
		return
	}
	if c.lastStatus == http.StatusTooManyRequests {
		// The last backend tried was rate limited, and no other one could be
		// (all tried, or the retry budget is spent): the client gets that
		// 429 and its backoff hint, not a gateway error.
		rec.Status, rec.Error = http.StatusTooManyRequests, c.lastErr
		if ra := c.lastRetryAfter; validRetryAfter(ra) {
			w.Header().Set("Retry-After", ra)
		}
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", "upstream_rate_limited", fmt.Sprintf(
			"The backend for `%s` is rate limited (HTTP 429). Retry later.", c.model))
		return
	}
	if c.quotaOut != "" {
		// Not every backend failed: the key's quota doesn't cover the attempt
		// that may have run and another one.
		rec.Status, rec.Error = http.StatusTooManyRequests, c.lastErr
		w.Header().Set("Retry-After", strconv.Itoa(int(c.quotaRetry.Seconds()+0.999)))
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", "quota_exceeded", fmt.Sprintf(
			"The backend for `%s` failed after the request was sent, which counts against this key's token quota, and what is left doesn't cover another attempt. %s", c.model, c.quotaOut))
		return
	}
	if c.budgetOut {
		// Not every backend failed: the router stopped trying, to spare them
		// during an outage (its retry budget is shared by all requests).
		rec.Status, rec.Error = http.StatusServiceUnavailable, c.lastErr
		w.Header().Set("Retry-After", "1")
		apiError(w, http.StatusServiceUnavailable, "api_error", "retry_budget_exhausted", fmt.Sprintf(
			"The backend for `%s` failed (%s), and the router's retry budget is spent, so no other backend was tried. Retry shortly.", c.model, publicMsg(c.lastErr, c.attempts)))
		return
	}
	rec.Status, rec.Error = http.StatusBadGateway, c.lastErr
	apiError(w, http.StatusBadGateway, "api_error", "upstream_unavailable", fmt.Sprintf("All backends for `%s` failed: %s", c.model, publicMsg(c.lastErr, c.attempts)))
}

// validRetryAfter reports a Retry-After a client can use: delay seconds (up
// to a day) or an HTTP date. Anything else from a backend isn't passed on.
func validRetryAfter(v string) bool {
	if n, err := strconv.Atoi(v); err == nil {
		return n >= 0 && n <= 86400
	}
	_, err := http.ParseTime(v)
	return err == nil
}

// takeSlot reserves attempt i's slot under its deployment's hard
// max_concurrent, waiting in the queue when every option is full (which may
// swap a later option into place i), and re-checks the soft max_load.
func (c *proxyCall) takeSlot(i int) step {
	cfg, w, rec, model := c.cfg, c.w, &c.rec, c.model
	a := c.attempts[i]
	b := a.backend
	// The plan is a snapshot: a backend another request has since seen
	// fail (cooling or down) is skipped, not sent to without a probe.
	if now := time.Now().UnixNano(); !a.probe && (b.coolingAt(now) || b.eng.Load().isDown()) {
		return stepNext
	}
	if a.probe && c.probing == nil {
		if now := time.Now(); !b.claimProbe(now) {
			wait := max(1, int((b.nextProbe.Load()-now.UnixNano()+int64(time.Second)-1)/int64(time.Second)))
			rec.Status, rec.Error = http.StatusServiceUnavailable, "backend cooling down after failures; it is being re-checked"
			w.Header().Set("Retry-After", strconv.Itoa(min(wait, 10)))
			apiError(w, http.StatusServiceUnavailable, "api_error", "backend_cooling", fmt.Sprintf(
				"Every backend for `%s` failed recently and is being re-checked. Retry shortly.", model))
			return stepDone
		}
		c.probing = b.Backend
	}
	// Reserve a slot under the deployment's hard max_concurrent. If it's full
	// and a later option has room, try that first; otherwise wait (bounded
	// by queue_seconds) for whichever usable option frees up first.
	pos, units, ok := b.acquireN(c.gensOf(a))
	if !ok {
		if !a.full && roomLater(c.attempts[i+1:]) {
			a.full = true
			c.attempts = append(c.attempts, a)
			return stepNext
		}
		if c.queueUntil.IsZero() {
			c.queueUntil = time.Now().Add(time.Duration(cfg.QueueSecs) * time.Second)
			if !c.requestBy.IsZero() && c.requestBy.Before(c.queueUntil) {
				c.queueUntil = c.requestBy
			}
		}
		if until, all := busyPast(waitable(c.attempts, i), c.queueUntil); all {
			// Every option said 429 for longer than the request may wait:
			// answer now instead of queueing for nothing.
			c.releaseSlot()
			wait := max(1, int((until-time.Now().UnixNano()+int64(time.Second)-1)/int64(time.Second)))
			rec.Status, rec.Error = http.StatusServiceUnavailable, "every backend answered 429 (rate limited); waiting for its Retry-After"
			w.Header().Set("Retry-After", strconv.Itoa(wait))
			apiError(w, http.StatusServiceUnavailable, "api_error", "backends_busy", fmt.Sprintf(
				"Every backend for `%s` asked the router to slow down (HTTP 429). Retry in %ds.", model, wait))
			return stepDone
		}
		waitStart := time.Now()
		var probes []int
		if a.probe {
			probes = []int{i}
		}
		// One saturated server may only hold so many waiting requests
		// (max_queue_per_server), so it can't take all of max_inflight from
		// the other models: each server the request queues at counts it.
		idx, wunits, err := waitSlot(withQueueBatch(c.r.Context(), c.key.batch()), waitable(c.attempts, i), c.queueUntil, int64(cfg.MaxQueuePerServer), func(k int) int64 { return c.gensOf(c.attempts[k]) }, probes...)
		units = wunits
		rec.QueueMs += time.Since(waitStart).Milliseconds()
		if err == nil && idx != i {
			c.attempts[i], c.attempts[idx] = c.attempts[idx], c.attempts[i]
			a = c.attempts[i]
			b = a.backend
		}
		switch {
		case err == nil:
		case c.shuttingDown():
			c.shutdownAnswer("waiting for a backend slot")
			return stepDone
		case c.r.Context().Err() != nil:
			rec.Status, rec.Error = 499, "client closed request (waiting for a backend slot)"
			return stepDone
		case errors.Is(err, errQueueFull):
			rec.Status, rec.Error = http.StatusServiceUnavailable, fmt.Sprintf("all backends busy: %d requests already waiting for each server", cfg.MaxQueuePerServer)
			w.Header().Set("Retry-After", "5")
			apiError(w, http.StatusServiceUnavailable, "api_error", "backends_busy", fmt.Sprintf(
				"Every backend for `%s` is at its concurrency limit and %d requests are already waiting (max_queue_per_server). Retry shortly.", model, cfg.MaxQueuePerServer))
			return stepDone
		case errors.Is(err, errNoneUsable):
			rec.Status, rec.Error = http.StatusServiceUnavailable, "every backend went down or into cooldown while the request waited"
			w.Header().Set("Retry-After", "10")
			apiError(w, http.StatusServiceUnavailable, "api_error", "backend_down", fmt.Sprintf(
				"Every backend for `%s` became unavailable while the request waited for a slot. Retry shortly.", model))
			return stepDone
		case c.requestSpent():
			c.requestTimeout() // the request's limit ended the wait, not queue_seconds
			return stepDone
		default:
			rec.Status, rec.Error = http.StatusServiceUnavailable, fmt.Sprintf("all backends busy: max_concurrent reached, waited %ds", cfg.QueueSecs)
			w.Header().Set("Retry-After", "5")
			apiError(w, http.StatusServiceUnavailable, "api_error", "backends_busy", fmt.Sprintf(
				"Every backend for `%s` is at its concurrency limit and none freed up within %ds. Retry shortly.", model, cfg.QueueSecs))
			return stepDone
		}
	}
	c.held, c.heldUnits, c.heldAt = b, units, time.Now()
	// Then re-check the soft max_load: concurrent requests may have picked
	// this backend at the same moment. If it's now over and a later option
	// has room, try that first and keep this one as a last resort.
	// The request's own place counts, not the current total: of several
	// arriving together, the first max_load stay. (After a wait in the
	// queue the place isn't known; the total is used then.)
	n := pos
	if n == 0 {
		n = b.inflight.Load()
	}
	now := time.Now().UnixNano()
	if b.maxLoad > 0 && !a.deferred && n+b.eng.Load().queued(now) > b.maxLoad && roomLater(c.attempts[i+1:]) {
		c.releaseSlot()
		a.deferred = true
		c.attempts = append(c.attempts, a)
		return stepNext
	}
	// Likewise a recovering backend's ramp (rampLimit): several requests
	// planned while it was idle would otherwise all land on it at once,
	// the burst slow start is there to prevent. Its only use stays.
	if lim := b.rampLimit(now); lim > 0 && !a.deferred && n > lim && roomLater(c.attempts[i+1:]) {
		c.releaseSlot()
		a.deferred = true
		c.attempts = append(c.attempts, a)
		return stepNext
	}
	return stepOn
}

// prepare builds attempt a's payload (its model's parameters applied) under
// the body budget, checks the stored state it refers to, and notes what it
// changed. It returns the prepared request and what X-LLModelRouter-Applied
// reports.
func (c *proxyCall) prepare(a attempt) (prepared, string, step) {
	req, form, endpoint, rec := c.req, c.form, c.endpoint, &c.rec
	b := a.backend
	// The payload is reserved before it's built (its likely size: the
	// request plus this model's parameters), then set to its real size.
	c.payloadHold.release() // the previous attempt's payload is no longer sent
	estimate, merges := int64(0), int64(0)
	if form != nil {
		estimate = int64(form.size(a.upstream)) // exact: build allocates no more
	} else {
		estimate = payloadEstimate(req, a.route)
		if paramEndpoints[endpoint] {
			// Merging the model's parameters builds new values before the
			// payload is encoded: room for those too.
			merges = mergeEstimate(req, a.route)
			estimate = satAdd(estimate, merges)
		}
	}
	if !c.payloadHold.grow(estimate) {
		c.overloaded()
		return prepared{}, "", stepDone
	}
	// Rebuild the body per attempt: each model applies its own parameters,
	// merged once here for every check below that reads them.
	rb := bodyOf(req, endpoint, a.route)
	prep, perr := prepareFrom(rb, form, endpoint, a.route, b, a.upstream, c.stream, c.domains, true)
	if perr != nil {
		c.releaseSlot()
		c.prepRefused(perr)
		return prepared{}, "", stepDone
	}
	applied := prep.applied
	if form == nil && paramEndpoints[endpoint] {
		prep.rec.record(rec) // what this attempt sends: its model's defaults and overrides
	}
	rec.wantChoices = prep.choices
	rec.jsonOut = prep.jsonOut
	rec.stateDomain = b.stateID()
	if endpoint == "/responses" {
		// Stored state is checked on what this attempt sends (its model's
		// defaults and overrides applied), against this backend's domain:
		// the backend sees the router's credential, not this key.
		if msg, status, code := c.s.stateDenied(rb.body, rec.stateDomain, c.key, c.cfg); msg != "" {
			c.releaseSlot()
			rec.Status, rec.Error = status, msg
			kind := "permission_error"
			if status == http.StatusBadRequest {
				kind = "invalid_request_error"
			}
			apiError(c.w, status, kind, code, upperFirst(msg)+".")
			return prepared{}, "", stepDone
		}
	}
	if !b.hosted && req != nil {
		// Hosted files, vector stores, containers and kept audio belong
		// to the provider account, which every router key reaches with the
		// same credential: the router can't tell whose they are, so they're
		// refused unless the backend allows them (hosted_resources).
		ref, err := hostedRef(rb.body)
		if err != nil {
			c.releaseSlot()
			rec.Status, rec.Error = http.StatusBadRequest, "hosted resource check: "+err.Error()
			apiError(c.w, http.StatusBadRequest, "invalid_request_error", "request_too_complex", "This request is "+err.Error()+": too deep to check for hosted resource references.")
			return prepared{}, "", stepDone
		}
		if ref != "" {
			c.releaseSlot()
			c.hostedRefused(ref)
			return prepared{}, "", stepDone
		}
	}
	for _, h := range []string{"OpenAI-Organization", "OpenAI-Project"} {
		// Not passed on (see send), but not silently: the client can see
		// its scope wasn't used.
		if c.r.Header.Get(h) != "" {
			applied = strings.TrimPrefix(applied+", ignored "+h, ", ")
		}
	}
	if c.r.URL.RawQuery != "" && inferenceEndpoints[endpoint] {
		// Inference calls are defined by their body, so a query string
		// isn't forwarded (see send); say so rather than drop it unseen.
		applied = strings.TrimPrefix(applied+", ignored query string", ", ")
	}
	c.replay = prep.replay
	rec.echoChars = 0
	if prep.echoN > 0 {
		// echo: true repeats each prompt before its completion, once per
		// choice (n): counted as output only if output must be estimated.
		rec.echoChars = int64(c.sizeFor(a.route).total.legacy()) * int64(prep.echoN)
	}
	if endpoint != "/responses" {
		// What is sent decides how many choices the stream must finish (a
		// form's n too: an image edit streams one completed event per image).
		rec.choices = prep.choices
	}
	if form == nil {
		rec.MaxTokens = prep.maxTokens
	}
	rec.MediaInputs = c.sizeFor(a.route).total.media
	if prep.body != nil {
		// Reserved at its largest before it is encoded: what's refused for
		// memory is refused before the memory is used (a value that grew
		// six times as it was escaped once allocated it, then was refused).
		need := satAdd(rawjson.EncodedSize(prep.body), merges) // the merged values are alive while it's encoded
		if !c.payloadHold.set(max(need, c.payloadHold.n)) {
			c.overloaded()
			return prepared{}, "", stepDone
		}
		if perr := prep.encodePayload(); perr != nil {
			c.releaseSlot()
			rec.Status, rec.Error = perr.status, perr.msg
			apiError(c.w, perr.status, "invalid_request_error", perr.code, perr.msg)
			return prepared{}, "", stepDone
		}
		prep.body = nil
	}
	// The payload's capacity, not its length: the allocation is what stays
	// alive until the attempt ends (compacting can leave it a little short).
	if !c.payloadHold.set(int64(cap(prep.payload))) {
		c.overloaded()
		return prepared{}, "", stepDone
	}
	return prep, applied, stepOn
}

// attempt sends attempt a (number i of the plan, its slot held) and handles
// its answer: failing over, answering an error, or relaying it.
func (c *proxyCall) attempt(i int, a attempt) step {
	s, cfg, w, rec, model := c.s, c.cfg, c.w, &c.rec, c.model
	b := a.backend
	prep, applied, st := c.prepare(a)
	if st != stepOn {
		return st
	}

	sent := false // the turn claimed below may have reached the backend (see its defer): not after a failure that proves it didn't (notSent)

	// A client that left (or a shutdown) before anything was sent: nothing
	// reached a backend, so nothing is charged and no attempt is counted.
	if c.r.Context().Err() != nil {
		c.releaseSlot()
		if c.shuttingDown() {
			c.shutdownAnswer("before the request was sent")
			return stepDone
		}
		c.rec.Status = 499
		c.rec.failed(failClientGone, "client closed request (before it was sent)")
		return stepDone
	}
	// The plan left priced models out while usage records were being lost;
	// storage can start failing while a request waits or fails over, so it
	// is checked again on each one sent.
	if refused, unsound := s.recordingRefused(c.cfg); c.durable(a) && refused {
		c.releaseSlot()
		c.storageOut, c.unsound = true, unsound
		return stepNext
	}
	if st := c.sendable(a); st != stepOn {
		return st
	}
	if c.endpoint == "/responses" && c.req != nil {
		// A turn on a conversation (what this attempt sends, defaults and
		// overrides applied), claimed now that it is about to be sent: its
		// size is unknown until this turn's own answer says, and only if no
		// other turn overlapped it. A conversation the backend creates
		// starts one (recordResponse). A turn never sent gives back the
		// size it dropped.
		if st := c.claimConversation(a); st != stepOn {
			return st
		}
		defer func() {
			if sent {
				s.owners.endTurn(rec.convTurn)
			} else {
				s.owners.abandonTurn(rec.convTurn)
			}
			rec.convTurn = turnRef{}
		}()
		// Recording the turn may have taken a while: a client gone or a
		// request out of time since isn't sent.
		if c.r.Context().Err() != nil || c.requestSpent() {
			c.releaseSlot()
			switch {
			case c.shuttingDown():
				c.shutdownAnswer("before the request was sent")
			case c.r.Context().Err() != nil:
				rec.Status = 499
				rec.failed(failClientGone, "client closed request (before it was sent)")
			default:
				c.requestTimeout()
			}
			return stepDone
		}
	}
	if n := c.rec.Uncounted - c.extraHolds; c.quotaHeld > 0 && n > 0 {
		// An earlier attempt may have run, and will be charged its hold: the
		// key's quota must cover that and this attempt, before it is sent.
		need := satMul(c.quotaHeld, int64(n))
		if !s.holds.reserve(c.key.ID, c.start, need, func(day, month int64) bool {
			c.quotaOut, c.quotaRetry = s.tokenQuotaAt(c.key, c.start, time.Now(), day, month, need)
			return c.quotaOut == ""
		}) {
			c.releaseSlot()
			c.noteErr(c.lastErr + " (no retry: the key's token quota doesn't cover another attempt)")
			return stepQuit
		}
		c.extraHeld, c.extraHolds = satAdd(c.extraHeld, need), c.rec.Uncounted
	}
	// Only now is it an attempt (Record.Attempts counts upstream calls):
	// a request refused while being prepared, or by the body budget,
	// neither counts nor spends the retry budget.
	mr := s.modelRetries(c.route.Name) // the model asked for: its fallbacks' retries are its own
	if c.tries > 0 && !spendBoth(mr, &s.retries) {
		c.releaseSlot()
		c.noteErr(c.lastErr + " (no retry: router retry budget exhausted)")
		c.budgetOut = true
		return stepQuit
	}
	if c.tries == 0 {
		s.retries.earn()
		mr.earn()
	}
	wasJournaled := c.journaled
	if c.durable(a) {
		// On disk before it is sent: a crash from here on still charges it
		// (ledger.go). One hold for each attempt that may run.
		hold := satAdd(c.quotaHeld, c.extraHeld)
		if c.quotaHeld == 0 {
			if f := c.factsFor(a); !f.bad {
				hold = satMul(c.workCost(a, f), int64(c.rec.Uncounted+1))
			}
		}
		if c.tx == "" {
			// The ledger's own id for this request: the client's
			// X-Request-Id (rec.ID) may be shared by other requests.
			c.tx = "tx-" + randHex(16)
			c.rec.Tx = c.tx // the record carries it, aborted or not: recovery looks for it
		}
		deadline := time.Now().Add(ledgerWait)
		if !c.requestBy.IsZero() && c.requestBy.Before(deadline) {
			deadline = c.requestBy
		}
		cost := "free"
		if c.pricedTry || a.route.Pricing.paid() {
			cost = "priced" // this attempt, or one before it (a raise replaces the open hold)
		}
		if err := s.ledger.hold(c.r.Context(), ledgerEntry{Tx: c.tx, ID: c.reqID, KeyID: c.key.ID, User: c.key.Name, Model: c.recModel, Tokens: hold, Time: c.start, Cost: cost}, deadline); err != nil {
			if !c.journaled && !errors.Is(err, errHoldNotQueued) && !errors.Is(err, errHoldTooLarge) {
				// Nothing of it was sent: a hold written late is withdrawn.
				// (A raise that failed leaves the earlier hold, settled in
				// finish.)
				s.ledger.abort(c.tx)
			}
			c.releaseSlot()
			c.storageOut = true
			return stepNext
		}
		c.journaled = true
	}
	// The ledger and the conversation may have waited: checked once more,
	// right before it is sent (from here to the send is the boundary a
	// drain or a revocation applies at).
	if st := c.lastCheck(a); st != stepOn {
		if c.journaled && !wasJournaled {
			s.ledger.abort(c.tx)          // this attempt's hold, nothing sent: withdrawn
			c.journaled, c.tx = false, "" // a fallback holds under a new tx (this one is withdrawn)
		}
		return st
	}
	sent = true
	c.tries++
	c.pricedTry = c.pricedTry || a.route.Pricing.paid()
	b.requests.Add(1)
	sentAt := time.Now()
	actx, cancel := context.WithCancelCause(c.r.Context())
	c.cancels = append(c.cancels, cancel)
	var lastByte atomic.Int64
	lastByte.Store(time.Now().UnixNano())
	watchDown(actx, b.eng.Load(), &lastByte, cancel)
	headerTimer := time.AfterFunc(c.headerWait, func() { cancel(errHeaderTimeout) })
	if cfg.MaxGenerationSecs > 0 {
		// A total budget for the attempt, streaming included: a model
		// that loops while still producing output never trips the idle
		// or header limits.
		genTimer := time.AfterFunc(time.Duration(cfg.MaxGenerationSecs)*time.Second, func() { cancel(errGenerationLimit); c.cutWrites() })
		defer genTimer.Stop()
	}
	if !c.requestBy.IsZero() {
		// What is left of max_request_seconds, for this attempt.
		reqTimer := time.AfterFunc(time.Until(c.requestBy), func() { cancel(errRequestLimit); c.cutWrites() })
		defer reqTimer.Stop()
	}
	sentEpoch := c.sendEpoch // read at lastCheck: an answer older than a later failure or 429 doesn't clear it
	resp, err := s.send(actx, c.r, b, c.endpoint, prep.payload, prep.ctype, c.rec.KeyID)
	headerTimer.Stop()
	if err != nil {
		if notSent(err) {
			sent = false // nothing reached the backend: the turn gives back the size it dropped
		}
		return c.sendFailed(a, actx, cancel, err, sentAt)
	}
	if !validFinalStatus(resp.StatusCode) {
		// A status no answer has (000, an unasked-for 101, 700): the
		// transport takes any three digits. Never relayed (WriteHeader
		// panics on some, and none means anything to a client) and never
		// retried: the backend had the request, and may have run it. It
		// counts as possibly run (charged its hold, once: lostUnknown, as
		// sendFailed marks it, not TokensUnknown, which finish would charge
		// a second time as uncounted), the deployment cools,
		// and the reason text, the backend's own bytes, isn't kept.
		resp.Body.Close()
		cancel(nil)
		b.markFailed(fmt.Sprintf("invalid status %d", resp.StatusCode), c.rt.cooldown)
		c.endProbe()
		c.possiblyRan(a)
		rec.Status, rec.Backend = http.StatusBadGateway, b.URL
		rec.failed(failProtocol, fmt.Sprintf("%s: answered with an invalid HTTP status (%d)", b.URL, resp.StatusCode))
		c.attemptDone(a, b, outcomeProtocol, resp.StatusCode, sentAt, rec.Error)
		apiError(w, http.StatusBadGateway, "api_error", "upstream_bad_status", fmt.Sprintf(
			"The backend for `%s` answered with an invalid HTTP status (%d).", model, resp.StatusCode))
		return stepDone
	}
	more := i < len(c.attempts)-1 && c.tries < cfg.MaxAttempts
	if resp.StatusCode == http.StatusNotFound && !a.route.wildcard {
		// On an exact name a 404 is usually the request's own (a wrong
		// path): relayed. But one that says the model doesn't exist is this
		// deployment's: it was removed or renamed there while the server
		// carries on. That deployment is set aside (cooled, so a probe
		// checks it again later) and the next one tried. A peek of the
		// body decides; it's put back for relaying otherwise.
		if modelNotFound(peekBody(resp, cancel)) {
			// Whether or not another option is left: the deployment isn't
			// ready (/ready, metrics) until it answers again. The epoch moves
			// on with the flag set (one transition), so neither the 404
			// relayed below nor an older success can clear it, and a newer
			// one clears all of it.
			b.markModelMissing(b.URL+": "+a.upstream+" not found there (HTTP 404)", c.rt.cooldown)
			if more {
				c.retryElsewhere(a, resp, cancel, sentAt, sentEpoch)
				return stepNext
			}
		}
	}
	if resp.StatusCode == http.StatusForbidden && entitlementDenied(peekBody(resp, cancel)) {
		// The provider says the router's credential may not use this
		// deployment's model (an explicit entitlement code): nothing ran,
		// and the caller can't fix it. The deployment is set aside (cooled,
		// so a probe checks it again later) and the next one tried; on the
		// last attempt the 403 is relayed as before.
		b.markFailed(b.URL+": "+a.upstream+" not permitted for the router's credential (HTTP 403)", c.rt.cooldown)
		if more {
			c.retryElsewhere(a, resp, cancel, sentAt, sentEpoch)
			return stepNext
		}
	}
	if retryable(resp.StatusCode, a.route, c.replay) && more {
		c.retryElsewhere(a, resp, cancel, sentAt, sentEpoch)
		return stepNext
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		// Redirects aren't followed (the key would go wherever the
		// backend points), and one relayed without its Location is of no
		// use to the client: a gateway error. It may still come after the
		// work was done (a 303 to its result, mayHaveRun): uncounted, and
		// on counted work its hold is charged, once (lostUnknown; in earlier builds TokensUnknown, which charged it twice).
		resp.Body.Close()
		cancel(nil)
		b.noteAnswer(resp.StatusCode, "", c.rt.cooldown, sentEpoch)
		c.endProbe()
		c.possiblyRan(a)
		rec.Status, rec.Backend, rec.Error = http.StatusBadGateway, b.URL, fmt.Sprintf("%s: redirected (HTTP %d), not followed", b.URL, resp.StatusCode)
		c.attemptDone(a, b, outcomeGateway, resp.StatusCode, sentAt, rec.Error)
		apiError(w, http.StatusBadGateway, "api_error", "upstream_redirect", fmt.Sprintf(
			"The backend for `%s` answered with a redirect (HTTP %d), which the router doesn't follow. This is a router configuration problem.", model, resp.StatusCode))
		return stepDone
	}
	if resp.StatusCode == http.StatusUnauthorized {
		// The backend refused the router's credential for it, not the
		// client's key: a 401 would tell the client its own key is wrong.
		resp.Body.Close()
		cancel(nil)
		b.noteAnswer(resp.StatusCode, "", c.rt.cooldown, sentEpoch)
		c.endProbe()
		rec.Status, rec.Backend, rec.Error = http.StatusBadGateway, b.URL, b.URL+": the backend refused the router's credential (HTTP 401)"
		c.attemptDone(a, b, outcomeAuth, resp.StatusCode, sentAt, rec.Error)
		apiError(w, http.StatusBadGateway, "api_error", "upstream_auth_failed", fmt.Sprintf(
			"The backend for `%s` refused the router's credential for it (HTTP 401). This is a router configuration problem, not your API key.", model))
		return stepDone
	}
	c.serve(a, prep, applied, resp, actx, cancel, &lastByte, sentAt, sentEpoch)
	return stepDone
}

// validFinalStatus reports a status an answer can have: 2xx to 5xx. The
// transport hands on any three digits, and consumes informational ones
// itself (a 101 reaching here wasn't asked for: the router never upgrades).
func validFinalStatus(code int) bool { return code >= 200 && code <= 599 }

// shuttingDown reports that the request was cancelled by a forced shutdown
// (the server's base context, cause errShutdown), not by the client leaving.
func (c *proxyCall) shuttingDown() bool {
	return errors.Is(context.Cause(c.r.Context()), errShutdown)
}

// shutdownAnswer records and answers (if the client still listens) a request
// a forced shutdown ended before its answer started.
func (c *proxyCall) shutdownAnswer(during string) {
	c.rec.Status = http.StatusServiceUnavailable
	c.rec.failed(failRouter, "router shutting down ("+during+")")
	c.w.Header().Set("Connection", "close")
	c.w.Header().Set("Retry-After", "5")
	apiError(c.w, http.StatusServiceUnavailable, "api_error", "router_shutting_down", "The router is shutting down. Retry shortly.")
}

// sendFailed handles an attempt whose request got no answer: the client
// left, a router limit ran out, or the connection failed (failing over when
// the request can safely be sent again).
func (c *proxyCall) sendFailed(a attempt, actx context.Context, cancel context.CancelCauseFunc, err error, sentAt time.Time) step {
	s, cfg, w, rec, model, endpoint := c.s, c.cfg, c.w, &c.rec, c.model, c.endpoint
	b := a.backend
	c.releaseSlot()
	if c.shuttingDown() {
		// The router cancelled it (a forced shutdown), not the client.
		c.attemptDone(a, b, outcomeRouter, 0, sentAt, "router shutting down")
		c.shutdownAnswer("waiting for the backend's answer")
		if countsWork(endpoint, a.route) && !notSent(err) {
			rec.TokensUnknown = true // sent: the backend may have started on it
		}
		return stepDone
	}
	if c.r.Context().Err() != nil {
		c.attemptDone(a, b, outcomeClientGone, 0, sentAt, "client closed request")
		rec.Status = 499
		rec.failed(failClientGone, "client closed request")
		if countsWork(endpoint, a.route) && !notSent(err) {
			rec.TokensUnknown = true // sent: the backend may have started on it
		}
		return stepDone
	}
	// What the transport proves: with no connection ever
	// handed to the request, nothing of it was written, so the backend can't
	// have started on it, whichever timer ended the wait. Before, the time
	// limits below charged the hold of a request that never left.
	sent := !notSent(err)
	// A response-header limit reached before there was even a connection
	// says nothing about generation: the backend was unreachable in time,
	// like a dial that failed, and another one may take the request.
	unreached := errors.Is(context.Cause(actx), errHeaderTimeout) && !sent
	if cause := context.Cause(actx); (errors.Is(cause, errGenerationLimit) || errors.Is(cause, errHeaderTimeout)) && !unreached {
		c.attemptDone(a, b, outcomeTimeout, 0, sentAt, safeErr(cause, b.APIKey)) // the router's own cause, no upstream bytes
	} else if unreached {
		c.attemptDone(a, b, outcomeTransport, 0, sentAt, fmt.Sprintf("no connection within %s (response_header_seconds)", c.headerWait))
	} else {
		c.attemptDone(a, b, outcomeTransport, 0, sentAt, upstreamErr(c.cfg.ErrorDetail, err, b.APIKey))
	}
	if errors.Is(context.Cause(actx), errRequestLimit) {
		// Like the generation limit below: the request's own budget. An
		// earlier attempt's uncertainty is kept apart (lostUnknown).
		rec.Backend, rec.TokensUnknown = b.URL, sent
		c.requestTimeout()
		return stepDone
	}
	if errors.Is(context.Cause(actx), errGenerationLimit) {
		// The request's own budget, not the backend's fault: no
		// failover (it would start over) and no cooldown.
		rec.Status, rec.Backend, rec.TokensUnknown = http.StatusGatewayTimeout, b.URL, sent
		rec.failed(failTimeout, fmt.Sprintf("generation time limit: no answer within %ds (max_generation_seconds)", cfg.MaxGenerationSecs))
		apiError(w, http.StatusGatewayTimeout, "api_error", "generation_timeout", fmt.Sprintf(
			"`%s` didn't finish within %ds, the router's limit for one answer (max_generation_seconds). Ask for a shorter answer (max_tokens).", model, cfg.MaxGenerationSecs))
		return stepDone
	}
	if errors.Is(context.Cause(actx), errHeaderTimeout) && !unreached {
		// The backend is up but still generating (a non-streamed
		// answer only starts when it's complete). Trying another
		// backend would repeat the same runaway, so stop here. A
		// stream, though, starts with its first output: one that
		// hasn't is held against the backend (a few in a row cool it).
		rec.Status, rec.Backend, rec.TokensUnknown = http.StatusGatewayTimeout, b.URL, true
		rec.failed(failHeaderTimeout, fmt.Sprintf("upstream timeout: no response within %s", c.headerWait))
		if c.stream {
			b.noteSlowStart(rec.Error, c.rt.cooldown, c.headerWait)
		}
		apiError(w, http.StatusGatewayTimeout, "api_error", "upstream_timeout", fmt.Sprintf(
			"`%s` did not start answering within %s. A non-streamed answer only arrives when it's finished, so a very long answer looks like this: use stream: true and/or set max_tokens.", model, c.headerWait))
		return stepDone
	}
	c.lastStatus, c.lastRetryAfter = 0, ""
	msg := upstreamErr(c.cfg.ErrorDetail, err, b.APIKey) // error_detail: its text may quote what the backend sent
	switch {
	case errors.Is(context.Cause(actx), errBackendDown):
		msg = b.URL + ": went down (health checks) before answering"
	case unreached:
		msg = fmt.Sprintf("%s: no connection within %s (response_header_seconds)", b.URL, c.headerWait)
	}
	c.noteErr(msg)
	// A refused connection is definite: nothing listens there. Tell the
	// health checker now, so the requests right behind this one fail
	// fast (or fail over) instead of each discovering it themselves.
	if errors.Is(err, syscall.ECONNREFUSED) && s.scraper != nil {
		if e := b.eng.Load(); e != nil {
			s.scraper.markDown(e, time.Now(), "connection refused")
		}
	}
	b.markFailed(c.lastErr, c.rt.cooldown)
	rec.FailedMs += time.Since(sentAt).Milliseconds()
	cancel(nil) // this attempt is over: stop its health watcher now, not when the request ends
	if !notSent(err) {
		// The backend may have generated before the connection failed:
		// uncertain whatever happens next. If no other attempt answers (none
		// left, or the retry budget stops failover), the request ends with no
		// usage and is charged its hold; an answer served later counts its
		// own usage, and this attempt is charged its hold beside it
		// (uncounted_tokens). See settle.
		c.possiblyRan(a)
	}
	if !c.replay && !notSent(err) {
		// The backend may have done the work before the connection
		// failed; sending it to another would do it (and bill it) twice.
		rec.Status, rec.Backend, c.lostUnknown = http.StatusBadGateway, b.URL, true
		rec.failed(failTransport, msg+" (not retried: the request may have been carried out)")
		apiError(w, http.StatusBadGateway, "api_error", "upstream_error", fmt.Sprintf(
			"The connection to the backend for `%s` failed after the request was sent, and it may have been carried out. It wasn't retried elsewhere, so it isn't done twice.", model))
		return stepDone
	}
	return stepNext
}

// retryElsewhere records a gateway-type error answer the next attempt
// replaces.
func (c *proxyCall) retryElsewhere(a attempt, resp *http.Response, cancel context.CancelCauseFunc, sentAt time.Time, sentEpoch int64) {
	cfg, rec := c.cfg, &c.rec
	b := a.backend
	// Read a little of the error for the record, under a short timer: a
	// backend that sends a 5xx and then stalls must not hold up failover.
	t := time.AfterFunc(2*time.Second, func() { cancel(errStalled) })
	errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	t.Stop()
	resp.Body.Close()
	cancel(nil)
	msg := fmt.Sprintf("%s: HTTP %d", b.URL, resp.StatusCode)
	if m := upstreamErrorText(errBody); m != "" {
		msg += ": " + errDetail(cfg.ErrorDetail, safeSummary(m, b.APIKey))
	}
	c.noteErr(msg)
	c.lastStatus, c.lastRetryAfter = resp.StatusCode, resp.Header.Get("Retry-After")
	c.releaseSlot()
	c.attemptDone(a, b, statusOutcome(resp.StatusCode), resp.StatusCode, sentAt, msg)
	if mayHaveRun(resp.StatusCode, a.route.Pricing.paid()) {
		c.possiblyRan(a) // a gateway error can come after the backend did (and billed) the work
	}
	b.noteAnswer(resp.StatusCode, msg, c.rt.cooldown, sentEpoch)
	if resp.StatusCode == http.StatusTooManyRequests {
		c.backend429 = true
		b.noteBusy(resp.Header.Get("Retry-After"), time.Duration(cfg.MaxBusySecs)*time.Second)
	}
	rec.FailedMs += time.Since(sentAt).Milliseconds()
	c.endProbe()
}

// serve relays the answer attempt a got to the client, notes what it says
// about the backend's health, and settles the request's token counts.
func (c *proxyCall) serve(a attempt, prep prepared, applied string, resp *http.Response, actx context.Context, cancel context.CancelCauseFunc, lastByte *atomic.Int64, sentAt time.Time, sentEpoch int64) {
	cfg, w, rec := c.cfg, c.w, &c.rec
	b := a.backend
	// A success's own usage decides now (an earlier attempt's lost work stays
	// in Uncounted: sendFailed, retryElsewhere). An error answer relayed
	// last keeps the earlier uncertainty, so the hold is still charged.
	if resp.StatusCode == http.StatusTooManyRequests {
		c.backend429 = true
	}
	if resp.StatusCode < 400 {
		rec.TokensUnknown, c.lostUnknown = false, false
	} else if mayHaveRun(resp.StatusCode, a.route.Pricing.paid()) && countsWork(c.endpoint, a.route) {
		// A gateway error relayed as the answer (no attempt was left to
		// replace it) can come after the backend did, and billed, the
		// work, like one that was failed over (retryElsewhere): unknown,
		// so the hold is charged.
		rec.TokensUnknown = true
	}
	// A half-open probe that got a success status stays the only probe,
	// and the backend stays cooling, until the answer shows progress (its
	// first valid event, or a whole valid body): headers alone come from
	// a server whose worker may still be stuck.
	//
	// A success status says little either: a stream's worker can still
	// fail (an in-band error event), and a whole answer can be a failed
	// generation (a Responses object with status "failed"). So a success
	// is judged by its answer, once relay has read it: noting the 200
	// first would clear the failure streak each failure then restarts.
	var progress func()
	deferOK := resp.StatusCode < 300
	if c.probing != nil && c.probing == b.Backend && resp.StatusCode < 300 {
		code := resp.StatusCode
		progress = func() {
			b.noteAnswer(code, fmt.Sprintf("HTTP %d", code), c.rt.cooldown, sentEpoch)
			c.endProbe()
		}
		deferOK = false // the probe's progress noted it
	} else {
		if !deferOK {
			code := resp.StatusCode
			if code == http.StatusInternalServerError && requestFault(peekBody(resp, cancel)) {
				// A 500 whose error says the request was at fault (a
				// provider that reports validation errors as 500): one
				// caller's bad requests mustn't cool the deployment for
				// everyone. Noted like the 400 it should have been.
				code = http.StatusBadRequest
			}
			b.noteAnswer(code, fmt.Sprintf("HTTP %d", resp.StatusCode), c.rt.cooldown, sentEpoch)
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			b.noteBusy(resp.Header.Get("Retry-After"), time.Duration(cfg.MaxBusySecs)*time.Second)
		}
		c.endProbe()
	}
	if c.nativeNote != "" {
		applied = strings.TrimPrefix(c.nativeNote+", "+applied, ", ")
		applied = strings.TrimSuffix(applied, ", ")
	}
	rec.Backend, rec.Applied, c.price = b.URL, applied, a.route.Pricing
	rec.backendLabel = b.label
	rec.HeaderMs = max(1, time.Since(sentAt).Milliseconds())
	rec.UpstreamID = upstreamID(resp.Header, maskable(b.APIKey))
	rec.Picked = pickReason(a, c.route, c.attempts, c.tries)
	c.upstream = a.upstream
	if c.canary != nil && a.route == c.canary {
		rec.Picked = "canary " + a.route.Name // its share of the model's requests
	}
	if a.route != c.route {
		rec.ServedBy = a.route.Name
	}
	if applied != "" {
		// Tell the client its request was changed (a lowered max_tokens
		// explains a finish_reason of "length" it didn't ask for).
		w.Header().Set("X-LLModelRouter-Applied", strings.ReplaceAll(applied, "→", "->"))
	}
	if c.debug { // admin playground only: never exposed to regular API keys
		h := w.Header()
		h.Set("X-LLModelRouter-Backend", b.URL)
		h.Set("X-LLModelRouter-Upstream-Model", a.upstream)
		h.Set("X-LLModelRouter-Route", a.route.Name)
	}
	rec.counts, rec.errMode = countsWork(c.endpoint, a.route), cfg.ErrorDetail
	rec.lenientFinish = a.backend.lenientFinish
	rec.wantSSE = c.wantsEvents()
	rec.textOut = textTranscript[strings.ToLower(c.formatAsked())]
	streamed, stalled := c.s.relay(w, resp, rec, prep.injected, prep.usage, c.start, c.capture, c.idle, actx, cancel, lastByte, b.APIKey, cfg, progress)
	c.endProbe() // a probe without progress ends here; the backend keeps cooling
	if rec.UpstreamTTFTMs > 0 {
		// The same first output, timed from when the serving attempt was sent:
		// the backend's own latency, without upload, queueing, journaling or
		// earlier attempts.
		rec.AttemptTTFTMs = max(1, rec.UpstreamTTFTMs-sentAt.Sub(c.start).Milliseconds())
	}
	if rec.Error != "" && b.APIKey != "" {
		rec.Error = strings.ReplaceAll(rec.Error, b.APIKey, "…") // the backend may echo its own credential
	}
	c.attemptDone(a, b, servedOutcome(resp.StatusCode, rec, stalled), resp.StatusCode, sentAt, rec.Error)
	switch {
	case stalled:
		b.markFailed(rec.Error, c.rt.cooldown)
	case rec.inband == errServer:
		// Like an HTTP 500 (see noteAnswer): a few in a row cool it down.
		b.noteAnswer(http.StatusInternalServerError, rec.Error, c.rt.cooldown, sentEpoch)
	case rec.inband == errRateLimit:
		b.noteBusy("", time.Duration(cfg.MaxBusySecs)*time.Second)
	case rec.inband == errAborted:
		// The engine dropped the generation (a restart, a cancel): a
		// failed request, but no evidence for or against the backend.
	case deferOK && rec.Status < 400 && (rec.Error == "" || (rec.Fail == failClientGone && rec.inband == "" && streamed > 0)):
		// A success the answer bore out: whole, or generating until the
		// client stopped reading. A stream keeps its 200 whatever happens
		// after: one that failed otherwise (an error event of another kind,
		// cancelled before any output, cut off by the router) proves
		// nothing about the backend, and health is left as it was.
		b.noteAnswer(resp.StatusCode, fmt.Sprintf("HTTP %d", resp.StatusCode), c.rt.cooldown, sentEpoch)
	}
	c.estimateUsage(a, streamed, resp.StatusCode < 300)
	c.releaseSlot()
	if rec.abort {
		// A binary answer was cut off after its headers went out. The
		// deferred bookkeeping still runs; net/http closes the connection
		// without a clean end, so the client knows the file is incomplete.
		panic(http.ErrAbortHandler)
	}
}

// unseenInput reports whether attempt a's backend read input the request
// doesn't carry: stored history (a previous response, a conversation, item
// references) or a saved prompt. Its prompt_tokens then count more than the
// request's characters, and would teach the estimate a ratio that's wrong
// for every request after it.
func (c *proxyCall) unseenInput(a attempt) bool {
	if c.endpoint != "/responses" || c.req == nil {
		return false
	}
	p := c.projOf(a.route)
	return p.state || p.prompt
}

// estimateUsage fills in the token counts a served answer didn't report
// (streamed: the content deltas relayed), and teaches the prompt estimate
// the serving model's ratio.
func (c *proxyCall) estimateUsage(a attempt, streamed int64, accepted bool) {
	rec, form := &c.rec, c.form
	b := a.backend
	if m := c.sizeFor(a.route).total; form == nil && (a.route.PromptMax > 0 || b.context > 0) && m.tokens == 0 && m.media == 0 {
		// Learned whenever an estimate decides something: the prompt
		// limit, or whether the prompt fits the backend's context. Only
		// from text: a prompt of token IDs says nothing about the ratio,
		// nor one with media (what an image cost isn't text's ratio).
		c.chars = m.chars
	}
	if c.chars > 0 && !rec.Estimated && rec.PromptTokens > 0 && rec.Error == "" && !c.unseenInput(a) {
		c.s.promptCal.learn(calKey(a), c.chars, rec.PromptTokens) // the serving deployment's ratio
	}
	// The prompt estimated the same way max_prompt_tokens does (inline
	// images and audio count ~1k tokens, not their base64 size).
	estPrompt := func() int64 {
		if form == nil {
			return c.estFor(a)
		}
		return 0
	}
	if streamed > 0 && (rec.TotalTokens == 0 || rec.outputUnknown || rec.inputUnknown) {
		// The stream ended before usage arrived (usually the client left),
		// or its usage had a count that couldn't be read: estimate what's
		// missing rather than record zero (~1 token per streamed delta),
		// and keep what the backend did report.
		if rec.TotalTokens == 0 || rec.inputUnknown {
			rec.PromptTokens = estPrompt()
		}
		if rec.TotalTokens == 0 || rec.outputUnknown {
			rec.CompletionTokens = streamed
		}
		rec.TotalTokens, rec.Estimated = rec.PromptTokens+rec.CompletionTokens, true
		if rec.outputUnknown || rec.inputUnknown {
			rec.TokensUnknown = false
		}
	}
	if streamed == 0 && rec.TokensUnknown && rec.Status < 400 && (rec.Estimated || rec.inputUnknown) {
		// A whole answer came back without (readable) usage: relay
		// estimated its output if that was missing; add the prompt the
		// same way unless the backend reported it.
		if rec.PromptTokens == 0 || rec.inputUnknown {
			rec.PromptTokens = estPrompt()
		}
		rec.TokensUnknown, rec.Estimated = false, true
		rec.TotalTokens = rec.PromptTokens + rec.CompletionTokens
	}
	if accepted && paramEndpoints[rec.Endpoint] && streamed == 0 && rec.TotalTokens == 0 && !rec.Estimated && !rec.TokensUnknown && form == nil {
		// Accepted (a success status), then nothing counted: the client left,
		// or the answer broke off, before any output and before usage. The
		// backend still read the prompt (prefill is often most of the work),
		// so that is charged, estimated, rather than a known zero: else
		// abandoning requests at the first chunk would cost no quota.
		rec.PromptTokens = estPrompt()
		rec.TotalTokens, rec.Estimated = rec.PromptTokens, true
	}
	if n := a.route.ReqTokens; n > 0 && accepted && (unmetered(rec.Endpoint) || rec.Endpoint == "/audio/speech") && rec.Status < 400 && (rec.TotalTokens == 0 || rec.Estimated) {
		// No usage reported: the model's declared charge per result.
		results := int64(1)
		if f := c.factsFor(a); !f.bad {
			results = int64(max(f.p.choices, 1))
		}
		if rec.results > 0 {
			results = int64(rec.results) // what a buffered image answer delivered (fewer than asked: partial)
		}
		rec.PromptTokens, rec.CompletionTokens = 0, 0
		rec.TotalTokens, rec.Estimated, rec.RequestCharged, rec.TokensUnknown = satMul(n, results), true, true, false
	}
	if n := a.route.ReqTokens; n > 0 && rec.imageUsages > 1 && rec.Status < 400 {
		// Several images' usage, uncertain (inspectEvent): at least the
		// model's declared charge for each image delivered.
		if floor := satMul(n, int64(max(rec.results, 1))); rec.TotalTokens < floor {
			rec.TotalTokens, rec.Estimated = floor, true
		}
	}
	if accepted && rec.Endpoint == "/audio/speech" && rec.TotalTokens == 0 && rec.Status < 400 && form == nil {
		// Speech answers with audio and no usage: its input text is charged,
		// estimated, so a key's quota still moves (output audio isn't
		// guessed from its bytes).
		rec.PromptTokens = c.estFor(a)
		rec.TotalTokens, rec.Estimated = rec.PromptTokens, true
	}
	if tokenEndpoints[rec.Endpoint] && rec.TokensUnknown && !rec.Estimated && rec.Status < 400 && form == nil {
		// Embeddings, rerank or score without usage: the input is all
		// there is to count (and quotas must count something).
		rec.PromptTokens = c.estFor(a)
		rec.TotalTokens, rec.Estimated, rec.TokensUnknown = rec.PromptTokens, true, false
	}
	if rec.knownTotal > rec.TotalTokens {
		// The backend's own total, reported without its split: the parts
		// were estimated, and don't add up to it (cost partial).
		rec.TotalTokens, rec.UsageMismatch = rec.knownTotal, true
	}
}

// formatAsked is the request's response_format as a string (a form field,
// or a JSON body's), "" when not set.
func (c *proxyCall) formatAsked() string {
	if c.form != nil {
		return c.form.value("response_format")
	}
	var f string
	if c.req != nil && json.Unmarshal(c.req["response_format"], &f) == nil {
		return f
	}
	return ""
}

// wantsEvents reports whether a media request asked for its answer as
// events: speech with stream_format "sse", images and transcriptions with
// stream: true (mediaStreams).
func (c *proxyCall) wantsEvents() bool {
	if c.endpoint != "/audio/speech" {
		return c.stream
	}
	var f string
	if c.req != nil && json.Unmarshal(c.req["stream_format"], &f) == nil {
		return f == "sse"
	}
	return false
}

// peekBody reads the start of an answer's body (at most 4 KB, giving up after
// 2 s) and puts it back for relaying.
func peekBody(resp *http.Response, cancel context.CancelCauseFunc) []byte {
	t := time.AfterFunc(2*time.Second, func() { cancel(errStalled) })
	peek, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	t.Stop()
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(peek), resp.Body), resp.Body}
	return peek
}

// requestFault reports an error body that says the request was at fault
// (invalid_request_error, BadRequestError, a 4xx code, ...: errorKind), in
// OpenAI's {"error": {...}} shape or vLLM's flat one.
func requestFault(body []byte) bool {
	k := errorKind(rawjson.Obj(body, "error"))
	if k == "" {
		k = errorKind(body)
	}
	return k == errClient
}
