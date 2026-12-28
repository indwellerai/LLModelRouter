package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"llmodelrouter/internal/rawjson"
)

// maxUpstreamHeaderBytes bounds one upstream answer's headers.
const maxUpstreamHeaderBytes = 1 << 20

func newClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		Proxy:               proxyUnlessLocal,
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		// Response headers aren't counted in max_buffered_mb: bounded here
		// (Go's default is 10 MB each) so a broken upstream or proxy can't
		// make every admitted request hold that much. API headers are a few KB.
		MaxResponseHeaderBytes: maxUpstreamHeaderBytes,
		// No ResponseHeaderTimeout: proxy() enforces response_header_seconds per
		// request (it's configurable, and the error names the likely cause).
	},
		// Never follow redirects: a POST would be replayed (or turned into a GET)
		// against a host the config doesn't name. The attempt then fails over,
		// or answers 502 (proxyCall.attempt): the 3xx itself isn't relayed.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// proxyUnlessLocal applies HTTP_PROXY/HTTPS_PROXY (for cloud backends) but
// never to backends on this machine or the local network: a proxy set for
// internet access would otherwise carry LAN inference traffic (or fail to
// reach it) unless every address was listed in NO_PROXY.
func proxyUnlessLocal(r *http.Request) (*url.URL, error) {
	if isLocalHost(r.URL.Hostname()) {
		return nil, nil
	}
	return http.ProxyFromEnvironment(r)
}

// isLocalHost reports whether host is loopback, private, link-local, or a
// single-label / .local name (mDNS, /etc/hosts).
func isLocalHost(host string) bool {
	if a, err := netip.ParseAddr(host); err == nil {
		a = a.Unmap()
		return a.IsLoopback() || a.IsPrivate() || a.IsLinkLocalUnicast() || a.IsUnspecified()
	}
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	return h == "localhost" || !strings.Contains(h, ".") || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".lan") || strings.HasSuffix(h, ".internal")
}

// keyAddressOK enforces the key's allowed_ips, answering 403
// when the request's client address isn't in them or can't be known (it
// came through a proxy that isn't in trusted_proxies, which would hide every
// client behind the proxy's own address). A valid key from the wrong place
// isn't a guess, so it isn't throttled; it raises an alert (a leaked key, or
// a client that moved), at most hourly per key.
func (s *Server) keyAddressOK(w *outcomeWriter, r *http.Request, key *Key) bool {
	if len(key.AllowedIPs) == 0 {
		return true
	}
	peer := remoteIP(r)
	if forwarded(r) && !inPrefixes(peer, s.cfg.Load().trusted) {
		rejectEarly(w, r)
		apiError(w, http.StatusForbidden, "permission_error", "ip_unverifiable", fmt.Sprintf(
			"This API key only works from certain addresses (allowed_ips), and this request came through a proxy (%s) that isn't in trusted_proxies, so the router can't tell where it came from. Ask the operator to list the proxy in trusted_proxies.", peer))
		return false
	}
	ip := s.clientIP(r)
	if key.allowsIP(ip) {
		return true
	}
	rejectEarly(w, r)
	apiError(w, http.StatusForbidden, "permission_error", "ip_not_allowed", fmt.Sprintf(
		"This API key doesn't work from %s (allowed_ips). Ask the operator to add the address, or use the key from an allowed one.", ip))
	s.alert("key_ip_refused", "Key used from a disallowed address: "+key.Name,
		fmt.Sprintf("API key %q (%s…) was used from %s, which isn't in its allowed_ips. If that isn't one of its clients, the key may have leaked: rotate it.", key.Name, key.Prefix, ip),
		"key_ip:"+key.ID, time.Hour)
	return false
}

func (s *Server) handleV1(rw http.ResponseWriter, r *http.Request) {
	w := &outcomeWriter{ResponseWriter: rw}
	start, reqID, keyID := time.Now(), requestID(r), ""
	defer func() {
		if !w.observed && w.status >= 400 {
			s.obs.reject(rejectReason(w.status))
			// A request refused before it was routed (and so recorded):
			// one metadata line, findable by the request ID the client
			// got. Unauthenticated ones (401, and 429 once failures are
			// throttled) are rate-limited (rejectLog).
			if line, ok := s.rejects.allow(keyID == ""); ok {
				log.Printf("%s reject %s %q %d %s %dms key=%s%s", reqID, r.Method, truncate(r.URL.Path, 120), w.status,
					cmp.Or(w.code, "-"), time.Since(start).Milliseconds(), cmp.Or(keyID, "-"), line)
			}
		}
	}()
	// Every answer, early errors and model lists included, carries the
	// request ID the log records (proxy reuses it).
	r.Header.Set("X-Request-Id", reqID)
	w.Header().Set("X-Request-Id", reqID)
	setCORS(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	// API keys are random 192-bit tokens the router generates, so a valid one
	// is accepted even from a throttled address: one bad client behind a shared
	// IP (proxy, NAT) must not lock out everyone else there. Only failures are
	// throttled.
	key, viaPrev := s.keys.LookupToken(bearer(r), time.Now())
	if key == nil {
		if s.throttled(w, r) {
			return
		}
		s.throttle.fail(s.clientIP(r))
		rejectEarly(w, r)
		apiError(w, http.StatusUnauthorized, "invalid_request_error", "invalid_api_key", "Missing or invalid API key.")
		return
	}
	keyID = key.ID
	if viaPrev {
		// The token the key had before it was rotated: works until then,
		// and says so.
		w.Header().Set("X-LLModelRouter-Key-Rotated", key.PrevUntil.UTC().Format(time.RFC3339))
	}
	if !s.keyAddressOK(w, r, key) {
		return
	}
	rt, unpin := s.useRouter()
	defer unpin()
	if key.expired(time.Now()) && !(r.Method == http.MethodGet && r.URL.Path == "/v1/me") {
		// A real key past its date: no guess to throttle, and the holder
		// learns why (its own page still answers, below).
		rejectEarly(w, r)
		apiError(w, http.StatusUnauthorized, "invalid_request_error", "key_expired", fmt.Sprintf("This API key expired on %s. Ask the operator for a new one, or to extend it.", key.Expires.Local().Format("2006-01-02 15:04 MST")))
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/responses/") {
		rejectEarly(w, r)
		apiError(w, http.StatusBadRequest, "invalid_request_error", "unsupported_operation",
			"Retrieving, cancelling or deleting stored responses isn't supported through the router (it can't tell which backend holds them). Use stream: true, or store: false.")
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v1/me" {
		// The key holder's own page (me.go). Admitted router-wide like a
		// model list, so polling can't pile up, but it takes none of the
		// key's own limits (max_concurrent, rpm): checking why requests are
		// refused mustn't use up what's left, nor make a request fail.
		done, ok := s.admitInflight(w, r, rt.cfg)
		defer done()
		if !ok {
			return
		}
		s.handleMe(w, r, key, rt)
		return
	}
	if r.Method == http.MethodGet && (r.URL.Path == "/v1/models" || strings.HasPrefix(r.URL.Path, "/v1/models/")) {
		// Model lists count against max_inflight and the key's concurrency
		// like inference does (a list can be tens of thousands of names), and
		// a client that stops reading can't hold the handler.
		cfg := rt.cfg
		done, ok := s.admitInflight(w, r, cfg)
		defer done()
		if !ok {
			return
		}
		release, ok := s.keys.acquire(key, keyShareLimit(cfg))
		if !ok {
			apiError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "Too many concurrent requests for this key.")
			return
		}
		defer release()
		// A model list is a request like any other for the key's requests-
		// per-minute limit (token quotas are for inference only).
		if ok, wait := s.keys.allowRate(key, time.Now()); !ok {
			w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds()+0.999)))
			apiError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", fmt.Sprintf("Rate limit reached for this key (%d requests per minute). Retry in %ds.", key.RPM, int(wait.Seconds()+0.999)))
			return
		}
		if id, ok := strings.CutPrefix(r.URL.Path, "/v1/models/"); ok {
			s.getModel(w, key, rt, id)
		} else {
			s.listModels(w, key, rt)
		}
		return
	}
	// The Files and Batch APIs (files.go, batches.go) and
	// feedback: localV1Path.
	if p, _ := strings.CutPrefix(r.URL.Path, "/v1"); localV1Path(p) {
		switch {
		case p == "/files" || strings.HasPrefix(p, "/files/"):
			s.handleFiles(w, r, key, rt.cfg)
		case p == "/batches" || strings.HasPrefix(p, "/batches/"):
			s.handleBatches(w, r, key, rt.cfg)
		default:
			s.handleFeedback(w, r, key, rt.cfg)
		}
		return
	}
	if r.Method != http.MethodPost {
		rejectEarly(w, r)
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", fmt.Sprintf("Unknown endpoint %s %s.", r.Method, r.URL.Path))
		return
	}
	s.proxy(w, r, key, rt, false)
}

// localV1Path reports whether a path below /v1 (p, without the /v1) is
// served by the router itself, whatever the method: never sent to a backend,
// so extra_endpoints can't name one.
func localV1Path(p string) bool {
	switch {
	case p == "/files" || strings.HasPrefix(p, "/files/"),
		p == "/batches" || strings.HasPrefix(p, "/batches/"),
		p == "/feedback":
		return true
	}
	return false
}

// callOutcome is how a request the router sent to itself ended (batch lines,
// shadows, replays): what its record says, which the HTTP status alone
// doesn't. The caller puts one in the request's context
// (withOutcome); finish fills it. A request refused before it was recorded
// (admission, an unreadable body) leaves it unfilled (done false).
type callOutcome struct {
	done     bool
	status   int
	fail     string // Record.Fail: set on a failure, also after a committed 200 (a stream that broke off)
	maybeRan bool   // an attempt failed after it may have reached a backend: its work may have been done
	replay   bool   // the payload sent was safe to send again (replaySafe)
	servedBy string // the route that answered: the fallback model, else the model asked for
	upstream string // the model name the serving backend was sent
	// backend429: a backend answered 429 (not the router's own limits).
	// Usually sent before any work, but not provably.
	backend429 bool
}

// ok is a request that was answered in full.
func (o *callOutcome) ok() bool {
	return o.done && o.status >= 200 && o.status < 300 && o.fail == ""
}

type outcomeCtxKey struct{}

func withOutcome(ctx context.Context) (context.Context, *callOutcome) {
	o := &callOutcome{}
	return context.WithValue(ctx, outcomeCtxKey{}, o), o
}

func outcomeOf(ctx context.Context) *callOutcome {
	o, _ := ctx.Value(outcomeCtxKey{}).(*callOutcome)
	return o
}

// maxModelName bounds the `model` field of a request.
const maxModelName = 256

func (s *Server) proxy(w http.ResponseWriter, r *http.Request, key *Key, rt *Router, debug bool) {
	// One request's way through the router (see proxyCall): admitted, its
	// body read and parsed, then recorded from begin to finish while its
	// attempts are planned and run. Each phase answers the client itself
	// when it ends the request.
	c := s.newCall(w, r, key, rt, debug)
	defer c.close()
	if !c.admit() || !c.readBody() || !c.parse() {
		return
	}
	c.chooseVariants()
	c.begin()
	if c.canary != nil {
		c.rec.Variant = "canary"
		w.Header().Set("X-LLModelRouter-Variant", "canary")
		s.countVariant(c.model, "canary")
	}
	if si := shadowOf(r.Context()); si != nil && key == shadowKey {
		c.rec.Variant, c.rec.ShadowOf, c.rec.ShadowFor = "shadow", si.of, si.model
	}
	if bi := batchLineOf(r.Context()); bi != nil {
		c.rec.BatchID, c.rec.CustomID = bi.batch, bi.custom
	}
	if id := replayOf(r.Context()); id != "" && key.ID == replayKey.ID {
		c.rec.Variant, c.rec.ReplayOf = "replay", id
	}
	defer func() {
		// A panic still records the request, and never as a success: one
		// that was sent may have run (its hold is charged, not settled at
		// nothing). Then it goes on, so net/http ends the connection and
		// logs it. The binary cut-off (ErrAbortHandler) recorded its own
		// failure.
		if p := recover(); p != nil {
			if p != http.ErrAbortHandler {
				c.interrupted()
			}
			c.finish()
			panic(p)
		}
		c.finish()
		c.launchShadow()
	}()
	if !c.plan() {
		return
	}
	c.run()
}

// routeBody is a request as one route sends it, before what depends on the
// backend (the cap's spelling, the model name): its model's defaults and
// overrides applied, on the endpoints that take them (paramEndpoints), and
// what they changed (for Record.Applied). With none to apply it is the
// request itself: shared, not copied, and never edited.
type routeBody struct {
	body    map[string]json.RawMessage
	applied string
}

func bodyOf(req map[string]json.RawMessage, endpoint string, r *Route) routeBody {
	if req == nil || !paramEndpoints[endpoint] || (len(r.Defaults) == 0 && len(r.Overrides) == 0) {
		return routeBody{body: req}
	}
	body := make(map[string]json.RawMessage, len(req)+len(r.Defaults))
	for k, v := range req {
		body[k] = v
	}
	// The request is in the OpenAI spellings already (parse): defaults and
	// overrides are put in them too before they're merged, so a default
	// n_predict yields to the client's max_tokens and an override n_predict
	// replaces it, as their OpenAI spellings would (before,
	// either was refused as a conflict). Copies: the route's maps are shared.
	return routeBody{body, applyParams(body, endpoint, canonicalParams(r.Defaults, endpoint, false), canonicalParams(r.Overrides, endpoint, true))}
}

// canonicalParams is a route's defaults or overrides in the OpenAI spellings
// for endpoint (normalizeNative), or p itself when it has nothing to change.
// The config load refused what can't be translated (validateParams).
// override: a null n_predict or n_cmpl removes the field it stands for (the
// cap, n), as a null override of that field would (before,
// it was dropped, and the client's cap was sent as it came).
func canonicalParams(p map[string]json.RawMessage, endpoint string, override bool) map[string]json.RawMessage {
	_, a := p["n_predict"]
	_, b := p["n_cmpl"]
	if !a && !b {
		return p
	}
	c := maps.Clone(p)
	if override && paramEndpoints[endpoint] {
		if v, ok := c["n_predict"]; ok && rawjson.IsNull(v) {
			delete(c, "n_predict")
			if _, set := c[endpointCapKeys[endpoint][0]]; !set {
				c[endpointCapKeys[endpoint][0]] = json.RawMessage("null")
			}
		}
		if v, ok := c["n_cmpl"]; ok && rawjson.IsNull(v) {
			delete(c, "n_cmpl")
			if _, set := c["n"]; !set && endpoint != "/responses" {
				c["n"] = json.RawMessage("null")
			}
		}
	}
	if _, perr := normalizeNative(c, endpoint, true); perr != nil {
		delete(c, "n_predict") // refused at load; never sent unread
		delete(c, "n_cmpl")
	}
	return c
}

// stateDenied says why body may not use the stored state it names in
// domain: state another key created, or (strict_state) state the router
// never saw created. "" when it may.
func (s *Server) stateDenied(body map[string]json.RawMessage, domain string, key *Key, cfg *Config) (msg string, status int, code string) {
	ids, ok := stateRefs(body)
	if !ok {
		return fmt.Sprintf("more than %d stored references (previous_response_id, conversation, item_reference) in one request", maxStateRefs),
			http.StatusBadRequest, "too_many_references"
	}
	for _, id := range ids {
		owner, known := s.owners.lookup(domain, id)
		switch {
		case known && owner != key.ID:
			return "this response, conversation or item belongs to another API key", http.StatusForbidden, "state_not_owned"
		case !known && cfg.strictState():
			return "this response, conversation or item wasn't created through the router with this API key (strict_state)", http.StatusForbidden, "state_not_owned"
		}
	}
	return "", 0, ""
}

// publicMsg is msg for an API client: the backends' addresses (URL, host:port,
// host) become "backend". Where the router's servers are is the operator's
// business; usage records and logs keep the full message.
func publicMsg(msg string, attempts []attempt) string {
	for _, a := range attempts {
		hp := hostOf(a.backend.URL)
		host := hp
		if h, _, err := net.SplitHostPort(hp); err == nil {
			host = h
		}
		for _, s := range []string{safeURL(a.backend.URL), a.backend.URL, hp, host} {
			if s != "" {
				msg = replaceWord(msg, s, "backend")
			}
		}
	}
	return msg
}

// replaceWord replaces old in s with new only where it stands on its own (no
// letter, digit, '.', '-' or '_' right before or after): a backend host
// called "llm" mustn't turn "allmost" into "abackendost".
func replaceWord(s, old, new string) string {
	word := func(c byte) bool {
		return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-' || c == '_'
	}
	var b strings.Builder
	for {
		i := strings.Index(s, old)
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		end := i + len(old)
		if (i > 0 && word(s[i-1])) || (end < len(s) && word(s[end])) {
			b.WriteString(s[:i+1])
			s = s[i+1:]
			continue
		}
		b.WriteString(s[:i])
		b.WriteString(new)
		s = s[end:]
	}
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

// payloadEstimate is about how large an attempt's JSON payload will be: the
// request's fields, the model's defaults and overrides, and room for the
// router's own additions.
func payloadEstimate(req map[string]json.RawMessage, r *Route) int64 {
	n := int64(4 << 10)
	for k, v := range req {
		n += int64(len(k) + len(v) + 4)
	}
	for _, m := range []map[string]json.RawMessage{r.Defaults, r.Overrides} {
		for k, v := range m {
			n += int64(len(k) + len(v) + 4)
		}
	}
	return n
}

// mergeEstimate is at most what merging r's defaults and overrides into req
// builds (bodyOf): a new value for each field they name, no larger than the
// request's value and theirs together (mergeObjects writes nothing escaped).
func mergeEstimate(req map[string]json.RawMessage, r *Route) int64 {
	var n int64
	for _, m := range []map[string]json.RawMessage{r.Defaults, r.Overrides} {
		for k, v := range m {
			n += int64(len(req[k]) + len(v) + len(k) + 8)
		}
	}
	return n
}

// maxTools bounds the tools (or functions) of one request.
const maxTools = 512

// maxStreamOptionValues bounds stream_options (see the check in proxy).
const maxStreamOptionValues = 64

func setCORS(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-Request-Id, X-Client-Request-Id, Traceparent, Tracestate, Idempotency-Key, X-Session-ID, X-User")
	h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	h.Set("Access-Control-Expose-Headers", "X-Request-Id, X-Trace-Id, X-LLModelRouter-Applied, X-LLModelRouter-Truncated, X-LLModelRouter-Partial, X-LLModelRouter-Variant, X-LLModelRouter-Key-Rotated, Retry-After")
}

func apiError(w http.ResponseWriter, status int, typ, code, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": typ, "param": nil, "code": code}})
}

// writeJSON encodes v before committing the status, so a value that can't be
// encoded is a 500, not an empty 200.
// admitInflight counts a /v1 request against max_inflight, answering 503 when
// the router is full (ok false). done gives the place back; call it either way.
func (s *Server) admitInflight(w http.ResponseWriter, r *http.Request, cfg *Config) (done func(), ok bool) {
	n := s.active.Add(1)
	done = func() { s.active.Add(-1) }
	if n > int64(cfg.MaxInflight) {
		s.adm.rejected.Add(1)
		rejectEarly(w, r)
		w.Header().Set("Retry-After", "2")
		apiError(w, http.StatusServiceUnavailable, "api_error", "router_overloaded", fmt.Sprintf(
			"The router is at its limit of %d requests in flight (max_inflight). Retry shortly.", cfg.MaxInflight))
		return done, false
	}
	return done, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Printf("encoding a %d answer: %v", status, err)
		status, data = http.StatusInternalServerError, []byte(`{"error":{"message":"The answer couldn't be encoded.","type":"api_error","code":"encode_failed"}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(append(data, '\n'))
}

func truncate(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// traceContext returns the request's W3C trace ID: the client's, when its
// traceparent is valid (version 00, nonzero IDs), else a new one, set as the
// request's traceparent so the backend (vLLM logs it) and the router's record
// share it. The router passes the parent on as it came: it adds no span.
func traceContext(r *http.Request) string {
	if tp := r.Header.Get("Traceparent"); validTraceparent(tp) {
		return tp[3:35]
	}
	id := randHex(16)
	r.Header.Set("Traceparent", "00-"+id+"-"+randHex(8)+"-01")
	r.Header.Del("Tracestate") // it belonged to the traceparent replaced
	return id
}

// validTraceparent reports a version-00 traceparent: 00-<32 hex>-<16 hex>-<2
// hex>, lowercase, with neither ID all zeros.
func validTraceparent(tp string) bool {
	if len(tp) != 55 || tp[:3] != "00-" || tp[35] != '-' || tp[52] != '-' {
		return false
	}
	for i, c := range tp {
		if i == 2 || i == 35 || i == 52 {
			continue
		}
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return strings.Trim(tp[3:35], "0") != "" && strings.Trim(tp[36:52], "0") != ""
}

// requestID is the client's X-Request-Id when it is short and plain, else a
// new one. It ties the client's view, the router's record and log line, and
// the backend's logs together.
func requestID(r *http.Request) string {
	if id := r.Header.Get("X-Request-Id"); id != "" && len(id) <= 64 && strings.IndexFunc(id, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == ':')
	}) < 0 {
		return id
	}
	return "req-" + randHex(8)
}

// firstLacking returns the first of needs that lacks lists ("" if none).
func firstLacking(lacks, needs []string) string {
	for _, n := range needs {
		if slicesContains(lacks, n) {
			return n
		}
	}
	return ""
}
