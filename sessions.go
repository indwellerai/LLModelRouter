package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Admin sessions: the web UI trades the admin key for a session token, so the
// key itself never sits in browser storage. Tokens are stored hashed in
// data/sessions.json and become invalid if the admin key changes.

const (
	sessionShort = 12 * time.Hour
	sessionLong  = 30 * 24 * time.Hour
)

type session struct {
	Hash     string `json:"hash"`
	AdminKey string `json:"akh"` // hash prefix of the admin key (or, for a viewer, the viewer key) it was issued for
	// Role is "" for the admin, "viewer" for a read-only sign-in with the
	// viewer_key.
	Role    string    `json:"role,omitempty"`
	Expires time.Time `json:"expires"`
	Created time.Time `json:"created"`
}

type sessionStore struct {
	path string
	// writeMu serializes changes and their file writes; mu guards the map
	// only, and is never held across a write, so a slow or hung disk can't
	// stall checking sessions (every admin request does).
	writeMu sync.Mutex
	mu      sync.Mutex
	all     map[string]session
}

func openSessions(path string) *sessionStore {
	ss := &sessionStore{path: path, all: map[string]session{}}
	data, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		// Fails closed (nobody is signed in), but says why, rather than
		// looking like a store that was never written.
		log.Printf("sessions: can't read %s: %v; starting with none (everyone signs in again)", path, err)
	default:
		var list []session
		if err := json.Unmarshal(data, &list); err != nil {
			log.Printf("sessions: %s isn't valid (%v); starting with none (everyone signs in again)", path, err)
			list = nil // nothing half-read
		}
		for _, s := range list {
			ss.all[s.Hash] = s
		}
	}
	return ss
}

func adminKeyTag(adminKey string) string {
	sum := sha256.Sum256([]byte("llmodelrouter-admin:" + adminKey))
	return hex.EncodeToString(sum[:8])
}

// viewerKeyTag ties a viewer session to the viewer_key it was issued for:
// changing the key ends them, as changing the admin key ends the admin's.
func viewerKeyTag(viewerKey string) string {
	sum := sha256.Sum256([]byte("llmodelrouter-viewer:" + viewerKey))
	return hex.EncodeToString(sum[:8])
}

// change applies fn to a copy of the sessions, saves the copy and only then
// makes it current. Changes are serialized by writeMu, and the copy is taken
// inside it, so a change can't be based on (or put back) a state another one
// replaced; a failed save changes nothing. mu is held only to copy and to
// publish, never across the write.
func (ss *sessionStore) change(fn func(all map[string]session)) error {
	ss.writeMu.Lock()
	defer ss.writeMu.Unlock()
	ss.mu.Lock()
	next := maps.Clone(ss.all)
	ss.mu.Unlock()
	fn(next)
	now := time.Now()
	list := make([]session, 0, len(next))
	for h, s := range next {
		if now.After(s.Expires) {
			delete(next, h) // expired ones are dropped when anything is saved
			continue
		}
		list = append(list, s)
	}
	data, err := json.MarshalIndent(list, "", "  ")
	if err == nil {
		err = atomicWriteDurable(ss.path, data, 0o600)
	}
	if err != nil && !errors.Is(err, errNotDurable) {
		return err
	}
	// In the file, so in effect (a sign-out ends the session now), even
	// when the directory sync is still owed: errNotDurable says so.
	ss.mu.Lock()
	ss.all = next
	ss.mu.Unlock()
	return err
}

func (ss *sessionStore) create(adminKey string, remember bool) (string, time.Time, error) {
	return ss.createRole(adminKeyTag(adminKey), "", remember)
}

// createViewer starts a read-only session for the viewer_key.
func (ss *sessionStore) createViewer(viewerKey string, remember bool) (string, time.Time, error) {
	return ss.createRole(viewerKeyTag(viewerKey), roleViewer, remember)
}

func (ss *sessionStore) createRole(tag, role string, remember bool) (string, time.Time, error) {
	token := "mrs-" + randHex(24)
	ttl := sessionShort
	if remember {
		ttl = sessionLong
	}
	s := session{Hash: hashToken(token), AdminKey: tag, Role: role, Expires: time.Now().Add(ttl).UTC().Truncate(time.Second), Created: time.Now().UTC().Truncate(time.Second)}
	if err := ss.change(func(all map[string]session) { all[s.Hash] = s }); err != nil && !errors.Is(err, errNotDurable) {
		return "", time.Time{}, err
	}
	return token, s.Expires, nil // a session a power loss could forget only means signing in again
}

func (ss *sessionStore) valid(token, adminKey string) bool {
	if len(token) < 8 || token[:4] != "mrs-" {
		return false
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	s, ok := ss.all[hashToken(token)]
	return ok && s.Role == "" && time.Now().Before(s.Expires) && s.AdminKey == adminKeyTag(adminKey)
}

// validViewer reports a live viewer session issued for viewerKey.
func (ss *sessionStore) validViewer(token, viewerKey string) bool {
	if viewerKey == "" || len(token) < 8 || token[:4] != "mrs-" {
		return false
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	s, ok := ss.all[hashToken(token)]
	return ok && s.Role == roleViewer && time.Now().Before(s.Expires) && s.AdminKey == viewerKeyTag(viewerKey)
}

// revoke ends a session. Unknown tokens cost nothing (no file write). If the
// deletion can't be saved the session stays valid and the error is returned:
// a sign-out that a restart would undo must not report success.
func (ss *sessionStore) revoke(token string) error {
	h := hashToken(token)
	ss.mu.Lock()
	_, ok := ss.all[h]
	ss.mu.Unlock()
	if !ok {
		return nil
	}
	return ss.change(func(all map[string]session) { delete(all, h) })
}

func (ss *sessionStore) revokeAll() (int, error) {
	n := 0
	err := ss.change(func(all map[string]session) { n = len(all); clear(all) })
	if err != nil && !errors.Is(err, errNotDurable) {
		return 0, err
	}
	return n, err
}

func (ss *sessionStore) count(adminKey string) int {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	n, tag, now := 0, adminKeyTag(adminKey), time.Now()
	for _, s := range ss.all {
		if s.AdminKey == tag && now.Before(s.Expires) {
			n++
		}
	}
	return n
}

// ---- failed-auth throttling ----

// authThrottle slows down guessing without holding requests: after failLimit
// failures from one IP within failWindow, each further failure blocks that IP
// for failDelay. While blocked, every attempt from it is answered 429 at once,
// before the key is even checked, so guesses can't succeed (or tell whether
// they would have). Nothing sleeps or queues, and the state per IP is fixed-size.
type authThrottle struct {
	mu  sync.Mutex
	ips map[string]*ipFails
}

type ipFails struct {
	fails        int
	inflight     int // guesses reserved and not yet judged (reserve)
	windowStart  time.Time
	blockedUntil time.Time
}

var (
	failLimit   = 5
	failWindow  = 10 * time.Minute
	failDelay   = 2 * time.Second
	throttleCap = 10000 // IPs tracked at most
)

func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// forwardedHeaders are what reverse proxies add to say they forwarded a
// request (Caddy and Traefik X-Forwarded-For, nginx X-Real-IP or
// X-Forwarded-For, RFC 7239 Forwarded).
var forwardedHeaders = []string{"X-Forwarded-For", "Forwarded", "X-Real-Ip"}

// forwarded reports a request that came through a reverse proxy (any of
// forwardedHeaders present, even empty), wherever its peer is: behind Caddy
// with host networking the peer is 127.0.0.1, like a local script's.
func forwarded(r *http.Request) bool {
	for _, h := range forwardedHeaders {
		if _, ok := r.Header[h]; ok {
			return true
		}
	}
	return false
}

// clientIP is the address failed attempts are counted against. Behind a
// reverse proxy listed in trusted_proxies it is the right-most
// X-Forwarded-For hop that isn't itself a trusted proxy (hops further left
// are client-supplied and could be forged); otherwise the connection's peer.
func (s *Server) clientIP(r *http.Request) string {
	peer := remoteIP(r)
	trusted := s.cfg.Load().trusted
	if len(trusted) == 0 || !inPrefixes(peer, trusted) {
		return peer
	}
	hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		h := strings.TrimSpace(hops[i])
		a, err := netip.ParseAddr(h)
		if err != nil {
			return peer // malformed: don't let the header pick the bucket
		}
		if !inPrefixes(a.String(), trusted) {
			return a.Unmap().String()
		}
	}
	return peer
}

func inPrefixes(ip string, ps []netip.Prefix) bool {
	a, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}
	a = a.Unmap()
	for _, p := range ps {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// parseTrustedProxies reads trusted_proxies entries: CIDRs or single addresses.
func parseTrustedProxies(in []string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, s := range in {
		s = strings.TrimSpace(s)
		if p, err := netip.ParsePrefix(s); err == nil {
			out = append(out, p.Masked())
			continue
		}
		a, err := netip.ParseAddr(s)
		if err != nil {
			return nil, fmt.Errorf("trusted_proxies: %q is not an IP address or CIDR", s)
		}
		a = a.Unmap()
		out = append(out, netip.PrefixFrom(a, a.BitLen()))
	}
	return out, nil
}

// blocked reports how long the IP must wait before its next attempt (0 = go ahead).
func (t *authThrottle) blocked(ip string) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.ips[ip]; f != nil {
		if d := time.Until(f.blockedUntil); d > 0 {
			return d
		}
	}
	return 0
}

// reserve claims one guess of a guessable secret (the admin or metrics key)
// for ip: failures in the window and guesses still being judged are counted
// together, under one lock, so a burst of parallel guesses can't all pass the
// check before any failure is recorded. Below failLimit, up to the remaining
// allowance run at once; past it, one at a time (and each failure blocks
// failDelay). It returns how long to wait (> 0: refused) or done, which must
// be called with the guess's outcome.
func (t *authThrottle) reserve(ip string) (time.Duration, func(ok bool)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	f := t.entryLocked(ip, now)
	if d := f.blockedUntil.Sub(now); d > 0 {
		return d, nil
	}
	if now.Sub(f.windowStart) >= failWindow {
		f.fails, f.windowStart = 0, now
	}
	if f.inflight > 0 && f.fails+f.inflight >= failLimit {
		return failDelay, nil
	}
	f.inflight++
	return 0, func(ok bool) {
		// Released and charged under one lock: between the two, the guess
		// would count as neither, and another could take its place.
		t.mu.Lock()
		defer t.mu.Unlock()
		f.inflight--
		if !ok {
			t.failLocked(ip, time.Now())
		}
	}
}

// entryLocked is ip's entry, made if needed; t.mu held.
func (t *authThrottle) entryLocked(ip string, now time.Time) *ipFails {
	if t.ips == nil {
		t.ips = map[string]*ipFails{}
	}
	f := t.ips[ip]
	if f == nil {
		if len(t.ips) >= throttleCap {
			t.pruneLocked(now)
		}
		if len(t.ips) >= throttleCap {
			// Still full of live entries: start over rather than grow. An
			// attacker spread over 10k addresses isn't slowed by per-IP state anyway.
			t.ips = map[string]*ipFails{}
		}
		f = &ipFails{windowStart: now}
		t.ips[ip] = f
	}
	return f
}

func (t *authThrottle) fail(ip string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failLocked(ip, time.Now())
}

// failLocked counts one failed guess for ip; t.mu held.
func (t *authThrottle) failLocked(ip string, now time.Time) {
	if t.ips == nil {
		t.ips = map[string]*ipFails{}
	}
	f := t.ips[ip]
	if f == nil {
		if len(t.ips) >= throttleCap {
			t.pruneLocked(now)
		}
		if len(t.ips) >= throttleCap {
			// Still full of live entries: start over rather than grow. An
			// attacker spread over 10k addresses isn't slowed by per-IP state anyway.
			t.ips = map[string]*ipFails{}
		}
		f = &ipFails{}
		t.ips[ip] = f
	}
	if now.Sub(f.windowStart) >= failWindow {
		f.fails, f.windowStart = 0, now
	}
	f.fails++
	if f.fails > failLimit {
		f.blockedUntil = now.Add(failDelay)
	}
}

func (t *authThrottle) pruneLocked(now time.Time) {
	for ip, f := range t.ips {
		if now.Sub(f.windowStart) >= failWindow && !now.Before(f.blockedUntil) && f.inflight == 0 {
			delete(t.ips, ip)
		}
	}
}

// reserveGuess claims a guess of a guessable key for the client's IP
// (authThrottle.reserve), answering 429 when it may not guess now; done is
// nil then, and the caller stops.
func (s *Server) reserveGuess(w http.ResponseWriter, r *http.Request) (done func(ok bool)) {
	d, done := s.throttle.reserve(s.clientIP(r))
	if done != nil {
		return done
	}
	rejectEarly(w, r)
	w.Header().Set("Retry-After", strconv.Itoa(int(d.Seconds()+0.999)))
	apiError(w, http.StatusTooManyRequests, "rate_limit_error", "too_many_failed_attempts", "Too many failed sign-in attempts from this address. Retry shortly.")
	return nil
}

// throttled answers 429 when the client's IP is blocked; the caller stops.
func (s *Server) throttled(w http.ResponseWriter, r *http.Request) bool {
	d := s.throttle.blocked(s.clientIP(r))
	if d <= 0 {
		return false
	}
	rejectEarly(w, r)
	w.Header().Set("Retry-After", strconv.Itoa(int(d.Seconds()+0.999)))
	apiError(w, http.StatusTooManyRequests, "rate_limit_error", "too_many_failed_attempts", "Too many failed sign-in attempts from this address. Retry shortly.")
	return true
}

// ---- handlers ----

// loginBodyMax bounds a sign-in body: a key and a flag.
const loginBodyMax = 8 << 10

// loginGate bounds sign-ins being read at once. They come before any
// authentication, outside max_inflight and max_buffered_mb, so without it
// many slow or large ones could hold memory and handlers (a var for tests).
var loginGate = newGate(16)

func (s *Server) handleSessionCreate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Key      string `json:"key"`
		Remember bool   `json:"remember"`
	}
	guess := s.reserveGuess(w, r)
	if guess == nil {
		return
	}
	judged := false
	defer func() {
		if !judged {
			guess(true) // ended before the key was checked: no guess was made
		}
	}()
	want := s.cfg.Load().AdminKey
	if want == "" {
		rejectEarly(w, r) // nothing to sign in to: the body isn't read
		apiError(w, http.StatusForbidden, "permission_error", "admin_disabled", "Set admin_key in config.json to enable the admin API and web UI.")
		return
	}
	if !loginGate.tryEnter() {
		rejectEarly(w, r)
		w.Header().Set("Retry-After", "1")
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", "too_many_logins", "Too many sign-ins at once. Retry shortly.")
		return
	}
	ok := decodeBodyMax(w, r, &in, loginBodyMax)
	loginGate.leave()
	if !ok {
		judged = true
		guess(false) // a sign-in that couldn't be read counts as a failed one
		return
	}
	judged = true
	viewer := s.cfg.Load().ViewerKey
	role := roleAdmin
	switch {
	case constantEq(in.Key, want):
	case viewer != "" && constantEq(in.Key, viewer):
		role = roleViewer
	default:
		guess(false)
		apiError(w, http.StatusUnauthorized, "invalid_request_error", "invalid_admin_key", "That admin key isn't right.")
		// Logged at most once a minute per address, with how many failed
		// since: a guessing client can't fill the log.
		ip := s.clientIP(r)
		if n := s.signinFails.note(ip, time.Now()); n > 0 {
			s.logAction(actionEntry{Actor: "unknown", IP: ip, Action: "signin.failed", Target: "dashboard", Detail: map[string]any{"failures": n}, Status: http.StatusUnauthorized})
		}
		return
	}
	guess(true)
	create := s.sessions.create
	if role == roleViewer {
		create = func(_ string, remember bool) (string, time.Time, error) {
			return s.sessions.createViewer(viewer, remember)
		}
	}
	token, exp, err := create(want, in.Remember)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "session_save_failed", "Could not save the session: "+err.Error())
		return
	}
	w.Header().Set("Cache-Control", "no-store") // a session token
	s.logAction(actionEntry{Actor: credActor(token, role, true), Role: role, IP: s.clientIP(r), Action: "signin", Target: "dashboard",
		Detail: map[string]any{"remember": in.Remember}, OK: true, Status: http.StatusCreated})
	writeJSON(w, http.StatusCreated, map[string]any{"token": token, "expires": exp, "role": role})
}

func (s *Server) handleSessionDelete(w http.ResponseWriter, r *http.Request) {
	if t := bearer(r); t != "" && t[:min(4, len(t))] == "mrs-" {
		err := s.sessions.revoke(t)
		if err != nil && !errors.Is(err, errNotDurable) {
			apiError(w, http.StatusInternalServerError, "api_error", "session_save_failed", "Sign-out could not be saved, so the session is still valid: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, durability(map[string]any{"signed_out": true}, err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"signed_out": true})
}

func (s *Server) handleSessionsDeleteAll(w http.ResponseWriter, r *http.Request) {
	noteAction(r, "sessions.revoke_all", "sessions")
	n, err := s.sessions.revokeAll()
	setActionDetail(r, "revoked", n)
	if err != nil && !errors.Is(err, errNotDurable) {
		apiError(w, http.StatusInternalServerError, "api_error", "session_save_failed", "Sign-out could not be saved, so sessions are still valid: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, durability(map[string]any{"revoked": n}, err))
}
