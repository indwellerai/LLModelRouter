package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Key is a user API key. Only the SHA-256 hash is stored; the plaintext is
// shown once at creation.
type Key struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Hash          string    `json:"hash"`
	Prefix        string    `json:"prefix"`
	Created       time.Time `json:"created"`
	Models        []string  `json:"models,omitempty"`         // empty = all models; "prefix*" allowed
	MaxConcurrent int       `json:"max_concurrent,omitempty"` // 0 = unlimited
	DailyTokens   int64     `json:"daily_tokens,omitempty"`   // 0 = unlimited; resets at local midnight
	MonthlyTokens int64     `json:"monthly_tokens,omitempty"` // 0 = unlimited; resets on the 1st
	RPM           int       `json:"rpm,omitempty"`            // requests per minute, 0 = unlimited
	LogBodies     bool      `json:"log_bodies,omitempty"`     // keep request/response bodies for debugging
	// Priority is how this key's requests wait for a busy server: "" or
	// "interactive" (first), or "batch" (after interactive work, with a
	// guaranteed share so it never starves: see pool.headLocked).
	Priority string `json:"priority,omitempty"`
	// Expires, when set, is when the key stops working: requests get 401
	// key_expired from then on (GET /v1/me still answers, so its holder
	// can see why).
	Expires *time.Time `json:"expires,omitempty"`
	// AllowedIPs, when set, are the client addresses (CIDRs or single
	// addresses) the key works from: a request from elsewhere gets 403
	// ip_not_allowed. The address is the connection's peer,
	// or behind a proxy in trusted_proxies the client it forwarded for.
	AllowedIPs []string `json:"allowed_ips,omitempty"`
	// Batches lets the key use the Batch API (/v1/files, /v1/batches;
	//). Off by default: uploads are stored on the router's disk.
	Batches bool `json:"batches,omitempty"`
	// Rotation: Rotated is when the key's token was last
	// replaced. Until PrevUntil the token before it (PrevHash, shown as
	// PrevPrefix) still works, so clients can be switched over.
	Rotated    *time.Time `json:"rotated,omitempty"`
	PrevHash   string     `json:"prev_hash,omitempty"`
	PrevPrefix string     `json:"prev_prefix,omitempty"`
	PrevUntil  *time.Time `json:"prev_until,omitempty"`

	// viaPrev: this copy was looked up by the key's previous token (set by
	// LookupToken on the copy it hands out; never stored).
	viaPrev bool
}

// maxAllowedIPs bounds a key's allowed_ips list.
const maxAllowedIPs = 100

// parseAllowedIPs reads allowed_ips entries: CIDRs or single addresses
// (IPv4-mapped IPv6 ones as IPv4).
func parseAllowedIPs(in []string) ([]netip.Prefix, error) {
	if len(in) > maxAllowedIPs {
		return nil, fmt.Errorf("allowed_ips has %d entries; at most %d", len(in), maxAllowedIPs)
	}
	out := make([]netip.Prefix, 0, len(in))
	for _, e := range in {
		e = strings.TrimSpace(e)
		if p, err := netip.ParsePrefix(e); err == nil {
			if p.Addr().Is4In6() {
				p = netip.PrefixFrom(p.Addr().Unmap(), max(p.Bits()-96, 0))
			}
			out = append(out, p.Masked())
			continue
		}
		a, err := netip.ParseAddr(e)
		if err != nil {
			return nil, fmt.Errorf("allowed_ips: %q is not an IP address or CIDR", e)
		}
		a = a.Unmap().WithZone("")
		out = append(out, netip.PrefixFrom(a, a.BitLen()))
	}
	return out, nil
}

// allowsIP reports whether the key may be used from ip (any address when it
// has no allowed_ips).
func (k *Key) allowsIP(ip string) bool {
	if len(k.AllowedIPs) == 0 {
		return true
	}
	ps, err := parseAllowedIPs(k.AllowedIPs) // validated when stored; a few entries
	if err != nil {
		return false
	}
	return inPrefixes(ip, ps)
}

// prevValid reports whether the key's previous token still works at now.
func (k *Key) prevValid(now time.Time) bool {
	return k.PrevHash != "" && k.PrevUntil != nil && now.Before(*k.PrevUntil)
}

// expired reports whether the key has passed its expiry at now.
func (k *Key) expired(now time.Time) bool { return k.Expires != nil && !now.Before(*k.Expires) }

// batch reports whether the key's requests queue as batch work.
func (k *Key) batch() bool { return k.Priority == "batch" }

func (k *Key) allows(model string) bool {
	if len(k.Models) == 0 {
		return true
	}
	for _, m := range k.Models {
		if m == model {
			return true
		}
		if p, ok := strings.CutSuffix(m, "*"); ok && strings.HasPrefix(model, p) {
			return true
		}
	}
	return false
}

// KeyStore is a JSON file of keys. The server picks up edits made by the CLI
// (or by hand) automatically via reloadIfChanged.
//
// Stored *Key values are never modified once published: updates replace them,
// and Lookup hands out copies, so a request's view of its key can't change
// (or race) while it runs.
type KeyStore struct {
	path     string
	writeMu  sync.Mutex // serializes reload publication and mutations in this process
	mu       sync.RWMutex
	keys     []*Key
	byHash   map[string]*Key
	byPrev   map[string]*Key // previous tokens of rotated keys, by hash (prevValid decides)
	mtime    time.Time
	active   sync.Map // key ID -> *atomic.Int64 in-flight requests
	prevUsed sync.Map // key ID -> time.Time its previous token was last used (rotation)
	// onExternal is told what a reload of keys.json changed that this
	// process didn't write (the CLI, or an edit by hand): the action log's
	// entry. Set before the store is used.
	onExternal func(added, removed, changed []string)

	rpmMu sync.Mutex
	rpm   map[string][]time.Time // key ID -> request times in the last minute

	sum      [32]byte    // content hash of what was loaded (see unchanged); guarded by mu
	missing  atomic.Bool // keys.json disappeared while keys are loaded
	lastWarn time.Time   // guarded by writeMu
}

func openKeyStore(path string) (*KeyStore, error) {
	ks := &KeyStore{path: path, byHash: make(map[string]*Key), rpm: make(map[string][]time.Time)}
	if err := ks.load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return ks, nil
}

// validateLimits rejects negative limits (0 means unlimited).
// maxKeyName bounds a key's name, in bytes: it is written
// into every quota hold (ledger.jsonl), whose lines are read back up to
// maxLedgerLine.
const maxKeyName = 256

// checkKeyName refuses control characters in a key's name: it's printed in
// text logs as is, where a line break would start a forged line. And a name
// longer than maxKeyName.
func checkKeyName(name string) error {
	if len(name) > maxKeyName {
		return fmt.Errorf("key name is longer than %d bytes", maxKeyName)
	}
	for _, c := range name {
		if c < 0x20 || c == 0x7f {
			return errors.New("key name can't contain control characters (line breaks, tabs)")
		}
	}
	return nil
}

func validateLimits(k *Key) error {
	if k.MaxConcurrent < 0 || k.DailyTokens < 0 || k.MonthlyTokens < 0 || k.RPM < 0 {
		return errors.New("limits can't be negative")
	}
	switch k.Priority {
	case "", "interactive", "batch":
	default:
		return fmt.Errorf("priority must be \"interactive\" or \"batch\", not %q", k.Priority)
	}
	if _, err := parseAllowedIPs(k.AllowedIPs); err != nil {
		return err
	}
	return nil
}

// parseExpiry reads a key's expiry as the CLI and admin API take it: "" or
// "never" (none), a duration from now ("30d", "12h"), a date ("2026-12-31":
// valid through that day, in the server's time zone) or an RFC 3339 time.
func parseExpiry(s string, now time.Time) (*time.Time, error) {
	s = strings.TrimSpace(s)
	switch {
	case s == "" || s == "never":
		return nil, nil
	case strings.HasSuffix(s, "d"):
		if n, err := strconv.Atoi(strings.TrimSuffix(s, "d")); err == nil && n > 0 && n <= 36500 {
			t := now.Add(time.Duration(n) * 24 * time.Hour).UTC().Truncate(time.Second)
			return &t, nil
		}
	}
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		t := now.Add(d).UTC().Truncate(time.Second)
		return &t, nil
	}
	if day, err := time.ParseInLocation("2006-01-02", s, time.Local); err == nil {
		t := day.AddDate(0, 0, 1).UTC()
		return &t, nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		t = t.UTC().Truncate(time.Second)
		return &t, nil
	}
	return nil, fmt.Errorf("expires must be \"never\", a duration (\"30d\", \"12h\"), a date (\"2026-12-31\") or an RFC 3339 time, not %q", s)
}

// validateKeys checks a whole key list before it is published or saved.
func validateKeys(keys []*Key) error {
	ids, hashes := map[string]bool{}, map[string]bool{}
	for i, k := range keys {
		switch {
		case k == nil:
			return fmt.Errorf("entry %d is empty", i+1)
		case k.ID == "" || k.Hash == "":
			return fmt.Errorf("entry %d has no id or hash", i+1)
		case ids[k.ID]:
			return fmt.Errorf("duplicate key id %q", k.ID)
		case hashes[strings.ToLower(k.Hash)]:
			// (Compared lowercase: hex in either case is the same digest.)
			return fmt.Errorf("key %q has the same hash as another key", k.ID)
		case k.PrevHash != "" && (hashes[strings.ToLower(k.PrevHash)] || strings.EqualFold(k.PrevHash, k.Hash)):
			return fmt.Errorf("key %q: its previous token's hash is another token's", k.ID)
		}
		if k.PrevHash != "" {
			if b, err := hex.DecodeString(k.PrevHash); err != nil || len(b) != sha256.Size {
				return fmt.Errorf("key %q: prev_hash isn't a SHA-256 hex digest (64 hex characters)", k.ID)
			}
		}
		if err := validateLimits(k); err != nil {
			return fmt.Errorf("key %q: %w", k.ID, err)
		}
		// The same rules as keys made through the router, for a keys.json
		// written by hand or a script: a name with a line break would split
		// request log lines, and a hash that isn't a SHA-256 hex digest
		// matches no token.
		if err := checkKeyName(k.Name); err != nil {
			return fmt.Errorf("key %q: %w", k.ID, err)
		}
		if b, err := hex.DecodeString(k.Hash); err != nil || len(b) != sha256.Size {
			return fmt.Errorf("key %q: hash isn't a SHA-256 hex digest (64 hex characters)", k.ID)
		}
		ids[k.ID], hashes[strings.ToLower(k.Hash)] = true, true
		if k.PrevHash != "" {
			hashes[strings.ToLower(k.PrevHash)] = true
		}
	}
	return nil
}

// load reads and validates the file, then publishes it. On any error the
// previous keys stay in effect.
func (ks *KeyStore) load() error {
	st, err := os.Stat(ks.path)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(ks.path)
	if err != nil {
		return err
	}
	var keys []*Key
	if len(strings.TrimSpace(string(data))) > 0 {
		if err := json.Unmarshal(data, &keys); err != nil {
			return fmt.Errorf("%s: %w", ks.path, err)
		}
	}
	if err := validateKeys(keys); err != nil {
		return fmt.Errorf("%s: %w", ks.path, err)
	}
	ks.publish(keys, st.ModTime(), sha256.Sum256(data))
	return nil
}

func (ks *KeyStore) publish(keys []*Key, mtime time.Time, sum [32]byte) {
	by := make(map[string]*Key, len(keys))
	for _, k := range keys {
		// Looked up by the lowercase hex hashToken makes: a digest written
		// in uppercase (by hand or another tool) still matches its token.
		by[strings.ToLower(k.Hash)] = k
	}
	prev := map[string]*Key{}
	for _, k := range keys {
		if k.PrevHash != "" {
			prev[strings.ToLower(k.PrevHash)] = k // checked against PrevUntil at lookup
		}
	}
	ks.mu.Lock()
	ks.keys, ks.byHash, ks.byPrev, ks.mtime, ks.sum = keys, by, prev, mtime, sum
	ks.mu.Unlock()
}

func (ks *KeyStore) reloadIfChanged() (bool, error) {
	ks.writeMu.Lock()
	defer ks.writeMu.Unlock()
	return ks.reloadLocked()
}

// reloadLocked is reloadIfChanged with ks.writeMu held.
func (ks *KeyStore) reloadLocked() (bool, error) {
	st, err := os.Stat(ks.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// Policy: the loaded keys stay valid (an accidental deletion or a
			// volume glitch must not lock every client out), but it is loud:
			// a storage error on /admin/status and in the Advisor, and a log
			// line every minute. Revoke keys with `key revoke` or the UI.
			if ks.Count() > 0 {
				ks.missing.Store(true)
				if time.Since(ks.lastWarn) >= time.Minute {
					ks.lastWarn = time.Now()
					log.Printf("keys: %s is missing; the %d keys loaded earlier stay valid until the file is back or they are revoked", ks.path, ks.Count())
				}
			}
			return false, nil
		}
		return false, err
	}
	if ks.missing.Swap(false) {
		log.Printf("keys: %s is back", ks.path)
		ks.mu.Lock()
		ks.mtime = time.Time{} // reload it, whatever its timestamp
		ks.mu.Unlock()
	}
	ks.mu.RLock()
	seen, sum := ks.mtime, ks.sum
	ks.mu.RUnlock()
	if unchanged(ks.path, st.ModTime(), seen, sum) {
		return false, nil
	}
	ks.mu.RLock()
	old := ks.keys
	ks.mu.RUnlock()
	if err := ks.load(); err != nil {
		return true, err
	}
	if ks.onExternal != nil {
		ks.mu.RLock()
		cur := ks.keys
		ks.mu.RUnlock()
		if a, r, c := keyListDiff(old, cur); len(a)+len(r)+len(c) > 0 {
			ks.onExternal(a, r, c)
		}
	}
	return true, nil
}

// keyListDiff names the keys added, removed and changed between two lists
// ("name (id)").
func keyListDiff(old, cur []*Key) (added, removed, changed []string) {
	label := func(k *Key) string { return k.Name + " (" + k.ID + ")" }
	was := map[string]*Key{}
	for _, k := range old {
		was[k.ID] = k
	}
	for _, k := range cur {
		o, ok := was[k.ID]
		delete(was, k.ID)
		switch {
		case !ok:
			added = append(added, label(k))
		default:
			a, _ := json.Marshal(o)
			b, _ := json.Marshal(k)
			if string(a) != string(b) {
				changed = append(changed, label(k))
			}
		}
	}
	for _, k := range old {
		if _, ok := was[k.ID]; ok {
			removed = append(removed, label(k))
		}
	}
	return added, removed, changed
}

// mutate runs a read-modify-write cycle: it locks the file against other
// processes (the CLI), picks up their changes, lets fn build the new list,
// and saves it before publishing, so memory never claims what disk doesn't
// have. fn gets a copy of the list and must not modify the keys in it.
func (ks *KeyStore) mutate(fn func(keys []*Key) ([]*Key, error)) error {
	ks.writeMu.Lock()
	defer ks.writeMu.Unlock()
	if err := os.MkdirAll(filepath.Dir(ks.path), 0o755); err != nil {
		return storageErr(err)
	}
	unlock, err := lockFile(ks.path + ".lock")
	if err != nil {
		return storageErr(err)
	}
	defer unlock()
	if _, err := ks.reloadLocked(); err != nil {
		return storageErr(err)
	}
	ks.mu.RLock()
	cur := append([]*Key(nil), ks.keys...)
	ks.mu.RUnlock()
	next, err := fn(cur)
	if err != nil {
		return err
	}
	if err := validateKeys(next); err != nil {
		return err
	}
	if next == nil {
		next = []*Key{}
	}
	data, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	werr := atomicWriteDurable(ks.path, data, 0o600)
	if werr != nil && !errors.Is(werr, errNotDurable) {
		return storageErr(werr)
	}
	var mtime time.Time
	if st, err := os.Stat(ks.path); err == nil {
		mtime = st.ModTime()
	}
	// In keys.json, so in effect now (a revoked key stops working), even
	// when its directory sync is still owed: then errNotDurable says so.
	ks.publish(next, mtime, sha256.Sum256(data))
	return werr
}

func (ks *KeyStore) Add(name string, models []string, maxConcurrent int) (string, Key, error) {
	return ks.AddWith(Key{Name: name, Models: models, MaxConcurrent: maxConcurrent})
}

// AddWith creates a key from a template (name, models and limits are copied).
func (ks *KeyStore) AddWith(tpl Key) (string, Key, error) {
	if err := validateLimits(&tpl); err != nil {
		return "", Key{}, err
	}
	name := strings.TrimSpace(tpl.Name)
	if name == "" {
		return "", Key{}, errors.New("key name is required")
	}
	if err := checkKeyName(name); err != nil {
		return "", Key{}, err
	}
	token := "sk-mr-" + randHex(24)
	var k *Key
	err := ks.mutate(func(keys []*Key) ([]*Key, error) {
		ids := map[string]bool{}
		for _, o := range keys {
			if strings.EqualFold(o.Name, name) {
				return nil, fmt.Errorf("a key named %q already exists", name)
			}
			ids[o.ID] = true
		}
		id := randHex(8)
		for ids[id] {
			id = randHex(8)
		}
		k = &Key{
			ID:            id,
			Name:          name,
			Hash:          hashToken(token),
			Prefix:        token[:12],
			Created:       time.Now().UTC().Truncate(time.Second),
			Models:        slices.Clone(tpl.Models),
			MaxConcurrent: tpl.MaxConcurrent,
			DailyTokens:   tpl.DailyTokens,
			MonthlyTokens: tpl.MonthlyTokens,
			RPM:           tpl.RPM,
			LogBodies:     tpl.LogBodies,
			Priority:      tpl.Priority,
			Expires:       tpl.Expires,
			AllowedIPs:    slices.Clone(tpl.AllowedIPs),
			Batches:       tpl.Batches,
		}
		return append(keys, k), nil
	})
	if err != nil && !errors.Is(err, errNotDurable) {
		return "", Key{}, err
	}
	return token, k.clone(), err // errNotDurable: created, not yet power-loss safe
}

// Update applies fn to a copy of the key with the given ID or name, validates
// it and saves; the stored key is replaced, never modified in place. fn may
// change Name, Models and the limits.
func (ks *KeyStore) Update(ref string, fn func(k *Key) error) (Key, error) {
	var out Key
	err := ks.mutate(func(keys []*Key) ([]*Key, error) {
		for i, old := range keys {
			if old.ID != ref && !strings.EqualFold(old.Name, ref) {
				continue
			}
			k := old.clone()
			if err := fn(&k); err != nil {
				return nil, err
			}
			k.ID, k.Hash, k.Prefix, k.Created = old.ID, old.Hash, old.Prefix, old.Created
			k.Rotated, k.PrevHash, k.PrevPrefix, k.PrevUntil = old.Rotated, old.PrevHash, old.PrevPrefix, old.PrevUntil
			k.Name = strings.TrimSpace(k.Name)
			if k.Name == "" {
				return nil, errors.New("key name is required")
			}
			if err := checkKeyName(k.Name); err != nil {
				return nil, err
			}
			for _, o := range keys {
				if o != old && strings.EqualFold(o.Name, k.Name) {
					return nil, fmt.Errorf("a key named %q already exists", k.Name)
				}
			}
			if err := validateLimits(&k); err != nil {
				return nil, err
			}
			keys[i] = &k
			out = k.clone()
			return keys, nil
		}
		return nil, keyNotFound(ref)
	})
	return out, err
}

// Revoke deletes a key by ID or name. The key stops working only once the
// deletion is on disk, so a restart can't bring it back.
func (ks *KeyStore) Revoke(ref string) (Key, error) {
	var out Key
	err := ks.mutate(func(keys []*Key) ([]*Key, error) {
		for i, k := range keys {
			if k.ID == ref || strings.EqualFold(k.Name, ref) {
				out = k.clone()
				return append(keys[:i:i], keys[i+1:]...), nil
			}
		}
		return nil, keyNotFound(ref)
	})
	return out, err
}

// errKeyNotFound is wrapped by the error for a key ref that names no key.
var errKeyNotFound = errors.New("no such key")

func keyNotFound(ref string) error {
	return &wrapMsg{fmt.Sprintf("no key with id or name %q", ref), errKeyNotFound}
}

// wrapMsg is an error with its own message that still matches err
// (errors.Is) without repeating err's text.
type wrapMsg struct {
	msg string
	err error
}

func (e *wrapMsg) Error() string { return e.msg }
func (e *wrapMsg) Unwrap() error { return e.err }

// clone returns a deep copy (Models included).
func (k *Key) clone() Key {
	c := *k
	c.Models = slices.Clone(k.Models)
	c.AllowedIPs = slices.Clone(k.AllowedIPs)
	for _, p := range []**time.Time{&c.Expires, &c.Rotated, &c.PrevUntil} {
		if *p != nil {
			t := **p
			*p = &t
		}
	}
	return c
}

// Lookup returns a private copy of the key for a token, or nil.
func (ks *KeyStore) Lookup(token string) *Key {
	k, _ := ks.LookupToken(token, time.Now())
	return k
}

// LookupToken is Lookup that also reports a rotated key's previous token
// (prev), which works until the key's PrevUntil.
func (ks *KeyStore) LookupToken(token string, now time.Time) (k *Key, prev bool) {
	if token == "" {
		return nil, false
	}
	h := hashToken(token)
	ks.mu.RLock()
	found := ks.byHash[h]
	if found == nil {
		if p := ks.byPrev[h]; p != nil && p.prevValid(now) {
			found, prev = p, true
		}
	}
	ks.mu.RUnlock()
	if found == nil {
		return nil, false
	}
	c := found.clone()
	c.viaPrev = prev
	if prev {
		ks.prevUsed.Store(c.ID, now)
	}
	return &c, prev
}

// ByID returns a private copy of the key with the given id, or nil (revoked).
func (ks *KeyStore) ByID(id string) *Key {
	ks.mu.RLock()
	defer ks.mu.RUnlock()
	for _, k := range ks.keys {
		if k.ID == id {
			c := k.clone()
			return &c
		}
	}
	return nil
}

// prevLastUsed is when a rotated key's previous token was last used (since
// this process started), or zero.
func (ks *KeyStore) prevLastUsed(id string) time.Time {
	if v, ok := ks.prevUsed.Load(id); ok {
		return v.(time.Time)
	}
	return time.Time{}
}

// maxRotateGrace bounds how long a rotated key's previous token may work.
const maxRotateGrace = 7 * 24 * time.Hour

// Rotate gives the key with the given ID or name a new token, returned once.
// Its id, name, limits and usage stay. The token it had keeps working for
// grace (0: not at all), replacing any earlier previous token.
func (ks *KeyStore) Rotate(ref string, grace time.Duration) (string, Key, error) {
	if grace < 0 || grace > maxRotateGrace {
		return "", Key{}, fmt.Errorf("grace must be from 0 to %s", "7d")
	}
	token := "sk-mr-" + randHex(24)
	var out Key
	err := ks.mutate(func(keys []*Key) ([]*Key, error) {
		for i, old := range keys {
			if old.ID != ref && !strings.EqualFold(old.Name, ref) {
				continue
			}
			k := old.clone()
			now := time.Now().UTC()
			at := now.Truncate(time.Second)
			k.Rotated = &at
			k.PrevHash, k.PrevPrefix, k.PrevUntil = "", "", nil
			if grace > 0 {
				until := now.Add(grace)
				k.PrevHash, k.PrevPrefix, k.PrevUntil = old.Hash, old.Prefix, &until
			}
			k.Hash, k.Prefix = hashToken(token), token[:12]
			keys[i] = &k
			out = k.clone()
			return keys, nil
		}
		return nil, keyNotFound(ref)
	})
	if err != nil && !errors.Is(err, errNotDurable) {
		return "", Key{}, err
	}
	return token, out, err
}

// graceText writes a grace period as it's entered: "24h", "7d", "90m", "0".
func graceText(d time.Duration) string {
	switch {
	case d == 0:
		return "0"
	case d%(24*time.Hour) == 0:
		return strconv.Itoa(int(d/(24*time.Hour))) + "d"
	case d%time.Hour == 0:
		return strconv.Itoa(int(d/time.Hour)) + "h"
	case d%time.Minute == 0:
		return strconv.Itoa(int(d/time.Minute)) + "m"
	}
	return d.String()
}

// parseGrace reads a rotation's grace period: a duration ("24h", "90m"),
// days ("7d"), or "0"/"none".
func parseGrace(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	switch {
	case s == "":
		return 24 * time.Hour, nil
	case s == "0" || s == "none" || s == "now":
		return 0, nil
	case strings.HasSuffix(s, "d"):
		if n, err := strconv.Atoi(strings.TrimSuffix(s, "d")); err == nil && n >= 0 && n <= 7 {
			return time.Duration(n) * 24 * time.Hour, nil
		}
	default:
		if d, err := time.ParseDuration(s); err == nil && d >= 0 && d <= maxRotateGrace {
			return d, nil
		}
	}
	return 0, fmt.Errorf("grace must be \"0\", a duration (\"24h\") or days (\"7d\"), at most 7 days, not %q", s)
}

// current is the published key with hash (nil once revoked, or once a
// rotated-away token stops working): read only, as published keys are
// never modified.
func (ks *KeyStore) current(hash string) *Key {
	ks.mu.RLock()
	defer ks.mu.RUnlock()
	h := strings.ToLower(hash)
	if k := ks.byHash[h]; k != nil {
		return k
	}
	// A request admitted with a token since rotated away: its key, while
	// that token still works.
	if k := ks.byPrev[h]; k != nil && k.prevValid(time.Now()) {
		return k
	}
	return nil
}

func (ks *KeyStore) List() []Key {
	ks.mu.RLock()
	defer ks.mu.RUnlock()
	out := make([]Key, len(ks.keys))
	for i, k := range ks.keys {
		out[i] = k.clone()
	}
	return out
}

func (ks *KeyStore) Count() int {
	ks.mu.RLock()
	defer ks.mu.RUnlock()
	return len(ks.keys)
}

// keyShareLimit is how many requests at once a key without max_concurrent
// may have: key_share of max_inflight, at least 1.
func keyShareLimit(cfg *Config) int64 {
	return max(1, int64(cfg.KeyShare*float64(cfg.MaxInflight)))
}

// effectiveMaxConcurrent is the limit acquire holds k to.
func effectiveMaxConcurrent(k *Key, cfg *Config) int64 {
	if k.MaxConcurrent > 0 {
		return int64(k.MaxConcurrent)
	}
	return keyShareLimit(cfg)
}

// acquire counts an in-flight request for the key and enforces MaxConcurrent.
// A key without max_concurrent is held to share (key_share of max_inflight),
// so one runaway client can't take every slot from the others.
func (ks *KeyStore) acquire(k *Key, share int64) (release func(), ok bool) {
	v, _ := ks.active.LoadOrStore(k.ID, new(atomic.Int64))
	c := v.(*atomic.Int64)
	limit := int64(k.MaxConcurrent)
	if limit <= 0 {
		limit = share
	}
	if n := c.Add(1); limit > 0 && n > limit {
		c.Add(-1)
		return nil, false
	}
	return func() { c.Add(-1) }, true
}

// allowRate records a request against the key's per-minute limit. When over
// the limit it returns how long until a slot frees up.
func (ks *KeyStore) allowRate(k *Key, now time.Time) (bool, time.Duration) {
	if k.RPM <= 0 {
		return true, 0
	}
	ks.rpmMu.Lock()
	defer ks.rpmMu.Unlock()
	cutoff := now.Add(-time.Minute)
	ts := ks.rpm[k.ID]
	i := 0
	for i < len(ts) && !ts[i].After(cutoff) {
		i++
	}
	ts = ts[i:]
	if len(ts) >= k.RPM {
		ks.rpm[k.ID] = ts
		return false, ts[0].Sub(cutoff)
	}
	// Keep the window sorted even if callers' clocks were read out of order
	// (concurrent requests), since pruning above relies on it.
	j := len(ts)
	for j > 0 && ts[j-1].After(now) {
		j--
	}
	ts = append(ts, time.Time{})
	copy(ts[j+1:], ts[j:])
	ts[j] = now
	ks.rpm[k.ID] = ts
	return true, 0
}

// pruneRuntime forgets the in-flight counters of keys that no longer exist
// (revoked or removed) and are idle, and per-minute windows with nothing in
// the last minute, so key churn doesn't grow memory for the process's life.
func (ks *KeyStore) pruneRuntime(now time.Time) {
	ks.mu.RLock()
	live := make(map[string]bool, len(ks.keys))
	for _, k := range ks.keys {
		live[k.ID] = true
	}
	ks.mu.RUnlock()
	ks.active.Range(func(id, v any) bool {
		if c := v.(*atomic.Int64); !live[id.(string)] && c.Load() == 0 {
			ks.active.CompareAndDelete(id, v)
		}
		return true
	})
	ks.rpmMu.Lock()
	cutoff := now.Add(-time.Minute)
	for id, ts := range ks.rpm {
		if len(ts) == 0 || !ts[len(ts)-1].After(cutoff) {
			delete(ks.rpm, id)
		}
	}
	ks.rpmMu.Unlock()
}

func (ks *KeyStore) recentRate(id string, now time.Time) int {
	ks.rpmMu.Lock()
	defer ks.rpmMu.Unlock()
	n := 0
	for _, t := range ks.rpm[id] {
		if t.After(now.Add(-time.Minute)) {
			n++
		}
	}
	return n
}

func (ks *KeyStore) inflight(id string) int64 {
	if v, ok := ks.active.Load(id); ok {
		return v.(*atomic.Int64).Load()
	}
	return 0
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}
