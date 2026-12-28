package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llmodelrouter/internal/rawjson"
)

// stateOwners remembers which API key created each stored Responses object,
// conversation and output item the router has seen pass, so another key
// can't continue or reference it (previous_response_id, conversation, an
// item_reference): the backend gets the router's shared provider credential,
// not the caller's identity, so the provider can't tell keys apart.
//
// Ownership is per upstream state domain (stateDomain: one base URL and
// credential), since two providers may hand out the same id. IDs the router
// never saw (made in earlier builds, forgotten past maxStateOwners, or at the
// provider directly) are refused unless strict_state is false: this keeps keys apart
// for what goes through the router; it doesn't replace separate provider
// accounts per tenant.
type stateOwners struct {
	mu    sync.Mutex
	path  string
	owner map[string]string // domain+"\x00"+id -> key ID
	// alias: a domain whose ids now live under another (a state_domain set
	// for that account, see rekey): lookups and new ids in it go there, so
	// requests still on the previous config keep their ownership checks.
	alias map[string]string
	// byKey holds the same ids per API key, oldest first, and total counts
	// them: when the store is full, the key holding the most gives up its
	// oldest (addLocked), so one key's volume can't push out another's ids.
	byKey map[string]*ownerQueue
	total int
	// size is a stored response's total_tokens (its input, history
	// included, plus its output): about what a continuation of it makes the
	// backend read again; for a conversation, that of the last turn that ran
	// alone (see beginTurn). Kept
	// for ids in owner only, and saved with them.
	size map[string]int64
	// turns: conversations with a turn in flight through this router (see
	// beginTurn), in memory only; an entry goes when its last turn ends.
	turns  map[string]*convTurns
	turnN  uint64      // numbers turns, across conversations (a turn's rev is unique)
	gen    uint64      // bumped by every change
	timer  *time.Timer // the pending save, if any
	saving bool        // the timer's save is running: no other is scheduled meanwhile
	shut   bool

	saveMu   sync.Mutex // one save at a time, start to finish
	savedGen uint64     // the generation on disk (under saveMu)

	// The turn journal (journalPath): conversations whose size a turn
	// dropped, synced before that turn is sent, so a crash before the next
	// save can't bring the old size back (openStateOwners). A save that
	// covers every entry removes it.
	// One writer (journalLoop) appends and syncs what requests queue on
	// jch (bounded): a request waits for it only within its own limits.
	journalMu sync.Mutex
	journalN  atomic.Uint64 // entries appended (under journalMu)
	// journalGood is the journal's length up to its last acknowledged
	// entry (under journalMu): what a failed write left after it is cut off
	// before the next append. -1: not known (a journal that couldn't be
	// read), a fragment is then closed with a newline instead.
	journalGood int64
	jch         chan journalReq
	jquit       chan struct{}
	jdone       chan struct{}
	journalFail func() error // test seam: called by the writer before it writes (may block)
	// conv: sizes that are a conversation's (sizeConversationLocked), the
	// only ones that change: a journal that can't be read drops them.
	conv map[string]bool

	evicted   atomic.Int64 // ids forgotten to stay under maxStateOwners (their owners are then unknown)
	loadErrs  atomic.Int64 // an unreadable file at start (set aside)
	writeErrs atomic.Int64 // failed saves (retried)
	lastErr   atomic.Value // string

	beforeWrite func() // test seam: called by save just before it writes
}

// maxStateOwners bounds the ids remembered, over every key. Past it, the key
// with the most ids forgets its oldest: a key holding no more than its even
// share (maxStateOwners over the keys with ids) never loses one to another.
const maxStateOwners = 100000

// ownerQueue is one API key's ids, oldest first from head (a ring: forgetting
// one copies nothing, and it grows by doubling).
type ownerQueue struct {
	ids  []string
	head int
	n    int
}

func (q *ownerQueue) push(k string) {
	if q.n == len(q.ids) {
		grown := make([]string, max(2*len(q.ids), 16))
		for i := range q.n {
			grown[i] = q.ids[(q.head+i)%len(q.ids)]
		}
		q.ids, q.head = grown, 0
	}
	q.ids[(q.head+q.n)%len(q.ids)] = k
	q.n++
}

func (q *ownerQueue) pop() string {
	k := q.ids[q.head]
	q.ids[q.head] = ""
	q.head = (q.head + 1) % len(q.ids)
	q.n--
	return k
}

// each calls fn with every slot, oldest first; fn may replace what it holds.
func (q *ownerQueue) each(fn func(k *string)) {
	for i := range q.n {
		fn(&q.ids[(q.head+i)%len(q.ids)])
	}
}

// ownersSaveDelay batches saves: many responses in a burst cost one write.
var ownersSaveDelay = 2 * time.Second // a var for tests

func openStateOwners(path string) *stateOwners {
	o := &stateOwners{path: path, owner: map[string]string{}, alias: map[string]string{}, byKey: map[string]*ownerQueue{}, size: map[string]int64{}, turns: map[string]*convTurns{}, conv: map[string]bool{}}
	o.startJournal()
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			o.failed(&o.loadErrs, fmt.Errorf("reading %s: %w", path, err))
		}
		return o
	}
	var f struct {
		V       int               `json:"v"`
		Owners  [][3]string       `json:"owners"`               // [domain, id, key ID], each key's oldest first
		Aliases map[string]string `json:"aliases,omitempty"`    // domain -> the domain its ids moved to
		Sizes   []ownerSize       `json:"sizes,omitempty"`      //
		Flags   bool              `json:"conv_flags,omitempty"` // sizes say which are conversations
	}
	if json.Unmarshal(data, &f) != nil || f.V != 2 {
		// Not what this version writes (unreadable, or a legacy format):
		// kept aside rather than silently dropped, and reported.
		aside := fmt.Sprintf("%s.corrupt-%s", path, time.Now().Format("20060102-150405"))
		if f.V == 0 && json.Valid(data) {
			aside = path + ".v1" // Legacy IDs weren't scoped to an upstream: not reused
		} else {
			o.failed(&o.loadErrs, fmt.Errorf("%s is unreadable; moved to %s", path, aside))
		}
		if err := os.Rename(path, aside); err != nil {
			log.Printf("state owners: %v", err)
		}
		return o
	}
	for from, to := range f.Aliases {
		o.alias[from] = to
	}
	for _, p := range f.Owners {
		o.addLocked(ownerKey(o.canonLocked(p[0]), p[1]), p[2])
	}
	for _, s := range f.Sizes {
		if k := ownerKey(o.canonLocked(s.D), s.I); o.owner[k] != "" && s.N >= 0 {
			o.size[k] = s.N
			// Previously, a size didn't say: a conversation is told by
			// its id then (OpenAI's are conv_...).
			if s.C || (!f.Flags && strings.HasPrefix(s.I, "conv")) {
				o.conv[k] = true
			}
		}
	}
	o.savedGen = o.gen
	o.replayJournal(f.Flags)
	return o
}

// journalPath is where the turn journal is kept, beside the owners file.
func (o *stateOwners) journalPath() string {
	return strings.TrimSuffix(o.path, ".json") + ".turns"
}

// replayJournal drops the size of every conversation the journal lists: a
// turn on it was sent and the save that followed may not have happened, so
// what it holds now isn't known. Saved again (and the journal removed) soon.
//
// A journal that can't be read whole (an error, a line too long, a line that
// isn't an entry anywhere but at the end) could hide one: then every
// conversation's size is dropped (every size, if the file doesn't say which
// are conversations), and the problem is reported. A last line without its
// newline is a write that was cut off and never acknowledged: ignored.
func (o *stateOwners) replayJournal(flagged bool) {
	path := o.journalPath()
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return
	}
	dropped, uncertain := 0, err
	if err == nil {
		r := bufio.NewReader(f)
		for uncertain == nil {
			line, over, torn, rerr := readBoundedLine(r, maxJournalLine)
			if rerr == io.EOF {
				break
			}
			if !torn && !over {
				o.journalGood += int64(len(line))
			}
			if over || len(bytes.TrimSpace(line)) > 0 {
				var e ownerSize
				switch {
				case over:
					uncertain = fmt.Errorf("a line over %d bytes", maxJournalLine)
				case json.Unmarshal(line, &e) != nil || e.I == "":
					if !torn {
						uncertain = errors.New("an unreadable entry")
					}
				default:
					if k := ownerKey(o.canonLocked(e.D), e.I); hasKey(o.size, k) {
						delete(o.size, k)
						delete(o.conv, k)
						dropped++
					}
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				uncertain = rerr
			}
		}
		f.Close()
	}
	if uncertain != nil {
		o.journalGood = -1
		for k := range o.size {
			if o.conv[k] || !flagged {
				delete(o.size, k)
				delete(o.conv, k)
				dropped++
			}
		}
		what := "every conversation's size was"
		if !flagged {
			what = "every saved size was"
		}
		o.failed(&o.loadErrs, fmt.Errorf("the turn journal %s can't be trusted (%v): %s dropped", path, uncertain, what))
	}
	o.gen++ // saved again even if nothing was dropped: that removes the journal
	o.scheduleLocked()
	if dropped > 0 {
		log.Printf("state owners: %d sizes dropped (a turn was in flight when the router stopped)", dropped)
	}
}

// maxJournalLine bounds one journal entry (a domain and an id of at most 256).
const maxJournalLine = 4096

func hasKey[V any](m map[string]V, k string) bool {
	_, ok := m[k]
	return ok
}

// journalQueue bounds the entries waiting for the writer: past it, a turn
// isn't sent (its drop couldn't be recorded in time anyway).
const journalQueue = 256

type journalReq struct {
	line []byte
	done chan error // buffered: the writer never waits for a caller that left
}

var (
	errJournalFull   = errors.New("the turn journal's queue is full")
	errJournalSlow   = errors.New("the disk didn't take the turn journal entry in time")
	errJournalClosed = errors.New("the turn journal is closed")
)

func (o *stateOwners) startJournal() {
	o.jch = make(chan journalReq, journalQueue)
	o.jquit, o.jdone = make(chan struct{}), make(chan struct{})
	go o.journalLoop()
}

// journalLoop is the journal's only writer: it takes what is queued, appends
// it in one write, syncs once, and answers each entry.
func (o *stateOwners) journalLoop() {
	defer close(o.jdone)
	for {
		var batch []journalReq
		select {
		case r := <-o.jch:
			batch = append(batch, r)
		case <-o.jquit:
			return
		}
	more:
		for len(batch) < journalQueue {
			select {
			case r := <-o.jch:
				batch = append(batch, r)
			default:
				break more
			}
		}
		err := o.appendJournal(batch)
		for _, r := range batch {
			r.done <- err
		}
	}
}

// appendJournal writes and syncs a batch of entries. A file whose last line
// was cut off (a write that failed) gets its newline first, so a fragment
// can't swallow the next entry.
func (o *stateOwners) appendJournal(batch []journalReq) error {
	if o.journalFail != nil {
		if err := o.journalFail(); err != nil { // before the lock: a blocked seam is a stuck disk
			o.failed(&o.writeErrs, fmt.Errorf("can't journal a conversation turn: %w", err))
			return err
		}
	}
	o.journalMu.Lock()
	defer o.journalMu.Unlock()
	o.journalN.Add(uint64(len(batch)))
	err := func() error {
		path := o.journalPath()
		_, statErr := os.Stat(path)
		var f *os.File
		var err error
		if o.journalGood < 0 {
			f, _, err = openAppendRepaired(path)
		} else {
			// Whatever a failed write left past the last acknowledged entry
			// is cut off: it was never acknowledged, and glued to the next
			// entry it would hide that one.
			f, err = os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
			if err == nil {
				if st, serr := f.Stat(); serr != nil {
					err = serr
				} else if st.Size() != o.journalGood {
					err = f.Truncate(o.journalGood)
				}
				if err == nil {
					_, err = f.Seek(o.journalGood, io.SeekStart)
				}
				if err != nil {
					f.Close()
				}
			}
		}
		if err != nil {
			return err
		}
		var buf []byte
		for _, r := range batch {
			buf = append(append(buf, r.line...), '\n')
		}
		if _, err := f.Write(buf); err != nil {
			f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		// Its name too: a new file, or one whose directory still owes a
		// sync (a failed one here before, or a snapshot replaced there).
		if err := settleDirDebt(path, os.IsNotExist(statErr)); err != nil {
			return err
		}
		if o.journalGood >= 0 {
			o.journalGood += int64(len(buf))
		}
		return nil
	}()
	if err != nil {
		o.failed(&o.writeErrs, fmt.Errorf("can't journal a conversation turn: %w", err))
	}
	return err
}

// journalTurn records, synced, that a turn on a conversation (as claimed) is
// about to be sent: its old size mustn't come back after a crash. It waits
// for the writer until deadline at most, and no longer than ctx: an error
// means the entry may not be on disk, and the turn mustn't be sent. (The
// entry may still be written later: one more conversation is then unknown
// after a restart, nothing worse.)
func (o *stateOwners) journalTurn(ctx context.Context, ref turnRef, deadline time.Time) error {
	if o == nil || ref.key == "" {
		return nil
	}
	domain, id, _ := strings.Cut(ref.key, "\x00")
	line, _ := json.Marshal(ownerSize{D: domain, I: id})
	r := journalReq{line: line, done: make(chan error, 1)}
	select {
	case <-o.jquit:
		return errJournalClosed
	default:
	}
	select {
	case o.jch <- r:
	default:
		o.failed(&o.writeErrs, errJournalFull)
		return errJournalFull // a stuck disk: answered now, not after a wait
	}
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case err := <-r.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return errJournalSlow
	case <-o.jquit:
		return errJournalClosed
	}
}

// journalQueued is how many entries wait for the writer.
func (o *stateOwners) journalQueued() int {
	if o == nil || o.jch == nil {
		return 0
	}
	return len(o.jch)
}

func (o *stateOwners) failed(counter *atomic.Int64, err error) {
	counter.Add(1)
	o.lastErr.Store(err.Error())
	log.Printf("state owners: %v", err)
}

func ownerKey(domain, id string) string { return domain + "\x00" + id }

// canonLocked is the domain domain's ids are kept under (see alias).
func (o *stateOwners) canonLocked(domain string) string {
	if to, ok := o.alias[domain]; ok {
		return to
	}
	return domain
}

// stateDomain names an upstream state domain (base URL, credential, account
// scope) without holding the credential: the same identity stateDomains
// counts.
func stateDomain(url, key, org, project string) string {
	h := sha256.Sum256([]byte(url + "\x00" + key + "\x00" + org + "\x00" + project))
	return hex.EncodeToString(h[:8])
}

// stateID is the upstream state domain of a deployment: its configured
// state_domain, or else one derived from URL, key and scope (stateDomain).
// The ownership check and the several-deployments rule both use it.
func (b *binding) stateID() string {
	if b.stateName != "" {
		return "name:" + b.stateName
	}
	return b.legacyStateID()
}

// legacyStateID is the domain derived from URL, key and scope, whatever
// state_domain says (where ids recorded before it was set are).
func (b *binding) legacyStateID() string { return stateDomain(b.URL, b.APIKey, b.Org, b.Project) }

// rekey moves the ids recorded in domain from to domain to (a state_domain
// just set for that account), keeping their owners. An id already known in
// to keeps its owner there. If from had already been moved to another
// state_domain (now renamed), the ids there move too. It returns how many
// moved.
func (o *stateOwners) rekey(from, to string) int {
	if o == nil || from == to {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	prefixes := []string{from + "\x00"}
	if old := o.alias[from]; old != "" && old != to {
		// A rename: the account's ids live under the name it had.
		prefixes = append(prefixes, old+"\x00")
		o.alias[old] = to
	}
	moved := 0
	if o.alias[from] != to {
		old := o.alias[from]
		o.alias[from] = to
		for f, t := range o.alias {
			if t == from || (old != "" && t == old) {
				o.alias[f] = to // an older alias of from (or of its old name) follows it
			}
		}
		delete(o.alias, to) // never an alias of itself
		o.gen++
		o.scheduleLocked()
	}
	for _, q := range o.byKey {
		q.each(func(slot *string) {
			k := *slot
			var prefix string
			for _, p := range prefixes {
				if strings.HasPrefix(k, p) {
					prefix = p
					break
				}
			}
			if prefix == "" {
				return
			}
			owner, ok := o.owner[k]
			if !ok {
				return
			}
			delete(o.owner, k)
			n, sized := o.size[k]
			isConv := o.conv[k]
			delete(o.size, k)
			delete(o.conv, k)
			nk := ownerKey(to, k[len(prefix):])
			if _, taken := o.owner[nk]; taken {
				return // the slot keeps the old key, now unknown: skipped when saved
			}
			o.owner[nk] = owner
			if sized {
				o.size[nk] = n
				if isConv {
					o.conv[nk] = true
				}
			}
			*slot = nk
			moved++
		})
	}
	// Turns in flight follow their conversations, so their answers still
	// size them. Two turns that meet under the new name overlapped: neither
	// sizes it (a new rev), and the moved one's refs follow it (into).
	for k, t := range o.turns {
		var prefix string
		for _, p := range prefixes {
			if strings.HasPrefix(k, p) {
				prefix = p
				break
			}
		}
		if prefix == "" {
			continue
		}
		delete(o.turns, k)
		nk := ownerKey(to, k[len(prefix):])
		if there := o.turns[nk]; there != nil {
			there.inflight += t.inflight
			o.turnN++
			there.rev = o.turnN
			t.into = there
			continue
		}
		t.key = nk
		o.turns[nk] = t
	}
	if moved > 0 {
		o.gen++
		o.scheduleLocked()
	}
	return moved
}

// adoptStateDomains moves ids recorded under a deployment's derived domain to
// its state_domain, for each deployment in rt that has one. Run whenever a
// config is published (the key is still the one the ids were made with
// when state_domain is set before rotating).
func (s *Server) adoptStateDomains(rt *Router) {
	if s.owners == nil {
		return
	}
	seen := map[[2]string]bool{}
	for _, r := range rt.routes {
		for _, b := range r.Backends {
			if b.stateName == "" {
				continue
			}
			p := [2]string{b.legacyStateID(), b.stateID()}
			if seen[p] {
				continue
			}
			seen[p] = true
			if n := s.owners.rekey(p[0], p[1]); n > 0 {
				log.Printf("state owners: %d stored ids of %s now belong to state_domain %q", n, safeURL(b.URL), b.stateName)
			}
		}
	}
}

// add records that keyID created id in domain. An id already known keeps
// its first owner (a backend echoing someone else's id can't take it over).
func (o *stateOwners) add(domain, id, keyID string) {
	if o == nil || id == "" || keyID == "" || len(id) > 256 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.shut || !o.addLocked(ownerKey(o.canonLocked(domain), id), keyID) {
		return
	}
	o.scheduleLocked()
}

// scheduleLocked arranges a save ownersSaveDelay from now. There is at most
// one pending or running at a time: while a save is stuck on a slow disk,
// changes don't queue more behind it; one more runs after it if anything is
// still unsaved (changed meanwhile, or the write failed).
func (o *stateOwners) scheduleLocked() {
	if o.timer == nil && !o.saving && !o.shut {
		o.timer = time.AfterFunc(ownersSaveDelay, func() {
			o.mu.Lock()
			o.timer, o.saving = nil, true
			o.mu.Unlock()
			onDisk := o.save()
			o.mu.Lock()
			o.saving = false
			if o.gen != onDisk {
				o.scheduleLocked()
			}
			o.mu.Unlock()
		})
	}
}

func (o *stateOwners) addLocked(k, keyID string) bool {
	if _, ok := o.owner[k]; ok || keyID == "" {
		return false
	}
	q := o.byKey[keyID]
	if q == nil {
		q = &ownerQueue{}
		o.byKey[keyID] = q
	}
	if o.total >= maxStateOwners {
		// Full: the key with the most ids forgets its oldest (this key, when
		// none has more). A few keys to look through, and nothing copied.
		most, from := q, keyID
		for id, other := range o.byKey {
			if other.n > most.n {
				most, from = other, id
			}
		}
		if old := most.pop(); o.owner[old] == from {
			delete(o.owner, old) // not a slot left behind by rekey, whose id may be another's by now
			delete(o.size, old)
			delete(o.conv, old)
		}
		o.total--
		o.evicted.Add(1)
		if most.n == 0 && most != q {
			delete(o.byKey, from)
		}
	}
	q.push(k)
	o.total++
	o.owner[k] = keyID
	o.gen++
	return true
}

// lookup reports who created id in domain, if the router saw it.
func (o *stateOwners) lookup(domain, id string) (keyID string, known bool) {
	if o == nil || id == "" {
		return "", false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	keyID, known = o.owner[ownerKey(o.canonLocked(domain), id)]
	return keyID, known
}

// ownerSize is a saved size: domain, id, tokens.
type ownerSize struct {
	D string `json:"d"`
	I string `json:"i"`
	N int64  `json:"n"`
	C bool   `json:"c,omitempty"` // a conversation's
}

// setSize records a stored response's size in tokens (see size), for an id
// already recorded as owned.
func (o *stateOwners) setSize(domain, id string, n int64) {
	if o == nil || id == "" || n < 0 {
		return // a known 0 is kept: it differs from a size never seen
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	k := ownerKey(o.canonLocked(domain), id)
	if cur, ok := o.size[k]; o.owner[k] != "" && (!ok || cur != n) {
		o.size[k] = n
		o.gen++
		o.scheduleLocked() // saved with the owners: a restart keeps it
	}
}

// convTurns tracks a conversation's turns in flight: rev is the latest one
// begun (numbered across conversations, so a turn from an entry since ended
// can't pass for a newer one), inflight those not ended. key is where it is
// kept in turns (rekey moves it); into, the entry it was merged into (two
// domains renamed into one), which its refs follow.
type convTurns struct {
	key      string
	rev      uint64
	inflight int
	prev     int64 // the size the latest turn dropped (-1: none), for abandonTurn
	into     *convTurns
}

func (t *convTurns) live() *convTurns {
	for t.into != nil {
		t = t.into
	}
	return t
}

// turnRef is one turn on a conversation (claimTurn): its answer may size the
// conversation only if no other turn overlapped it.
type turnRef struct {
	t       *convTurns // nil: no turn
	key     string     // the conversation's ownerKey when it began (journalTurn)
	rev     uint64
	clean   bool // no other turn was in flight when it began
	dropped bool // it dropped a known size (journaled before sending)
}

// convSnap is what the router knows of a conversation: its size (if known),
// and whether a turn on it is in flight.
type convSnap struct {
	n           int64
	known, busy bool
}

// convState is a conversation's current snapshot.
func (o *stateOwners) convState(domain, conv string) convSnap {
	if o == nil || conv == "" {
		return convSnap{}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	k := ownerKey(o.canonLocked(domain), conv)
	n, ok := o.size[k]
	return convSnap{n: n, known: ok, busy: o.turns[k] != nil}
}

type claimResult int

const (
	claimOK      claimResult = iota
	claimBusy                // another turn is in flight
	claimChanged             // not what the request was admitted on (now says what is)
)

// claimTurn starts a turn on a conversation just before it is sent, in one
// step with checking what the request was admitted on (want): when its size
// protects something (protected: a quota, a prompt or context limit), a
// conversation with a turn in flight isn't claimed (claimBusy), nor one
// whose size changed since (claimChanged, with the current snapshot, to
// check again). Unprotected, it is claimed whatever its state.
func (o *stateOwners) claimTurn(domain, conv string, want convSnap, protected bool) (turnRef, convSnap, claimResult) {
	if o == nil || conv == "" {
		return turnRef{}, convSnap{}, claimOK
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	k := ownerKey(o.canonLocked(domain), conv)
	n, ok := o.size[k]
	now := convSnap{n: n, known: ok, busy: o.turns[k] != nil}
	if protected {
		if now.busy {
			return turnRef{}, now, claimBusy
		}
		if now.known != want.known || now.n != want.n {
			return turnRef{}, now, claimChanged
		}
	}
	return o.beginTurnLocked(k), now, claimOK
}

// beginTurn starts a turn on a conversation unconditionally (one the backend
// just created, see recordResponse).
func (o *stateOwners) beginTurn(domain, conv string) turnRef {
	if o == nil || conv == "" {
		return turnRef{}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.beginTurnLocked(ownerKey(o.canonLocked(domain), conv))
}

// beginTurnLocked: a conversation is mutable, so while a turn runs what it
// holds isn't known, and its size is dropped. The turn's own answer may set
// it again (recordResponse). On disk, the drop is saved later: the caller
// journals it (journalTurn) before sending, so a crash can't bring it back.
func (o *stateOwners) beginTurnLocked(k string) turnRef {
	t := o.turns[k]
	if t == nil {
		t = &convTurns{key: k}
		o.turns[k] = t
	}
	o.turnN++
	t.rev = o.turnN
	ref := turnRef{t: t, key: k, rev: t.rev, clean: t.inflight == 0}
	t.inflight++
	t.prev = -1
	if n, ok := o.size[k]; ok {
		t.prev, ref.dropped = n, true
		delete(o.size, k)
		delete(o.conv, k)
		o.gen++
		o.scheduleLocked()
	}
	return ref
}

// endTurn ends a turn (whatever its answer).
func (o *stateOwners) endTurn(ref turnRef) {
	if o == nil || ref.t == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.endTurnLocked(ref)
}

func (o *stateOwners) endTurnLocked(ref turnRef) {
	t := ref.t.live()
	if t.inflight--; t.inflight <= 0 && o.turns[t.key] == t {
		delete(o.turns, t.key)
	}
}

// abandonTurn ends a turn that was never sent: the size it dropped comes
// back, if nothing else happened to the conversation since (no other turn
// began, none is in flight).
func (o *stateOwners) abandonTurn(ref turnRef) {
	if o == nil || ref.t == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	t := ref.t.live()
	if ref.dropped && t == ref.t && t.rev == ref.rev && t.inflight == 1 && t.prev >= 0 && o.owner[t.key] != "" && !hasKey(o.size, t.key) {
		o.size[t.key] = t.prev
		o.conv[t.key] = true
		o.gen++
		o.scheduleLocked()
	}
	o.endTurnLocked(ref)
}

// sizeConversationLocked sets a conversation's size from an answer that
// reported total tokens. Only its own turn's answer counts, and only if
// that turn ran alone (no other began before it ended): overlapping turns
// each saw only part of what the conversation holds after both, and a late
// answer is about an older state.
func (o *stateOwners) sizeConversationLocked(k string, total int64, ref turnRef) {
	if ref.t == nil || !ref.clean || o.owner[k] == "" {
		return
	}
	if t := ref.t.live(); t != ref.t || o.turns[k] != t || t.rev != ref.rev {
		return
	}
	if cur, ok := o.size[k]; !ok || cur != total || !o.conv[k] {
		o.size[k] = total
		o.conv[k] = true
		o.gen++
		o.scheduleLocked()
	}
}

// sizeKnown is a stored response's or item's size in tokens, and whether
// the router knows it.
func (o *stateOwners) sizeKnown(domain, id string) (int64, bool) {
	if o == nil || id == "" {
		return 0, false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	n, ok := o.size[ownerKey(o.canonLocked(domain), id)]
	return n, ok
}

// sizeOf is a stored response's size in tokens, if the router saw it (0 if not).
func (o *stateOwners) sizeOf(domain, id string) int64 {
	if o == nil || id == "" {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.size[ownerKey(o.canonLocked(domain), id)]
}

// save writes the current ids, unless what's on disk is already as new, and
// returns the generation on disk after. Saves run one at a time (saveMu), and
// a failed one leaves the store dirty for the next try (the timer's caller
// schedules it).
func (o *stateOwners) save() uint64 {
	o.saveMu.Lock()
	defer o.saveMu.Unlock()
	o.mu.Lock()
	gen := o.gen
	if gen == o.savedGen {
		o.mu.Unlock()
		return gen
	}
	triples := make([][3]string, 0, o.total)
	for _, keyID := range slices.Sorted(maps.Keys(o.byKey)) {
		o.byKey[keyID].each(func(slot *string) {
			k := *slot
			if o.owner[k] != keyID {
				return // moved by rekey to an id already known
			}
			domain, id, _ := strings.Cut(k, "\x00")
			triples = append(triples, [3]string{domain, id, keyID})
		})
	}
	aliases := maps.Clone(o.alias)
	journaled := o.journalN.Load() // what this snapshot covers (turns journal after dropping a size)
	sizes := make([]ownerSize, 0, len(o.size))
	for _, k := range slices.Sorted(maps.Keys(o.size)) {
		domain, id, _ := strings.Cut(k, "\x00")
		sizes = append(sizes, ownerSize{domain, id, o.size[k], o.conv[k]})
	}
	o.mu.Unlock()
	if o.beforeWrite != nil {
		o.beforeWrite()
	}
	data, err := json.Marshal(map[string]any{"v": 2, "owners": triples, "aliases": aliases, "sizes": sizes, "conv_flags": true})
	durable := false
	if err == nil {
		err = atomicWriteDurable(o.path, data, 0o600)
		durable = err == nil
		if errors.Is(err, errNotDurable) {
			err = nil // in place (the directory sync is retried), but not safe yet
		}
	}
	if err != nil {
		o.failed(&o.writeErrs, fmt.Errorf("can't save %s: %w", o.path, err))
		return o.savedGen // still dirty: tried again later
	}
	o.savedGen = gen
	o.journalMu.Lock()
	if durable && o.journalN.Load() == journaled {
		// Every journaled drop is in what was just written (one journaled
		// since may not be: kept for the next save), and it is safe from a
		// power loss (until then, the journal says which sizes it replaced).
		if err := os.Remove(o.journalPath()); err != nil && !os.IsNotExist(err) {
			log.Printf("state owners: %v", err)
		} else {
			o.journalGood = 0
		}
	}
	o.journalMu.Unlock()
	return gen
}

// Close writes what's pending and waits for a save already running; later
// adds are ignored.
func (o *stateOwners) Close() {
	if o == nil {
		return
	}
	o.mu.Lock()
	was := o.shut
	o.shut = true
	if o.timer != nil {
		o.timer.Stop()
		o.timer = nil
	}
	o.mu.Unlock()
	if !was && o.jquit != nil {
		// The journal's writer stops (a turn still waiting is answered
		// "closed", and isn't sent); one stuck on the disk isn't waited for
		// long.
		close(o.jquit)
		select {
		case <-o.jdone:
		case <-time.After(5 * time.Second):
		}
	}
	o.save() // waits for a running save (saveMu), then writes if anything is newer
}

// stateRefs are the stored-state ids a Responses request refers to:
// previous_response_id, conversation (an id or {"id"}), and input items
// that only point at stored ones (item_reference, or an item with an id and
// nothing else to say).
//
// It reports false when there are more than maxStateRefs: the caller refuses
// the request rather than send references nobody checked.
func stateRefs(req map[string]json.RawMessage) ([]string, bool) {
	var ids []string
	var s string
	if json.Unmarshal(req["previous_response_id"], &s) == nil && s != "" {
		ids = append(ids, s)
	}
	if id := convID(req["conversation"]); id != "" {
		ids = append(ids, id)
	}
	if raw := req["input"]; len(raw) > 0 && raw[0] == '[' {
		rawjson.EachElem(raw, func(item []byte) bool {
			// Exact fields (rawjson.String), as the backend reads them. An item
			// with an id and no type can only point at a stored one, whatever
			// else it carries (a case variant like "ID" is just another
			// field to the backend).
			id, _ := rawjson.String(item, "id")
			_, typed := rawjson.Field(item, "type")
			typ, _ := rawjson.String(item, "type") // decoded: "item\u005freference" too
			if id != "" && (!typed || typ == "item_reference" || rawjson.FieldCount(item) == 1) {
				ids = append(ids, id)
			}
			return len(ids) <= maxStateRefs // one past the limit is enough to know
		})
	}
	return ids, len(ids) <= maxStateRefs
}

// stateFieldVariant names a member of a Responses request's stored-state
// references spelled other than exactly: a case variant of "id" in its
// conversation object, or of "id" or "type" in an input item ("ID",
// "Type", or with the Kelvin sign or long s). stateRefs reads those members
// exactly, but a backend decoding with Go's encoding/json matches them
// case-insensitively, so {"conversation":{"ID":"conv_x"}} named another
// key's conversation past the ownership check (principal audit, H1).
// Such a request is refused, as top-level case variants are,
// rather than read either way. "" when there is none.
func stateFieldVariant(req map[string]json.RawMessage) string {
	variant := func(obj []byte, names ...string) string {
		found := ""
		rawjson.EachField(obj, func(k, _ []byte) bool {
			if f := rawjson.Fold(string(k)); f != string(k) && slices.Contains(names, f) {
				found = string(k)
			}
			return found == ""
		})
		return found
	}
	if c := req["conversation"]; rawjson.IsObject(c) {
		if k := variant(c, "id"); k != "" {
			return k
		}
	}
	found := ""
	if raw := req["input"]; len(raw) > 0 && raw[0] == '[' {
		rawjson.EachElem(raw, func(item []byte) bool {
			if rawjson.IsObject(item) {
				found = variant(item, "id", "type")
			}
			return found == ""
		})
	}
	return found
}

// maxStateRefs bounds the stored-state references one request may make.
const maxStateRefs = 1024

// convID reads a conversation reference: "conv_…" or {"id": "conv_…"}.
func convID(raw json.RawMessage) string {
	if len(raw) == 0 || rawjson.IsNull(raw) {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	id, _ := rawjson.String(raw, "id") // exact: {"id":"conv_x","ID":""} names conv_x
	return id
}

// recordResponse notes the ids a Responses object (a buffered answer, or the
// "response" of a stream event) creates in domain, for keyID: the response,
// its conversation, and its output items (which a later input can reference).
// turn is the request's turn on a conversation (beginTurn; nil: none to
// track): only its answer can size that conversation. A conversation the
// backend creates for a request that named none starts a turn there (ended
// with the attempt, like one begun before sending).
func (o *stateOwners) recordResponse(obj []byte, domain, keyID string, turn *turnRef) {
	if o == nil || !rawjson.IsObject(obj) {
		return
	}
	var id string
	// Its usage, read as accounting reads it: its total is what continuing
	// it (previous_response_id) makes the backend read again, counted before
	// such a request is admitted; its output, the most any one of its output
	// items can hold (an item_reference to one is counted that much). Usage
	// that is missing or can't be trusted sizes nothing: unknown, not 0.
	total, itemSize := int64(-1), int64(-1)
	if raw, ok := rawjson.Field(obj, "usage"); ok {
		var u usageJSON
		if json.Unmarshal(raw, &u) == nil {
			r := Record{Endpoint: "/responses"}
			u.apply(&r)
			// The total: a readable total_tokens, or both counts (apply
			// derives one from the other and the total where it can). An
			// unreadable or missing count leaves it unknown, and zeros
			// count only when both counts were there.
			whole := !r.TokensUnknown && !u.inBad && !u.outBad && !(r.TotalTokens == 0 && (u.inAbsent || u.outAbsent))
			switch {
			case !u.totalBad && u.TotalTokens > 0 && validTokens(u.TotalTokens):
				total = u.TotalTokens
				if whole {
					total = max(total, r.TotalTokens)
				}
			case whole && !u.totalBad:
				total = r.TotalTokens
			}
			itemSize = total
			if whole {
				itemSize = r.CompletionTokens // its output, when that is known
			}
		}
	}
	if v, ok := rawjson.Field(obj, "id"); ok && json.Unmarshal(v, &id) == nil {
		o.add(domain, id, keyID)
		if total >= 0 {
			o.setSize(domain, id, total) // a response doesn't change
		}
	}
	if v, ok := rawjson.Field(obj, "conversation"); ok {
		// Its conversation now holds this response's total: what continuing
		// it (conversation, not previous_response_id) reads again, if this
		// turn ran alone (sizeConversationLocked). Unknown usage leaves it
		// unknown (beginTurn dropped the old size).
		conv := convID(v)
		o.mu.Lock()
		k := ownerKey(o.canonLocked(domain), conv)
		isNew := o.owner[k] == ""
		o.mu.Unlock()
		o.add(domain, conv, keyID)
		if turn != nil && turn.t == nil && isNew && conv != "" {
			*turn = o.beginTurn(domain, conv)
		}
		if total >= 0 && turn != nil && conv != "" {
			o.mu.Lock()
			o.sizeConversationLocked(k, total, *turn)
			o.mu.Unlock()
		}
	}
	if out, ok := rawjson.Field(obj, "output"); ok {
		n := 0
		rawjson.EachElem(out, func(item []byte) bool {
			if id, ok := rawjson.String(item, "id"); ok {
				o.add(domain, id, keyID)
				o.setSize(domain, id, itemSize) // -1 (unknown) sets nothing
			}
			n++
			return n < maxOutputItems
		})
	}
}

// hostedRefFields are the request fields that can name a provider account's
// hosted files or vector stores (Chat file parts, Responses input_file items,
// file_search tools, Assistants-style attachments, a saved prompt's
// variables, an image edit's images and mask), or audio it generated (a
// Chat assistant message's {"audio": {"id"}}).
var hostedRefFields = []string{"messages", "input", "tools", "tool_resources", "attachments", "prompt", "images", "mask"}

// clientSchemaKeys hold what a client-run tool looks like (a function's
// JSON schema, a custom tool's grammar): data about arguments, never a
// reference to the provider account, whatever its examples contain.
var clientSchemaKeys = map[string]bool{"function": true, "parameters": true, "custom": true, "format": true, "input_schema": true, "schema": true}

// foldedString is the first non-empty string value in the JSON object obj of
// a member a case-insensitive decoder reads as name (Fold), or "".
func foldedString(obj []byte, name string) string {
	found := ""
	rawjson.EachField(obj, func(k, v []byte) bool {
		var s string
		if rawjson.Fold(string(k)) == name && json.Unmarshal(v, &s) == nil && s != "" {
			found = s
		}
		return found == ""
	})
	return found
}

// mayNameHosted reports raw JSON that could hold a hosted reference: one
// of the names hostedRef looks for in any ASCII case, a Kelvin sign or long
// s (which fold to k and s), or an escape (a key spelled with one). Anything
// else is skipped unscanned.
func mayNameHosted(raw []byte) bool {
	if bytes.Contains(raw, []byte(`\u`)) || bytes.Contains(raw, []byte("\u212a")) || bytes.Contains(raw, []byte("\u017f")) { // an escape; K; \u017f
		return true
	}
	for _, w := range []string{"file", "vector_store", "container", "audio"} {
		if containsFoldASCII(raw, w) {
			return true
		}
	}
	return false
}

// containsFoldASCII reports whether b contains the lowercase ASCII word w in
// any ASCII case.
func containsFoldASCII(b []byte, w string) bool {
	for i := 0; i+len(w) <= len(b); i++ {
		j := 0
		for j < len(w) {
			c := b[i+j]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != w[j] {
				break
			}
			j++
		}
		if j == len(w) {
			return true
		}
	}
	return false
}

// maxHostedDepth bounds how deep the hosted-reference scan follows a field.
const maxHostedDepth = 32

// errTooDeep is a request nested deeper than the hosted-reference scan
// follows: refused rather than passed unchecked.
var errTooDeep = errors.New("nested deeper than 32 levels")

// hostedRef names the first hosted file or vector store the request refers
// to ("" if none): a non-empty file_id, file_ids, vector_store_ids or
// container_id at any depth of those fields (and a container id in tools),
// or an audio object with an id (audio the provider kept from an earlier
// answer), or a custom voice (an object, not a built-in voice's name),
// keys compared decoded (an escaped "file_id" too) and under any spelling a
// case-insensitive decoder reads as the name ("File_ID", "vector_ſtore_ids":
// Go's encoding/json does, before only the exact name counted,
// principal audit H1), except inside a tool's own schema
// (clientSchemaKeys). It reads the raw JSON in place: nothing is decoded into
// a tree, so a request can't make the check cost many times its size. Fields
// with no "file", "vector_store", "container" or "audio" in them (in any
// case), no Kelvin sign or long s, and no escapes, aren't scanned.
func hostedRef(body map[string]json.RawMessage) (string, error) {
	// A Responses prompt object names a prompt saved in the provider
	// account ({"id": "pmpt_…"}): an account resource like a file, whatever
	// its variables hold (they're scanned below). A legacy completions
	// prompt is a string or a list, never an object.
	if p := body["prompt"]; rawjson.IsObject(p) {
		if id := foldedString(p, "id"); id != "" {
			return "prompt " + truncate(id, 64), nil
		}
	}
	// A voice given as an object ({"id": "voice_…"}: speech, and a Chat
	// request's audio output) is a custom voice kept in the provider
	// account. Built-in voices are strings. Any object counts, however its
	// id is spelled (escaped, given twice): there is no other object form.
	voices := [][]byte{body["voice"]}
	if a := body["audio"]; rawjson.IsObject(a) {
		rawjson.EachField(a, func(k, v []byte) bool {
			if rawjson.Fold(string(k)) == "voice" {
				voices = append(voices, v)
			}
			return true
		})
	}
	for _, v := range voices {
		if rawjson.IsObject(v) {
			return "voice " + truncate(foldedString(v, "id"), 64), nil
		}
	}
	for _, k := range hostedRefFields {
		raw := body[k]
		if len(raw) == 0 || !mayNameHosted(raw) {
			continue
		}
		if ref, err := findHostedRef(raw, k == "tools", 0); ref != "" || err != nil {
			return ref, err
		}
	}
	return "", nil
}

// findHostedRef scans one raw JSON value. In tools, client schemas are
// skipped.
func findHostedRef(v []byte, tools bool, depth int) (string, error) {
	i := rawjson.SkipSpace(v, 0)
	if i >= len(v) || (v[i] != '{' && v[i] != '[') {
		return "", nil
	}
	if depth > maxHostedDepth {
		return "", errTooDeep
	}
	var ref string
	var err error
	if v[i] == '[' {
		rawjson.EachElem(v, func(x []byte) bool {
			ref, err = findHostedRef(x, tools, depth+1)
			return ref == "" && err == nil
		})
		return ref, err
	}
	rawjson.EachField(v, func(k, x []byte) bool {
		name := rawjson.Fold(string(k)) // as a case-insensitive decoder reads it
		switch name {
		case "file_id":
			var s string
			if json.Unmarshal(x, &s) == nil && s != "" {
				ref = "file_id " + truncate(s, 64)
				return false
			}
		case "file_ids", "vector_store_ids":
			if n, _, ok := rawjson.ArrayLen(x, 1); ok && n > 0 {
				ref = name
				return false
			}
		case "container", "container_id":
			// A Code Interpreter container named by id (a tool's
			// "container": "cntr_…", or a call item passed back with its
			// container_id) holds files of the provider account too. An
			// object ({"type":"auto"}) is a new one, scanned as usual.
			var s string
			if json.Unmarshal(x, &s) == nil && s != "" && (name == "container_id" || tools) {
				ref = "container " + truncate(s, 64)
				return false
			}
		case "audio":
			// Chat audio output the provider keeps for a later turn
			// ({"id": "audio_…"}), reached with the shared credential like a
			// file. Audio sent as data (input_audio) has no id.
			// Its id under any spelling a case-insensitive decoder reads as
			// "id": {"id":"…","Id":""} and {"ID":"…"} both name one.
			if isJSONObject(x) {
				if id := foldedString(x, "id"); id != "" {
					ref = "audio " + truncate(id, 64)
					return false
				}
			}
		}
		if tools && clientSchemaKeys[name] {
			return true
		}
		ref, err = findHostedRef(x, tools, depth+1)
		return ref == "" && err == nil
	})
	return ref, err
}
