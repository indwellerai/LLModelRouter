package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llmodelrouter/internal/rawjson"
)

// Model discovery for prefix routes: "local/*" pointing at Ollama or
// llama-swap serves many models, but clients build their model picker from
// /v1/models. We ask each prefix route's backends for their models every
// minute (and right after a config change) and list them as "local/<id>".

const discoverEvery = time.Minute

// discoverParallel is how many backends discovery asks at once.
const discoverParallel = 8

type discovery struct {
	mu       sync.RWMutex
	models   map[string][]string                     // route name -> upstream model ids (all backends)
	members  map[string]map[*Backend]map[string]bool // route name -> backend -> ids it listed last time it answered
	answered map[*Backend]time.Time                  // when each backend last answered a discovery
	trimmed  map[string]int                          // route name -> IDs left out of its published list by capListed
	// cut: backends whose last list had more than maxDiscovered usable IDs.
	// What was kept proves those are served; a name past the cut proves
	// nothing, so such a list never refuses one.
	cut    map[*Backend]bool
	last   time.Time
	dirty  atomic.Bool
	busy   atomic.Bool
	missAt atomic.Int64 // last refresh asked for by an unknown model name (unix nanos)
}

// knows reports whether a prefix route's discovered list is complete and
// contains id. Complete means every enabled, unpinned backend of the route as
// it is now (r, from the current routing snapshot) answered recently: lists
// gathered for an older config (other backends under the same route name)
// never decide anything, so a reload can't leave a stale list refusing models
// the new backends serve. With no complete, nonempty list, nothing is assumed.
func (d *discovery) knows(r *Route, id string) (listed, known bool) {
	ids, complete := d.current(r)
	if len(ids) == 0 || !complete {
		return slicesContains(ids, id), false
	}
	return slicesContains(ids, id), true
}

// get lists the IDs the route's current backends listed (see current).
func (d *discovery) get(r *Route) []string {
	ids, _ := d.current(r)
	return ids
}

// current is the route's discovered IDs, from the lists of its current
// enabled, unpinned backends only, and whether every one of them answered
// within discoverStale. The published union is used as is when the members
// it was built from are exactly those backends; otherwise (a reload before
// the next discovery) it is rebuilt from theirs.
func (d *discovery) current(r *Route) (ids []string, complete bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	mem := d.members[r.Name]
	complete = true
	listing, have := 0, 0
	for _, b := range r.Backends {
		if b.Model != "" || b.disabled {
			continue
		}
		listing++
		if _, ok := mem[b.Backend]; !ok {
			complete = false
			continue
		}
		have++
		if at, ok := d.answered[b.Backend]; !ok || time.Since(at) >= discoverStale {
			complete = false // an old answer stays for display, but doesn't decide
		}
		if d.cut[b.Backend] {
			complete = false // its list was cut at maxDiscovered
		}
	}
	if listing == 0 {
		return nil, false
	}
	if have == len(mem) {
		return d.models[r.Name], complete && d.trimmed[r.Name] == 0
	}
	var out []string
	for _, b := range r.Backends {
		if b.Model != "" || b.disabled {
			continue
		}
		for id := range mem[b.Backend] {
			if len(r.prefix)+len(id) <= maxModelName {
				out = append(out, id)
			}
		}
	}
	sort.Strings(out)
	out, trimmed := capListed(uniqSorted(out))
	return out, complete && trimmed == 0
}

// discoverStale is how long a backend's last answer counts toward a complete
// list (it keeps its old list for display after that).
const discoverStale = 10 * discoverEvery

// refreshSoon asks for a new discovery after a request named a model that
// isn't listed (it may have been pulled a moment ago), at most every 10 s.
func (d *discovery) refreshSoon() {
	now := time.Now().UnixNano()
	if last := d.missAt.Load(); now-last >= int64(10*time.Second) && d.missAt.CompareAndSwap(last, now) {
		d.dirty.Store(true)
	}
}

// serves reports whether discovery says b serves model id for the route.
// known is false when b never answered a discovery (then nothing is assumed).
func (d *discovery) serves(route string, b *Backend, id string) (serves, known bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	ids, ok := d.members[route][b]
	if !ok {
		return false, false
	}
	if at, ok := d.answered[b]; !ok || time.Since(at) >= discoverStale {
		// An old list (the backend no longer answers discovery) is kept
		// for display, but doesn't decide routing: it may have changed.
		return false, false
	}
	if !ids[id] && d.cut[b] {
		return false, false // past the cut: may well be served
	}
	return ids[id], true
}

// due reports whether a refresh should start now.
func (d *discovery) due(now time.Time) bool {
	d.mu.RLock()
	stale := now.Sub(d.last) >= discoverEvery
	d.mu.RUnlock()
	return stale || d.dirty.Load()
}

// discover refreshes the model lists of all prefix routes.
// errTooManyModels is a model list longer than any real one.
var errTooManyModels = fmt.Errorf("more than %d models listed", 2*maxDiscovered)

// modelList is a /models answer that is a model list: the ids it lists, in
// order, and llama.cpp's aliases. empty is a well-formed list of nothing
// ("data": []).
type modelList struct {
	ids, aliases []string
	empty        bool
}

// parseModelList reads a /models answer's ids (data[].id) and llama.cpp's
// aliases (data[].aliases), every field by its exact key (rawjson.String):
// the list is counted in place first, and the same "data" is the one read, so
// a case variant ("Data") can neither dodge the bound nor change the list.
// It is the one rule every reader of a model list goes by (discovery,
// checkListed, the dashboard's probe), an answer is a list only
// when "data" is a list whose every entry has a string id. Anything else
// ({}, "data": null, an error object with a 200, an entry without an id) is an
// error, and says nothing about what the backend serves; before, it read as
// "no models", and discovery let it unlist a working model. One longer than
// 2*maxDiscovered is refused (errTooManyModels). The errors are fixed
// phrases, never the backend's text.
func parseModelList(body []byte) (list modelList, err error) {
	// Validated first: the in-place readers below assume valid JSON (and
	// trailing garbage after an object isn't a model list).
	if !json.Valid(body) || !rawjson.IsObject(body) {
		return modelList{}, errors.New("not a JSON object")
	}
	d, ok := rawjson.Field(body, "data")
	if !ok || rawjson.IsNull(d) {
		return modelList{}, errors.New("no model list")
	}
	n, _, isList := rawjson.ArrayLen(d, 2*maxDiscovered)
	switch {
	case !isList:
		return modelList{}, errors.New("data isn't a list")
	case n > 2*maxDiscovered:
		return modelList{}, errTooManyModels
	case n == 0:
		return modelList{empty: true}, nil
	}
	ids, aliases := make([]string, 0, n), []string(nil)
	bad := false
	rawjson.EachElem(d, func(m []byte) bool {
		id, ok := rawjson.String(m, "id")
		if !ok || id == "" {
			bad = true
			return false
		}
		ids = append(ids, id)
		if al := rawjson.Obj(m, "aliases"); al != nil {
			if k, _, ok := rawjson.ArrayLen(al, 64); ok && k <= 64 {
				rawjson.EachElem(al, func(a []byte) bool {
					var s string
					if json.Unmarshal(a, &s) == nil && s != "" {
						aliases = append(aliases, s)
					}
					return true
				})
			}
		}
		return true
	})
	if bad {
		return modelList{}, errors.New("an entry without an id")
	}
	return modelList{ids: ids, aliases: aliases}, nil
}

// maxDiscovered bounds the model IDs kept per backend, and listed per route
// (over all its backends).
const maxDiscovered = 10000

// capListed keeps the first maxDiscovered of a route's sorted IDs and says
// how many it left out.
func capListed(ids []string) ([]string, int) {
	if len(ids) <= maxDiscovered {
		return ids, 0
	}
	return ids[:maxDiscovered:maxDiscovered], len(ids) - maxDiscovered
}

// usableModelID reports a model ID a backend listed that may be shown to
// clients and routed to: at most 256 bytes, no control characters, and not
// containing the backend's own key (a server echoing its credential must not
// hand it to every API key through /v1/models). Such an ID is left out, not
// rewritten: a rewritten name wouldn't route anywhere.
func usableModelID(id, secret string) bool {
	if len(id) > 256 || (len(secret) >= 4 && strings.Contains(id, secret)) {
		return false
	}
	for _, c := range id {
		if c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

func (sc *Scraper) discover() {
	d := &sc.s.disc
	if !d.busy.CompareAndSwap(false, true) {
		return
	}
	defer d.busy.Store(false)
	d.dirty.Store(false)

	rt := sc.s.router.Load()
	answered := map[string]map[*Backend]map[string]bool{}
	cut := map[*Backend]bool{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	// One backend can be in several prefix routes: it's asked once a round,
	// and its answer counts for each of them. A few are asked at a time.
	routesOf := map[*Backend][]string{}
	var order []*Backend
	for _, r := range rt.wild {
		for _, b := range r.Backends {
			if b.Model != "" || b.disabled { // pinned upstream model: nothing to discover
				continue
			}
			if routesOf[b.Backend] == nil {
				order = append(order, b.Backend)
			}
			routesOf[b.Backend] = append(routesOf[b.Backend], r.Name)
		}
	}
	fetch := func(routes []string, b *Backend) {
		code, body, err := sc.get(b.URL+"/models", b.cred(), 4*time.Second)
		if err != nil || code != http.StatusOK {
			return
		}
		list, err := parseModelList(body)
		if err != nil {
			// No list (or too long a one): counted as no answer, so the
			// backend keeps what it listed before, and when it said so
			// (answered), which stops deciding after discoverStale.
			reason := err.Error()
			if errors.Is(err, errTooManyModels) {
				reason = fmt.Sprintf("more than %d models listed", 2*maxDiscovered)
			}
			if sc.noteListInvalid(b, reason) {
				log.Printf("discovery: %s answered 200 without a usable model list (%s); its previous list is kept", safeURL(b.URL), reason)
			}
			return
		}
		if sc.noteListInvalid(b, "") {
			log.Printf("discovery: %s lists models again", safeURL(b.URL))
		}
		ids := map[string]bool{}
		dropped, over := 0, false
		// llama.cpp's aliases are names it answers to as well (the same ones
		// the check_model lookup accepts), under the same rules as ids.
		for _, id := range append(list.ids, list.aliases...) {
			switch {
			case id == "":
			case !usableModelID(id, maskable(b.APIKey)):
				dropped++
			case len(ids) >= maxDiscovered:
				if !ids[id] {
					dropped, over = dropped+1, true
				}
			default:
				ids[id] = true
			}
		}
		if sc.noteDropped(b.tag(), dropped) && dropped > 0 {
			log.Printf("discovery: %s listed %d model IDs the router doesn't use (too long, control characters, the backend's own key, or over %d)", safeURL(b.URL), dropped, maxDiscovered)
		}
		mu.Lock()
		defer mu.Unlock()
		cut[b] = over
		for _, route := range routes {
			if answered[route] == nil {
				answered[route] = map[*Backend]map[string]bool{}
			}
			answered[route][b] = ids
		}
	}
	next := make(chan *Backend, len(order))
	for _, b := range order {
		next <- b
	}
	close(next)
	for range min(len(order), discoverParallel) {
		wg.Add(1)
		if !sc.s.bgWork.goBG(func() {
			defer wg.Done()
			for b := range next {
				fetch(routesOf[b], b)
			}
		}) {
			wg.Done() // shutting down
		}
	}
	wg.Wait()

	d.mu.Lock()
	if sc.s.router.Load() != rt {
		// The config was reloaded meanwhile: these lists may come from
		// backends that are gone. Discover again for the new routes.
		d.dirty.Store(true)
		d.mu.Unlock()
		return
	}
	prevMembers := d.members
	d.models, d.members = map[string][]string{}, map[string]map[*Backend]map[string]bool{}
	if d.answered == nil {
		d.answered = map[*Backend]time.Time{}
	}
	if d.cut == nil {
		d.cut = map[*Backend]bool{}
	}
	now := time.Now()
	for _, byB := range answered {
		for b := range byB {
			d.answered[b] = now
			if cut[b] {
				d.cut[b] = true
			} else {
				delete(d.cut, b)
			}
		}
	}
	for _, r := range rt.wild {
		// Backends that didn't answer this round keep what they listed before;
		// backends no longer in the route are forgotten.
		mem := map[*Backend]map[string]bool{}
		listing := 0 // enabled, unpinned backends (the ones whose lists count)
		for _, b := range r.Backends {
			if b.Model != "" || b.disabled {
				continue // a disabled backend's old list no longer says what the route serves
			}
			listing++
			if ids, ok := answered[r.Name][b.Backend]; ok {
				mem[b.Backend] = ids
			} else if ids, ok := prevMembers[r.Name][b.Backend]; ok {
				mem[b.Backend] = ids
			}
		}
		d.members[r.Name] = mem
		if listing == 0 || len(mem) == 0 {
			continue // nothing (left) to list: unknown, not empty
		}
		// Whether the list is complete (may refuse a name) is worked out when
		// it's used, by current: freshness changes between discoveries.
		ids := []string{}
		for _, set := range mem {
			for id := range set {
				// Listed under the route's prefix: the public name has to be
				// one a client may request (maxModelName).
				if len(r.prefix)+len(id) <= maxModelName {
					ids = append(ids, id)
				}
			}
		}
		sort.Strings(ids)
		var trimmed int
		d.models[r.Name], trimmed = capListed(uniqSorted(ids))
		if d.trimmed[r.Name] != trimmed {
			if trimmed > 0 {
				log.Printf("discovery: %s's backends list %d models together; the first %d (sorted) are listed, and unlisted names are still tried", r.Name, maxDiscovered+trimmed, maxDiscovered)
			}
			if d.trimmed == nil {
				d.trimmed = map[string]int{}
			}
			d.trimmed[r.Name] = trimmed
		}
	}
	wild := map[string]bool{}
	for _, r := range rt.wild {
		wild[r.Name] = true
	}
	for name := range d.trimmed {
		if !wild[name] {
			delete(d.trimmed, name) // a route that's gone
		}
	}
	live := map[*Backend]bool{}
	for _, b := range rt.all {
		live[b] = true
	}
	for b := range d.answered {
		if !live[b] {
			delete(d.answered, b) // gone from the config
			delete(d.cut, b)
		}
	}
	d.last = time.Now()
	d.mu.Unlock()
}

func uniqSorted(s []string) []string {
	out := s[:0]
	for i, v := range s {
		if i == 0 || v != s[i-1] {
			out = append(out, v)
		}
	}
	return out
}
