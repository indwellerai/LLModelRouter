package main

import (
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"
)

// modelInfo is one entry of a model list (OpenAI's model object).
type modelInfo struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
}

// maxListedModels bounds a /v1/models answer (several prefix routes can
// each list maxDiscovered names).
const maxListedModels = 50000

// modelInfoSize is what one listed model costs beyond its name (counted
// twice: in the entry and in its encoding): the entry's other fields and
// their encoding.
const modelInfoSize = 160

func (s *Server) listModels(w http.ResponseWriter, key *Key, rt *Router) {
	created := s.started.Unix()
	// The list is held while it's built and answered (the names, the
	// duplicate check, the entries and their encoding), so it's reserved
	// against max_buffered_mb as it grows, like any body: many big lists at
	// once can't take the router's memory, not even while being built.
	cfg := rt.cfg
	h := &hold{adm: &s.adm, limit: int64(cfg.MaxBufferedMB) << 20}
	defer h.release()
	overloaded := func() {
		s.adm.rejected.Add(1)
		w.Header().Set("Retry-After", "2")
		apiError(w, http.StatusServiceUnavailable, "api_error", "router_overloaded", fmt.Sprintf(
			"The router is holding %d MB of request and response bodies (max_buffered_mb). Retry shortly.", cfg.MaxBufferedMB))
	}
	var names []string
	for _, r := range rt.routes {
		if !r.wildcard && key.allows(r.Name) {
			if !h.grow(2*int64(len(r.Name)) + modelInfoSize) {
				overloaded()
				return
			}
			names = append(names, r.Name)
		}
	}
	// Models discovered behind prefix routes, unless an exact route or a
	// longer prefix takes the name (each name is listed once, under the
	// route a request for it would reach).
	seen := map[string]bool{}
	for _, r := range rt.wild {
		for _, id := range s.disc.get(r) {
			name := r.prefix + id
			if seen[name] || !key.allows(name) {
				continue
			}
			if got, _ := rt.resolve(name); got != r {
				continue
			}
			// Reserved before it's kept: the name, its duplicate-check entry,
			// and its list entry and encoding.
			if !h.grow(3*int64(len(name)) + modelInfoSize + 48) {
				overloaded()
				return
			}
			seen[name] = true
			names = append(names, name)
		}
	}
	if len(names) > maxListedModels {
		// More than any client shows: the first ones (configured models,
		// then discovered ones by route), and the header says how many there
		// are. Every name still routes; it just isn't listed.
		log.Printf("models: %d names for key %s; listing the first %d", len(names), key.Name, maxListedModels)
		w.Header().Set("X-LLModelRouter-Truncated", strconv.Itoa(len(names)))
		names = names[:maxListedModels]
	}
	data := make([]modelInfo, len(names))
	for i, n := range names {
		data[i] = modelInfo{ID: n, Object: "model", Created: created, OwnedBy: "llmodelrouter"}
	}
	writeJSON(w, http.StatusOK, struct {
		Object string      `json:"object"`
		Data   []modelInfo `json:"data"`
	}{"list", data})
}

func (s *Server) getModel(w http.ResponseWriter, key *Key, rt *Router, id string) {
	if len(id) > maxModelName {
		// No request could name it (parse refuses it): it doesn't exist.
		apiError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", "The model does not exist.")
		return
	}
	route, rest := rt.resolve(id)
	if route != nil && route.wildcard && !pinsModel(route) {
		// A prefix route matches any name; once discovery has the backends'
		// list, only names on it exist (as for requests: a route with a
		// pinned backend takes any name).
		if listed, known := s.disc.knows(route, rest); known && !listed {
			route = nil
		}
	}
	if route == nil || !key.allows(id) {
		apiError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf("The model `%s` does not exist.", id))
		return
	}
	writeJSON(w, http.StatusOK, modelObject(id, s.started))
}

func modelObject(id string, created time.Time) modelInfo {
	return modelInfo{ID: id, Object: "model", Created: created.Unix(), OwnedBy: "llmodelrouter"}
}
