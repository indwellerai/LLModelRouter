package main

import (
	"encoding/binary"
	"encoding/json"
	"hash/fnv"
	"net/http"

	"llmodelrouter/internal/rawjson"
)

// Affinity keeps related requests on the same deployment, so the engine's
// prefix cache (vLLM, llama.cpp) holds their shared prompt and answers start
// sooner. It never overrides health, capacity or priority tiers: it only
// picks among the deployments order() would already consider first, and
// spills to the least-loaded one when the preferred one is busier than
// affinity_slack allows.
const (
	affinityOff     = 0
	affinitySession = 1 // X-Session-ID, else prompt_cache_key, else user
	affinityPrefix  = 2 // the request's first message (system prompt or opening turn)
)

// defaultAffinitySlack is how many more requests in flight the preferred
// deployment may have than the least-loaded one and still be chosen.
const defaultAffinitySlack = 2

// prefixAffinityBytes bounds how much of the first message is hashed.
const prefixAffinityBytes = 4096

func affinityMode(s string) int {
	switch s {
	case "session":
		return affinitySession
	case "prefix":
		return affinityPrefix
	}
	return affinityOff
}

// affinityKey is the request's affinity hash under its route's mode, or 0
// when the mode is off or the request carries nothing to key on.
func affinityKey(mode int, r *http.Request, req map[string]json.RawMessage) uint64 {
	switch mode {
	case affinitySession:
		if r != nil {
			if v := r.Header.Get("X-Session-ID"); v != "" && len(v) <= 512 {
				return affinityHash([]byte("s:" + v))
			}
		}
		for _, f := range []string{"prompt_cache_key", "user"} {
			var v string
			if raw, ok := req[f]; ok && json.Unmarshal(raw, &v) == nil && v != "" && len(v) <= 512 {
				return affinityHash([]byte("s:" + v))
			}
		}
	case affinityPrefix:
		for _, f := range []string{"messages", "input", "prompt"} {
			raw, ok := req[f]
			if !ok || rawjson.IsNull(raw) {
				continue
			}
			first := []byte(raw)
			if rawjson.IsKind(raw, '[') {
				first = nil
				rawjson.EachElem(raw, func(elem []byte) bool {
					first = elem
					return false
				})
			}
			if len(first) == 0 {
				continue
			}
			if len(first) > prefixAffinityBytes {
				first = first[:prefixAffinityBytes]
			}
			return affinityHash(append([]byte("p:"), first...))
		}
	}
	return 0
}

func affinityHash(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	if v := h.Sum64(); v != 0 {
		return v
	}
	return 1
}

// affinityScore is the rendezvous (highest random weight) score of a
// deployment for a key: the deployment with the highest score is preferred.
// Adding or removing a deployment moves only the keys that preferred it.
func affinityScore(key uint64, b *binding) uint64 {
	h := fnv.New64a()
	var k [8]byte
	binary.LittleEndian.PutUint64(k[:], key)
	h.Write(k[:])
	h.Write([]byte(b.URL))
	h.Write([]byte{0})
	h.Write([]byte(b.effModel))
	h.Write([]byte{0})
	h.Write([]byte(b.Org + "\x00" + b.Project))
	// splitmix64 finalizer: FNV's low bits mix poorly for short inputs.
	x := h.Sum64()
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}
