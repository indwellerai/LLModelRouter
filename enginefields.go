package main

import (
	"encoding/json"
	"sort"
	"strings"

	"llmodelrouter/internal/rawjson"
)

// Engine extension fields. Most of a request is passed on as the client sent
// it, and engines (vLLM, llama.cpp, SGLang) accept fields of their own in
// their OpenAI-compatible APIs. Most are sampling knobs, harmless to pass on.
// The ones below aren't: they would let a client take over what the router
// decides (which request runs first, on which slot), or have the engine load
// or run something the operator didn't configure (a template, a plugin, an
// adapter, media limits, a cache transfer to some host). They're removed
// before a request is sent (said in X-LLModelRouter-Applied), unless the
// backend lists them in engine_fields (an operator who trusts both the
// callers and that engine).
//
// Fields that change how much work a request is (n, best_of, the output cap
// in any spelling, n_cmpl, min_tokens) aren't here: they're counted, never
// removed (prepareFrom, normalizeNative).
var engineOnlyFields = map[string]string{
	// Scheduling: the router orders, places and limits work (max_concurrent,
	// the queue, key shares); an engine-side priority or slot would let one
	// caller jump or pin it.
	"priority":           "scheduling",
	"id_slot":            "scheduling",
	"slot_id":            "scheduling",
	"request_id":         "scheduling",
	"rid":                "scheduling",
	"data_parallel_rank": "scheduling",
	// Templates and code run inside the engine.
	"chat_template":          "template",
	"logits_processors":      "code",
	"custom_logit_processor": "code",
	"custom_params":          "code",
	"vllm_xargs":             "code",
	// Adapters: other weights answer, and an adapter may be loaded.
	"lora":         "adapter",
	"lora_path":    "adapter",
	"lora_request": "adapter",
	// Media processing limits (image and video sizes) drive GPU memory.
	"mm_processor_kwargs": "media",
	// Disaggregated serving: where the engine sends or fetches its cache.
	"kv_transfer_params": "transfer",
	"bootstrap_host":     "transfer",
	"bootstrap_port":     "transfer",
	"bootstrap_room":     "transfer",
	// Model internals: activations, very large answers.
	"return_hidden_states": "internals",
}

// engineFieldNames lists engineOnlyFields' names, sorted (for messages).
func engineFieldNames() []string {
	names := make([]string, 0, len(engineOnlyFields))
	for k := range engineOnlyFields {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// stripEngineFields removes from body (edited in place: the caller's copy)
// the engine-only fields allowed doesn't name, and a chat_template given
// inside chat_template_kwargs (the same template by another way in; the
// other kwargs, enable_thinking and the like, pass). Returns what it did,
// for applied.
func stripEngineFields(body map[string]json.RawMessage, allowed map[string]bool) string {
	var gone []string
	for k := range body {
		if _, ok := engineOnlyFields[k]; ok && !allowed[k] {
			delete(body, k)
			gone = append(gone, k)
		}
	}
	// Cut out in place, not decoded into a map: the object can be as wide
	// as the body, and a map of it costs many times its bytes, outside what
	// the request reserved.
	if raw, ok := body["chat_template_kwargs"]; ok && !allowed["chat_template"] {
		if out, removed := rawjson.Without(raw, "chat_template"); removed {
			body["chat_template_kwargs"] = out
			gone = append(gone, "chat_template_kwargs.chat_template")
		}
	}
	if len(gone) == 0 {
		return ""
	}
	sort.Strings(gone)
	return "removed " + strings.Join(gone, ", ") + " (engine_fields)"
}

// engineFieldsSet is a backend's engine_fields as a set (nil: none).
func engineFieldsSet(names []string) map[string]bool {
	if len(names) == 0 {
		return nil
	}
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}
