package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// newMockHandler is a fake OpenAI-compatible backend for trying the router
// without a GPU (`llmodelrouter mock`) and for tests. It echoes the last user
// message back and reports word counts as token usage.
//
// Special model names: "fail500" and "fail400" return errors; "sleep" waits
// 300ms before answering.
func newMockHandler(models []string, delay time.Duration) http.Handler {
	return newMockBackend(models, delay, "none").handler()
}

// mockBackend optionally serves engine metrics in vLLM or llama.cpp format
// that follow the load it is actually handling.
type mockBackend struct {
	models []string
	delay  time.Duration
	engine string // none, vllm, llamacpp

	mu           sync.Mutex
	inflight     int
	extraWaiting int
	promptTotal  float64
	genTotal     float64
	finished     map[string]float64
	ttft         []float64 // per-bucket counts (non-cumulative)
	ttftSum      float64
	ttftCount    float64
	prefixQ      float64
	prefixH      float64
	preempt      float64 // vLLM preemptions: one per request started while 4+ run
}

var mockTTFTBuckets = []float64{0.001, 0.005, 0.01, 0.02, 0.04, 0.06, 0.08, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10, 20, 40, 80}

func newMockBackend(models []string, delay time.Duration, engine string) *mockBackend {
	return &mockBackend{models: models, delay: delay, engine: engine, finished: map[string]float64{}, ttft: make([]float64, len(mockTTFTBuckets))}
}

func (mb *mockBackend) begin() func(prompt, gen int, finish string, ttft time.Duration) {
	mb.mu.Lock()
	mb.inflight++
	if mb.inflight > 4 {
		mb.preempt++
	}
	mb.mu.Unlock()
	return func(prompt, gen int, finish string, ttft time.Duration) {
		mb.mu.Lock()
		defer mb.mu.Unlock()
		mb.inflight--
		mb.promptTotal += float64(prompt)
		mb.genTotal += float64(gen)
		mb.finished[finish]++
		mb.prefixQ += float64(prompt)
		mb.prefixH += float64(prompt) * 0.4
		v := ttft.Seconds()
		mb.ttftSum += v
		mb.ttftCount++
		for i, le := range mockTTFTBuckets {
			if v <= le {
				mb.ttft[i]++
				break
			}
		}
	}
}

func (mb *mockBackend) metrics(w http.ResponseWriter, r *http.Request) {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	model := "mock"
	if len(mb.models) > 0 {
		model = mb.models[0]
	}
	kv := min(0.97, 0.04+float64(mb.inflight)*0.11)
	if mb.engine == "llamacpp" {
		fmt.Fprintf(w, "# HELP llamacpp:prompt_tokens_total Number of prompt tokens processed.\n# TYPE llamacpp:prompt_tokens_total counter\nllamacpp:prompt_tokens_total %g\n", mb.promptTotal)
		fmt.Fprintf(w, "llamacpp:prompt_tokens_cached_total %g\n", mb.prefixH)
		fmt.Fprintf(w, "llamacpp:tokens_predicted_total %g\nllamacpp:prompt_tokens_seconds %g\nllamacpp:predicted_tokens_seconds %g\n", mb.genTotal, 850.5, 42.25)
		fmt.Fprintf(w, "llamacpp:requests_processing %d\nllamacpp:requests_deferred %d\nllamacpp:n_busy_slots_per_decode %d\nllamacpp:kv_cache_usage_ratio %g\n", mb.inflight, mb.extraWaiting, mb.inflight, kv)
		return
	}
	if mb.engine == "sglang" {
		// SGLang's names (--enable-metrics): its radix-cache hit rate is a
		// gauge, and its histograms carry only model_name.
		l := fmt.Sprintf(`{model_name=%q}`, model)
		hit := 0.0
		if mb.prefixQ > 0 {
			hit = mb.prefixH / mb.prefixQ
		}
		fmt.Fprintf(w, "# HELP sglang:num_running_reqs The number of running requests\n# TYPE sglang:num_running_reqs gauge\n")
		fmt.Fprintf(w, "sglang:num_running_reqs%s %d\nsglang:num_queue_reqs%s %d\nsglang:token_usage%s %g\n", l, mb.inflight, l, mb.extraWaiting, l, kv)
		fmt.Fprintf(w, "# TYPE sglang:prompt_tokens_total counter\nsglang:prompt_tokens_total%s %g\n# TYPE sglang:generation_tokens_total counter\nsglang:generation_tokens_total%s %g\n", l, mb.promptTotal, l, mb.genTotal)
		fmt.Fprintf(w, "sglang:cache_hit_rate%s %g\nsglang:gen_throughput%s %g\n", l, hit, l, 42.25)
		cum := 0.0
		for i, le := range mockTTFTBuckets {
			cum += mb.ttft[i]
			fmt.Fprintf(w, "sglang:time_to_first_token_seconds_bucket{le=\"%g\",model_name=%q} %g\n", le, model, cum)
		}
		fmt.Fprintf(w, "sglang:time_to_first_token_seconds_bucket{le=\"+Inf\",model_name=%q} %g\n", model, mb.ttftCount)
		fmt.Fprintf(w, "sglang:time_to_first_token_seconds_sum%s %g\nsglang:time_to_first_token_seconds_count%s %g\n", l, mb.ttftSum, l, mb.ttftCount)
		return
	}
	l := fmt.Sprintf(`{engine="0",model_name=%q}`, model)
	fmt.Fprintf(w, "# HELP vllm:num_requests_running Number of requests in model execution batches.\n# TYPE vllm:num_requests_running gauge\n")
	fmt.Fprintf(w, "vllm:num_requests_running%s %d\nvllm:num_requests_waiting%s %d\nvllm:kv_cache_usage_perc%s %g\n", l, mb.inflight, l, mb.extraWaiting, l, kv)
	fmt.Fprintf(w, "vllm:prompt_tokens_total%s %g\nvllm:generation_tokens_total%s %g\n", l, mb.promptTotal, l, mb.genTotal)
	fmt.Fprintf(w, "vllm:prefix_cache_queries_total%s %g\nvllm:prefix_cache_hits_total%s %g\n", l, mb.prefixQ, l, mb.prefixH)
	fmt.Fprintf(w, "vllm:num_preemptions_total%s %g\n", l, mb.preempt)
	for _, reason := range []string{"stop", "length", "abort"} {
		fmt.Fprintf(w, "vllm:request_success_total{engine=\"0\",finished_reason=%q,model_name=%q} %g\n", reason, model, mb.finished[reason])
	}
	cum := 0.0
	for i, le := range mockTTFTBuckets {
		cum += mb.ttft[i]
		fmt.Fprintf(w, "vllm:time_to_first_token_seconds_bucket{engine=\"0\",le=\"%g\",model_name=%q} %g\n", le, model, cum)
	}
	fmt.Fprintf(w, "vllm:time_to_first_token_seconds_bucket{engine=\"0\",le=\"+Inf\",model_name=%q} %g\n", model, mb.ttftCount)
	fmt.Fprintf(w, "vllm:time_to_first_token_seconds_sum%s %g\nvllm:time_to_first_token_seconds_count%s %g\n", l, mb.ttftSum, l, mb.ttftCount)
}

func (mb *mockBackend) handler() http.Handler {
	models, delay := mb.models, mb.delay
	mux := http.NewServeMux()
	if mb.engine == "vllm" || mb.engine == "llamacpp" || mb.engine == "sglang" {
		mux.HandleFunc("GET /metrics", mb.metrics)
	}
	if mb.engine == "llamacpp" {
		mux.HandleFunc("GET /props", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, map[string]any{"total_slots": 4, "default_generation_settings": map[string]any{"n_ctx": 32768}})
		})
	}
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) {
		data := make([]map[string]any, 0, len(models))
		for _, m := range models {
			d := map[string]any{"id": m, "object": "model", "owned_by": "mock"}
			if mb.engine == "vllm" || mb.engine == "sglang" {
				d["max_model_len"] = 32768
			}
			data = append(data, d)
		}
		writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
	})
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) { mb.generate(w, r, delay, true) })
	mux.HandleFunc("POST /v1/completions", func(w http.ResponseWriter, r *http.Request) { mb.generate(w, r, delay, false) })
	mux.HandleFunc("POST /v1/embeddings", mockEmbeddings)
	mux.HandleFunc("POST /v1/audio/transcriptions", mockTranscribe)
	return mux
}

type mockRequest struct {
	Model    string `json:"model"`
	Messages []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
	Prompt        any  `json:"prompt"`
	Input         any  `json:"input"`
	Stream        bool `json:"stream"`
	MaxTokens     int  `json:"max_tokens"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

func textOf(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []any:
		var parts []string
		for _, p := range t {
			switch pt := p.(type) {
			case string:
				parts = append(parts, pt)
			case map[string]any:
				if s, ok := pt["text"].(string); ok {
					parts = append(parts, s)
				}
			}
		}
		return strings.Join(parts, " ")
	}
	return ""
}

func (mb *mockBackend) generate(w http.ResponseWriter, r *http.Request, delay time.Duration, chat bool) {
	start := time.Now()
	done := mb.begin()
	var ttft time.Duration
	pt, ct, finish := 0, 0, "abort"
	defer func() { done(pt, ct, finish, ttft) }()
	var req mockRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", err.Error())
		return
	}
	switch req.Model {
	case "fail500":
		apiError(w, http.StatusInternalServerError, "api_error", "mock_failure", "mock upstream failure")
		return
	case "fail400":
		apiError(w, http.StatusBadRequest, "invalid_request_error", "mock_bad_request", "mock bad request")
		return
	case "sleep":
		if !pause(r, 300*time.Millisecond) {
			return
		}
	}

	var prompt, input string
	if chat {
		var all []string
		for _, m := range req.Messages {
			t := textOf(m.Content)
			all = append(all, t)
			if m.Role == "user" {
				input = t
			}
		}
		prompt = strings.Join(all, " ")
	} else {
		prompt = textOf(req.Prompt)
		input = prompt
	}
	reply := strings.Fields("echo: " + input)
	switch { // model names that imitate broken servers, for the advisor
	case strings.Contains(req.Model, "empty"):
		reply = nil
	case strings.Contains(req.Model, "tooltext"):
		reply = strings.Fields(`<tool_call> {"name": "lookup", "arguments": {"q": "x"}} </tool_call>`)
	}
	finish = "stop"
	if req.MaxTokens > 0 && len(reply) > req.MaxTokens {
		reply, finish = reply[:req.MaxTokens], "length"
	}
	pt, ct = max(1, len(strings.Fields(prompt))), len(reply)
	usage := map[string]any{"prompt_tokens": pt, "completion_tokens": ct, "total_tokens": pt + ct}
	if mb.engine == "vllm" || mb.engine == "llamacpp" || mb.engine == "sglang" {
		usage["prompt_tokens_details"] = map[string]int{"cached_tokens": pt * 2 / 5}
	}
	id := fmt.Sprintf("mock-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	obj, chunkObj := "chat.completion", "chat.completion.chunk"
	if !chat {
		obj, chunkObj = "text_completion", "text_completion"
	}

	if !req.Stream {
		text := strings.Join(reply, " ")
		choice := map[string]any{"index": 0, "text": text, "finish_reason": finish}
		if chat {
			msg := map[string]any{"role": "assistant", "content": text}
			if strings.Contains(req.Model, "think") {
				msg["reasoning_content"] = "The user wants an echo. I will repeat their words back exactly."
			}
			choice = map[string]any{"index": 0, "message": msg, "finish_reason": finish}
		}
		if delay > 0 && !pause(r, delay*time.Duration(len(reply))) {
			return // the client left: like a real engine, stop generating
		}
		ttft = time.Since(start)
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "object": obj, "created": created, "model": req.Model, "choices": []any{choice}, "usage": usage})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	// send reports false once the client is gone (a failed write or a
	// cancelled request): the stream stops there, as an engine aborts.
	send := func(v any) bool {
		b, _ := json.Marshal(v)
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		if fl != nil {
			fl.Flush()
		}
		if ttft == 0 {
			ttft = time.Since(start)
		}
		return delay <= 0 || pause(r, delay)
	}
	chunk := func(delta map[string]any, text string, finish any) map[string]any {
		c := map[string]any{"index": 0, "text": text, "finish_reason": finish}
		if chat {
			c = map[string]any{"index": 0, "delta": delta, "finish_reason": finish}
		}
		return map[string]any{"id": id, "object": chunkObj, "created": created, "model": req.Model, "choices": []any{c}}
	}
	if chat {
		if !send(chunk(map[string]any{"role": "assistant", "content": ""}, "", nil)) {
			return
		}
		if strings.Contains(req.Model, "think") { // imitate a reasoning model
			for _, w := range strings.Fields("The user wants an echo. I will repeat their words back exactly.") {
				if !send(chunk(map[string]any{"reasoning_content": w + " "}, "", nil)) {
					return
				}
			}
		}
	}
	for i, word := range reply {
		if i < len(reply)-1 {
			word += " "
		}
		if !send(chunk(map[string]any{"content": word}, word, nil)) {
			return
		}
	}
	if !send(chunk(map[string]any{}, "", finish)) {
		return
	}
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		send(map[string]any{"id": id, "object": chunkObj, "created": created, "model": req.Model, "choices": []any{}, "usage": usage})
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
}

// pause waits d, or less if the request ends first; it reports whether the
// request is still there.
func pause(r *http.Request, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-r.Context().Done():
		return false
	}
}

func mockEmbeddings(w http.ResponseWriter, r *http.Request) {
	var req mockRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", err.Error())
		return
	}
	var inputs []string
	switch t := req.Input.(type) {
	case string:
		inputs = []string{t}
	case []any:
		for _, v := range t {
			inputs = append(inputs, textOf(v))
		}
	}
	data := make([]map[string]any, len(inputs))
	tokens := 0
	for i, in := range inputs {
		tokens += max(1, len(strings.Fields(in)))
		vec := make([]float64, 8)
		for j := range vec {
			vec[j] = float64((len(in)+j*7)%13) / 13
		}
		data[i] = map[string]any{"object": "embedding", "index": i, "embedding": vec}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list", "model": req.Model, "data": data,
		"usage": map[string]int{"prompt_tokens": tokens, "total_tokens": tokens},
	})
}

// mockTranscribe answers like Whisper: it reports which model and file it got.
func mockTranscribe(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(64 << 20); err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_form", err.Error())
		return
	}
	f, hdr, err := r.FormFile("file")
	if err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "missing_file", "file is required")
		return
	}
	defer f.Close()
	n, _ := io.Copy(io.Discard, f)
	writeJSON(w, http.StatusOK, map[string]any{
		"text":  fmt.Sprintf("transcribed %s (%d bytes) with %s, language=%s", hdr.Filename, n, r.FormValue("model"), r.FormValue("language")),
		"usage": map[string]any{"type": "tokens", "input_tokens": 12, "output_tokens": 9, "total_tokens": 21},
	})
}
