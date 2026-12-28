package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Advisor rules about what answers contain and how clients behave: empty
// answers, thinking that dwarfs the answer, tool calls that don't work,
// clients hammering the router with retries, and greedy sampling.

const (
	emptyMin          = 3
	emptyShare        = 0.05
	reasoningMinShort = 20
	reasoningShort    = 300 // content tokens: a "short task"
	reasoningHigh     = 0.80
	stormRepeats      = 5 // identical requests within stormWindow after an error (SDKs retry ~2x on their own)
	stormWindow       = time.Minute
	burstAfter429     = 5 // requests within burstWindow after a 429
	burstWindow       = 10 * time.Second
	greedyShare       = 0.5
)

// answered is a successful completion with a known finish.
func answered(r advRec) bool {
	return !r.incomplete() && r.Finish != "" && paramEndpoints[r.Endpoint]
}

// ruleEmptyAnswers: answers that finish with no visible text and no tool call.
func ruleEmptyAnswers(m ModelConfig, recs []advRec, engs []engineFacts, _ ruleCtx) *Insight {
	var total, n, thinkingOnly, cut, tiny int
	var last time.Time
	user := ""
	for _, r := range recs {
		if !answered(r) {
			continue
		}
		total++
		if !r.NoContent || r.Finish == "tool_calls" {
			continue
		}
		n++
		switch {
		case r.ReasoningTokens > 0 && r.Finish == "length":
			cut++
		case r.ReasoningTokens > 0:
			thinkingOnly++
		case r.CompletionTokens < 5:
			tiny++
		}
		if r.Time.After(last) {
			last, user = r.Time, r.User
		}
	}
	if n < emptyMin || float64(n) < emptyShare*float64(total) {
		return nil
	}
	ev := []string{fmt.Sprintf("%d of %d answers in 24h had no text and no tool call", n, total)}
	if cut > 0 {
		ev = append(ev, fmt.Sprintf("%d hit the token limit while still thinking", cut))
	}
	if thinkingOnly > 0 {
		ev = append(ev, fmt.Sprintf("%d had only reasoning, then stopped", thinkingOnly))
	}
	if tiny > 0 {
		ev = append(ev, fmt.Sprintf("%d stopped after fewer than 5 tokens", tiny))
	}
	ev = append(ev, "Last: "+last.Local().Format("Jan 2 15:04")+" from "+user)
	ins := &Insight{ID: "empty_answers:" + m.Name, Rule: "empty_answers", Severity: "warn", Model: m.Name, User: user, Evidence: ev,
		Title: "Answers come back empty"}
	jinja := "--jinja"
	if e := engineOf(engs); e == "vllm" || e == "sglang" {
		jinja = "the model's own chat template (--chat-template)"
	}
	switch {
	case cut >= thinkingOnly && cut >= tiny:
		ins.Detail = "The model spent the whole token budget thinking and stopped before writing the answer, so the client got nothing."
		ins.Suggestion = "Raise max_tokens (or the model's ceiling) for this workload, or turn thinking off for it (Models → Defaults → Thinking off)."
	case thinkingOnly >= tiny:
		ins.Detail = "The model reasoned and then ended without writing an answer. Usually the chat template or reasoning parser puts the answer into the reasoning field, or the model emits its end token right after thinking."
		ins.Suggestion = "Check the server's reasoning parser matches the model (vLLM --reasoning-parser, e.g. qwen3) and that it uses " + jinja + ". Turn on request logging for the key for a day to see what comes back."
	default:
		ins.Detail = "Answers end almost immediately with nothing in them. That's the signature of a broken chat template or a wrong stop token: the model's first token is taken as the end."
		ins.Suggestion = "Serve the model with " + jinja + " and check custom stop sequences in clients or model defaults. Turn on request logging for the key to see the raw answers."
	}
	return ins
}

var thinkingOff = map[string]any{"chat_template_kwargs": map[string]any{"enable_thinking": false}}

// ruleReasoningShare: on short tasks, almost all generated tokens are
// thinking; the client waits for (and the GPU produces) text nobody reads.
func ruleReasoningShare(m ModelConfig, recs []advRec, engs []engineFacts, _ ruleCtx) *Insight {
	if hasParam(m, "chat_template_kwargs", "reasoning_effort", "thinking_budget", "reasoning") {
		return nil // thinking is already configured for this model
	}
	var shares, reasoning, content []float64
	for _, r := range recs {
		if !answered(r) || r.ReasoningTokens == 0 || r.CompletionTokens == 0 {
			continue
		}
		c := r.CompletionTokens - r.ReasoningTokens
		if c < 0 || c >= reasoningShort {
			continue
		}
		shares = append(shares, float64(r.ReasoningTokens)/float64(r.CompletionTokens))
		reasoning = append(reasoning, float64(r.ReasoningTokens))
		content = append(content, float64(c))
	}
	if len(shares) < reasoningMinShort {
		return nil
	}
	share := median64(shares)
	if share < reasoningHigh {
		return nil
	}
	ins := &Insight{ID: "reasoning_share:" + m.Name, Rule: "reasoning_share", Severity: "info", Model: m.Name,
		Title:      "Thinking dwarfs the answers",
		Detail:     fmt.Sprintf("On %d short answers (under %d tokens of text) in 24h, a median %.0f%% of the generated tokens were reasoning. For tasks this short, thinking mostly adds latency.", len(shares), reasoningShort, 100*share),
		Suggestion: "Turn thinking off by default for this model; clients that need it can still send chat_template_kwargs {\"enable_thinking\": true}. Or keep it on and give those clients a separate model entry with thinking off.",
		Evidence:   []string{fmt.Sprintf("Median reasoning: %s tokens", humanInt(int64(median64(reasoning)))), fmt.Sprintf("Median answer text: %s tokens", humanInt(int64(median64(content))))}}
	// chat_template_kwargs is read by vLLM, SGLang and llama.cpp (their chat
	// templates), not by cloud APIs.
	if oneEngine(engs) != "" {
		ins.Action = &InsightAction{Kind: "defaults", Model: m.Name, Patch: thinkingOff, Label: "Turn thinking off by default"}
	} else {
		ins.Suggestion += " " + mixedEngines
	}
	return ins
}

// ruleToolCalls: tool calling is offered but doesn't work: the call comes back
// as raw text, a required call never happens, or the client re-sends the
// exact same request right after a tool call (it couldn't use the call).
func ruleToolCalls(m ModelConfig, recs []advRec, engs []engineFacts, _ ruleCtx) *Insight {
	var asText, ignored, retried int
	users := map[string]bool{}
	byKey := map[string][]int32{} // indexes into recs: records aren't copied
	for i, r := range recs {
		if r.ToolText && r.Tools {
			asText++
			users[r.User] = true
		}
		if r.ToolRequired && answered(r) && r.Finish == "stop" {
			ignored++
			users[r.User] = true
		}
		if r.ReqHash != "" {
			byKey[r.KeyID] = append(byKey[r.KeyID], int32(i))
		}
	}
	for _, ix := range byKey {
		sort.SliceStable(ix, func(a, b int) bool { return recs[ix[a]].Time.Before(recs[ix[b]].Time) })
		for i, at := range ix {
			r := &recs[at]
			if r.Finish != "tool_calls" || i+1 >= len(ix) {
				continue
			}
			nx := &recs[ix[i+1]]
			if nx.ReqHash == r.ReqHash && nx.Time.Sub(r.Time) < time.Minute+time.Duration(r.LatencyMs)*time.Millisecond {
				retried++
				users[r.User] = true
			}
		}
	}
	if asText < 2 && ignored < 2 && retried < 2 {
		return nil
	}
	var ev []string
	if asText > 0 {
		ev = append(ev, fmt.Sprintf("%d answers had tool-call markup in the text (e.g. <tool_call>)", asText))
	}
	if ignored > 0 {
		ev = append(ev, fmt.Sprintf("%d requests required a tool call but got plain text", ignored))
	}
	if retried > 0 {
		ev = append(ev, fmt.Sprintf("%d tool calls were followed by the identical request again", retried))
	}
	var who []string
	for u := range users {
		who = append(who, u)
	}
	sort.Strings(who)
	sug := "Start the server with tool-call parsing that matches the model."
	switch engineOf(engs) {
	case "vllm":
		sug = "Start vLLM with --enable-auto-tool-choice --tool-call-parser <parser> (hermes for Qwen models; check the model card), so tool calls come back as tool_calls instead of text."
	case "sglang":
		sug = "Start SGLang with --tool-call-parser <parser> (qwen25 for Qwen models; check the model card), so tool calls come back as tool_calls instead of text."
	case "llamacpp":
		sug = "Start llama-server with --jinja (and, if the model needs it, --chat-template-file with a tool-capable template), so tool calls come back as tool_calls instead of text."
	}
	return &Insight{ID: "tool_calls:" + m.Name, Rule: "tool_calls", Severity: "warn", Model: m.Name, User: strings.Join(who, ", "), Evidence: ev,
		Title:      "Tool calls aren't working",
		Detail:     "Clients offer tools, but the calls don't reach them as structured tool_calls: the model writes them as text the server didn't parse, or skips them. Agents then stall, retry, or answer without the tool.",
		Suggestion: sug}
}

// ruleRetryStorm: a client re-sends the identical request in a tight loop
// after errors, or keeps firing right after being rate-limited. That's
// missing or broken backoff; it piles load onto a server that's already
// failing.
func ruleRetryStorm(user string, recs []advRec) *Insight {
	// advise passes each client's records in time order; only a caller that
	// doesn't pays for a sorted copy.
	rs := recs
	if !sort.SliceIsSorted(rs, func(i, j int) bool { return rs[i].Time.Before(rs[j].Time) }) {
		rs = append([]advRec(nil), recs...)
		sort.Slice(rs, func(i, j int) bool { return rs[i].Time.Before(rs[j].Time) })
	}
	storms, after429, worst := 0, 0, 0
	var last time.Time
	stormed := map[string]bool{}
	// Counts come from binary searches over sorted times (all records, and
	// each request hash's own list), not nested scans: a busy, failing client
	// can have hundreds of thousands of records in the window.
	byHash := map[string][]time.Time{}
	pos := make([]int, len(rs)) // index of rs[i] within byHash[rs[i].ReqHash]
	for i, r := range rs {
		if r.ReqHash != "" {
			pos[i] = len(byHash[r.ReqHash])
			byHash[r.ReqHash] = append(byHash[r.ReqHash], r.Time)
		}
	}
	countUntil := func(n int, at func(int) time.Time, from int, until time.Time) int {
		return sort.Search(n, func(k int) bool { return k > from && at(k).After(until) }) - from
	}
	for i, r := range rs {
		failed := r.Status >= 400 || (r.Error != "" && r.failClass() != failClientGone)
		if !failed {
			continue
		}
		if r.ReqHash != "" && !stormed[r.ReqHash] {
			ts := byHash[r.ReqHash]
			same := countUntil(len(ts), func(k int) time.Time { return ts[k] }, pos[i], r.Time.Add(stormWindow))
			if same >= stormRepeats {
				storms++
				stormed[r.ReqHash] = true
				worst = max(worst, same)
				last = r.Time
			}
		}
		if r.Status == 429 {
			n := countUntil(len(rs), func(k int) time.Time { return rs[k].Time }, i, r.Time.Add(burstWindow)) - 1
			if n >= burstAfter429 {
				after429++
				last = r.Time
			}
		}
	}
	if storms == 0 && after429 < 2 {
		return nil
	}
	var ev []string
	if storms > 0 {
		ev = append(ev, fmt.Sprintf("%d errors were followed by the same request %d+ times within a minute (worst: %d)", storms, stormRepeats, worst))
	}
	if after429 > 0 {
		ev = append(ev, fmt.Sprintf("%d times, %d+ more requests arrived within %s of a 429", after429, burstAfter429, burstWindow))
	}
	ev = append(ev, "Last: "+last.Local().Format("Jan 2 15:04"))
	return &Insight{ID: "retry_storm:" + user, Rule: "retry_storm", Severity: "warn", User: user, Evidence: ev,
		Title:      "A client retries without backing off",
		Detail:     fmt.Sprintf("%s re-sends failed requests immediately and repeatedly. That adds load at the worst moment (a struggling or rate-limited backend) and can't succeed until the cause is gone.", user),
		Suggestion: "Retry with exponential backoff and jitter, honour the Retry-After header the router sends with 429 and 503, and give up after a few attempts. OpenAI SDKs do this by default (max_retries); a hand-written loop usually doesn't."}
}

// ruleSampling: a model with looping answers is mostly called with
// temperature 0. Greedy decoding is what makes reasoning models repeat
// themselves; it's the client's setting, so this only explains it. Runs
// after the other rules, since it only applies when they found loops.
func ruleSampling(m ModelConfig, recs []advRec, found []Insight) *Insight {
	looping := false
	for _, ins := range found {
		if ins.Model == m.Name && (ins.Rule == "repetition" || ins.Rule == "ceiling_loops" || ins.Rule == "runaway") {
			looping = true
		}
	}
	if !looping {
		return nil
	}
	var n, greedy int
	for _, r := range recs {
		if paramEndpoints[r.Endpoint] && r.ReqHash != "" {
			n++
			if r.Greedy {
				greedy++
			}
		}
	}
	if n < 10 || float64(greedy) < greedyShare*float64(n) {
		return nil
	}
	if v, ok := m.Overrides["temperature"]; ok {
		var t float64
		if json.Unmarshal(v, &t) == nil && t > 0 {
			return nil // already overridden
		}
	}
	return &Insight{ID: "sampling:" + m.Name, Rule: "sampling", Severity: "info", Model: m.Name,
		Title:      "Greedy sampling on a model that loops",
		Detail:     fmt.Sprintf("%d of %d requests in 24h set temperature 0, and this model's answers loop. Greedy decoding makes reasoning models much more likely to repeat themselves; their model cards recommend sampling (e.g. Qwen: temperature 0.6, top_p 0.95 with thinking).", greedy, n),
		Suggestion: "Have the client use the model's recommended sampling instead of temperature 0. A model default won't help (the client's value wins); an override of temperature would, but changes every client's results, so prefer fixing the client.",
		Evidence:   []string{fmt.Sprintf("%d of %d requests greedy", greedy, n)}}
}
