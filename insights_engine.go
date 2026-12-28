package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// Advisor rules about the model servers themselves: prompt caching, KV-cache
// pressure, speed drifting down over days, servers that crash and stay down,
// how long restarts take, and context windows far bigger than any request.

const (
	cacheBigPrompt   = 16000 // prompts this big are where a prefix-cache miss hurts
	cacheMinRequests = 5
	cacheLowShare    = 0.30
	kvHigh           = 0.90
	kvHighShare      = 0.20
	driftDrop        = 0.15 // 24h median this much below the week's
	driftMinSamples  = 20
	driftMinDays     = 3
	refusedTooLong   = 15 * time.Minute
	unsupervisedCrit = 6 * time.Hour
	coldStartWarn    = 5 * time.Minute
	oversizedMinCtx  = 32768
	oversizedShare   = 0.25
	oversizedMinReqs = 50
)

func median64(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	return s[len(s)/2]
}

func engineOf(engs []engineFacts) string {
	for _, e := range engs {
		if e.Snap.Engine != "" && e.Snap.Engine != "none" {
			return e.Snap.Engine
		}
	}
	return ""
}

func humanDur(d time.Duration) string {
	switch {
	case d >= 48*time.Hour:
		return fmt.Sprintf("%.1f days", d.Hours()/24)
	case d >= time.Hour:
		return fmt.Sprintf("%.1f h", d.Hours())
	case d >= time.Minute:
		return fmt.Sprintf("%.0f min", d.Minutes())
	}
	return d.Round(time.Second).String()
}

// ruleCacheMiss: large prompts (agents resending a growing history) that the
// engine's prefix cache doesn't reuse. Caching only helps while the start of
// the prompt stays byte-identical; a timestamp or changing system prompt at
// the top makes every request a full prefill.
func ruleCacheMiss(m ModelConfig, recs []advRec, engs []engineFacts, _ ruleCtx) *Insight {
	big, reported := 0, 0 // counted, not copied
	var shares, ttfts []float64
	users := map[string]bool{}
	for _, r := range recs {
		if r.PromptTokens < cacheBigPrompt || r.Status >= 400 || r.Estimated {
			continue
		}
		big++
		users[r.User] = true
		if r.Stream && r.TTFTMs > 0 {
			ttfts = append(ttfts, float64(r.TTFTMs))
		}
		if r.CachedTokens != nil {
			reported++
			shares = append(shares, float64(*r.CachedTokens)/float64(r.PromptTokens))
		}
	}
	if big < cacheMinRequests {
		return nil
	}
	var ev []string
	share := -1.0
	if reported >= cacheMinRequests {
		share = median64(shares)
		ev = append(ev, fmt.Sprintf("Median cached share: %.0f%% of %d prompts over %s tokens", 100*share, reported, humanInt(cacheBigPrompt)))
	} else {
		// No per-request numbers: use the engine's own hit rate over the
		// last hour, from the points where it was processing prompts.
		var hits []float64
		for _, e := range engs {
			for _, p := range e.Hist {
				if p.Prefix != nil && p.Prompt != nil && *p.Prompt > 0 {
					hits = append(hits, *p.Prefix)
				}
			}
		}
		if len(hits) < 10 {
			return nil
		}
		share = median64(hits)
		ev = append(ev, fmt.Sprintf("Engine prefix-cache hit rate: %.0f%% (last hour, while busy)", 100*share))
	}
	if share >= cacheLowShare {
		return nil
	}
	ev = append(ev, fmt.Sprintf("%d prompts over %s tokens in 24h", big, humanInt(cacheBigPrompt)))
	if len(ttfts) > 0 {
		ev = append(ev, "Median time to first token on those: "+humanDur(time.Duration(median64(ttfts))*time.Millisecond))
	}
	var who []string
	for u := range users {
		who = append(who, u)
	}
	sort.Strings(who)
	sug := "Keep the start of the prompt identical between turns: put anything that changes (timestamps, dates, per-turn status, retrieved context) at the end of the conversation, not in the system prompt, and never rewrite earlier turns. Then each turn only processes the new part."
	switch engineOf(engs) {
	case "vllm":
		if reported == 0 {
			sug += " Start vLLM with --enable-prompt-tokens-details so each request reports its cached tokens and this check can tell exactly which client misses."
		}
	case "sglang":
		sug += " SGLang's radix cache is on unless the server was started with --disable-radix-cache; check that it wasn't."
	case "llamacpp":
		sug += " On llama.cpp with several --parallel slots, a conversation can also land on a slot holding a different conversation's cache; fewer slots, or --slot-prompt-similarity, help."
	}
	ins := &Insight{ID: "cache_miss:" + m.Name, Rule: "cache_miss", Severity: "warn", Model: m.Name, User: strings.Join(who, ", "), Evidence: ev,
		Title:      "Long prompts miss the prefix cache",
		Detail:     fmt.Sprintf("Prompts of %s+ tokens are being processed from scratch instead of reusing the cached start of the conversation. Agents resend their whole history every turn, so with caching working most of each prompt should be a hit; without it, every turn pays the full prefill (slow first tokens, GPU busy for everyone).", humanInt(cacheBigPrompt)),
		Suggestion: sug}
	// Several deployments and no affinity: each turn may land on a server
	// that never saw the conversation, whatever the client does.
	if affinityMode(m.Affinity) == affinityOff {
		enabled := 0
		for _, b := range m.Backends {
			if !b.Disabled {
				enabled++
			}
		}
		if enabled >= 2 {
			ins.Evidence = append(ins.Evidence, fmt.Sprintf("%d backends serve this model and affinity is off, so a conversation's turns are spread over them", enabled))
			ins.Suggestion = "Turn on prefix affinity, so requests that start the same way (one conversation, one agent's system prompt) go to the server that already has that start cached. It still spills to a less busy server when the preferred one is loaded. " + ins.Suggestion
			ins.Action = &InsightAction{Kind: "model", Model: m.Name, Patch: map[string]any{"affinity": "prefix"}, Label: "Turn on prefix affinity"}
		}
	}
	return ins
}

// rulePreemption: vLLM is evicting running requests from the KV cache and
// recomputing them later (or the cache sits nearly full), so throughput
// collapses under load.
func rulePreemption(m ModelConfig, _ []advRec, engs []engineFacts, _ ruleCtx) *Insight {
	for _, e := range engs {
		if e.Disabled || len(e.Hist) < 20 {
			continue
		}
		var first, last *float64
		high, withKV := 0, 0
		for _, p := range e.Hist {
			if p.Preempt != nil {
				if first == nil {
					first = p.Preempt
				}
				last = p.Preempt
			}
			if p.KVCache != nil {
				withKV++
				if *p.KVCache >= kvHigh {
					high++
				}
			}
		}
		rise := 0.0
		if first != nil && last != nil && *last > *first {
			rise = *last - *first
		}
		share := 0.0
		if withKV > 0 {
			share = float64(high) / float64(withKV)
		}
		if rise == 0 && (withKV < 20 || share < kvHighShare) {
			continue
		}
		var ev []string
		if rise > 0 {
			ev = append(ev, fmt.Sprintf("%.0f preemptions in the last hour", rise))
		}
		if withKV > 0 {
			ev = append(ev, fmt.Sprintf("KV cache ≥%.0f%% full for %.0f%% of the last hour", 100*kvHigh, 100*share))
		}
		spill := ""
		if e.HardMax == 0 {
			spill = " Setting max_concurrent on the backend keeps the router from sending more than it can hold (extra requests wait in the router instead)."
		}
		ins := &Insight{ID: "preemption:" + hostOf(e.URL), Rule: "preemption", Severity: "warn", Model: m.Name, Evidence: ev, Link: "#/models"}
		if rise > 0 {
			ins.Title = "Requests are being preempted (KV cache full)"
			ins.Detail = fmt.Sprintf("vLLM on %s ran out of KV-cache space and evicted running requests to recompute them later. Each preemption throws away work, so throughput collapses exactly when the server is busiest.", hostOf(e.URL))
			ins.Suggestion = "Run fewer sequences at once (lower --max-num-seqs) or a shorter context (--max-model-len), or give the KV cache more memory (--gpu-memory-utilization)." + spill
			if rise >= 10 {
				ins.Severity = "crit"
			}
		} else {
			ins.Severity = "info"
			ins.Title = "KV cache is nearly full"
			ins.Detail = fmt.Sprintf("The KV cache on %s was at least %.0f%% full for much of the last hour. Requests beyond this wait or (on vLLM) get preempted; long conversations make it worse.", hostOf(e.URL), 100*kvHigh)
			ins.Suggestion = "Run fewer sequences at once or a shorter context, or cap max_tokens so answers release their cache sooner." + spill
		}
		return ins
	}
	return nil
}

// ruleDecodeDrift: the model generates noticeably slower than it did over
// the past week. Longer contexts explain part of it (decoding slows as the KV
// cache grows); otherwise suspect heat throttling or another process on the GPU.
func ruleDecodeDrift(m ModelConfig, _ []advRec, _ []engineFacts, c ruleCtx) *Insight {
	b := c.base
	if b.RecentN < driftMinSamples || b.BeforeN < driftMinSamples || b.BeforeDays < driftMinDays || b.Before <= 0 || b.Recent > (1-driftDrop)*b.Before {
		return nil
	}
	drop := 1 - b.Recent/b.Before
	ev := []string{fmt.Sprintf("Last 24h: %.1f tok/s (median of %d streamed answers)", b.Recent, b.RecentN),
		fmt.Sprintf("Week before: %.1f tok/s (%d answers over %d days)", b.Before, b.BeforeN, b.BeforeDays),
		fmt.Sprintf("Median prompt: %s now vs %s before", humanInt(b.RecentPrompt), humanInt(b.BeforePrompt))}
	ins := &Insight{ID: "decode_drift:" + m.Name, Rule: "decode_drift", Severity: "warn", Model: m.Name, Evidence: ev,
		Title: fmt.Sprintf("Generation is %.0f%% slower than last week", 100*drop)}
	if b.BeforePrompt > 0 && float64(b.RecentPrompt) >= 1.5*float64(b.BeforePrompt) {
		ins.Severity = "info"
		ins.Detail = fmt.Sprintf("Answers stream at %.1f tokens/s against %.1f over the week before, but prompts also got much longer, and decoding slows as the context grows. The server itself is probably fine.", b.Recent, b.Before)
		ins.Suggestion = "Nothing to fix on the server. If the speed matters, have clients trim or summarize old turns."
		return ins
	}
	ins.Detail = fmt.Sprintf("Answers stream at %.1f tokens/s against %.1f over the week before, with prompts of about the same size. Something on the host is slowing the GPU down.", b.Recent, b.Before)
	ins.Suggestion = "Check GPU temperature and clocks for thermal throttling (nvidia-smi -q -d PERFORMANCE,TEMPERATURE, or tegrastats), whether another process now shares the GPU (nvidia-smi), and the power mode. Restarting the model server rules out memory fragmentation."
	return ins
}

// crashedBefore reports a request that died mid-answer in the minutes before
// t, the signature of the server process crashing.
func crashedBefore(recs []advRec, url string, t time.Time) bool {
	for _, r := range recs {
		if r.Backend != url || r.Time.After(t) || t.Sub(r.Time) > 30*time.Minute {
			continue
		}
		if strings.Contains(r.Error, "unexpected EOF") || strings.Contains(r.Error, "ended the stream before finishing") ||
			strings.Contains(r.Error, "connection reset") || strings.Contains(r.Error, "upstream down") {
			return true
		}
	}
	return false
}

// ruleUnsupervised: a backend refused connections for a long stretch: the
// host was up but nothing listened, so the model server had died and nothing
// restarted it. A supervisor (systemd Restart=always, a Docker restart policy)
// turns hours of downtime into the minutes a restart takes.
func ruleUnsupervised(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	for _, e := range engs {
		if e.Disabled {
			continue // drained on purpose
		}
		var n int
		var total, longest time.Duration
		var ev []string
		crashed, ongoing := false, false
		for _, o := range e.Outages {
			ref := time.Duration(o.RefusedMs) * time.Millisecond
			if ref < refusedTooLong || c.now.Sub(o.End) > 7*24*time.Hour {
				continue
			}
			n++
			total += ref
			longest = max(longest, ref)
			when := o.Start.Local().Format("Jan 2 15:04")
			if o.Open && c.now.Sub(o.End) < time.Minute {
				ongoing = true
				ev = append(ev, fmt.Sprintf("Down since %s (%s so far)", when, humanDur(o.Duration())))
			} else {
				ev = append(ev, fmt.Sprintf("Down %s for %s", when, humanDur(o.Duration())))
			}
			if crashedBefore(recs, e.URL, o.Start) {
				crashed = true
			}
		}
		if n == 0 {
			continue
		}
		if len(ev) > 5 {
			ev = append(ev[:5], fmt.Sprintf("and %d more", len(ev)-5))
		}
		ev = append(ev, "Refusing connections in total: "+humanDur(total)+" in 7 days")
		if crashed {
			ev = append(ev, "Answers in progress broke off (stream ended early) right before it went down: the server crashed")
		}
		sev := "warn"
		if n >= 2 || total >= unsupervisedCrit || ongoing {
			sev = "crit"
		}
		detail := fmt.Sprintf("%s refused connections for %s at a stretch: the host was reachable but nothing was listening, so the model server process had stopped and nothing started it again.", hostOf(e.URL), humanDur(longest))
		if ongoing {
			detail += " It is down right now."
		}
		return &Insight{ID: "unsupervised:" + hostOf(e.URL), Rule: "unsupervised", Severity: sev, Model: m.Name, Evidence: ev,
			Title:      "Model server isn't restarted when it stops",
			Detail:     detail,
			Suggestion: "Run the model server under a supervisor so a crash costs minutes, not hours: a systemd unit with Restart=always and RestartSec=10 (plus WantedBy=multi-user.target so it starts at boot), or a container with restart: unless-stopped. If it was stopped on purpose, disable the backend in the router (Models → Disable), so routing and the advisor know."}
	}
	return nil
}

// ruleColdStart: once a server is down, it takes many minutes to answer
// again (model loading), and this model has nothing to fail over to.
func ruleColdStart(m ModelConfig, _ []advRec, engs []engineFacts, c ruleCtx) *Insight {
	if len(m.Fallbacks) > 0 {
		return nil
	}
	enabled := 0
	var durs []float64
	var url string
	for _, e := range engs {
		if e.Disabled {
			continue
		}
		enabled++
		for _, o := range e.Outages {
			if o.Open || c.now.Sub(o.End) > 7*24*time.Hour {
				continue
			}
			// The restart's length: how long it answered "loading model" when
			// it did (the time before that, nothing was running: that's the
			// unsupervised rule's business), else a refused outage short enough
			// to be a restart rather than a server nobody started. Outages
			// logged before loading time was recorded can't say, so skip them.
			var d time.Duration
			switch {
			case o.LoadingMs > 0:
				d = time.Duration(o.LoadingMs) * time.Millisecond
			case !o.Loading && o.Cause == "refused" && o.Duration() < 2*time.Hour:
				d = o.Duration()
			default:
				continue
			}
			durs = append(durs, float64(d))
			url = e.URL
		}
	}
	if enabled != 1 || len(durs) == 0 {
		return nil
	}
	med := time.Duration(median64(durs))
	if med < coldStartWarn {
		return nil
	}
	return &Insight{ID: "cold_start:" + m.Name, Rule: "cold_start", Severity: "info", Model: m.Name, Link: "#/models",
		Title:      "Restarts take " + humanDur(med),
		Detail:     fmt.Sprintf("When %s restarts, it takes about %s (median of %d) until it answers again, mostly loading the model. Every request in that time fails, because this model has no fallback.", hostOf(url), humanDur(med), len(durs)),
		Suggestion: "Add a fallback model on another host (Models → edit → Fallbacks), even a smaller one, so clients keep working while it loads. Faster storage for the weights (local NVMe instead of the network share) shortens loading too.",
		Evidence:   []string{fmt.Sprintf("%d restarts in 7 days, median %s", len(durs), humanDur(med))}}
}

// ruleContextOversized: the server reserves a context window far bigger
// than any request this week. The unused window costs KV-cache memory that
// could run more requests at once, and on a tight host it is what lets one
// huge prompt take the machine down.
func ruleContextOversized(m ModelConfig, recs []advRec, engs []engineFacts, c ruleCtx) *Insight {
	ctx := 0.0
	var e0 engineFacts
	for _, e := range engs {
		if e.Snap.ContextLen != nil && (ctx == 0 || *e.Snap.ContextLen < ctx) {
			ctx, e0 = *e.Snap.ContextLen, e
		}
	}
	if ctx < oversizedMinCtx || len(recs) < oversizedMinReqs {
		return nil
	}
	largest := c.base.Largest
	for _, r := range recs {
		if !r.Estimated && r.Status < 400 {
			largest = max(largest, r.PromptTokens+r.CompletionTokens)
		}
	}
	if largest == 0 || float64(largest) >= oversizedShare*ctx {
		return nil
	}
	want := 2 * largest
	if m.MaxPromptTokens > 0 {
		want = max(want, int64(m.MaxPromptTokens)+int64(m.MaxOutputTokens))
	}
	suggest := int64(0)
	for _, step := range ceilingLadder {
		if step >= want {
			suggest = step
			break
		}
	}
	if suggest == 0 || float64(suggest) >= ctx {
		return nil
	}
	froze := false
	for _, e := range engs {
		for _, o := range e.Outages {
			if o.Cause == "timeout" && c.now.Sub(o.End) < 7*24*time.Hour {
				froze = true
			}
		}
	}
	flag := fmt.Sprintf("--max-model-len %d", suggest)
	if e0.Snap.Engine == "sglang" {
		flag = fmt.Sprintf("--context-length %d", suggest)
	}
	if e0.Snap.Engine == "llamacpp" {
		flag = fmt.Sprintf("-c %d", suggest)
		if e0.Snap.Slots != nil && *e0.Snap.Slots > 1 {
			flag = fmt.Sprintf("-c %d with --parallel %d (-c is shared by all slots; this keeps %s per slot)", suggest*int64(*e0.Snap.Slots), int(*e0.Snap.Slots), humanInt(suggest))
		}
	}
	detail := fmt.Sprintf("The server reserves a %s-token context, but the largest request in 7 days used %s (%.0f%%). The rest of that window is KV-cache memory nobody uses.", humanInt(int64(ctx)), humanInt(largest), 100*float64(largest)/ctx)
	suggestion := fmt.Sprintf("Serve it with a smaller context, e.g. %s: still twice the largest request, and the freed memory can run more requests at once or keep more cached prefixes. Set the router's prompt limit (max_prompt_tokens) to match so oversized requests get a clean error.", flag)
	if e0.Snap.Engine != "llamacpp" {
		// vLLM sizes its KV cache by --gpu-memory-utilization, not by the
		// context length: a smaller --max-model-len is a guard on request
		// size, and frees memory only where the cache can't hold one
		// full-length sequence anyway.
		detail = fmt.Sprintf("The server accepts requests of up to %s tokens, but the largest in 7 days used %s (%.0f%%).", humanInt(int64(ctx)), humanInt(largest), 100*float64(largest)/ctx)
		suggestion = fmt.Sprintf("Consider capping it, e.g. %s (still twice the largest request), so a runaway prompt fails fast instead of filling the KV cache. This doesn't by itself free GPU memory: the KV cache is sized by --gpu-memory-utilization (vLLM) or --mem-fraction-static (SGLang). Or keep the context and set the router's prompt limit (max_prompt_tokens) to the same effect.", flag)
	}
	ins := &Insight{ID: "context_oversized:" + m.Name, Rule: "context_oversized", Severity: "info", Model: m.Name,
		Title:      "Context window is far bigger than any request",
		Detail:     detail,
		Suggestion: suggestion,
		Evidence:   []string{"Context window: " + humanInt(int64(ctx)), "Largest request (7 days): " + humanInt(largest)}}
	if froze {
		ins.Severity = "warn"
		ins.Detail += " This host also froze (stopped answering, not refusing) in the last week; a context sized to real use leaves it headroom."
	}
	return ins
}
