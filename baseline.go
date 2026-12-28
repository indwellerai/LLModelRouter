package main

import (
	"sort"
	"time"
)

// Decode-speed baseline: per model and day, a sample of streamed answers'
// generation speed (tokens/s after the first token) and prompt size, rebuilt
// from the usage files at startup. The advisor compares the last 24 hours
// against the week before to notice a backend slowing down over days
// (thermal throttling, another process on the GPU, growing contexts).

const (
	baselineDays    = 8
	rateSamplesKept = 400 // per model and day
)

type rateSample struct {
	rate   float32
	prompt int32
	t      int64 // unix seconds
}

type rateDay struct {
	samples []rateSample
	seen    int
}

// rateOf is the generation speed of a streamed, complete answer, or 0.
func rateOf(r *Record) float64 {
	ttft := r.upstreamTTFT()
	gen := r.LatencyMs - ttft
	if !r.Stream || ttft <= 0 || r.incomplete() || r.Estimated || r.CompletionTokens < 200 || gen <= 1000 {
		return 0
	}
	return float64(r.CompletionTokens) / (float64(gen) / 1000)
}

// addRate samples r into the baseline; u.mu held. It also tracks each
// model's largest request per day (prompt + answer), for the context rules.
func (u *Usage) addRate(r *Record) {
	if time.Since(r.Time) > baselineDays*24*time.Hour {
		return
	}
	if !r.incomplete() && !r.Estimated && r.PromptTokens > 0 {
		if u.largest == nil {
			u.largest = map[string]map[string]int64{}
		}
		days := u.largest[r.Model]
		if days == nil {
			days = map[string]int64{}
			u.largest[r.Model] = days
		}
		day := dayOf(r.Time)
		days[day] = max(days[day], r.PromptTokens+r.CompletionTokens)
	}
	rate := rateOf(r)
	if rate == 0 {
		return
	}
	if u.rates == nil {
		u.rates = map[string]map[string]*rateDay{}
	}
	days := u.rates[r.Model]
	if days == nil {
		days = map[string]*rateDay{}
		u.rates[r.Model] = days
	}
	day := dayOf(r.Time)
	d := days[day]
	if d == nil {
		d = &rateDay{}
		days[day] = d
		cut := dayOf(time.Now().AddDate(0, 0, -baselineDays))
		for k := range days {
			if k < cut {
				delete(days, k)
			}
		}
	}
	s := rateSample{rate: float32(rate), prompt: int32(min(r.PromptTokens, 1<<31-1)), t: r.Time.Unix()}
	if len(d.samples) < rateSamplesKept {
		d.samples = append(d.samples, s)
	} else {
		d.samples[d.seen%rateSamplesKept] = s // keep a spread over the day
	}
	d.seen++
}

type rateBaseline struct {
	Recent, Before             float64 // median tokens/s: last 24h, the 7 days before
	RecentN, BeforeN           int
	BeforeDays                 int // days in the baseline with samples
	RecentPrompt, BeforePrompt int64
	Largest                    int64 // largest request (prompt + answer) of the last 7 days
}

// RateBaseline compares a model's recent decode speed with the week before.
func (u *Usage) RateBaseline(model string, now time.Time) rateBaseline {
	u.mu.RLock()
	defer u.mu.RUnlock()
	var recent, before []rateSample
	cut := now.Add(-windowSpan).Unix()
	start := now.Add(-windowSpan - 7*24*time.Hour).Unix()
	beforeDays := map[string]bool{}
	for day, d := range u.rates[model] {
		for _, s := range d.samples {
			switch {
			case s.t > cut:
				recent = append(recent, s)
			case s.t > start:
				before = append(before, s)
				beforeDays[day] = true
			}
		}
	}
	med := func(ss []rateSample) (float64, int64) {
		if len(ss) == 0 {
			return 0, 0
		}
		rs := make([]float64, len(ss))
		ps := make([]int64, len(ss))
		for i, s := range ss {
			rs[i], ps[i] = float64(s.rate), int64(s.prompt)
		}
		sort.Float64s(rs)
		sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
		return rs[len(rs)/2], ps[len(ps)/2]
	}
	b := rateBaseline{RecentN: len(recent), BeforeN: len(before), BeforeDays: len(beforeDays)}
	weekAgo := dayOf(now.AddDate(0, 0, -7))
	for day, n := range u.largest[model] {
		if day >= weekAgo {
			b.Largest = max(b.Largest, n)
		}
	}
	b.Recent, b.RecentPrompt = med(recent)
	b.Before, b.BeforePrompt = med(before)
	return b
}
