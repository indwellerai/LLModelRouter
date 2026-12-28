package main

import "time"

// advRec is the part of a Record the advisor reads. Usage.Window copies the
// whole window (up to maxWindow records) for each analysis, outside the
// window's lock; a full Record is 640 bytes, this 288, so an analysis of a
// full window during an incident (when it's wanted) allocates ~58 MB rather
// than ~128 MB. Strings are shared with the window, not copied.
// Fields are ordered largest first to pack.
type advRec struct {
	Time             time.Time
	KeyID            string
	User             string
	Model            string
	Route            string
	Backend          string
	Endpoint         string
	Finish           string
	Error            string
	Fail             string
	Applied          string
	ReqHash          string
	CachedTokens     *int64
	PromptTokens     int64
	RequestedTokens  int64
	CompletionTokens int64
	TotalTokens      int64
	LatencyMs        int64
	TTFTMs           int64 // the backend's (Record.upstreamTTFT): the advisor reads engine speed
	MaxTokens        int64
	ReasoningTokens  int64
	Status           int
	Stream           bool
	Estimated        bool
	TokensUnknown    bool
	NoContent        bool
	ToolText         bool
	Tools            bool
	ToolRequired     bool
	Variant          string // "canary" or "shadow"
	ServedBy         string
	ShadowFor        string
	Greedy           bool
	// ReasoningEstimated: ReasoningTokens were counted from the text, not
	// reported.
	ReasoningEstimated bool
}

func project(r *Record) advRec {
	return advRec{
		Time: r.Time, KeyID: r.KeyID, User: r.User, Model: r.Model, Route: r.Route, Backend: r.Backend,
		Variant: r.Variant, ServedBy: r.ServedBy, ShadowFor: r.ShadowFor,
		Endpoint: r.Endpoint, Finish: r.Finish, Error: r.Error, Fail: r.Fail, Applied: r.Applied, ReqHash: r.ReqHash,
		CachedTokens: r.CachedTokens, PromptTokens: r.PromptTokens, RequestedTokens: r.RequestedTokens, CompletionTokens: r.CompletionTokens,
		TotalTokens: r.TotalTokens, LatencyMs: r.LatencyMs, TTFTMs: r.upstreamTTFT(), MaxTokens: r.MaxTokens,
		ReasoningTokens: r.ReasoningTokens, Status: r.Status, Stream: r.Stream, Estimated: r.Estimated,
		TokensUnknown: r.TokensUnknown, NoContent: r.NoContent, ToolText: r.ToolText, Tools: r.Tools,
		ToolRequired: r.ToolRequired, Greedy: r.Greedy, ReasoningEstimated: r.ReasoningEstimated,
	}
}

// advRecs projects records (tests, and anything holding full records).
func advRecs(recs []Record) []advRec {
	out := make([]advRec, len(recs))
	for i := range recs {
		out[i] = project(&recs[i])
	}
	return out
}

// failClass is the record's failure class, as Record.failClass.
func (r *advRec) failClass() string { return failClassOf(r.Fail, r.Error) }

// incomplete is Record.incomplete.
func (r *advRec) incomplete() bool { return failedRec(r.Status, r.Error, r.Fail) }
