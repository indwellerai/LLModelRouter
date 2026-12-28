package main

// Settlement: what a finished request is charged against its key's token
// quotas, worked out once, from typed facts (before, inline in
// proxyCall.finish, where independently set flags could charge one attempt
// twice: principal audit M1).
//
// The invariant: every attempt that may have run is charged exactly once,
// either with the usage its answer reported or with the request's quota hold
// (its prompt estimate plus output cap) when that usage isn't known.

// settleIn is what settlement needs to know about a finished request.
type settleIn struct {
	held  int64 // the quota hold the request reserved (0: no quota held)
	total int64 // tokens the answer's usage reported (or estimated) so far
	// ownUnknown: the serving answer's own usage is unknown (the relay
	// couldn't read it; the client left mid-answer).
	ownUnknown bool
	// lostUnknown: a failed attempt that may have run left work uncounted
	// (possiblyRan), so if nothing else reports usage the hold is charged.
	lostUnknown bool
	// uncounted: failed attempts that may have run (possiblyRan), each
	// charged a hold beside whatever answered.
	uncounted int
	// chargedHold: the hold already stands in total (set before settle).
	chargedHold bool
	// For costPartial: whether a priced attempt was sent, and whether the
	// answer's charge or usage was already approximate.
	priced, requestCharged, usageMismatch bool
}

// settleOut is what settlement decided.
type settleOut struct {
	total           int64 // the answer's tokens, or the hold standing for them
	uncountedTokens int64 // holds charged for failed attempts beside the answer
	tokensUnknown   bool  // some of the charge is a hold, not reported usage
	chargedHold     bool  // total is the hold
	estimated       bool  // total was set from the hold here (mark the record estimated)
	costPartial     bool  // the request's cost is a lower bound
}

// settle charges a finished request. With nothing reported and something
// that may have run, the hold stands in total. Each failed attempt that may
// have run adds a hold as uncounted tokens, except the one the hold in total
// already stands for: when the serving answer's own usage is known (or
// nothing answered), a hold in total can only be for a failed attempt.
func settle(in settleIn) settleOut {
	out := settleOut{total: in.total, chargedHold: in.chargedHold}
	out.tokensUnknown = in.ownUnknown || in.lostUnknown
	if in.held > 0 && out.tokensUnknown && out.total == 0 {
		// Sent, but no usage came back (the client left, the answer was lost
		// or too large): charged what it held, rather than nothing, so
		// cancelling doesn't make work free.
		out.total, out.estimated, out.chargedHold = in.held, true, true
	}
	if in.held > 0 && in.uncounted > 0 {
		n := int64(in.uncounted)
		if out.chargedHold && !in.ownUnknown {
			n-- // the hold in total is one of these attempts
		}
		out.uncountedTokens = satMul(in.held, n)
	}
	// A priced attempt was sent, and some of what it did has no price: a
	// charged hold (no input/output split), failed attempts that may have
	// run, or usage that never came back. The cost is then a lower bound.
	out.costPartial = in.priced && (out.chargedHold || in.uncounted > 0 || out.tokensUnknown || in.requestCharged || in.usageMismatch)
	return out
}

// possiblyRan records a failed attempt on a that may have run (the request
// was sent and its fate is unknown): uncounted, and on work that counts
// against quotas, charged its hold at settlement (lostUnknown). The one way
// every such branch marks it: one that set TokensUnknown instead (the serving
// answer's own unknown usage) was charged twice.
func (c *proxyCall) possiblyRan(a attempt) {
	c.rec.Uncounted++
	if countsWork(c.endpoint, a.route) {
		c.lostUnknown = true
	}
}
