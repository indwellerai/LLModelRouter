package main

import "testing"

// settleWant is the invariant settle keeps, worked out independently: the
// answer's reported usage (or, when it isn't known and nothing was
// reported, one hold), plus one hold per failed attempt that may have run,
// except the one a hold standing for nothing reported already covers.
func settleWant(in settleIn) int64 {
	if in.held <= 0 {
		return in.total
	}
	unknown := in.ownUnknown || in.lostUnknown
	charged := in.total
	extra := int64(in.uncounted)
	if in.total == 0 && unknown {
		charged = in.held
		if !in.ownUnknown {
			extra-- // the hold stands for a failed attempt, not an answer
		}
	}
	return charged + in.held*extra
}

func TestSettle(t *testing.T) {
	const hold = 20
	for _, c := range []struct {
		name string
		in   settleIn
		want int64
	}{
		{"nothing sent", settleIn{held: hold}, 0},
		{"answer with usage", settleIn{held: hold, total: 7}, 7},
		{"answer of unknown usage", settleIn{held: hold, ownUnknown: true}, hold},
		{"one failed attempt, nothing answered", settleIn{held: hold, lostUnknown: true, uncounted: 1}, hold},
		{"two failed, nothing answered", settleIn{held: hold, lostUnknown: true, uncounted: 2}, 2 * hold},
		{"one failed, then an answer with usage", settleIn{held: hold, total: 7, lostUnknown: true, uncounted: 1}, 7 + hold},
		{"one failed, then an answer of unknown usage", settleIn{held: hold, ownUnknown: true, lostUnknown: true, uncounted: 1}, 2 * hold},
		{"failed work that doesn't count", settleIn{held: 0, uncounted: 1}, 0},
	} {
		out := settle(c.in)
		if got := out.total + out.uncountedTokens; got != c.want || got != settleWant(c.in) {
			t.Errorf("%s: charged %d (total %d, uncounted %d), want %d", c.name, got, out.total, out.uncountedTokens, c.want)
		}
		if out.chargedHold != (out.total == c.in.held && c.in.total == 0 && c.in.held > 0 && out.tokensUnknown) {
			t.Errorf("%s: chargedHold %v", c.name, out.chargedHold)
		}
	}
	// Priced: a hold or uncounted attempt makes the cost a lower bound.
	if !settle(settleIn{held: hold, lostUnknown: true, uncounted: 1, priced: true}).costPartial {
		t.Fatal("a charged hold on priced work isn't cost_partial")
	}
	if settle(settleIn{held: hold, total: 7, priced: true}).costPartial {
		t.Fatal("reported usage on priced work is cost_partial")
	}
}

// FuzzSettle: every attempt that may have run is charged once, nothing is
// negative, and a hold in total is marked.
func FuzzSettle(f *testing.F) {
	f.Add(int64(20), int64(0), false, true, uint8(1))
	f.Add(int64(20), int64(7), true, true, uint8(3))
	f.Fuzz(func(t *testing.T, held, total int64, ownUnknown, lostUnknown bool, uncounted uint8) {
		if held < 0 || total < 0 || held > 1<<40 || total > 1<<40 {
			return
		}
		in := settleIn{held: held, total: total, ownUnknown: ownUnknown, lostUnknown: lostUnknown, uncounted: int(uncounted % 21)}
		if in.lostUnknown && in.uncounted == 0 {
			in.uncounted = 1 // possiblyRan sets both
		}
		out := settle(in)
		if out.total < 0 || out.uncountedTokens < 0 {
			t.Fatalf("%+v: negative %+v", in, out)
		}
		if got := out.total + out.uncountedTokens; got != settleWant(in) {
			t.Fatalf("%+v: charged %d, want %d", in, got, settleWant(in))
		}
		if out.chargedHold && (!out.estimated || out.total != held) {
			t.Fatalf("%+v: hold charged unmarked %+v", in, out)
		}
	})
}
