package main

// The Costs page: what self-hosted machines cost per token,
// how busy they are, and what the same traffic would have cost on a cloud
// API. Everything is worked out at read time from the per-server day totals
// (Usage.ServerTotals) and the current config, so it covers the past as
// well, at today's prices.

import (
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

type costTotals struct {
	Spent             float64 `json:"spent"`    // machines + paid
	Machines          float64 `json:"machines"` // every machine's cost in the window
	Paid              float64 `json:"paid"`     // per-token cost of priced models
	CloudEquivalent   float64 `json:"cloud_equivalent"`
	Saved             float64 `json:"saved"`
	Compared          bool    `json:"compared"` // some model has a cloud price and traffic
	NotComparedTokens int64   `json:"not_compared_tokens"`
	IdleCost          float64 `json:"idle_cost"` // machines that served nothing: subtracted from saved
	// CostPartial: requests to priced models whose cost is incomplete
	// (Record.CostPartial). Paid and spent are then lower bounds, and saved
	// an upper bound.
	CostPartial int64 `json:"cost_partial"`
}

type machineModel struct {
	Model      string   `json:"model"`
	Requests   int64    `json:"requests"`
	Tokens     int64    `json:"tokens"`
	BusyMs     int64    `json:"busy_ms"`
	Cost       float64  `json:"cost"`        // its share of the machine's cost
	PerMillion *float64 `json:"per_million"` // that share per 1M tokens
}

type machineDay struct {
	Day         string   `json:"day"`
	Cost        float64  `json:"cost"`
	Tokens      int64    `json:"tokens"`
	Utilization *float64 `json:"utilization"`
}

type machineCost struct {
	Name        string         `json:"name"`
	Hosts       []string       `json:"hosts"`
	HourlyCost  float64        `json:"hourly_cost"`
	Since       string         `json:"since,omitempty"`
	Hours       float64        `json:"hours"` // in service within the window
	Cost        float64        `json:"cost"`
	Requests    int64          `json:"requests"`
	Tokens      int64          `json:"tokens"`
	BusyMs      int64          `json:"busy_ms"`
	PerMillion  *float64       `json:"per_million"`
	Slots       int64          `json:"slots"` // max_concurrent summed over its servers (0: unknown)
	Utilization *float64       `json:"utilization"`
	Models      []machineModel `json:"models"`
	Days        []machineDay   `json:"days"`
}

type modelCost struct {
	Model         string   `json:"model"`
	Requests      int64    `json:"requests"`
	Tokens        int64    `json:"tokens"`
	PaidCost      float64  `json:"paid_cost"`
	MachineCost   float64  `json:"machine_cost"`
	CostPartial   int64    `json:"cost_partial"`   // requests whose cost is incomplete: paid_cost a lower bound, saved an upper one
	ReferenceCost *float64 `json:"reference_cost"` // null: no cloud price (reference_model or reference_pricing)
	// ReferenceModel: the configured model whose pricing reference_cost is
	// at, when the cloud price is that model's.
	ReferenceModel string   `json:"reference_model,omitempty"`
	Saved          *float64 `json:"saved"`
}

type costDay struct {
	Day             string  `json:"day"`
	Machines        float64 `json:"machines"`
	Paid            float64 `json:"paid"`
	CloudEquivalent float64 `json:"cloud_equivalent"`
	CostPartial     int64   `json:"cost_partial"` // requests whose cost is incomplete: paid is a lower bound
}

// unassignedServer is a host whose servers answered requests but which is
// on no machine: one entry per host, however many ports serve there.
type unassignedServer struct {
	Host     string   `json:"host"`
	Origins  []string `json:"origins"` // its servers, as URLs (was one origin per entry)
	Requests int64    `json:"requests"`
	Tokens   int64    `json:"tokens"`
}

type costReport struct {
	Since      string             `json:"since"`
	Today      string             `json:"today"`
	Days       int                `json:"days"`
	Totals     costTotals         `json:"totals"`
	Machines   []machineCost      `json:"machines"`
	Models     []modelCost        `json:"models"`
	ByDay      []costDay          `json:"by_day"`
	Unassigned []unassignedServer `json:"unassigned"`
}

func (s *Server) handleCosts(w http.ResponseWriter, r *http.Request) {
	days := 30
	if v, err := strconv.Atoi(r.URL.Query().Get("days")); err == nil && v > 0 {
		days = min(v, 400)
	}
	since := daysAgo(days - 1)
	writeJSON(w, http.StatusOK, buildCosts(s.router.Load(), s.usage.ServerTotals(since), since, days, time.Now()))
}

// splitOrigin takes apart an origin as originOf writes it: scheme://host:port,
// an IPv6 host without its brackets ("http://::1:8000").
func splitOrigin(o string) (scheme, host, port string, ok bool) {
	scheme, rest, ok := strings.Cut(o, "://")
	i := strings.LastIndexByte(rest, ':')
	if !ok || i <= 0 || i == len(rest)-1 {
		return "", "", "", false
	}
	return scheme, rest[:i], rest[i+1:], true
}

// hostOfOrigin is the hostname of an origin ("" if it isn't one).
func hostOfOrigin(o string) string {
	_, h, _, _ := splitOrigin(o)
	return h
}

// showOrigin writes an origin as a URL (an IPv6 host in brackets).
func showOrigin(o string) string {
	scheme, h, port, ok := splitOrigin(o)
	if !ok {
		return ""
	}
	return scheme + "://" + net.JoinHostPort(h, port)
}

// localMidnight is the start of day (YYYY-MM-DD) in local time.
func localMidnight(day string) time.Time {
	t, err := time.ParseInLocation("2006-01-02", day, time.Local)
	if err != nil {
		return time.Time{}
	}
	return t
}

// overlapHours is how many hours of [from, to) fall after start.
func overlapHours(from, to, start time.Time) float64 {
	if start.After(from) {
		from = start
	}
	if !to.After(from) {
		return 0
	}
	return to.Sub(from).Hours()
}

func ratio(num, den float64) *float64 {
	if den <= 0 {
		return nil
	}
	v := num / den
	return &v
}

func buildCosts(rt *Router, rows []SrvRow, since string, days int, now time.Time) costReport {
	cfg := rt.cfg
	rep := costReport{Since: since, Today: dayOf(now), Days: days, Machines: []machineCost{}, Models: []modelCost{}, ByDay: []costDay{}, Unassigned: []unassignedServer{}}
	dayList := make([]string, 0, days)
	for d := localMidnight(since); !d.After(now); d = d.AddDate(0, 0, 1) {
		dayList = append(dayList, dayOf(d))
	}
	byDay := map[string]*costDay{}
	for _, d := range dayList {
		rep.ByDay = append(rep.ByDay, costDay{Day: d})
	}
	for i := range rep.ByDay {
		byDay[rep.ByDay[i].Day] = &rep.ByDay[i]
	}

	// Which machine each host belongs to, and which servers each machine's
	// slots come from.
	machineOf := map[string]int{}
	for i, m := range cfg.Machines {
		for _, h := range m.Hosts {
			machineOf[h] = i
		}
	}
	hard := hardLimits(cfg)
	slots := make([]int64, len(cfg.Machines))
	slotsKnown := make([]bool, len(cfg.Machines))
	for i := range slotsKnown {
		slotsKnown[i] = true
	}
	seenPool := map[string]bool{}
	current := map[string]bool{} // origins of current backends
	paidOrigin := map[string]bool{}
	for _, m := range cfg.Models {
		for _, bc := range m.Backends {
			o := originOf(bc.URL)
			if o == "" {
				continue
			}
			current[o] = true
			if m.Pricing.paid() {
				paidOrigin[o] = true // a cloud API, priced per token: on no machine
				continue
			}
			i, ok := machineOf[hostOfOrigin(o)]
			if !ok {
				continue
			}
			pk := poolKey(bc)
			if seenPool[pk] {
				continue
			}
			seenPool[pk] = true
			if hard[pk] > 0 {
				slots[i] += hard[pk]
			} else {
				slotsKnown[i] = false
			}
		}
	}

	// Machine costs and hours.
	windowStart := localMidnight(since)
	mc := make([]machineCost, len(cfg.Machines))
	starts := make([]time.Time, len(cfg.Machines)) // in service from
	for i, m := range cfg.Machines {
		start := windowStart
		if m.Since != "" {
			if t := localMidnight(m.Since); t.After(start) {
				start = t
			}
		}
		starts[i] = start
		c := machineCost{Name: m.Name, Hosts: m.Hosts, HourlyCost: m.HourlyCost, Since: m.Since, Models: []machineModel{}, Days: make([]machineDay, len(dayList))}
		if slotsKnown[i] {
			c.Slots = slots[i]
		}
		c.Hours = overlapHours(windowStart, now, start)
		c.Cost = c.Hours * m.HourlyCost
		for j, d := range dayList {
			ds := localMidnight(d)
			de := ds.AddDate(0, 0, 1)
			if de.After(now) {
				de = now
			}
			h := overlapHours(ds, de, start)
			c.Days[j] = machineDay{Day: d, Cost: h * m.HourlyCost}
			byDay[d].Machines += c.Days[j].Cost
		}
		mc[i] = c
	}

	// Whether a row's model is priced per token: a cloud API's traffic, never
	// a machine's. Decided per model, not per origin: one server can serve a
	// priced model and unpriced ones, and those still run on the machine
	// (an earlier build dropped every model of an origin that any priced model used).
	pricedName := map[string]bool{}
	for _, m := range cfg.Models {
		pricedName[m.Name] = m.Pricing.paid()
	}
	pricedModel := func(model string) bool {
		if p, ok := pricedName[model]; ok {
			return p
		}
		if r, _ := rt.resolve(model); r != nil {
			return pricedName[r.Name]
		}
		return false
	}

	// Traffic: per machine (and model on it), per model, unassigned servers.
	type mmKey struct {
		machine int
		model   string
	}
	mm := map[mmKey]*machineModel{}
	dayBusy := make([]map[string]int64, len(cfg.Machines))
	for i := range dayBusy {
		dayBusy[i] = map[string]int64{}
	}
	models := map[string]*modelCost{}
	unassigned := map[string]*unassignedServer{}
	for _, r := range rows {
		mo := models[r.Model]
		if mo == nil {
			mo = &modelCost{Model: r.Model}
			models[r.Model] = mo
		}
		mo.Requests += r.Requests
		mo.Tokens += r.TotalTokens
		mo.PaidCost += r.Cost
		mo.CostPartial = satAdd(mo.CostPartial, max(r.CostPartial, 0))
		if d := byDay[r.Day]; d != nil {
			d.Paid += r.Cost
			d.CostPartial = satAdd(d.CostPartial, max(r.CostPartial, 0))
		}
		host := hostOfOrigin(r.Origin)
		i, ok := machineOf[host]
		if !ok || pricedModel(r.Model) {
			// Off every machine: listed unless a priced model uses the server
			// (a cloud API, whose other models aren't a machine's either).
			if !ok && current[r.Origin] && !paidOrigin[r.Origin] {
				u := unassigned[host]
				if u == nil {
					u = &unassignedServer{Host: host}
					unassigned[host] = u
				}
				if o := showOrigin(r.Origin); !slices.Contains(u.Origins, o) {
					u.Origins = append(u.Origins, o)
				}
				u.Requests += r.Requests
				u.Tokens += r.TotalTokens
			}
			continue
		}
		c := &mc[i]
		c.Requests += r.Requests
		c.Tokens += r.TotalTokens
		c.BusyMs = satAdd(c.BusyMs, r.BusyMs)
		for j := range c.Days {
			if c.Days[j].Day == r.Day {
				c.Days[j].Tokens += r.TotalTokens
			}
		}
		dayBusy[i][r.Day] = satAdd(dayBusy[i][r.Day], r.BusyMs)
		k := mmKey{i, r.Model}
		x := mm[k]
		if x == nil {
			x = &machineModel{Model: r.Model}
			mm[k] = x
		}
		x.Requests += r.Requests
		x.Tokens += r.TotalTokens
		x.BusyMs = satAdd(x.BusyMs, r.BusyMs)
	}

	// Each machine's cost shared between its models: by busy time, else by
	// tokens. A machine that served nothing is idle cost.
	for k, x := range mm {
		c := &mc[k.machine]
		var share float64
		switch {
		case c.BusyMs > 0:
			share = float64(x.BusyMs) / float64(c.BusyMs)
		case c.Tokens > 0:
			share = float64(x.Tokens) / float64(c.Tokens)
		}
		x.Cost = c.Cost * share
		x.PerMillion = ratio(x.Cost*1e6, float64(x.Tokens))
		models[x.Model].MachineCost += x.Cost
		c.Models = append(c.Models, *x)
	}
	for i := range mc {
		c := &mc[i]
		sort.Slice(c.Models, func(a, b int) bool {
			return c.Models[a].Cost > c.Models[b].Cost || c.Models[a].Cost == c.Models[b].Cost && c.Models[a].Model < c.Models[b].Model
		})
		c.PerMillion = ratio(c.Cost*1e6, float64(c.Tokens))
		if c.Slots > 0 {
			c.Utilization = ratio(float64(c.BusyMs), c.Hours*3.6e6*float64(c.Slots))
			for j := range c.Days {
				d := &c.Days[j]
				ds := localMidnight(d.Day)
				de := ds.AddDate(0, 0, 1)
				if de.After(now) {
					de = now
				}
				d.Utilization = ratio(float64(dayBusy[i][d.Day]), overlapHours(ds, de, starts[i])*3.6e6*float64(c.Slots))
			}
		}
		rep.Totals.Machines += c.Cost
		if c.Requests == 0 && c.Tokens == 0 {
			rep.Totals.IdleCost += c.Cost
		}
	}
	rep.Machines = mc

	// Reference prices, per model and per day.
	refOf := map[string]*Pricing{}
	refModel := map[string]string{}
	for i := range cfg.Models {
		m := &cfg.Models[i]
		refOf[m.Name] = cfg.referencePricing(m)
		refModel[m.Name] = m.ReferenceModel
	}
	reference := func(model string) (*Pricing, string) {
		if r, _ := rt.resolve(model); r != nil {
			return refOf[r.Name], refModel[r.Name]
		}
		return nil, ""
	}
	for _, r := range rows {
		if p, _ := reference(r.Model); p != nil {
			if d := byDay[r.Day]; d != nil {
				d.CloudEquivalent += p.cost(&Record{PromptTokens: r.PromptTokens, CompletionTokens: r.CompletionTokens})
			}
		}
	}
	// A model's tokens split into prompt and completion, for its reference.
	split := map[string][2]int64{}
	for _, r := range rows {
		v := split[r.Model]
		split[r.Model] = [2]int64{v[0] + r.PromptTokens, v[1] + r.CompletionTokens}
	}
	for name, mo := range models {
		rep.Totals.Paid += mo.PaidCost
		rep.Totals.CostPartial = satAdd(rep.Totals.CostPartial, mo.CostPartial)
		p, via := reference(name)
		if p == nil {
			rep.Totals.NotComparedTokens += mo.Tokens
		} else {
			v := split[name]
			ref := p.cost(&Record{PromptTokens: v[0], CompletionTokens: v[1]})
			saved := ref - mo.PaidCost - mo.MachineCost
			mo.ReferenceCost, mo.Saved, mo.ReferenceModel = &ref, &saved, via
			rep.Totals.CloudEquivalent += ref
			rep.Totals.Saved += saved
			rep.Totals.Compared = true
		}
		rep.Models = append(rep.Models, *mo)
	}
	sort.Slice(rep.Models, func(a, b int) bool {
		return rep.Models[a].Tokens > rep.Models[b].Tokens || rep.Models[a].Tokens == rep.Models[b].Tokens && rep.Models[a].Model < rep.Models[b].Model
	})
	if rep.Totals.Compared {
		rep.Totals.Saved -= rep.Totals.IdleCost
	}
	rep.Totals.Spent = rep.Totals.Machines + rep.Totals.Paid
	for _, u := range unassigned {
		slices.Sort(u.Origins)
		rep.Unassigned = append(rep.Unassigned, *u)
	}
	sort.Slice(rep.Unassigned, func(a, b int) bool {
		x, y := rep.Unassigned[a], rep.Unassigned[b]
		return x.Tokens > y.Tokens || x.Tokens == y.Tokens && x.Host < y.Host
	})
	return rep
}
