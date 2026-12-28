package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6*math.Max(1, math.Abs(b)) }

// TestMachinesValidation: what parseConfig refuses in machines and
// reference_pricing, and how it cleans hosts.
func TestMachinesValidation(t *testing.T) {
	base := func(machines, ref string) string {
		r := ""
		if ref != "" {
			r = `,"reference_pricing":` + ref
		}
		return `{"models":[{"name":"m","backends":[{"url":"http://127.0.0.1:1/v1"}]` + r + `}],"machines":` + machines + `}`
	}
	for _, c := range []struct{ machines, ref, want string }{
		{`[{"name":"","hosts":["a"],"hourly_cost":1}]`, "", "name must be"},
		{`[{"name":"bad name","hosts":["a"],"hourly_cost":1}]`, "", "name must be"},
		{`[{"name":"a","hosts":["x"],"hourly_cost":1},{"name":"a","hosts":["y"],"hourly_cost":1}]`, "", "listed twice"},
		{`[{"name":"a","hosts":[],"hourly_cost":1}]`, "", "hosts must list"},
		{`[{"name":"a","hosts":["x"],"hourly_cost":-1}]`, "", "hourly_cost"},
		{`[{"name":"a","hosts":["x"],"hourly_cost":1001}]`, "", "hourly_cost"},
		{`[{"name":"a","hosts":["x"],"hourly_cost":1,"since":"soon"}]`, "", "since must be a date"},
		{`[{"name":"a","hosts":["http://x"],"hourly_cost":1}]`, "", "isn't a hostname"},
		{`[{"name":"a","hosts":["x:8000"],"hourly_cost":1}]`, "", "isn't a hostname"},
		{`[{"name":"a","hosts":["x"],"hourly_cost":1},{"name":"b","hosts":["X"],"hourly_cost":1}]`, "", "already belongs"},
		{`[]`, `{"input":-1,"output":0}`, "reference_pricing"},
		{`[]`, `{"input":1,"output":20000}`, "reference_pricing"},
	} {
		_, err := parseConfig([]byte(base(c.machines, c.ref)))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s %s: %v, want %q", c.machines, c.ref, err, c.want)
		}
	}
	cfg, err := parseConfig([]byte(base(`[{"name":"gpu-1","hosts":[" GPU1.lan ","[::1]","10.0.0.2"],"hourly_cost":0.42,"since":"2026-09-01"}]`, `{"input":0.5,"output":2}`)))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Machines[0].Hosts; fmt.Sprint(got) != "[gpu1.lan ::1 10.0.0.2]" {
		t.Fatalf("hosts %v", got)
	}
	// A reference price never charges, so it needs no max_output_tokens.
	if cfg.Models[0].ReferencePricing == nil || cfg.Models[0].ReferencePricing.Output != 2 {
		t.Fatalf("reference_pricing %+v", cfg.Models[0].ReferencePricing)
	}
}

// TestBuildCosts: the arithmetic, on fixed totals and a fixed clock.
func TestBuildCosts(t *testing.T) {
	cfg, err := parseConfig([]byte(`{"models":[
		{"name":"a","reference_pricing":{"input":2,"output":2},"backends":[{"url":"http://127.0.0.1:9000/v1","max_concurrent":2}]},
		{"name":"b","backends":[{"url":"http://127.0.0.1:9000/v1","max_concurrent":4}]},
		{"name":"c","max_output_tokens":100,"pricing":{"input":1,"output":1},"backends":[{"url":"https://api.example.com/v1"}]},
		{"name":"d","backends":[{"url":"http://10.0.0.9:8000/v1","max_concurrent":1}]},
		{"name":"d2","backends":[{"url":"http://10.0.0.9:9000/v1","max_concurrent":1}]},
		{"name":"e","backends":[{"url":"http://[::1]:7000/v1","max_concurrent":1}]},
		{"name":"f","max_output_tokens":100,"pricing":{"input":1,"output":1},"backends":[{"url":"http://127.0.0.1:9500/v1","max_concurrent":8}]}],
		"machines":[{"name":"one","hosts":["127.0.0.1"],"hourly_cost":1},{"name":"two","hosts":["10.0.0.50"],"hourly_cost":2,"since":"2026-03-02"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	rt := buildRouter(cfg, nil)
	now := time.Date(2026, 3, 2, 12, 0, 0, 0, time.Local)
	rows := []SrvRow{
		{Day: "2026-03-01", Origin: "http://127.0.0.1:9000", Model: "a", srvAgg: srvAgg{Requests: 3, PromptTokens: 10e6, CompletionTokens: 10e6, TotalTokens: 20e6, BusyMs: 48_600_000}},
		{Day: "2026-03-02", Origin: "http://127.0.0.1:9000", Model: "b", srvAgg: srvAgg{Requests: 1, TotalTokens: 1000, BusyMs: 16_200_000}},
		{Day: "2026-03-02", Origin: "https://api.example.com:443", Model: "c", srvAgg: srvAgg{Requests: 2, TotalTokens: 500, Cost: 5}},
		{Day: "2026-03-02", Origin: "http://10.0.0.9:8000", Model: "d", srvAgg: srvAgg{Requests: 4, TotalTokens: 700}},
		{Day: "2026-03-01", Origin: "http://10.0.0.9:9000", Model: "d2", srvAgg: srvAgg{Requests: 2, TotalTokens: 30}},
		{Day: "2026-03-02", Origin: originOf("http://[::1]:7000/v1"), Model: "e", srvAgg: srvAgg{Requests: 1, TotalTokens: 10}},
		// Priced per token on a machine's host: a cloud API's, not the machine's.
		{Day: "2026-03-02", Origin: "http://127.0.0.1:9500", Model: "f", srvAgg: srvAgg{Requests: 9, TotalTokens: 90, BusyMs: 1_000_000, Cost: 1}},
	}
	rep := buildCosts(rt, rows, "2026-03-01", 2, now)
	if len(rep.Machines) != 2 || len(rep.ByDay) != 2 {
		t.Fatalf("machines %d, days %d", len(rep.Machines), len(rep.ByDay))
	}
	one, two := rep.Machines[0], rep.Machines[1]
	// 36 hours at $1; slots: the server's lowest max_concurrent (2), once.
	if !near(one.Hours, 36) || !near(one.Cost, 36) || one.Slots != 2 || one.Requests != 4 {
		t.Fatalf("machine one: %+v", one)
	}
	if one.Utilization == nil || !near(*one.Utilization, 0.25) {
		t.Fatalf("utilization %v", one.Utilization)
	}
	if len(one.Models) != 2 || one.Models[0].Model != "a" || !near(one.Models[0].Cost, 27) || !near(one.Models[1].Cost, 9) {
		t.Fatalf("shares %+v", one.Models)
	}
	if !near(one.Days[0].Cost, 24) || !near(one.Days[1].Cost, 12) || one.Days[0].Tokens != 20e6 {
		t.Fatalf("days %+v", one.Days)
	}
	// In service from 2026-03-02: 12 hours at $2, and idle.
	if !near(two.Hours, 12) || !near(two.Cost, 24) || two.Requests != 0 || two.Utilization != nil {
		t.Fatalf("machine two: %+v", two)
	}
	tot := rep.Totals
	if !near(tot.Machines, 60) || !near(tot.Paid, 6) || !near(tot.Spent, 66) || !near(tot.CloudEquivalent, 40) || !near(tot.IdleCost, 24) {
		t.Fatalf("totals %+v", tot)
	}
	// a: 40 at the reference, less its 27 of machine one; less the idle machine.
	if !tot.Compared || !near(tot.Saved, 40-27-24) || tot.NotComparedTokens != 1000+500+700+30+10+90 {
		t.Fatalf("saved %+v", tot)
	}
	var a modelCost
	for _, m := range rep.Models {
		if m.Model == "a" {
			a = m
		}
	}
	if a.ReferenceCost == nil || !near(*a.ReferenceCost, 40) || a.Saved == nil || !near(*a.Saved, 13) || !near(a.MachineCost, 27) {
		t.Fatalf("model a %+v", a)
	}
	// Local servers without a machine are listed once per host, with their
	// ports together; the priced cloud one isn't.
	if len(rep.Unassigned) != 2 || rep.Unassigned[0].Host != "10.0.0.9" || rep.Unassigned[0].Requests != 6 || rep.Unassigned[0].Tokens != 730 ||
		fmt.Sprint(rep.Unassigned[0].Origins) != "[http://10.0.0.9:8000 http://10.0.0.9:9000]" ||
		rep.Unassigned[1].Host != "::1" || fmt.Sprint(rep.Unassigned[1].Origins) != "[http://[::1]:7000]" {
		t.Fatalf("unassigned %+v", rep.Unassigned)
	}
	if !near(rep.ByDay[0].Machines, 24) || !near(rep.ByDay[1].Machines, 12+24) || !near(rep.ByDay[1].Paid, 6) || !near(rep.ByDay[0].CloudEquivalent, 40) {
		t.Fatalf("by day %+v", rep.ByDay)
	}
}

// TestBuildCostsSharedOrigin: a priced and an unpriced model on one server
// of a machine. Only the priced one's traffic is a cloud API's; the unpriced
// one still runs on the machine and takes its cost (an earlier build dropped it, with
// every other model of that server: machine_cost 0, saved overstated).
func TestBuildCostsSharedOrigin(t *testing.T) {
	cfg, err := parseConfig([]byte(`{"models":[
		{"name":"local","reference_pricing":{"input":2,"output":2},"backends":[{"url":"http://127.0.0.1:9000/v1","max_concurrent":2}]},
		{"name":"charged","max_output_tokens":100,"pricing":{"input":1,"output":1},"backends":[{"url":"http://127.0.0.1:9000/v1","max_concurrent":2}]}],
		"machines":[{"name":"box","hosts":["127.0.0.1"],"hourly_cost":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	rt := buildRouter(cfg, nil)
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.Local)
	rows := []SrvRow{
		{Day: "2026-03-01", Origin: "http://127.0.0.1:9000", Model: "local", srvAgg: srvAgg{Requests: 5, PromptTokens: 1e6, CompletionTokens: 1e6, TotalTokens: 2e6, BusyMs: 10_800_000}},
		{Day: "2026-03-01", Origin: "http://127.0.0.1:9000", Model: "charged", srvAgg: srvAgg{Requests: 7, TotalTokens: 300, BusyMs: 10_800_000, Cost: 3}},
	}
	rep := buildCosts(rt, rows, "2026-03-01", 1, now)
	if len(rep.Machines) != 1 {
		t.Fatalf("machines %+v", rep.Machines)
	}
	box := rep.Machines[0]
	// 12 hours at $1, all of it local's: the priced model isn't on the machine.
	if !near(box.Cost, 12) || box.Requests != 5 || box.Tokens != 2e6 || box.BusyMs != 10_800_000 || box.Slots != 2 {
		t.Fatalf("machine %+v", box)
	}
	if len(box.Models) != 1 || box.Models[0].Model != "local" || !near(box.Models[0].Cost, 12) {
		t.Fatalf("machine models %+v", box.Models)
	}
	// 3 busy hours of 12 hours × 2 slots.
	if box.Utilization == nil || !near(*box.Utilization, 0.125) {
		t.Fatalf("utilization %v", box.Utilization)
	}
	byName := map[string]modelCost{}
	for _, m := range rep.Models {
		byName[m.Model] = m
	}
	local, charged := byName["local"], byName["charged"]
	// local: $4 at the reference, less its $12 of the machine.
	if !near(local.MachineCost, 12) || local.ReferenceCost == nil || !near(*local.ReferenceCost, 4) || local.Saved == nil || !near(*local.Saved, -8) {
		t.Fatalf("local %+v", local)
	}
	if charged.MachineCost != 0 || !near(charged.PaidCost, 3) || charged.Saved != nil {
		t.Fatalf("charged %+v", charged)
	}
	tot := rep.Totals
	if !near(tot.Machines, 12) || !near(tot.Paid, 3) || !near(tot.Saved, -8) || tot.IdleCost != 0 || len(rep.Unassigned) != 0 {
		t.Fatalf("totals %+v, unassigned %+v", tot, rep.Unassigned)
	}
}

// TestRecordBusyMs: the serving backend's time, never less than its time to
// answer (HeaderMs, at least 1 ms): a sub-millisecond answer has latency 0.
func TestRecordBusyMs(t *testing.T) {
	const be = "http://127.0.0.1:9000/v1"
	for _, c := range []struct {
		name string
		r    Record
		want int64
	}{
		{"no backend", Record{LatencyMs: 50, HeaderMs: 5}, 0},
		{"never answered", Record{Backend: be, LatencyMs: 50}, 0},
		{"latency less queue and failed attempts", Record{Backend: be, LatencyMs: 100, QueueMs: 20, FailedMs: 30, HeaderMs: 5}, 50},
		{"sub-millisecond answer", Record{Backend: be, LatencyMs: 0, HeaderMs: 1}, 1},
		{"queue and failures past the latency", Record{Backend: be, LatencyMs: 10, QueueMs: 8, FailedMs: 8, HeaderMs: 3}, 3},
	} {
		if got := c.r.busyMs(); got != c.want {
			t.Errorf("%s: busyMs %d, want %d", c.name, got, c.want)
		}
	}
}

// TestCostsThroughRouter: real requests on two machines, the report a
// viewer reads, and the config edits the dashboard makes.
func TestCostsThroughRouter(t *testing.T) {
	up1, up2 := mockUpstream(t), mockUpstream(t)
	other := strings.Replace(up2.URL, "127.0.0.1", "localhost", 1)
	e := newTestEnv(t, nil)
	models := `[{"name":"local","reference_pricing":{"input":1,"output":2},"backends":[{"url":"` + up1.URL + `/v1","model":"up-model","max_concurrent":4}]},
		{"name":"other","backends":[{"url":"` + other + `/v1","model":"up-model","max_concurrent":2}]}]`
	cfgWith := func(machines string) string {
		return `{"admin_key":"` + adminKey + `","viewer_key":"` + viewerKey + `","models":` + models + `,"machines":` + machines + `}`
	}
	writeConfig(t, e, cfgWith(`[{"name":"m1","hosts":["127.0.0.1"],"hourly_cost":0.5},{"name":"m2","hosts":["localhost"],"hourly_cost":1},
		{"name":"idle","hosts":["10.255.255.1"],"hourly_cost":1},{"name":"later","hosts":["10.255.255.2"],"hourly_cost":1,"since":"`+daysAgo(-1)+`"}]`))
	for i, m := range []string{"local", "local", "local", "other", "other"} {
		resp, body := e.do(t, "POST", "/v1/chat/completions", e.token, `{"model":"`+m+`","messages":[{"role":"user","content":"hello there number `+fmt.Sprint(i)+`"}]}`)
		if resp.StatusCode != 200 {
			t.Fatalf("chat %s: %d %s", m, resp.StatusCode, body)
		}
	}
	e.waitUsage(t, "alice", 5)
	get := func(cred string) costReport {
		t.Helper()
		resp, body := e.do(t, "GET", "/admin/costs?days=7", cred, "")
		if resp.StatusCode != 200 {
			t.Fatalf("costs: %d %s", resp.StatusCode, body)
		}
		var rep costReport
		if err := json.Unmarshal([]byte(body), &rep); err != nil {
			t.Fatal(err)
		}
		return rep
	}
	rep := get(viewerKey) // a viewer may read it
	byName := map[string]machineCost{}
	for _, m := range rep.Machines {
		byName[m.Name] = m
	}
	m1, m2, idle, later := byName["m1"], byName["m2"], byName["idle"], byName["later"]
	if m1.Requests != 3 || m2.Requests != 2 || m1.Tokens == 0 || m1.BusyMs <= 0 || m1.Slots != 4 || m2.Slots != 2 {
		t.Fatalf("m1 %+v\nm2 %+v", m1, m2)
	}
	if m1.Utilization == nil || *m1.Utilization <= 0 || *m1.Utilization > 1 {
		t.Fatalf("utilization %v", m1.Utilization)
	}
	if m1.Hours <= 6*24 || m1.Hours > 7*24 || !near(m1.Cost, m1.Hours*0.5) || m1.PerMillion == nil {
		t.Fatalf("m1 cost %+v", m1)
	}
	if later.Hours != 0 || later.Cost != 0 || idle.Cost <= 0 || !near(rep.Totals.IdleCost, idle.Cost) {
		t.Fatalf("idle %+v later %+v totals %+v", idle, later, rep.Totals)
	}
	byModel := e.s.usage.Totals(daysAgo(6), byModel)
	local := byModel["local"]
	wantRef := (float64(local.PromptTokens)*1 + float64(local.CompletionTokens)*2) / 1e6
	var lm modelCost
	for _, m := range rep.Models {
		if m.Model == "local" {
			lm = m
		}
	}
	if lm.ReferenceCost == nil || !near(*lm.ReferenceCost, wantRef) || !near(lm.MachineCost, m1.Cost) || !near(*lm.Saved, wantRef-m1.Cost) {
		t.Fatalf("local %+v, want reference %v", lm, wantRef)
	}
	if !near(rep.Totals.Saved, wantRef-m1.Cost-idle.Cost) || rep.Totals.NotComparedTokens != byModel["other"].TotalTokens {
		t.Fatalf("totals %+v", rep.Totals)
	}
	if !near(rep.Totals.Spent, m1.Cost+m2.Cost+idle.Cost) || len(rep.Unassigned) != 0 {
		t.Fatalf("spent %+v, unassigned %+v", rep.Totals, rep.Unassigned)
	}

	// Without m2, its server is listed as unassigned.
	writeConfig(t, e, cfgWith(`[{"name":"m1","hosts":["127.0.0.1"],"hourly_cost":0.5}]`))
	rep = get(adminKey)
	if len(rep.Unassigned) != 1 || rep.Unassigned[0].Host != "localhost" || rep.Unassigned[0].Requests != 2 || strings.Contains(fmt.Sprint(rep.Unassigned), "/v1") {
		t.Fatalf("unassigned %+v", rep.Unassigned)
	}

	// The dashboard's partial saves: machines alone, then models alone, keep
	// each other.
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, `{"machines":[{"name":"m1","hosts":["127.0.0.1"],"hourly_cost":0.75}]}`); resp.StatusCode != 200 {
		t.Fatalf("put machines: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, `{"models":`+models+`}`); resp.StatusCode != 200 {
		t.Fatalf("put models: %d %s", resp.StatusCode, body)
	}
	_, body := e.do(t, "GET", "/admin/config", adminKey, "")
	var got Config
	json.Unmarshal([]byte(body), &got)
	if len(got.Machines) != 1 || got.Machines[0].HourlyCost != 0.75 || got.Models[0].ReferencePricing == nil || got.Models[0].ReferencePricing.Output != 2 {
		t.Fatalf("config after saves: %s", body)
	}
	if resp, body := e.do(t, "PUT", "/admin/config", adminKey, `{"machines":[{"name":"x","hosts":["a"],"hourly_cost":-1}]}`); resp.StatusCode != 400 || !strings.Contains(body, "hourly_cost") {
		t.Fatalf("bad machine: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(t, "PUT", "/admin/config", viewerKey, `{"machines":[]}`); resp.StatusCode != 403 {
		t.Fatalf("viewer put: %d %s", resp.StatusCode, body)
	}
}

// TestCostsMonthSummary: server totals and busy time are the same read from
// a closed month's summary as replayed from its records.
func TestCostsMonthSummary(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "usage-2026-01.jsonl")
	at := time.Date(2026, 1, 2, 12, 0, 0, 0, time.Local)
	recs := []Record{
		{Time: at, KeyID: "k", User: "u", Model: "m", Backend: "http://gpu1:8000/v1", Status: 200, TotalTokens: 10, LatencyMs: 900, QueueMs: 100, HeaderMs: 50},
		{Time: at, KeyID: "k", User: "u", Model: "m", ServedBy: "fb", Backend: "http://gpu1:8000/v1", Status: 200, TotalTokens: 5, LatencyMs: 300, FailedMs: 100, HeaderMs: 20},
		{Time: at, KeyID: "k", User: "u", Model: "m", Backend: "http://gpu2:9000/v1", Status: 200, TotalTokens: 7, LatencyMs: 400}, // before header_ms: no busy time
		{Time: at, KeyID: "k", User: "u", Model: "m", Status: 429},                                                                 // never sent
	}
	var lines []string
	for _, r := range recs {
		b, _ := json.Marshal(r)
		lines = append(lines, string(b))
	}
	os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600)
	read := func() string {
		u, err := openUsage(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer u.Close()
		var out []string
		for _, r := range u.ServerTotals("2026-01-01") {
			out = append(out, fmt.Sprintf("%s %s %s req=%d tok=%d busy=%d", r.Day, r.Origin, r.Model, r.Requests, r.TotalTokens, r.BusyMs))
		}
		return strings.Join(out, "; ")
	}
	// An IPv6 server's totals are a valid summary (originOf leaves out the brackets).
	if !(&monthSum{ServerDays: []SrvRow{{Day: "2026-01-02", Origin: originOf("http://[::1]:7000/v1")}}}).valid() {
		t.Fatal("an IPv6 origin makes the summary invalid")
	}
	first := read()
	want := "2026-01-02 http://gpu1:8000 fb req=1 tok=5 busy=200; 2026-01-02 http://gpu1:8000 m req=1 tok=10 busy=800; 2026-01-02 http://gpu2:9000 m req=1 tok=7 busy=0"
	if first != want {
		t.Fatalf("replayed:\n%s\nwant:\n%s", first, want)
	}
	if _, err := os.Stat(sumPath(path)); err != nil {
		t.Skipf("no summary written for this month (%v): nothing to compare", err)
	}
	if second := read(); second != first {
		t.Fatalf("from the summary:\n%s\nreplayed:\n%s", second, first)
	}
	// Busy time is kept only in the server totals, and those keep no error
	// or quota counts, nor a zero cost (an earlier build wrote busy_ms in every total
	// and a whole Agg per server).
	data, _ := os.ReadFile(sumPath(path))
	var sum map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber() // mtime is in nanoseconds: a float64 would change it
	dec.Decode(&sum)
	entries := func(k string) (out []map[string]any) {
		switch v := sum[k].(type) {
		case []any:
			for _, e := range v {
				out = append(out, e.(map[string]any))
			}
		case map[string]any: // key_aggs: key ID -> day -> totals
			for _, days := range v {
				for _, e := range days.(map[string]any) {
					out = append(out, e.(map[string]any))
				}
			}
		}
		return out
	}
	if len(entries("days")) == 0 || len(entries("key_aggs")) == 0 || len(entries("server_days")) != 3 {
		t.Fatalf("summary: %s", data)
	}
	for _, k := range []string{"days", "key_aggs"} {
		for _, e := range entries(k) {
			if _, ok := e["busy_ms"]; ok {
				t.Fatalf("%s keeps busy_ms: %v", k, e)
			}
		}
	}
	for _, e := range entries("server_days") {
		for _, f := range []string{"errors", "uncounted_tokens", "cost"} { // cost: 0 for self-hosted rows, omitted
			if _, ok := e[f]; ok {
				t.Fatalf("server_days keeps %s: %v", f, e)
			}
		}
	}
	// A summary written by an earlier build (the same version, with those fields)
	// is still used: the month isn't replayed for them.
	for _, e := range entries("days") {
		e["busy_ms"] = 5
	}
	for _, e := range entries("server_days") {
		e["errors"], e["uncounted_tokens"] = 0, 0
		if e["model"] == "fb" {
			e["requests"] = 42 // shows the summary was read, not the records
		}
	}
	data, _ = json.Marshal(sum)
	os.WriteFile(sumPath(path), data, 0o600)
	if got := read(); got != strings.Replace(first, "fb req=1", "fb req=42", 1) {
		t.Fatalf("a legacy summary:\n%s", got)
	}

	// A version 4 summary (no server totals) isn't used: the month is replayed.
	sum["version"] = 4
	delete(sum, "server_days")
	data, _ = json.Marshal(sum)
	os.WriteFile(sumPath(path), data, 0o600)
	if third := read(); third != first {
		t.Fatalf("after an old summary:\n%s", third)
	}
}

// TestReferenceModel: a model compared with a configured cloud model is
// priced at that model's pricing, read where it is kept: changing it changes
// the comparison, with no second copy to update.
func TestReferenceModel(t *testing.T) {
	conf := func(price, local string) string {
		return `{"models":[
		{"name":"cloud","max_output_tokens":100,"pricing":` + price + `,"backends":[{"url":"https://api.example.com/v1"}]},
		{"name":"local"` + local + `,"backends":[{"url":"http://127.0.0.1:9000/v1","max_concurrent":2}]}]}`
	}
	for _, c := range []struct{ price, local, want string }{
		{`{"input":1,"output":2}`, `,"reference_model":"nope"`, "isn't a configured model"},
		{`{"input":1,"output":2}`, `,"reference_model":"local"`, "compared with itself"},
		{`{"input":0,"output":0}`, `,"reference_model":"cloud"`, "has no pricing"},
		{`{"input":1,"output":2}`, `,"reference_model":"cloud","reference_pricing":{"input":1,"output":1}`, "not both"},
	} {
		if _, err := parseConfig([]byte(conf(c.price, c.local))); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.local, err, c.want)
		}
	}
	rows := []SrvRow{{Day: "2026-03-01", Origin: "http://127.0.0.1:9000", Model: "local", srvAgg: srvAgg{Requests: 1, PromptTokens: 1e6, CompletionTokens: 1e6, TotalTokens: 2e6}}}
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.Local)
	for _, c := range []struct {
		price string
		want  float64
	}{{`{"input":1,"output":2}`, 3}, {`{"input":3,"output":5}`, 8}} {
		cfg, err := parseConfig([]byte(conf(c.price, `,"reference_model":"cloud"`)))
		if err != nil {
			t.Fatal(err)
		}
		rep := buildCosts(buildRouter(cfg, nil), rows, "2026-03-01", 1, now)
		var local *modelCost
		for i := range rep.Models {
			if rep.Models[i].Model == "local" {
				local = &rep.Models[i]
			}
		}
		if local == nil || local.ReferenceCost == nil || !near(*local.ReferenceCost, c.want) || local.ReferenceModel != "cloud" ||
			!near(rep.Totals.CloudEquivalent, c.want) || !near(rep.ByDay[0].CloudEquivalent, c.want) {
			t.Fatalf("pricing %s: %+v %+v", c.price, local, rep.Totals)
		}
	}
}

// TestServerTotalsKeepCostPartial: the per-server totals keep how many
// requests' cost is incomplete, through merging and summaries, so the
// Costs page can tell known spend from a lower bound (principal
// audit, M10).
func TestServerTotalsKeepCostPartial(t *testing.T) {
	var a, b srvAgg
	a.addRecord(&Record{Cost: 1, CostPartial: true})
	a.addRecord(&Record{Cost: 2})
	b.merge(&a)
	if b.CostPartial != 1 || b.Requests != 2 || !near(b.Cost, 3) {
		t.Fatalf("merged %+v", b)
	}
	if data, _ := json.Marshal(b); !strings.Contains(string(data), `"cost_partial":1`) {
		t.Fatalf("written %s", data)
	}
	row := SrvRow{Day: "2026-01-02", Origin: "http://gpu1:8000", Model: "m", srvAgg: srvAgg{CostPartial: -1}}
	if (&monthSum{ServerDays: []SrvRow{row}}).valid() {
		t.Fatal("a negative cost_partial makes a valid summary")
	}
}

// TestSlotTimeMeasured: busy time is the slots a request held times how
// long it held them (principal audit, M9). Four choices hold four
// slots; an earlier build booked one slot's worth of latency for them.
func TestSlotTimeMeasured(t *testing.T) {
	var units int64
	var s *Server
	var tok string
	s, tok = a14Server(t, `{`+a123Limits+`"models":[{"name":"m","max_output_tokens":8,"backends":[{"url":"http://gpu/v1","max_concurrent":4}]}]}`, func(r *http.Request) (*http.Response, error) {
		units = s.router.Load().exact["m"].Backends[0].pool().inflight.Load()
		io.Copy(io.Discard, r.Body)
		time.Sleep(30 * time.Millisecond)
		return a14Response(r, "application/json", strings.NewReader(`{"choices":[{"index":0,"message":{"content":"ok"},"finish_reason":"stop"},{"index":1,"message":{"content":"ok"},"finish_reason":"stop"},{"index":2,"message":{"content":"ok"},"finish_reason":"stop"},{"index":3,"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":4,"total_tokens":5}}`)), nil
	})
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","n":4,"messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 || units != 4 {
		t.Fatalf("%d, %d units: %s", w.Code, units, w.Body)
	}
	rec := s.usage.Recent(1)[0]
	// At least 4 × 30 ms; at most 4 × the whole request.
	if rec.SlotMs < 4*30 || rec.SlotMs > 4*max(rec.LatencyMs, 1) || rec.busyMs() != rec.SlotMs {
		t.Fatalf("slot_ms %d, latency %d, busy %d", rec.SlotMs, rec.LatencyMs, rec.busyMs())
	}
	rows := s.usage.ServerTotals(dayOf(rec.Time))
	if len(rows) != 1 || rows[0].BusyMs != rec.SlotMs {
		t.Fatalf("server totals %+v", rows)
	}
	// A record from earlier builds has no slot_ms: estimated as before.
	old := Record{Backend: "http://gpu/v1", HeaderMs: 5, LatencyMs: 50, QueueMs: 10}
	if old.busyMs() != 40 {
		t.Fatalf("estimate %d", old.busyMs())
	}
}

// TestCostsPartialCarried: requests whose cost is incomplete are counted per
// model, per day and in the totals, so the report can say spend is a lower
// bound (principal audit, M10).
func TestCostsPartialCarried(t *testing.T) {
	cfg, err := parseConfig([]byte(`{"models":[{"name":"cloud","max_output_tokens":20,"pricing":{"input":1,"output":2},"reference_pricing":{"input":2,"output":4},"backends":[{"url":"https://example.com/v1"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	rows := []SrvRow{
		{Day: "2026-11-29", Origin: "https://example.com:443", Model: "cloud", srvAgg: srvAgg{Requests: 2, PromptTokens: 1e6, TotalTokens: 1e6, Cost: 1, CostPartial: 1}},
		{Day: "2026-11-30", Origin: "https://example.com:443", Model: "cloud", srvAgg: srvAgg{Requests: 1, PromptTokens: 1e6, TotalTokens: 1e6, Cost: 1}},
	}
	rep := buildCosts(buildRouter(cfg, nil), rows, "2026-11-29", 2, time.Date(2026, 11, 30, 12, 0, 0, 0, time.Local))
	if rep.Totals.CostPartial != 1 || len(rep.Models) != 1 || rep.Models[0].CostPartial != 1 ||
		rep.ByDay[0].CostPartial != 1 || rep.ByDay[1].CostPartial != 0 || !near(rep.Totals.Paid, 2) {
		t.Fatalf("%+v %+v %+v", rep.Totals, rep.Models, rep.ByDay)
	}
	if data, _ := json.Marshal(rep); !strings.Contains(string(data), `"cost_partial":1`) {
		t.Fatalf("not in the report: %s", data)
	}
}
