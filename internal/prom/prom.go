// Package prom reads the Prometheus text format, as inference engines (vLLM,
// llama.cpp) export their metrics, and does the arithmetic the router needs on
// it: sums across label sets, merged histograms, their differences and
// Quantiles. It knows nothing about the router; which metrics are read is the
// caller's choice (ParseFor).
package prom

import (
	"bufio"
	"bytes"
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Sample is one metric sample: its name, labels and (finite) value.
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// Parse reads a metrics answer's samples, reporting a line it couldn't read
// (over 4 MB): half-read metrics mustn't pass for complete ones.
func Parse(data []byte) ([]Sample, error) {
	return ParseFor(data, nil)
}

// maxPromLines bounds the lines of one metrics answer: an engine has a few
// thousand; past this it's refused, not parsed.
const maxPromLines = 200000

// ErrTooManyLines refuses an answer over maxPromLines lines.
var ErrTooManyLines = errors.New("metrics: more than 200,000 lines")

// ParseFor is Parse keeping only the samples whose name keep accepts (all
// with keep nil): a scraper reading a few engine metrics keeps no others,
// however many the answer has.
func ParseFor(data []byte, keep func(name []byte) bool) ([]Sample, error) {
	var out []Sample
	perName := map[string]int{} // samples kept per metric name (MaxSamplesPerName)
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	lines := 0
	for sc.Scan() {
		if lines++; lines > maxPromLines {
			return out, ErrTooManyLines
		}
		raw := bytes.TrimSpace(sc.Bytes())
		if len(raw) == 0 || raw[0] == '#' {
			continue
		}
		if keep != nil {
			nameEnd := bytes.IndexAny(raw, "{ \t")
			if nameEnd < 0 || !keep(raw[:nameEnd]) {
				continue // not read by the caller: not even turned into a string
			}
		}
		if bytes.Count(raw, []byte("=")) > maxLabels+1 {
			continue // more labels than any engine sets (+1: an '=' in a value): skipped unparsed
		}
		line := string(raw)
		var s Sample
		end := strings.IndexAny(line, "{ \t")
		if end < 0 {
			continue
		}
		s.Name = line[:end]
		if perName[s.Name] >= MaxSamplesPerName {
			continue // more series than any engine exports: the rest aren't kept
		}
		rest := line[end:]
		if rest[0] == '{' {
			labels, n, ok := parseLabels(rest)
			if !ok {
				continue
			}
			s.Labels, rest = labels, rest[n:]
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			// A non-finite sample can't be summed, routed on or sent as JSON.
			// (Histogram buckets keep their le="+Inf": that's a label.)
			continue
		}
		s.Value = v
		perName[s.Name]++
		out = append(out, s)
	}
	return out, sc.Err()
}

// maxLabels bounds the labels of one sample: engines set a handful (model,
// engine, le, finished_reason); each kept one is a map entry, outside any
// request budget.
const maxLabels = 32

// MaxSamplesPerName bounds the series kept of one metric (a histogram's
// buckets are one name): engines export a few dozen per model, and what is
// kept is summed and remembered every scrape, outside any request budget.
const MaxSamplesPerName = 4096

// MaxBuckets bounds a merged histogram's distinct bounds (le): each scrape's
// is kept for the latency window.
const MaxBuckets = 256

// parseLabels reads `{k="v",...}` from the start of s and returns the number
// of bytes consumed.
func parseLabels(s string) (map[string]string, int, bool) {
	labels := map[string]string{}
	i := 1
	for i < len(s) {
		if len(labels) >= maxLabels {
			return nil, 0, false // a sample with more labels than any engine sets
		}
		for i < len(s) && (s[i] == ' ' || s[i] == ',') {
			i++
		}
		if i < len(s) && s[i] == '}' {
			return labels, i + 1, true
		}
		eq := strings.IndexByte(s[i:], '=')
		if eq < 0 || i+eq+1 >= len(s) || s[i+eq+1] != '"' {
			return nil, 0, false
		}
		key := strings.TrimSpace(s[i : i+eq])
		i += eq + 2
		var val strings.Builder
		for i < len(s) && s[i] != '"' {
			if s[i] == '\\' && i+1 < len(s) {
				i++
				switch s[i] {
				case 'n':
					val.WriteByte('\n')
				default:
					val.WriteByte(s[i])
				}
			} else {
				val.WriteByte(s[i])
			}
			i++
		}
		if i >= len(s) {
			return nil, 0, false
		}
		labels[key] = val.String()
		i++ // closing quote
	}
	return nil, 0, false
}

// Set is samples by name.
type Set map[string][]Sample

// Index groups samples by name.
func Index(samples []Sample) Set {
	m := Set{}
	for _, s := range samples {
		m[s.Name] = append(m[s.Name], s)
	}
	return m
}

// Sum adds a metric across all label sets, trying each name in turn (engines
// rename metrics between versions).
func (m Set) Sum(names ...string) (float64, bool) {
	for _, n := range names {
		if ss, ok := m[n]; ok {
			var t float64
			for _, s := range ss {
				if !math.IsNaN(s.Value) {
					t = finiteSum(t, s.Value)
				}
			}
			return t, true
		}
	}
	return 0, false
}

// SumBy is Sum per value of label.
func (m Set) SumBy(label string, names ...string) map[string]float64 {
	for _, n := range names {
		if ss, ok := m[n]; ok {
			out := map[string]float64{}
			for _, s := range ss {
				out[s.Labels[label]] = finiteSum(out[s.Labels[label]], s.Value)
			}
			return out
		}
	}
	return nil
}

// Hist merges a histogram's cumulative buckets across label sets: le -> count.
func (m Set) Hist(names ...string) map[float64]float64 {
	for _, n := range names {
		ss, ok := m[n+"_bucket"]
		if !ok {
			continue
		}
		out := map[float64]float64{}
		for _, s := range ss {
			le, err := strconv.ParseFloat(s.Labels["le"], 64)
			if err != nil || math.IsNaN(le) {
				continue
			}
			if _, ok := out[le]; !ok && len(out) >= MaxBuckets {
				return nil // not a histogram any engine exports: not used
			}
			out[le] = finiteSum(out[le], s.Value)
		}
		return out
	}
	return nil
}

// finiteSum adds b to a, stopping at the largest finite value: samples are
// finite each, but their sum can overflow, and an infinity would poison load
// figures and break the JSON snapshot.
func finiteSum(a, b float64) float64 {
	t := a + b
	switch {
	case math.IsInf(t, 1):
		return math.MaxFloat64
	case math.IsInf(t, -1):
		return -math.MaxFloat64
	}
	return t
}

// LabelValues lists the values label takes, sorted.
func (m Set) LabelValues(label string) []string {
	seen := map[string]bool{}
	var out []string
	for _, ss := range m {
		for _, s := range ss {
			if v := s.Labels[label]; v != "" && !seen[v] {
				seen[v] = true
				out = append(out, v)
			}
		}
	}
	sort.Strings(out)
	return out
}

// HistDelta subtracts two cumulative bucket sets; ok is false on a counter reset.
func HistDelta(newer, older map[float64]float64) (map[float64]float64, bool) {
	if newer == nil {
		return nil, false
	}
	out := make(map[float64]float64, len(newer))
	for le, v := range newer {
		d := v - older[le]
		if d < 0 {
			return nil, false
		}
		out[le] = d
	}
	return out, true
}

// Quantile estimates the q-quantile from cumulative buckets with linear
// interpolation (like PromQL histogram_quantile).
func Quantile(q float64, buckets map[float64]float64) (float64, bool) {
	if len(buckets) == 0 {
		return 0, false
	}
	les := make([]float64, 0, len(buckets))
	for le := range buckets {
		les = append(les, le)
	}
	sort.Float64s(les)
	total := buckets[les[len(les)-1]]
	if total <= 0 {
		return 0, false
	}
	rank := q * total
	prevLe, prevCum := 0.0, 0.0
	for _, le := range les {
		cum := buckets[le]
		if cum >= rank {
			if math.IsInf(le, 1) {
				return prevLe, true
			}
			if cum == prevCum {
				return le, true
			}
			return prevLe + (le-prevLe)*(rank-prevCum)/(cum-prevCum), true
		}
		prevLe, prevCum = le, cum
	}
	return prevLe, true
}
