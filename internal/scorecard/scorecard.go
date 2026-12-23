// Package scorecard aggregates shadow observations into per-route readiness.
package scorecard

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/your-org/shadow-diff/internal/telemetry"
)

// RouteStats is one collapsed route's readiness row.
type RouteStats struct {
	Route               string    `json:"route"`
	Samples             int       `json:"samples"`
	Matched             int       `json:"matched"`
	Mismatched          int       `json:"mismatched"`
	MismatchRate        float64   `json:"mismatch_rate"`
	PrimaryLatencyP95   int64     `json:"primary_latency_p95_ms"`
	ShadowLatencyP95    int64     `json:"shadow_latency_p95_ms"`
	LatencyDeltaP95     int64     `json:"p95_latency_delta_ms"`
	ShadowWriteAttempts int       `json:"shadow_write_attempts"`
	DryRunViolations    int       `json:"dry_run_violations"`
	LastSampleAt        time.Time `json:"last_sample_at"`
	TopMismatchPaths    []string  `json:"top_mismatch_paths,omitempty"`
}

// Scorecard is the full readiness report.
type Scorecard struct {
	GeneratedAt      time.Time    `json:"generated_at"`
	Routes           []RouteStats `json:"routes"`
	Total            int          `json:"total_samples"`
	Dirty            int          `json:"dirty_samples"`
	WriteAttempts    int          `json:"shadow_write_attempts"`
	DryRunViolations int          `json:"dry_run_violations"`
}

// maxPathCountsPerRoute caps distinct mismatch paths tracked per route for
// the top-3 report (consumer-side memory bound).
const maxPathCountsPerRoute = 1_000

// Observation is one JSONL line (subset used for scoring).
type Observation struct {
	Method           string    `json:"method"`
	Path             string    `json:"path"`
	PrimaryLatencyMS int64     `json:"primary_latency_ms"`
	ShadowLatencyMS  int64     `json:"shadow_latency_ms"`
	LatencyDeltaMS   int64     `json:"latency_delta_ms"`
	WriteAttempt     bool      `json:"write_attempt,omitempty"`
	DryRunViolation  bool      `json:"dry_run_violation,omitempty"`
	Mismatches       []any     `json:"mismatches"`
	EmittedAt        time.Time `json:"emitted_at"`
}

// Build reads JSONL from r and aggregates per route template.
// minSamples is not applied here — callers (gate) decide readiness thresholds.
func Build(r io.Reader) (*Scorecard, error) {
	byRoute := map[string]*routeAccum{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), telemetry.MaxJSONLLineBytes)
	lineNo := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		lineNo++
		var obs Observation
		if err := json.Unmarshal([]byte(line), &obs); err != nil {
			// Torn final line (crash/disk-full mid-write) is skipped with a
			// warning; interior corruption still fails closed.
			if telemetry.HasMoreNonEmpty(sc) {
				return nil, fmt.Errorf("line %d: %w", lineNo, err)
			}
			fmt.Fprintf(os.Stderr, "warning: skipping unparseable final JSONL line %d (torn write?)\n", lineNo)
			continue
		}
		route := TemplateRoute(obs.Method, obs.Path)
		acc := byRoute[route]
		if acc == nil {
			acc = &routeAccum{pathCounts: map[string]int{}}
			byRoute[route] = acc
		}
		acc.add(obs)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}

	out := &Scorecard{
		GeneratedAt: time.Now().UTC(),
		Routes:      make([]RouteStats, 0, len(byRoute)),
	}
	for route, acc := range byRoute {
		out.Total += acc.samples
		out.Dirty += acc.mismatched
		out.WriteAttempts += acc.writeAttempts
		out.DryRunViolations += acc.dryRunViolations
		out.Routes = append(out.Routes, acc.stats(route))
	}
	sort.Slice(out.Routes, func(i, j int) bool {
		return out.Routes[i].Route < out.Routes[j].Route
	})
	return out, nil
}

// BuildFile opens path and runs Build.
func BuildFile(path string) (*Scorecard, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Build(f)
}

// TemplateRoute collapses concrete paths into a route template:
//
//	/invoices/123      → GET /invoices/:id
//	/orders/ab-cd/items → GET /orders/:id/items
//	/health            → GET /health
//
// Pure numeric and UUID-like segments become :id.
func TemplateRoute(method, path string) string {
	m := strings.ToUpper(method)
	if m == "" {
		m = "GET"
	}
	segs := strings.Split(strings.Trim(path, "/"), "/")
	for i, s := range segs {
		if s == "" {
			continue
		}
		if isIDSegment(s) {
			segs[i] = ":id"
		}
	}
	return m + " /" + strings.Join(segs, "/")
}

func isIDSegment(s string) bool {
	if len(s) == 0 {
		return false
	}
	// All digits
	allDigit := true
	for _, c := range s {
		if c < '0' || c > '9' {
			allDigit = false
			break
		}
	}
	if allDigit {
		return true
	}
	// UUID-like: 8-4-4-4-12 hex with dashes
	if len(s) == 36 {
		hex, dash := 0, 0
		for i, c := range s {
			switch {
			case c >= '0' && c <= '9', c >= 'a' && c <= 'f', c >= 'A' && c <= 'F':
				hex++
			case c == '-' && (i == 8 || i == 13 || i == 18 || i == 23):
				dash++
			default:
				return false
			}
		}
		return hex == 32 && dash == 4
	}
	// Long opaque tokens (nanoid/slug style) ≥ 16 chars without spaces
	if len(s) >= 16 && !strings.ContainsAny(s, " \t") {
		// Avoid collapsing intentional path words like "verylongsegmentname"
		// only if mixed alphanumeric with no dots typical of ids — keep simple:
		// treat as id only if it has digits AND letters (likely opaque).
		hasDigit, hasAlpha := false, false
		for _, c := range s {
			if c >= '0' && c <= '9' {
				hasDigit = true
			}
			if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
				hasAlpha = true
			}
		}
		return hasDigit && hasAlpha
	}
	return false
}

type routeAccum struct {
	samples, matched, mismatched    int
	writeAttempts, dryRunViolations int
	primLats, shadowLats, deltaLats []int64
	last                            time.Time
	pathCounts                      map[string]int
}

func (a *routeAccum) add(obs Observation) {
	a.samples++
	switch {
	case obs.DryRunViolation:
		// A dry-run contract breach is a dirty observation even though no
		// shadow body was compared (the write was never dispatched).
		a.mismatched++
	case len(obs.Mismatches) == 0:
		a.matched++
	default:
		a.mismatched++
		for _, m := range obs.Mismatches {
			if mm, ok := m.(map[string]any); ok {
				if p, ok := mm["path"].(string); ok {
					// Cardinality cap: only the top-3 paths are reported, so
					// unbounded dynamic keys must not grow this map forever.
					if _, seen := a.pathCounts[p]; !seen && len(a.pathCounts) >= maxPathCountsPerRoute {
						continue
					}
					a.pathCounts[p]++
				}
			}
		}
	}
	if obs.WriteAttempt {
		a.writeAttempts++
	}
	if obs.DryRunViolation {
		a.dryRunViolations++
	}
	a.primLats = append(a.primLats, obs.PrimaryLatencyMS)
	a.shadowLats = append(a.shadowLats, obs.ShadowLatencyMS)
	a.deltaLats = append(a.deltaLats, obs.LatencyDeltaMS)
	if obs.EmittedAt.After(a.last) {
		a.last = obs.EmittedAt
	}
}

func (a *routeAccum) stats(route string) RouteStats {
	rate := 0.0
	if a.samples > 0 {
		rate = float64(a.mismatched) / float64(a.samples)
	}
	// Top 3 mismatch paths by frequency
	type kv struct {
		k string
		v int
	}
	var kvs []kv
	for k, v := range a.pathCounts {
		kvs = append(kvs, kv{k, v})
	}
	sort.Slice(kvs, func(i, j int) bool {
		if kvs[i].v != kvs[j].v {
			return kvs[i].v > kvs[j].v
		}
		return kvs[i].k < kvs[j].k
	})
	top := make([]string, 0, 3)
	for i := 0; i < len(kvs) && i < 3; i++ {
		top = append(top, kvs[i].k)
	}
	return RouteStats{
		Route:               route,
		Samples:             a.samples,
		Matched:             a.matched,
		Mismatched:          a.mismatched,
		MismatchRate:        rate,
		PrimaryLatencyP95:   p95(a.primLats),
		ShadowLatencyP95:    p95(a.shadowLats),
		LatencyDeltaP95:     p95(a.deltaLats),
		ShadowWriteAttempts: a.writeAttempts,
		DryRunViolations:    a.dryRunViolations,
		LastSampleAt:        a.last,
		TopMismatchPaths:    top,
	}
}

func p95(ds []int64) int64 {
	if len(ds) == 0 {
		return 0
	}
	cp := append([]int64(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	// nearest-rank: smallest index such that rank >= ceil(0.95*n)
	rank := (len(cp)*95 + 99) / 100 // ceil
	if rank < 1 {
		rank = 1
	}
	if rank > len(cp) {
		rank = len(cp)
	}
	return cp[rank-1]
}

// Markdown renders a human-readable table.
func (s *Scorecard) Markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Shadow readiness scorecard\n\n")
	fmt.Fprintf(&b, "Generated: %s · samples=%d dirty=%d routes=%d\n\n",
		s.GeneratedAt.Format(time.RFC3339), s.Total, s.Dirty, len(s.Routes))
	b.WriteString("| Route | Samples | Matched | Dirty | Rate | p95 Δms | Writes | Dry-run viol | Top paths |\n")
	b.WriteString("|-------|---------|---------|-------|------|---------|--------|--------------|----------|\n")
	for _, r := range s.Routes {
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %.1f%% | %d | %d | %d | %s |\n",
			r.Route, r.Samples, r.Matched, r.Mismatched, r.MismatchRate*100,
			r.LatencyDeltaP95, r.ShadowWriteAttempts, r.DryRunViolations,
			strings.Join(r.TopMismatchPaths, ", "))
	}
	return b.String()
}

// WriteJSON writes the scorecard as JSON to path (atomic-ish via temp+rename).
func (s *Scorecard) WriteJSON(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}
