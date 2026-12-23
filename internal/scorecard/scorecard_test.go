package scorecard

import (
	"fmt"
	"strings"
	"testing"
)

func TestTemplateRoute(t *testing.T) {
	cases := []struct {
		method, path, want string
	}{
		{"GET", "/invoices/123", "GET /invoices/:id"},
		{"get", "/health", "GET /health"},
		{"GET", "/orders/550e8400-e29b-41d4-a716-446655440000/items", "GET /orders/:id/items"},
		{"GET", "/invoices/123", "GET /invoices/:id"},
		{"POST", "/v1/users", "POST /v1/users"},
	}
	for _, tc := range cases {
		if got := TemplateRoute(tc.method, tc.path); got != tc.want {
			t.Errorf("TemplateRoute(%s,%s) = %q, want %q", tc.method, tc.path, got, tc.want)
		}
	}
}

func TestBuildCounts(t *testing.T) {
	jsonl := `
{"method":"GET","path":"/invoices/1","primary_latency_ms":5,"shadow_latency_ms":6,"mismatches":[],"emitted_at":"2026-01-01T00:00:00Z"}
{"method":"GET","path":"/invoices/2","primary_latency_ms":5,"shadow_latency_ms":6,"mismatches":[],"emitted_at":"2026-01-01T00:00:01Z"}
{"method":"GET","path":"/invoices/3","primary_latency_ms":5,"shadow_latency_ms":9,"mismatches":[{"path":"$.total","kind":"value_diff"}],"emitted_at":"2026-01-01T00:00:02Z"}
{"method":"GET","path":"/health","primary_latency_ms":1,"shadow_latency_ms":1,"mismatches":[],"emitted_at":"2026-01-01T00:00:03Z"}
`
	sc, err := Build(strings.NewReader(jsonl))
	if err != nil {
		t.Fatal(err)
	}
	if sc.Total != 4 || sc.Dirty != 1 {
		t.Fatalf("total=%d dirty=%d", sc.Total, sc.Dirty)
	}
	var inv *RouteStats
	for i := range sc.Routes {
		if sc.Routes[i].Route == "GET /invoices/:id" {
			inv = &sc.Routes[i]
		}
	}
	if inv == nil {
		t.Fatalf("missing invoice route: %+v", sc.Routes)
	}
	if inv.Samples != 3 || inv.Matched != 2 || inv.Mismatched != 1 {
		t.Fatalf("inv = %+v", inv)
	}
	if inv.MismatchRate < 0.33 || inv.MismatchRate > 0.34 {
		t.Errorf("rate = %v", inv.MismatchRate)
	}
	if len(inv.TopMismatchPaths) == 0 || inv.TopMismatchPaths[0] != "$.total" {
		t.Errorf("top paths = %v", inv.TopMismatchPaths)
	}
	md := sc.Markdown()
	if !strings.Contains(md, "GET /invoices/:id") {
		t.Errorf("markdown missing route:\n%s", md)
	}
}

func TestP95(t *testing.T) {
	var ds []int64
	for i := 1; i <= 100; i++ {
		ds = append(ds, int64(i))
	}
	if got := p95(ds); got < 95 || got > 100 {
		t.Errorf("p95 = %d", got)
	}
}

// Lines the proxy can legally emit (mismatch values up to the body caps)
// exceed the old 4MB scanner buffer; Build must not abort on them.
func TestBuildOversizedLine(t *testing.T) {
	big := strings.Repeat("y", 5<<20)
	line := fmt.Sprintf(`{"method":"GET","path":"/blob","primary_latency_ms":1,"shadow_latency_ms":1,"latency_delta_ms":0,"mismatches":[{"path":"$.b","kind":"value_diff","primary_val":%q,"shadow_val":%q}]}`, big, big)
	s, err := Build(strings.NewReader(line + "\n"))
	if err != nil {
		t.Fatalf("oversized JSONL line must parse: %v", err)
	}
	if len(s.Routes) != 1 || s.Routes[0].Samples != 1 {
		t.Fatalf("routes = %+v, want 1 sample", s.Routes)
	}
}

// A torn final line (crash mid-write) must not brick the corpus; interior
// corruption still fails closed.
func TestBuildSkipsTornFinalLine(t *testing.T) {
	good := `{"method":"GET","path":"/a","mismatches":[]}` + "\n"
	s, err := Build(strings.NewReader(good + `{"method":"GET","path":"`)) // torn
	if err != nil {
		t.Fatalf("torn final line must be skipped: %v", err)
	}
	if len(s.Routes) != 1 || s.Routes[0].Samples != 1 {
		t.Fatalf("routes = %+v", s.Routes)
	}
	// Interior corruption fails.
	bad := "not-json\n" + good
	if _, err := Build(strings.NewReader(bad)); err == nil {
		t.Fatal("interior corruption must fail")
	}
}

// Per-route pathCounts must stay capped even with unbounded dynamic keys.
func TestPathCountsCardinalityCap(t *testing.T) {
	var b strings.Builder
	for r := 0; r < 3; r++ {
		b.WriteString(`{"method":"GET","path":"/x","mismatches":[`)
		for i := 0; i < maxPathCountsPerRoute+50; i++ {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, `{"path":"$.dyn.k%d","kind":"value_diff","primary_val":1,"shadow_val":2}`, i)
		}
		b.WriteString("]}\n")
	}
	s, err := Build(strings.NewReader(b.String()))
	if err != nil {
		t.Fatalf("pathCounts cap must not error: %v", err)
	}
	if len(s.Routes) != 1 || s.Routes[0].Mismatched != 3 {
		t.Fatalf("routes = %+v", s.Routes)
	}
	if len(s.Routes[0].TopMismatchPaths) > 3 {
		t.Fatalf("top paths = %d, want <= 3", len(s.Routes[0].TopMismatchPaths))
	}
}
