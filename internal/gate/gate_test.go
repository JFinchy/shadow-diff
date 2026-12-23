package gate

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/your-org/shadow-diff/internal/scorecard"
)

func sc(routes ...scorecard.RouteStats) *scorecard.Scorecard {
	return &scorecard.Scorecard{Routes: routes}
}

func TestGateReadyWhenCleanAndSampled(t *testing.T) {
	s := sc(scorecard.RouteStats{
		Route: "GET /invoices/:id", Samples: 50, Matched: 50, Mismatched: 0,
	})
	res := Evaluate(s, Options{MinSamples: 50, MaxMismatchRate: 0})
	if !res.Ready {
		t.Fatalf("not ready: %v", res.Reasons)
	}
}

func TestGateFailsDirtyRoute(t *testing.T) {
	s := sc(
		scorecard.RouteStats{Route: "GET /clean", Samples: 50, Matched: 50},
		scorecard.RouteStats{Route: "GET /dirty", Samples: 50, Matched: 49, Mismatched: 1, MismatchRate: 0.02},
	)
	res := Evaluate(s, Options{MinSamples: 50, MaxMismatchRate: 0})
	if res.Ready {
		t.Fatal("expected not ready")
	}
	if len(res.Failing) != 1 || res.Failing[0] != "GET /dirty" {
		t.Fatalf("failing = %v", res.Failing)
	}
}

func TestGateFailsUnderSampled(t *testing.T) {
	s := sc(scorecard.RouteStats{Route: "GET /cold", Samples: 3, Matched: 3})
	res := Evaluate(s, Options{MinSamples: 50})
	if res.Ready {
		t.Fatal("cold route must fail")
	}
}

func TestGateAllowlistAndRequireAll(t *testing.T) {
	s := sc(scorecard.RouteStats{Route: "GET /invoices/:id", Samples: 100, Matched: 100})
	// Allowlist of seen route → ready
	res := Evaluate(s, Options{
		MinSamples: 50,
		Routes:     []string{"GET /invoices/:id"},
	})
	if !res.Ready {
		t.Fatalf("allowlist ready failed: %v", res.Reasons)
	}
	// Require unseen route → fail
	res = Evaluate(s, Options{
		MinSamples:       50,
		Routes:           []string{"GET /invoices/:id", "GET /billing/:id"},
		RequireAllRoutes: true,
	})
	if res.Ready {
		t.Fatal("unseen required route must fail")
	}
}

func TestGateEmptyScopeFails(t *testing.T) {
	res := Evaluate(sc(), Options{})
	if res.Ready {
		t.Fatal("empty scorecard must not be ready")
	}
}

func TestGateFailsDryRunViolation(t *testing.T) {
	s := sc(scorecard.RouteStats{
		Route: "POST /pay/:id", Samples: 100, Matched: 100,
		ShadowWriteAttempts: 5, DryRunViolations: 1,
	})
	res := Evaluate(s, Options{MinSamples: 50, MaxMismatchRate: 0})
	if res.Ready {
		t.Fatal("dry_run_violation must fail gate")
	}
}

func TestRouteMatchesBarePath(t *testing.T) {
	s := sc(scorecard.RouteStats{Route: "GET /invoices/:id", Samples: 100, Matched: 100})
	res := Evaluate(s, Options{MinSamples: 50, Routes: []string{"/invoices"}})
	if !res.Ready {
		t.Fatalf("bare path /invoices should match GET /invoices/:id: %v", res.Reasons)
	}
}

func TestGateSinceFailsStaleRoute(t *testing.T) {
	now := time.Now()
	s := sc(scorecard.RouteStats{
		Route: "GET /invoices/:id", Samples: 100, Matched: 100,
		LastSampleAt: now.Add(-48 * time.Hour),
	})
	res := Evaluate(s, Options{
		MinSamples: 50, MaxMismatchRate: 0, Since: now.Add(-24 * time.Hour),
	})
	if res.Ready {
		t.Fatal("route with only stale samples must fail -since")
	}
	found := false
	for _, r := range res.Reasons {
		if strings.Contains(r, "stale") {
			found = true
		}
	}
	if !found {
		t.Fatalf("reasons = %v, want stale reason", res.Reasons)
	}
}

func TestGateSincePassesFreshRoute(t *testing.T) {
	now := time.Now()
	s := sc(scorecard.RouteStats{
		Route: "GET /invoices/:id", Samples: 100, Matched: 100,
		LastSampleAt: now.Add(-time.Hour),
	})
	res := Evaluate(s, Options{
		MinSamples: 50, MaxMismatchRate: 0, Since: now.Add(-24 * time.Hour),
	})
	if !res.Ready {
		t.Fatalf("fresh route should be ready: %v", res.Reasons)
	}
}

// The fail-open hole: a fresh route must not mask an in-scope stale route
// that -since silently dropped after the require-all check.
func TestGateSinceDoesNotDropStaleRouteBesideFreshOne(t *testing.T) {
	now := time.Now()
	s := sc(
		scorecard.RouteStats{Route: "GET /fresh", Samples: 100, Matched: 100, LastSampleAt: now.Add(-time.Hour)},
		scorecard.RouteStats{Route: "GET /stale", Samples: 100, Matched: 100, LastSampleAt: now.Add(-72 * time.Hour)},
	)
	res := Evaluate(s, Options{
		MinSamples: 50, MaxMismatchRate: 0, Since: now.Add(-24 * time.Hour),
	})
	if res.Ready {
		t.Fatal("stale in-scope route must not be silently dropped by -since")
	}
	if len(res.Failing) != 1 || res.Failing[0] != "GET /stale" {
		t.Fatalf("failing = %v, want [GET /stale]", res.Failing)
	}
}

// Foreign/legacy JSONL without emitted_at cannot prove freshness: with -since
// set, a zero LastSampleAt must fail closed, not pass as fresh.
func TestGateSinceFailsUnknownLastSampleAt(t *testing.T) {
	s := sc(scorecard.RouteStats{
		Route: "GET /legacy", Samples: 100, Matched: 100,
		LastSampleAt: time.Time{}, // zero
	})
	res := Evaluate(s, Options{
		MinSamples: 50, MaxMismatchRate: 0, Since: time.Now().Add(-24 * time.Hour),
	})
	if res.Ready {
		t.Fatal("unknown last_sample_at must fail when -since is set")
	}
	found := false
	for _, r := range res.Reasons {
		if strings.Contains(r, "last_sample_at unknown") {
			found = true
		}
	}
	if !found {
		t.Fatalf("reasons = %v, want last_sample_at unknown", res.Reasons)
	}
}

// Bare-path wants must match only at segment boundaries.
func TestRouteMatchesWantSegmentBoundaries(t *testing.T) {
	cases := []struct {
		route, wantPath string
		expect          bool
	}{
		{"GET /invoices/:id", "/invoices", true},
		{"GET /invoices/:id", "/invoices/:id", true},
		{"GET /api/invoices", "/invoices", true}, // suffix at boundary
		{"GET /invoices", "/inv", false},         // partial segment
		{"GET /rebilling", "/billing", false},    // suffix inside segment
		{"GET /invoices", "/invoices", true},
		{"GET /billing", "/billing", true},
	}
	for _, c := range cases {
		if got := routeMatchesWant(c.route, c.wantPath); got != c.expect {
			t.Errorf("routeMatchesWant(%q, %q) = %v, want %v", c.route, c.wantPath, got, c.expect)
		}
	}
}

// NaN max-mismatch-rate must clamp to 0 (fail closed): without the clamp,
// `rate > NaN` is always false and a dirty route would pass.
func TestGateNaNMaxMismatchRateFailsClosed(t *testing.T) {
	s := sc(scorecard.RouteStats{
		Route: "GET /dirty", Samples: 50, Matched: 49, Mismatched: 1, MismatchRate: 0.02,
	})
	res := Evaluate(s, Options{MinSamples: 50, MaxMismatchRate: math.NaN()})
	if res.Ready {
		t.Fatal("NaN max-mismatch-rate must not bypass the mismatch check")
	}
}
