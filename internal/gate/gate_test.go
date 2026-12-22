package gate

import (
	"testing"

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
