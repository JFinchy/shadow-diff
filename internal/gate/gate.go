// Package gate evaluates a scorecard against cutover thresholds.
package gate

import (
	"fmt"
	"strings"

	"github.com/your-org/shadow-diff/internal/scorecard"
)

// Exit codes for the gate command.
const (
	ExitReady    = 0
	ExitNotReady = 1
	ExitUsage    = 2
)

// Options are cutover thresholds.
type Options struct {
	MinSamples       int      // default 50
	MaxMismatchRate  float64  // default 0
	Routes           []string // optional allowlist of route templates
	RequireAllRoutes bool     // fail if any listed route is unseen
	ExpectedRoutes   []string // routes that must appear when RequireAllRoutes
}

// Result is the gate decision.
type Result struct {
	Ready   bool     `json:"ready"`
	Reasons []string `json:"reasons,omitempty"`
	Failing []string `json:"failing_routes,omitempty"`
}

// Evaluate applies opts to sc and returns a decision.
func Evaluate(sc *scorecard.Scorecard, opts Options) Result {
	if opts.MinSamples <= 0 {
		opts.MinSamples = 50
	}
	// MaxMismatchRate < 0 is invalid — treat as 0 (fail closed on any dirty).
	if opts.MaxMismatchRate < 0 {
		opts.MaxMismatchRate = 0
	}

	var res Result
	res.Ready = true

	byRoute := map[string]scorecard.RouteStats{}
	for _, r := range sc.Routes {
		byRoute[r.Route] = r
	}

	// Filter to allowlist if provided.
	scope := sc.Routes
	if len(opts.Routes) > 0 {
		scope = nil
		for _, want := range opts.Routes {
			want = strings.TrimSpace(want)
			if r, ok := byRoute[want]; ok {
				scope = append(scope, r)
			} else if opts.RequireAllRoutes {
				res.Ready = false
				res.Reasons = append(res.Reasons, fmt.Sprintf("route %q unseen (required)", want))
				res.Failing = append(res.Failing, want)
			}
		}
	}

	if len(scope) == 0 && res.Ready {
		res.Ready = false
		res.Reasons = append(res.Reasons, "no routes in scope (insufficient data)")
	}

	for _, r := range scope {
		if r.DryRunViolations > 0 {
			res.Ready = false
			msg := fmt.Sprintf("%s: %d dry_run_violations (contract broken)", r.Route, r.DryRunViolations)
			res.Reasons = append(res.Reasons, msg)
			res.Failing = append(res.Failing, r.Route)
			continue
		}
		if r.Samples < opts.MinSamples {
			res.Ready = false
			msg := fmt.Sprintf("%s: samples %d < min %d", r.Route, r.Samples, opts.MinSamples)
			res.Reasons = append(res.Reasons, msg)
			res.Failing = append(res.Failing, r.Route)
			continue
		}
		if r.MismatchRate > opts.MaxMismatchRate+1e-12 {
			res.Ready = false
			msg := fmt.Sprintf("%s: mismatch_rate %.4f > max %.4f (dirty=%d)",
				r.Route, r.MismatchRate, opts.MaxMismatchRate, r.Mismatched)
			res.Reasons = append(res.Reasons, msg)
			res.Failing = append(res.Failing, r.Route)
		}
	}

	return res
}
