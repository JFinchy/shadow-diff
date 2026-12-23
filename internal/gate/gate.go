// Package gate evaluates a scorecard against cutover thresholds.
package gate

import (
	"fmt"
	"math"
	"strings"
	"time"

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
	// Since, when non-zero, drops samples older than this cutoff (staleness).
	Since time.Time
}

// routeMatchesWant matches a scorecard route key against a user want string.
func routeMatchesWant(route, want string) bool {
	if route == want {
		return true
	}
	// Bare path ("/invoices", "/invoices/:id") matches the path portion of
	// "METHOD /template" keys, but only at segment boundaries: "/inv" must
	// not match "/invoices" and "/billing" must not match "/rebilling".
	if !strings.HasPrefix(want, "/") {
		return false
	}
	path := route
	if i := strings.IndexByte(route, ' '); i >= 0 {
		path = route[i+1:]
	}
	if path == want {
		return true
	}
	// Suffix at a segment boundary (mounted paths): want starts with "/", so
	// a suffix match already implies the boundary.
	if strings.HasSuffix(path, want) {
		return true
	}
	// Prefix at a segment boundary: "/invoices" matches "/invoices/:id".
	return strings.HasPrefix(path, want) && (len(path) == len(want) || path[len(want)] == '/')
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
	// MaxMismatchRate < 0 or NaN is invalid — treat as 0 (fail closed on any
	// dirty; NaN would otherwise make every rate comparison false).
	if math.IsNaN(opts.MaxMismatchRate) || opts.MaxMismatchRate < 0 {
		opts.MaxMismatchRate = 0
	}

	var res Result
	res.Ready = true

	byRoute := map[string]scorecard.RouteStats{}
	for _, r := range sc.Routes {
		byRoute[r.Route] = r
	}

	// Filter to allowlist if provided. Accepts full "METHOD /template" keys
	// or bare path templates ("/invoices", "/invoices/:id") matched by suffix.
	scope := sc.Routes
	if len(opts.Routes) > 0 {
		scope = nil
		for _, want := range opts.Routes {
			want = strings.TrimSpace(want)
			matched := false
			for _, r := range sc.Routes {
				if routeMatchesWant(r.Route, want) {
					scope = append(scope, r)
					matched = true
				}
			}
			if !matched && opts.RequireAllRoutes {
				res.Ready = false
				res.Reasons = append(res.Reasons, fmt.Sprintf("route %q unseen (required)", want))
				res.Failing = append(res.Failing, want)
			}
		}
	}

	if !opts.Since.IsZero() {
		var filtered, stale []scorecard.RouteStats
		for _, r := range scope {
			switch {
			case r.LastSampleAt.IsZero():
				// Unknown age (foreign/legacy JSONL without emitted_at):
				// cannot prove freshness — fail closed as stale.
				stale = append(stale, r)
			case r.LastSampleAt.Before(opts.Since):
				stale = append(stale, r)
			default:
				filtered = append(filtered, r)
			}
		}
		// Routes in scope with only stale data must fail as insufficient
		// data — silently dropping them would let the gate pass with zero
		// fresh samples for a required route.
		for _, r := range stale {
			res.Ready = false
			var msg string
			if r.LastSampleAt.IsZero() {
				msg = fmt.Sprintf("%s: last_sample_at unknown (cannot prove freshness with -since)", r.Route)
			} else {
				msg = fmt.Sprintf("%s: no samples since %s (stale)", r.Route, opts.Since.Format(time.RFC3339))
			}
			res.Reasons = append(res.Reasons, msg)
			res.Failing = append(res.Failing, r.Route)
		}
		scope = filtered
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
