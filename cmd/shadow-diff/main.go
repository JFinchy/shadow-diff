// Command shadow-diff is a safe sidecar reverse proxy for dual-source-of-truth API migrations.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
	"github.com/your-org/shadow-diff/internal/denoise"
	"github.com/your-org/shadow-diff/internal/gate"
	"github.com/your-org/shadow-diff/internal/proxy"
	"github.com/your-org/shadow-diff/internal/scorecard"
)

const (
	exitOK     = 0
	exitError  = 1
	exitConfig = 2
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		usage()
		return exitConfig
	}

	switch args[0] {
	case "proxy":
		return runProxy(args[1:])
	case "denoise":
		return runDenoise(args[1:])
	case "scorecard":
		return runScorecard(args[1:])
	case "gate":
		return runGate(args[1:])
	case "version":
		fmt.Println("shadow-diff v0.1.0")
		return exitOK
	case "-h", "--help", "help":
		usage()
		return exitOK
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", args[0])
		usage()
		return exitConfig
	}
}

func runProxy(args []string) int {
	fs := flag.NewFlagSet("proxy", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	configPath := fs.String("config", "shadow.yaml", "path to YAML config file")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitConfig
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return exitConfig
	}

	if err := serve(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "proxy error: %v\n", err)
		return exitError
	}
	return exitOK
}

func runDenoise(args []string) int {
	fs := flag.NewFlagSet("denoise", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	minRatio := fs.Float64("min-ratio", denoise.DefaultMinRatio, "minimum noise ratio to emit a rule")
	minCount := fs.Int("min-count", denoise.DefaultMinCount, "minimum observations at a path to emit a rule")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitConfig
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: shadow-diff denoise <mismatches.jsonl>")
		return exitConfig
	}
	res, err := denoise.AnalyzeFile(fs.Arg(0), *minRatio, *minCount)
	if err != nil {
		fmt.Fprintf(os.Stderr, "denoise error: %v\n", err)
		return exitError
	}
	fmt.Print(res.YAML())
	return exitOK
}

func runScorecard(args []string) int {
	fs := flag.NewFlagSet("scorecard", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	outPath := fs.String("out", "", "optional path to write JSON scorecard")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitConfig
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: shadow-diff scorecard [-out scorecard.json] <mismatches.jsonl>")
		return exitConfig
	}
	sc, err := scorecard.BuildFile(fs.Arg(0))
	if err != nil {
		fmt.Fprintf(os.Stderr, "scorecard error: %v\n", err)
		return exitError
	}
	if *outPath != "" {
		if err := sc.WriteJSON(*outPath); err != nil {
			fmt.Fprintf(os.Stderr, "scorecard write error: %v\n", err)
			return exitError
		}
	}
	fmt.Print(sc.Markdown())
	return exitOK
}

func runGate(args []string) int {
	fs := flag.NewFlagSet("gate", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	minSamples := fs.Int("min-samples", 50, "minimum samples per route")
	maxRate := fs.Float64("max-mismatch-rate", 0, "maximum allowed mismatch rate [0,1]")
	routesCSV := fs.String("routes", "", "comma-separated route templates to evaluate")
	requireAll := fs.Bool("require-all-routes", false, "fail when a listed route has no samples")
	jsonOut := fs.Bool("json", false, "print machine-readable result JSON")
	since := fs.Duration("since", 0, "ignore samples older than this duration (e.g. 24h)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitConfig
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: shadow-diff gate <mismatches.jsonl>")
		return exitConfig
	}
	sc, err := scorecard.BuildFile(fs.Arg(0))
	if err != nil {
		fmt.Fprintf(os.Stderr, "gate error: %v\n", err)
		return exitError
	}
	var routeList []string
	if *routesCSV != "" {
		for _, r := range strings.Split(*routesCSV, ",") {
			if r = strings.TrimSpace(r); r != "" {
				routeList = append(routeList, r)
			}
		}
	}
	var sinceTime time.Time
	if *since > 0 {
		sinceTime = time.Now().Add(-*since)
	}
	res := gate.Evaluate(sc, gate.Options{
		MinSamples:       *minSamples,
		MaxMismatchRate:  *maxRate,
		Routes:           routeList,
		RequireAllRoutes: *requireAll,
		Since:            sinceTime,
	})
	if *jsonOut {
		b, _ := json.Marshal(res)
		fmt.Println(string(b))
	} else if res.Ready {
		fmt.Fprintln(os.Stderr, "GATE READY")
	} else {
		fmt.Fprintln(os.Stderr, "GATE NOT READY:")
		for _, r := range res.Reasons {
			fmt.Fprintf(os.Stderr, "  - %s\n", r)
		}
	}
	if res.Ready {
		return exitOK
	}
	return exitError
}

func serve(cfg *config.Config) error {
	srv, err := proxy.New(cfg, slog.Default())
	if err != nil {
		return err
	}
	// Safety net: Close is idempotent and flushes output.scorecard_path;
	// the SIGINT/SIGTERM path below calls it explicitly to surface errors.
	defer func() { _ = srv.Close() }()

	httpSrv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Install the signal handler before the listener starts so a signal can
	// never hit the default terminate action while serve is running.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	errCh := make(chan error, 1)
	go func() { errCh <- httpSrv.ListenAndServe() }()

	fmt.Fprintf(os.Stderr, "shadow-diff proxy listening on %s → primary=%s shadow=%s\n",
		cfg.Listen, cfg.PrimaryURL, cfg.ShadowURL)

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case sig := <-sigCh:
		fmt.Fprintf(os.Stderr, "received %v; shutting down (scorecard will be flushed)\n", sig)
		// Drain in-flight requests, then Close so shadow workers finish and
		// the scorecard persists — a failed flush must exit non-zero.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(os.Stderr, "shutdown: %v\n", err)
			_ = httpSrv.Close()
		}
		return srv.Close()
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `shadow-diff — safe shadow reverse proxy for API migrations

Usage:
  shadow-diff proxy     --config shadow.yaml   Run the sidecar reverse proxy
  shadow-diff denoise   <mismatches.jsonl>    Cluster noisy mismatches into YAML rules
  shadow-diff scorecard <mismatches.jsonl>    Per-route readiness report
  shadow-diff gate      <mismatches.jsonl>    Cutover gate (0 ready, 1 not ready)
  shadow-diff version                         Print version

Exit codes:
  0  success / gate ready
  1  runtime error / gate not ready
  2  invalid config or usage
`)
}
