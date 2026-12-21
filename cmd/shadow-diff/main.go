// Command shadow-diff is a safe sidecar reverse proxy for dual-source-of-truth API migrations.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
	"github.com/your-org/shadow-diff/internal/denoise"
	"github.com/your-org/shadow-diff/internal/proxy"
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

func serve(cfg *config.Config) error {
	srv, err := proxy.New(cfg, slog.Default())
	if err != nil {
		return err
	}
	defer srv.Close()

	httpSrv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
	}
	fmt.Fprintf(os.Stderr, "shadow-diff proxy listening on %s → primary=%s shadow=%s\n",
		cfg.Listen, cfg.PrimaryURL, cfg.ShadowURL)
	err = httpSrv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func usage() {
	fmt.Fprint(os.Stderr, `shadow-diff — safe shadow reverse proxy for API migrations

Usage:
  shadow-diff proxy  --config shadow.yaml   Run the sidecar reverse proxy
  shadow-diff denoise <mismatches.jsonl>    Cluster noisy mismatches into YAML rules
  shadow-diff version                       Print version

Exit codes:
  0  success
  1  runtime error
  2  invalid config or usage
`)
}
