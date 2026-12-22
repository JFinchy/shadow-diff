package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
)

func TestRunUnknownCommand(t *testing.T) {
	if code := run([]string{"frobnicate"}); code != exitConfig {
		t.Errorf("run() = %d, want %d", code, exitConfig)
	}
}

func TestRunNoArgs(t *testing.T) {
	if code := run(nil); code != exitConfig {
		t.Errorf("run() = %d, want %d", code, exitConfig)
	}
}

func TestRunProxyInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.yaml")
	// Missing primary_url and shadow_url → validation failure → exit 2.
	if err := os.WriteFile(path, []byte("listen: \":9999\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code := run([]string{"proxy", "--config", path}); code != exitConfig {
		t.Errorf("run() = %d, want %d", code, exitConfig)
	}
}

func TestRunProxyMissingConfigFile(t *testing.T) {
	if code := run([]string{"proxy", "--config", "/nonexistent/shadow.yaml"}); code != exitConfig {
		t.Errorf("run() = %d, want %d", code, exitConfig)
	}
}

// Valid-config serve() behavior (blocking serve + SIGINT shutdown) is covered
// by TestServeGracefulShutdownWritesScorecard below.

func TestRunVersion(t *testing.T) {
	if code := run([]string{"version"}); code != exitOK {
		t.Errorf("run() = %d, want %d", code, exitOK)
	}
}

func TestRunDenoiseUsage(t *testing.T) {
	if code := run([]string{"denoise"}); code != exitConfig {
		t.Errorf("run() = %d, want %d", code, exitConfig)
	}
}

func TestRunDenoiseEndToEnd(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m.jsonl")
	// 3 timestamp noise lines (min-count default 3)
	body := ""
	for i := 0; i < 3; i++ {
		body += `{"mismatches":[{"path":"$.updated_at","kind":"value_diff","primary_val":"2024-01-01T00:00:00Z","shadow_val":"2024-01-01T00:00:01Z"}]}` + "\n"
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	// Capture stdout
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	code := run([]string{"denoise", path})
	w.Close()
	os.Stdout = old
	out := make([]byte, 4096)
	n, _ := r.Read(out)
	got := string(out[:n])
	if code != exitOK {
		t.Fatalf("exit = %d, want 0; out=%s", code, got)
	}
	if !strings.Contains(got, "ignore_paths") || !strings.Contains(got, "updated_at") {
		t.Fatalf("denoise output missing rules: %s", got)
	}
}

func TestRunScorecardAndGate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m.jsonl")

	// 50 clean on /invoices/:id, 1 dirty on /billing/:id, 50 clean on /billing/:id
	var b strings.Builder
	for i := 0; i < 50; i++ {
		b.WriteString(`{"method":"GET","path":"/invoices/1","primary_latency_ms":2,"shadow_latency_ms":2,"mismatches":[],"emitted_at":"2026-01-01T00:00:00Z"}` + "\n")
	}
	for i := 0; i < 50; i++ {
		m := `"mismatches":[]`
		if i == 0 {
			m = `"mismatches":[{"path":"$.x","kind":"value_diff"}]`
		}
		fmt.Fprintf(&b, `{"method":"GET","path":"/billing/9","primary_latency_ms":2,"shadow_latency_ms":2,%s,"emitted_at":"2026-01-01T00:00:00Z"}`+"\n", m)
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}

	// Scorecard exits 0 and prints table
	if code := run([]string{"scorecard", path}); code != exitOK {
		t.Errorf("scorecard exit = %d", code)
	}

	// Gate: dirty route fails (allowlist both routes, require samples)
	code := run([]string{
		"gate", "-min-samples", "50", "-routes", "GET /invoices/:id,GET /billing/:id", path,
	})
	if code != exitError {
		t.Errorf("gate with dirty route exit = %d, want %d", code, exitError)
	}

	// Gate: clean-only scope passes
	cleanPath := filepath.Join(dir, "clean.jsonl")
	var c strings.Builder
	for i := 0; i < 50; i++ {
		c.WriteString(`{"method":"GET","path":"/invoices/1","primary_latency_ms":1,"shadow_latency_ms":1,"mismatches":[],"emitted_at":"2026-01-01T00:00:00Z"}` + "\n")
	}
	if err := os.WriteFile(cleanPath, []byte(c.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	code = run([]string{"gate", "-min-samples", "50", "-routes", "GET /invoices/:id", cleanPath})
	if code != exitOK {
		t.Errorf("clean gate exit = %d, want 0", code)
	}
}

// serve() must shut down on SIGINT and flush output.scorecard_path via
// deferred srv.Close, instead of blocking forever in ListenAndServe.
func TestServeGracefulShutdownWritesScorecard(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer shadow.Close()

	// Reserve a port: http.Server gives no feedback for Addr ":0".
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	dir := t.TempDir()
	cfg := &config.Config{
		Listen:     addr,
		PrimaryURL: primary.URL,
		ShadowURL:  shadow.URL,
		Safety: config.Safety{
			SampleRate:          1.0,
			ShadowTimeoutMS:     500,
			MaxBodyBytes:        512 * 1024,
			MaxConcurrentShadow: 4,
		},
		Output: config.Output{
			JSONLPath:     filepath.Join(dir, "m.jsonl"),
			ScorecardPath: filepath.Join(dir, "scorecard.json"),
			TraceHeader:   config.DefaultTraceHeader,
		},
	}

	done := make(chan error, 1)
	go func() { done <- serve(cfg) }()

	// serve installs its signal handler before ListenAndServe starts, so once
	// the port accepts connections a SIGINT is guaranteed to be caught.
	deadline := time.Now().Add(3 * time.Second)
	for {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("serve never started listening")
		}
		time.Sleep(20 * time.Millisecond)
	}

	resp, err := http.Get("http://" + addr + "/x")
	if err != nil {
		t.Fatalf("request through proxy: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned error after SIGINT: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not shut down on SIGINT")
	}

	data, err := os.ReadFile(cfg.Output.ScorecardPath)
	if err != nil {
		t.Fatalf("scorecard not written on shutdown: %v", err)
	}
	var sc struct {
		Total int `json:"total_samples"`
	}
	if err := json.Unmarshal(data, &sc); err != nil {
		t.Fatalf("scorecard JSON invalid: %v", err)
	}
	if sc.Total < 1 {
		t.Fatalf("scorecard total_samples = %d, want >= 1", sc.Total)
	}
}
