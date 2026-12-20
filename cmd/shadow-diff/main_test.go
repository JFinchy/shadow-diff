package main

import (
	"os"
	"path/filepath"
	"testing"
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

// Valid-config serve() blocks on ListenAndServe; covered by proxy package tests.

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
