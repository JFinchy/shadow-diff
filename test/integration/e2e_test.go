// Package integration runs a full proxy → JSONL → denoise pipeline against
// local mock billing servers (100% offline).
package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
	"github.com/your-org/shadow-diff/internal/denoise"
	"github.com/your-org/shadow-diff/internal/proxy"
)

// TestProxyToDenoiseEndToEnd drives live GET traffic through the sidecar,
// collects mismatch JSONL, and asserts denoise emits timestamp + UUID rules.
func TestProxyToDenoiseEndToEnd(t *testing.T) {
	// Legacy primary: stable ids, noisy timestamps/trace ids differ per response.
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, fmt.Sprintf(`{
			"invoice": {"id": "inv-1", "total": 42.5, "updated_at": "2024-06-01T12:00:00Z"},
			"meta": {"trace_id": "11111111-2222-4333-8444-555555555555"},
			"line_items": [{"sku": "SKU-A", "qty": 1}, {"sku": "SKU-B", "qty": 2}]
		}`))
	}))
	defer primary.Close()

	// Modern shadow: same totals/skus, different timestamps/trace, unsorted line items.
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, fmt.Sprintf(`{
			"invoice": {"id": "inv-1", "total": 42.5, "updated_at": "2024-06-01T12:00:05Z"},
			"meta": {"trace_id": "99999999-8888-4777-8666-555555555555"},
			"line_items": [{"sku": "SKU-B", "qty": 2}, {"sku": "SKU-A", "qty": 1}]
		}`))
	}))
	defer shadow.Close()

	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "mismatches.jsonl")

	cfg := &config.Config{
		Listen:     ":0",
		PrimaryURL: primary.URL,
		ShadowURL:  shadow.URL,
		Safety: config.Safety{
			SampleRate:          1.0,
			ShadowTimeoutMS:     1000,
			MaxBodyBytes:        64 * 1024,
			MaxConcurrentShadow: 8,
		},
		Diff: config.Diff{
			FloatTolerance: 0.001,
			IgnorePaths:    nil,
			SortBy:         nil,
			PIIPaths:       []string{"$.customer.email"},
		},
		Output: config.Output{JSONLPath: jsonlPath},
	}

	srv, err := proxy.New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	// Drive enough traffic for denoise min-count thresholds (≥3 per path).
	const n = 5
	for i := 0; i < n; i++ {
		resp, err := http.Get(proxySrv.URL + "/invoices/inv-1")
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("status = %d body=%s", resp.StatusCode, body)
		}
		var parsed map[string]any
		if err := json.Unmarshal(body, &parsed); err != nil {
			t.Fatalf("primary body not JSON: %v", err)
		}
	}

	// Wait for async shadow diffs to flush JSONL.
	var data []byte
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, err = os.ReadFile(jsonlPath)
		if err == nil && len(data) > 0 {
			// Ensure workers finished writing all lines.
			if lines := countLines(data); lines >= n {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if len(data) == 0 {
		t.Fatal("expected mismatch JSONL output")
	}
	if lines := countLines(data); lines < n {
		t.Fatalf("JSONL lines = %d, want >= %d", lines, n)
	}

	// Denoise the collected log.
	res, err := denoise.Analyze(strings.NewReader(string(data)), 0.80, 3)
	if err != nil {
		t.Fatalf("denoise: %v", err)
	}
	yamlOut := res.YAML()
	t.Logf("denoise output:\n%s", yamlOut)

	if !strings.Contains(yamlOut, `"$."`) && !strings.Contains(yamlOut, "ignore_paths") {
		t.Fatalf("expected ignore_paths rules:\n%s", yamlOut)
	}
	if !strings.Contains(yamlOut, "updated_at") {
		t.Fatalf("expected timestamp rule for updated_at:\n%s", yamlOut)
	}
	if !strings.Contains(yamlOut, "trace_id") {
		t.Fatalf("expected UUID rule for trace_id:\n%s", yamlOut)
	}
	// Order-only noise on line_items → sort_by sku.
	if !strings.Contains(yamlOut, "sort_by") || !strings.Contains(yamlOut, "line_items") {
		t.Fatalf("expected sort_by for line_items:\n%s", yamlOut)
	}
	// total matched → should NOT be ignored.
	if strings.Contains(yamlOut, `"$.invoice.total"`) {
		t.Fatalf("total is a real diff, not noise:\n%s", yamlOut)
	}
}

func countLines(b []byte) int {
	return strings.Count(string(b), "\n")
}
