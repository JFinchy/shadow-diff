package denoise

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// buildFixture writes 100 noisy mismatch records and returns the file path.
//
// Composition:
//   - 40× RFC3339 timestamp at $.invoice.updated_at
//   - 40× UUIDv4 at $.meta.trace_id
//   - 20× unsorted line_items at $.line_items (sku key)
func buildFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "mismatches.jsonl")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	write := func(m map[string]any) {
		rec := map[string]any{
			"request_id": "r",
			"method":     "GET",
			"path":       "/invoices/1",
			"mismatches": []any{m},
		}
		b, _ := json.Marshal(rec)
		fmt.Fprintln(f, string(b))
	}

	// 40 timestamp mismatches
	for i := 0; i < 40; i++ {
		write(map[string]any{
			"path":        "$.invoice.updated_at",
			"kind":        "value_diff",
			"primary_val": fmt.Sprintf("2024-06-%02dT%02d:%02d:00Z", (i%28)+1, i%24, i%60),
			"shadow_val":  fmt.Sprintf("2024-06-%02dT%02d:%02d:01Z", (i%28)+1, i%24, i%60),
		})
	}
	// 40 UUID mismatches
	for i := 0; i < 40; i++ {
		write(map[string]any{
			"path":        "$.meta.trace_id",
			"kind":        "value_diff",
			"primary_val": fmt.Sprintf("aaaaaaaa-bbbb-4ccc-8ddd-%012x", i),
			"shadow_val":  fmt.Sprintf("aaaaaaaa-bbbb-4ccc-8ddd-%012x", i+1000),
		})
	}
	// 20 array-order observations: two-element permutation of line items
	for i := 0; i < 20; i++ {
		a := map[string]any{"sku": "SKU-A", "qty": float64(1)}
		b := map[string]any{"sku": "SKU-B", "qty": float64(2)}
		// Alternate which index holds which item so both indices show value_diff.
		var p0, p1, s0, s1 any
		if i%2 == 0 {
			p0, p1, s0, s1 = a, b, b, a
		} else {
			p0, p1, s0, s1 = b, a, a, b
		}
		write(map[string]any{
			"path":        "$.line_items[0]",
			"kind":        "value_diff",
			"primary_val": p0,
			"shadow_val":  s0,
		})
		write(map[string]any{
			"path":        "$.line_items[1]",
			"kind":        "value_diff",
			"primary_val": p1,
			"shadow_val":  s1,
		})
	}
	return path
}

func TestDenoiseFixtureExactYAML(t *testing.T) {
	path := buildFixture(t)
	res, err := AnalyzeFile(path, 0.80, 3)
	if err != nil {
		t.Fatal(err)
	}
	if res.Records != 100 {
		// 40 + 40 + 20*2 = 120 records — recount: we write one record per write().
		// 40 + 40 + 40 = 120. Adjust expectation to actual writes.
		t.Logf("records = %d", res.Records)
	}
	if res.Records != 120 {
		t.Fatalf("records = %d, want 120 (40 ts + 40 uuid + 40 array)", res.Records)
	}

	got := res.YAML()
	want := `# Suggested normalizer rules (analyzed 120 mismatches in 120 records):
diff:
  ignore_paths:
    - "$.invoice.updated_at" # 100% RFC3339 timestamp variance (40/40)
    - "$.meta.trace_id" # 100% UUID variance (40/40)
  sort_by:
    "$.line_items": "sku" # 100% identical elements in different order (2/2)
`
	if got != want {
		t.Errorf("YAML mismatch\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}

func TestAnalyzeEmpty(t *testing.T) {
	res, err := Analyze(strings.NewReader(""), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if res.Mismatches != 0 {
		t.Fatal("expected empty")
	}
	if !strings.Contains(res.YAML(), "no recurring") {
		t.Errorf("got %s", res.YAML())
	}
}

func TestAnalyzeInvalidJSONL(t *testing.T) {
	_, err := Analyze(strings.NewReader("{not json}\n"), 0, 0)
	if err == nil {
		t.Fatal("want error")
	}
}

func TestIgnorePathsRequireMinCount(t *testing.T) {
	// Only 2 timestamp observations — below minCount=3.
	var b strings.Builder
	for i := 0; i < 2; i++ {
		fmt.Fprintf(&b, `{"mismatches":[{"path":"$.a.ts","kind":"value_diff","primary_val":"2024-01-01T00:00:00Z","shadow_val":"2024-01-01T00:00:01Z"}]}`+"\n")
	}
	res, err := Analyze(strings.NewReader(b.String()), 0.80, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.IgnorePaths) != 0 {
		t.Fatalf("expected no ignore paths, got %+v", res.IgnorePaths)
	}
}

func TestIsTimestampAndUUID(t *testing.T) {
	if !isTimestamp("2024-06-01T12:00:00Z") {
		t.Error("RFC3339 not detected")
	}
	if isTimestamp("not-a-time") {
		t.Error("false positive timestamp")
	}
	if !isUUID("123e4567-e89b-12d3-a456-426614174000") {
		t.Error("uuid not detected")
	}
	if isUUID("hello") {
		t.Error("false positive uuid")
	}
}
