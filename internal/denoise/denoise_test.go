package denoise

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// buildFixture writes a 100-line mismatch log and returns the file path.
//
// Composition (100 JSONL records / 120 mismatches):
//   - 40× RFC3339 timestamp at $.invoice.updated_at (one mismatch per line)
//   - 40× UUIDv4 at $.meta.trace_id (one mismatch per line)
//   - 20× unsorted line_items — both indices in the SAME record (as the proxy emits)
func buildFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "mismatches.jsonl")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	writeRec := func(mismatches []any) {
		rec := map[string]any{
			"request_id": "r",
			"method":     "GET",
			"path":       "/invoices/1",
			"mismatches": mismatches,
		}
		b, _ := json.Marshal(rec)
		fmt.Fprintln(f, string(b))
	}
	write := func(m map[string]any) {
		writeRec([]any{m})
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
	// 20 records, each with BOTH indices of a two-element permutation
	// (matches how the proxy emits one DiffResult per request).
	for i := 0; i < 20; i++ {
		a := map[string]any{"sku": "SKU-A", "qty": float64(1)}
		b := map[string]any{"sku": "SKU-B", "qty": float64(2)}
		var p0, p1, s0, s1 any
		if i%2 == 0 {
			p0, p1, s0, s1 = a, b, b, a
		} else {
			p0, p1, s0, s1 = b, a, a, b
		}
		writeRec([]any{
			map[string]any{
				"path":        "$.line_items[0]",
				"kind":        "value_diff",
				"primary_val": p0,
				"shadow_val":  s0,
			},
			map[string]any{
				"path":        "$.line_items[1]",
				"kind":        "value_diff",
				"primary_val": p1,
				"shadow_val":  s1,
			},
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
		t.Fatalf("records = %d, want 100 (40 ts + 40 uuid + 20 array)", res.Records)
	}
	if res.Mismatches != 120 {
		t.Fatalf("mismatches = %d, want 120", res.Mismatches)
	}

	got := res.YAML()
	want := `# Suggested normalizer rules (analyzed 120 mismatches in 100 records):
diff:
  ignore_paths:
    - "$.invoice.updated_at" # 100% RFC3339 timestamp variance (40/40)
    - "$.meta.trace_id" # 100% UUID variance (40/40)
  sort_by:
    "$.line_items": "sku" # 100% identical elements in different order (40/40)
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
	// A single unparseable line is treated as a torn final line: skipped
	// with a warning rather than hard-failing the whole corpus.
	res, err := Analyze(strings.NewReader("{not json}\n"), 0, 0)
	if err != nil {
		t.Fatalf("torn final line must be skipped, got error: %v", err)
	}
	if res.Records != 0 {
		t.Fatalf("records = %d, want 0", res.Records)
	}
}

func TestAnalyzeInteriorCorruptionFails(t *testing.T) {
	// Bad line followed by more content = interior corruption → fail closed.
	body := `{"mismatches":[]}` + "\n" + "{not json}" + "\n" + `{"mismatches":[]}` + "\n"
	if _, err := Analyze(strings.NewReader(body), 0, 0); err == nil {
		t.Fatal("interior corrupt line must fail")
	}
}

func TestAnalyzeSkipsTornFinalLine(t *testing.T) {
	// Valid records followed by a partial trailing line (no newline): the
	// good records must still be analyzed.
	body := ""
	for i := 0; i < 3; i++ {
		body += `{"mismatches":[{"path":"$.a.ts","kind":"value_diff","primary_val":"2024-01-01T00:00:00Z","shadow_val":"2024-01-01T00:00:01Z"}]}` + "\n"
	}
	body += `{"mismatches":[{"path":"$.a.ts","kind":"val` // torn
	res, err := Analyze(strings.NewReader(body), 0.80, 3)
	if err != nil {
		t.Fatalf("torn tail must be skipped: %v", err)
	}
	if res.Records != 3 {
		t.Fatalf("records = %d, want 3", res.Records)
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

// Cross-record independent diffs must NOT form a false sort_by permutation.
func TestNoFalseSortAcrossRecords(t *testing.T) {
	var b strings.Builder
	// rec1: only index 0 differs alpha→beta; rec2: only index 1 differs beta→alpha
	// Global merge would look like a permutation; per-record detection must not.
	fmt.Fprintf(&b, `{"mismatches":[{"path":"$.a[0].x","kind":"value_diff","primary_val":"alpha","shadow_val":"beta"}]}`+"\n")
	fmt.Fprintf(&b, `{"mismatches":[{"path":"$.a[1].x","kind":"value_diff","primary_val":"beta","shadow_val":"alpha"}]}`+"\n")
	res, err := Analyze(strings.NewReader(b.String()), 0.80, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.SortBy) != 0 {
		t.Fatalf("false sort_by across records: %+v", res.SortBy)
	}
}

// A single record larger than the historical 4MB scanner cap (the proxy can
// legitimately emit two full response bodies on one line) must parse.
func TestAnalyzeOversizedLine(t *testing.T) {
	big := strings.Repeat("x", 5<<20)
	line := fmt.Sprintf(`{"mismatches":[{"path":"$.blob","kind":"value_diff","primary_val":%q,"shadow_val":%q}]}`, big, big)
	res, err := Analyze(strings.NewReader(line+"\n"), 0.80, 3)
	if err != nil {
		t.Fatalf("oversized JSONL line must parse: %v", err)
	}
	if res.Records != 1 {
		t.Fatalf("records = %d, want 1", res.Records)
	}
}

// Null pairs count toward Total but not the ratio: 3 nulls + 1 timestamp
// must NOT promote an ignore_paths rule from a single classified sample.
func TestNullPairsDoNotInflateRulePromotion(t *testing.T) {
	var b strings.Builder
	// 3 missing_shadow records where primary value was null (both sides nil
	// after emit → NullPairs) …
	for i := 0; i < 3; i++ {
		fmt.Fprintf(&b, `{"mismatches":[{"path":"$.a.field","kind":"missing_shadow","primary_val":null,"shadow_val":null}]}`+"\n")
	}
	// … plus a single timestamp observation (classified=1 < minCount=3).
	fmt.Fprintf(&b, `{"mismatches":[{"path":"$.a.field","kind":"value_diff","primary_val":"2024-01-01T00:00:00Z","shadow_val":"2024-01-01T00:00:01Z"}]}`+"\n")
	res, err := Analyze(strings.NewReader(b.String()), 0.80, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.IgnorePaths) != 0 {
		t.Fatalf("rule must not promote on 1 classified sample: %+v", res.IgnorePaths)
	}
}

// Corpora with dynamic object keys must not grow byPath without bound.
func TestUniquePathCardinalityCap(t *testing.T) {
	var b strings.Builder
	// One record with more distinct paths than the cap allows.
	fmt.Fprintf(&b, `{"mismatches":[`)
	for i := 0; i < maxUniquePaths+5; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"path":"$.dyn.key%d","kind":"value_diff","primary_val":%d,"shadow_val":%d}`, i, i, i+1)
	}
	b.WriteString("]}\n")
	res, err := Analyze(strings.NewReader(b.String()), 0.80, 3)
	if err != nil {
		t.Fatalf("cardinality cap must not error: %v", err)
	}
	if res.Records != 1 {
		t.Fatalf("records = %d, want 1", res.Records)
	}
	if res.Mismatches != maxUniquePaths+5 {
		t.Fatalf("mismatches = %d, want %d (counting is unaffected by the cap)", res.Mismatches, maxUniquePaths+5)
	}
}
