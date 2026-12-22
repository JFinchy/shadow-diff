package diff

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
)

func compare(t *testing.T, p, s string, opts Options) []Mismatch {
	t.Helper()
	out, err := Compare([]byte(p), []byte(s), opts)
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	return out
}

func TestNestedObjectsAndMissingKeys(t *testing.T) {
	p := `{"a":{"b":1,"c":"x"},"keep":true}`
	s := `{"a":{"b":1,"d":"y"},"keep":true}`
	got := compare(t, p, s, Options{})
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2: %+v", len(got), got)
	}
	kinds := map[string]string{}
	for _, m := range got {
		kinds[m.Path] = m.Kind
	}
	if kinds["$.a.c"] != KindMissingShadow {
		t.Errorf("$.a.c = %s", kinds["$.a.c"])
	}
	if kinds["$.a.d"] != KindExtraShadow {
		t.Errorf("$.a.d = %s", kinds["$.a.d"])
	}
}

func TestIgnorePaths(t *testing.T) {
	p := `{"meta":{"request_id":"abc"},"value":1}`
	s := `{"meta":{"request_id":"zzz"},"value":1}`
	got := compare(t, p, s, Options{IgnorePaths: []string{"$.meta.request_id"}})
	if len(got) != 0 {
		t.Fatalf("expected no mismatches, got %+v", got)
	}
}

func TestFloatTolerance(t *testing.T) {
	p := `{"total":10.000}`
	s := `{"total":10.0007}`
	got := compare(t, p, s, Options{FloatTolerance: 0.001})
	if len(got) != 0 {
		t.Fatalf("within tolerance, got %+v", got)
	}
	got = compare(t, p, s, Options{FloatTolerance: 0.0001})
	if len(got) != 1 || got[0].Kind != KindValueDiff {
		t.Fatalf("outside tolerance, got %+v", got)
	}
	// Exact equality still works with zero tolerance.
	got = compare(t, `{"x":1.5}`, `{"x":1.5}`, Options{FloatTolerance: 0})
	if len(got) != 0 {
		t.Fatalf("exact match failed: %+v", got)
	}
	// Distinct values outside tolerance.
	got = compare(t, `{"x":1.0}`, `{"x":2.0}`, Options{FloatTolerance: 0.5})
	if len(got) != 1 {
		t.Fatalf("want value_diff, got %+v", got)
	}
	_ = math.Abs
}

func TestSortByArray(t *testing.T) {
	p := `{"line_items":[{"sku":"b","q":1},{"sku":"a","q":2}]}`
	s := `{"line_items":[{"sku":"a","q":2},{"sku":"b","q":1}]}`
	got := compare(t, p, s, Options{SortBy: map[string]string{"$.line_items": "sku"}})
	if len(got) != 0 {
		t.Fatalf("sorted arrays should match, got %+v", got)
	}
	// Without sort_by they differ (order-sensitive compare of leaves).
	got = compare(t, p, s, Options{})
	if len(got) == 0 {
		t.Fatal("expected mismatches without sort_by")
	}
}

func TestTypeDiff(t *testing.T) {
	got := compare(t, `{"v":1}`, `{"v":"1"}`, Options{})
	if len(got) != 1 || got[0].Kind != KindTypeDiff {
		t.Fatalf("got %+v", got)
	}
}

func TestPIIHashingNeverLeaksRaw(t *testing.T) {
	opts := Options{PIIPaths: []string{"$.customer.email"}}
	got := compare(t,
		`{"customer":{"email":"alice@example.com"},"id":1}`,
		`{"customer":{"email":"bob@example.com"},"id":1}`,
		opts,
	)
	if len(got) != 1 {
		t.Fatalf("got %+v", got)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "alice@example.com") || strings.Contains(string(raw), "bob@example.com") {
		t.Fatalf("raw PII leaked: %s", raw)
	}
	if !strings.Contains(got[0].PrimaryVal.(string), "sha256:") {
		t.Fatalf("primary not hashed: %v", got[0].PrimaryVal)
	}
}

func TestEqualBodiesNoMismatch(t *testing.T) {
	body := `{"a":[1,2,{"b":null}],"c":true}`
	got := compare(t, body, body, Options{})
	if len(got) != 0 {
		t.Fatalf("got %+v", got)
	}
}

func TestArrayLengthMismatch(t *testing.T) {
	got := compare(t, `{"xs":[1,2]}`, `{"xs":[1,2,3]}`, Options{})
	if len(got) != 1 || got[0].Kind != KindExtraShadow {
		t.Fatalf("got %+v", got)
	}
	got = compare(t, `{"xs":[1,2,3]}`, `{"xs":[1,2]}`, Options{})
	if len(got) != 1 || got[0].Kind != KindMissingShadow {
		t.Fatalf("got %+v", got)
	}
}

func TestPIIAncestorMismatchHashesSubtree(t *testing.T) {
	// missing_shadow on $.customer must hash the whole object when
	// pii_paths includes $.customer.email — raw email must not leak.
	opts := Options{PIIPaths: []string{"$.customer.email"}}
	got := compare(t,
		`{"customer":{"email":"alice@example.com","name":"Alice"},"id":1}`,
		`{"id":1}`,
		opts,
	)
	if len(got) != 1 || got[0].Kind != KindMissingShadow {
		t.Fatalf("got %+v", got)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "alice@example.com") || strings.Contains(string(raw), "Alice") {
		// name is not in pii_paths — but whole subtree is hashed because
		// email is under customer. Conservative redaction is intended.
		if strings.Contains(string(raw), "alice@example.com") {
			t.Fatalf("raw PII leaked at ancestor path: %s", raw)
		}
	}
	if !strings.Contains(fmt.Sprintf("%v", got[0].PrimaryVal), "sha256:") {
		t.Fatalf("ancestor value not hashed: %v", got[0].PrimaryVal)
	}
}

func TestHasherFromPathsProductionPath(t *testing.T) {
	// Must use HasherFromPaths explicitly — Compare's default was masking bugs.
	h := HasherFromPaths([]string{"$.customer.email"})

	// Leaf match
	if got := h("$.customer.email", "a@b.com"); got == "a@b.com" {
		t.Fatal("leaf not hashed")
	}
	// Non-PII leaf untouched
	if got := h("$.customer.name", "Alice"); got != "Alice" {
		t.Fatalf("non-PII redacted: %v", got)
	}
	// Ancestor of PII (missing customer object)
	if got := h("$.customer", map[string]any{"email": "a@b.com"}); got == "a@b.com" {
		t.Fatal("ancestor not hashed")
	}
	if s, ok := h("$.customer", map[string]any{"email": "a@b.com"}).(string); !ok || !strings.HasPrefix(s, "sha256:") {
		t.Fatalf("ancestor hash missing: %v", h("$.customer", map[string]any{"email": "a@b.com"}))
	}
}

func TestHasherFromPathsParentSubtreeConfig(t *testing.T) {
	// pii_paths: ["$.customer"] must protect every descendant leaf.
	h := HasherFromPaths([]string{"$.customer"})
	got := h("$.customer.email", "raw@example.com")
	if s, ok := got.(string); !ok || !strings.HasPrefix(s, "sha256:") {
		t.Fatalf("descendant of parent pii_path not hashed: %v", got)
	}
}

func TestHasherFromPathsWildcards(t *testing.T) {
	h := HasherFromPaths([]string{"$.items[*].email", "$.customer.*.email"})
	for _, p := range []string{"$.items[0].email", "$.items[12].email", "$.customer.home.email"} {
		got := h(p, "secret@example.com")
		if s, ok := got.(string); !ok || !strings.HasPrefix(s, "sha256:") {
			t.Fatalf("wildcard path %s not hashed: %v", p, got)
		}
	}
	// Sibling not under pattern
	if got := h("$.items[0].name", "n"); got != "n" {
		t.Fatalf("sibling redacted: %v", got)
	}
}

func TestCompareUsesPathAwareHasherByDefault(t *testing.T) {
	// Regression: DefaultPIIHasher used to hash-everything and mask coversPII.
	opts := Options{PIIPaths: []string{"$.customer.email"}}
	got := compare(t,
		`{"customer":{"email":"a@b.com","name":"Alice"},"id":1}`,
		`{"customer":{"email":"a@b.com","name":"Bob"},"id":1}`,
		opts,
	)
	if len(got) != 1 {
		t.Fatalf("got %+v", got)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "a@b.com") {
		t.Fatalf("email leaked: %s", raw)
	}
	// name is NOT in pii_paths — must remain raw for debuggability.
	if !strings.Contains(string(raw), "Alice") || !strings.Contains(string(raw), "Bob") {
		t.Fatalf("non-PII name should stay raw: %s", raw)
	}
}

func TestWildcardPIIAncestorArrayElement(t *testing.T) {
	// missing whole items[0] must hash when pii is $.items[*].email
	opts := Options{PIIPaths: []string{"$.items[*].email"}}
	got := compare(t,
		`{"items":[{"email":"a@b.com","n":1}]}`,
		`{"items":[]}`,
		opts,
	)
	if len(got) != 1 {
		t.Fatalf("got %+v", got)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "a@b.com") {
		t.Fatalf("wildcard ancestor leaked PII: %s", raw)
	}
	if !strings.Contains(fmt.Sprintf("%v", got[0].PrimaryVal), "sha256:") {
		t.Fatalf("not hashed: %v", got[0].PrimaryVal)
	}
}

func TestSortByWildcardKeyApplies(t *testing.T) {
	p := `{"orders":[{"items":[{"id":"b"},{"id":"a"}]}]}`
	s := `{"orders":[{"items":[{"id":"a"},{"id":"b"}]}]}`
	opts := Options{SortBy: map[string]string{"$.orders[*].items": "id"}}
	got := compare(t, p, s, opts)
	if len(got) != 0 {
		t.Fatalf("wildcard sort_by key should normalize nested arrays, got %+v", got)
	}
}

func TestCompareMaxMismatches(t *testing.T) {
	// 10 differing leaves with a cap of 5 → 5 stored + exact-count marker.
	p := `{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10}`
	s := `{"a":11,"b":12,"c":13,"d":14,"e":15,"f":16,"g":17,"h":18,"i":19,"j":20}`
	out, err := Compare([]byte(p), []byte(s), Options{MaxMismatches: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 6 {
		t.Fatalf("len = %d, want 6 (5 + marker)", len(out))
	}
	last := out[len(out)-1]
	if last.Kind != KindTruncated {
		t.Fatalf("last kind = %q, want %q", last.Kind, KindTruncated)
	}
	if s, ok := last.PrimaryVal.(string); !ok || !strings.Contains(s, "+5 more") {
		t.Fatalf("marker PrimaryVal = %v, want +5 more", last.PrimaryVal)
	}
	// Unlimited by default: all 10 diffs present, no marker.
	out, err = Compare([]byte(p), []byte(s), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 10 {
		t.Fatalf("unlimited len = %d, want 10", len(out))
	}
}
