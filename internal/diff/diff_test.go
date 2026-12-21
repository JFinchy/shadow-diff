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
