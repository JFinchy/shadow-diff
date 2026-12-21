package safety

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func req(method, contentType, body string) *http.Request {
	r := httptest.NewRequest(method, "/v1/invoices", strings.NewReader(body))
	if contentType != "" {
		r.Header.Set("Content-Type", contentType)
	}
	return r
}

func TestBlocksNonGetHeadByDefault(t *testing.T) {
	g := NewStaticGuard(1.0, false, "")
	for _, method := range []string{"POST", "PUT", "PATCH", "DELETE"} {
		ok, reason := g.ShouldShadow(req(method, "application/json", `{}`), []byte(`{}`))
		if ok {
			t.Errorf("%s: allowed, want blocked", method)
		}
		if reason != ReasonMethodBlocked {
			t.Errorf("%s: reason = %q, want %q", method, reason, ReasonMethodBlocked)
		}
	}
}

func TestAllowsGetAndHead(t *testing.T) {
	g := NewStaticGuard(1.0, false, "")
	for _, method := range []string{"GET", "HEAD"} {
		ok, reason := g.ShouldShadow(req(method, "", ""), nil)
		if !ok {
			t.Errorf("%s: blocked (%s), want allowed", method, reason)
		}
	}
}

func TestBlocksGraphQLMutationOnPost(t *testing.T) {
	g := NewStaticGuard(1.0, false, "")
	body := `{"query":"mutation ChargeCard($id: ID!) { charge(id: $id) { ok } }"}`
	ok, reason := g.ShouldShadow(req("POST", "application/json", body), []byte(body))
	if ok {
		t.Fatal("mutation allowed, want blocked")
	}
	if reason != ReasonGraphQLMutation {
		t.Errorf("reason = %q, want %q", reason, ReasonGraphQLMutation)
	}
}

func TestBlocksGraphQLMutationEvenOnGet(t *testing.T) {
	// Defensive: a mutation smuggled via GET query param/body.
	g := NewStaticGuard(1.0, false, "")
	body := `{"query":"mutation { deleteAll }"}`
	r := req("GET", "application/json", body)
	ok, reason := g.ShouldShadow(r, []byte(body))
	if ok {
		t.Fatal("GET mutation allowed, want blocked")
	}
	if reason != ReasonGraphQLMutation {
		t.Errorf("reason = %q, want %q", reason, ReasonGraphQLMutation)
	}
}

func TestAllowsGraphQLQuery(t *testing.T) {
	g := NewStaticGuard(1.0, false, "")
	body := `{"query":"query { viewer { id } }"}`
	ok, reason := g.ShouldShadow(req("POST", "application/json", body), []byte(body))
	// POST still blocked by method guard even if GraphQL is a query.
	if ok {
		t.Fatal("POST query allowed without allow_mutations")
	}
	if reason != ReasonMethodBlocked {
		t.Errorf("reason = %q, want %q", reason, ReasonMethodBlocked)
	}
}

func TestAllowMutationsRequiresDryRunHeader(t *testing.T) {
	g := NewStaticGuard(1.0, true, "")
	ok, reason := g.ShouldShadow(req("POST", "application/json", `{}`), []byte(`{}`))
	if ok {
		t.Fatal("allow_mutations without dry_run_header must fail closed")
	}
	if reason != ReasonMethodBlocked {
		t.Errorf("reason = %q, want %q", reason, ReasonMethodBlocked)
	}

	g2 := NewStaticGuard(1.0, true, "X-Shadow-Dry-Run")
	ok, _ = g2.ShouldShadow(req("POST", "application/json", `{}`), []byte(`{}`))
	if !ok {
		t.Fatal("allow_mutations + dry_run_header should allow POST shadowing")
	}
	if g2.DryRunHeader() != "X-Shadow-Dry-Run" {
		t.Errorf("DryRunHeader = %q", g2.DryRunHeader())
	}
}

func TestSampleRateZeroNeverSamples(t *testing.T) {
	g := NewStaticGuard(0, false, "")
	for i := 0; i < 50; i++ {
		ok, reason := g.ShouldShadow(req("GET", "", ""), nil)
		if ok {
			t.Fatal("sample_rate=0 allowed a request")
		}
		if reason != ReasonNotSampled {
			t.Fatalf("reason = %q", reason)
		}
	}
}

func TestSampleRateOneAlwaysSamples(t *testing.T) {
	g := NewStaticGuard(1, false, "")
	for i := 0; i < 50; i++ {
		ok, _ := g.ShouldShadow(req("GET", "", ""), nil)
		if !ok {
			t.Fatal("sample_rate=1 blocked a request")
		}
	}
}

func TestBreakerOpensAfterFiveConsecutiveFailures(t *testing.T) {
	b := NewBreaker(5, 2, time.Second)
	if !b.Allow() {
		t.Fatal("fresh breaker should allow")
	}
	for i := 0; i < 4; i++ {
		b.RecordFailure()
		if b.State() != CircuitClosed {
			t.Fatalf("opened after %d failures, want closed", i+1)
		}
		if !b.Allow() {
			t.Fatal("should still allow before threshold")
		}
	}
	b.RecordFailure() // 5th
	if b.State() != CircuitOpen {
		t.Fatalf("state = %s, want open", b.State())
	}
	if b.Allow() {
		t.Fatal("open circuit must deny")
	}
	if b.OpenCount() != 1 {
		t.Errorf("OpenCount = %d, want 1", b.OpenCount())
	}
}

func TestBreakerHalfOpenAndClose(t *testing.T) {
	b := NewBreaker(5, 2, 20*time.Millisecond)
	for i := 0; i < 5; i++ {
		b.RecordFailure()
	}
	if b.State() != CircuitOpen {
		t.Fatalf("state = %s", b.State())
	}
	time.Sleep(30 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("expected half-open allow after timeout")
	}
	if b.State() != CircuitHalfOpen {
		t.Fatalf("state = %s, want half-open", b.State())
	}
	b.RecordFailure() // probe fails → reopen
	if b.State() != CircuitOpen {
		t.Fatalf("state = %s, want open after failed probe", b.State())
	}

	// Recover: wait, then two successes close it.
	time.Sleep(30 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("expected half-open")
	}
	b.RecordSuccess()
	b.RecordSuccess()
	if b.State() != CircuitClosed {
		t.Fatalf("state = %s, want closed", b.State())
	}
}

func TestBreakerSuccessResetsFailures(t *testing.T) {
	b := NewBreaker(5, 2, time.Second)
	b.RecordFailure()
	b.RecordFailure()
	b.RecordSuccess()
	if b.Failures() != 0 {
		t.Fatalf("Failures = %d, want 0 after success", b.Failures())
	}
}

func TestCombinedGuardCircuitOpen(t *testing.T) {
	inner := NewStaticGuard(1.0, false, "")
	b := NewBreaker(5, 2, time.Minute)
	g := WithBreaker(inner, b)
	for i := 0; i < 5; i++ {
		b.RecordFailure()
	}
	ok, reason := g.ShouldShadow(req("GET", "", ""), nil)
	if ok {
		t.Fatal("open circuit allowed shadow")
	}
	if reason != ReasonCircuitOpen {
		t.Errorf("reason = %q, want %q", reason, ReasonCircuitOpen)
	}
}

func TestFirstOperationKind(t *testing.T) {
	cases := []struct {
		q    string
		want string
	}{
		{"mutation { x }", "mutation"},
		{"query { x } mutation { y }", "query"},
		{"# c\nmutation Foo { x }", "mutation"},
		{"query { viewer { id } }", "query"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := firstOperationKind(tc.q); got != tc.want {
			t.Errorf("firstOperationKind(%q) = %q, want %q", tc.q, got, tc.want)
		}
	}
}

func TestOperationNameSelectsMutation(t *testing.T) {
	// Document starts with query A but operationName selects mutation B.
	body := `{"query":"query A { me { id } } mutation B { deleteAll }","operationName":"B"}`
	if !isGraphQLMutation("application/json", []byte(body)) {
		t.Fatal("operationName=B should classify as mutation")
	}
	body = `{"query":"query A { me { id } } mutation B { deleteAll }","operationName":"A"}`
	if isGraphQLMutation("application/json", []byte(body)) {
		t.Fatal("operationName=A should classify as query")
	}
}

func TestApplicationGraphQLContentType(t *testing.T) {
	if !isGraphQLMutation("application/graphql", []byte(`mutation { x }`)) {
		t.Fatal("application/graphql mutation not detected")
	}
	if isGraphQLMutation("application/graphql", []byte(`query { x }`)) {
		t.Fatal("application/graphql query misclassified")
	}
}

func TestUnknownOperationNameFailsClosed(t *testing.T) {
	body := `{"query":"query A { me { id } } mutation B { deleteAll }","operationName":"Nope"}`
	if !isGraphQLMutation("application/json", []byte(body)) {
		t.Fatal("unresolvable name against mutation doc must fail closed")
	}
}

func TestGraphQLMutationViaQueryParams(t *testing.T) {
	g := NewStaticGuard(1.0, false, "")
	r := httptest.NewRequest("GET", "/graphql?query=mutation%20%7B%20deleteAll%20%7D", nil)
	ok, reason := g.ShouldShadow(r, nil)
	if ok {
		t.Fatal("GET mutation via query param must be blocked")
	}
	if reason != ReasonGraphQLMutation {
		t.Errorf("reason = %q, want %q", reason, ReasonGraphQLMutation)
	}

	r = httptest.NewRequest("GET", "/graphql?query=query%20%7B%20me%20%7D", nil)
	ok, reason = g.ShouldShadow(r, nil)
	if !ok {
		t.Errorf("legitimate GET query blocked: %s", reason)
	}
}
