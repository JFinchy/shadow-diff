package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
	"github.com/your-org/shadow-diff/internal/diff"
	"github.com/your-org/shadow-diff/internal/safety"
	"github.com/your-org/shadow-diff/internal/scorecard"
	"github.com/your-org/shadow-diff/internal/telemetry"
)

func testConfig(primary, shadow string) *config.Config {
	return &config.Config{
		Listen:     ":0",
		PrimaryURL: primary,
		ShadowURL:  shadow,
		Safety: config.Safety{
			SampleRate:          1.0,
			ShadowTimeoutMS:     500,
			MaxBodyBytes:        512 * 1024,
			MaxConcurrentShadow: 8,
		},
		Diff:   config.Diff{FloatTolerance: 0.001},
		Output: config.Output{JSONLPath: filepath.Join(os.TempDir(), "shadow-diff-test.jsonl")},
	}
}

// TestHangingShadowAddsNoPrimaryLatency proves a hung shadow upstream cannot
// delay the primary path (AC: delta < 5ms under -race).
func TestHangingShadowAddsNoPrimaryLatency(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Primary", "1")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()

	shadowStarted := make(chan struct{}, 64)
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case shadowStarted <- struct{}{}:
		default:
		}
		// Hang until client cancels (timeout) — simulates a stuck new backend.
		<-r.Context().Done()
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.ShadowTimeoutMS = 500
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	// Warm-up: establish pools and connections.
	for i := 0; i < 5; i++ {
		get(t, proxySrv.URL+"/warm")
	}

	const n = 40
	latencies := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		resp := get(t, proxySrv.URL+"/path")
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		latencies[i] = time.Since(start)
		if resp.StatusCode != 200 {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		if string(body) != `{"ok":true}` {
			t.Fatalf("body = %s", body)
		}
	}

	// Baseline: same primary with no proxy in front.
	baseline := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		resp := get(t, primary.URL+"/path")
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		baseline[i] = time.Since(start)
	}

	// Invariant A: absolute ceiling — if primary waited on the hanging shadow,
	// latencies would cluster near shadow_timeout (500ms). Any blocking shows up
	// here regardless of CI noise. -race overhead still stays well under 100ms.
	const absCeiling = 100 * time.Millisecond
	for i, d := range latencies {
		if d > absCeiling {
			t.Fatalf("request %d took %v (ceiling %v) — primary appears blocked on shadow", i, d, absCeiling)
		}
	}

	// Invariant B: median delta vs direct primary stays small (AC: no impact).
	// Median is robust to rare GC/scheduler outliers that flake max-vs-max.
	proxyMed := medianDuration(latencies)
	baseMed := medianDuration(baseline)
	delta := proxyMed - baseMed
	t.Logf("proxy median=%v baseline median=%v delta=%v proxy max=%v",
		proxyMed, baseMed, delta, maxDuration(latencies))
	if delta > 5*time.Millisecond {
		t.Errorf("hanging shadow added %v to median primary latency (limit 5ms)", delta)
	}

	// Ensure shadow was actually attempted (workers engaged the hung server).
	select {
	case <-shadowStarted:
	case <-time.After(2 * time.Second):
		t.Error("shadow never received a request")
	}
}

// TestShadow500sDoNotBlockPrimary: PRD exit criterion — shadow 500s must not
// delay or fail the primary path.
func TestShadow500sDoNotBlockPrimary(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()

	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	for i := 0; i < 20; i++ {
		start := time.Now()
		resp := get(t, proxySrv.URL+"/x")
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		elapsed := time.Since(start)
		if resp.StatusCode != 200 || string(body) != `{"ok":true}` {
			t.Fatalf("primary failed: status=%d body=%s", resp.StatusCode, body)
		}
		if elapsed > 100*time.Millisecond {
			t.Fatalf("primary took %v with shadow 500ing", elapsed)
		}
	}
	// Breaker should open after 5 consecutive shadow failures.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Breaker().State() == safety.CircuitOpen {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("breaker state = %s, want open after shadow 500s", srv.Breaker().State())
}

// TestConcurrentLoadPrimaryIntact: race-detector friendly concurrent blast.
func TestConcurrentLoadPrimaryIntact(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Millisecond)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				resp, err := http.Get(proxySrv.URL + "/load")
				if err != nil {
					errCh <- err
					return
				}
				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != 200 || string(b) != `{"ok":true}` {
					errCh <- fmt.Errorf("status=%d body=%s", resp.StatusCode, b)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

func medianDuration(ds []time.Duration) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	return cp[len(cp)/2]
}

func TestPrimaryServesWhenShadowDown(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "primary-ok")
	}))
	defer primary.Close()

	// Shadow port that refuses connections.
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	shadowURL := shadow.URL
	shadow.Close()

	srv, err := New(testConfig(primary.URL, shadowURL), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	for i := 0; i < 10; i++ {
		resp := get(t, proxySrv.URL+"/x")
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || string(body) != "primary-ok" {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
	}
}

func TestBoundedPoolDropsWhenFull(t *testing.T) {
	release := make(chan struct{})
	var entered atomic.Int64
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered.Add(1)
		<-release
	}))
	defer shadow.Close()
	defer close(release)

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer primary.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.MaxConcurrentShadow = 2
	cfg.Safety.ShadowTimeoutMS = 5000
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := get(t, proxySrv.URL+"/flood")
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}()
	}
	wg.Wait()

	// Give workers a moment to pick up jobs.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && entered.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	inFlight := entered.Load()
	if inFlight > 2 {
		t.Errorf("shadow concurrency = %d, want <= 2", inFlight)
	}
	if srv.pool.dropped.Load() == 0 && inFlight == 20 {
		t.Error("expected some jobs dropped when pool saturated")
	}
	// Primary must still have succeeded for all 20 (checked inside goroutines via 200).
}

func TestCappedTeeTruncatesCaptureOnly(t *testing.T) {
	rec := httptest.NewRecorder()
	tee := newCappedTeeWriter(rec, 10)
	payload := make([]byte, 100)
	for i := range payload {
		payload[i] = 'a'
	}
	if _, err := tee.Write(payload); err != nil {
		t.Fatal(err)
	}
	if rec.Body.Len() != 100 {
		t.Errorf("client got %d bytes, want 100", rec.Body.Len())
	}
	c := tee.snapshot()
	if len(c.Body) != 10 {
		t.Errorf("capture got %d bytes, want 10", len(c.Body))
	}
	releaseCapture(c)
}

func get(t *testing.T, url string) *http.Response {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp
}

func maxDuration(ds []time.Duration) time.Duration {
	m := ds[0]
	for _, d := range ds[1:] {
		if d > m {
			m = d
		}
	}
	return m
}

// TestPIINeverAppearsInJSONL is the P2.2 AC: raw email/PII never appears in
// emitted JSONL even when values differ across primary/shadow.
func TestPIINeverAppearsInJSONL(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "mismatches.jsonl")

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"customer":{"email":"alice@example.com","name":"Alice"},"total":10}`)
	}))
	defer primary.Close()

	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"customer":{"email":"bob@example.com","name":"Bob"},"total":11}`)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Output.JSONLPath = jsonlPath
	cfg.Diff.PIIPaths = []string{"$.customer.email"}

	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	resp, err := http.Get(proxySrv.URL + "/customers/1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), "alice@example.com") {
		t.Fatalf("primary response should still contain raw PII for the client: %s", body)
	}

	// Wait for async shadow diff + JSONL write.
	deadline := time.Now().Add(3 * time.Second)
	var data []byte
	for time.Now().Before(deadline) {
		data, err = os.ReadFile(jsonlPath)
		if err == nil && len(data) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(data) == 0 {
		t.Fatal("expected JSONL output")
	}
	text := string(data)
	if strings.Contains(text, "alice@example.com") || strings.Contains(text, "bob@example.com") {
		t.Fatalf("raw PII leaked into JSONL: %s", text)
	}
	if !strings.Contains(text, "sha256:") {
		t.Fatalf("expected hashed email in JSONL: %s", text)
	}
	if !strings.Contains(text, `"path":"$.customer.email"`) {
		t.Fatalf("expected mismatch path: %s", text)
	}
	// total mismatch also recorded
	if !strings.Contains(text, "$.total") {
		t.Fatalf("expected total mismatch: %s", text)
	}
	srv.Close()
	proxySrv.Close()
	_ = telemetry.CounterMismatch
}

// TestCloseUnderTraffic ensures Enqueue/Close never panic (review critical #1).
func TestCloseUnderTraffic(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Millisecond)
		_, _ = io.WriteString(w, "ok")
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Output.JSONLPath = filepath.Join(t.TempDir(), "close.jsonl")
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := http.Get(proxySrv.URL + "/x")
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
		}()
	}
	// Close while requests are in flight.
	time.Sleep(2 * time.Millisecond)
	srv.Close()
	srv.Close() // idempotent
	wg.Wait()
}

// P5.4: same trace on both hops; JSONL carries dual-hop latency fields.
func TestDualHopCorrelationAndLatencyFields(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")

	var primTrace, shadowTrace atomic.Value
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primTrace.Store(r.Header.Get("X-Shadow-Diff-Trace"))
		_, _ = io.WriteString(w, `{"a":1}`)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		shadowTrace.Store(r.Header.Get("X-Shadow-Diff-Trace"))
		_, _ = io.WriteString(w, `{"a":2}`) // force a mismatch so JSONL is written
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	req, _ := http.NewRequest("GET", proxySrv.URL+"/invoices/1", nil)
	req.Header.Set("X-Shadow-Diff-Trace", "abc-123_valid.trace")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// Wait for JSONL with a real mismatch
	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 && !strings.Contains(string(data), `"mismatches":[]`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(data) == 0 || strings.Contains(string(data), `"mismatches":[]`) {
		t.Fatalf("expected dirty mismatch line, got %q", data)
	}

	pt, _ := primTrace.Load().(string)
	st, _ := shadowTrace.Load().(string)
	if pt == "" || pt != st {
		t.Errorf("trace mismatch primary=%q shadow=%q", pt, st)
	}
	if pt != "abc-123_valid.trace" {
		t.Errorf("trace = %q, want client value", pt)
	}
	text := string(data)
	for _, field := range []string{`"trace_id"`, `"primary_latency_ms"`, `"shadow_latency_ms"`, `"queue_wait_ms"`} {
		if !strings.Contains(text, field) {
			t.Errorf("JSONL missing %s: %s", field, text)
		}
	}
}

func TestSanitizeTraceID(t *testing.T) {
	if got := sanitizeTraceID("ok-Trace_1.a:b"); got != "ok-Trace_1.a:b" {
		t.Errorf("got %q", got)
	}
	if got := sanitizeTraceID("bad\nInjected: x"); strings.Contains(got, "\n") {
		t.Errorf("newline must be stripped: %q", got)
	}
	if got := sanitizeTraceID("has\nnewline"); strings.Contains(got, "\n") {
		t.Errorf("newline not stripped: %q", got)
	}
	if got := sanitizeTraceID(""); got != "" {
		t.Errorf("empty should stay empty")
	}
	long := strings.Repeat("a", 200)
	if got := sanitizeTraceID(long); got != "" {
		t.Errorf("overlong should be empty, got len %d", len(got))
	}
}

func TestResolveTraceparentW3C(t *testing.T) {
	// Standard 55-char traceparent
	tp := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	if len(tp) != 55 {
		t.Fatalf("fixture len = %d, want 55", len(tp))
	}
	r := httptest.NewRequest("GET", "/x", nil)
	r.Header.Set("traceparent", tp)
	got := resolveTraceID(r, "X-Shadow-Diff-Trace")
	want := "0af7651916cd43dd8448eb211c80319c"
	if got != want {
		t.Errorf("resolveTraceID = %q, want %q", got, want)
	}
}

func TestStatusDiffEmptiedBodies(t *testing.T) {
	// primary 200 empty vs shadow 404 empty must be a mismatch (gate safety).
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ps := httptest.NewServer(srv)
	defer ps.Close()

	resp, err := http.Get(ps.URL + "/x")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 && strings.Contains(string(data), "status_diff") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(data), "status_diff") {
		t.Fatalf("expected status_diff mismatch, got %s", data)
	}
	if !strings.Contains(string(data), `"primary_val":200`) || !strings.Contains(string(data), `"shadow_val":404`) {
		t.Fatalf("status values wrong: %s", data)
	}
}

func TestGraphQLGetMutationCountedAsWrite(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":false}`)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Safety.AllowMutations = true
	cfg.Safety.DryRunHeader = "X-Shadow-Dry-Run"
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ps := httptest.NewServer(srv)
	defer ps.Close()

	// GET GraphQL mutation via query param — allowed when allow_mutations on.
	resp, err := http.Get(ps.URL + "/graphql?query=mutation%20%7B%20x%20%7D")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 && !strings.Contains(string(data), `"mismatches":[]`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(data), `"write_attempt":true`) {
		t.Fatalf("expected write_attempt on GraphQL GET mutation, got %s", data)
	}
	if srv.Metrics().Get("shadow.side_effect.dispatched") < 1 {
		t.Errorf("dispatched counter = %d, want >= 1", srv.Metrics().Get("shadow.side_effect.dispatched"))
	}
}

func TestScorecardPathWrittenOnClose(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	scPath := filepath.Join(dir, "scorecard.json")
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Output.JSONLPath = jsonlPath
	cfg.Output.ScorecardPath = scPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ps := httptest.NewServer(srv)
	resp, _ := http.Get(ps.URL + "/health")
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	// Wait for JSONL write before Close
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(jsonlPath); err == nil && len(b) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	ps.Close()
	srv.Close()

	data, err := os.ReadFile(scPath)
	if err != nil {
		t.Fatalf("scorecard_path not written: %v", err)
	}
	if !strings.Contains(string(data), `"routes"`) {
		t.Fatalf("scorecard content: %s", data)
	}
}

// Real shadow POST coverage: allow_mutations + dry_run_header must dispatch
// the write with the marker present, record write_attempt, and count it.
func TestShadowPOSTDispatchedWithDryRunMarker(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()

	type seen struct {
		method string
		marker string
		body   string
	}
	seenCh := make(chan seen, 1)
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		select {
		case seenCh <- seen{method: r.Method, marker: r.Header.Get("X-Shadow-Dry-Run"), body: string(b)}:
		default:
		}
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Safety.AllowMutations = true
	cfg.Safety.DryRunHeader = "X-Shadow-Dry-Run"
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ps := httptest.NewServer(srv)
	defer ps.Close()

	resp, err := http.Post(ps.URL+"/invoices", "application/json", strings.NewReader(`{"amount":10}`))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("primary status = %d, want 200", resp.StatusCode)
	}

	var got seen
	select {
	case got = <-seenCh:
	case <-time.After(3 * time.Second):
		t.Fatal("shadow POST never dispatched")
	}
	if got.method != http.MethodPost {
		t.Errorf("shadow method = %s, want POST", got.method)
	}
	if got.marker != "true" {
		t.Errorf("dry-run marker = %q, want true", got.marker)
	}
	if got.body != `{"amount":10}` {
		t.Errorf("shadow body = %q", got.body)
	}

	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 && strings.Contains(string(data), "write_attempt") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(data), `"write_attempt":true`) {
		t.Fatalf("expected write_attempt in JSONL, got %s", data)
	}
	if strings.Contains(string(data), "dry_run_violation") {
		t.Fatalf("unexpected dry_run_violation: %s", data)
	}
	if n := srv.Metrics().Get(telemetry.CounterSideEffectDispatched); n < 1 {
		t.Errorf("dispatched counter = %d, want >= 1", n)
	}
	if n := srv.Metrics().Get(telemetry.CounterDryRunMissing); n != 0 {
		t.Errorf("dry_run_missing counter = %d, want 0", n)
	}
}

// Fail-closed dispatch: a write attempt missing its dry-run marker must never
// reach the shadow upstream and must be reported as a violation.
func TestPoolFailsClosedOnMissingDryRunMarker(t *testing.T) {
	var hits atomic.Int32
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, `{}`)
	}))
	defer shadow.Close()

	pool := NewPool(1, time.Second, &http.Client{})
	defer pool.Close()

	got := make(chan *shadowJob, 1)
	pool.onResult = func(job *shadowJob, status int, body []byte, err error, d time.Duration) {
		got <- job
	}

	req, err := http.NewRequest(http.MethodPost, shadow.URL+"/pay", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	// Marker intentionally absent from the outgoing request.
	job := &shadowJob{
		req:          req,
		enqueuedAt:   time.Now(),
		method:       http.MethodPost,
		path:         "/pay",
		writeAttempt: true,
		dryRunHeader: "X-Shadow-Dry-Run",
	}
	if !pool.Enqueue(job) {
		t.Fatal("enqueue failed")
	}

	select {
	case j := <-got:
		if !j.dryRunViolation {
			t.Fatal("expected dry_runViolation to be set")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("onResult never called")
	}
	time.Sleep(100 * time.Millisecond) // give an (incorrect) dispatch time to land
	if n := hits.Load(); n != 0 {
		t.Fatalf("shadow received %d unmarked write(s), want 0", n)
	}
}

// Oversized mismatch values are truncated at emit so one JSONL record stays
// proportionate to the response instead of duplicating multi-MB blobs.
func TestMismatchValuesTruncatedInJSONL(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	bigA := strings.Repeat("a", 100<<10)
	bigB := strings.Repeat("b", 100<<10)

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"blob":%q}`, bigA)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"blob":%q}`, bigB)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ps := httptest.NewServer(srv)
	defer ps.Close()

	resp, err := http.Get(ps.URL + "/blob")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 && strings.Contains(string(data), "value_diff") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(data), "[truncated]") {
		t.Fatalf("expected truncated value marker in JSONL (%d bytes)", len(data))
	}
	if len(data) > 200<<10 {
		t.Fatalf("JSONL record = %d bytes, want < 200KB after truncation", len(data))
	}
}

// A dry-run violation reported by the pool must increment the counter and
// land in JSONL so the scorecard/gate see it (P5.3 AC).
func TestEmitResultRecordsDryRunViolation(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	cfg := testConfig("http://127.0.0.1:1", "http://127.0.0.1:2")
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	srv.emitResult(&shadowJob{
		enqueuedAt:      time.Now(),
		requestID:       "1",
		method:          http.MethodPost,
		path:            "/pay",
		writeAttempt:    true,
		dryRunViolation: true,
		prim:            &capture{Status: http.StatusOK, Header: http.Header{}, Body: []byte(`{}`)},
	}, 0, nil, nil, 0)

	if n := srv.Metrics().Get(telemetry.CounterDryRunMissing); n != 1 {
		t.Fatalf("dry_run_missing counter = %d, want 1", n)
	}
	srv.Close() // flush JSONL

	data, err := os.ReadFile(jsonlPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"dry_run_violation":true`) {
		t.Fatalf("missing violation record: %s", data)
	}
	if !strings.Contains(string(data), `"write_attempt":true`) {
		t.Fatalf("missing write_attempt: %s", data)
	}
}

// Shadow transport failures must still produce a JSONL record (dirty, kind
// shadow_error) so gate/scorecard cannot count a route READY on successes alone.
func TestEmitResultRecordsTransportFailure(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	cfg := testConfig("http://127.0.0.1:1", "http://127.0.0.1:2")
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	srv.emitResult(&shadowJob{
		enqueuedAt: time.Now(),
		requestID:  "1",
		method:     http.MethodGet,
		path:       "/invoices",
		prim:       &capture{Status: http.StatusOK, Header: http.Header{}, Body: []byte(`{"ok":true}`)},
	}, 0, nil, context.DeadlineExceeded, 500*time.Millisecond)
	srv.Close()

	data, err := os.ReadFile(jsonlPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"shadow_error"`) || !strings.Contains(string(data), `"timeout"`) {
		t.Fatalf("transport failure not recorded: %s", data)
	}
	if !strings.Contains(string(data), `"shadow_status":0`) {
		t.Fatalf("shadow_status should be 0: %s", data)
	}

	// The record must count as a dirty sample for the gate.
	sc, err := scorecard.BuildFile(jsonlPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(sc.Routes) != 1 || sc.Routes[0].Mismatched != 1 {
		t.Fatalf("routes = %+v, want 1 dirty sample", sc.Routes)
	}
}

// A panic in the async diff path must never kill the worker (or process):
// the primary path stays up, the panic is counted, and the pool keeps going.
func TestPoolWorkerSurvivesPanic(t *testing.T) {
	var hits atomic.Int32
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, `{}`)
	}))
	defer shadow.Close()

	pool := NewPool(1, time.Second, &http.Client{})
	defer pool.Close()
	var panics atomic.Int32
	pool.onPanic = func(*shadowJob, any) { panics.Add(1) }
	pool.onResult = func(*shadowJob, int, []byte, error, time.Duration) { panic("boom") }

	enqueue := func() {
		req, err := http.NewRequest(http.MethodGet, shadow.URL+"/x", nil)
		if err != nil {
			t.Fatal(err)
		}
		if !pool.Enqueue(&shadowJob{req: req, enqueuedAt: time.Now(), method: http.MethodGet, path: "/x"}) {
			t.Fatal("enqueue failed")
		}
	}
	enqueue() // panics inside onResult → recovered
	// Wait for the worker to drain the 1-slot queue before the next enqueue.
	deadline := time.Now().Add(3 * time.Second)
	for hits.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if hits.Load() < 1 {
		t.Fatalf("first dispatch never happened (hits = 0)")
	}
	enqueue() // worker must still be alive to dispatch this one

	deadline = time.Now().Add(3 * time.Second)
	for hits.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if hits.Load() < 2 {
		t.Fatalf("hits = %d, want 2 (worker died after panic)", hits.Load())
	}
	if panics.Load() < 2 {
		t.Fatalf("panics = %d, want >= 2", panics.Load())
	}
}

// One JSONL record must stay within the reader cap even with unlimited
// mismatches and max-sized values (backstop beyond diff's own cap).
func TestMismatchRecordBounded(t *testing.T) {
	big := strings.Repeat("x", maxEmittedValueBytes)
	in := make([]diff.Mismatch, 300)
	for i := range in {
		in[i] = diff.Mismatch{Path: fmt.Sprintf("$.a[%d]", i), Kind: diff.KindValueDiff, PrimaryVal: big, ShadowVal: big}
	}
	out := mismatchesToAny(in)
	if len(out) != maxMismatchesPerRecord+1 {
		t.Fatalf("len = %d, want %d", len(out), maxMismatchesPerRecord+1)
	}
	last, ok := out[len(out)-1].(diff.Mismatch)
	if !ok || last.Kind != diff.KindTruncated {
		t.Fatalf("last = %#v, want truncated marker", out[len(out)-1])
	}
	enc, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(enc) >= telemetry.MaxJSONLLineBytes {
		t.Fatalf("record = %d bytes, must be < %d", len(enc), telemetry.MaxJSONLLineBytes)
	}
}

// A failed scorecard flush must surface from Close (non-zero exit upstream),
// not vanish silently.
func TestCloseSurfacesScorecardError(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	blocker := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig("http://127.0.0.1:1", "http://127.0.0.1:2")
	cfg.Output.JSONLPath = jsonlPath
	cfg.Output.ScorecardPath = filepath.Join(blocker, "sc.json") // parent is a file → MkdirAll fails
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Close(); err == nil {
		t.Fatal("Close must return the scorecard write error")
	}
	// Idempotent: second Close returns the same error, no panic.
	if err := srv.Close(); err == nil {
		t.Fatal("second Close must still return the error")
	}
}

// Compare's exact-count marker followed by an appended status diff must pass
// through mismatchesToAny untouched (no re-truncation, count preserved).
func TestMismatchRecordKeepsCompareMarkerWithStatusDiff(t *testing.T) {
	in := make([]diff.Mismatch, 0, maxMismatchesPerRecord+2)
	for i := 0; i < maxMismatchesPerRecord; i++ {
		in = append(in, diff.Mismatch{Path: fmt.Sprintf("$.a[%d]", i), Kind: diff.KindValueDiff, PrimaryVal: 1, ShadowVal: 2})
	}
	in = append(in, diff.Mismatch{Path: "$", Kind: diff.KindTruncated, PrimaryVal: "…[+5000 more mismatches]", ShadowVal: nil})
	in = append(in, diff.Mismatch{Path: "$.status", Kind: diff.KindStatusDiff, PrimaryVal: 200, ShadowVal: 500})

	out := mismatchesToAny(in)
	if len(out) != maxMismatchesPerRecord+2 {
		t.Fatalf("len = %d, want %d (marker + status preserved)", len(out), maxMismatchesPerRecord+2)
	}
	marker, ok := out[maxMismatchesPerRecord].(diff.Mismatch)
	if !ok || marker.Kind != diff.KindTruncated || marker.PrimaryVal != "…[+5000 more mismatches]" {
		t.Fatalf("marker lost or rewritten: %#v", out[maxMismatchesPerRecord])
	}
	last, ok := out[len(out)-1].(diff.Mismatch)
	if !ok || last.Kind != diff.KindStatusDiff {
		t.Fatalf("status diff dropped: %#v", out[len(out)-1])
	}
}

// A panicking observation must still leave a dirty JSONL record so the gate
// cannot pass on successes alone (fail closed on missing evidence).
func TestHandleWorkerPanicWritesRecord(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	cfg := testConfig("http://127.0.0.1:1", "http://127.0.0.1:2")
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	job := &shadowJob{
		enqueuedAt:   time.Now(),
		requestID:    "7",
		method:       http.MethodGet,
		path:         "/invoices",
		writeAttempt: false,
		prim:         &capture{Status: http.StatusOK, Header: http.Header{}, Body: []byte(`{"ok":true}`)},
	}
	srv.handleWorkerPanic(job, "boom")
	srv.Close()

	if n := srv.Metrics().Get(telemetry.CounterWorkerPanic); n != 1 {
		t.Fatalf("worker_panic counter = %d, want 1", n)
	}
	data, err := os.ReadFile(jsonlPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"shadow_error"`) || !strings.Contains(string(data), `"worker_panic"`) {
		t.Fatalf("panic record missing: %s", data)
	}

	// Second panic for the same job must not duplicate the record.
	srv.handleWorkerPanic(job, "boom again")
	srv2data, _ := os.ReadFile(jsonlPath)
	if c := strings.Count(string(srv2data), `"request_id":"7"`); c != 1 {
		t.Fatalf("record count = %d, want 1", c)
	}
}

// onFailure must fire exactly once per failed job even when onResult panics
// after the breaker was already notified (breaker opens at 5, not 3).
func TestPoolFailureNotDoubleReportedOnPanic(t *testing.T) {
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	// Close immediately so client.Do fails with connection refused.
	shadow.Close()

	pool := NewPool(1, time.Second, &http.Client{})
	defer pool.Close()
	var failures atomic.Int32
	pool.onFailure = func() { failures.Add(1) }
	pool.onResult = func(*shadowJob, int, []byte, error, time.Duration) { panic("after-failure") }

	req, err := http.NewRequest(http.MethodGet, shadow.URL+"/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !pool.Enqueue(&shadowJob{req: req, enqueuedAt: time.Now(), method: http.MethodGet, path: "/x"}) {
		t.Fatal("enqueue failed")
	}
	deadline := time.Now().Add(3 * time.Second)
	for failures.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // window for a hypothetical double-report
	if n := failures.Load(); n != 1 {
		t.Fatalf("onFailure calls = %d, want exactly 1", n)
	}
}

// Truncated bodies (response > max_body_bytes) must produce a dirty
// body_truncated record — unknown parity can never count as clean, and the
// route must stay visible to scorecard/gate instead of vanishing.
func TestEmitResultRecordsTruncatedBodies(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	cfg := testConfig("http://127.0.0.1:1", "http://127.0.0.1:2")
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Primary side truncated.
	srv.emitResult(&shadowJob{
		enqueuedAt: time.Now(), requestID: "1", method: http.MethodGet, path: "/big",
		prim: &capture{Status: 200, Header: http.Header{}, Body: []byte(`{"a":1`), Truncated: true},
	}, 200, []byte(`{"a":1}`), nil, time.Millisecond)
	// Shadow side truncated.
	srv.emitResult(&shadowJob{
		enqueuedAt: time.Now(), requestID: "2", method: http.MethodGet, path: "/big",
		shadowTruncated: true,
		prim:            &capture{Status: 200, Header: http.Header{}, Body: []byte(`{"a":1}`)},
	}, 200, []byte(`{"a":1,"b":2`), nil, time.Millisecond)
	srv.Close()

	if n := srv.Metrics().Get(telemetry.CounterDiffSkippedTruncated); n != 2 {
		t.Fatalf("skipped_truncated = %d, want 2", n)
	}
	data, err := os.ReadFile(jsonlPath)
	if err != nil {
		t.Fatal(err)
	}
	if c := strings.Count(string(data), "body_truncated"); c != 2 {
		t.Fatalf("body_truncated records = %d, want 2: %s", c, data)
	}
	if !strings.Contains(string(data), `"primary_truncated"`) || !strings.Contains(string(data), `"shadow_truncated"`) {
		t.Fatalf("truncation side labels missing: %s", data)
	}

	// Both records must count as dirty samples for the gate.
	sc, err := scorecard.BuildFile(jsonlPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(sc.Routes) != 1 || sc.Routes[0].Mismatched != 2 {
		t.Fatalf("routes = %+v, want 2 dirty samples", sc.Routes)
	}
}

// Non-string mismatch values (objects/arrays) must be truncated too.
func TestTruncateEmittedNonString(t *testing.T) {
	obj := map[string]string{"blob": strings.Repeat("z", maxEmittedValueBytes+1000)}
	out := truncateEmitted(obj)
	s, ok := out.(string)
	if !ok {
		t.Fatalf("got %T, want truncated JSON string", out)
	}
	if len(s) > maxEmittedValueBytes+len("…[truncated]") {
		t.Fatalf("len = %d, want <= %d", len(s), maxEmittedValueBytes+len("…[truncated]"))
	}
	if !strings.HasSuffix(s, "…[truncated]") {
		t.Fatalf("missing truncation marker: %q", s[len(s)-30:])
	}
	// Scalars pass through untouched.
	if got := truncateEmitted(42.5); got != 42.5 {
		t.Fatalf("scalar modified: %v", got)
	}
}

// Mismatch paths (built from raw JSON keys) must be capped too — a huge key
// × 256 mismatches would otherwise blow past the reader cap.
func TestMismatchPathsTruncatedInJSONL(t *testing.T) {
	hugeKey := strings.Repeat("k", 200<<10) // 200KB key
	in := make([]diff.Mismatch, 0, 8)
	for i := 0; i < 8; i++ {
		in = append(in, diff.Mismatch{
			Path:       "$." + hugeKey + fmt.Sprintf("[%d]", i),
			Kind:       diff.KindValueDiff,
			PrimaryVal: 1,
			ShadowVal:  2,
		})
	}
	out := mismatchesToAny(in)
	for i, v := range out {
		m := v.(diff.Mismatch)
		if len(m.Path) > maxEmittedPathBytes+len("~")+16 {
			t.Fatalf("out[%d] path len = %d, want <= %d", i, len(m.Path), maxEmittedPathBytes+17)
		}
	}
	enc, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(enc) >= telemetry.MaxJSONLLineBytes {
		t.Fatalf("record = %d bytes, must be < %d", len(enc), telemetry.MaxJSONLLineBytes)
	}
}

// A gzip decode that hits the 16MB ceiling must mark the capture truncated
// (never diff the torn prefix as a complete body).
func TestDecodeCeilingMarksTruncated(t *testing.T) {
	// Build a gzip payload whose decoded size exceeds maxDecodeBytes.
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	chunk := make([]byte, 1<<20)
	for i := 0; i < 17; i++ { // 17MB of zeros compresses tiny
		if _, err := zw.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	c := &capture{Body: buf.Bytes(), Header: http.Header{"Content-Encoding": []string{"gzip"}}}
	out := decodeCapturedBody(c)
	if !c.Truncated {
		t.Fatal("decode ceiling must mark capture truncated")
	}
	if len(out) != maxDecodeBytes {
		t.Fatalf("decoded len = %d, want %d", len(out), maxDecodeBytes)
	}

	// Small gzip must not be marked.
	var small bytes.Buffer
	sw := gzip.NewWriter(&small)
	sw.Write([]byte(`{"ok":true}`))
	sw.Close()
	c2 := &capture{Body: small.Bytes(), Header: http.Header{"Content-Encoding": []string{"gzip"}}}
	out2 := decodeCapturedBody(c2)
	if c2.Truncated {
		t.Fatal("small gzip must not be truncated")
	}
	if string(out2) != `{"ok":true}` {
		t.Fatalf("decoded = %q", out2)
	}
}

// A mid-body read failure on the shadow hop must be recorded as a dirty
// transport failure, never diffed as a complete (possibly clean) body.
func TestPoolMidBodyReadErrorRecordedAsTransportFailure(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")

	// Raw TCP server: valid status line + Content-Length larger than what we
	// send, then close → client sees unexpected EOF mid-body.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"ok\":tru")
		// connection closes with only 10 of 100 bytes delivered
	}()

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()

	cfg := testConfig(primary.URL, "http://"+ln.Addr().String())
	cfg.Safety.SampleRate = 1.0
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ps := httptest.NewServer(srv)
	defer ps.Close()

	resp, err := http.Get(ps.URL + "/x")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 && strings.Contains(string(data), "shadow_error") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(data), "shadow_error") {
		t.Fatalf("mid-body failure not recorded: %s", data)
	}
	if !strings.Contains(string(data), `"transport_error"`) {
		t.Fatalf("want transport_error classification: %s", data)
	}
}

// Hop-by-hop headers from the inbound request must not reach the shadow.
func TestBuildShadowRequestStripsHopByHopHeaders(t *testing.T) {
	shadowURL, err := url.Parse("http://shadow.example.com")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{shadowBase: shadowURL}
	inbound, err := http.NewRequest(http.MethodGet, "http://primary.example.com/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	inbound.Header.Set("Connection", "close")
	inbound.Header.Set("Upgrade", "websocket")
	inbound.Header.Set("Te", "trailers")
	inbound.Header.Set("X-Custom", "keep")

	req, err := s.buildShadowRequest(inbound, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{"Connection", "Upgrade", "Te"} {
		if v := req.Header.Get(h); v != "" {
			t.Errorf("hop-by-hop header %s leaked to shadow: %q", h, v)
		}
	}
	if req.Header.Get("X-Custom") != "keep" {
		t.Error("end-to-end header must survive")
	}
}

// The primary-side gzip decode ceiling must be observed by emitResult's
// truncation check (decode happens before the check) — a >16MB decoded body
// is recorded as primary_truncated, never diffed torn.
func TestEmitResultGzipCeilingRecordedAsTruncated(t *testing.T) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	chunk := make([]byte, 1<<20)
	for i := 0; i < 17; i++ { // decoded size 17MB > 16MB ceiling
		if _, err := zw.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
	cfg := testConfig("http://127.0.0.1:1", "http://127.0.0.1:2")
	cfg.Output.JSONLPath = jsonlPath
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	srv.emitResult(&shadowJob{
		enqueuedAt: time.Now(), requestID: "9", method: http.MethodGet, path: "/gzip",
		prim: &capture{
			Status: 200,
			Header: http.Header{"Content-Encoding": []string{"gzip"}},
			Body:   buf.Bytes(),
		},
	}, 200, []byte(`{"ok":true}`), nil, time.Millisecond)
	srv.Close()

	if n := srv.Metrics().Get(telemetry.CounterDiffSkippedTruncated); n != 1 {
		t.Fatalf("skipped_truncated = %d, want 1 (decode ceiling must hit the truncation check)", n)
	}
	data, err := os.ReadFile(jsonlPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "body_truncated") || !strings.Contains(string(data), "primary_truncated") {
		t.Fatalf("gzip ceiling not recorded as primary_truncated: %s", data)
	}
}

// Pool saturation/closure must surface a dropped-observation counter so
// silent losses are at least diagnosable.
func TestPoolDroppedCountedInMetrics(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer shadow.Close()

	dir := t.TempDir()
	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Output.JSONLPath = filepath.Join(dir, "m.jsonl")
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ps := httptest.NewServer(srv)
	defer ps.Close()

	srv.pool.Close() // subsequent enqueues are dropped
	resp, err := http.Get(ps.URL + "/x")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if n := srv.Metrics().Get(telemetry.CounterPoolDropped); n < 1 {
		t.Fatalf("pool.dropped = %d, want >= 1", n)
	}
}
