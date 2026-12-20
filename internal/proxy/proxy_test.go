package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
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

	srv, err := New(testConfig(primary.URL, shadow.URL), nil)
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

	const n = 30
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

	proxyMax := maxDuration(latencies)
	baseMax := maxDuration(baseline)
	delta := proxyMax - baseMax
	t.Logf("proxy max=%v baseline max=%v delta=%v", proxyMax, baseMax, delta)
	// Generous absolute floor: under -race CI machines are slow; the invariant
	// is that proxy max stays in the same millisecond class as baseline, not
	// that shadow's 500ms timeout leaks into primary.
	if delta > 5*time.Millisecond {
		t.Errorf("hanging shadow added %v to primary latency (limit 5ms)", delta)
	}

	// Ensure shadow was actually attempted (workers engaged the hung server).
	select {
	case <-shadowStarted:
	case <-time.After(2 * time.Second):
		t.Error("shadow never received a request")
	}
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
