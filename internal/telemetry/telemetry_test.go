package telemetry

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestJSONLWriterOneLinePerResult(t *testing.T) {
	var buf bytes.Buffer
	w := NewJSONLWriter(&buf)
	if err := w.Write(&DiffResult{RequestID: "r1", Method: "GET", Path: "/a"}); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(&DiffResult{RequestID: "r2", Method: "GET", Path: "/b"}); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %d", len(lines))
	}
	var r DiffResult
	if err := json.Unmarshal([]byte(lines[0]), &r); err != nil {
		t.Fatal(err)
	}
	if r.RequestID != "r1" || r.EmittedAt.IsZero() {
		t.Fatalf("got %+v", r)
	}
}

func TestJSONLAppendFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m.jsonl")
	w, err := OpenJSONL(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(&DiffResult{RequestID: "a"}); err != nil {
		t.Fatal(err)
	}
	w.Close()

	w2, err := OpenJSONL(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.Write(&DiffResult{RequestID: "b"}); err != nil {
		t.Fatal(err)
	}
	w2.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(data), "\n"); n != 2 {
		t.Fatalf("lines = %d, want 2", n)
	}
}

func TestMetricsCounters(t *testing.T) {
	m := NewMetrics()
	var mu sync.Mutex
	events := map[string]int64{}
	m.Sink = func(name string, n int64) {
		mu.Lock()
		events[name] += n
		mu.Unlock()
	}
	m.Inc(CounterMismatch, 1)
	m.Inc(CounterMismatch, 2)
	m.Inc(CounterSkippedOversized, 1)
	if m.Get(CounterMismatch) != 3 {
		t.Errorf("mismatch = %d", m.Get(CounterMismatch))
	}
	if m.Get(CounterSkippedOversized) != 1 {
		t.Errorf("oversized = %d", m.Get(CounterSkippedOversized))
	}
	if m.Get("unknown") != 0 {
		t.Error("unknown should be 0")
	}
}
