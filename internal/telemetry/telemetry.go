// Package telemetry emits structured JSONL mismatch logs and counters.
package telemetry

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DiffResult is one request-level comparison outcome written as a JSONL line.
type DiffResult struct {
	RequestID        string    `json:"request_id"`
	TraceID          string    `json:"trace_id,omitempty"`
	Method           string    `json:"method"`
	Path             string    `json:"path"`
	PrimaryStatus    int       `json:"primary_status"`
	ShadowStatus     int       `json:"shadow_status"`
	LatencyDeltaMS   int64     `json:"latency_delta_ms"`
	PrimaryLatencyMS int64     `json:"primary_latency_ms"`
	ShadowLatencyMS  int64     `json:"shadow_latency_ms"`
	QueueWaitMS      int64     `json:"queue_wait_ms"`
	WriteAttempt     bool      `json:"write_attempt,omitempty"`
	DryRunViolation  bool      `json:"dry_run_violation,omitempty"`
	Mismatches       []any     `json:"mismatches"`
	EmittedAt        time.Time `json:"emitted_at"`
}

// Counter names required by the PRD / backlog.
const (
	CounterMismatch             = "shadow.diff.mismatch"
	CounterSkippedOversized     = "shadow.skipped.oversized"
	CounterShadowSkipped        = "shadow.skipped"
	CounterSideEffectDispatched = "shadow.side_effect.dispatched"
	CounterDryRunMissing        = "shadow.side_effect.dry_run_missing"
	CounterWorkerPanic          = "shadow.worker_panic"
	CounterDiffSkippedTruncated = "shadow.diff.skipped_truncated"
	CounterPoolDropped          = "shadow.pool.dropped"
)

// MaxJSONLLineBytes bounds one JSONL record when parsing. The proxy can
// legitimately emit a line carrying mismatch values from two decoded bodies
// (each capped by max_body_bytes and the 16MB gzip decode ceiling), so the
// historical 4MB scanner cap aborted denoise/scorecard/gate on legal input.
const MaxJSONLLineBytes = 64 << 20 // 64MB

// Metrics is a minimal counter registry (OTLP export lands with the OTel SDK
// wiring; names and cardinality match the PRD).
type Metrics struct {
	mu     sync.Mutex
	counts map[string]*atomic.Int64
	// Sink, when non-nil, receives increment events (tests / OTel bridge).
	Sink func(name string, n int64)
}

// NewMetrics builds an empty registry.
func NewMetrics() *Metrics {
	return &Metrics{counts: make(map[string]*atomic.Int64)}
}

// Inc adds n to the named counter.
func (m *Metrics) Inc(name string, n int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	c, ok := m.counts[name]
	if !ok {
		c = &atomic.Int64{}
		m.counts[name] = c
	}
	m.mu.Unlock()
	c.Add(n)
	if m.Sink != nil {
		m.Sink(name, n)
	}
}

// Get returns the current counter value (0 if unseen).
func (m *Metrics) Get(name string) int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.counts[name]; ok {
		return c.Load()
	}
	return 0
}

// JSONLWriter appends one JSON object per line. Safe for concurrent use.
type JSONLWriter struct {
	mu  sync.Mutex
	w   io.Writer
	enc *json.Encoder
	// OwnsClose is true when the writer opened the file.
	owns io.Closer
	// err is the first sticky write/close failure so shutdown can surface
	// it (exit non-zero) instead of silently losing records.
	err error
}

// NewJSONLWriter wraps w.
func NewJSONLWriter(w io.Writer) *JSONLWriter {
	enc := json.NewEncoder(w)
	return &JSONLWriter{w: w, enc: enc}
}

// OpenJSONL creates/opens path for append.
func OpenJSONL(path string) (*JSONLWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open jsonl: %w", err)
	}
	return &JSONLWriter{w: f, enc: json.NewEncoder(f), owns: f}, nil
}

// Write encodes one result as a single JSONL line.
func (j *JSONLWriter) Write(result *DiffResult) error {
	if result.EmittedAt.IsZero() {
		result.EmittedAt = time.Now().UTC()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.enc.Encode(result); err != nil {
		if j.err == nil {
			j.err = err
		}
		return err
	}
	return nil
}

// Close closes the underlying file if this writer owns it.
func (j *JSONLWriter) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.owns != nil {
		if err := j.owns.Close(); err != nil && j.err == nil {
			j.err = err
		}
	}
	return j.err
}

// Err returns the first sticky write/close error, if any.
func (j *JSONLWriter) Err() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.err
}

// HasMoreNonEmpty reports whether the scanner has another non-blank line.
// It lets callers distinguish a torn final line (crash/disk-full mid-write —
// skip with a warning) from interior corruption (fail closed).
func HasMoreNonEmpty(sc *bufio.Scanner) bool {
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			return true
		}
	}
	return false
}
