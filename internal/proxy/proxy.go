package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
	"github.com/your-org/shadow-diff/internal/diff"
	"github.com/your-org/shadow-diff/internal/safety"
	"github.com/your-org/shadow-diff/internal/scorecard"
	"github.com/your-org/shadow-diff/internal/telemetry"
)

// Server is the shadow-diff reverse proxy: the primary path is synchronous
// and zero-delay; shadow dispatch is async behind a bounded pool.
type Server struct {
	cfg          *config.Config
	primary      *httputil.ReverseProxy
	shadowBase   *url.URL
	pool         *Pool
	guard        safety.Guard
	breaker      *safety.Breaker
	log          *slog.Logger
	dryRunHeader string
	allowMut     bool
	traceHeader  string
	diffOpts     diff.Options
	jsonl        *telemetry.JSONLWriter
	metrics      *telemetry.Metrics
	requestID    atomic.Uint64
	closeOnce    sync.Once
	closeErr     error
}

// New builds a Server from validated config.
func New(cfg *config.Config, log *slog.Logger) (*Server, error) {
	if log == nil {
		log = slog.Default()
	}
	primaryURL, err := url.Parse(cfg.PrimaryURL)
	if err != nil {
		return nil, err
	}
	shadowBase, err := url.Parse(cfg.ShadowURL)
	if err != nil {
		return nil, err
	}

	// Open telemetry sinks before starting workers so failures don't leak goroutines.
	jsonl, err := telemetry.OpenJSONL(cfg.Output.JSONLPath)
	if err != nil {
		return nil, err
	}

	proxy := httputil.NewSingleHostReverseProxy(primaryURL)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Error("primary upstream error", "err", err, "path", r.URL.Path)
		w.WriteHeader(http.StatusBadGateway)
	}

	breaker := safety.NewBreaker(safety.DefaultFailureThreshold, safety.DefaultSuccessThreshold, safety.DefaultOpenTimeout)
	static := safety.NewStaticGuard(cfg.Safety.SampleRate, cfg.Safety.AllowMutations, cfg.Safety.DryRunHeader)

	pool := NewPool(cfg.Safety.MaxConcurrentShadow, cfg.ShadowTimeout(), &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Safety.MaxConcurrentShadow * 2,
			MaxIdleConnsPerHost: cfg.Safety.MaxConcurrentShadow * 2,
			IdleConnTimeout:     30 * time.Second,
		},
	})
	pool.maxBody = cfg.Safety.MaxBodyBytes
	pool.onSuccess = breaker.RecordSuccess
	pool.onFailure = breaker.RecordFailure

	traceHeader := cfg.Output.TraceHeader
	if traceHeader == "" {
		traceHeader = config.DefaultTraceHeader
	}

	s := &Server{
		cfg:          cfg,
		primary:      proxy,
		shadowBase:   shadowBase,
		pool:         pool,
		guard:        safety.WithBreaker(static, breaker),
		breaker:      breaker,
		log:          log,
		dryRunHeader: cfg.Safety.DryRunHeader,
		allowMut:     cfg.Safety.AllowMutations,
		traceHeader:  traceHeader,
		jsonl:        jsonl,
		metrics:      telemetry.NewMetrics(),
		diffOpts: diff.Options{
			IgnorePaths:    cfg.Diff.IgnorePaths,
			SortBy:         cfg.Diff.SortBy,
			FloatTolerance: cfg.Diff.FloatTolerance,
			PIIPaths:       cfg.Diff.PIIPaths,
			MaxMismatches:  maxMismatchesPerRecord,
			HashPII:        diff.HasherFromPaths(cfg.Diff.PIIPaths),
		},
	}
	pool.onResult = s.emitResult
	pool.onPanic = s.handleWorkerPanic
	return s, nil
}

// ServeHTTP serves the primary path and, when eligible, enqueues async shadow work.
// Method-ineligible requests stream straight through with no body buffering
// and no tee. Guard rejections (sampling/breaker/GraphQL) may buffer up to
// max_body_bytes first — mutation detection needs the request body — but
// still skip the tee and dispatch nothing.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	maxBody := s.cfg.Safety.MaxBodyBytes
	method := strings.ToUpper(r.Method)
	readOnly := method == http.MethodGet || method == http.MethodHead

	// Fail-closed fast path: non-GET/HEAD can never be shadowed unless both
	// allow_mutations and dry_run_header are configured. Stream without capture.
	if !readOnly && (!s.allowMut || s.dryRunHeader == "") {
		s.metrics.Inc(telemetry.CounterShadowSkipped, 1)
		s.primary.ServeHTTP(w, r)
		return
	}

	var reqBody []byte
	skipShadow := false
	oversized := false

	// Buffer request body only when a shadow is plausibly eligible.
	// ContentLength == 0 → nothing to read; -1 (chunked) and >0 need a read.
	if r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 {
		buf, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		switch {
		case err != nil:
			// Partial read: reattach buffered prefix + remaining stream so the
			// primary still receives the full body; never shadow a torn body.
			s.log.Warn("request body read failed; serving primary without shadow", "err", err)
			r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(buf), r.Body))
			skipShadow = true
		case int64(len(buf)) > maxBody:
			oversized = true
			r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(buf), r.Body))
		default:
			reqBody = buf
			r.Body = io.NopCloser(bytes.NewReader(buf))
			r.ContentLength = int64(len(buf))
			r.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(buf)), nil
			}
		}
	}

	if skipShadow {
		s.primary.ServeHTTP(w, r)
		return
	}
	if oversized {
		s.metrics.Inc(telemetry.CounterSkippedOversized, 1)
		s.primary.ServeHTTP(w, r)
		return
	}

	// Eligibility (method already OK for mutations path; includes GraphQL,
	// sampling, circuit breaker). If not shadowing, skip the tee entirely.
	if ok, reason := s.guard.ShouldShadow(r, reqBody); !ok {
		s.metrics.Inc(telemetry.CounterShadowSkipped, 1)
		if reason != safety.ReasonNotSampled && reason != safety.ReasonCircuitOpen {
			s.log.Debug("shadow skipped", "reason", reason, "method", r.Method, "path", r.URL.Path)
		}
		s.primary.ServeHTTP(w, r)
		return
	}

	// Resolve dual-hop trace ID: reuse client W3C trace-id or configured header,
	// else mint one. Sanitize before it hits either hop or JSONL.
	traceID := resolveTraceID(r, s.traceHeader)
	// Inject on the primary request (ReverseProxy forwards inbound headers).
	r.Header.Set(s.traceHeader, traceID)

	tee := newCappedTeeWriter(w, int(maxBody))
	primaryStart := time.Now()
	s.primary.ServeHTTP(tee, r)
	primaryLatency := time.Since(primaryStart)
	prim := tee.snapshot()
	if prim == nil {
		return
	}

	shadowReq, err := s.buildShadowRequest(r, reqBody)
	if err != nil {
		releaseCapture(prim)
		s.log.Warn("skip shadow: build request failed", "err", err)
		return
	}
	shadowReq.Header.Set(s.traceHeader, traceID)
	if s.allowMut && s.dryRunHeader != "" {
		shadowReq.Header.Set(s.dryRunHeader, "true")
	}

	// P5.3 side-effect census: non-GET/HEAD or GraphQL mutation payloads.
	// The dry-run marker itself is verified by the pool at dispatch time
	// (fail-closed: unmarked writes are never sent and are recorded as
	// dry_run_violation there).
	writeAttempt := false
	if s.allowMut {
		m := strings.ToUpper(r.Method)
		if m != http.MethodGet && m != http.MethodHead {
			writeAttempt = true
		} else if safety.IsGraphQLMutationRequest(r, reqBody) {
			writeAttempt = true
		}
	}

	rid := fmt.Sprintf("%d", s.requestID.Add(1))
	if v := r.Header.Get("X-Request-Id"); v != "" && len(v) <= 128 {
		rid = v
	}

	if !s.pool.Enqueue(&shadowJob{
		req:          shadowReq,
		body:         reqBody,
		prim:         prim,
		enqueuedAt:   time.Now(),
		requestID:    rid,
		traceID:      traceID,
		primaryLat:   primaryLatency,
		method:       r.Method,
		path:         r.URL.Path,
		writeAttempt: writeAttempt,
		dryRunHeader: s.dryRunHeader,
	}) {
		// Pool full or closed: this goroutine still owns the capture.
		s.metrics.Inc(telemetry.CounterPoolDropped, 1)
		releaseCapture(prim)
		return
	}
}

// resolveTraceID prefers an inbound W3C traceparent trace-id (hex 32), then the
// configured correlation header, else a new hex ID. Always sanitized.
func resolveTraceID(r *http.Request, traceHeader string) string {
	// W3C traceparent is exactly 55 chars: "00-" + 32hex + "-" + 16hex + "-" + 2hex
	if tp := r.Header.Get("traceparent"); len(tp) == 55 && tp[2] == '-' && tp[35] == '-' {
		tid := tp[3:35]
		if s := sanitizeTraceID(tid); s != "" && len(s) == 32 {
			return s
		}
	}
	if v := r.Header.Get(traceHeader); v != "" {
		if s := sanitizeTraceID(v); s != "" {
			return s
		}
	}
	// Mint a 16-byte hex ID (32 chars).
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// sanitizeTraceID allows only [A-Za-z0-9._:-] and caps length at 128.
// Empty when nothing usable remains.
func sanitizeTraceID(s string) string {
	if s == "" || len(s) > 128 {
		return ""
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == ':':
			b.WriteByte(c)
		default:
			// drop disallowed (inject risk / header unsafe)
		}
	}
	if b.Len() == 0 || b.Len() > 128 {
		return ""
	}
	return b.String()
}

func (s *Server) buildShadowRequest(r *http.Request, body []byte) (*http.Request, error) {
	u := *s.shadowBase
	u.Path = singleJoiningSlash(s.shadowBase.Path, r.URL.Path)
	u.RawQuery = r.URL.RawQuery

	req, err := http.NewRequest(r.Method, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header = r.Header.Clone()
	req.Host = s.shadowBase.Host
	// Strip hop-by-hop headers (RFC 7230 §6.1). ReverseProxy removes them
	// for the primary hop only; the shadow must not inherit Connection,
	// Upgrade, TE, etc. from the inbound request.
	for _, h := range hopByHopHeaders {
		req.Header.Del(h)
	}
	// Always ask the shadow for an identity body so structural diff sees JSON,
	// not a second gzip stream (Transport will not auto-decode cloned headers).
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Del("Content-Encoding")
	if len(body) > 0 {
		req.ContentLength = int64(len(body))
	}
	return req, nil
}

// Close waits for in-flight shadow dispatches, then closes the JSONL writer.
// If output.scorecard_path is set, a scorecard JSON is written from the log.
// Idempotent; returns the scorecard build/write error so shutdown can surface
// a non-zero exit instead of silently losing the artifact.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.pool.Wait()
		if s.jsonl != nil {
			if err := s.jsonl.Close(); err != nil && s.closeErr == nil {
				s.closeErr = fmt.Errorf("jsonl: %w", err)
			}
		}
		if s.cfg.Output.ScorecardPath != "" && s.cfg.Output.JSONLPath != "" {
			sc, err := scorecard.BuildFile(s.cfg.Output.JSONLPath)
			if err != nil {
				s.closeErr = fmt.Errorf("scorecard build: %w", err)
			} else if err := sc.WriteJSON(s.cfg.Output.ScorecardPath); err != nil {
				s.closeErr = fmt.Errorf("scorecard write: %w", err)
			}
		}
	})
	return s.closeErr
}

// handleWorkerPanic keeps the shadow worker alive after a panic in the async
// diff path — the primary response must never die with it (AGENTS.md rule 2).
// It also writes a minimal dirty record so a panicking observation cannot
// vanish from the corpus and let the gate pass on successes alone.
func (s *Server) handleWorkerPanic(job *shadowJob, r any) {
	// Registered first so even a panicking log handler cannot escape this
	// handler while we are already inside dispatch's recover-defer.
	defer func() { _ = recover() }()
	s.log.Error("shadow worker panic recovered", "panic", fmt.Sprint(r))
	s.metrics.Inc(telemetry.CounterWorkerPanic, 1)
	// Fail closed: a panicking observation still leaves a dirty record so the
	// gate cannot pass on successes alone. Write directly — re-entering
	// emitResult would re-run the code that panicked.
	if job == nil || job.prim == nil || job.recorded {
		return
	}
	s.markDispatched(job)
	job.recorded = true
	if err := s.jsonl.Write(&telemetry.DiffResult{
		RequestID:        job.requestID,
		TraceID:          job.traceID,
		Method:           job.method,
		Path:             job.path,
		PrimaryStatus:    job.prim.Status,
		ShadowStatus:     0,
		QueueWaitMS:      time.Since(job.enqueuedAt).Milliseconds(),
		PrimaryLatencyMS: job.primaryLat.Milliseconds(),
		WriteAttempt:     job.writeAttempt,
		Mismatches: []any{diff.Mismatch{
			Path:       "$.shadow",
			Kind:       diff.KindShadowError,
			PrimaryVal: nil,
			ShadowVal:  "worker_panic",
		}},
	}); err != nil {
		s.log.Error("jsonl write failed", "err", err)
	}
}

// Breaker exposes the shadow circuit breaker (tests/metrics).
func (s *Server) Breaker() *safety.Breaker { return s.breaker }

// Metrics exposes counters (tests/OTel bridge).
func (s *Server) Metrics() *telemetry.Metrics { return s.metrics }

// emitResult compares primary/shadow and writes JSONL + counters (async worker).
func (s *Server) emitResult(job *shadowJob, shadowStatus int, shadowBody []byte, shadowErr error, shadowLatency time.Duration) {
	prim := job.prim
	if prim == nil {
		return
	}
	// Contract breach recorded by the pool at dispatch time: the shadow write
	// was never sent because the dry-run marker was missing. Persist it so the
	// scorecard/gate see the violation; never dispatch unmarked writes.
	if job.dryRunViolation {
		s.metrics.Inc(telemetry.CounterDryRunMissing, 1)
		job.recorded = true
		if err := s.jsonl.Write(&telemetry.DiffResult{
			RequestID:        job.requestID,
			TraceID:          job.traceID,
			Method:           job.method,
			Path:             job.path,
			PrimaryStatus:    prim.Status,
			ShadowStatus:     0,
			QueueWaitMS:      time.Since(job.enqueuedAt).Milliseconds(),
			PrimaryLatencyMS: job.primaryLat.Milliseconds(),
			WriteAttempt:     true,
			DryRunViolation:  true,
			Mismatches:       []any{},
		}); err != nil {
			s.log.Error("jsonl write failed", "err", err)
		}
		return
	}
	if shadowErr != nil || shadowStatus == 0 {
		// Transport failure (timeout/refused): record the missing evidence as
		// a dirty observation. Skipping the record would let a route whose
		// shadow times out half the time reach GATE READY on the successes
		// alone. Never embed the raw error — it may carry URLs/query PII.
		errKind := "transport_error"
		var ne net.Error
		if errors.Is(shadowErr, context.DeadlineExceeded) || (errors.As(shadowErr, &ne) && ne.Timeout()) {
			errKind = "timeout"
		}
		s.markDispatched(job)
		job.recorded = true
		result := &telemetry.DiffResult{
			RequestID:        job.requestID,
			TraceID:          job.traceID,
			Method:           job.method,
			Path:             job.path,
			PrimaryStatus:    prim.Status,
			ShadowStatus:     0,
			LatencyDeltaMS:   shadowLatency.Milliseconds() - job.primaryLat.Milliseconds(),
			PrimaryLatencyMS: job.primaryLat.Milliseconds(),
			ShadowLatencyMS:  shadowLatency.Milliseconds(),
			QueueWaitMS:      time.Since(job.enqueuedAt).Milliseconds(),
			WriteAttempt:     job.writeAttempt,
			Mismatches: []any{diff.Mismatch{
				Path:       "$.shadow",
				Kind:       diff.KindShadowError,
				PrimaryVal: nil,
				ShadowVal:  errKind,
			}},
		}
		s.metrics.Inc(telemetry.CounterMismatch, 1)
		if err := s.jsonl.Write(result); err != nil {
			s.log.Error("jsonl write failed", "err", err)
		}
		return
	}
	// Decode the primary capture first: a gzip decode that hits the 16MB
	// ceiling marks prim.Truncated, which the check below must see. (The
	// shadow body was already decoded in the pool.)
	primBody := decodeCapturedBody(prim)
	shadowDecoded := shadowBody

	// Bodies cut off at max_body_bytes (or the gzip decode ceiling) are torn
	// JSON: they cannot be compared. Record them as dirty with a distinct
	// kind — unknown parity must never count as a clean sample, and the route
	// stays visible to scorecard/gate instead of vanishing.
	if prim.Truncated || job.shadowTruncated {
		which := "shadow_truncated"
		switch {
		case prim.Truncated && job.shadowTruncated:
			which = "both_truncated"
		case prim.Truncated:
			which = "primary_truncated"
		}
		s.metrics.Inc(telemetry.CounterDiffSkippedTruncated, 1)
		s.metrics.Inc(telemetry.CounterMismatch, 1)
		s.markDispatched(job)
		job.recorded = true
		if err := s.jsonl.Write(&telemetry.DiffResult{
			RequestID:        job.requestID,
			TraceID:          job.traceID,
			Method:           job.method,
			Path:             job.path,
			PrimaryStatus:    prim.Status,
			ShadowStatus:     shadowStatus,
			LatencyDeltaMS:   shadowLatency.Milliseconds() - job.primaryLat.Milliseconds(),
			PrimaryLatencyMS: job.primaryLat.Milliseconds(),
			ShadowLatencyMS:  shadowLatency.Milliseconds(),
			QueueWaitMS:      time.Since(job.enqueuedAt).Milliseconds(),
			WriteAttempt:     job.writeAttempt,
			Mismatches: []any{diff.Mismatch{
				Path:       "$.shadow",
				Kind:       diff.KindBodyTruncated,
				PrimaryVal: nil,
				ShadowVal:  which,
			}},
		}); err != nil {
			s.log.Error("jsonl write failed", "err", err)
		}
		return
	}
	s.markDispatched(job)

	mismatches, err := diff.Compare(primBody, shadowDecoded, s.diffOpts)
	if err != nil {
		// Non-JSON (or still-unparseable): only emit when bytes actually differ.
		// Identical plain-text / gzip-of-same-content must not create noise.
		if bytes.Equal(primBody, shadowDecoded) || bytes.Equal(prim.Body, shadowBody) {
			mismatches = nil
		} else {
			mismatches = []diff.Mismatch{{
				Path:       job.path,
				Kind:       diff.KindTypeDiff,
				PrimaryVal: "unparseable",
				ShadowVal:  "unparseable",
			}}
		}
	}
	// Status divergence is always a mismatch even when bodies match
	// (e.g. both empty but primary 200 vs shadow 404). Appended after the
	// emit cap so it can never be re-truncated away.
	mismatchesAny := mismatchesToAny(mismatches)
	if prim.Status != shadowStatus {
		mismatchesAny = append(mismatchesAny, diff.Mismatch{
			Path:       "$.status",
			Kind:       diff.KindStatusDiff,
			PrimaryVal: prim.Status,
			ShadowVal:  shadowStatus,
		})
	}
	// Always record the observation (clean or dirty) so the scorecard can count
	// samples per route; denoise ignores records with zero mismatches.
	if len(mismatchesAny) > 0 {
		s.metrics.Inc(telemetry.CounterMismatch, 1)
	}
	queueWait := time.Since(job.enqueuedAt).Milliseconds()
	result := &telemetry.DiffResult{
		RequestID:        job.requestID,
		TraceID:          job.traceID,
		Method:           job.method,
		Path:             job.path,
		PrimaryStatus:    prim.Status,
		ShadowStatus:     shadowStatus,
		LatencyDeltaMS:   shadowLatency.Milliseconds() - job.primaryLat.Milliseconds(),
		PrimaryLatencyMS: job.primaryLat.Milliseconds(),
		ShadowLatencyMS:  shadowLatency.Milliseconds(),
		QueueWaitMS:      queueWait,
		WriteAttempt:     job.writeAttempt,
		DryRunViolation:  job.dryRunViolation,
		Mismatches:       mismatchesAny,
	}
	job.recorded = true
	if err := s.jsonl.Write(result); err != nil {
		s.log.Error("jsonl write failed", "err", err)
	}
}

// markDispatched increments the side-effect dispatch counter exactly once per
// job, and only when a non-violation JSONL record for that job is about to be
// written, so the counter and scorecard write_attempt counts stay aligned
// (dry-run violations are attempts that were deliberately NOT dispatched and
// are counted only by the scorecard).
func (s *Server) markDispatched(job *shadowJob) {
	if job.writeAttempt && !job.countedDispatched {
		job.countedDispatched = true
		s.metrics.Inc(telemetry.CounterSideEffectDispatched, 1)
	}
}

// decodeCapturedBody gunzips a capture when Content-Encoding says so.
// A decode that hits maxDecodeBytes marks the capture truncated so the torn
// body is never diffed as if complete.
func decodeCapturedBody(c *capture) []byte {
	out, truncated := decodeByContentEncoding(c.Body, c.Header.Get("Content-Encoding"))
	if truncated {
		c.Truncated = true
	}
	return out
}

// decodeByContentEncoding gunzips body when encoding indicates gzip
// (handles "gzip", "gzip, deflate", case variants). On decode failure the
// original bytes are returned. truncated reports that the decoded output hit
// maxDecodeBytes and is only a prefix of the real body.
func decodeByContentEncoding(body []byte, contentEncoding string) (out []byte, truncated bool) {
	enc := strings.ToLower(contentEncoding)
	if !strings.Contains(enc, "gzip") {
		return body, false
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return body, false
	}
	defer zr.Close()
	// Read one byte past the ceiling: hitting it exactly means the decoded
	// body was cut off (a plain LimitReader would return a clean EOF).
	decoded, err := io.ReadAll(io.LimitReader(zr, maxDecodeBytes+1))
	if err != nil {
		// Truncated/corrupt gzip: keep raw bytes rather than a torn decode.
		return body, false
	}
	if len(decoded) > maxDecodeBytes {
		return decoded[:maxDecodeBytes], true
	}
	return decoded, false
}

const maxDecodeBytes = 16 << 20 // 16MB decode ceiling (defense in depth)

// hopByHopHeaders per RFC 7230 §6.1 — must not be forwarded to the shadow.
var hopByHopHeaders = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

// maxEmittedValueBytes caps a single mismatch value written to JSONL. Leaves
// can be as large as max_body_bytes; truncating at emit keeps one record
// proportionate to the response instead of duplicating multi-MB blobs.
const maxEmittedValueBytes = 64 << 10 // 64KB

// maxEmittedPathBytes caps a mismatch path: paths are built from raw JSON
// keys, so a single huge key × 256 mismatches would otherwise blow past the
// reader cap. A hash suffix keeps truncated paths distinguishable.
const maxEmittedPathBytes = 4 << 10 // 4KB

// maxMismatchesPerRecord bounds mismatches stored per JSONL record (and the
// worker memory spent building them). Worst case ≈ 256 × (4KB path + 2×64KB
// values) ≈ 35MB, comfortably under telemetry.MaxJSONLLineBytes so the
// analysis CLIs can always read the proxy's own output back.
const maxMismatchesPerRecord = 256

func mismatchesToAny(in []diff.Mismatch) []any {
	// Backstop for callers with unlimited diff.Options: one record must stay
	// within the reader cap. When Compare capped the walk, its exact-count
	// marker sits at index maxMismatchesPerRecord — never re-truncate an
	// already-capped record. (The status diff is appended by emitResult
	// after this conversion and is never subject to the cap.)
	if n := len(in); n > maxMismatchesPerRecord && in[maxMismatchesPerRecord].Kind != diff.KindTruncated {
		omitted := n - maxMismatchesPerRecord
		capped := make([]diff.Mismatch, 0, maxMismatchesPerRecord+1)
		capped = append(capped, in[:maxMismatchesPerRecord]...)
		capped = append(capped, diff.Mismatch{
			Path:       "$",
			Kind:       diff.KindTruncated,
			PrimaryVal: fmt.Sprintf("…[+%d more mismatches]", omitted),
			ShadowVal:  nil,
		})
		in = capped
	}
	out := make([]any, len(in))
	for i, m := range in {
		m.Path = truncatePath(m.Path)
		m.PrimaryVal = truncateEmitted(m.PrimaryVal)
		m.ShadowVal = truncateEmitted(m.ShadowVal)
		out[i] = m
	}
	return out
}

func truncatePath(p string) string {
	if len(p) <= maxEmittedPathBytes {
		return p
	}
	sum := sha256.Sum256([]byte(p))
	return p[:maxEmittedPathBytes] + "~" + hex.EncodeToString(sum[:8])
}

func truncateEmitted(v any) any {
	switch s := v.(type) {
	case string:
		if len(s) <= maxEmittedValueBytes {
			return v
		}
		return s[:maxEmittedValueBytes] + "…[truncated]"
	case nil, bool, float64, int, int64:
		return v // scalars are bounded already
	default:
		// Objects/arrays (e.g. a missing_shadow subtree) marshal to JSON for
		// truncation so the 64KB bound holds for every value kind.
		b, err := json.Marshal(v)
		if err != nil || len(b) <= maxEmittedValueBytes {
			return v
		}
		return string(b[:maxEmittedValueBytes]) + "…[truncated]"
	}
}

func singleJoiningSlash(a, b string) string {
	aslash := len(a) > 0 && a[len(a)-1] == '/'
	bslash := len(b) > 0 && b[0] == '/'
	switch {
	case aslash && bslash:
		return a + b[1:]
	case !aslash && !bslash:
		if a == "" && b == "" {
			return "/"
		}
		return a + "/" + b
	}
	return a + b
}
