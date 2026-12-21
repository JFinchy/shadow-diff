package proxy

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
	"github.com/your-org/shadow-diff/internal/diff"
	"github.com/your-org/shadow-diff/internal/safety"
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
	diffOpts     diff.Options
	jsonl        *telemetry.JSONLWriter
	metrics      *telemetry.Metrics
	requestID    atomic.Uint64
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
		jsonl:        jsonl,
		metrics:      telemetry.NewMetrics(),
		diffOpts: diff.Options{
			IgnorePaths:    cfg.Diff.IgnorePaths,
			SortBy:         cfg.Diff.SortBy,
			FloatTolerance: cfg.Diff.FloatTolerance,
			PIIPaths:       cfg.Diff.PIIPaths,
			HashPII:        diff.HasherFromPaths(cfg.Diff.PIIPaths),
		},
	}
	pool.onResult = s.emitResult
	return s, nil
}

// ServeHTTP serves the primary path and, when eligible, enqueues async shadow work.
// Ineligible requests stream straight through with no body buffering and no tee.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	maxBody := s.cfg.Safety.MaxBodyBytes
	method := strings.ToUpper(r.Method)
	readOnly := method == http.MethodGet || method == http.MethodHead

	// Fail-closed fast path: non-GET/HEAD can never be shadowed unless both
	// allow_mutations and dry_run_header are configured. Stream without capture.
	if !readOnly && (!s.allowMut || s.dryRunHeader == "") {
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
		if reason != safety.ReasonNotSampled && reason != safety.ReasonCircuitOpen {
			s.log.Debug("shadow skipped", "reason", reason, "method", r.Method, "path", r.URL.Path)
		}
		s.primary.ServeHTTP(w, r)
		return
	}

	tee := newCappedTeeWriter(w, int(maxBody))
	s.primary.ServeHTTP(tee, r)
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
	if s.allowMut && s.dryRunHeader != "" {
		shadowReq.Header.Set(s.dryRunHeader, "true")
	}

	rid := fmt.Sprintf("%d", s.requestID.Add(1))
	if v := r.Header.Get("X-Request-Id"); v != "" && len(v) <= 128 {
		rid = v
	}

	if !s.pool.Enqueue(&shadowJob{
		req:        shadowReq,
		body:       reqBody,
		prim:       prim,
		enqueuedAt: time.Now(),
		requestID:  rid,
		method:     r.Method,
		path:       r.URL.Path,
	}) {
		// Pool full or closed: this goroutine still owns the capture.
		releaseCapture(prim)
	}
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
func (s *Server) Close() {
	s.pool.Wait()
	if s.jsonl != nil {
		_ = s.jsonl.Close()
	}
}

// Breaker exposes the shadow circuit breaker (tests/metrics).
func (s *Server) Breaker() *safety.Breaker { return s.breaker }

// Metrics exposes counters (tests/OTel bridge).
func (s *Server) Metrics() *telemetry.Metrics { return s.metrics }

// emitResult compares primary/shadow and writes JSONL + counters (async worker).
func (s *Server) emitResult(job *shadowJob, shadowStatus int, shadowBody []byte, shadowErr error) {
	prim := job.prim
	if prim == nil {
		return
	}
	if shadowErr != nil || shadowStatus == 0 {
		return // transport failure already fed the breaker; no body to diff
	}

	// Both sides are decoded (primary via Content-Encoding; shadow in pool).
	primBody := decodeCapturedBody(prim)
	shadowDecoded := shadowBody

	mismatches, err := diff.Compare(primBody, shadowDecoded, s.diffOpts)
	if err != nil {
		// Non-JSON (or still-unparseable): only emit when bytes actually differ.
		// Identical plain-text / gzip-of-same-content must not create noise.
		if bytes.Equal(primBody, shadowDecoded) || bytes.Equal(prim.Body, shadowBody) {
			return
		}
		mismatches = []diff.Mismatch{{
			Path:       job.path,
			Kind:       diff.KindTypeDiff,
			PrimaryVal: "unparseable",
			ShadowVal:  "unparseable",
		}}
	}
	if len(mismatches) == 0 {
		return
	}

	s.metrics.Inc(telemetry.CounterMismatch, 1)
	latency := time.Since(job.enqueuedAt).Milliseconds()
	result := &telemetry.DiffResult{
		RequestID:      job.requestID,
		Method:         job.method,
		Path:           job.path,
		PrimaryStatus:  prim.Status,
		ShadowStatus:   shadowStatus,
		LatencyDeltaMS: latency,
		Mismatches:     mismatchesToAny(mismatches),
	}
	if err := s.jsonl.Write(result); err != nil {
		s.log.Error("jsonl write failed", "err", err)
	}
}

// decodeCapturedBody gunzips a capture when Content-Encoding says so.
func decodeCapturedBody(c *capture) []byte {
	return decodeByContentEncoding(c.Body, c.Header.Get("Content-Encoding"))
}

// decodeByContentEncoding gunzips body when encoding indicates gzip
// (handles "gzip", "gzip, deflate", case variants). On decode failure the
// original bytes are returned.
func decodeByContentEncoding(body []byte, contentEncoding string) []byte {
	enc := strings.ToLower(contentEncoding)
	if !strings.Contains(enc, "gzip") {
		return body
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return body
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, maxDecodeBytes))
	if err != nil && len(out) == 0 {
		return body
	}
	// Partial decode still better than raw gzip for diffing.
	return out
}

const maxDecodeBytes = 16 << 20 // 16MB decode ceiling (defense in depth)

func mismatchesToAny(in []diff.Mismatch) []any {
	out := make([]any, len(in))
	for i, m := range in {
		out[i] = m
	}
	return out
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
