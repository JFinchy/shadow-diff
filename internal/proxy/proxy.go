package proxy

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/your-org/shadow-diff/internal/config"
	"github.com/your-org/shadow-diff/internal/safety"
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
	pool.onSuccess = breaker.RecordSuccess
	pool.onFailure = breaker.RecordFailure

	return &Server{
		cfg:          cfg,
		primary:      proxy,
		shadowBase:   shadowBase,
		pool:         pool,
		guard:        safety.WithBreaker(static, breaker),
		breaker:      breaker,
		log:          log,
		dryRunHeader: cfg.Safety.DryRunHeader,
		allowMut:     cfg.Safety.AllowMutations,
	}, nil
}

// ServeHTTP tees the primary response, then enqueues an async shadow job.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	maxBody := s.cfg.Safety.MaxBodyBytes

	// Snapshot the request body once (bounded) so primary and shadow can both read it.
	var reqBody []byte
	if r.Body != nil && r.ContentLength != 0 {
		buf, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if err != nil {
			s.log.Warn("request body read failed; serving primary without shadow", "err", err)
		} else if int64(len(buf)) > maxBody {
			// Oversized for shadow: reattach buffered prefix + unread remainder
			// so primary still sees the full body; skip shadow below.
			reqBody = nil
			r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(buf), r.Body))
		} else {
			reqBody = buf
			r.Body = io.NopCloser(bytes.NewReader(buf))
			r.ContentLength = int64(len(buf))
			r.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(buf)), nil
			}
		}
	}

	tee := newCappedTeeWriter(w, int(maxBody))
	s.primary.ServeHTTP(tee, r)
	prim := tee.snapshot()
	if prim == nil {
		return
	}

	// Fail-closed: never shadow oversized request captures.
	if reqBody == nil && r.ContentLength > maxBody {
		releaseCapture(prim)
		return
	}

	// Read-only guard + sampler + circuit breaker (must not affect primary).
	if ok, reason := s.guard.ShouldShadow(r, reqBody); !ok {
		releaseCapture(prim)
		if reason != safety.ReasonNotSampled && reason != safety.ReasonCircuitOpen {
			s.log.Debug("shadow skipped", "reason", reason, "method", r.Method, "path", r.URL.Path)
		}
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

	s.pool.Enqueue(&shadowJob{
		req:        shadowReq,
		body:       reqBody,
		prim:       prim,
		enqueuedAt: time.Now(),
	})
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
	if len(body) > 0 {
		req.ContentLength = int64(len(body))
	}
	return req, nil
}

// Close shuts down the shadow worker pool.
func (s *Server) Close() {
	s.pool.Close()
}

// Breaker exposes the shadow circuit breaker (tests/metrics).
func (s *Server) Breaker() *safety.Breaker { return s.breaker }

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
