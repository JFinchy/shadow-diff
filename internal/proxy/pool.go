package proxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// shadowJob is one async shadow dispatch unit.
type shadowJob struct {
	req             *http.Request
	body            []byte // bounded request body snapshot; nil if none
	prim            *capture
	enqueuedAt      time.Time
	requestID       string
	traceID         string
	primaryLat      time.Duration
	method          string
	path            string
	writeAttempt    bool
	dryRunHeader    string // marker required on write attempts; "" when N/A
	dryRunViolation bool   // set by the worker when the marker is missing
	// Observability bookkeeping (single goroutine per job: plain bools are safe).
	shadowTruncated   bool // shadow response exceeded max_body_bytes
	countedDispatched bool // CounterSideEffectDispatched already incremented
	recorded          bool // a JSONL record was (at least started for) this job
}

// Pool is a fixed-size worker pool that dispatches shadow requests without
// ever blocking the primary path. Excess jobs are dropped when full.
type Pool struct {
	jobs    chan *shadowJob
	client  *http.Client
	timeout time.Duration
	done    chan struct{}
	close   sync.Once
	wg      sync.WaitGroup
	mu      sync.RWMutex
	closed  bool

	onSuccess func()
	onFailure func()
	onResult  func(job *shadowJob, status int, body []byte, err error, shadowLatency time.Duration)
	onPanic   func(job *shadowJob, r any)
	maxBody   int64

	dropped atomic.Uint64
	sent    atomic.Uint64
	failed  atomic.Uint64
	panics  atomic.Uint64
}

// NewPool starts size workers that issue shadow requests with the given timeout.
func NewPool(size int, timeout time.Duration, client *http.Client) *Pool {
	if size < 1 {
		size = 1
	}
	if client == nil {
		client = &http.Client{
			// No global Timeout: each job uses a context deadline so
			// connection reuse is not poisoned by a shared timer.
			Transport: &http.Transport{
				MaxIdleConns:        size * 2,
				MaxIdleConnsPerHost: size * 2,
				IdleConnTimeout:     30 * time.Second,
			},
		}
	}
	p := &Pool{
		jobs:      make(chan *shadowJob, size),
		client:    client,
		timeout:   timeout,
		done:      make(chan struct{}),
		maxBody:   512 * 1024,
		onSuccess: func() {},
		onFailure: func() {},
		onResult:  func(*shadowJob, int, []byte, error, time.Duration) {},
	}
	for i := 0; i < size; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

// Enqueue never blocks: if the pool is saturated or closed the job is dropped.
// RLock excludes Close's write-lock so a job can never land after drain.
func (p *Pool) Enqueue(job *shadowJob) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		p.dropped.Add(1)
		return false
	}
	select {
	case p.jobs <- job:
		p.sent.Add(1)
		return true
	default:
		p.dropped.Add(1)
		return false
	}
}

// Close stops accepting jobs, waits for in-flight dispatches, and is idempotent.
func (p *Pool) Close() {
	p.Wait()
}

// Wait blocks until all workers have exited and abandoned jobs are released.
func (p *Pool) Wait() {
	p.close.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.done)
		p.mu.Unlock()
	})
	p.wg.Wait()
	// No Enqueue can send after closed=true; drain is race-free.
	for {
		select {
		case job := <-p.jobs:
			releaseCapture(job.prim)
		default:
			return
		}
	}
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.done:
			return
		case job := <-p.jobs:
			// Drain remaining jobs quickly after close so captures release.
			select {
			case <-p.done:
				releaseCapture(job.prim)
				continue
			default:
			}
			p.dispatch(job)
		}
	}
}

func (p *Pool) dispatch(job *shadowJob) {
	defer releaseCapture(job.prim)
	// notified records whether the breaker already saw this job's outcome, so
	// a panic inside onResult cannot double-feed onFailure (which would open
	// the circuit after 3 failures instead of the mandated 5).
	notified := false
	// Recover runs before releaseCapture (LIFO): an unrecovered panic here
	// would kill the process and with it the primary path (AGENTS.md rule 2).
	// Treat it as a shadow-path failure so the breaker can fail closed.
	defer func() {
		if r := recover(); r != nil {
			p.panics.Add(1)
			if p.onPanic != nil {
				p.onPanic(job, r)
			}
			if !notified {
				p.onFailure()
			}
		}
	}()

	// Fail-closed at the dispatch boundary: never send a shadow write unless
	// the dry-run marker is actually present on the outgoing request. The
	// check runs here (not at enqueue) so it sees the final header set and
	// would catch anything that strips or invalidates the marker.
	if job.writeAttempt && (job.dryRunHeader == "" || job.req.Header.Get(job.dryRunHeader) == "") {
		job.dryRunViolation = true
		p.onResult(job, 0, nil, nil, 0)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
	defer cancel()

	req := job.req.Clone(ctx)
	if len(job.body) > 0 {
		req.Body = io.NopCloser(bytes.NewReader(job.body))
		req.ContentLength = int64(len(job.body))
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(job.body)), nil
		}
	} else {
		req.Body = nil
		req.ContentLength = 0
	}
	req.Close = false

	shadowStart := time.Now()
	resp, err := p.client.Do(req)
	if err != nil {
		p.failed.Add(1)
		p.onFailure()
		notified = true
		p.onResult(job, 0, nil, err, time.Since(shadowStart))
		return
	}
	defer resp.Body.Close()
	// Bounded capture of the shadow body for structural diff. Read one byte
	// past the cap so truncation is detectable exactly (hitting the cap is
	// not proof of truncation). A mid-body read error is a transport failure —
	// never diff the partial prefix as if it were the complete response.
	shadowBody, readErr := io.ReadAll(io.LimitReader(resp.Body, p.maxBody+1))
	if readErr != nil {
		p.failed.Add(1)
		p.onFailure()
		notified = true
		p.onResult(job, 0, nil, readErr, time.Since(shadowStart))
		return
	}
	if int64(len(shadowBody)) > p.maxBody {
		shadowBody = shadowBody[:p.maxBody]
		job.shadowTruncated = true
	}
	// Accept-Encoding: identity is advisory — decode if the upstream gzip'd anyway.
	var decTruncated bool
	shadowBody, decTruncated = decodeByContentEncoding(shadowBody, resp.Header.Get("Content-Encoding"))
	if decTruncated {
		job.shadowTruncated = true
	}
	shadowLatency := time.Since(shadowStart)
	if resp.StatusCode >= 500 {
		p.failed.Add(1)
		p.onFailure()
		notified = true
		p.onResult(job, resp.StatusCode, shadowBody, nil, shadowLatency)
		return
	}
	p.onSuccess()
	notified = true
	p.onResult(job, resp.StatusCode, shadowBody, nil, shadowLatency)
}
