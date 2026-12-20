package proxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"time"
)

// shadowJob is one async shadow dispatch unit.
type shadowJob struct {
	req        *http.Request
	body       []byte // bounded request body snapshot; nil if none
	prim       *capture
	enqueuedAt time.Time
}

// Pool is a fixed-size worker pool that dispatches shadow requests without
// ever blocking the primary path. Excess jobs are dropped when full.
type Pool struct {
	jobs    chan *shadowJob
	client  *http.Client
	timeout time.Duration
	done    chan struct{}

	onSuccess func()
	onFailure func()

	dropped atomic.Uint64
	sent    atomic.Uint64
	failed  atomic.Uint64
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
		onSuccess: func() {},
		onFailure: func() {},
	}
	for i := 0; i < size; i++ {
		go p.worker()
	}
	return p
}

// Enqueue never blocks: if the pool is saturated the job is dropped.
func (p *Pool) Enqueue(job *shadowJob) bool {
	select {
	case p.jobs <- job:
		p.sent.Add(1)
		return true
	default:
		p.dropped.Add(1)
		return false
	}
}

// Close stops accepting jobs and lets in-flight workers exit.
func (p *Pool) Close() {
	close(p.done)
	close(p.jobs)
}

func (p *Pool) worker() {
	for {
		select {
		case <-p.done:
			return
		case job, ok := <-p.jobs:
			if !ok {
				return
			}
			p.dispatch(job)
		}
	}
}

func (p *Pool) dispatch(job *shadowJob) {
	defer releaseCapture(job.prim)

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

	resp, err := p.client.Do(req)
	if err != nil {
		p.failed.Add(1)
		p.onFailure()
		return
	}
	defer resp.Body.Close()
	// Discard bounded body so connections can be reused; diffing lands in Phase 2.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 500 {
		p.failed.Add(1)
		p.onFailure()
		return
	}
	p.onSuccess()
}
