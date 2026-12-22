package proxy

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"net/http"
	"sync"
)

// capture holds a bounded snapshot of a primary response for later diffing.
type capture struct {
	Status int
	Header http.Header
	Body   []byte
	// Truncated is true when the response exceeded max_body_bytes and Body
	// holds only a prefix — the JSON is torn and must not be diffed.
	Truncated bool
}

// capturePool reuses capture values to limit allocations under load.
var capturePool = sync.Pool{
	New: func() any {
		return &capture{
			Header: make(http.Header, 8),
		}
	},
}

func acquireCapture() *capture {
	c := capturePool.Get().(*capture)
	c.Status = 0
	c.Header = make(http.Header, 8)
	c.Body = c.Body[:0]
	c.Truncated = false
	return c
}

func releaseCapture(c *capture) {
	if c == nil {
		return
	}
	// Drop oversized bodies before pooling so memory stays bounded.
	if cap(c.Body) > 64*1024 {
		c.Body = nil
	}
	capturePool.Put(c)
}

// cappedTeeWriter writes through to the client while capturing up to maxBody
// bytes of the response body. Excess bytes are discarded from the capture only;
// the client still receives the full response.
type cappedTeeWriter struct {
	w         http.ResponseWriter
	cap       *capture
	maxBody   int
	wroteHdr  bool
	truncated bool
}

func newCappedTeeWriter(w http.ResponseWriter, maxBody int) *cappedTeeWriter {
	return &cappedTeeWriter{
		w:       w,
		cap:     acquireCapture(),
		maxBody: maxBody,
	}
}

func (t *cappedTeeWriter) Header() http.Header {
	return t.w.Header()
}

func (t *cappedTeeWriter) WriteHeader(status int) {
	if t.wroteHdr {
		return
	}
	t.wroteHdr = true
	t.cap.Status = status
	t.cap.Header = t.w.Header().Clone()
	t.w.WriteHeader(status)
}

func (t *cappedTeeWriter) Write(p []byte) (int, error) {
	if !t.wroteHdr {
		t.WriteHeader(http.StatusOK)
	}
	if remaining := t.maxBody - len(t.cap.Body); remaining > 0 {
		n := len(p)
		if n > remaining {
			n = remaining
			t.truncated = true
		}
		t.cap.Body = append(t.cap.Body, p[:n]...)
	} else if len(p) > 0 {
		t.truncated = true
	}
	return t.w.Write(p)
}

// Flush implements http.Flusher when the underlying writer supports it.
func (t *cappedTeeWriter) Flush() {
	if f, ok := t.w.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap exposes the original ResponseWriter so httputil.ReverseProxy can
// detect Hijacker/CloseNotifier/etc. for protocol upgrades (WebSocket).
func (t *cappedTeeWriter) Unwrap() http.ResponseWriter { return t.w }

// Hijack implements http.Hijacker when the underlying writer supports it.
// A successful hijack invalidates the capture so snapshot() returns nil and
// no shadow job is dispatched for protocol upgrades.
func (t *cappedTeeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := t.w.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("proxy: ResponseWriter %T is not a Hijacker", t.w)
	}
	conn, rw, err := h.Hijack()
	if err == nil && t.cap != nil {
		releaseCapture(t.cap)
		t.cap = nil
	}
	return conn, rw, err
}

// snapshot returns the captured response and releases the tee's capture.
// The returned capture must be released with releaseCapture when done.
func (t *cappedTeeWriter) snapshot() *capture {
	c := t.cap
	t.cap = nil
	if c != nil && t.truncated {
		c.Truncated = true
	}
	return c
}

// bodyReader returns a fresh reader over the captured body.
func (c *capture) bodyReader() *bytes.Reader {
	return bytes.NewReader(c.Body)
}
