package proxy

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Regression: WebSocket upgrade through the shadow-eligible tee must not 502.
// (cappedTeeWriter must expose Unwrap/Hijacker to httputil.ReverseProxy.)
func TestWebSocketUpgradeThroughTee(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Errorf("primary handler: w is %T, want Hijacker", w)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, bufrw, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer conn.Close()
		bufrw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		bufrw.Flush()
		line, _ := bufrw.ReadString('\n')
		bufrw.WriteString("echo:" + line)
		bufrw.Flush()
	}))
	defer primary.Close()

	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	req, _ := http.NewRequest("GET", proxySrv.URL+"/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 101 {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("upgrade through shadow-eligible path got %d (body=%q), want 101", resp.StatusCode, body)
	}
}

// Regression: GraphQL mutation via GET ?query= must never be shadowed (ADR-002).
func TestGraphQLMutationViaQueryParamNotShadowed(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
	}))
	defer primary.Close()

	var shadowHits atomic.Int64
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		shadowHits.Add(1)
		_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
	}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	proxySrv := httptest.NewServer(srv)
	defer proxySrv.Close()

	resp, err := http.Get(proxySrv.URL + "/graphql?query=mutation%20%7B%20deleteAll%20%7D")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && shadowHits.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if shadowHits.Load() > 0 {
		t.Errorf("mutation via GET query param was shadowed (hits=%d)", shadowHits.Load())
	}
}

// Regression: identical plain-text bodies must not emit an unparseable mismatch.
func TestIdenticalPlainTextNoMismatch(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")

	body := "plain-ok"
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, body)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, body)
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

	resp, err := http.Get(proxySrv.URL + "/x")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	var data []byte
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(data) > 0 && !strings.Contains(string(data), `"mismatches":[]`) {
		t.Errorf("identical bodies emitted mismatch: %s", data)
	} else if len(data) > 0 {
		t.Log("clean observation recorded with empty mismatches")
	}
}

// Regression: gzip client path — same JSON on both hops must not emit noise.
func TestGzipSameJSONNoMismatch(t *testing.T) {
	body := `{"ok":true,"v":1}`
	mk := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Accept-Encoding") == "gzip" {
				w.Header().Set("Content-Encoding", "gzip")
				var buf bytes.Buffer
				zw := gzip.NewWriter(&buf)
				zw.Write([]byte(body))
				zw.Close()
				w.Write(buf.Bytes())
				return
			}
			w.Write([]byte(body))
		}))
	}
	primary := mk()
	defer primary.Close()
	shadow := mk()
	defer shadow.Close()

	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "m.jsonl")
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

	req, _ := http.NewRequest("GET", ps.URL+"/x", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(jsonlPath)
		if len(data) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(data) > 0 && !strings.Contains(string(data), `"mismatches":[]`) {
		t.Errorf("gzip path emitted mismatch: %s", data)
	}
}

// Regression: oversized request body still fully reaches primary.
func TestOversizedBodyReachesPrimaryFully(t *testing.T) {
	var got int64
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = int64(len(b))
		w.WriteHeader(200)
	}))
	defer primary.Close()
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer shadow.Close()

	cfg := testConfig(primary.URL, shadow.URL)
	cfg.Safety.SampleRate = 1.0
	cfg.Safety.MaxBodyBytes = 1024
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ps := httptest.NewServer(srv)
	defer ps.Close()

	payload := bytes.Repeat([]byte("x"), 10000)
	req, _ := http.NewRequest("GET", ps.URL+"/big", bytes.NewReader(payload))
	req.ContentLength = int64(len(payload))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if got != int64(len(payload)) {
		t.Errorf("primary got %d bytes, want %d (full body)", got, len(payload))
	}
}
