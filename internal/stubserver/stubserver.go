// Package stubserver is an HTTP server with configurable latency and
// injectable stalls, used to prove that the engine reports server stalls
// instead of hiding them (coordinated omission).
package stubserver

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// StallPath is the admin endpoint: POST /_stall?d=2s stalls the server for d.
const StallPath = "/_stall"

// Server answers every request with 200 after its base latency. During a
// stall, no request completes: requests already in flight and requests that
// arrive during the stall all finish no earlier than the stall's end, like a
// server frozen by a GC pause.
type Server struct {
	mu         sync.Mutex
	latency    time.Duration
	stallUntil time.Time
	expect     *Expectation

	matched, mismatched atomic.Int64
}

// Expectation is what every request to the server (other than the admin
// endpoint) must look like once Expect is set. Empty fields are not
// checked; Header lists headers that must be present with exactly that
// value, and Body, if non-nil, must equal the request body.
type Expectation struct {
	Method string
	Host   string
	Header map[string]string
	Body   []byte
}

// Expect makes the server check every later request against e and count
// it as matched or mismatched (Counts). A mismatched request is answered
// 422 after the usual latency and stalls, so it still completes, and as a
// non-5xx status the engine counts it as OK: tests must check Counts.
func (s *Server) Expect(e Expectation) {
	s.mu.Lock()
	s.expect = &e
	s.mu.Unlock()
}

// Counts reports how many requests matched and did not match the
// expectation since Expect.
func (s *Server) Counts() (matched, mismatched int64) {
	return s.matched.Load(), s.mismatched.Load()
}

func (e *Expectation) match(r *http.Request, body []byte) bool {
	if e.Method != "" && r.Method != e.Method {
		return false
	}
	if e.Host != "" && r.Host != e.Host {
		return false
	}
	for name, value := range e.Header {
		if v := r.Header.Values(name); len(v) != 1 || v[0] != value {
			return false
		}
	}
	if e.Body != nil && (!bytes.Equal(body, e.Body) || r.ContentLength != int64(len(e.Body))) {
		return false
	}
	return true
}

// New returns a server that delays each response by latency.
func New(latency time.Duration) *Server {
	return &Server{latency: latency}
}

// SetLatency changes the base latency for requests that arrive afterwards.
func (s *Server) SetLatency(d time.Duration) {
	s.mu.Lock()
	s.latency = d
	s.mu.Unlock()
}

// Stall freezes the server for d from now. A stall never shortens one that
// is already running.
func (s *Server) Stall(d time.Duration) {
	until := time.Now().Add(d)
	s.mu.Lock()
	if until.After(s.stallUntil) {
		s.stallUntil = until
	}
	s.mu.Unlock()
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == StallPath {
		s.serveStall(w, r)
		return
	}

	s.mu.Lock()
	latency, expect := s.latency, s.expect
	s.mu.Unlock()
	status := http.StatusOK
	if expect != nil {
		body, err := io.ReadAll(r.Body)
		if err == nil && expect.match(r, body) {
			s.matched.Add(1)
		} else {
			s.mismatched.Add(1)
			status = http.StatusUnprocessableEntity
		}
	}
	if !wait(r.Context(), latency) {
		return
	}
	// A stall can start or be extended while we wait, so re-check until clear.
	for {
		s.mu.Lock()
		remaining := time.Until(s.stallUntil)
		s.mu.Unlock()
		if remaining <= 0 {
			break
		}
		if !wait(r.Context(), remaining) {
			return
		}
	}
	w.WriteHeader(status)
}

func (s *Server) serveStall(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	d, err := time.ParseDuration(r.URL.Query().Get("d"))
	if err != nil || d <= 0 {
		http.Error(w, "d must be a positive duration, e.g. d=2s", http.StatusBadRequest)
		return
	}
	s.Stall(d)
	w.WriteHeader(http.StatusNoContent)
}

// wait sleeps for d and reports false if ctx ended first.
func wait(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
