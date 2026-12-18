package worker

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/stubserver"
	"github.com/loadforge/loadforge/internal/transport"
)

// A prepared worker sends the configured method, headers, Host and body on
// every request, acks ready with the request's digest, and logs no header
// value.
func TestPrepareSendsConfiguredRequest(t *testing.T) {
	logs := captureLog(t)

	const secret = "w0rker-s3cret"
	body := []byte(`{"order":42}`)
	h := newHarness(t, &memPub{})
	h.stub.Expect(stubserver.Expectation{
		Method: http.MethodPost, Host: "api.example.test", Body: body,
		Header: map[string]string{"Authorization": "Bearer " + secret, "Content-Type": "application/json"},
	})
	prep := h.prepare("run-1", 1, 1, func(p *transport.Prepare) {
		p.Method = http.MethodPost
		p.Headers = map[string]string{"Authorization": "Bearer " + secret, "Content-Type": "application/json", "Host": "api.example.test"}
		p.Body = body
	})
	a := h.send(prep)
	expectStatus(t, a, transport.StatusReady)
	if a.RequestDigest != prep.Prepare.RequestDigest() {
		t.Errorf("ready ack digest %q, want %q", a.RequestDigest, prep.Prepare.RequestDigest())
	}

	h.heartbeats("run-1", 1)
	expectStatus(t, h.send(cmd(transport.CmdStart, "run-1", 2, 1)), transport.StatusArmed)
	time.Sleep(600 * time.Millisecond)
	stopped := h.send(cmd(transport.CmdStop, "run-1", 3, 1))
	expectStatus(t, stopped, transport.StatusStopped)

	var intended, ok int64
	for _, s := range h.pub.delivered() {
		intended += s.Intended
		ok += s.OK
	}
	m, mm := h.stub.Counts()
	if intended == 0 || m != intended || mm != 0 || ok != intended {
		t.Errorf("intended=%d ok=%d; server saw %d intact and %d altered", intended, ok, m, mm)
	}
	if strings.Contains(logs.String(), secret) {
		t.Errorf("worker log holds a header value:\n%s", logs.String())
	}
}

// Every ready ack carries a digest, a plain GET's included: the controller
// requires one on every run.
func TestReadyAckCarriesDigestForGET(t *testing.T) {
	h := newHarness(t, &memPub{})
	prep := h.prepare("run-1", 1, 1)
	a := h.send(prep)
	expectStatus(t, a, transport.StatusReady)
	if a.RequestDigest == "" || a.RequestDigest != prep.Prepare.RequestDigest() {
		t.Errorf("digest %q, want %q", a.RequestDigest, prep.Prepare.RequestDigest())
	}
}

// A PREPARE whose request breaks a transport rule is refused without
// contacting the target, and the NACK does not quote the header's value.
func TestPrepareRefusesBadRequestWithoutQuotingIt(t *testing.T) {
	h := newHarness(t, &memPub{})
	h.stub.Expect(stubserver.Expectation{})
	const secret = "never-in-a-nack"
	prep := h.prepare("run-1", 1, 1, func(p *transport.Prepare) {
		p.Headers = map[string]string{"X-Api-Key": secret + "\r\nX-Evil: 1"}
	})
	b := h.sendRaw(prep, 5*time.Second)
	var a transport.Ack
	if err := json.Unmarshal(b, &a); err != nil {
		t.Fatalf("no NACK: %v (%s)", err, b)
	}
	expectStatus(t, a, transport.StatusNack)
	if !strings.Contains(a.Detail, "X-Api-Key") {
		t.Errorf("detail %q does not name the header", a.Detail)
	}
	if strings.Contains(string(b), secret) {
		t.Errorf("reply quotes the header value: %s", b)
	}
	if m, mm := h.stub.Counts(); m+mm != 0 {
		t.Errorf("target contacted %d times for a refused PREPARE", m+mm)
	}
}

// syncBuffer is a log destination tests can read while workers log.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// captureLog sends the standard logger to a buffer for the rest of the
// test.
func captureLog(t *testing.T) *syncBuffer {
	buf := &syncBuffer{}
	prev := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return buf
}
