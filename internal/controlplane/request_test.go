package controlplane

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/store"
	"github.com/loadforge/loadforge/internal/stubserver"
	"github.com/loadforge/loadforge/internal/transport"
)

const (
	cpSecret = "cp-s3cr3t-0f-the-run"
	cpBody   = `{"order":{"id":42,"items":[1,2,3]}}`
)

func postRequest(r *RunRequest) {
	body := cpBody
	r.Method = http.MethodPost
	r.Headers = map[string]string{
		"Authorization": "Bearer " + cpSecret,
		"X-Api-Key":     cpSecret,
		"Content-Type":  "application/json",
		"X-Request-Tag": "loadforge",
	}
	r.Body = &body
}

// syncBuffer is a log destination tests can read while goroutines log.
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

func captureLog(t *testing.T) *syncBuffer {
	buf := &syncBuffer{}
	prev := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return buf
}

// A run with headers and a JSON body: the workers receive the full request
// and send it intact, while the stored config, the events, the API's view
// and the logs never hold a secret value.
func TestRunWithHeadersAndBodyRedactsStoredConfig(t *testing.T) {
	logs := captureLog(t)
	h := newHarness(t, harnessOpts{})
	srv := httptest.NewServer(h.c.Handler())
	t.Cleanup(srv.Close)
	h.stub.Expect(stubserver.Expectation{
		Method: http.MethodPost, Body: []byte(cpBody),
		Header: map[string]string{"Authorization": "Bearer " + cpSecret, "X-Api-Key": cpSecret,
			"Content-Type": "application/json", "X-Request-Tag": "loadforge"},
	})
	// Record what crosses NATS from the moment the run is created.
	rec := h.recordCommands("run-req")
	var created struct{ ID string }
	req := h.request(postRequest, func(r *RunRequest) { r.ID = "run-req" })
	if code := doJSON(t, "POST", srv.URL+"/runs", req, &created); code != http.StatusAccepted {
		t.Fatalf("POST /runs: %d", code)
	}
	run := h.waitTerminal(created.ID, 15*time.Second)
	if run.State != runstate.Completed {
		t.Fatalf("state %s reason %q", run.State, lastReason(h.events(created.ID)))
	}

	// The workers got the full request.
	var prep *transport.Prepare
	for _, c := range rec.all() {
		if c.Type == transport.CmdPrepare {
			prep = c.Prepare
		}
	}
	if prep == nil || prep.Headers["Authorization"] != "Bearer "+cpSecret || string(prep.Body) != cpBody || prep.Redacted {
		t.Fatalf("PREPARE sent: %+v", prep)
	}
	// And sent it intact on every request.
	var intended int64
	for _, w := range h.workerIDs() {
		for _, s := range h.pubs[w].run(created.ID) {
			intended += s.Intended
		}
	}
	if m, mm := h.stub.Counts(); intended == 0 || m != intended || mm != 0 {
		t.Errorf("intended %d; server saw %d intact and %d altered", intended, m, mm)
	}

	// The stored config is redacted, keeps the body, and is marked.
	var stored transport.Prepare
	if err := json.Unmarshal(run.Config, &stored); err != nil {
		t.Fatal(err)
	}
	if !stored.Redacted || stored.Headers["Authorization"] != transport.RedactedValue ||
		stored.Headers["X-Api-Key"] != transport.RedactedValue || stored.Headers["X-Request-Tag"] != "loadforge" ||
		string(stored.Body) != cpBody {
		t.Errorf("stored config: %+v", stored)
	}
	// Each worker's ack recorded the digest of the stored config.
	for _, e := range h.events(created.ID) {
		if e.Kind == store.EventAck && strings.Contains(string(e.Detail), `"ready"`) && !strings.Contains(string(e.Detail), stored.RequestDigest()) {
			t.Errorf("ready ack without the request's digest: %s", e.Detail)
		}
	}

	var view json.RawMessage
	if code := doJSON(t, "GET", srv.URL+"/runs/"+created.ID, nil, &view); code != http.StatusOK {
		t.Fatalf("GET: %d", code)
	}
	for what, b := range map[string][]byte{
		"runs.config":     run.Config,
		"run_events":      mustJSON(h.events(created.ID)),
		"GET /runs/{id}":  view,
		"controller logs": []byte(logs.String()),
	} {
		if bytes.Contains(b, []byte(cpSecret)) {
			t.Errorf("%s holds a secret header value", what)
		}
	}
}

func TestAPIRequestRefusals(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	srv := httptest.NewServer(h.c.Handler())
	t.Cleanup(srv.Close)
	text, b64, bad := "{}", base64.StdEncoding.EncodeToString([]byte("{}")), "%%%"
	for name, mut := range map[string]func(*RunRequest){
		"body and body_base64": func(r *RunRequest) { postRequest(r); r.BodyBase64 = &b64 },
		"bad base64":           func(r *RunRequest) { postRequest(r); r.Body = nil; r.BodyBase64 = &bad },
		"body without type":    func(r *RunRequest) { postRequest(r); delete(r.Headers, "Content-Type") },
		"forbidden header":     func(r *RunRequest) { postRequest(r); r.Headers["Content-Length"] = "2" },
		"CRLF in a secret":     func(r *RunRequest) { postRequest(r); r.Headers["Authorization"] = cpSecret + "\r\nX: y" },
		"HEAD with body": func(r *RunRequest) {
			r.Method = "HEAD"
			r.Headers = map[string]string{"Content-Type": "a/b"}
			r.Body = &text
		},
	} {
		var out struct{ Error string }
		code := doJSON(t, "POST", srv.URL+"/runs", h.request(mut), &out)
		if code != http.StatusBadRequest {
			t.Errorf("%s: status %d (%s), want 400", name, code, out.Error)
		}
		if strings.Contains(out.Error, cpSecret) {
			t.Errorf("%s: error quotes a header value: %s", name, out.Error)
		}
	}
	// body_base64 alone is accepted and decoded.
	var created struct{ ID string }
	req := h.request(postRequest, func(r *RunRequest) { r.Body = nil; r.BodyBase64 = &b64 })
	if code := doJSON(t, "POST", srv.URL+"/runs", req, &created); code != http.StatusAccepted {
		t.Fatalf("body_base64: status %d", code)
	}
	var stored transport.Prepare
	if err := json.Unmarshal(h.run(created.ID).Config, &stored); err != nil || string(stored.Body) != "{}" {
		t.Errorf("stored body %q (%v), want {}", stored.Body, err)
	}
	h.waitTerminal(created.ID, 15*time.Second)
}

// A PREPARE that would not fit in one NATS message is refused when the run
// is created, not when it is sent.
func TestCreateRefusesPrepareOverNATSMaxPayload(t *testing.T) {
	// A server whose limit is below a body the transport rules allow.
	h := newHarness(t, harnessOpts{maxPayload: 64 << 10})
	if got := h.nc.MaxPayload(); got != 64<<10 {
		t.Fatalf("max_payload %d, want %d", got, 64<<10)
	}
	big := strings.Repeat("x", 100<<10)
	_, err := h.c.CreateRun(context.Background(), h.request(postRequest, func(r *RunRequest) { r.Body = &big }))
	var re *RequestError
	if !errors.As(err, &re) || re.Status != http.StatusBadRequest || !strings.Contains(re.Msg, "NATS") {
		t.Fatalf("got %v, want a 400 naming the NATS limit", err)
	}
}

// A ready ack without a request digest, or with another request's, is a
// protocol violation: the run aborts before START.
func TestPrepareDigestMustMatch(t *testing.T) {
	for name, digest := range map[string]string{
		"missing":  ghostNoDigest,
		"mismatch": strings.Repeat("0", 64),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, harnessOpts{workers: 1})
			h.addGhost("g1", func(_ *ghost, c transport.Command, _ int) *transport.Ack {
				if c.Type == transport.CmdPrepare {
					return &transport.Ack{Status: transport.StatusReady, RequestDigest: digest}
				}
				return &transport.Ack{Status: transport.StatusStopped, FinalSeq: new(uint64)}
			})
			h.waitSeen("g1")
			id := h.create(func(r *RunRequest) { r.Workers = []string{"w1", "g1"} })
			run := h.waitTerminal(id, 10*time.Second)
			if run.State != runstate.Aborted || !strings.Contains(lastReason(h.events(id)), "request_digest") {
				t.Fatalf("state %s reason %q, want ABORTED over request_digest", run.State, lastReason(h.events(id)))
			}
			violations := 0
			for _, e := range h.events(id) {
				if e.Kind == store.EventProtocolViolation {
					violations++
				}
				if e.Kind == store.EventCommand && strings.Contains(string(e.Detail), "START") {
					t.Error("START sent after a bad digest")
				}
			}
			if violations == 0 {
				t.Error("no protocol_violation event recorded")
			}
		})
	}
}

// A driver holding a config read back from Postgres refuses to send it as
// a PREPARE: its secrets are redacted.
func TestDriverRefusesRedactedPrepare(t *testing.T) {
	h := newHarness(t, harnessOpts{workers: 1})
	rec := h.recordCommands("run-redacted")
	full := transport.Prepare{Workers: []string{"w1"}, Method: "GET", TargetURL: h.target,
		Headers: map[string]string{"Authorization": "Bearer " + cpSecret}, Rate: 10, DurationMS: 1000,
		MaxInFlight: 10, QueueDepth: 10, RequestTimeoutMS: 500, DrainTimeoutMS: 500}
	d, rctx := newDriver(context.Background(), h.c, store.Run{ID: "run-redacted", State: runstate.Pending},
		full.Workers, full.Redact(), 1, nil)
	err := d.prepare(context.Background(), rctx)
	var ab *abortError
	if !errors.As(err, &ab) || !strings.Contains(ab.reason, "redacted") {
		t.Fatalf("prepare: %v, want an abort over the redacted config", err)
	}
	time.Sleep(200 * time.Millisecond)
	if n := len(rec.all()); n != 0 {
		t.Errorf("%d commands sent", n)
	}
}
