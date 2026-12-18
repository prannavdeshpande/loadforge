package engine

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/loadforge/loadforge/internal/stubserver"
)

func newGetDoer(t testing.TB, url string) *HTTPDoer {
	t.Helper()
	tr := &http.Transport{MaxIdleConns: 1000, MaxIdleConnsPerHost: 1000}
	t.Cleanup(tr.CloseIdleConnections)
	d, err := NewHTTPDoer(&http.Client{Transport: tr}, Request{Method: http.MethodGet, URL: url})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func postRequest(url string, body []byte) Request {
	return Request{
		Method: http.MethodPost, URL: url,
		Header: map[string]string{
			"authorization": "Bearer t0k3n", // canonicalized by NewHTTPDoer
			"Content-Type":  "application/json",
			"X-Request-Tag": "loadforge",
			"Host":          "api.example.test",
		},
		Body: body,
	}
}

func TestNewHTTPDoerRejects(t *testing.T) {
	c := &http.Client{}
	for name, r := range map[string]Request{
		"bad method": {Method: "GE T", URL: "http://x/"},
		"bad url":    {Method: http.MethodGet, URL: "http://[::1"},
	} {
		if _, err := NewHTTPDoer(c, r); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := NewHTTPDoer(nil, Request{Method: http.MethodGet, URL: "http://x/"}); err == nil {
		t.Error("nil client accepted")
	}
	dup := Request{Method: http.MethodGet, URL: "http://x/", Header: map[string]string{"x-a": "1", "X-A": "2"}}
	if _, err := NewHTTPDoer(c, dup); err == nil {
		t.Error("case-duplicate header accepted")
	}
}

// Headers, Host and body arrive as configured, with Content-Length from the
// body, under many concurrent executors.
func TestHTTPDoerSendsHeadersAndBodyConcurrently(t *testing.T) {
	body := []byte(`{"query":"` + strings.Repeat("x", 64<<10) + `"}`)
	stub := stubserver.New(0)
	stub.Expect(stubserver.Expectation{
		Method: http.MethodPost, Host: "api.example.test", Body: body,
		Header: map[string]string{"Authorization": "Bearer t0k3n", "Content-Type": "application/json", "X-Request-Tag": "loadforge"},
	})
	srv := httptest.NewServer(stub)
	defer srv.Close()

	tr := &http.Transport{MaxIdleConnsPerHost: 64}
	defer tr.CloseIdleConnections()
	d, err := NewHTTPDoer(&http.Client{Transport: tr}, postRequest(srv.URL, body))
	if err != nil {
		t.Fatal(err)
	}
	const goroutines, each = 64, 20
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				if err := d.Do(context.Background()); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if m, mm := stub.Counts(); m != goroutines*each || mm != 0 {
		t.Errorf("matched=%d mismatched=%d, want %d and 0", m, mm, goroutines*each)
	}
}

// mutatingTransport writes into every request's header map and reads its
// body twice, once through Body and once through GetBody, as a transport
// retrying on a reused connection would.
type mutatingTransport struct {
	want   []byte
	mu     sync.Mutex
	errors []string
}

func (m *mutatingTransport) fail(s string) {
	m.mu.Lock()
	m.errors = append(m.errors, s)
	m.mu.Unlock()
}

func (m *mutatingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Set("X-Written-By-Transport", "1")
	req.Header.Del("X-Request-Tag")
	first, err := io.ReadAll(req.Body)
	if err != nil || !bytes.Equal(first, m.want) {
		m.fail("body mismatch")
	}
	if req.GetBody == nil {
		m.fail("no GetBody")
	} else {
		rb, err := req.GetBody()
		if err != nil {
			m.fail(err.Error())
		} else if again, _ := io.ReadAll(rb); !bytes.Equal(again, m.want) {
			m.fail("GetBody replay mismatch")
		}
	}
	if req.ContentLength != int64(len(m.want)) {
		m.fail("content length")
	}
	if req.Header.Get("Authorization") != "Bearer t0k3n" || req.Host != "api.example.test" {
		m.fail("header or host")
	}
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// A transport that writes to the request's headers must not race with
// other requests or change what later requests send: each request gets its
// own header map and its own body reader.
func TestHTTPDoerIsolatesRequestsFromTransport(t *testing.T) {
	body := []byte(`{"a":1}`)
	mt := &mutatingTransport{want: body}
	d, err := NewHTTPDoer(&http.Client{Transport: mt}, postRequest("http://target.test/x", body))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if err := d.Do(context.Background()); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if len(mt.errors) > 0 {
		t.Fatalf("%d failures, first: %s", len(mt.errors), mt.errors[0])
	}
	if _, ok := d.header["X-Written-By-Transport"]; ok || d.header.Get("X-Request-Tag") != "loadforge" {
		t.Errorf("transport writes reached the doer's header template: %v", d.header)
	}
	if _, ok := d.header["Host"]; ok {
		t.Error("Host kept in the header map; it belongs in Request.Host")
	}
}

// maxExtraAllocs bounds what a body and three headers add to a GET.
const maxExtraAllocs = 8

type staticTransport struct{}

func (staticTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// Body replay copies no body bytes: the memory a request allocates does not
// grow with the body, and a body and headers add only a few allocations to
// a plain GET.
func TestHTTPDoerAllocationsDoNotGrowWithBody(t *testing.T) {
	client := &http.Client{Transport: staticTransport{}}
	measure := func(r Request) (allocs float64, bytesPerOp uint64) {
		d, err := NewHTTPDoer(client, r)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		allocs = testing.AllocsPerRun(200, func() { _ = d.Do(ctx) })
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		const n = 200
		for range n {
			_ = d.Do(ctx)
		}
		runtime.ReadMemStats(&after)
		return allocs, (after.TotalAlloc - before.TotalAlloc) / n
	}
	getAllocs, _ := measure(Request{Method: http.MethodGet, URL: "http://target.test/x"})
	smallAllocs, smallBytes := measure(postRequest("http://target.test/x", []byte("{}")))
	bigAllocs, bigBytes := measure(postRequest("http://target.test/x", make([]byte, 256<<10)))

	if bigAllocs != smallAllocs {
		t.Errorf("allocations per request: %v with a 2 B body, %v with 256 KiB: something scales with the body", smallAllocs, bigAllocs)
	}
	if bigBytes > smallBytes+1024 {
		t.Errorf("bytes per request: %d with a 2 B body, %d with 256 KiB: the body is being copied", smallBytes, bigBytes)
	}
	// Measured on go1.23.0 (with and without -race): 8, from the body
	// reader, GetBody's closure, NewRequest's body handling and the header
	// map cloned per request.
	if extra := smallAllocs - getAllocs; extra > maxExtraAllocs {
		t.Errorf("a body and 3 headers add %v allocations per request over a GET (%v), want ≤ %d", extra, getAllocs, maxExtraAllocs)
	}
	t.Logf("allocs/request: GET %v, POST+headers %v; bytes/request: 2 B body %d, 256 KiB body %d",
		getAllocs, smallAllocs, smallBytes, bigBytes)
}

func BenchmarkHTTPDoer(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	defer srv.Close()
	for name, r := range map[string]Request{
		"GET":           {Method: http.MethodGet, URL: srv.URL},
		"POST-1KiB+hdr": postRequest(srv.URL, make([]byte, 1<<10)),
		"POST-64KiB":    postRequest(srv.URL, make([]byte, 64<<10)),
	} {
		b.Run(name, func(b *testing.B) {
			tr := &http.Transport{MaxIdleConnsPerHost: 64}
			defer tr.CloseIdleConnections()
			d, err := NewHTTPDoer(&http.Client{Transport: tr}, r)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := d.Do(context.Background()); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
