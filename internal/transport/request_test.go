package transport

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

const secret = "s3cr3t-Bearer-value"

func requestPrepare() Command {
	c := validPrepare()
	c.Prepare.Method = "POST"
	c.Prepare.Headers = map[string]string{
		"Authorization": "Bearer " + secret,
		"X-Api-Key":     secret,
		"Content-Type":  "application/json",
		"Host":          "api.example.test",
		"X-Request-Tag": "plain",
	}
	c.Prepare.Body = []byte(`{"q":1}`)
	return c
}

func TestRequestPrepareValid(t *testing.T) {
	c := requestPrepare()
	if err := c.Validate(); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var got Command
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, c) {
		t.Errorf("round trip: got %+v, want %+v", got.Prepare, c.Prepare)
	}
}

func TestRequestPrepareRejects(t *testing.T) {
	long := strings.Repeat("a", MaxHeaderValueBytes+1)
	for name, mut := range map[string]func(p *Prepare){
		"redacted copy":         func(p *Prepare) { p.Redacted = true },
		"method not a token":    func(p *Prepare) { p.Method = "GE T" },
		"header name not token": func(p *Prepare) { p.Headers["X Bad"] = "v" },
		"header name empty":     func(p *Prepare) { p.Headers[""] = "v" },
		"header name too long":  func(p *Prepare) { p.Headers[strings.Repeat("x", MaxHeaderNameBytes+1)] = "v" },
		"case duplicate":        func(p *Prepare) { p.Headers["content-type"] = "text/plain" },
		"value CRLF":            func(p *Prepare) { p.Headers["X-Inject"] = "a\r\nX-Evil: 1" },
		"value NUL":             func(p *Prepare) { p.Headers["X-Inject"] = "a\x00" },
		"value DEL":             func(p *Prepare) { p.Headers["X-Inject"] = "a\x7f" },
		"value too long":        func(p *Prepare) { p.Headers["X-Long"] = long },
		"empty host":            func(p *Prepare) { p.Headers["Host"] = "" },
		"content-length":        func(p *Prepare) { p.Headers["Content-Length"] = "7" },
		"transfer-encoding":     func(p *Prepare) { p.Headers["transfer-encoding"] = "chunked" },
		"connection":            func(p *Prepare) { p.Headers["Connection"] = "close" },
		"keep-alive":            func(p *Prepare) { p.Headers["Keep-Alive"] = "timeout=5" },
		"proxy-connection":      func(p *Prepare) { p.Headers["Proxy-Connection"] = "keep-alive" },
		"upgrade":               func(p *Prepare) { p.Headers["Upgrade"] = "h2c" },
		"te":                    func(p *Prepare) { p.Headers["TE"] = "trailers" },
		"trailer":               func(p *Prepare) { p.Headers["Trailer"] = "X" },
		"expect":                func(p *Prepare) { p.Headers["Expect"] = "100-continue" },
		"body too large":        func(p *Prepare) { p.Body = make([]byte, MaxBodyBytes+1) },
		"body without type":     func(p *Prepare) { delete(p.Headers, "Content-Type") },
		"HEAD with body":        func(p *Prepare) { p.Method = "HEAD" },
		"too many headers": func(p *Prepare) {
			for i := range MaxHeaders {
				p.Headers[fmt.Sprintf("X-H-%d", i)] = "v"
			}
		},
		"headers total too large": func(p *Prepare) {
			for i := range 5 {
				p.Headers[fmt.Sprintf("X-Big-%d", i)] = long[:MaxHeaderValueBytes]
			}
		},
	} {
		c := requestPrepare()
		mut(c.Prepare)
		err := c.Validate()
		if err == nil {
			t.Errorf("%s: accepted", name)
			continue
		}
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "X-Evil") {
			t.Errorf("%s: error quotes a header value: %v", name, err)
		}
	}
}

func TestRequestErrorsNeverQuoteValues(t *testing.T) {
	// A sensitive header whose value is itself invalid: the error must name
	// the header and nothing of the value.
	c := requestPrepare()
	c.Prepare.Headers["Authorization"] = "Bearer " + secret + "\n"
	err := c.Validate()
	if err == nil || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "Authorization") {
		t.Fatalf("got %v, want an error naming Authorization without its value", err)
	}
}

func TestRequestBodyWithoutHeadersIsOptional(t *testing.T) {
	c := validPrepare() // GET, no headers, no body: today's runs stay valid
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Prepare.Method = "DELETE"
	c.Prepare.Headers = map[string]string{"X-Only": "1"}
	if err := c.Validate(); err != nil {
		t.Fatalf("headers without body: %v", err)
	}
}

func TestIsSensitiveHeader(t *testing.T) {
	for _, n := range []string{"Authorization", "authorization", "Proxy-Authorization", "Cookie", "Set-Cookie",
		"X-Api-Key", "X-API-KEY", "Api-Key", "X-Auth-Token", "X-Amz-Security-Token", "X-Csrf-Token",
		"X-Client-Secret", "X-Password", "X-Session-Id", "X-Signature", "Idempotency-Key"} {
		if !IsSensitiveHeader(n) {
			t.Errorf("%s: not sensitive", n)
		}
	}
	for _, n := range []string{"Content-Type", "Accept", "Host", "User-Agent", "X-Request-Id", "Accept-Encoding"} {
		if IsSensitiveHeader(n) {
			t.Errorf("%s: sensitive", n)
		}
	}
}

func TestRedact(t *testing.T) {
	c := requestPrepare()
	orig := *c.Prepare
	origHeaders := map[string]string{}
	for k, v := range orig.Headers {
		origHeaders[k] = v
	}
	r := c.Prepare.Redact()

	if !reflect.DeepEqual(c.Prepare.Headers, origHeaders) || c.Prepare.Redacted {
		t.Fatal("Redact modified its receiver")
	}
	if !r.Redacted {
		t.Error("copy not marked redacted")
	}
	want := map[string]string{
		"Authorization": RedactedValue, "X-Api-Key": RedactedValue,
		"Content-Type": "application/json", "Host": "api.example.test", "X-Request-Tag": "plain",
	}
	if !reflect.DeepEqual(r.Headers, want) {
		t.Errorf("headers: got %v, want %v", r.Headers, want)
	}
	if string(r.Body) != string(orig.Body) {
		t.Errorf("body changed: %q", r.Body)
	}
	b, _ := json.Marshal(r)
	if strings.Contains(string(b), secret) {
		t.Errorf("redacted JSON holds the secret: %s", b)
	}
	// A stored copy can never be sent.
	cmd := c
	cmd.Prepare = &r
	if err := cmd.Validate(); err == nil {
		t.Error("redacted PREPARE accepted")
	}
	// Mutating the copy leaves the original alone.
	r.Body[0] = 'X'
	r.Workers[0] = "zz"
	if orig.Body[0] == 'X' || orig.Workers[0] == "zz" {
		t.Error("copy shares storage with the original")
	}
}

func TestRedactWithoutHeaders(t *testing.T) {
	p := *validPrepare().Prepare
	r := p.Redact()
	if r.Headers != nil || r.Body != nil || !r.Redacted {
		t.Errorf("got %+v", r)
	}
}

func TestRequestDigest(t *testing.T) {
	c := requestPrepare()
	d := c.Prepare.RequestDigest()
	if len(d) != 64 {
		t.Fatalf("digest %q", d)
	}
	r := c.Prepare.Redact()
	if r.RequestDigest() != d {
		t.Error("redacting changed the digest")
	}
	// Header name case and map order do not matter.
	same := requestPrepare()
	same.Prepare.Headers = map[string]string{}
	for k, v := range c.Prepare.Headers {
		same.Prepare.Headers[strings.ToLower(k)] = v
	}
	if same.Prepare.RequestDigest() != d {
		t.Error("header name case changed the digest")
	}
	// The secret's value is not part of the digest: it never leaves the
	// controller in any form.
	other := requestPrepare()
	other.Prepare.Headers["Authorization"] = "Bearer different"
	if other.Prepare.RequestDigest() != d {
		t.Error("digest depends on a secret value")
	}
	// Everything else is.
	for name, mut := range map[string]func(p *Prepare){
		"method":       func(p *Prepare) { p.Method = "PUT" },
		"url":          func(p *Prepare) { p.TargetURL += "/y" },
		"plain header": func(p *Prepare) { p.Headers["X-Request-Tag"] = "other" },
		"added header": func(p *Prepare) { p.Headers["X-New"] = "" },
		"no headers":   func(p *Prepare) { p.Headers = nil },
		"body":         func(p *Prepare) { p.Body = []byte(`{"q":2}`) },
		"no body":      func(p *Prepare) { p.Body = nil },
		// Length prefixes: moving bytes between fields changes the digest.
		"shifted": func(p *Prepare) { p.Headers = map[string]string{"X-Request-Tag": "plai", "N": ""} },
	} {
		m := requestPrepare()
		mut(m.Prepare)
		if m.Prepare.RequestDigest() == d {
			t.Errorf("%s: digest unchanged", name)
		}
	}
	// A plain GET has a digest too: every ready ack carries one.
	if validPrepare().Prepare.RequestDigest() == "" {
		t.Error("no digest for a GET")
	}
}
