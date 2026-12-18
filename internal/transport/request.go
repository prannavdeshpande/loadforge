package transport

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"net/textproto"
	"sort"
	"strings"
)

// Bounds on the request a run sends (design.md §6.1). A PREPARE must fit in
// one NATS message, and every worker holds the body and headers for the
// whole run.
const (
	MaxHeaders          = 64
	MaxHeaderNameBytes  = 256
	MaxHeaderValueBytes = 8 << 10
	// MaxHeaderBytes bounds the sum of every name and value.
	MaxHeaderBytes = 32 << 10
	// MaxBodyBytes bounds the decoded body.
	MaxBodyBytes = 256 << 10
)

// RedactedValue replaces a sensitive header's value in a stored config.
const RedactedValue = "[REDACTED]"

// forbiddenHeaders are set by the HTTP client from the connection and the
// body, or change how a request is timed (Expect: 100-continue would make
// the client wait before sending the body, and that wait would be recorded
// as latency). A run may not set them.
var forbiddenHeaders = map[string]bool{
	"Connection":        true,
	"Content-Length":    true,
	"Expect":            true,
	"Keep-Alive":        true,
	"Proxy-Connection":  true,
	"Te":                true,
	"Trailer":           true,
	"Transfer-Encoding": true,
	"Upgrade":           true,
}

// sensitiveSubstrings mark a header as secret when its lower-cased name
// contains any of them. The list is deliberately broad: redacting a header
// that was not secret only makes the stored config less useful for audit.
var sensitiveSubstrings = []string{"auth", "token", "secret", "passw", "key", "session", "cookie", "signature"}

// IsSensitiveHeader reports whether a header's value must never be stored
// or logged (design.md §6.1).
func IsSensitiveHeader(name string) bool {
	n := strings.ToLower(name)
	for _, s := range sensitiveSubstrings {
		if strings.Contains(n, s) {
			return true
		}
	}
	return false
}

// validateRequest checks the request part of a PREPARE. Its errors name a
// header but never quote its value, which may be a secret.
func (p *Prepare) validateRequest() error {
	if !isToken(p.Method) {
		return fmt.Errorf("transport: method %q is not a valid HTTP method token", p.Method)
	}
	if len(p.Headers) > MaxHeaders {
		return fmt.Errorf("transport: %d headers exceeds the limit of %d", len(p.Headers), MaxHeaders)
	}
	seen := make(map[string]string, len(p.Headers))
	total := 0
	for name, value := range p.Headers {
		if len(name) > MaxHeaderNameBytes {
			return fmt.Errorf("transport: a header name is %d bytes, over the limit of %d", len(name), MaxHeaderNameBytes)
		}
		if !isToken(name) {
			return fmt.Errorf("transport: header name %q is not a valid token", name)
		}
		canon := textproto.CanonicalMIMEHeaderKey(name)
		if prev, dup := seen[canon]; dup {
			return fmt.Errorf("transport: headers %q and %q differ only in case", prev, name)
		}
		seen[canon] = name
		if forbiddenHeaders[canon] {
			return fmt.Errorf("transport: header %q is set by the client and may not be configured", name)
		}
		if len(value) > MaxHeaderValueBytes {
			return fmt.Errorf("transport: value of header %q is %d bytes, over the limit of %d", name, len(value), MaxHeaderValueBytes)
		}
		if !validHeaderValue(value) {
			return fmt.Errorf("transport: value of header %q contains a control character", name)
		}
		if canon == "Host" && value == "" {
			return errors.New(`transport: header "Host" is empty`)
		}
		total += len(name) + len(value)
	}
	if total > MaxHeaderBytes {
		return fmt.Errorf("transport: headers total %d bytes, over the limit of %d", total, MaxHeaderBytes)
	}
	if len(p.Body) > MaxBodyBytes {
		return fmt.Errorf("transport: body is %d bytes, over the limit of %d", len(p.Body), MaxBodyBytes)
	}
	if len(p.Body) > 0 {
		if p.Method == "HEAD" {
			return errors.New("transport: a HEAD request cannot carry a body")
		}
		if _, ok := seen["Content-Type"]; !ok {
			return errors.New("transport: a request with a body needs a Content-Type header")
		}
	}
	return nil
}

// Redact returns a copy of p that is safe to store and show: every
// sensitive header's value is RedactedValue, and Redacted is set so the
// copy can never be sent as a PREPARE. The body is kept as it is
// (design.md §3.1). p is not modified.
func (p Prepare) Redact() Prepare {
	p.Workers = append([]string(nil), p.Workers...)
	if p.Headers != nil {
		h := make(map[string]string, len(p.Headers))
		for name, value := range p.Headers {
			if IsSensitiveHeader(name) {
				value = RedactedValue
			}
			h[name] = value
		}
		p.Headers = h
	}
	p.Body = append([]byte(nil), p.Body...)
	if len(p.Body) == 0 {
		p.Body = nil
	}
	p.Redacted = true
	return p
}

// RequestDigest identifies the request a run sends: method, URL, headers
// (sensitive values redacted, so the digest reveals no secret) and body.
// A worker returns it in its PREPARE ack and the controller compares it
// with its own, so a worker that did not load the request exactly, such as
// one that predates headers and bodies and ignored those fields, cannot
// join a run (design.md §6.1). It is the same for p and p.Redact().
func (p *Prepare) RequestDigest() string {
	h := sha256.New()
	field(h, "loadforge-request-v1")
	field(h, p.Method)
	field(h, p.TargetURL)
	names := make([]string, 0, len(p.Headers))
	canon := make(map[string]string, len(p.Headers))
	for name, value := range p.Headers {
		c := textproto.CanonicalMIMEHeaderKey(name)
		if IsSensitiveHeader(name) {
			value = RedactedValue
		}
		names = append(names, c)
		canon[c] = value
	}
	sort.Strings(names)
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(names)))
	h.Write(n[:])
	for _, c := range names {
		field(h, c)
		field(h, canon[c])
	}
	field(h, string(p.Body))
	return hex.EncodeToString(h.Sum(nil))
}

// field writes s length-prefixed, so no two different requests encode the
// same.
func field(h hash.Hash, s string) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(s)))
	h.Write(n[:])
	h.Write([]byte(s))
}

// isToken reports whether s is a non-empty RFC 9110 token, which is what
// both a method and a header name must be.
func isToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

// validHeaderValue rejects control characters other than horizontal tab,
// which would let a value end the header line or be refused by the client
// on every request.
func validHeaderValue(v string) bool {
	for i := 0; i < len(v); i++ {
		if c := v[i]; (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}
