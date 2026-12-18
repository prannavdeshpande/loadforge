package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/textproto"
)

// Request is what an HTTPDoer sends on every call. A "Host" header sets the
// request's Host (the Host header line only: dialing, TLS server name and
// certificate checks follow URL). Body, if set, is sent with every request.
// The caller must not modify Header or Body after NewHTTPDoer.
type Request struct {
	Method string
	URL    string
	Header map[string]string
	Body   []byte
}

// HTTPDoer sends one HTTP request per call. A transport error or a 5xx
// status is an error; the body is read to the end so that latency covers
// the whole response.
//
// Do runs on many executors at once (Config.MaxInFlight). Everything an
// HTTPDoer holds is built once by NewHTTPDoer and only read afterwards:
// each request gets its own clone of the header map and its own reader
// over the shared body bytes, so no reader position or map is shared
// between requests, and no body bytes are copied.
type HTTPDoer struct {
	client *http.Client
	method string
	url    string
	header http.Header // canonical keys, without Host; cloned per request
	host   string
	body   []byte
}

// NewHTTPDoer checks r once and returns a doer that sends it.
func NewHTTPDoer(client *http.Client, r Request) (*HTTPDoer, error) {
	if client == nil {
		return nil, errors.New("engine: nil http.Client")
	}
	// Building one request validates the method and the URL.
	if _, err := http.NewRequest(r.Method, r.URL, nil); err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	h := &HTTPDoer{client: client, method: r.Method, url: r.URL}
	if len(r.Body) > 0 {
		h.body = r.Body
	}
	for name, value := range r.Header {
		canon := textproto.CanonicalMIMEHeaderKey(name)
		if canon == "Host" {
			h.host = value
			continue
		}
		if h.header == nil {
			h.header = make(http.Header, len(r.Header))
		}
		if _, dup := h.header[canon]; dup {
			return nil, fmt.Errorf("engine: header %q is set twice", canon)
		}
		h.header[canon] = []string{value}
	}
	return h, nil
}

func (h *HTTPDoer) Do(ctx context.Context) error {
	var body io.Reader // a nil *bytes.Reader would be a non-nil io.Reader
	if h.body != nil {
		// Its own read position over the shared bytes. NewRequest derives
		// ContentLength and GetBody from it, so a retry on a reused
		// connection replays the body from the start.
		body = bytes.NewReader(h.body)
	}
	req, err := http.NewRequestWithContext(ctx, h.method, h.url, body)
	if err != nil {
		return err
	}
	if h.header != nil {
		req.Header = h.header.Clone()
	}
	if h.host != "" {
		req.Host = h.host
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode >= 500 {
		return fmt.Errorf("engine: %s %s: status %d", h.method, h.url, resp.StatusCode)
	}
	return nil
}
