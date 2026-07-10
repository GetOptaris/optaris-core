package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestCopyRespHeaders verifies: ordinary headers pass through, hop-by-hop headers and
// Content-Length / Content-Encoding are removed.
func TestCopyRespHeaders(t *testing.T) {
	resp := &http.Response{Header: http.Header{
		"Content-Type":      {"text/event-stream"},
		"X-Custom":          {"keep-me"},
		"Connection":        {"keep-alive"}, // hop-by-hop
		"Transfer-Encoding": {"chunked"},    // hop-by-hop
		"Upgrade":           {"h2c"},        // hop-by-hop
		"Content-Length":    {"123"},
		"Content-Encoding":  {"gzip"},
	}}
	rec := httptest.NewRecorder()
	copyRespHeaders(rec, resp, "")

	if got := rec.Header().Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, should pass through", got)
	}
	if got := rec.Header().Get("X-Custom"); got != "keep-me" {
		t.Errorf("X-Custom = %q, should pass through", got)
	}
	for _, h := range []string{"Connection", "Transfer-Encoding", "Upgrade", "Content-Length", "Content-Encoding"} {
		if v := rec.Header().Get(h); v != "" {
			t.Errorf("%s should be removed, got %q", h, v)
		}
	}
}

// TestCopyRespHeadersRequestID verifies: when requestID is non-empty, the X-Optaris-Request-Id
// header is injected.
func TestCopyRespHeadersRequestID(t *testing.T) {
	resp := &http.Response{Header: http.Header{
		"Content-Type": {"application/json"},
	}}
	rec := httptest.NewRecorder()
	copyRespHeaders(rec, resp, "req_test1234567890")

	if got := rec.Header().Get(HeaderRequestID); got != "req_test1234567890" {
		t.Errorf("%s = %q, should be req_test1234567890", HeaderRequestID, got)
	}
	// When the upstream already has a header of the same name, our value should override it (Set
	// semantics)
	resp.Header.Set(HeaderRequestID, "upstream-override")
	rec2 := httptest.NewRecorder()
	copyRespHeaders(rec2, resp, "req_ours")
	if got := rec2.Header().Get(HeaderRequestID); got != "req_ours" {
		t.Errorf("%s override failed, got %q, should be req_ours", HeaderRequestID, got)
	}
}
