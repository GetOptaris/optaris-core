package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestCopyRespHeaders 校验：普通头透传，逐跳头与 Content-Length / Content-Encoding 被剔除。
func TestCopyRespHeaders(t *testing.T) {
	resp := &http.Response{Header: http.Header{
		"Content-Type":      {"text/event-stream"},
		"X-Custom":          {"keep-me"},
		"Connection":        {"keep-alive"}, // 逐跳
		"Transfer-Encoding": {"chunked"},    // 逐跳
		"Upgrade":           {"h2c"},        // 逐跳
		"Content-Length":    {"123"},
		"Content-Encoding":  {"gzip"},
	}}
	rec := httptest.NewRecorder()
	copyRespHeaders(rec, resp, "")

	if got := rec.Header().Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, 应透传", got)
	}
	if got := rec.Header().Get("X-Custom"); got != "keep-me" {
		t.Errorf("X-Custom = %q, 应透传", got)
	}
	for _, h := range []string{"Connection", "Transfer-Encoding", "Upgrade", "Content-Length", "Content-Encoding"} {
		if v := rec.Header().Get(h); v != "" {
			t.Errorf("%s 应被剔除, got %q", h, v)
		}
	}
}

// TestCopyRespHeadersRequestID 校验：requestID 非空时注入 X-Optaris-Request-Id 头。
func TestCopyRespHeadersRequestID(t *testing.T) {
	resp := &http.Response{Header: http.Header{
		"Content-Type": {"application/json"},
	}}
	rec := httptest.NewRecorder()
	copyRespHeaders(rec, resp, "req_test1234567890")

	if got := rec.Header().Get(HeaderRequestID); got != "req_test1234567890" {
		t.Errorf("%s = %q, 应为 req_test1234567890", HeaderRequestID, got)
	}
	// 上游已有同名头时，我们的值应覆盖（Set 语义）
	resp.Header.Set(HeaderRequestID, "upstream-override")
	rec2 := httptest.NewRecorder()
	copyRespHeaders(rec2, resp, "req_ours")
	if got := rec2.Header().Get(HeaderRequestID); got != "req_ours" {
		t.Errorf("%s 覆盖失败, got %q, 应为 req_ours", HeaderRequestID, got)
	}
}
