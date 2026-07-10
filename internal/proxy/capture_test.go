package proxy

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// TestAttemptCaptureDisabled: when capture is off (Capture=false), res.Capture is always nil (zero
// extra collection on the hot path).
func TestAttemptCaptureDisabled(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"hi"}}]}`)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", `{"model":"m1"}`, nil)
	// in.Capture defaults to false
	_, res := run(in)
	if res.Capture != nil {
		t.Errorf("with Capture=false, res.Capture should be nil, got %+v", res.Capture)
	}
}

// TestAttemptCaptureNonStreamSuccess: non-streaming success, capture B (rewritten request
// headers/body) + C (response headers/body).
func TestAttemptCaptureNonStreamSuccess(t *testing.T) {
	const body = `{"choices":[{"message":{"content":"hi"}}]}`
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", `{"model":"m1"}`,
		map[string]string{"Authorization": "Bearer sk-user-secret"})
	in.Capture = true
	_, res := run(in)
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	ac := res.Capture
	if ac == nil {
		t.Fatal("Capture should be non-nil")
	}
	if ac.RespStatus != 200 {
		t.Errorf("RespStatus = %d, expected 200", ac.RespStatus)
	}
	if string(ac.RespBody) != body {
		t.Errorf("RespBody = %q, expected %q", ac.RespBody, body)
	}
	if string(ac.ReqBody) != `{"model":"m1"}` {
		t.Errorf("ReqBody = %q", ac.ReqBody)
	}
	// The upstream request headers are **rewritten**: auth replaced with the channel key, and
	// raw/unredacted (redaction is left to the aiapi egress).
	if got := ac.ReqHeaders.Get("Authorization"); got != "Bearer sk-upstream" {
		t.Errorf("ReqHeaders Authorization = %q, expected Bearer sk-upstream (rewritten, unredacted)", got)
	}
	if !strings.Contains(ac.UpstreamURL, "/v1/chat/completions") {
		t.Errorf("UpstreamURL = %q", ac.UpstreamURL)
	}
}

// TestAttemptCaptureNonStreamFailureFullBody: on a non-200 failure, RespBody is complete (including
// >2KB), while RawErr (fed to events) is still capped at ≤2KB.
func TestAttemptCaptureNonStreamFailureFullBody(t *testing.T) {
	bigErr := strings.Repeat("E", 5000) // > rawErrLimit(2KB)
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, bigErr)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", "{}", nil)
	in.Capture = true
	_, res := run(in)
	if res.FailClass != failStatus {
		t.Fatalf("expected failStatus, got %+v", res)
	}
	if res.Capture == nil || len(res.Capture.RespBody) != 5000 {
		t.Errorf("RespBody should be a complete 5000 bytes, got %d", len(res.Capture.RespBody))
	}
	if len(res.RawErr) > rawErrLimit {
		t.Errorf("RawErr should be capped at ≤%d, got %d", rawErrLimit, len(res.RawErr))
	}
}

// TestAttemptCaptureStreamSuccess: streaming success, RespBody == upstream's full raw bytes (not
// stripped of usage), ReqBody is the body actually sent after rewriting (OpenAI Chat injected
// include_usage), and StrippedUsage is set.
func TestAttemptCaptureStreamSuccess(t *testing.T) {
	start, content, end := framesOpenAIChat()
	full := start + content + end
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flush(w)
		_, _ = io.WriteString(w, full)
		flush(w)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", `{"model":"m1","stream":true}`, nil)
	in.Capture = true
	rec, res := run(in)
	if !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	ac := res.Capture
	if ac == nil {
		t.Fatal("Capture should be non-nil")
	}
	if string(ac.RespBody) != full {
		t.Errorf("RespBody should be the complete upstream bytes\n got %q\n want %q", ac.RespBody, full)
	}
	if ac.RespBodyTruncated {
		t.Error("should not be truncated")
	}
	if !strings.Contains(string(ac.ReqBody), "include_usage") {
		t.Errorf("OpenAI Chat streaming ReqBody should contain the injected include_usage, got %q", ac.ReqBody)
	}
	if !res.StrippedUsage {
		t.Error("user didn't ask for usage, should mark StrippedUsage")
	}
	// The stream the user actually receives is still complete (start / content / end).
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Errorf("the stream forwarded to the user should be complete, got %q", rec.Body.String())
	}
}
