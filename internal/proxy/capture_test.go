package proxy

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// TestAttemptCaptureDisabled：未开抓包（Capture=false）时 res.Capture 恒 nil（热路径零额外采集）。
func TestAttemptCaptureDisabled(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"hi"}}]}`)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", `{"model":"m1"}`, nil)
	// in.Capture 默认 false
	_, res := run(in)
	if res.Capture != nil {
		t.Errorf("Capture=false 时 res.Capture 应为 nil，实得 %+v", res.Capture)
	}
}

// TestAttemptCaptureNonStreamSuccess：非流式成功，采集 B（改写后请求头体）+ C（响应头体）。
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
		t.Fatalf("期望成功, got %+v", res)
	}
	ac := res.Capture
	if ac == nil {
		t.Fatal("Capture 应非 nil")
	}
	if ac.RespStatus != 200 {
		t.Errorf("RespStatus = %d, 期望 200", ac.RespStatus)
	}
	if string(ac.RespBody) != body {
		t.Errorf("RespBody = %q, 期望 %q", ac.RespBody, body)
	}
	if string(ac.ReqBody) != `{"model":"m1"}` {
		t.Errorf("ReqBody = %q", ac.ReqBody)
	}
	// 上游请求头是**改写后**的：鉴权替换成渠道 key、且原始未打码（打码留给 aiapi 出口）。
	if got := ac.ReqHeaders.Get("Authorization"); got != "Bearer sk-upstream" {
		t.Errorf("ReqHeaders Authorization = %q, 期望 Bearer sk-upstream（改写后、未打码）", got)
	}
	if !strings.Contains(ac.UpstreamURL, "/v1/chat/completions") {
		t.Errorf("UpstreamURL = %q", ac.UpstreamURL)
	}
}

// TestAttemptCaptureNonStreamFailureFullBody：非 200 失败时，RespBody 完整（含 >2KB），
// 而 RawErr（喂事件）仍截到 ≤2KB。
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
		t.Fatalf("期望 failStatus, got %+v", res)
	}
	if res.Capture == nil || len(res.Capture.RespBody) != 5000 {
		t.Errorf("RespBody 应完整 5000 字节, got %d", len(res.Capture.RespBody))
	}
	if len(res.RawErr) > rawErrLimit {
		t.Errorf("RawErr 应截到 ≤%d, got %d", rawErrLimit, len(res.RawErr))
	}
}

// TestAttemptCaptureStreamSuccess：流式成功，RespBody == 上游完整原始字节（未经 usage 剥离），
// ReqBody 为改写后实际发出的 body（OpenAI Chat 注入了 include_usage），并置 StrippedUsage。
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
		t.Fatalf("期望成功, got %+v", res)
	}
	ac := res.Capture
	if ac == nil {
		t.Fatal("Capture 应非 nil")
	}
	if string(ac.RespBody) != full {
		t.Errorf("RespBody 应为完整上游字节\n got %q\n want %q", ac.RespBody, full)
	}
	if ac.RespBodyTruncated {
		t.Error("不应截断")
	}
	if !strings.Contains(string(ac.ReqBody), "include_usage") {
		t.Errorf("OpenAI Chat 流式 ReqBody 应含注入的 include_usage, got %q", ac.ReqBody)
	}
	if !res.StrippedUsage {
		t.Error("用户未要 usage，应标记 StrippedUsage")
	}
	// 用户实际收到的流仍完整（含开始 / 内容 / 结束）。
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Errorf("转发给用户的流应完整, got %q", rec.Body.String())
	}
}
