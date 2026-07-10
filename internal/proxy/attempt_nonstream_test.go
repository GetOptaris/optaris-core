package proxy

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// TestAttemptNonStream_Normal：四格式正常非流式——返 200 完整 JSON → 透传、success、未提交
// （非流式 Committed 恒 false，永远可安全重试）。
func TestAttemptNonStream_Normal(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		target string
		body   string
	}{
		{"openai_chat", model.FormatOpenAIChat, "/v1/chat/completions", `{"choices":[{"message":{"content":"hi"}}]}`},
		{"openai_responses", model.FormatOpenAIResponses, "/v1/responses", `{"output":[],"status":"completed"}`},
		{"claude", model.FormatClaude, "/v1/messages", `{"type":"message","content":[{"type":"text","text":"hi"}]}`},
		{"gemini", model.FormatGemini, "/v1beta/models/m1:generateContent", `{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.body)
			})
			in := mkInput(srv.URL, tc.format, false, tc.target, "{}", nil)
			rec, res := run(in)

			if !res.Success || res.Committed {
				t.Fatalf("期望 success+未提交, got %+v", res)
			}
			if rec.Body.String() != tc.body {
				t.Errorf("body 未原样透传, got %q 期望 %q", rec.Body.String(), tc.body)
			}
			if rec.Header().Get("Content-Type") != "application/json" {
				t.Errorf("Content-Type 未透传")
			}
			if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 1 {
				t.Errorf("窗口成功率应为 1, got %+v", m)
			}
		})
	}
}

// TestAttemptNonStream_Non200：响应码非 200 → status 失败、未提交。
func TestAttemptNonStream_Non200(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "upstream down")
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", "{}", nil)
	_, res := run(in)
	if res.Committed || res.Success || res.FailClass != failStatus {
		t.Fatalf("期望 status+未提交, got %+v", res)
	}
}

// TestAttemptNonStream_BadBody：200 但 body 不符合预期成功结构 → bad_body、未提交、可重试。
func TestAttemptNonStream_BadBody(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"error_envelope", `{"error":{"message":"bad","type":"invalid"}}`}, // 200 + error 信封
		{"missing_field", `{"id":"x","object":"chat.completion"}`},         // 缺 choices
		{"truncated_json", `{"choices":[{"message":`},                      // 截断 JSON
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.body)
			})
			in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", "{}", nil)
			rec, res := run(in)
			if res.Committed || res.Success || res.FailClass != failBadBody {
				t.Fatalf("期望 bad_body+未提交, got %+v", res)
			}
			if rec.Body.Len() != 0 {
				t.Errorf("未通过校验不应透传给用户, got %q", rec.Body.String())
			}
		})
	}
}

// TestAttemptNonStream_Oversize：上游响应体超上限 → oversize、未提交、可重试（而非 413）。
// 把上限调成很小，mock 返超出它的 body。
func TestAttemptNonStream_Oversize(t *testing.T) {
	big := `{"choices":[{"message":{"content":"` + strings.Repeat("x", 200) + `"}}]}`
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, big)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", "{}", nil)
	in.Settings.MaxResponseBodyBytes = 50 // 远小于 body

	rec, res := run(in)
	if res.Committed || res.Success || res.FailClass != failOversize {
		t.Fatalf("期望 oversize+未提交, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("超限不应透传, got %q", rec.Body.String())
	}
}
