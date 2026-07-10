package proxy

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/model"
)

// chatUsageChunk 是 OpenAI Chat include_usage 末 chunk（choices 空 + 顶层 usage）。
const chatUsageChunk = `data: {"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":40,` +
	`"prompt_tokens_details":{"cached_tokens":30},"completion_tokens_details":{"reasoning_tokens":12}}}` + "\n\n"

// TestStream_OpenAIChatExtractAndStrip：OpenAI Chat 流式、用户**没要** usage——
// 上游（注入 include_usage 后）回带 usage chunk。断言：①用户收到的流里**无** usage chunk、
// 但其余帧（含 [DONE]）字节原样；②res.Usage 已归一化；③转发请求体确含 include_usage:true；
// ④窗口记到输出速度样本。
func TestStream_OpenAIChatExtractAndStrip(t *testing.T) {
	start, content, done := framesOpenAIChat()
	var gotBody string
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, f := range []string{start, content, content, chatUsageChunk, done} {
			_, _ = io.WriteString(w, f)
			flush(w)
			time.Sleep(8 * time.Millisecond)
		}
	})

	// 用户请求体只带 stream:true，未带 include_usage。
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", `{"model":"m1","stream":true}`, nil)
	rec, res := run(in)

	if !res.Committed || !res.Success {
		t.Fatalf("期望 committed=success=true, got %+v", res)
	}
	// 转发请求体应被注入 include_usage:true。
	if !strings.Contains(gotBody, `"include_usage":true`) {
		t.Errorf("转发请求体应含 include_usage:true, got %q", gotBody)
	}
	// 用户收到的流：无 usage chunk，但有内容与 [DONE]。
	body := rec.Body.String()
	if strings.Contains(body, `"usage"`) {
		t.Errorf("用户收到的流不应含 usage chunk, got %q", body)
	}
	if !strings.Contains(body, start) || !strings.Contains(body, content) || !strings.Contains(body, "data: [DONE]") {
		t.Errorf("非 usage 帧应原样保留（含 [DONE]）, got %q", body)
	}
	// res.Usage 已归一化。
	if res.Usage == nil {
		t.Fatalf("res.Usage 应非空")
	}
	want := struct{ in, cr, out, rs int64 }{70, 30, 40, 12}
	if res.Usage.InputTokens != want.in || res.Usage.CacheReadTokens != want.cr ||
		res.Usage.OutputTokens != want.out || res.Usage.ReasoningTokens != want.rs {
		t.Errorf("usage 归一化错误: %+v", *res.Usage)
	}
	// 输出速度样本：流式 + 有 usage + 首末时间差>0 → 应记录。
	m := in.Window.Metrics("ch_1", "m1")
	if !m.HasOutSpeed || m.OutSpeed <= 0 {
		t.Errorf("应记录输出速度样本, got hasOutSpeed=%v speed=%v", m.HasOutSpeed, m.OutSpeed)
	}
}

// TestStream_OpenAIChatKeepUsageWhenUserAsked：用户**原本就要** usage（请求已带
// include_usage:true）→ 不剥离，usage chunk 原样保留给用户。
func TestStream_OpenAIChatKeepUsageWhenUserAsked(t *testing.T) {
	start, content, done := framesOpenAIChat()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, f := range []string{start, content, chatUsageChunk, done} {
			_, _ = io.WriteString(w, f)
			flush(w)
		}
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions",
		`{"model":"m1","stream":true,"stream_options":{"include_usage":true}}`, nil)
	rec, res := run(in)

	if !res.Success {
		t.Fatalf("期望成功, got %+v", res)
	}
	if !strings.Contains(rec.Body.String(), `"usage"`) {
		t.Errorf("用户原本要了 usage → usage chunk 应保留, got %q", rec.Body.String())
	}
	if res.Usage == nil || res.Usage.OutputTokens != 40 {
		t.Errorf("res.Usage 仍应归一化, got %+v", res.Usage)
	}
}

// TestStream_MissingUsageNoSpeedSample：上游流无 usage（普通 chat 流，无 usage chunk）→
// res.Usage 为 nil、窗口**不**记输出速度样本（但成功率 / 首 token 不受影响）。
func TestStream_MissingUsageNoSpeedSample(t *testing.T) {
	start, content, done := framesOpenAIChat()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, f := range []string{start, content, content, done} {
			_, _ = io.WriteString(w, f)
			flush(w)
			time.Sleep(8 * time.Millisecond)
		}
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", `{"model":"m1","stream":true}`, nil)
	_, res := run(in)

	if !res.Success {
		t.Fatalf("期望成功, got %+v", res)
	}
	if res.Usage != nil {
		t.Errorf("缺 usage → res.Usage 应为 nil, got %+v", res.Usage)
	}
	m := in.Window.Metrics("ch_1", "m1")
	if m.HasOutSpeed {
		t.Errorf("缺 usage → 不应记输出速度样本")
	}
	if !m.HasFirstToken {
		t.Errorf("首 token 样本不受影响，应仍记录")
	}
}

// TestNonStream_ExtractUsageNoSpeedSample：非流式各格式 body 顶层 usage → res.Usage 正确；
// 且窗口**不**记首 token / 输出速度样本（非流式不产生这两类）。
func TestNonStream_ExtractUsageNoSpeedSample(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		target string
		body   string
		out    int64
	}{
		{"openai_chat", model.FormatOpenAIChat, "/v1/chat/completions",
			`{"choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`, 5},
		{"claude", model.FormatClaude, "/v1/messages",
			`{"type":"message","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":10,"output_tokens":5}}`, 5},
		{"openai_responses", model.FormatOpenAIResponses, "/v1/responses",
			`{"object":"response","status":"completed","output":[{"type":"message"}],"usage":{"input_tokens":10,"output_tokens":5}}`, 5},
		{"gemini", model.FormatGemini, "/v1beta/models/m1:generateContent",
			`{"candidates":[{"content":{"parts":[{"text":"hi"}]}}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5}}`, 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, tc.body)
			})
			in := mkInput(srv.URL, tc.format, false, tc.target, "{}", nil)
			_, res := run(in)
			if !res.Success {
				t.Fatalf("期望成功, got %+v", res)
			}
			if res.Usage == nil || res.Usage.OutputTokens != tc.out {
				t.Fatalf("res.Usage 错误, got %+v", res.Usage)
			}
			m := in.Window.Metrics("ch_1", "m1")
			if m.HasFirstToken || m.HasOutSpeed {
				t.Errorf("非流式不应有首 token / 速度样本, got ft=%v spd=%v", m.HasFirstToken, m.HasOutSpeed)
			}
		})
	}
}
