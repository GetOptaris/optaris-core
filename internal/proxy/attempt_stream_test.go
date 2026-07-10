package proxy

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/model"
)

// TestAttemptStream_Normal：四格式正常流式——开始→内容→内容→结束，分多次 flush 带小延迟。
// 断言：committed=success=true、首 token 样本被记录、lastContentAt>firstContentAt、用户收到
// 完整流、响应头透传（Content-Type + 自定义头）、窗口成功率=1。
func TestAttemptStream_Normal(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		target string
		frames func() (start, content, end string)
	}{
		{"openai_chat", model.FormatOpenAIChat, "/v1/chat/completions", framesOpenAIChat},
		{"claude", model.FormatClaude, "/v1/messages", framesClaude},
		{"openai_responses", model.FormatOpenAIResponses, "/v1/responses", framesOpenAIResponses},
		{"gemini", model.FormatGemini, "/v1beta/models/m1:streamGenerateContent?alt=sse", framesGemini},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start, content, end := tc.frames()
			srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("X-Custom", "keep-me")
				w.WriteHeader(http.StatusOK)
				for _, f := range []string{start, content, content, end} {
					_, _ = io.WriteString(w, f)
					flush(w)
					time.Sleep(8 * time.Millisecond)
				}
			})

			in := mkInput(srv.URL, tc.format, true, tc.target, "{}", nil)
			rec, res := run(in)

			if !res.Committed || !res.Success {
				t.Fatalf("期望 committed=success=true, got committed=%v success=%v failClass=%q",
					res.Committed, res.Success, res.FailClass)
			}
			if res.FirstTokenMs == nil {
				t.Errorf("应记录首 token 计时")
			}
			if !res.LastContentAt.After(res.FirstContentAt) {
				t.Errorf("lastContentAt(%v) 应晚于 firstContentAt(%v)", res.LastContentAt, res.FirstContentAt)
			}
			body := rec.Body.String()
			if !strings.Contains(body, start) || !strings.Contains(body, end) {
				t.Errorf("用户未收到完整流；body=%q", body)
			}
			if got := rec.Header().Get("Content-Type"); got != "text/event-stream" {
				t.Errorf("Content-Type 未透传, got %q", got)
			}
			if got := rec.Header().Get("X-Custom"); got != "keep-me" {
				t.Errorf("自定义头未透传, got %q", got)
			}
			m := in.Window.Metrics("ch_1", "m1")
			if !m.HasSuccess || m.SuccessRate != 1 {
				t.Errorf("窗口成功率应为 1, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
			}
			if !m.HasFirstToken {
				t.Errorf("窗口应有首 token 样本")
			}
		})
	}
}

// TestAttemptStream_Non200：响应码非 200 → 判失败、未提交、窗口记一次失败。
func TestAttemptStream_Non200(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	rec, res := run(in)

	if res.Committed || res.Success || res.FailClass != failStatus {
		t.Fatalf("期望未提交+status 失败, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("未提交不应向用户写任何内容, got %q", rec.Body.String())
	}
	if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 0 {
		t.Errorf("窗口应记一次失败, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
	}
}

// TestAttemptStream_FirstEventNotStart：首个事件不是开始事件 → no_start、未提交。
func TestAttemptStream_FirstEventNotStart(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"foo":"bar"}`+"\n\n") // 非开始、非 ping
		flush(w)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	rec, res := run(in)

	if res.Committed || res.FailClass != failNoStart {
		t.Fatalf("期望 no_start+未提交, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("未提交不应写内容, got %q", rec.Body.String())
	}
}

// TestAttemptStream_T1Timeout：迟迟不发开始事件 → 超 T1 判失败、未提交（短 T1 + 真实等待）。
func TestAttemptStream_T1Timeout(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flush(w)
		<-r.Context().Done() // 挂起到客户端（网关）取消
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	in.Settings.T1FirstEventTimeout = ms(40)

	rec, res := run(in)
	if res.Committed || res.FailClass != failT1Timeout {
		t.Fatalf("期望 t1_timeout+未提交, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("未提交不应写内容, got %q", rec.Body.String())
	}
}

// TestAttemptStream_T2Idle：提交后挂起 → 超 T2 判失败、已提交、按格式写流内错误、记一次失败。
func TestAttemptStream_T2Idle(t *testing.T) {
	start, content, _ := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start+content)
		flush(w)
		<-r.Context().Done() // 提交后挂起
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Settings.T2IdleTimeout = ms(40)

	rec, res := run(in)
	if !res.Committed || res.Success || res.FailClass != failStreamBroken {
		t.Fatalf("期望已提交+stream_broken, got %+v", res)
	}
	if !strings.Contains(rec.Body.String(), "event: error") {
		t.Errorf("应写出 Claude 流内错误, body=%q", rec.Body.String())
	}
	if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 0 {
		t.Errorf("窗口应记一次失败, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
	}
}

// TestAttemptStream_PingDoesNotResetT2：提交后只发 ping（Ignore）→ 仍触发 T2 失败。
func TestAttemptStream_PingDoesNotResetT2(t *testing.T) {
	start, _, _ := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start)
		flush(w)
		// 每 15ms 发一个 ping，持续到被取消；ping 不应重置 T2(40ms)。
		tk := time.NewTicker(15 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tk.C:
				if _, err := io.WriteString(w, claudePing); err != nil {
					return
				}
				flush(w)
			}
		}
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Settings.T2IdleTimeout = ms(40)

	_, res := run(in)
	if !res.Committed || res.FailClass != failStreamBroken {
		t.Fatalf("ping 不应重置 T2，期望已提交+stream_broken, got %+v", res)
	}
}

// TestAttemptStream_MissingEnd：提交后上游中途断开、缺结束事件 → 已提交+stream_broken。
func TestAttemptStream_MissingEnd(t *testing.T) {
	start, content, _ := framesOpenAIChat()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start+content)
		flush(w)
		// 直接返回（关闭连接），不发 [DONE]。
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	rec, res := run(in)

	if !res.Committed || res.Success || res.FailClass != failStreamBroken {
		t.Fatalf("期望已提交+stream_broken, got %+v", res)
	}
	if !strings.Contains(rec.Body.String(), "api_error") {
		t.Errorf("应写出 OpenAI 流内错误(api_error), body=%q", rec.Body.String())
	}
}

// TestAttemptStream_GzipDecompress：上游回 gzip 压缩的 SSE，网关（Transport 透明解压）能正确
// 解析并转发明文流（验证剥 Accept-Encoding 把压缩协商交还 Transport 的链路）。
func TestAttemptStream_GzipDecompress(t *testing.T) {
	start, content, end := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		_, _ = io.WriteString(gz, start+content+end)
		_ = gz.Close()
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}",
		map[string]string{"Accept-Encoding": "gzip"})
	rec, res := run(in)

	if !res.Committed || !res.Success {
		t.Fatalf("gzip 流应能解压解析成功, got %+v", res)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "message_start") || !strings.Contains(body, "message_stop") {
		t.Errorf("解压后明文流不完整, body=%q", body)
	}
}

// TestAttemptStream_ClientCancel：用户在流式中途断连 → ClientCanceled、不记上游失败样本。
func TestAttemptStream_ClientCancel(t *testing.T) {
	start, content, _ := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start+content)
		flush(w)
		<-r.Context().Done() // 等客户端（网关）断连
	})

	ctx, cancel := context.WithCancel(context.Background())
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Original = in.Original.WithContext(ctx)

	rec := httptest.NewRecorder()
	done := make(chan AttemptResult, 1)
	go func() { done <- Attempt(ctx, rec, in) }()

	time.Sleep(30 * time.Millisecond) // 待其提交后再断连
	cancel()

	res := <-done
	if !res.ClientCanceled {
		t.Fatalf("期望 ClientCanceled, got %+v", res)
	}
	if m := in.Window.Metrics("ch_1", "m1"); m.HasSuccess {
		t.Errorf("客户端断连不应喂样本, 但窗口有记录")
	}
}

// TestAttemptStream_PreCommitBufferCap：提交前上游持续推送但迟迟不发开始事件（无帧边界数据，
// scanner 不产帧、不触发 no_start）→ 撑爆提交前缓冲上限 → precommit_oversize、未提交、不写内容、
// 记一次失败。把 MaxResponseBodyBytes 调小，远在 T1 前触发。
func TestAttemptStream_PreCommitBufferCap(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flush(w)
		chunk := strings.Repeat("x", 1024) // 无空行 → 永不成帧、永不提交
		for {
			select {
			case <-r.Context().Done(): // 网关判失败后取消，停止空转
				return
			default:
				if _, err := io.WriteString(w, chunk); err != nil {
					return
				}
				flush(w)
			}
		}
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	in.Settings.MaxResponseBodyBytes = 4096 // 小上限

	rec, res := run(in)
	if res.Committed || res.Success || res.FailClass != failPreCommitOversize {
		t.Fatalf("期望 precommit_oversize+未提交, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("未提交不应写内容, got %d 字节", rec.Body.Len())
	}
	if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 0 {
		t.Errorf("应记一次失败, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
	}
}
