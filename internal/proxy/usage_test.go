package proxy

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/model"
)

// chatUsageChunk is the OpenAI Chat include_usage final chunk (empty choices + top-level usage).
const chatUsageChunk = `data: {"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":40,` +
	`"prompt_tokens_details":{"cached_tokens":30},"completion_tokens_details":{"reasoning_tokens":12}}}` + "\n\n"

// TestStream_OpenAIChatExtractAndStrip: OpenAI Chat streaming, the user **did not ask for** usage —
// the upstream (after include_usage injection) returns a usage chunk. Asserts: (1) the stream the
// user receives has **no** usage chunk, but the other frames (including [DONE]) are byte-for-byte;
// (2) res.Usage is normalized; (3) the forwarded request body does contain include_usage:true; (4)
// the window records an output-speed sample.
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

	// The user request body carries only stream:true, no include_usage.
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", `{"model":"m1","stream":true}`, nil)
	rec, res := run(in)

	if !res.Committed || !res.Success {
		t.Fatalf("expected committed=success=true, got %+v", res)
	}
	// The forwarded request body should have include_usage:true injected.
	if !strings.Contains(gotBody, `"include_usage":true`) {
		t.Errorf("forwarded request body should contain include_usage:true, got %q", gotBody)
	}
	// The stream the user receives: no usage chunk, but content and [DONE].
	body := rec.Body.String()
	if strings.Contains(body, `"usage"`) {
		t.Errorf("the stream the user receives should not contain a usage chunk, got %q", body)
	}
	if !strings.Contains(body, start) || !strings.Contains(body, content) || !strings.Contains(body, "data: [DONE]") {
		t.Errorf("non-usage frames should be preserved verbatim (including [DONE]), got %q", body)
	}
	// res.Usage is normalized.
	if res.Usage == nil {
		t.Fatalf("res.Usage should be non-nil")
	}
	want := struct{ in, cr, out, rs int64 }{70, 30, 40, 12}
	if res.Usage.InputTokens != want.in || res.Usage.CacheReadTokens != want.cr ||
		res.Usage.OutputTokens != want.out || res.Usage.ReasoningTokens != want.rs {
		t.Errorf("usage normalization wrong: %+v", *res.Usage)
	}
	// Output-speed sample: streaming + has usage + first/last time diff > 0 → should be recorded.
	m := in.Window.Metrics("ch_1", "m1")
	if !m.HasOutSpeed || m.OutSpeed <= 0 {
		t.Errorf("should record an output-speed sample, got hasOutSpeed=%v speed=%v", m.HasOutSpeed, m.OutSpeed)
	}
}

// TestStream_OpenAIChatKeepUsageWhenUserAsked: the user **asked for** usage to begin with (the
// request already carries include_usage:true) → no stripping, the usage chunk is preserved verbatim
// for the user.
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
		t.Fatalf("expected success, got %+v", res)
	}
	if !strings.Contains(rec.Body.String(), `"usage"`) {
		t.Errorf("the user asked for usage → the usage chunk should be preserved, got %q", rec.Body.String())
	}
	if res.Usage == nil || res.Usage.OutputTokens != 40 {
		t.Errorf("res.Usage should still be normalized, got %+v", res.Usage)
	}
}

// TestStream_MissingUsageNoSpeedSample: the upstream stream has no usage (a plain chat stream, no
// usage chunk) → res.Usage is nil, the window records **no** output-speed sample (but success rate
// / first token are unaffected).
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
		t.Fatalf("expected success, got %+v", res)
	}
	if res.Usage != nil {
		t.Errorf("missing usage → res.Usage should be nil, got %+v", res.Usage)
	}
	m := in.Window.Metrics("ch_1", "m1")
	if m.HasOutSpeed {
		t.Errorf("missing usage → should not record an output-speed sample")
	}
	if !m.HasFirstToken {
		t.Errorf("first-token sample is unaffected, should still be recorded")
	}
}

// TestNonStream_ExtractUsageNoSpeedSample: non-streaming, each format's top-level body usage →
// res.Usage is correct; and the window records **no** first-token / output-speed sample
// (non-streaming produces neither).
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
				t.Fatalf("expected success, got %+v", res)
			}
			if res.Usage == nil || res.Usage.OutputTokens != tc.out {
				t.Fatalf("res.Usage wrong, got %+v", res.Usage)
			}
			m := in.Window.Metrics("ch_1", "m1")
			if m.HasFirstToken || m.HasOutSpeed {
				t.Errorf("non-streaming should have no first-token / speed sample, got ft=%v spd=%v", m.HasFirstToken, m.HasOutSpeed)
			}
		})
	}
}
