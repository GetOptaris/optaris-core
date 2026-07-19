package proxy

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/model"
)

// TestAttemptNonStream_Normal: normal non-streaming for all four formats — returns 200 with full
// JSON → passed through, success, not committed (non-streaming Committed is always false, always
// safe to retry).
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
				t.Fatalf("expected success+not committed, got %+v", res)
			}
			if rec.Body.String() != tc.body {
				t.Errorf("body not passed through verbatim, got %q want %q", rec.Body.String(), tc.body)
			}
			if rec.Header().Get("Content-Type") != "application/json" {
				t.Errorf("Content-Type not passed through")
			}
			if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 1 {
				t.Errorf("window success rate should be 1, got %+v", m)
			}
		})
	}
}

// TestAttemptNonStream_Non200: response code is not 200 → status failure, not committed.
func TestAttemptNonStream_Non200(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "upstream down")
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", "{}", nil)
	_, res := run(in)
	if res.Committed || res.Success || res.FailClass != failStatus {
		t.Fatalf("expected status+not committed, got %+v", res)
	}
}

// TestAttemptNonStream_TimeoutBeforeHeaders: the upstream connects but never writes response headers
// (Do blocks). NonStreamTimeout must still fire — it covers "request sent → full body", not just the
// body read after headers arrive. Before the fix this was unbounded and hung.
func TestAttemptNonStream_TimeoutBeforeHeaders(t *testing.T) {
	release := make(chan struct{})
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		// Never write headers: sharedClient.Do stays blocked.
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	// Runs before srv.Close (LIFO): unblock the handler so teardown doesn't wait on it.
	t.Cleanup(func() { close(release) })
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", "{}", nil)
	in.Settings.NonStreamTimeout = ms(40)

	start := time.Now()
	_, res := run(in)
	if res.Committed || res.Success || res.FailClass != failNonStreamTO {
		t.Fatalf("expected non_stream_timeout+not committed, got %+v", res)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Errorf("NonStreamTimeout did not cover the header-wait phase: took %v (want < 500ms)", elapsed)
	}
}

// TestAttemptNonStream_BadBody: 200 but the body doesn't match the expected success structure →
// bad_body, not committed, retryable.
func TestAttemptNonStream_BadBody(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"error_envelope", `{"error":{"message":"bad","type":"invalid"}}`}, // 200 + error envelope
		{"missing_field", `{"id":"x","object":"chat.completion"}`},         // missing choices
		{"truncated_json", `{"choices":[{"message":`},                      // truncated JSON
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
				t.Fatalf("expected bad_body+not committed, got %+v", res)
			}
			if rec.Body.Len() != 0 {
				t.Errorf("must not pass through to the user when validation fails, got %q", rec.Body.String())
			}
		})
	}
}

// TestAttemptNonStream_Oversize: upstream response body exceeds the limit → oversize, not
// committed, retryable (not 413). Set the limit very small and have the mock return a body larger
// than it.
func TestAttemptNonStream_Oversize(t *testing.T) {
	big := `{"choices":[{"message":{"content":"` + strings.Repeat("x", 200) + `"}}]}`
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, big)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, false, "/v1/chat/completions", "{}", nil)
	in.Settings.MaxResponseBodyBytes = 50 // far smaller than body

	rec, res := run(in)
	if res.Committed || res.Success || res.FailClass != failOversize {
		t.Fatalf("expected oversize+not committed, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("over-limit must not pass through, got %q", rec.Body.String())
	}
}
