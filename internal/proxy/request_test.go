package proxy

import (
	"context"
	"strings"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// TestBuildUpstreamRequest_OpenAI verifies: trim-trailing-slash BaseURL + original path + verbatim
// query; Authorization swapped for the channel key, position unchanged; custom header passes
// through; Accept-Encoding is stripped.
func TestBuildUpstreamRequest_OpenAI(t *testing.T) {
	in := mkInput("https://up.example/", model.FormatOpenAIChat, true,
		"/v1/chat/completions?foo=bar&baz=1", `{"model":"m1"}`,
		map[string]string{
			"Authorization":   "Bearer sk-user",
			"X-Custom":        "keep-me",
			"Accept-Encoding": "gzip, br",
		})
	in.Channel.APIKey = "sk-CHANNEL"

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if got := req.URL.Scheme + "://" + req.URL.Host + req.URL.Path; got != "https://up.example/v1/chat/completions" {
		t.Errorf("URL = %q", got)
	}
	if req.URL.RawQuery != "foo=bar&baz=1" {
		t.Errorf("query should pass through verbatim, got %q", req.URL.RawQuery)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer sk-CHANNEL" {
		t.Errorf("Authorization = %q, expected replaced with channel key", got)
	}
	if got := req.Header.Get("X-Custom"); got != "keep-me" {
		t.Errorf("custom header should pass through, got %q", got)
	}
	if got := req.Header.Get("Accept-Encoding"); got != "" {
		t.Errorf("Accept-Encoding should be stripped, got %q", got)
	}
}

// TestBuildUpstreamRequest_Claude verifies x-api-key is swapped for the channel key; and when the
// user also carried Authorization, it is cleared before forwarding — to keep the user's gateway Key
// from leaking to the upstream via Authorization.
func TestBuildUpstreamRequest_Claude(t *testing.T) {
	in := mkInput("https://up.example", model.FormatClaude, true,
		"/v1/messages", `{"model":"m1"}`,
		map[string]string{
			"x-api-key":         "sk-user",
			"Authorization":     "Bearer sk-user", // the other leftover auth header, should be cleared
			"anthropic-version": "2023-06-01",
		})
	in.Channel.APIKey = "sk-CHANNEL"

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if got := req.Header.Get("x-api-key"); got != "sk-CHANNEL" {
		t.Errorf("x-api-key = %q, expected channel key", got)
	}
	if got := req.Header.Get("Authorization"); got != "" {
		t.Errorf("with x-api-key, Authorization should be cleared to prevent leaks, got %q", got)
	}
	if got := req.Header.Get("anthropic-version"); got != "2023-06-01" {
		t.Errorf("anthropic-version should pass through, got %q", got)
	}
}

// TestBuildUpstreamRequest_ClaudeAuthorization verifies: when the user calls Claude with
// Authorization: Bearer, forwarding keeps Authorization (value swapped for the channel key) and
// clears x-api-key — the auth method passes through.
func TestBuildUpstreamRequest_ClaudeAuthorization(t *testing.T) {
	in := mkInput("https://up.example", model.FormatClaude, true,
		"/v1/messages", `{"model":"m1"}`,
		map[string]string{"Authorization": "Bearer sk-user", "anthropic-version": "2023-06-01"})
	in.Channel.APIKey = "sk-CHANNEL"

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer sk-CHANNEL" {
		t.Errorf("Authorization = %q, expected kept and replaced with channel key", got)
	}
	if got := req.Header.Get("x-api-key"); got != "" {
		t.Errorf("with Authorization, x-api-key should be absent, got %q", got)
	}
	if got := req.Header.Get("anthropic-version"); got != "2023-06-01" {
		t.Errorf("anthropic-version should pass through, got %q", got)
	}
}

// TestBuildUpstreamRequest_GeminiKeyAndAltSSE: ?key= is swapped for the channel key; alt=sse is
// injected when streaming without it.
func TestBuildUpstreamRequest_GeminiKeyAndAltSSE(t *testing.T) {
	in := mkInput("https://gen.example", model.FormatGemini, true,
		"/v1beta/models/gemini-2.0-flash:streamGenerateContent?key=sk-user", "{}", nil)
	in.Channel.APIKey = "sk-CHANNEL"

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	q := req.URL.Query()
	if q.Get("key") != "sk-CHANNEL" {
		t.Errorf("?key= = %q, expected channel key", q.Get("key"))
	}
	if q.Get("alt") != "sse" {
		t.Errorf("streaming should inject alt=sse, got %q", q.Get("alt"))
	}
}

// TestBuildUpstreamRequest_GeminiNoAltOnNonStream: non-streaming generateContent does not inject
// alt=sse.
func TestBuildUpstreamRequest_GeminiNoAltOnNonStream(t *testing.T) {
	in := mkInput("https://gen.example", model.FormatGemini, false,
		"/v1beta/models/gemini-2.0-flash:generateContent?key=sk-user", "{}", nil)

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if strings.Contains(req.URL.RawQuery, "alt=sse") {
		t.Errorf("non-streaming should not inject alt=sse, got %q", req.URL.RawQuery)
	}
}

// TestBuildUpstreamRequest_GeminiHeaderKey: when using the x-goog-api-key header, swap it for the
// channel key, position unchanged.
func TestBuildUpstreamRequest_GeminiHeaderKey(t *testing.T) {
	in := mkInput("https://gen.example", model.FormatGemini, true,
		"/v1beta/models/gemini-2.0-flash:streamGenerateContent?alt=sse", "{}",
		map[string]string{"x-goog-api-key": "sk-user"})
	in.Channel.APIKey = "sk-CHANNEL"

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if got := req.Header.Get("x-goog-api-key"); got != "sk-CHANNEL" {
		t.Errorf("x-goog-api-key = %q, expected channel key", got)
	}
}

// TestBuildUpstreamRequest_StripsHopByHop: request-direction hop-by-hop headers and leftover
// Content-Length are removed, ordinary headers pass through, the auth slot is replaced (symmetric
// with copyRespHeaders on the response side).
func TestBuildUpstreamRequest_StripsHopByHop(t *testing.T) {
	in := mkInput("https://up.example", model.FormatOpenAIChat, false,
		"/v1/chat/completions", `{"model":"m1"}`,
		map[string]string{
			"Authorization":       "Bearer sk-user",
			"X-Custom":            "keep-me",
			"Connection":          "keep-alive",
			"Keep-Alive":          "timeout=5",
			"Transfer-Encoding":   "chunked",
			"Te":                  "trailers",
			"Upgrade":             "h2c",
			"Proxy-Authorization": "Basic xxx",
			"Content-Length":      "999",
		})
	in.Channel.APIKey = "sk-CHANNEL"

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	for _, h := range []string{"Connection", "Keep-Alive", "Transfer-Encoding", "Te", "Upgrade", "Proxy-Authorization", "Content-Length"} {
		if v := req.Header.Get(h); v != "" {
			t.Errorf("%s should be removed, got %q", h, v)
		}
	}
	if got := req.Header.Get("X-Custom"); got != "keep-me" {
		t.Errorf("ordinary header should pass through, got %q", got)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer sk-CHANNEL" {
		t.Errorf("auth slot should be replaced with channel key, got %q", got)
	}
}
