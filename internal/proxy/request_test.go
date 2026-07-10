package proxy

import (
	"context"
	"strings"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// TestBuildUpstreamRequest_OpenAI 校验：去尾斜杠拼 BaseURL + 原 path + 原样 query；
// Authorization 换成渠道 key、位置不变；自定义头透传；Accept-Encoding 被剥掉。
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
		t.Errorf("query 应原样透传, got %q", req.URL.RawQuery)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer sk-CHANNEL" {
		t.Errorf("Authorization = %q, 期望替换成渠道 key", got)
	}
	if got := req.Header.Get("X-Custom"); got != "keep-me" {
		t.Errorf("自定义头应透传, got %q", got)
	}
	if got := req.Header.Get("Accept-Encoding"); got != "" {
		t.Errorf("Accept-Encoding 应被剥掉, got %q", got)
	}
}

// TestBuildUpstreamRequest_Claude 校验 x-api-key 被换成渠道 key；并且当用户同时带了
// Authorization 时，转发前清掉它——防止用户的网关 Key 经 Authorization 泄漏给上游。
func TestBuildUpstreamRequest_Claude(t *testing.T) {
	in := mkInput("https://up.example", model.FormatClaude, true,
		"/v1/messages", `{"model":"m1"}`,
		map[string]string{
			"x-api-key":         "sk-user",
			"Authorization":     "Bearer sk-user", // 残留的另一个鉴权头，应被清掉
			"anthropic-version": "2023-06-01",
		})
	in.Channel.APIKey = "sk-CHANNEL"

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if got := req.Header.Get("x-api-key"); got != "sk-CHANNEL" {
		t.Errorf("x-api-key = %q, 期望渠道 key", got)
	}
	if got := req.Header.Get("Authorization"); got != "" {
		t.Errorf("用 x-api-key 时 Authorization 应被清掉防泄漏, got %q", got)
	}
	if got := req.Header.Get("anthropic-version"); got != "2023-06-01" {
		t.Errorf("anthropic-version 应透传, got %q", got)
	}
}

// TestBuildUpstreamRequest_ClaudeAuthorization 校验：用户用 Authorization: Bearer 调
// Claude 时，转发沿用 Authorization（值换成渠道 key）、清掉 x-api-key——鉴权方式透传。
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
		t.Errorf("Authorization = %q, 期望沿用并替换成渠道 key", got)
	}
	if got := req.Header.Get("x-api-key"); got != "" {
		t.Errorf("用 Authorization 时不应带 x-api-key, got %q", got)
	}
	if got := req.Header.Get("anthropic-version"); got != "2023-06-01" {
		t.Errorf("anthropic-version 应透传, got %q", got)
	}
}

// TestBuildUpstreamRequest_GeminiKeyAndAltSSE：?key= 被换成渠道 key；流式且无 alt=sse 时注入。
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
		t.Errorf("?key= = %q, 期望渠道 key", q.Get("key"))
	}
	if q.Get("alt") != "sse" {
		t.Errorf("流式应注入 alt=sse, got %q", q.Get("alt"))
	}
}

// TestBuildUpstreamRequest_GeminiNoAltOnNonStream：非流式 generateContent 不注入 alt=sse。
func TestBuildUpstreamRequest_GeminiNoAltOnNonStream(t *testing.T) {
	in := mkInput("https://gen.example", model.FormatGemini, false,
		"/v1beta/models/gemini-2.0-flash:generateContent?key=sk-user", "{}", nil)

	req, err := buildUpstreamRequest(context.Background(), in, in.Body)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if strings.Contains(req.URL.RawQuery, "alt=sse") {
		t.Errorf("非流式不应注入 alt=sse, got %q", req.URL.RawQuery)
	}
}

// TestBuildUpstreamRequest_GeminiHeaderKey：用 x-goog-api-key 头时换成渠道 key、位置不变。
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
		t.Errorf("x-goog-api-key = %q, 期望渠道 key", got)
	}
}

// TestBuildUpstreamRequest_StripsHopByHop：请求方向的逐跳头与残留 Content-Length 被剔除，
// 普通头透传、鉴权位替换（与响应侧 copyRespHeaders 对称）。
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
			t.Errorf("%s 应被剔除, got %q", h, v)
		}
	}
	if got := req.Header.Get("X-Custom"); got != "keep-me" {
		t.Errorf("普通头应透传, got %q", got)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer sk-CHANNEL" {
		t.Errorf("鉴权位应替换为渠道 key, got %q", got)
	}
}
