package aierr

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// TestWrite_OpenAIEnvelope 校验 OpenAI 信封结构：401 带 invalid_api_key、param 恒 null；
// 400 的 code 为 null。
func TestWrite_OpenAIEnvelope(t *testing.T) {
	rec := httptest.NewRecorder()
	Write(rec, model.FormatOpenAIChat, http.StatusUnauthorized, Unauthorized, "no")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var env struct {
		Error struct {
			Message string  `json:"message"`
			Type    string  `json:"type"`
			Code    *string `json:"code"`
			Param   *string `json:"param"`
		} `json:"error"`
	}
	decodeRaw(t, rec.Body.Bytes(), &env)
	if env.Error.Type != "invalid_request_error" {
		t.Errorf("type = %q", env.Error.Type)
	}
	if env.Error.Code == nil || *env.Error.Code != "invalid_api_key" {
		t.Errorf("code = %v, 期望 invalid_api_key", env.Error.Code)
	}
	if env.Error.Param != nil {
		t.Errorf("param 应为 null, got %v", *env.Error.Param)
	}
	if env.Error.Message == "" {
		t.Error("message 不应为空")
	}

	// 400 InvalidArgument：code 为 null。
	rec2 := httptest.NewRecorder()
	Write(rec2, model.FormatOpenAIResponses, http.StatusBadRequest, InvalidArgument, "bad")
	decodeRaw(t, rec2.Body.Bytes(), &env)
	if env.Error.Type != "invalid_request_error" || env.Error.Code != nil {
		t.Errorf("400: type=%q code=%v", env.Error.Type, env.Error.Code)
	}

	// 502 Upstream：type=api_error。
	rec3 := httptest.NewRecorder()
	Write(rec3, model.FormatOpenAIChat, http.StatusBadGateway, Upstream, "up")
	decodeRaw(t, rec3.Body.Bytes(), &env)
	if env.Error.Type != "api_error" || env.Error.Code != nil {
		t.Errorf("502: type=%q code=%v", env.Error.Type, env.Error.Code)
	}
}

// TestWrite_ClaudeEnvelope 校验 Claude 信封结构：顶层 type=="error"、error.type 随 kind 变。
func TestWrite_ClaudeEnvelope(t *testing.T) {
	rec := httptest.NewRecorder()
	Write(rec, model.FormatClaude, http.StatusUnauthorized, Unauthorized, "no")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", rec.Code)
	}
	var env struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	decodeRaw(t, rec.Body.Bytes(), &env)
	if env.Type != "error" {
		t.Errorf("顶层 type = %q, 期望 error", env.Type)
	}
	if env.Error.Type != "authentication_error" {
		t.Errorf("error.type = %q, 期望 authentication_error", env.Error.Type)
	}

	rec2 := httptest.NewRecorder()
	Write(rec2, model.FormatClaude, http.StatusBadRequest, InvalidArgument, "bad")
	decodeRaw(t, rec2.Body.Bytes(), &env)
	if env.Error.Type != "invalid_request_error" {
		t.Errorf("400 error.type = %q", env.Error.Type)
	}
}

// TestWrite_GeminiEnvelope 校验 Gemini 信封结构：code 为与 HTTP 一致的数字、status 随 kind 变。
func TestWrite_GeminiEnvelope(t *testing.T) {
	cases := []struct {
		status int
		kind   Kind
		want   string
	}{
		{http.StatusUnauthorized, Unauthorized, "UNAUTHENTICATED"},
		{http.StatusBadRequest, InvalidArgument, "INVALID_ARGUMENT"},
		{http.StatusNotFound, NotFound, "NOT_FOUND"},
		{http.StatusBadGateway, Upstream, "UNAVAILABLE"},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		Write(rec, model.FormatGemini, c.status, c.kind, "x")
		if rec.Code != c.status {
			t.Fatalf("status = %d, 期望 %d", rec.Code, c.status)
		}
		var env struct {
			Error struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
				Status  string `json:"status"`
			} `json:"error"`
		}
		decodeRaw(t, rec.Body.Bytes(), &env)
		if env.Error.Code != c.status {
			t.Errorf("status=%d: code = %d, 期望 %d", c.status, env.Error.Code, c.status)
		}
		if env.Error.Status != c.want {
			t.Errorf("status=%d: status = %q, 期望 %q", c.status, env.Error.Status, c.want)
		}
	}
}

// TestWriteStream 校验提交后流内错误的各格式形态：不写状态码、Claude 带 event: error、
// OpenAI 无 [DONE]、Gemini code=502/UNAVAILABLE，且每帧以空行收尾。
func TestWriteStream(t *testing.T) {
	// Claude：event: error + data:{信封(api_error)}。
	rec := httptest.NewRecorder()
	WriteStream(rec, model.FormatClaude, "boom")
	body := rec.Body.String()
	if !strings.HasPrefix(body, "event: error\n") {
		t.Errorf("Claude 流内错误应以 event: error 开头，got %q", body)
	}
	if !strings.HasSuffix(body, "\n\n") {
		t.Errorf("帧应以空行收尾，got %q", body)
	}
	data := extractData(t, body)
	var claudeEnv struct {
		Type  string `json:"type"`
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	decodeRaw(t, []byte(data), &claudeEnv)
	if claudeEnv.Type != "error" || claudeEnv.Error.Type != "api_error" {
		t.Errorf("Claude 流内信封不符: type=%q error.type=%q", claudeEnv.Type, claudeEnv.Error.Type)
	}

	// OpenAI：data:{信封}，不带 event:、不带 [DONE]。
	rec2 := httptest.NewRecorder()
	WriteStream(rec2, model.FormatOpenAIChat, "boom")
	body2 := rec2.Body.String()
	if strings.Contains(body2, "event:") {
		t.Errorf("OpenAI 流内错误不应有 event: 行，got %q", body2)
	}
	if strings.Contains(body2, "[DONE]") {
		t.Errorf("OpenAI 流内错误后不应再发 [DONE]，got %q", body2)
	}
	var openaiEnv struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	decodeRaw(t, []byte(extractData(t, body2)), &openaiEnv)
	if openaiEnv.Error.Type != "api_error" {
		t.Errorf("OpenAI 流内 error.type = %q, 期望 api_error", openaiEnv.Error.Type)
	}

	// Gemini：data:{信封 code=502 status=UNAVAILABLE}。
	rec3 := httptest.NewRecorder()
	WriteStream(rec3, model.FormatGemini, "boom")
	var geminiEnv struct {
		Error struct {
			Code   int    `json:"code"`
			Status string `json:"status"`
		} `json:"error"`
	}
	decodeRaw(t, []byte(extractData(t, rec3.Body.String())), &geminiEnv)
	if geminiEnv.Error.Code != http.StatusBadGateway || geminiEnv.Error.Status != "UNAVAILABLE" {
		t.Errorf("Gemini 流内信封不符: code=%d status=%q", geminiEnv.Error.Code, geminiEnv.Error.Status)
	}
}

// extractData 从一帧 SSE 文本里取出 data: 行的 JSON 负载。
func extractData(t *testing.T, frame string) string {
	t.Helper()
	for _, line := range strings.Split(frame, "\n") {
		if v, ok := strings.CutPrefix(line, "data: "); ok {
			return v
		}
	}
	t.Fatalf("帧里没有 data: 行: %q", frame)
	return ""
}

func decodeRaw(t *testing.T, b []byte, dst any) {
	t.Helper()
	if err := json.Unmarshal(b, dst); err != nil {
		t.Fatalf("解析失败: %v；原文 %s", err, string(b))
	}
}
