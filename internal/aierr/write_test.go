package aierr

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// TestWrite_OpenAIEnvelope verifies the OpenAI envelope structure: 401 carries invalid_api_key,
// param is always null; 400's code is null.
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
		t.Errorf("code = %v, expected invalid_api_key", env.Error.Code)
	}
	if env.Error.Param != nil {
		t.Errorf("param should be null, got %v", *env.Error.Param)
	}
	if env.Error.Message == "" {
		t.Error("message should not be empty")
	}

	// 400 InvalidArgument: code is null.
	rec2 := httptest.NewRecorder()
	Write(rec2, model.FormatOpenAIResponses, http.StatusBadRequest, InvalidArgument, "bad")
	decodeRaw(t, rec2.Body.Bytes(), &env)
	if env.Error.Type != "invalid_request_error" || env.Error.Code != nil {
		t.Errorf("400: type=%q code=%v", env.Error.Type, env.Error.Code)
	}

	// 502 Upstream: type=api_error.
	rec3 := httptest.NewRecorder()
	Write(rec3, model.FormatOpenAIChat, http.StatusBadGateway, Upstream, "up")
	decodeRaw(t, rec3.Body.Bytes(), &env)
	if env.Error.Type != "api_error" || env.Error.Code != nil {
		t.Errorf("502: type=%q code=%v", env.Error.Type, env.Error.Code)
	}
}

// TestWrite_ClaudeEnvelope verifies the Claude envelope structure: top-level type=="error",
// error.type varies with kind.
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
		t.Errorf("top-level type = %q, expected error", env.Type)
	}
	if env.Error.Type != "authentication_error" {
		t.Errorf("error.type = %q, expected authentication_error", env.Error.Type)
	}

	rec2 := httptest.NewRecorder()
	Write(rec2, model.FormatClaude, http.StatusBadRequest, InvalidArgument, "bad")
	decodeRaw(t, rec2.Body.Bytes(), &env)
	if env.Error.Type != "invalid_request_error" {
		t.Errorf("400 error.type = %q", env.Error.Type)
	}
}

// TestWrite_GeminiEnvelope verifies the Gemini envelope structure: code is a number consistent with
// HTTP, status varies with kind.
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
			t.Fatalf("status = %d, expected %d", rec.Code, c.status)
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
			t.Errorf("status=%d: code = %d, expected %d", c.status, env.Error.Code, c.status)
		}
		if env.Error.Status != c.want {
			t.Errorf("status=%d: status = %q, expected %q", c.status, env.Error.Status, c.want)
		}
	}
}

// TestWriteStream verifies the per-format shapes of post-commit in-stream errors: no status code
// written, Claude carries event: error, OpenAI has no [DONE], Gemini code=502/UNAVAILABLE, and each
// frame ends with a blank line.
func TestWriteStream(t *testing.T) {
	// Claude: event: error + data:{envelope(api_error)}.
	rec := httptest.NewRecorder()
	WriteStream(rec, model.FormatClaude, "boom")
	body := rec.Body.String()
	if !strings.HasPrefix(body, "event: error\n") {
		t.Errorf("Claude in-stream error should start with event: error, got %q", body)
	}
	if !strings.HasSuffix(body, "\n\n") {
		t.Errorf("frame should end with a blank line, got %q", body)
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
		t.Errorf("Claude in-stream envelope mismatch: type=%q error.type=%q", claudeEnv.Type, claudeEnv.Error.Type)
	}

	// OpenAI: data:{envelope}, no event:, no [DONE].
	rec2 := httptest.NewRecorder()
	WriteStream(rec2, model.FormatOpenAIChat, "boom")
	body2 := rec2.Body.String()
	if strings.Contains(body2, "event:") {
		t.Errorf("OpenAI in-stream error should not have an event: line, got %q", body2)
	}
	if strings.Contains(body2, "[DONE]") {
		t.Errorf("OpenAI in-stream error should not send [DONE] afterward, got %q", body2)
	}
	var openaiEnv struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	decodeRaw(t, []byte(extractData(t, body2)), &openaiEnv)
	if openaiEnv.Error.Type != "api_error" {
		t.Errorf("OpenAI in-stream error.type = %q, expected api_error", openaiEnv.Error.Type)
	}

	// Gemini: data:{envelope code=502 status=UNAVAILABLE}.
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
		t.Errorf("Gemini in-stream envelope mismatch: code=%d status=%q", geminiEnv.Error.Code, geminiEnv.Error.Status)
	}
}

// extractData extracts the JSON payload of the data: line from one SSE text frame.
func extractData(t *testing.T, frame string) string {
	t.Helper()
	for _, line := range strings.Split(frame, "\n") {
		if v, ok := strings.CutPrefix(line, "data: "); ok {
			return v
		}
	}
	t.Fatalf("no data: line in frame: %q", frame)
	return ""
}

func decodeRaw(t *testing.T, b []byte, dst any) {
	t.Helper()
	if err := json.Unmarshal(b, dst); err != nil {
		t.Fatalf("parse failed: %v; raw %s", err, string(b))
	}
}
