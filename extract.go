package optaris

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// errGeminiUnsupportedMethod 表示 Gemini path 的 method 段不是 generateContent /
// streamGenerateContent（含切不出冒号）。serve 据此回 404 + Gemini NOT_FOUND 信封。
var errGeminiUnsupportedMethod = errors.New("optaris: 不支持的 Gemini method")

// extract 从请求里提取请求 model 与是否流式。按格式分派：
//   - OpenAI Chat / Responses / Claude：从已缓冲的 body 解析 model 与 stream（best-effort，
//     坏 JSON 留空 model，后续路由以「无候选」400 收口）。
//   - Gemini：model 来自 path 段、流式由 method 名判定，**不依赖 body**；method 非法返回
//     errGeminiUnsupportedMethod。
//
// 注意：引擎不提取「用户凭证」——鉴权是使用方的事。入站鉴权头由 proxy 直接从原始请求读取
// 决定透传位置（见 internal/proxy/request.go），无需在此提取。
func extract(r *http.Request, format model.Format, body []byte) (modelName string, stream bool, err error) {
	if format == model.FormatGemini {
		return extractGemini(r)
	}
	modelName, stream = parseBodyModelStream(body)
	return modelName, stream, nil
}

// extractGemini 从 Gemini 的 path 切出 model 与 method。为不绑定使用方的路由挂载方式，
// 优先读 ServeMux 通配 {modelAndMethod}，取不到则回落到从 URL.Path 的 /models/ 之后解析
// （Go 1.22 ServeMux 的 {x} 只能匹配整段，无法在段内匹配冒号，故用 strings.Cut 切）。
func extractGemini(r *http.Request) (modelName string, stream bool, err error) {
	mm := r.PathValue("modelAndMethod")
	if mm == "" {
		if idx := strings.LastIndex(r.URL.Path, "/models/"); idx >= 0 {
			mm = r.URL.Path[idx+len("/models/"):]
		}
	}
	m, method, ok := strings.Cut(mm, ":")
	if !ok || (method != "generateContent" && method != "streamGenerateContent") {
		return "", false, errGeminiUnsupportedMethod
	}
	return m, method == "streamGenerateContent", nil
}

// parseBodyModelStream 从前三种格式的 JSON body 里 best-effort 解析 model 与 stream。
func parseBodyModelStream(body []byte) (modelName string, stream bool) {
	var b struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	_ = json.Unmarshal(body, &b) // 坏 JSON 容忍：留空 model → 后续路由报无候选
	return b.Model, b.Stream
}

// extractSession 是引擎内置的按格式提取会话标识（仅用于会话亲和：命中上游 prompt cache
// 省钱）。取不到返回 ""，调用方据此判定「不启用亲和」，路由行为完全不变。按格式分派——两个
// 客户端的 session 标识不在同一处：
//   - OpenAI Chat / Responses（Codex CLI）：HTTP header session_id（社区在推改名 session-id，
//     两种都试）。
//   - Claude Messages（Claude Code）：body 内 metadata.user_id（由 session_id 等哈希派生，
//     同会话稳定、跨会话变化）。
//   - Gemini / 其它：无 session 概念，返回 ""。
//
// ⚠️ 字段名有版本漂移风险（依赖客户端版本）；若漂移，使用方可用 Hooks.ExtractSession 覆盖
// 而无需 fork 引擎。
func extractSession(r *http.Request, format model.Format, body []byte) string {
	switch format {
	case model.FormatOpenAIChat, model.FormatOpenAIResponses:
		if s := r.Header.Get("session_id"); s != "" {
			return s
		}
		return r.Header.Get("session-id")
	case model.FormatClaude:
		return parseClaudeSession(body)
	default: // Gemini
		return ""
	}
}

// parseClaudeSession best-effort 解析 Claude body 的 metadata.user_id（坏 JSON / 缺字段容忍返回空）。
func parseClaudeSession(body []byte) string {
	var b struct {
		Metadata struct {
			UserID string `json:"user_id"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(body, &b)
	return b.Metadata.UserID
}
