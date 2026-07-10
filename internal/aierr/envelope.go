// Package aierr 是「AI API 错误信封」的单一来源：把 OpenAI（Chat/Responses 共用）/
// Claude / Gemini 三套错误结构与渲染逻辑集中一处，供两类调用方复用且互不构成循环依赖：
//   - internal/aiapi：前置失败（401/400/413/404）与提交前全败的 502，用 Write 写「状态码 + 信封」。
//   - internal/proxy：提交后流中途失败，用 WriteStream 在已提交的 SSE 流上写「格式内错误」。
//
// 两套错误结构别混用：/admin/* 用 internal/adminerr 的网关
// JSON 错误结构；/v1/*、/v1beta/* 才用本包的格式信封。
package aierr

import "github.com/getoptaris/optaris-core/model"

// Kind 是「请求无法服务」的语义类别。同一 kind 在三套信封里渲染成各家客户端 / SDK 惯用的
// 取值（type / code / status），映射见下方三个 helper。
type Kind int

const (
	Unauthorized    Kind = iota // 401：Key 不存在 / 已停用
	InvalidArgument             // 400 / 413：悬空分组 / 空组无候选 / 请求体超限
	NotFound                    // 404：Gemini 不支持的 method
	Upstream                    // 502：全部上游失败 / 整体超时 / 提交后中途失败
)

// openAIError 是 OpenAI Chat / Responses 共用的错误信封：
// {"error":{"message","type","code","param":null}}。
type openAIError struct {
	Error openAIErrorBody `json:"error"`
}
type openAIErrorBody struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Code    *string `json:"code"`  // 401 为 "invalid_api_key"；其余为 null
	Param   any     `json:"param"` // 恒为 null
}

// claudeError 是 Claude Messages 错误信封：{"type":"error","error":{"type","message"}}。
type claudeError struct {
	Type  string          `json:"type"` // 恒为 "error"
	Error claudeErrorBody `json:"error"`
}
type claudeErrorBody struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

// geminiError 是 Gemini 错误信封：{"error":{"code":<int>,"message","status"}}。
type geminiError struct {
	Error geminiErrorBody `json:"error"`
}
type geminiErrorBody struct {
	Code    int    `json:"code"` // 与 HTTP 一致的数字
	Message string `json:"message"`
	Status  string `json:"status"`
}

// envelopeFor 按格式与 kind 构造对应信封的可序列化值。httpStatus 用于 Gemini 的 code 数字。
func envelopeFor(format model.Format, httpStatus int, kind Kind, message string) any {
	switch format {
	case model.FormatClaude:
		return claudeError{Type: "error", Error: claudeErrorBody{Type: claudeErrType(kind), Message: message}}
	case model.FormatGemini:
		return geminiError{Error: geminiErrorBody{Code: httpStatus, Message: message, Status: geminiErrStatus(kind)}}
	default: // OpenAI Chat / Responses
		typ, code := openAIErrType(kind)
		return openAIError{Error: openAIErrorBody{Message: message, Type: typ, Code: code, Param: nil}}
	}
}

// openAIErrType 返回 OpenAI 信封的 type 与 code（code 为 nil 时序列化成 null）。
func openAIErrType(kind Kind) (typ string, code *string) {
	switch kind {
	case Unauthorized:
		c := "invalid_api_key"
		return "invalid_request_error", &c
	case Upstream:
		return "api_error", nil
	default: // InvalidArgument / NotFound
		return "invalid_request_error", nil
	}
}

// claudeErrType 返回 Claude 信封的 error.type。
func claudeErrType(kind Kind) string {
	switch kind {
	case Unauthorized:
		return "authentication_error"
	case Upstream:
		return "api_error"
	default:
		return "invalid_request_error"
	}
}

// geminiErrStatus 返回 Gemini 信封的 status。
func geminiErrStatus(kind Kind) string {
	switch kind {
	case Unauthorized:
		return "UNAUTHENTICATED"
	case NotFound:
		return "NOT_FOUND"
	case Upstream:
		return "UNAVAILABLE"
	default:
		return "INVALID_ARGUMENT"
	}
}
