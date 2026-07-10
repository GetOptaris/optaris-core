package proxy

import (
	"bytes"
	"encoding/json"

	"github.com/getoptaris/optaris-core/model"
)

// validateNonStream 判定非流式上游响应体是否符合「该格式的预期成功结构」判据。
// 任一不满足返回 false（该次尝试失败、可重试 / 换上游）：
//   - ① 合法 JSON（未截断）；
//   - ② 顶层不是该格式的 error 信封——很多上游用 200 + {"error":{...}} 报错，必须当失败；
//   - ③ 含该格式成功响应的关键字段：
//     OpenAI Chat 有 choices；OpenAI Responses 有 output/status；
//     Claude type=="message" 且有 content；Gemini 有 candidates。
func validateNonStream(format model.Format, body []byte) bool {
	if !json.Valid(body) {
		return false // 截断 / 非法 JSON
	}
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return false // 顶层不是 JSON 对象（数组 / 标量）
	}
	if _, hasErr := top["error"]; hasErr {
		return false // 200 + error 信封
	}
	switch format {
	case model.FormatOpenAIChat:
		return present(top, "choices")
	case model.FormatOpenAIResponses:
		return present(top, "output") || present(top, "status")
	case model.FormatClaude:
		return topType(top) == "message" && present(top, "content")
	case model.FormatGemini:
		return present(top, "candidates")
	default:
		return false
	}
}

// present 判断顶层某字段存在且非 null。
func present(top map[string]json.RawMessage, field string) bool {
	raw, ok := top[field]
	if !ok {
		return false
	}
	s := bytes.TrimSpace(raw)
	return len(s) > 0 && !bytes.Equal(s, []byte("null"))
}

// topType 取顶层 type 字段的字符串值（用于 Claude 判 message）。
func topType(top map[string]json.RawMessage) string {
	raw, ok := top["type"]
	if !ok {
		return ""
	}
	var t string
	if json.Unmarshal(raw, &t) != nil {
		return ""
	}
	return t
}
