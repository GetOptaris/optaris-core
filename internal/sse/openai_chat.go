package sse

import (
	"encoding/json"
	"strings"
)

// openAIChatClassifier 实现 OpenAI Chat Completions 流的分类。该格式无 event: 字段，
// 全是 `data: {json}`，末尾 `data: [DONE]`。
//
//	开始   : 第一个含非空 delta 的 chunk（可能只是 role delta）
//	含内容 : delta 含非空 content / reasoning_content / reasoning 或 tool_calls
//	结束   : data: [DONE]
//	usage  : 顶层 usage 非 null 的 chunk（include_usage 末 chunk，choices 常为空）
type openAIChatClassifier struct{}

type openAIChatChunk struct {
	Choices []struct {
		Delta json.RawMessage `json:"delta"`
	} `json:"choices"`
	Usage json.RawMessage `json:"usage"`
}

type openAIChatDelta struct {
	Content          *string         `json:"content"`
	ReasoningContent *string         `json:"reasoning_content"` // DeepSeek-R1 等推理模型的思维链增量
	Reasoning        *string         `json:"reasoning"`         // OpenRouter 等对同一字段的别名
	ToolCalls        json.RawMessage `json:"tool_calls"`
}

func (openAIChatClassifier) Classify(frame Frame, state *ParseState) Classification {
	var c Classification
	if strings.TrimSpace(frame.Data) == "[DONE]" {
		c.IsEnd = true
		return c
	}

	var chunk openAIChatChunk
	if json.Unmarshal([]byte(frame.Data), &chunk) != nil {
		return c // 解析失败：全 false，不推进 state
	}

	// usage 可与内容同 chunk，也可单独成 chunk；先判定。
	if jsonPresent(chunk.Usage) {
		c.Usage = rawUsage(frame.Data)
	}

	// include_usage 的末 usage chunk choices 为 []，先判空防越界。
	if len(chunk.Choices) == 0 {
		return c
	}
	delta := chunk.Choices[0].Delta
	if !jsonPresent(delta) {
		return c // 无 delta（如纯 finish_reason 收尾 chunk）
	}

	markStart(&c, state) // 含 delta 即开始事件（首次）
	var d openAIChatDelta
	if json.Unmarshal(delta, &d) == nil {
		// content / 推理增量 / tool_calls 任一非空都算「真正含内容」，与 Claude 把
		// thinking_delta 计为内容保持一致——否则推理模型的首 token 计时会偏晚。
		if nonEmpty(d.Content) || nonEmpty(d.ReasoningContent) || nonEmpty(d.Reasoning) || jsonPresent(d.ToolCalls) {
			markContent(&c, state)
		}
	}
	return c
}
