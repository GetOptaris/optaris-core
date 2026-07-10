package sse

import "encoding/json"

// geminiClassifier 实现 Gemini :streamGenerateContent?alt=sse 流的分类。该格式无 event:
// 字段，全是 `data: {json}` chunk。
//
//	开始   : 第一个真正的响应 chunk（含 candidates 或 usageMetadata；纯 error chunk 不算）
//	含内容 : 某 candidate 的 content.parts 非空（按长度判，functionCall / inlineData 无
//	         text 也算内容）
//	结束   : 某 candidate 带非空 finishReason（末 chunk 常同时含 parts 与 finishReason，
//	         故同帧可既 IsContent 又 IsEnd）
//	usage  : 顶层 usageMetadata 非空的 chunk（每个带它的都标；取最后一个由 usage 提取负责）
type geminiClassifier struct{}

type geminiChunk struct {
	Candidates []struct {
		Content *struct {
			Parts []json.RawMessage `json:"parts"`
		} `json:"content"`
		FinishReason *string `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata json.RawMessage `json:"usageMetadata"`
}

func (geminiClassifier) Classify(frame Frame, state *ParseState) Classification {
	var c Classification
	var chunk geminiChunk
	if json.Unmarshal([]byte(frame.Data), &chunk) != nil {
		return c // 解析失败：全 false，不推进 state（下个有效 chunk 再当首帧）
	}

	// 纯 error chunk（无 candidates 也无 usageMetadata，如 {"error":{...}}）不是开始事件：
	// 不 markStart，让「只有 error 的流」表现为无 IsStart，供代理判为提交前失败。
	if len(chunk.Candidates) == 0 && !jsonPresent(chunk.UsageMetadata) {
		return c
	}
	markStart(&c, state) // 首个真正的响应 chunk = 开始事件（首次）

	hasContent, hasFinish := false, false
	for _, cand := range chunk.Candidates {
		if cand.Content != nil && len(cand.Content.Parts) > 0 {
			hasContent = true
		}
		if cand.FinishReason != nil && *cand.FinishReason != "" {
			hasFinish = true
		}
	}
	if hasContent {
		markContent(&c, state)
	}
	if hasFinish {
		c.IsEnd = true
	}
	if jsonPresent(chunk.UsageMetadata) {
		c.Usage = rawUsage(frame.Data)
	}
	return c
}
