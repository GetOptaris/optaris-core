package sse

import (
	"encoding/json"
	"strings"
)

// openAIResponsesClassifier 实现 OpenAI Responses 流的分类。该格式有 event: 字段。
//
//	开始   : response.created
//	含内容 : 形如 response.*.delta 的事件（output_text / function_call_arguments /
//	         reasoning_summary_text / audio … 全算，都是增量输出）
//	结束   : response.completed（usage 在 response.usage）
//	usage  : response.completed
//
// 决策：response.failed / response.incomplete 故意**不**标 IsEnd——让代理以「无结束
// 事件」识别为提交后失败，而非把它们当正常结束。
type openAIResponsesClassifier struct{}

type responsesMinimal struct {
	Type string `json:"type"`
}

func (openAIResponsesClassifier) Classify(frame Frame, state *ParseState) Classification {
	et := frame.Event
	if et == "" {
		var m responsesMinimal
		if json.Unmarshal([]byte(frame.Data), &m) == nil {
			et = m.Type
		}
	}

	var c Classification
	switch {
	case et == "response.created":
		markStart(&c, state)
	case et == "response.completed":
		c.IsEnd = true
		c.Usage = rawUsage(frame.Data)
	case strings.HasPrefix(et, "response.") && strings.HasSuffix(et, ".delta"):
		markContent(&c, state)
	}
	// response.in_progress / *.added / *.done / response.failed / response.incomplete /
	// 未知：全 false。
	return c
}
