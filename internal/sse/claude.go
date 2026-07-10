package sse

import "encoding/json"

// claudeClassifier 实现 Claude Messages 流的分类。
//
//	忽略   : ping
//	开始   : message_start（提交点；同时携带输入 usage）
//	含内容 : content_block_delta（text_delta / thinking_delta / input_json_delta 一律算）
//	结束   : message_stop
//	usage  : message_start(输入) + message_delta(输出)，两帧都标 Usage，由 usage 提取合并
type claudeClassifier struct{}

// claudeMinimal 仅取回退判定所需的事件类型字段。
type claudeMinimal struct {
	Type string `json:"type"`
}

func (claudeClassifier) Classify(frame Frame, state *ParseState) Classification {
	et := frame.Event
	if et == "" {
		// 回退：上游若省略 event: 行，从 data 的 type 字段取事件类型。
		var m claudeMinimal
		if json.Unmarshal([]byte(frame.Data), &m) == nil {
			et = m.Type
		}
	}

	var c Classification
	switch et {
	case "ping":
		c.Ignore = true // 在任何 state 改动前返回
	case "message_start":
		markStart(&c, state)
		c.Usage = rawUsage(frame.Data)
	case "content_block_delta":
		markContent(&c, state)
	case "message_delta":
		c.Usage = rawUsage(frame.Data) // 仅含 stop_reason + 累计 output usage，不算内容
	case "message_stop":
		c.IsEnd = true
	}
	// content_block_start / content_block_stop / error / 未知：全 false（转发但不影响判定）。
	return c
}
