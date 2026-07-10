package sse

import "encoding/json"

// claudeClassifier classifies the Claude Messages stream.
//
//	ignore  : ping
//	start   : message_start (commit point; also carries input usage)
//	content : content_block_delta (text_delta / thinking_delta / input_json_delta all count)
//	end     : message_stop
//	usage   : message_start (input) + message_delta (output); both frames mark Usage, merged by usage
//	          extraction
type claudeClassifier struct{}

// claudeMinimal takes only the event-type field needed for the fallback verdict.
type claudeMinimal struct {
	Type string `json:"type"`
}

func (claudeClassifier) Classify(frame Frame, state *ParseState) Classification {
	et := frame.Event
	if et == "" {
		// Fallback: if the upstream omits the event: line, take the event type from data's type field.
		var m claudeMinimal
		if json.Unmarshal([]byte(frame.Data), &m) == nil {
			et = m.Type
		}
	}

	var c Classification
	switch et {
	case "ping":
		c.Ignore = true // return before any state change
	case "message_start":
		markStart(&c, state)
		c.Usage = rawUsage(frame.Data)
	case "content_block_delta":
		markContent(&c, state)
	case "message_delta":
		c.Usage = rawUsage(frame.Data) // only carries stop_reason + cumulative output usage, not counted as content
	case "message_stop":
		c.IsEnd = true
	}
	// content_block_start / content_block_stop / error / unknown: all false (forwarded but does not
	// affect the verdict).
	return c
}
