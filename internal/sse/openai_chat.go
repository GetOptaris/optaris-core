package sse

import (
	"encoding/json"
	"strings"
)

// openAIChatClassifier classifies the OpenAI Chat Completions stream. This format has no event:
// field — it is all `data: {json}`, ending with `data: [DONE]`.
//
//	start   : first chunk with a non-empty delta (may be just a role delta)
//	content : delta has a non-empty content / reasoning_content / reasoning or tool_calls
//	end     : data: [DONE]
//	usage   : chunk whose top-level usage is non-null (the include_usage last chunk; choices is
//	          usually empty)
type openAIChatClassifier struct{}

type openAIChatChunk struct {
	Choices []struct {
		Delta json.RawMessage `json:"delta"`
	} `json:"choices"`
	Usage json.RawMessage `json:"usage"`
}

type openAIChatDelta struct {
	Content          *string         `json:"content"`
	ReasoningContent *string         `json:"reasoning_content"` // chain-of-thought delta from reasoning models like DeepSeek-R1
	Reasoning        *string         `json:"reasoning"`         // alias for the same field used by OpenRouter and others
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
		return c // parse failed: all false, does not advance state
	}

	// usage may share a chunk with content or stand alone; judge it first.
	if jsonPresent(chunk.Usage) {
		c.Usage = rawUsage(frame.Data)
	}

	// The include_usage last usage chunk has choices == []; check empty first to avoid out-of-range.
	if len(chunk.Choices) == 0 {
		return c
	}
	delta := chunk.Choices[0].Delta
	if !jsonPresent(delta) {
		return c // no delta (e.g. a pure finish_reason closing chunk)
	}

	markStart(&c, state) // carrying a delta means the start event (first time)
	var d openAIChatDelta
	if json.Unmarshal(delta, &d) == nil {
		// content / reasoning delta / tool_calls — any non-empty one counts as "truly carrying content",
		// consistent with how Claude treats thinking_delta as content — otherwise first-token timing for
		// reasoning models would be skewed late.
		if nonEmpty(d.Content) || nonEmpty(d.ReasoningContent) || nonEmpty(d.Reasoning) || jsonPresent(d.ToolCalls) {
			markContent(&c, state)
		}
	}
	return c
}
