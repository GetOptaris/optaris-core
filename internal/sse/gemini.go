package sse

import "encoding/json"

// geminiClassifier classifies the Gemini :streamGenerateContent?alt=sse stream. This format has no
// event: field — it is all `data: {json}` chunks.
//
//	start   : first real response chunk (carries candidates or usageMetadata; a pure error chunk does
//	          not count)
//	content : a candidate's content.parts is non-empty (judged by length; functionCall / inlineData
//	          with no text still counts as content)
//	end     : a candidate carries a non-empty finishReason (the last chunk often carries both parts
//	          and finishReason, so the same frame can be both IsContent and IsEnd)
//	usage   : chunk whose top-level usageMetadata is non-empty (every one carrying it is marked;
//	          taking the last is the usage extraction's job)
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
		return c // parse failed: all false, does not advance state (the next valid chunk becomes the first frame)
	}

	// A pure error chunk (no candidates and no usageMetadata, e.g. {"error":{...}}) is not a start
	// event: no markStart, so an "error-only stream" shows no IsStart, letting the proxy treat it as a
	// pre-commit failure.
	if len(chunk.Candidates) == 0 && !jsonPresent(chunk.UsageMetadata) {
		return c
	}
	markStart(&c, state) // first real response chunk = start event (first time)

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
