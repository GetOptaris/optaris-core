package sse

import (
	"encoding/json"
	"strings"
)

// openAIResponsesClassifier classifies the OpenAI Responses stream. This format has an event:
// field.
//
//	start   : response.created
//	content : events shaped like response.*.delta (output_text / function_call_arguments /
//	          reasoning_summary_text / audio ... all count, all being incremental output)
//	end     : response.completed (usage is in response.usage)
//	usage   : response.completed
//
// Decision: response.failed / response.incomplete deliberately do **not** mark IsEnd — letting the
// proxy use "no end event" to identify them as a post-commit failure, rather than treating them as
// a normal end.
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
	// unknown: all false.
	return c
}
