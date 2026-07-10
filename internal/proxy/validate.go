package proxy

import (
	"bytes"
	"encoding/json"

	"github.com/getoptaris/optaris-core/model"
)

// validateNonStream decides whether a non-streaming upstream response body meets the "expected
// success structure for that format" criteria. Returns false if any is unmet (that attempt failed,
// retriable / switch upstream):
//   - (1) valid JSON (not truncated);
//   - (2) the top level is not that format's error envelope — many upstreams report errors with
//     200 + {"error":{...}}, which must count as failure;
//   - (3) contains the key fields of that format's success response:
//     OpenAI Chat has choices; OpenAI Responses has output/status;
//     Claude type=="message" and has content; Gemini has candidates.
func validateNonStream(format model.Format, body []byte) bool {
	if !json.Valid(body) {
		return false // truncated / invalid JSON
	}
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return false // top level is not a JSON object (array / scalar)
	}
	if _, hasErr := top["error"]; hasErr {
		return false // 200 + error envelope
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

// present reports whether a top-level field exists and is non-null.
func present(top map[string]json.RawMessage, field string) bool {
	raw, ok := top[field]
	if !ok {
		return false
	}
	s := bytes.TrimSpace(raw)
	return len(s) > 0 && !bytes.Equal(s, []byte("null"))
}

// topType gets the string value of the top-level type field (used to check Claude's message).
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
