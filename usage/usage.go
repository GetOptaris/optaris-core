// Package usage normalizes the semantically divergent token usage of the four upstream formats
// (OpenAI Chat / OpenAI Responses / Claude / Gemini) into a unified structure (Normalized) for
// request-event logging; it also provides OpenAI Chat streaming's stream_options.include_usage
// injection and the "extra usage chunk" strip decision.
//
// This package is **pure functions / pure parsing**: it depends only on encoding/json and
// internal/model, sends no network requests, connects to no proxy. It consumes the
// Classification.Usage that internal/sse marks on each frame — that is the **raw JSON of the whole
// event's data**; sse only locates it, does not understand the fields; parsing this raw and mapping
// it per format is this package's job.
//
// The nesting location of the usage object in the event / body varies by format and source
// (streaming event vs non-streaming body):
//
//	Format          Streaming usage object        Non-streaming body usage object
//	Claude          message_start→.message.usage  top-level .usage (input+output in the same object)
//	                message_delta→.usage (last value)
//	OpenAI Chat     last chunk→.usage             top-level .usage
//	OpenAI Responses response.completed→.response.usage  top-level .usage
//	Gemini          last chunk with usageMetadata→.usageMetadata  top-level .usageMetadata
//
// After stripping out the usage object, five mapXxx do the field mapping (OpenAI Chat and Responses
// have different field names, so they are split apart).
package usage

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// Normalized is the normalized token usage after masking the differences between formats. Only
// successful requests have it; when usage is missing the whole thing is nil. output_tokens already
// includes reasoning/thinking; reasoning_tokens is the chain-of-thought portion of it
// (informational, not billed separately). The json tags are snake_case: this struct is serialized
// into the request event's usage column, and the contract is exactly the field names here.
type Normalized struct {
	InputTokens        int64 `json:"input_tokens"`          // input tokens that missed the cache
	CacheReadTokens    int64 `json:"cache_read_tokens"`     // input tokens that hit the cache (read)
	CacheWrite5mTokens int64 `json:"cache_write_5m_tokens"` // tokens written to the 5-minute cache (Claude; 0 for others)
	CacheWrite1hTokens int64 `json:"cache_write_1h_tokens"` // tokens written to the 1-hour cache (Claude; 0 for others)
	OutputTokens       int64 `json:"output_tokens"`         // total output tokens (already includes reasoning / thinking)
	ReasoningTokens    int64 `json:"reasoning_tokens"`      // (informational) the chain-of-thought portion of output
}

// Accumulator accumulates a format's usage frame by frame during streaming forwarding (fed
// Classification.Usage); after the stream ends Result() normalizes it. One per stream, fed serially
// (a stream is naturally forwarded by a single goroutine).
type Accumulator struct {
	format model.Format
	seen   bool
	// Claude: input is in message_start, output is in message_delta; stored separately, last value
	// overwrites.
	claudeInput  json.RawMessage
	claudeOutput json.RawMessage
	// Other formats: take the usage object from the last event that carries usage.
	last json.RawMessage
}

// NewAccumulator builds an accumulator for a given format.
func NewAccumulator(format model.Format) *Accumulator {
	return &Accumulator{format: format}
}

// Add feeds in the entire raw data JSON of one "event carrying usage" (i.e.
// sse.Classification.Usage). It strips out the usage object by format and stashes it; OpenAI Chat /
// Responses / Gemini take the last value (overwrite), Claude records the input frame and output
// frame separately.
func (a *Accumulator) Add(raw json.RawMessage) {
	if len(raw) == 0 {
		return
	}
	switch a.format {
	case model.FormatClaude:
		var env struct {
			Message struct {
				Usage json.RawMessage `json:"usage"`
			} `json:"message"`
			Usage json.RawMessage `json:"usage"`
		}
		if json.Unmarshal(raw, &env) != nil {
			return
		}
		if jsonPresent(env.Message.Usage) { // message_start: input / cache
			a.claudeInput = env.Message.Usage
			a.seen = true
		}
		if jsonPresent(env.Usage) { // message_delta: output (accumulate last value)
			a.claudeOutput = env.Usage
			a.seen = true
		}
	case model.FormatOpenAIResponses:
		var env struct {
			Response struct {
				Usage json.RawMessage `json:"usage"`
			} `json:"response"`
		}
		if json.Unmarshal(raw, &env) != nil {
			return
		}
		if jsonPresent(env.Response.Usage) {
			a.last = env.Response.Usage
			a.seen = true
		}
	case model.FormatGemini:
		var env struct {
			UsageMetadata json.RawMessage `json:"usageMetadata"`
		}
		if json.Unmarshal(raw, &env) != nil {
			return
		}
		if jsonPresent(env.UsageMetadata) {
			a.last = env.UsageMetadata
			a.seen = true
		}
	default: // OpenAI Chat
		var env struct {
			Usage json.RawMessage `json:"usage"`
		}
		if json.Unmarshal(raw, &env) != nil {
			return
		}
		if jsonPresent(env.Usage) {
			a.last = env.Usage
			a.seen = true
		}
	}
}

// Result normalizes the accumulated usage; if valid usage was never fed → nil (meaning "not
// found").
func (a *Accumulator) Result() *Normalized {
	if !a.seen {
		return nil
	}
	switch a.format {
	case model.FormatClaude:
		return mapClaude(a.claudeInput, a.claudeOutput)
	case model.FormatOpenAIResponses:
		return mapOpenAIResponses(a.last)
	case model.FormatGemini:
		return mapGemini(a.last)
	default:
		return mapOpenAIChat(a.last)
	}
}

// ExtractNonStream takes the top-level usage object from a non-streaming full response body and
// normalizes it; if not found → nil. The field mapping is exactly the same as streaming, only the
// source changes from the SSE event to the body's top level.
func ExtractNonStream(format model.Format, body []byte) *Normalized {
	switch format {
	case model.FormatClaude:
		if u := topLevelRaw(body, "usage"); u != nil {
			return mapClaude(u, nil) // non-streaming: input+output in the same .usage object
		}
	case model.FormatOpenAIResponses:
		if u := topLevelRaw(body, "usage"); u != nil {
			return mapOpenAIResponses(u)
		}
	case model.FormatGemini:
		if u := topLevelRaw(body, "usageMetadata"); u != nil {
			return mapGemini(u)
		}
	default: // OpenAI Chat
		if u := topLevelRaw(body, "usage"); u != nil {
			return mapOpenAIChat(u)
		}
	}
	return nil
}

// ---- Per-format mapping (the argument is the already-stripped usage object raw) ----

// mapClaude merges and normalizes Claude's input-frame usage and output-frame usage. The two are
// unmarshaled into the same struct (Go's overwriting Unmarshal: missing fields are not zeroed) →
// input/cache come from message_start, output comes from message_delta; for non-streaming, pass the
// whole .usage as input and nil as delta. Claude does not report reasoning separately.
func mapClaude(input, delta json.RawMessage) *Normalized {
	var u struct {
		InputTokens          int64 `json:"input_tokens"`
		CacheReadInputTokens int64 `json:"cache_read_input_tokens"`
		CacheCreation        struct {
			Ephemeral5m int64 `json:"ephemeral_5m_input_tokens"`
			Ephemeral1h int64 `json:"ephemeral_1h_input_tokens"`
		} `json:"cache_creation"`
		OutputTokens int64 `json:"output_tokens"`
	}
	if jsonPresent(input) {
		_ = json.Unmarshal(input, &u)
	}
	if jsonPresent(delta) {
		_ = json.Unmarshal(delta, &u) // overwrite output_tokens, keep input/cache
	}
	return &Normalized{
		InputTokens:        u.InputTokens,
		CacheReadTokens:    u.CacheReadInputTokens,
		CacheWrite5mTokens: u.CacheCreation.Ephemeral5m,
		CacheWrite1hTokens: u.CacheCreation.Ephemeral1h,
		OutputTokens:       u.OutputTokens,
	}
}

// mapOpenAIChat maps Chat Completions usage: the prompt_tokens / completion_tokens family.
func mapOpenAIChat(obj json.RawMessage) *Normalized {
	var u struct {
		PromptTokens        int64 `json:"prompt_tokens"`
		CompletionTokens    int64 `json:"completion_tokens"`
		PromptTokensDetails struct {
			CachedTokens int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
		CompletionTokensDetails struct {
			ReasoningTokens int64 `json:"reasoning_tokens"`
		} `json:"completion_tokens_details"`
	}
	_ = json.Unmarshal(obj, &u)
	cached := u.PromptTokensDetails.CachedTokens
	return &Normalized{
		InputTokens:     nonNeg(u.PromptTokens - cached),
		CacheReadTokens: cached,
		OutputTokens:    u.CompletionTokens,
		ReasoningTokens: u.CompletionTokensDetails.ReasoningTokens,
	}
}

// mapOpenAIResponses maps Responses usage: the input_tokens / output_tokens family (field names
// differ from Chat, so it is a separate branch).
func mapOpenAIResponses(obj json.RawMessage) *Normalized {
	var u struct {
		InputTokens        int64 `json:"input_tokens"`
		OutputTokens       int64 `json:"output_tokens"`
		InputTokensDetails struct {
			CachedTokens int64 `json:"cached_tokens"`
		} `json:"input_tokens_details"`
		OutputTokensDetails struct {
			ReasoningTokens int64 `json:"reasoning_tokens"`
		} `json:"output_tokens_details"`
	}
	_ = json.Unmarshal(obj, &u)
	cached := u.InputTokensDetails.CachedTokens
	return &Normalized{
		InputTokens:     nonNeg(u.InputTokens - cached),
		CacheReadTokens: cached,
		OutputTokens:    u.OutputTokens,
		ReasoningTokens: u.OutputTokensDetails.ReasoningTokens,
	}
}

// mapGemini maps Gemini usageMetadata.
//
// ⚠️ Gemini thinking attribution pending real-world confirmation: this gateway talks to the Gemini
// API (generativelanguage. googleapis.com /v1beta), whose candidatesTokenCount already **includes**
// thoughtsTokenCount (only Vertex AI excludes it). So output = candidatesTokenCount (thoughts not
// added on top, to avoid double counting), reasoning = thoughtsTokenCount (the informational
// chain-of-thought subset of output).
func mapGemini(obj json.RawMessage) *Normalized {
	var u struct {
		PromptTokenCount        int64 `json:"promptTokenCount"`
		CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
		CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
		ThoughtsTokenCount      int64 `json:"thoughtsTokenCount"`
	}
	_ = json.Unmarshal(obj, &u)
	cached := u.CachedContentTokenCount
	return &Normalized{
		InputTokens:     nonNeg(u.PromptTokenCount - cached),
		CacheReadTokens: cached,
		OutputTokens:    u.CandidatesTokenCount,
		ReasoningTokens: u.ThoughtsTokenCount,
	}
}

// ---- OpenAI Chat include_usage injection / stripping ----

// InjectChatStreamIncludeUsage ensures stream_options.include_usage = true for an OpenAI Chat
// **streaming** request (merging existing stream_options fields, not overwriting the others). It
// returns the body to forward and whether "the user originally already asked for usage". **It does
// not modify the input body** — the caller computes the forward body from the original body on the
// fly, never writing back over the buffer.
//
// Parse-failure fallback: return (body, false) as-is; better not to inject than to break the
// request (that attempt will most likely fail over).
func InjectChatStreamIncludeUsage(body []byte) (forward []byte, userAlreadyAsked bool) {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return body, false
	}
	var so map[string]json.RawMessage
	if raw, ok := top["stream_options"]; ok && jsonPresent(raw) {
		if json.Unmarshal(raw, &so) != nil {
			return body, false // stream_options is not an object: leave it alone
		}
		if iu, ok := so["include_usage"]; ok {
			var b bool
			if json.Unmarshal(iu, &b) == nil && b {
				userAlreadyAsked = true
			}
		}
	}
	if userAlreadyAsked {
		return body, true // user already asked: forward as-is, and do not strip on the outbound stream either
	}
	if so == nil {
		so = map[string]json.RawMessage{}
	}
	so["include_usage"] = json.RawMessage("true")
	soBytes, err := json.Marshal(so)
	if err != nil {
		return body, false
	}
	top["stream_options"] = soBytes
	out, err := json.Marshal(top)
	if err != nil {
		return body, false
	}
	return out, false
}

// ChatUsageOnlyChunk decides whether one OpenAI Chat event data is "a usage chunk that should be
// stripped": top-level usage is non-null and choices is an empty array / missing (precisely hitting
// the trailing usage chunk produced by include_usage injection, never harming a chunk that also
// contains content by mistake). [DONE] and ordinary content chunks return false.
func ChatUsageOnlyChunk(data string) bool {
	if strings.TrimSpace(data) == "[DONE]" {
		return false
	}
	var chunk struct {
		Choices []json.RawMessage `json:"choices"`
		Usage   json.RawMessage   `json:"usage"`
	}
	if json.Unmarshal([]byte(data), &chunk) != nil {
		return false
	}
	return jsonPresent(chunk.Usage) && len(chunk.Choices) == 0
}

// ---- Utilities ----

// jsonPresent decides whether a piece of raw JSON is "present and non-null" (same meaning as in the
// sse package).
func jsonPresent(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) > 0 && !bytes.Equal(t, []byte("null"))
}

// topLevelRaw takes the raw fragment of a top-level field in the JSON body; absent / null → nil.
func topLevelRaw(body []byte, key string) json.RawMessage {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return nil
	}
	if raw, ok := top[key]; ok && jsonPresent(raw) {
		return raw
	}
	return nil
}

// nonNeg clamps a possibly-negative difference (anomalies like cached > total input) to 0.
func nonNeg(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
