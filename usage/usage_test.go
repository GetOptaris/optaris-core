package usage

import (
	"encoding/json"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// eq asserts the normalized result equals the expected value (nil is compared too).
func eq(t *testing.T, got *Normalized, want Normalized) {
	t.Helper()
	if got == nil {
		t.Fatalf("got nil, want %+v", want)
	}
	if *got != want {
		t.Errorf("got %+v\nwant %+v", *got, want)
	}
}

// feedStream feeds several "event data carrying usage" into a format's accumulator and returns the
// normalized result.
func feedStream(format model.Format, datas ...string) *Normalized {
	a := NewAccumulator(format)
	for _, d := range datas {
		a.Add(json.RawMessage(d))
	}
	return a.Result()
}

// ---- Per-format mapping: streaming accumulation ----

func TestClaudeStreamMapping(t *testing.T) {
	// message_start carries input + cache read + cache_creation 5m/1h; message_delta carries output
	// (take last value).
	start := `{"type":"message_start","message":{"usage":{` +
		`"input_tokens":100,"cache_read_input_tokens":20,` +
		`"cache_creation":{"ephemeral_5m_input_tokens":7,"ephemeral_1h_input_tokens":3}}}}`
	delta1 := `{"type":"message_delta","usage":{"output_tokens":5}}`
	delta2 := `{"type":"message_delta","usage":{"output_tokens":42}}` // last value overwrites
	got := feedStream(model.FormatClaude, start, delta1, delta2)
	eq(t, got, Normalized{
		InputTokens:        100,
		CacheReadTokens:    20,
		CacheWrite5mTokens: 7,
		CacheWrite1hTokens: 3,
		OutputTokens:       42,
	})
}

func TestOpenAIChatStreamMapping(t *testing.T) {
	// trailing usage chunk: choices empty, top-level usage. cached counts into cache_read and is
	// deducted from input.
	data := `{"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":40,` +
		`"prompt_tokens_details":{"cached_tokens":30},` +
		`"completion_tokens_details":{"reasoning_tokens":12}}}`
	got := feedStream(model.FormatOpenAIChat, data)
	eq(t, got, Normalized{
		InputTokens:     70, // 100 - 30
		CacheReadTokens: 30,
		OutputTokens:    40,
		ReasoningTokens: 12,
	})
}

func TestOpenAIResponsesStreamMapping(t *testing.T) {
	// streaming usage is nested in response.completed's .response.usage, field names input/output.
	data := `{"type":"response.completed","response":{"usage":{` +
		`"input_tokens":75,"input_tokens_details":{"cached_tokens":25},` +
		`"output_tokens":1186,"output_tokens_details":{"reasoning_tokens":1024}}}}`
	got := feedStream(model.FormatOpenAIResponses, data)
	eq(t, got, Normalized{
		InputTokens:     50, // 75 - 25
		CacheReadTokens: 25,
		OutputTokens:    1186,
		ReasoningTokens: 1024,
	})
}

func TestGeminiStreamMapping(t *testing.T) {
	// Gemini API: candidatesTokenCount already includes thinking → output does not add thoughts,
	// reasoning takes it.
	data := `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{` +
		`"promptTokenCount":2152,"cachedContentTokenCount":2027,` +
		`"candidatesTokenCount":710,"thoughtsTokenCount":702,"totalTokenCount":3564}}`
	got := feedStream(model.FormatGemini, data)
	eq(t, got, Normalized{
		InputTokens:     125, // 2152 - 2027
		CacheReadTokens: 2027,
		OutputTokens:    710, // don't add thoughts
		ReasoningTokens: 702,
	})
}

func TestGeminiTakesLastUsageMetadata(t *testing.T) {
	// when multiple chunks carry usageMetadata, take the last complete value.
	d1 := `{"candidates":[{"content":{"parts":[{"text":"a"}]}}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1}}`
	d2 := `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":9}}`
	got := feedStream(model.FormatGemini, d1, d2)
	eq(t, got, Normalized{InputTokens: 10, OutputTokens: 9})
}

// ---- Per-format mapping: non-streaming body ----

func TestExtractNonStream(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		body   string
		want   Normalized
	}{
		{
			"claude", model.FormatClaude,
			`{"id":"msg_1","usage":{"input_tokens":100,"cache_read_input_tokens":20,` +
				`"cache_creation":{"ephemeral_5m_input_tokens":7,"ephemeral_1h_input_tokens":3},"output_tokens":42}}`,
			Normalized{InputTokens: 100, CacheReadTokens: 20, CacheWrite5mTokens: 7, CacheWrite1hTokens: 3, OutputTokens: 42},
		},
		{
			"openai_chat", model.FormatOpenAIChat,
			`{"id":"x","usage":{"prompt_tokens":100,"completion_tokens":40,` +
				`"prompt_tokens_details":{"cached_tokens":30},"completion_tokens_details":{"reasoning_tokens":12}}}`,
			Normalized{InputTokens: 70, CacheReadTokens: 30, OutputTokens: 40, ReasoningTokens: 12},
		},
		{
			// non-streaming Responses usage is at the body's top level (no longer nested under .response).
			"openai_responses", model.FormatOpenAIResponses,
			`{"id":"r","usage":{"input_tokens":75,"input_tokens_details":{"cached_tokens":25},` +
				`"output_tokens":1186,"output_tokens_details":{"reasoning_tokens":1024}}}`,
			Normalized{InputTokens: 50, CacheReadTokens: 25, OutputTokens: 1186, ReasoningTokens: 1024},
		},
		{
			"gemini", model.FormatGemini,
			`{"candidates":[{}],"usageMetadata":{"promptTokenCount":2152,"cachedContentTokenCount":2027,` +
				`"candidatesTokenCount":710,"thoughtsTokenCount":702}}`,
			Normalized{InputTokens: 125, CacheReadTokens: 2027, OutputTokens: 710, ReasoningTokens: 702},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eq(t, ExtractNonStream(tc.format, []byte(tc.body)), tc.want)
		})
	}
}

// ---- input clamping: cached > total input must not produce a negative input ----

func TestInputClampNonNegative(t *testing.T) {
	data := `{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1,"prompt_tokens_details":{"cached_tokens":99}}}`
	got := feedStream(model.FormatOpenAIChat, data)
	eq(t, got, Normalized{InputTokens: 0, CacheReadTokens: 99, OutputTokens: 1})
}

// ---- missing usage: never fed / body has no usage → nil ----

func TestMissingUsage(t *testing.T) {
	if got := NewAccumulator(model.FormatOpenAIChat).Result(); got != nil {
		t.Errorf("never Add → Result should be nil, got %+v", got)
	}
	// null usage does not count
	if got := feedStream(model.FormatOpenAIChat, `{"choices":[],"usage":null}`); got != nil {
		t.Errorf("usage:null → should be nil, got %+v", got)
	}
	if got := ExtractNonStream(model.FormatOpenAIChat, []byte(`{"id":"x"}`)); got != nil {
		t.Errorf("body has no usage → should be nil, got %+v", got)
	}
	if got := ExtractNonStream(model.FormatGemini, []byte(`{"candidates":[{}]}`)); got != nil {
		t.Errorf("body has no usageMetadata → should be nil, got %+v", got)
	}
}

// ---- include_usage injection ----

func TestInjectIncludeUsage(t *testing.T) {
	t.Run("no stream_options → inject", func(t *testing.T) {
		fwd, asked := InjectChatStreamIncludeUsage([]byte(`{"model":"m","stream":true}`))
		if asked {
			t.Errorf("user did not originally ask for usage")
		}
		assertIncludeUsageTrue(t, fwd)
		// does not break other fields
		assertJSONField(t, fwd, "model", `"m"`)
	})
	t.Run("existing stream_options other fields → merge", func(t *testing.T) {
		fwd, asked := InjectChatStreamIncludeUsage([]byte(`{"model":"m","stream_options":{"foo":1}}`))
		if asked {
			t.Errorf("user did not originally ask for usage")
		}
		assertIncludeUsageTrue(t, fwd)
		// existing foo field is kept
		var top map[string]json.RawMessage
		_ = json.Unmarshal(fwd, &top)
		var so map[string]json.RawMessage
		_ = json.Unmarshal(top["stream_options"], &so)
		if string(so["foo"]) != "1" {
			t.Errorf("existing stream_options.foo should be kept, got %s", so["foo"])
		}
	})
	t.Run("already include_usage:true → mark user asked, forward as-is", func(t *testing.T) {
		body := []byte(`{"model":"m","stream_options":{"include_usage":true}}`)
		fwd, asked := InjectChatStreamIncludeUsage(body)
		if !asked {
			t.Errorf("should recognize the user already asked for usage")
		}
		if string(fwd) != string(body) {
			t.Errorf("when usage already asked, should forward as-is, got %s", fwd)
		}
	})
	t.Run("non-JSON → fallback returns as-is", func(t *testing.T) {
		body := []byte(`not json`)
		fwd, asked := InjectChatStreamIncludeUsage(body)
		if asked || string(fwd) != string(body) {
			t.Errorf("non-JSON should return as-is, got fwd=%s asked=%v", fwd, asked)
		}
	})
}

func assertIncludeUsageTrue(t *testing.T, body []byte) {
	t.Helper()
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		t.Fatalf("forward body is not JSON: %s", body)
	}
	var so map[string]json.RawMessage
	if json.Unmarshal(top["stream_options"], &so) != nil {
		t.Fatalf("stream_options is not an object: %s", top["stream_options"])
	}
	var iu bool
	if json.Unmarshal(so["include_usage"], &iu) != nil || !iu {
		t.Errorf("include_usage should be true, got %s", so["include_usage"])
	}
}

func assertJSONField(t *testing.T, body []byte, key, want string) {
	t.Helper()
	var top map[string]json.RawMessage
	_ = json.Unmarshal(body, &top)
	if string(top[key]) != want {
		t.Errorf("field %s = %s, expected %s", key, top[key], want)
	}
}

// ---- Strip decision ----

func TestChatUsageOnlyChunk(t *testing.T) {
	cases := []struct {
		name string
		data string
		want bool
	}{
		{"usage + empty choices", `{"choices":[],"usage":{"total_tokens":15}}`, true},
		{"usage + missing choices", `{"usage":{"total_tokens":15}}`, true},
		{"usage + non-empty choices (no strip)", `{"choices":[{"delta":{"content":"hi"}}],"usage":{"total_tokens":15}}`, false},
		{"ordinary content chunk", `{"choices":[{"delta":{"content":"hi"}}]}`, false},
		{"usage:null", `{"choices":[],"usage":null}`, false},
		{"[DONE]", `[DONE]`, false},
		{"malformed JSON", `{not json`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ChatUsageOnlyChunk(tc.data); got != tc.want {
				t.Errorf("ChatUsageOnlyChunk(%q) = %v, expected %v", tc.data, got, tc.want)
			}
		})
	}
}
