package usage

import (
	"encoding/json"
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

// eq 断言归一化结果等于期望（nil 也比较）。
func eq(t *testing.T, got *Normalized, want Normalized) {
	t.Helper()
	if got == nil {
		t.Fatalf("got nil, want %+v", want)
	}
	if *got != want {
		t.Errorf("got %+v\nwant %+v", *got, want)
	}
}

// feedStream 把若干「带 usage 的事件 data」喂给某格式累积器，返回归一化结果。
func feedStream(format model.Format, datas ...string) *Normalized {
	a := NewAccumulator(format)
	for _, d := range datas {
		a.Add(json.RawMessage(d))
	}
	return a.Result()
}

// ---- 各格式映射：流式累积 ----

func TestClaudeStreamMapping(t *testing.T) {
	// message_start 带输入 + 缓存读 + cache_creation 5m/1h；message_delta 带输出（取末值）。
	start := `{"type":"message_start","message":{"usage":{` +
		`"input_tokens":100,"cache_read_input_tokens":20,` +
		`"cache_creation":{"ephemeral_5m_input_tokens":7,"ephemeral_1h_input_tokens":3}}}}`
	delta1 := `{"type":"message_delta","usage":{"output_tokens":5}}`
	delta2 := `{"type":"message_delta","usage":{"output_tokens":42}}` // 末值覆盖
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
	// 末 usage chunk：choices 为空、顶层 usage。cached 计入 cache_read、从 input 扣除。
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
	// 流式 usage 嵌套在 response.completed 的 .response.usage，字段名 input/output。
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
	// Gemini API：candidatesTokenCount 已含 thinking → output 不另加 thoughts，reasoning 取之。
	data := `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{` +
		`"promptTokenCount":2152,"cachedContentTokenCount":2027,` +
		`"candidatesTokenCount":710,"thoughtsTokenCount":702,"totalTokenCount":3564}}`
	got := feedStream(model.FormatGemini, data)
	eq(t, got, Normalized{
		InputTokens:     125, // 2152 - 2027
		CacheReadTokens: 2027,
		OutputTokens:    710, // 不加 thoughts
		ReasoningTokens: 702,
	})
}

func TestGeminiTakesLastUsageMetadata(t *testing.T) {
	// 多个 chunk 带 usageMetadata 时取末个完整值。
	d1 := `{"candidates":[{"content":{"parts":[{"text":"a"}]}}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1}}`
	d2 := `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":9}}`
	got := feedStream(model.FormatGemini, d1, d2)
	eq(t, got, Normalized{InputTokens: 10, OutputTokens: 9})
}

// ---- 各格式映射：非流式 body ----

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
			// 非流式 Responses 的 usage 在 body 顶层（不再嵌 .response）。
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

// ---- input 钳制：cached > 总输入不出现负 input ----

func TestInputClampNonNegative(t *testing.T) {
	data := `{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1,"prompt_tokens_details":{"cached_tokens":99}}}`
	got := feedStream(model.FormatOpenAIChat, data)
	eq(t, got, Normalized{InputTokens: 0, CacheReadTokens: 99, OutputTokens: 1})
}

// ---- 缺 usage：从未喂入 / body 无 usage → nil ----

func TestMissingUsage(t *testing.T) {
	if got := NewAccumulator(model.FormatOpenAIChat).Result(); got != nil {
		t.Errorf("从未 Add → Result 应为 nil, got %+v", got)
	}
	// null usage 不算
	if got := feedStream(model.FormatOpenAIChat, `{"choices":[],"usage":null}`); got != nil {
		t.Errorf("usage:null → 应为 nil, got %+v", got)
	}
	if got := ExtractNonStream(model.FormatOpenAIChat, []byte(`{"id":"x"}`)); got != nil {
		t.Errorf("body 无 usage → 应为 nil, got %+v", got)
	}
	if got := ExtractNonStream(model.FormatGemini, []byte(`{"candidates":[{}]}`)); got != nil {
		t.Errorf("body 无 usageMetadata → 应为 nil, got %+v", got)
	}
}

// ---- include_usage 注入 ----

func TestInjectIncludeUsage(t *testing.T) {
	t.Run("无 stream_options → 注入", func(t *testing.T) {
		fwd, asked := InjectChatStreamIncludeUsage([]byte(`{"model":"m","stream":true}`))
		if asked {
			t.Errorf("用户原本未要 usage")
		}
		assertIncludeUsageTrue(t, fwd)
		// 不破坏其它字段
		assertJSONField(t, fwd, "model", `"m"`)
	})
	t.Run("已有 stream_options 其它字段 → 合并", func(t *testing.T) {
		fwd, asked := InjectChatStreamIncludeUsage([]byte(`{"model":"m","stream_options":{"foo":1}}`))
		if asked {
			t.Errorf("用户原本未要 usage")
		}
		assertIncludeUsageTrue(t, fwd)
		// 既有 foo 字段保留
		var top map[string]json.RawMessage
		_ = json.Unmarshal(fwd, &top)
		var so map[string]json.RawMessage
		_ = json.Unmarshal(top["stream_options"], &so)
		if string(so["foo"]) != "1" {
			t.Errorf("已有 stream_options.foo 应保留, got %s", so["foo"])
		}
	})
	t.Run("已 include_usage:true → 标记用户已要、原样转发", func(t *testing.T) {
		body := []byte(`{"model":"m","stream_options":{"include_usage":true}}`)
		fwd, asked := InjectChatStreamIncludeUsage(body)
		if !asked {
			t.Errorf("应识别用户已要 usage")
		}
		if string(fwd) != string(body) {
			t.Errorf("已要 usage 应原样转发, got %s", fwd)
		}
	})
	t.Run("非 JSON → 兜底原样返回", func(t *testing.T) {
		body := []byte(`not json`)
		fwd, asked := InjectChatStreamIncludeUsage(body)
		if asked || string(fwd) != string(body) {
			t.Errorf("非 JSON 应原样返回, got fwd=%s asked=%v", fwd, asked)
		}
	})
}

func assertIncludeUsageTrue(t *testing.T, body []byte) {
	t.Helper()
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		t.Fatalf("转发 body 非 JSON: %s", body)
	}
	var so map[string]json.RawMessage
	if json.Unmarshal(top["stream_options"], &so) != nil {
		t.Fatalf("stream_options 非对象: %s", top["stream_options"])
	}
	var iu bool
	if json.Unmarshal(so["include_usage"], &iu) != nil || !iu {
		t.Errorf("include_usage 应为 true, got %s", so["include_usage"])
	}
}

func assertJSONField(t *testing.T, body []byte, key, want string) {
	t.Helper()
	var top map[string]json.RawMessage
	_ = json.Unmarshal(body, &top)
	if string(top[key]) != want {
		t.Errorf("字段 %s = %s, 期望 %s", key, top[key], want)
	}
}

// ---- 剥离判定 ----

func TestChatUsageOnlyChunk(t *testing.T) {
	cases := []struct {
		name string
		data string
		want bool
	}{
		{"usage + 空 choices", `{"choices":[],"usage":{"total_tokens":15}}`, true},
		{"usage + 缺 choices", `{"usage":{"total_tokens":15}}`, true},
		{"usage + 非空 choices（不剥）", `{"choices":[{"delta":{"content":"hi"}}],"usage":{"total_tokens":15}}`, false},
		{"普通内容 chunk", `{"choices":[{"delta":{"content":"hi"}}]}`, false},
		{"usage:null", `{"choices":[],"usage":null}`, false},
		{"[DONE]", `[DONE]`, false},
		{"畸形 JSON", `{not json`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ChatUsageOnlyChunk(tc.data); got != tc.want {
				t.Errorf("ChatUsageOnlyChunk(%q) = %v, 期望 %v", tc.data, got, tc.want)
			}
		})
	}
}
