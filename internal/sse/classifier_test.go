package sse_test

import (
	"testing"

	"github.com/getoptaris/optaris-core/internal/sse"
	"github.com/getoptaris/optaris-core/model"
)

// want 是对单帧分类结果的期望（usage 只看是否非 nil）。
type want struct {
	ignore, start, content, first, end, usage bool
}

// classifyStream 把构造的样本流喂入 Scanner，再用对应格式分类器逐帧 Classify（每流一个
// 全新 ParseState），返回帧与分类结果。
func classifyStream(t *testing.T, format model.Format, raw string) ([]sse.Frame, []sse.Classification) {
	t.Helper()
	frames := feedAll(raw)
	cl := sse.ClassifierFor(format)
	if cl == nil {
		t.Fatalf("ClassifierFor(%v) = nil", format)
	}
	st := sse.NewParseState()
	cs := make([]sse.Classification, len(frames))
	for i, f := range frames {
		cs[i] = cl.Classify(f, st)
	}
	return frames, cs
}

func checkWants(t *testing.T, cs []sse.Classification, wants []want) {
	t.Helper()
	if len(cs) != len(wants) {
		t.Fatalf("帧数 = %d, 期望 %d", len(cs), len(wants))
	}
	for i, w := range wants {
		got := cs[i]
		if got.Ignore != w.ignore || got.IsStart != w.start || got.IsContent != w.content ||
			got.IsFirstContent != w.first || got.IsEnd != w.end || (got.Usage != nil) != w.usage {
			t.Errorf("帧 %d: got{ignore:%v start:%v content:%v first:%v end:%v usage:%v}, want %+v",
				i, got.Ignore, got.IsStart, got.IsContent, got.IsFirstContent, got.IsEnd, got.Usage != nil, w)
		}
	}
}

// startAndFirstContentDistinct 断言开始帧与首内容帧不是同一帧（Claude/Responses/Gemini）。
func startAndFirstContentDistinct(t *testing.T, cs []sse.Classification) {
	t.Helper()
	startIdx, firstIdx := -1, -1
	for i, c := range cs {
		if c.IsStart {
			startIdx = i
		}
		if c.IsFirstContent {
			firstIdx = i
		}
	}
	if startIdx < 0 || firstIdx < 0 {
		t.Fatalf("缺开始帧(%d)或首内容帧(%d)", startIdx, firstIdx)
	}
	if startIdx == firstIdx {
		t.Errorf("开始帧与首内容帧应为不同帧，均为 %d", startIdx)
	}
}

// ---- 四格式正常流 ----

func TestClaudeNormalFlow(t *testing.T) {
	raw := "" +
		"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n" +
		"event: ping\ndata: {\"type\":\"ping\"}\n\n" +
		"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\" world\"}}\n\n" +
		"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n" +
		"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	_, cs := classifyStream(t, model.FormatClaude, raw)
	checkWants(t, cs, []want{
		{start: true, usage: true},   // message_start
		{ignore: true},               // ping
		{},                           // content_block_start
		{content: true, first: true}, // content_block_delta "Hello"
		{content: true},              // content_block_delta " world"
		{},                           // content_block_stop
		{usage: true},                // message_delta（输出 usage，不算内容）
		{end: true},                  // message_stop
	})
	startAndFirstContentDistinct(t, cs)
}

func TestOpenAIChatNormalFlow(t *testing.T) {
	raw := "" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\" world\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n" +
		"data: [DONE]\n\n"
	_, cs := classifyStream(t, model.FormatOpenAIChat, raw)
	checkWants(t, cs, []want{
		{start: true},                // role-only delta：开始但不算内容
		{content: true, first: true}, // 首个 content
		{content: true},              // 第二个 content
		{},                           // 纯 finish_reason 收尾 chunk
		{usage: true},                // include_usage 末 chunk（choices 为空）
		{end: true},                  // [DONE]
	})
}

func TestOpenAIResponsesNormalFlow(t *testing.T) {
	raw := "" +
		"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r\"}}\n\n" +
		"event: response.in_progress\ndata: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"r\"}}\n\n" +
		"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Hello\"}\n\n" +
		"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\" world\"}\n\n" +
		"event: response.output_text.done\ndata: {\"type\":\"response.output_text.done\",\"text\":\"Hello world\"}\n\n" +
		"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":10,\"output_tokens\":5}}}\n\n"
	_, cs := classifyStream(t, model.FormatOpenAIResponses, raw)
	checkWants(t, cs, []want{
		{start: true},                // response.created
		{},                           // response.in_progress
		{content: true, first: true}, // output_text.delta "Hello"
		{content: true},              // output_text.delta " world"
		{},                           // output_text.done（非 .delta）
		{end: true, usage: true},     // response.completed
	})
	startAndFirstContentDistinct(t, cs)
}

func TestGeminiNormalFlow(t *testing.T) {
	// 合成「首 chunk parts 为空、次 chunk 才有内容」，使开始帧 ≠ 首内容帧。
	raw := "" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[],\"role\":\"model\"},\"index\":0}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello\"}],\"role\":\"model\"},\"index\":0}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\" world\"}],\"role\":\"model\"},\"index\":0}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"!\"}],\"role\":\"model\"},\"finishReason\":\"STOP\",\"index\":0}],\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":5,\"totalTokenCount\":15}}\n\n"
	_, cs := classifyStream(t, model.FormatGemini, raw)
	checkWants(t, cs, []want{
		{start: true},                           // 首 chunk parts 为空：仅开始
		{content: true, first: true},            // 首个含内容 chunk
		{content: true},                         // 第二个含内容 chunk
		{content: true, end: true, usage: true}, // 末 chunk：含内容 + finishReason + usage
	})
	startAndFirstContentDistinct(t, cs)
}

// ---- Claude ping 洪水 ----

func TestClaudePingFlood(t *testing.T) {
	ping := "event: ping\ndata: {\"type\":\"ping\"}\n\n"
	raw := ping + ping +
		"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1}}}\n\n" +
		ping +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n" +
		ping +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	_, cs := classifyStream(t, model.FormatClaude, raw)
	checkWants(t, cs, []want{
		{ignore: true}, {ignore: true},
		{start: true, usage: true},
		{ignore: true},
		{content: true, first: true},
		{ignore: true},
		{end: true},
	})
}

// ---- 缺 message_start：没有任何帧 IsStart ----

func TestClaudeMissingMessageStart(t *testing.T) {
	raw := "" +
		"event: ping\ndata: {\"type\":\"ping\"}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"!\"}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	_, cs := classifyStream(t, model.FormatClaude, raw)
	for i, c := range cs {
		if c.IsStart {
			t.Errorf("帧 %d 不应有 IsStart（流缺 message_start）", i)
		}
	}
}

// ---- 漏结束：没有任何帧 IsEnd ----

func TestMissingEndNoIsEnd(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		raw    string
	}{
		{
			"claude 漏 message_stop", model.FormatClaude,
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{}}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n",
		},
		{
			"openai chat 漏 [DONE]", model.FormatOpenAIChat,
			"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
		},
		{
			"gemini 无 finishReason", model.FormatGemini,
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\n",
		},
		{
			"responses 无 completed", model.FormatOpenAIResponses,
			"event: response.created\ndata: {\"type\":\"response.created\"}\n\n" +
				"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, cs := classifyStream(t, c.format, c.raw)
			for i, got := range cs {
				if got.IsEnd {
					t.Errorf("帧 %d 不应有 IsEnd（流漏结束事件）", i)
				}
			}
		})
	}
}

// ---- usage 定位：断言 Usage 落在正确帧，且交出的是整条事件 data ----

func TestUsageLocation(t *testing.T) {
	t.Run("claude: message_start + message_delta", func(t *testing.T) {
		raw := "" +
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10}}}\n\n" +
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n" +
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\n" +
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
		frames, cs := classifyStream(t, model.FormatClaude, raw)
		assertUsageOn(t, frames, cs, map[int]bool{0: true, 1: false, 2: true, 3: false})
	})
	t.Run("openai chat: 末 usage chunk", func(t *testing.T) {
		raw := "" +
			"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n" +
			"data: {\"choices\":[],\"usage\":{\"total_tokens\":15}}\n\n" +
			"data: [DONE]\n\n"
		frames, cs := classifyStream(t, model.FormatOpenAIChat, raw)
		assertUsageOn(t, frames, cs, map[int]bool{0: false, 1: true, 2: false})
	})
	t.Run("responses: response.completed", func(t *testing.T) {
		raw := "" +
			"event: response.created\ndata: {\"type\":\"response.created\"}\n\n" +
			"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"output_tokens\":5}}}\n\n"
		frames, cs := classifyStream(t, model.FormatOpenAIResponses, raw)
		assertUsageOn(t, frames, cs, map[int]bool{0: false, 1: true})
	})
	t.Run("gemini: 带 usageMetadata 的 chunk", func(t *testing.T) {
		raw := "" +
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\n" +
			"data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"totalTokenCount\":15}}\n\n"
		frames, cs := classifyStream(t, model.FormatGemini, raw)
		assertUsageOn(t, frames, cs, map[int]bool{0: false, 1: true})
	})
}

// assertUsageOn 断言指定帧的 Usage 存在性，且非 nil 时交出的就是整条事件 data。
func assertUsageOn(t *testing.T, frames []sse.Frame, cs []sse.Classification, wantUsage map[int]bool) {
	t.Helper()
	for i, c := range cs {
		if (c.Usage != nil) != wantUsage[i] {
			t.Errorf("帧 %d: usage 存在性 = %v, 期望 %v", i, c.Usage != nil, wantUsage[i])
			continue
		}
		if c.Usage != nil && string(c.Usage) != frames[i].Data {
			t.Errorf("帧 %d: Usage 应等于整条事件 data\n got: %s\nwant: %s", i, string(c.Usage), frames[i].Data)
		}
	}
}

// ---- OpenAI Chat 推理增量计为内容 ----

func TestOpenAIChatReasoning(t *testing.T) {
	// 推理模型先吐 reasoning_content（思维链），再吐正式 content；首内容应落在首个推理增量，
	// 而非等到正式 content（否则路由的首 token 计时会把整段思考时间算进去）。
	raw := "" +
		"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"思考中\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"答案\"}}]}\n\n" +
		"data: [DONE]\n\n"
	_, cs := classifyStream(t, model.FormatOpenAIChat, raw)
	checkWants(t, cs, []want{
		{start: true},                // role-only：开始但不算内容
		{content: true, first: true}, // 首个 reasoning_content 增量 = 首内容
		{content: true},              // 正式 content
		{end: true},                  // [DONE]
	})
}

// ---- 畸形 JSON：全 false 且不推进 state ----

func TestMalformedJSONInert(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		raw    string
	}{
		{
			"openai chat", model.FormatOpenAIChat,
			"data: {not json\n\n" +
				"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
		},
		{
			"gemini", model.FormatGemini,
			"data: {not json\n\n" +
				"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\n",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, cs := classifyStream(t, c.format, c.raw)
			// 畸形帧全 false；紧随的有效帧仍为 start+firstContent，证明 state 未被推进。
			checkWants(t, cs, []want{
				{},
				{start: true, content: true, first: true},
			})
		})
	}
}

// ---- 省略 event: 行：从 data.type 回退取事件类型 ----

func TestEventOmittedFallback(t *testing.T) {
	t.Run("claude", func(t *testing.T) {
		raw := "" +
			"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1}}}\n\n" +
			"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n" +
			"data: {\"type\":\"message_stop\"}\n\n"
		_, cs := classifyStream(t, model.FormatClaude, raw)
		checkWants(t, cs, []want{
			{start: true, usage: true},
			{content: true, first: true},
			{end: true},
		})
	})
	t.Run("responses", func(t *testing.T) {
		raw := "" +
			"data: {\"type\":\"response.created\"}\n\n" +
			"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n" +
			"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"output_tokens\":5}}}\n\n"
		_, cs := classifyStream(t, model.FormatOpenAIResponses, raw)
		checkWants(t, cs, []want{
			{start: true},
			{content: true, first: true},
			{end: true, usage: true},
		})
	})
}

// ---- Gemini 纯 error chunk 不标 IsStart ----

func TestGeminiErrorChunkNotStart(t *testing.T) {
	// 顶层 error chunk（无 candidates / usageMetadata）不是开始事件，应全 false——
	// 「只有 error 的流」于是无任何 IsStart，供代理判为提交前失败。
	raw := "data: {\"error\":{\"code\":500,\"message\":\"boom\"}}\n\n"
	_, cs := classifyStream(t, model.FormatGemini, raw)
	checkWants(t, cs, []want{{}})
}

// ---- 工厂未知格式 ----

func TestClassifierForUnknown(t *testing.T) {
	if cl := sse.ClassifierFor(model.Format("bogus")); cl != nil {
		t.Errorf("未知格式应返回 nil，得 %T", cl)
	}
}
