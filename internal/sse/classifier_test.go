package sse_test

import (
	"testing"

	"github.com/getoptaris/optaris-core/internal/sse"
	"github.com/getoptaris/optaris-core/model"
)

// want is the expected classification result for a single frame (usage only checks non-nil).
type want struct {
	ignore, start, content, first, end, usage bool
}

// classifyStream feeds the constructed sample stream into a Scanner, then classifies each frame
// with the matching format classifier (a brand-new ParseState per stream), returning the frames and
// classification results.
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
		t.Fatalf("frame count = %d, want %d", len(cs), len(wants))
	}
	for i, w := range wants {
		got := cs[i]
		if got.Ignore != w.ignore || got.IsStart != w.start || got.IsContent != w.content ||
			got.IsFirstContent != w.first || got.IsEnd != w.end || (got.Usage != nil) != w.usage {
			t.Errorf("frame %d: got{ignore:%v start:%v content:%v first:%v end:%v usage:%v}, want %+v",
				i, got.Ignore, got.IsStart, got.IsContent, got.IsFirstContent, got.IsEnd, got.Usage != nil, w)
		}
	}
}

// startAndFirstContentDistinct asserts the start frame and the first-content frame are not the same
// frame (Claude/Responses/Gemini).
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
		t.Fatalf("missing start frame (%d) or first-content frame (%d)", startIdx, firstIdx)
	}
	if startIdx == firstIdx {
		t.Errorf("start frame and first-content frame should be different frames, both are %d", startIdx)
	}
}

// ---- four-format normal flow ----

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
		{usage: true},                // message_delta (output usage, not counted as content)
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
		{start: true},                // role-only delta: start but not content
		{content: true, first: true}, // first content
		{content: true},              // second content
		{},                           // pure finish_reason closing chunk
		{usage: true},                // include_usage final chunk (choices empty)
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
		{},                           // output_text.done (not .delta)
		{end: true, usage: true},     // response.completed
	})
	startAndFirstContentDistinct(t, cs)
}

func TestGeminiNormalFlow(t *testing.T) {
	// Synthesize "first chunk has empty parts, only the second chunk has content" so the start frame
	// != the first-content frame.
	raw := "" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[],\"role\":\"model\"},\"index\":0}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello\"}],\"role\":\"model\"},\"index\":0}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\" world\"}],\"role\":\"model\"},\"index\":0}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"!\"}],\"role\":\"model\"},\"finishReason\":\"STOP\",\"index\":0}],\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":5,\"totalTokenCount\":15}}\n\n"
	_, cs := classifyStream(t, model.FormatGemini, raw)
	checkWants(t, cs, []want{
		{start: true},                           // first chunk parts empty: start only
		{content: true, first: true},            // first content-bearing chunk
		{content: true},                         // second content-bearing chunk
		{content: true, end: true, usage: true}, // final chunk: content + finishReason + usage
	})
	startAndFirstContentDistinct(t, cs)
}

// ---- Claude ping flood ----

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

// ---- missing message_start: no frame has IsStart ----

func TestClaudeMissingMessageStart(t *testing.T) {
	raw := "" +
		"event: ping\ndata: {\"type\":\"ping\"}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"!\"}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	_, cs := classifyStream(t, model.FormatClaude, raw)
	for i, c := range cs {
		if c.IsStart {
			t.Errorf("frame %d should not have IsStart (stream missing message_start)", i)
		}
	}
}

// ---- missing end: no frame has IsEnd ----

func TestMissingEndNoIsEnd(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		raw    string
	}{
		{
			"claude missing message_stop", model.FormatClaude,
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{}}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n",
		},
		{
			"openai chat missing [DONE]", model.FormatOpenAIChat,
			"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
		},
		{
			"gemini no finishReason", model.FormatGemini,
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\n",
		},
		{
			"responses no completed", model.FormatOpenAIResponses,
			"event: response.created\ndata: {\"type\":\"response.created\"}\n\n" +
				"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, cs := classifyStream(t, c.format, c.raw)
			for i, got := range cs {
				if got.IsEnd {
					t.Errorf("frame %d should not have IsEnd (stream missing end event)", i)
				}
			}
		})
	}
}

// ---- usage location: assert Usage lands on the correct frame and hands out the entire event data
// ----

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
	t.Run("openai chat: final usage chunk", func(t *testing.T) {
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
	t.Run("gemini: chunk with usageMetadata", func(t *testing.T) {
		raw := "" +
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\n" +
			"data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"totalTokenCount\":15}}\n\n"
		frames, cs := classifyStream(t, model.FormatGemini, raw)
		assertUsageOn(t, frames, cs, map[int]bool{0: false, 1: true})
	})
}

// assertUsageOn asserts the presence of Usage on the specified frames, and that when non-nil it
// hands out exactly the entire event data.
func assertUsageOn(t *testing.T, frames []sse.Frame, cs []sse.Classification, wantUsage map[int]bool) {
	t.Helper()
	for i, c := range cs {
		if (c.Usage != nil) != wantUsage[i] {
			t.Errorf("frame %d: usage presence = %v, want %v", i, c.Usage != nil, wantUsage[i])
			continue
		}
		if c.Usage != nil && string(c.Usage) != frames[i].Data {
			t.Errorf("frame %d: Usage should equal the entire event data\n got: %s\nwant: %s", i, string(c.Usage), frames[i].Data)
		}
	}
}

// ---- OpenAI Chat reasoning delta counted as content ----

func TestOpenAIChatReasoning(t *testing.T) {
	// A reasoning model first emits reasoning_content (chain-of-thought), then the real content; first
	// content should land on the first reasoning delta, not wait for the real content (otherwise the
	// router's first-token timing would count the entire thinking time).
	raw := "" +
		"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n" +
		"data: [DONE]\n\n"
	_, cs := classifyStream(t, model.FormatOpenAIChat, raw)
	checkWants(t, cs, []want{
		{start: true},                // role-only: start but not content
		{content: true, first: true}, // first reasoning_content delta = first content
		{content: true},              // real content
		{end: true},                  // [DONE]
	})
}

// ---- malformed JSON: all false and does not advance state ----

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
			// malformed frame is all false; the following valid frame is still start+firstContent, proving
			// state was not advanced.
			checkWants(t, cs, []want{
				{},
				{start: true, content: true, first: true},
			})
		})
	}
}

// ---- omitted event: line: fall back to reading the event type from data.type ----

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

// ---- Gemini pure error chunk is not marked IsStart ----

func TestGeminiErrorChunkNotStart(t *testing.T) {
	// A top-level error chunk (no candidates / usageMetadata) is not a start event and should be all
	// false — an "error-only stream" thus has no IsStart, letting the proxy judge it a pre-commit
	// failure.
	raw := "data: {\"error\":{\"code\":500,\"message\":\"boom\"}}\n\n"
	_, cs := classifyStream(t, model.FormatGemini, raw)
	checkWants(t, cs, []want{{}})
}

// ---- factory unknown format ----

func TestClassifierForUnknown(t *testing.T) {
	if cl := sse.ClassifierFor(model.Format("bogus")); cl != nil {
		t.Errorf("unknown format should return nil, got %T", cl)
	}
}
