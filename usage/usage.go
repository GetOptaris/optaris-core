// Package usage 把四种上游格式（OpenAI Chat / OpenAI Responses / Claude / Gemini）语义
// 各异的 token 用量归一化成统一结构（Normalized），供请求事件记录；并提供 OpenAI
// Chat 流式的 stream_options.include_usage 注入与「多出 usage chunk」的剥离判定。
//
// 本包是**纯函数 / 纯解析**：只依赖 encoding/json 与 internal/model，不发网络、不接代理。
// 它消费的是 internal/sse 在每帧上标出的 Classification.Usage——那是**整条事件 data
// 的原始 JSON**，sse 只定位、不认识字段；把这段 raw 解析并按各格式映射是本包的职责。
//
// usage 对象在事件 / body 中的嵌套位置因格式与来源（流式事件 vs 非流式 body）而异：
//
//	格式            流式 usage 对象               非流式 body usage 对象
//	Claude          message_start→.message.usage  顶层 .usage（输入+输出同一对象）
//	                message_delta→.usage（末值）
//	OpenAI Chat     末 chunk→.usage               顶层 .usage
//	OpenAI Responses response.completed→.response.usage  顶层 .usage
//	Gemini          末个带 usageMetadata 的 chunk→.usageMetadata  顶层 .usageMetadata
//
// 剥好 usage 对象后，五个 mapXxx 做字段映射（OpenAI Chat 与 Responses 字段名不同，故拆开）。
package usage

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// Normalized 是屏蔽各格式差异后的归一化 token 用量。仅成功请求有；缺 usage 时整体为 nil。
// output_tokens 已含 reasoning/thinking；reasoning_tokens
// 是其中思维链部分（信息性，不单独计费）。json tag 为 snake_case：本结构会被序列化进请求
// 事件的 usage 列，契约即此处字段名。
type Normalized struct {
	InputTokens        int64 `json:"input_tokens"`          // 未命中缓存的输入 token
	CacheReadTokens    int64 `json:"cache_read_tokens"`     // 命中缓存的输入 token（读）
	CacheWrite5mTokens int64 `json:"cache_write_5m_tokens"` // 写入 5 分钟缓存的 token（Claude，其它为 0）
	CacheWrite1hTokens int64 `json:"cache_write_1h_tokens"` // 写入 1 小时缓存的 token（Claude，其它为 0）
	OutputTokens       int64 `json:"output_tokens"`         // 输出 token 总数（已含 reasoning / thinking）
	ReasoningTokens    int64 `json:"reasoning_tokens"`      // （信息性）output 中属于思维链的部分
}

// Accumulator 在流式转发途中逐帧累积某格式的 usage（喂入 Classification.Usage），流结束后
// 由 Result() 归一化。每个流配一个、串行喂入（一个流天然由单 goroutine 转发）。
type Accumulator struct {
	format model.Format
	seen   bool
	// Claude：输入在 message_start、输出在 message_delta，分别存、末值覆盖。
	claudeInput  json.RawMessage
	claudeOutput json.RawMessage
	// 其它格式：取末个带 usage 的事件里那段 usage 对象。
	last json.RawMessage
}

// NewAccumulator 建一个针对某格式的累积器。
func NewAccumulator(format model.Format) *Accumulator {
	return &Accumulator{format: format}
}

// Add 喂入一条「带 usage 的事件」的整条 data 原始 JSON（即 sse.Classification.Usage）。
// 按格式剥出其中的 usage 对象暂存；OpenAI Chat / Responses / Gemini 取末值覆盖，Claude
// 分别记输入帧与输出帧。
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
		if jsonPresent(env.Message.Usage) { // message_start：输入 / 缓存
			a.claudeInput = env.Message.Usage
			a.seen = true
		}
		if jsonPresent(env.Usage) { // message_delta：输出（累加末值）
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

// Result 归一化累积到的 usage；从未喂入有效 usage → nil（表示「未找到」）。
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

// ExtractNonStream 从非流式完整响应 body 取顶层 usage 对象并归一化；取不到 → nil。
// 字段映射与流式完全一致，只是来源从 SSE 事件换成 body 顶层。
func ExtractNonStream(format model.Format, body []byte) *Normalized {
	switch format {
	case model.FormatClaude:
		if u := topLevelRaw(body, "usage"); u != nil {
			return mapClaude(u, nil) // 非流式：输入+输出在同一 .usage 对象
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

// ---- 各格式映射（入参是已剥好的 usage 对象 raw）----

// mapClaude 把 Claude 的输入帧 usage 与输出帧 usage 合并归一化。两段 unmarshal 进同一结构
// （Go 覆盖式 Unmarshal：缺失字段不清零）→ input/cache 来自 message_start、output 来自
// message_delta；非流式把整段 .usage 传 input、delta 传 nil 即可。Claude 不单独报告 reasoning。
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
		_ = json.Unmarshal(delta, &u) // 覆盖 output_tokens，保留 input/cache
	}
	return &Normalized{
		InputTokens:        u.InputTokens,
		CacheReadTokens:    u.CacheReadInputTokens,
		CacheWrite5mTokens: u.CacheCreation.Ephemeral5m,
		CacheWrite1hTokens: u.CacheCreation.Ephemeral1h,
		OutputTokens:       u.OutputTokens,
	}
}

// mapOpenAIChat 映射 Chat Completions usage：prompt_tokens / completion_tokens 系列。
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

// mapOpenAIResponses 映射 Responses usage：input_tokens / output_tokens 系列（字段名与 Chat
// 不同，故单独一支）。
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

// mapGemini 映射 Gemini usageMetadata。
//
// ⚠️ Gemini thinking 归属待实测确认：本网关对接的是 Gemini API（generativelanguage.
// googleapis.com /v1beta），其 candidatesTokenCount 已**包含** thoughtsTokenCount（仅
// Vertex AI 不含）。故 output = candidatesTokenCount（不另加 thoughts，避免重复计数），
// reasoning = thoughtsTokenCount（output 中思维链的信息性子集）。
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

// ---- OpenAI Chat include_usage 注入 / 剥离 ----

// InjectChatStreamIncludeUsage 为 OpenAI Chat **流式**请求确保 stream_options.include_usage
// = true（合并已有 stream_options 字段，不覆盖其它）。返回转发用 body 与「用户原本是否已要
// usage」。**不修改入参 body**——调用方据原始 body 现算转发 body，绝不回写覆盖缓冲。
//
// 解析失败兜底：原样返回 (body, false)，宁可不注入也不破坏请求（该次大概率失败转移）。
func InjectChatStreamIncludeUsage(body []byte) (forward []byte, userAlreadyAsked bool) {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return body, false
	}
	var so map[string]json.RawMessage
	if raw, ok := top["stream_options"]; ok && jsonPresent(raw) {
		if json.Unmarshal(raw, &so) != nil {
			return body, false // stream_options 不是对象：不动它
		}
		if iu, ok := so["include_usage"]; ok {
			var b bool
			if json.Unmarshal(iu, &b) == nil && b {
				userAlreadyAsked = true
			}
		}
	}
	if userAlreadyAsked {
		return body, true // 用户已要：原样转发、出流也不剥离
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

// ChatUsageOnlyChunk 判定一条 OpenAI Chat 事件 data 是否「应剥离的 usage chunk」：顶层
// usage 非 null 且 choices 为空数组 / 缺失（精确命中 include_usage 注入产生的末 usage chunk，
// 绝不误伤同时含 content 的 chunk）。[DONE] 与普通内容 chunk 返回 false。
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

// ---- 工具 ----

// jsonPresent 判断一段 raw JSON「存在且非 null」（与 sse 包同义）。
func jsonPresent(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) > 0 && !bytes.Equal(t, []byte("null"))
}

// topLevelRaw 取 JSON body 顶层某字段的原始片段；不存在 / 为 null → nil。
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

// nonNeg 把可能为负（cached > 总输入等异常）的差钳到 0。
func nonNeg(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
