package sse

import (
	"encoding/json"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// RawUsage 是携带 usage 的事件那段未解析的原始 JSON。本包只负责**指出**「这个事件带
// usage」并把**整条事件 data** 原样交出，不解析字段、不认识各格式语义；所有 token 字段
// 映射（prompt_tokens / usageMetadata / cache_creation …）一律归 usage 提取层。这样本包保持纯
// 分帧 + 分类、与具体 token 字段解耦，usage 映射改动时不必动这里。
type RawUsage = json.RawMessage

// Classification 是对单帧的统一判定。
type Classification struct {
	Ignore         bool     // 应忽略(如 Claude ping)，不参与首事件判定与转发计时
	IsStart        bool     // 协议开始事件(提交点)，每流仅首个为真
	IsContent      bool     // 该事件真正含内容(每个含内容事件都为真)——代理据此刷新「末内容时刻」
	IsFirstContent bool     // 首个含内容事件(首 token 计时点)，是 IsContent 中的第一个
	IsEnd          bool     // 协议结束事件
	Usage          RawUsage // 若该事件携带 usage，给出整条事件 data 的原始 JSON，否则 nil
}

// ParseState 记录单个流的进度，使 IsStart / IsFirstContent 只在第一次为真。每个流配一个。
type ParseState struct {
	started      bool // 已见过开始事件
	firstContent bool // 已见过首个含内容事件
}

// NewParseState 返回一个全新的解析状态（等价于 &ParseState{}，便于外部清晰表达意图）。
func NewParseState() *ParseState { return &ParseState{} }

// Classifier 按某格式对每帧分类。实现是无状态的，进度全在传入的 *ParseState 上。
type Classifier interface {
	Classify(frame Frame, state *ParseState) Classification
}

// ClassifierFor 按 model.Format 返回对应分类器；未知格式返回 nil（调用方只会传四种已知
// 格式之一）。
func ClassifierFor(format model.Format) Classifier {
	switch format {
	case model.FormatClaude:
		return claudeClassifier{}
	case model.FormatOpenAIChat:
		return openAIChatClassifier{}
	case model.FormatOpenAIResponses:
		return openAIResponsesClassifier{}
	case model.FormatGemini:
		return geminiClassifier{}
	default:
		return nil
	}
}

// markStart 在确认本帧是开始事件时设 IsStart——靠 state.started 保证仅首次为真。
func markStart(c *Classification, state *ParseState) {
	if !state.started {
		c.IsStart = true
		state.started = true
	}
}

// markContent 在确认本帧含内容时设 IsContent，并按 state 设 IsFirstContent(仅首次)。
// 两个标记相互独立：某些格式（OpenAI Chat / Gemini）的开始帧可能同时含内容，IsStart 与
// IsFirstContent 会落在同一帧。
func markContent(c *Classification, state *ParseState) {
	c.IsContent = true
	if !state.firstContent {
		c.IsFirstContent = true
		state.firstContent = true
	}
}

// rawUsage 把整条事件 data 转成 RawUsage。Frame.Data 是 string（不可变），交出的切片
// 生命周期安全。
func rawUsage(data string) RawUsage {
	return RawUsage(data)
}

// jsonPresent 判断一段原始 JSON 是否「存在且非 null」。
func jsonPresent(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	return s != "" && s != "null"
}

// nonEmpty 判断字符串指针非 nil 且非空。
func nonEmpty(s *string) bool {
	return s != nil && *s != ""
}
