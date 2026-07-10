// Package model 定义引擎的配置类领域模型（渠道 / 分组）。
//
// 这些结构体是「真正的身份载体」：每类资源有一个内部不变 id（名称仅展示、可重复、
// 可改），所有引用都按 id（分组按 id 引渠道）。id 由使用方生成后经 Config 灌入，
// 引擎不生成 id。
//
// 本包**零依赖**（仅引标准库 time），是引擎最底层的共享内核：被内存快照
// （internal/cache）与公开的 Config 共用。鉴权用的 API Key 属使用方职责，不在引擎内。
package model

import "time"

// Format 是网关识别的调用格式枚举。请求格式由 URL path 识别（见 aiapi 路由注册），仅用于
// 代理转发时的协议适配（鉴权头位置、Gemini query 参数、响应体校验与 usage 提取）。它**不是**
// 渠道配置项、也不参与路由候选筛选——路由只按 model 选渠道，是否「懂」该格式由用户保证。
type Format string

const (
	FormatOpenAIChat      Format = "openai_chat"      // POST /v1/chat/completions
	FormatOpenAIResponses Format = "openai_responses" // POST /v1/responses
	FormatClaude          Format = "claude"           // POST /v1/messages
	FormatGemini          Format = "gemini"           // POST /v1beta/models/{model}:generateContent
)

// Channel 是一个上游渠道。id 由上层（idgen）以 ch_ 前缀生成后传入，存储层只负责
// 持久化、不生成 id。
type Channel struct {
	ID          string    // 内部不变 id（ch_ 前缀）
	Name        string    // 人类可读名，仅展示、不要求唯一、可改
	BaseURL     string    // 接口 Base URL（填到 /v1、/v1beta 之前）
	APIKey      string    // 上游渠道 api key，明文存储
	Models      []string  // 支持的模型名（精确字符串匹配；至少一个）
	PriceWeight float64   // 价格权重，越低成本越低（≥ 0）
	Enabled     bool      // 是否启用（停用 ≠ 删除，配置与统计保留）
	CreatedAt   time.Time // 创建时间
	UpdatedAt   time.Time // 最近更新时间
}

// Group 是一个分组。含多个渠道（多对多：同一渠道可属多个分组），允许为空。
type Group struct {
	ID         string    // 内部不变 id（grp_ 前缀）
	Name       string    // 人类可读名，仅展示
	ChannelIDs []string  // 成员渠道 id 列表
	CreatedAt  time.Time // 创建时间
	UpdatedAt  time.Time // 最近更新时间
}
