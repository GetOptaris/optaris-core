// Package settings 定义引擎的全局设置：内存模型 + 内置默认值 + 客户端识别规则。
//
// 设置由使用方经 Config 灌入、引擎只读；热路径（路由取权重 / ε / 窗口，失败转移取
// N / 冷却 / 超时）读引擎持有的内存值，绝不在请求路径上访问任何存储。持久化属使用方职责。
//
// 对外 JSON 契约由本包 Settings 结构体定义：所有 json tag 为 snake_case，时长字段用
// Duration（见 duration.go），方便使用方直接把它序列化进自己的配置文件 / 库。
package settings

import (
	"strings"
	"time"
)

// Weights 是路由打分的四项权重系数（只看相对比例，越大越重）。
type Weights struct {
	Price      float64 `json:"price"`
	Success    float64 `json:"success"`
	FirstToken float64 `json:"first_token"`
	Speed      float64 `json:"speed"`
}

// ClientRule 是一条客户端识别规则：UA 包含 Strings 中**全部**子串即命中，命中后该次
// 请求的重试次数取 N。规则列表有序，取第一条命中的（见 Settings.ResolveN）。
type ClientRule struct {
	Strings []string `json:"strings"`
	N       int      `json:"n"`
}

// 抓包范围模式（capture_mode 的取值）。
const (
	CaptureModeFailedOnly = "failed_only" // 仅记录含失败 attempt（或非 success 收尾）的请求
	CaptureModeAll        = "all"         // 记录所有请求
)

// Settings 是网关全局设置的完整快照，其 json tag 即对外 JSON 字段契约。
type Settings struct {
	Weights              Weights      `json:"weights"`                 // 路由权重系数
	ScoreEpsilon         float64      `json:"score_epsilon"`           // 打分相等阈值 ε
	StatsWindow          Duration     `json:"stats_window"`            // 统计窗口时长（桶宽内部派生 = 窗口/60）
	DefaultRetryN        int          `json:"default_retry_n"`         // 未命中识别规则时的默认重试次数 N
	ClientRules          []ClientRule `json:"client_rules"`            // 客户端识别规则（有序，命中第一条）
	Cooldown             Duration     `json:"cooldown"`                // 上游 (渠道,模型) 冷却时长
	MaxRequestBodyBytes  int64        `json:"max_request_body_bytes"`  // 请求体缓冲上限（字节）
	MaxResponseBodyBytes int64        `json:"max_response_body_bytes"` // 非流式响应体缓冲上限（字节）
	T1FirstEventTimeout  Duration     `json:"t1_first_event_timeout"`  // T1 首事件超时（流式·提交前）
	NonStreamTimeout     Duration     `json:"non_stream_timeout"`      // 非流式响应超时
	T2IdleTimeout        Duration     `json:"t2_idle_timeout"`         // T2 流式空闲超时（提交后）
	T3FailoverTimeout    Duration     `json:"t3_failover_timeout"`     // T3 整体失败转移超时
	EventRetentionLimit  int64        `json:"event_retention_limit"`   // 事件保留上限
	EventAlertRatio      float64      `json:"event_alert_ratio"`       // 接近上限告警阈值（0–1）

	SessionAffinityEnabled bool     `json:"session_affinity_enabled"` // 会话亲和总开关（默认开；无 session 自动退化）
	SessionAffinityTTL     Duration `json:"session_affinity_ttl"`     // 会话亲和空闲 TTL（每次成功续期；锚定上游缓存窗口）

	CaptureEnabled        bool   `json:"capture_enabled"`         // 请求抓包总开关（默认关；按需开启的诊断能力）
	CaptureMode           string `json:"capture_mode"`            // 抓包范围：failed_only（默认）/ all
	CaptureRetentionBytes int64  `json:"capture_retention_bytes"` // 抓包库保留上限（字节；0=不限）
}

// Default 返回全部设置项的内置默认值。
func Default() Settings {
	return Settings{
		Weights:       Weights{Price: 10, Success: 5, FirstToken: 1, Speed: 1},
		ScoreEpsilon:  0.01,
		StatsWindow:   Duration(10 * time.Minute),
		DefaultRetryN: 3,
		ClientRules: []ClientRule{
			{Strings: []string{"claude"}, N: 0}, // Claude Code，UA 形如 claude-cli/x.y.z
			{Strings: []string{"codex"}, N: 0},
		},
		Cooldown:             Duration(20 * time.Second),
		MaxRequestBodyBytes:  20 * 1024 * 1024,
		MaxResponseBodyBytes: 20 * 1024 * 1024,
		T1FirstEventTimeout:  Duration(60 * time.Second),
		NonStreamTimeout:     Duration(4 * time.Minute),
		T2IdleTimeout:        Duration(60 * time.Second),
		T3FailoverTimeout:    Duration(5 * time.Minute),
		EventRetentionLimit:  1_000_000,
		EventAlertRatio:      0.8,

		SessionAffinityEnabled: true,                       // 默认开：无 session 自动退化、风险低
		SessionAffinityTTL:     Duration(10 * time.Minute), // 锚定上游缓存窗口（Anthropic 5min / OpenAI 5–10min），留余量

		CaptureEnabled:        false,
		CaptureMode:           CaptureModeFailedOnly,
		CaptureRetentionBytes: 5 << 30, // 5 GiB；captures.db 与配置/事件库同目录，按字节 FIFO 防写满连累主库
	}
}

// ResolveN 按 UA 决定本次请求的重试次数 N：按顺序找第一条「ua 包含其全部 Strings」的
// 规则，返回其 N；都不命中则返回 DefaultRetryN。匹配为大小写敏感的子串包含。
func (s Settings) ResolveN(ua string) int {
	for _, r := range s.ClientRules {
		if containsAll(ua, r.Strings) {
			return r.N
		}
	}
	return s.DefaultRetryN
}

// containsAll 判断 ua 是否包含 subs 中的全部子串（subs 为空时视为命中）。
func containsAll(ua string, subs []string) bool {
	for _, sub := range subs {
		if !strings.Contains(ua, sub) {
			return false
		}
	}
	return true
}
