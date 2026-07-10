package optaris

import (
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/usage"
)

// Phase 标识请求生命周期的一个阶段。OnEvent 在每个阶段**同步**冒出一条 Event，使用方
// 据 Phase switch 决定关心哪些、往日志 / 计费里记哪些。
//
// 一次请求的典型序列：Received →（AttemptStart → [FirstToken] → [Committed] → AttemptEnd
// →[Failover]）* → Completed。Completed 对**每个**请求都恰好冒一次（含前置失败），是「一
// 条请求一条汇总」的天然订阅点（只关心它即可复刻传统的请求事件）；其余阶段供实时追踪。
type Phase int

const (
	PhaseReceived     Phase = iota // 收到并解析出请求（model/stream/session 已知）
	PhaseAttemptStart              // 开始对某个上游的一次尝试
	PhaseFirstToken                // 该尝试收到首个内容 token（仅流式）
	PhaseCommitted                 // 该尝试过提交线（写出 200，锁定上游；仅流式）
	PhaseAttemptEnd                // 该尝试结束（成功 / 失败）
	PhaseFailover                  // 当前上游被冷却、准备换下一个
	PhaseCompleted                 // 请求终态（响应已写完给用户后触发，携带汇总与抓包）
)

// Event 是一次生命周期回调的载荷。按 Phase 不同，只有相关字段有意义（如尝试级字段
// ChannelID/Attempt 只在 AttemptStart/FirstToken/Committed/AttemptEnd/Failover 有值）。
type Event struct {
	Phase Phase
	At    time.Time // 该阶段发生时刻（取自引擎注入的时钟）

	// 请求级（所有阶段都有）
	ReqID     string // = RouteContext.RequestID，留空时引擎生成
	GroupID   string
	SessionID string
	Model     string
	Stream    bool

	// 尝试级（AttemptStart / FirstToken / Committed / AttemptEnd / Failover）
	ChannelID   string
	ChannelName string
	Attempt     int // 本上游内的第几次尝试（0 起）

	// 结果（AttemptEnd / Completed）
	Success      bool
	Committed    bool
	Outcome      string // success / failed / client_canceled / rejected（仅 Completed）
	HTTPStatus   int
	FailClass    string
	ErrText      string
	FirstTokenMs *int64
	Usage        *usage.Normalized // 仅成功时非 nil

	// 诊断抓包：仅在 Settings.CaptureEnabled、有订阅者、且（failed_only 模式下）本请求值得
	// 记录时，于 Completed 阶段非 nil。body 明文、鉴权头已打码。
	Capture *CaptureData
}

// CaptureData 是一次请求的全链路诊断原文（A 用户→网关 / B 网关→上游 / C 上游→网关 /
// D 网关→用户）。引擎只把它经 Completed 事件交给使用方，自身不落盘、不做保留上限——落
// 不落、怎么留由使用方订阅者决定。
type CaptureData struct {
	// A：用户 → 网关（鉴权头已打码，body 明文）
	ReqHeaders http.Header
	ReqBody    []byte

	// B/C：每次上游尝试的 网关→上游请求 与 上游→网关响应（与该请求的尝试同序）
	Attempts []AttemptCapture

	// D：回给用户的响应不逐字节存，用下列标志 + Outcome/HTTPStatus 还原
	StrippedUsage       bool // 转发时剥离过上游注入的 usage 块
	CommittedThenFailed bool // 已提交后又失败（200 流上写了格式内错误）
}

// AttemptCapture 是一次上游尝试的 B（网关→上游请求）+ C（上游→网关响应）原文。
type AttemptCapture struct {
	ChannelID   string
	Model       string
	UpstreamURL string // Gemini ?key= 已打码

	// B：网关 → 上游（鉴权头已打码，body 明文）
	ReqHeaders http.Header
	ReqBody    []byte

	// C：上游 → 网关（含失败响应完整体；超上限则截断诊断副本，不影响转发给用户的流）
	RespStatus        int
	RespHeaders       http.Header
	RespBody          []byte
	RespBodyTruncated bool

	Success      bool
	FailureClass string
	PassedCommit bool
}
