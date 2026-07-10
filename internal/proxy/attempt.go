package proxy

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/internal/stats"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
	"github.com/getoptaris/optaris-core/usage"
)

// 失败分类：喂 AttemptRecord.FailureClass / 请求事件。空串表示成功。
const (
	failTransport         = "transport"          // 发请求 / 连接失败
	failStatus            = "status"             // 响应码非 200
	failNoStart           = "no_start"           // 首个非 ping 事件非开始事件 / 流结束仍无开始事件
	failT1Timeout         = "t1_timeout"         // 流式提交前等开始事件超 T1
	failNonStreamTO       = "non_stream_timeout" // 非流式等完整响应超时
	failOversize          = "oversize"           // 非流式响应体超上限
	failPreCommitOversize = "precommit_oversize" // 流式提交前缓冲超上限（迟迟未发开始事件、数据过大）
	failBadBody           = "bad_body"           // 非流式 body 解析 / 校验失败
	failStreamBroken      = "stream_broken"      // 提交后中途断 / 漏结束事件 / T2 空闲
	failNoFlusher         = "no_flusher"         // ResponseWriter 不支持 http.Flusher
)

// rawErrLimit 是原始错误文本截断上限（2KB，避免事件库膨胀）。
const rawErrLimit = 2 << 10

// Input 是一次尝试所需的全部输入。
type Input struct {
	Channel  *model.Channel    // 选中的上游渠道（BaseURL / APIKey）
	Format   model.Format      // 用户所用格式
	Stream   bool              // 是否流式
	Model    string            // 转发上游的 model（原样，喂统计用）
	Body     []byte            // 缓冲的请求体（可重放）
	Original *http.Request     // 原始用户请求：path / query / headers 来源
	Settings settings.Settings // T1/T2/非流式超时 + 响应体上限快照
	Window   *stats.Window     // 喂样本
	Capture  bool              // 是否抓包：开启才采集请求/响应头体（关闭则热路径零额外开销）
	ReqID    string            // 本次请求 ID（rc.ReqID）：成功响应回写 X-Optaris-Request-Id 头

	// OnCommitted 在该尝试过提交线（写出 200、锁定上游）时被同步调用一次。仅流式、可空。
	// 供上层把「提交」这一埋在 proxy 内部的瞬时点实时冒成观测事件。
	OnCommitted func()
	// OnFirstToken 在流式收到首个内容 token 时被同步调用一次（ms = 尝试开始到首 token 毫秒）。
	// 仅流式、可空。
	OnFirstToken func(ms int64)
}

// AttemptResult 是一次单上游尝试的结果，供失败转移编排、usage / 输出速度提取、记事件。
type AttemptResult struct {
	Committed      bool              // 是否过提交线（流式收到开始事件；非流式恒 false）
	Success        bool              // 通过提交线并完整正常结束
	ClientCanceled bool              // 因用户断连导致（不计上游失败、不写冷却、不喂样本）
	FailClass      string            // 失败分类（成功为空）
	RawErr         string            // 原始错误文本，截断 ≤2KB
	FirstTokenMs   *int64            // 首 token 计时(ms)，仅流式且已收到首内容事件
	FirstContentAt time.Time         // 首个含内容事件到达时刻（算输出速度）
	LastContentAt  time.Time         // 末个含内容事件到达时刻（算输出速度）
	Usage          *usage.Normalized // 归一化 usage（仅成功时填）：补输出速度样本 / 写事件
	Capture        *AttemptCapture   // 抓包数据（仅 in.Capture 开启时非 nil）：B 请求 + C 响应原始头体
	StrippedUsage  bool              // 是否剥离了为统计注入的 usage chunk（D 标记：最终响应体比上游响应少 usage chunk）
}

// AttemptCapture 是一次尝试的抓包原始数据（仅 in.Capture 开启时非 nil）：B（发给上游的请求
// 头体）+ C（上游响应头体）。头是**原始未打码**的（含上游真实 key）——打码由 aiapi 出口统一做，
// proxy 只负责采集。RespBody 取自上游原始字节（未经 usageStripWriter 剥离），正是 C 所需。
type AttemptCapture struct {
	UpstreamURL       string      // 实际请求的上游 URL（含 query；key 未打码）
	ReqHeaders        http.Header // 发给上游的请求头（原始，含改写后的鉴权位）
	ReqBody           []byte      // 发给上游的请求体（转发用 body）
	RespStatus        int         // 上游响应状态码（0 表示未拿到响应，如连接失败）
	RespHeaders       http.Header // 上游响应头
	RespBody          []byte      // 上游响应体（完整，含失败响应；流式提交后超上限会截断）
	RespBodyTruncated bool        // RespBody 是否因超 MaxResponseBodyBytes 被截断
}

// Attempt 执行对单个上游的一次直通尝试。流式走「缓冲到开始事件(T1)→提交→边收边刷(T2,过滤
// ping)→收结束事件正常结束」；非流式走「等完整 body(响应超时,LimitReader 限上限)→解析校验」。
// 提交后中途失败时在已提交的流上写出格式内错误并断开。尝试结束自行喂一条统计样本
// （客户端断连除外）。
//
// ctx 应为用户请求的 r.Context()：客户端断连时它被取消，对上游的请求随之取消、连接释放，
// 不再空烧 token；据 ctx.Err() 区分「用户主动断连」与「上游失败」。
func Attempt(ctx context.Context, w http.ResponseWriter, in Input) AttemptResult {
	var res AttemptResult
	if in.Stream {
		res = attemptStream(ctx, w, in)
	} else {
		res = attemptNonStream(ctx, w, in)
	}
	recordSample(in, res)
	return res
}

// recordSample 把本次尝试喂入统计窗口。客户端断连不计入（不喂样本、不写冷却）。
// 成功率 + 首 token 总是喂；输出速度样本仅在「流式 + 有 usage 且 output>0 + 首末内容事件
// 时间差>0」时补 OutputTokens/DurationMs。非流式 / 缺 usage / 时间差≤0 不补——
// Window.Record 内部对速度项亦有同样守卫，这里提前判定避免无意义取地址。
func recordSample(in Input, res AttemptResult) {
	if res.ClientCanceled {
		return
	}
	s := stats.Sample{
		Success:      res.Success,
		FirstTokenMs: res.FirstTokenMs,
		Stream:       in.Stream,
	}
	if in.Stream && res.Usage != nil && res.Usage.OutputTokens > 0 {
		if d := res.LastContentAt.Sub(res.FirstContentAt).Milliseconds(); d > 0 {
			ot := res.Usage.OutputTokens
			s.OutputTokens = &ot
			s.DurationMs = &d
		}
	}
	in.Window.Record(in.Channel.ID, in.Model, s)
}

// readErrSnippet 读取（非 200 等）响应体前 ≤2KB 当原始错误文本。
func readErrSnippet(body io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(body, rawErrLimit))
	return string(b)
}

// trunc 把字符串截断到 ≤2KB。
func trunc(s string) string {
	if len(s) > rawErrLimit {
		return s[:rawErrLimit]
	}
	return s
}

// snippet 把字节切片截断到 ≤2KB 字符串。
func snippet(b []byte) string {
	if len(b) > rawErrLimit {
		b = b[:rawErrLimit]
	}
	return string(b)
}

// resetTimer 安全重置一个可能已触发的计时器：先 Stop，若已触发则把陈旧值从通道排空，再 Reset。
func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}
