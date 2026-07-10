package optaris

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/getoptaris/optaris-core/internal/aierr"
	"github.com/getoptaris/optaris-core/internal/cache"
	"github.com/getoptaris/optaris-core/internal/idgen"
	"github.com/getoptaris/optaris-core/internal/proxy"
	"github.com/getoptaris/optaris-core/internal/router"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
	"github.com/getoptaris/optaris-core/usage"
)

// errBodyTooLarge 是请求体超过缓冲上限的哨兵（readBuffered 返回）。
var errBodyTooLarge = errors.New("optaris: 请求体超过缓冲上限")

// 一个请求的最终归宿（写进 Completed 事件的 Outcome）。
const (
	outcomeSuccess        = "success"         // 正常完成
	outcomeFailed         = "failed"          // 全部上游失败 / 超时 / 提交后失败
	outcomeClientCanceled = "client_canceled" // 客户端断连
	outcomeRejected       = "rejected"        // 前置失败（缺路由上下文 / 400 / 413 / 404）
)

// attemptRecord 记一次向上游发起的尝试结果（失败转移循环里逐次追加）。
type attemptRecord struct {
	channelID    string
	model        string
	success      bool
	failureClass string
	errorText    string
	passedCommit bool
}

// requestState 是单个请求的隐形接缝载体：一进 serve 就创建，随请求推进逐步填充，各阶段
// 据它冒 Event，出口（defer）据它冒 Completed 并组装抓包。字段填充责任同原网关的 RequestContext。
type requestState struct {
	reqID      string
	receivedAt time.Time
	format     model.Format
	stream     bool
	model      string
	groupID    string
	ua         string
	session    string
	attempts   []attemptRecord
	usage      *usage.Normalized
	outcome    string
	httpStatus int

	// 抓包（仅 capture 为 true 时填）：A 用户头体 + 每次尝试的 B/C（与 attempts 平行同序）+ D 标记。
	capture             bool
	reqHeaders          http.Header
	reqBody             []byte
	captures            []proxy.AttemptCapture
	strippedUsage       bool
	committedThenFailed bool
}

// serve 是四格式共用的请求处理管道：取路由上下文 → 缓冲体 → 提取 → 分组校验 → 失败转移代理。
// 不论成败，都经 defer 的 emitCompleted 在响应写完后冒一条 Completed 事件（含前置失败）。
func (e *Engine) serve(w http.ResponseWriter, r *http.Request, format model.Format) {
	cur := e.settings.Current()

	rctx, hasRoute := RouteFrom(r.Context())
	reqID := rctx.RequestID
	if reqID == "" {
		reqID = idgen.NewRequestID()
	}
	st := &requestState{
		reqID:      reqID,
		receivedAt: e.now(),
		format:     format,
		ua:         r.UserAgent(),
		groupID:    rctx.GroupID,
		session:    rctx.SessionID,
	}
	defer e.emitCompleted(st) // 出口：响应写完后才跑（时序铁律），冒 Completed + 组装抓包

	// 是否抓包：总开关开 + 有订阅者（无人订阅则采集纯属浪费）。开启才采集 A 头体与每次尝试的 B/C。
	st.capture = cur.CaptureEnabled && e.hasSubscribers()
	if st.capture {
		st.reqHeaders = r.Header.Clone() // A 头：读 body 前先拿，使前置失败也留 headers
	}

	// fail-loud：使用方未经 WithRoute 注入路由上下文（或缺 GroupID）——这是接线错误，明确回报。
	if !hasRoute || rctx.GroupID == "" {
		e.reject(w, st, format, http.StatusUnauthorized, aierr.Unauthorized,
			"缺少路由上下文：请在中间件里用 optaris.WithRoute 注入 RouteContext{GroupID}")
		return
	}

	// 1. 缓冲请求体（可重放，超限 413）。
	body, err := readBuffered(r.Body, cur.MaxRequestBodyBytes)
	if errors.Is(err, errBodyTooLarge) {
		e.reject(w, st, format, http.StatusRequestEntityTooLarge, aierr.InvalidArgument, "请求体超过缓冲上限")
		return
	}
	if err != nil {
		e.reject(w, st, format, http.StatusBadRequest, aierr.InvalidArgument, "读取请求体失败")
		return
	}
	if st.capture {
		st.reqBody = body // A 体：读成功后存
	}

	// 2. 提取 model / 是否流式。Gemini 不支持的 method → 404。
	modelName, stream, err := extract(r, format, body)
	if errors.Is(err, errGeminiUnsupportedMethod) {
		e.reject(w, st, format, http.StatusNotFound, aierr.NotFound,
			"不支持的 Gemini method（仅支持 generateContent / streamGenerateContent）")
		return
	}
	st.model, st.stream = modelName, stream

	// 会话标识：优先用使用方注入的；否则用可选 hook；再否则用引擎内置的按格式提取。
	if st.session == "" {
		if e.hooks.ExtractSession != nil {
			st.session = e.hooks.ExtractSession(format, r, body)
		} else {
			st.session = extractSession(r, format, body)
		}
	}

	e.emitReceived(st) // Received：model/stream/session 已知

	// 3. 分组校验：路由上下文指定的分组必须存在于当前快照。
	snap := e.cache.Current()
	if _, ok := snap.Group(rctx.GroupID); !ok {
		e.reject(w, st, format, http.StatusBadRequest, aierr.InvalidArgument, "路由上下文指定的分组不存在")
		return
	}

	// 4. 失败转移编排：选上游 → 同一上游最多 N+1 次尝试 → 全败则冷却该 (渠道,模型) 并换下一个
	//    上游 → T3 软超时只在换上游边界检查 → 全部失败/超时返回聚合 502。提交后失败由代理在
	//    已提交的流上终止、不进本循环。
	failed := map[string]bool{}

	ch, err := e.selectNext(snap, rctx.GroupID, modelName, st.session, stream, cur, failed)
	if errors.Is(err, router.ErrNoCandidates) {
		e.reject(w, st, format, http.StatusBadRequest, aierr.InvalidArgument, "分组内没有支持该模型的可用渠道")
		return
	}

	n := cur.ResolveN(st.ua)
	deadline := e.now().Add(time.Duration(cur.T3FailoverTimeout))

	for {
		var res proxy.AttemptResult
		done := false
		for i := 0; i <= n; i++ {
			idx := i
			e.emitAttemptStart(st, ch, idx)
			res = proxy.Attempt(r.Context(), w, proxy.Input{
				Channel:      ch,
				Format:       format,
				Stream:       stream,
				Model:        modelName,
				Body:         body,
				Original:     r,
				Settings:     cur,
				Window:       e.window,
				Capture:      st.capture,
				ReqID:        st.reqID,
				OnCommitted:  func() { e.emitCommitted(st, ch, idx) },
				OnFirstToken: func(ms int64) { e.emitFirstToken(st, ch, idx, ms) },
			})
			st.attempts = append(st.attempts, attemptRecord{
				channelID:    ch.ID,
				model:        modelName,
				success:      res.Success,
				failureClass: res.FailClass,
				errorText:    res.RawErr,
				passedCommit: res.Committed,
			})
			if st.capture && res.Capture != nil {
				st.captures = append(st.captures, *res.Capture) // 与 attempts 平行同序
				if res.StrippedUsage {
					st.strippedUsage = true
				}
			}
			e.emitAttemptEnd(st, ch, idx, res)
			if res.ClientCanceled || res.Success || res.Committed {
				done = true // 终态：断连 / 成功 / 已提交（提交后失败不再重试换上游）
				break
			}
			// 提交前失败 → 继续内层重试
		}
		if done {
			switch {
			case res.ClientCanceled:
				st.outcome, st.httpStatus = outcomeClientCanceled, 499
			case res.Success:
				st.outcome, st.httpStatus = outcomeSuccess, http.StatusOK
				st.usage = res.Usage
				// 会话亲和：只在干净成功时把会话粘到本次成功的渠道并续期 TTL。
				if cur.SessionAffinityEnabled && st.session != "" {
					e.affinity.Bind(rctx.GroupID, st.session, ch.ID, time.Duration(cur.SessionAffinityTTL))
				}
			default:
				// res.Committed && !Success：提交后中途失败，流内错误已由代理写出、200 无法再改。
				st.outcome, st.httpStatus = outcomeFailed, http.StatusOK
				st.committedThenFailed = true
			}
			return
		}

		// 内层 N+1 次全为提交前失败 → 冷却该 (渠道,模型)，渠道并入 failed。
		e.cooldown.Set(ch.ID, modelName, e.now().Add(time.Duration(cur.Cooldown)))
		failed[ch.ID] = true
		e.emitFailover(st, ch)

		// 换上游边界检查 T3（软上限：只在此比较 now >= deadline，不打断内层重试）。
		if !e.now().Before(deadline) {
			st.outcome, st.httpStatus = outcomeFailed, http.StatusBadGateway
			writeFailover502(w, format, st.reqID, true /* timedOut */, st.attempts)
			return
		}

		next, err := e.selectNext(snap, rctx.GroupID, modelName, st.session, stream, cur, failed)
		if errors.Is(err, router.ErrNoCandidates) {
			st.outcome, st.httpStatus = outcomeFailed, http.StatusBadGateway
			writeFailover502(w, format, st.reqID, false /* exhausted */, st.attempts)
			return
		}
		ch = next
	}
}

// selectNext 选下一个上游：排除已失败渠道与冷却中的 (渠道,模型)；若仅排除失败渠道后仍有
// 候选、但都在冷却中，则清除这些 (渠道,模型) 的冷却再选。真正无候选 → ErrNoCandidates。
// 会话亲和（session 非空且开关开）作为旁路短路：候选集算好后若账本绑定的渠道仍在候选集内，
// 直接复用它（跳过打分）。
func (e *Engine) selectNext(snap *cache.Snapshot, groupID, modelName, session string,
	stream bool, cur settings.Settings, failed map[string]bool) (*model.Channel, error) {

	cooledOrFailed := func(chID, m string) bool { return failed[chID] || e.cooldown.Cooled(chID, m) }
	cands := router.Candidates(snap, groupID, modelName, cooledOrFailed)
	if len(cands) == 0 {
		failedOnly := func(chID, m string) bool { return failed[chID] }
		cands = router.Candidates(snap, groupID, modelName, failedOnly)
		if len(cands) == 0 {
			return nil, router.ErrNoCandidates
		}
		for _, c := range cands { // 这些都在冷却 → 清除，给一次重新探测机会
			e.cooldown.Clear(c.ID, modelName)
		}
	}
	if cur.SessionAffinityEnabled && session != "" {
		if chID, ok := e.affinity.Lookup(groupID, session); ok {
			for _, c := range cands {
				if c.ID == chID {
					return c, nil // 命中亲和：复用上次成功渠道，跳过 Score/Select
				}
			}
		}
	}
	scored := router.Score(cands, modelName, e.window, cur.Weights, stream)
	return router.Select(scored, cur.ScoreEpsilon, rand.IntN)
}

// writeFailover502 写「提交前全部失败」的 502：区分整体超时（T3）与全部上游失败，message 附
// 全部尝试过的上游错误。写信封前先注入 X-Optaris-Request-Id。
func writeFailover502(w http.ResponseWriter, format model.Format, reqID string, timedOut bool, attempts []attemptRecord) {
	var b strings.Builder
	if timedOut {
		b.WriteString("失败转移整体超时（T3）；已尝试的上游均失败")
	} else {
		b.WriteString("全部上游均失败")
	}
	b.WriteString("：")
	for i, a := range attempts {
		if i > 0 {
			b.WriteString("；")
		}
		fmt.Fprintf(&b, "[%s/%s] %s: %s", a.channelID, a.model, a.failureClass, a.errorText)
	}
	w.Header().Set(proxy.HeaderRequestID, reqID)
	aierr.Write(w, format, http.StatusBadGateway, aierr.Upstream, b.String())
}

// reject 收口一条前置失败：填 outcome=rejected + httpStatus，再用对应格式的错误信封写出。
// Completed 事件随后经 serve 的 defer 出口冒出。写信封前先注入 X-Optaris-Request-Id。
func (e *Engine) reject(w http.ResponseWriter, st *requestState, format model.Format, httpStatus int, kind aierr.Kind, message string) {
	st.outcome = outcomeRejected
	st.httpStatus = httpStatus
	w.Header().Set(proxy.HeaderRequestID, st.reqID)
	aierr.Write(w, format, httpStatus, kind, message)
}

// readBuffered 把请求体完整读入缓冲，用 io.LimitReader 限到 limit+1 字节：读到超过 limit
// 即判定超限（errBodyTooLarge）。完整缓冲供转发重放。
func readBuffered(r io.Reader, limit int64) ([]byte, error) {
	buf, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(buf)) > limit {
		return nil, errBodyTooLarge
	}
	return buf, nil
}
