package optaris

import (
	"github.com/getoptaris/optaris-core/internal/proxy"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// hasSubscribers 报告是否有 OnEvent 订阅者。抓包采集据此决定是否武装（无人订阅则不采集）。
func (e *Engine) hasSubscribers() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.subs) > 0
}

// emit 把一条 Event 同步派发给所有订阅者，逐个 recover panic——一个坏订阅者不该拖垮请求。
// 订阅者应保持非阻塞（要落盘就入队后立即返回）。
func (e *Engine) emit(ev Event) {
	e.mu.RLock()
	subs := e.subs // 复制切片头；OnEvent 的 append 在写锁下进行，这里读一致视图
	e.mu.RUnlock()
	for _, fn := range subs {
		func() {
			defer func() { _ = recover() }()
			fn(ev)
		}()
	}
}

// base 用请求级公共字段填一条某阶段的 Event。
func (st *requestState) base(phase Phase, ev *Engine) Event {
	return Event{
		Phase:     phase,
		At:        ev.now(),
		ReqID:     st.reqID,
		GroupID:   st.groupID,
		SessionID: st.session,
		Model:     st.model,
		Stream:    st.stream,
	}
}

func (e *Engine) emitReceived(st *requestState) {
	e.emit(st.base(PhaseReceived, e))
}

func (e *Engine) emitAttemptStart(st *requestState, ch *model.Channel, attempt int) {
	ev := st.base(PhaseAttemptStart, e)
	ev.ChannelID, ev.ChannelName, ev.Attempt = ch.ID, ch.Name, attempt
	e.emit(ev)
}

func (e *Engine) emitFirstToken(st *requestState, ch *model.Channel, attempt int, ms int64) {
	ev := st.base(PhaseFirstToken, e)
	ev.ChannelID, ev.ChannelName, ev.Attempt = ch.ID, ch.Name, attempt
	ev.FirstTokenMs = &ms
	e.emit(ev)
}

func (e *Engine) emitCommitted(st *requestState, ch *model.Channel, attempt int) {
	ev := st.base(PhaseCommitted, e)
	ev.ChannelID, ev.ChannelName, ev.Attempt = ch.ID, ch.Name, attempt
	ev.Committed = true
	e.emit(ev)
}

func (e *Engine) emitAttemptEnd(st *requestState, ch *model.Channel, attempt int, res proxy.AttemptResult) {
	ev := st.base(PhaseAttemptEnd, e)
	ev.ChannelID, ev.ChannelName, ev.Attempt = ch.ID, ch.Name, attempt
	ev.Success = res.Success
	ev.Committed = res.Committed
	ev.FailClass = res.FailClass
	ev.ErrText = res.RawErr
	ev.FirstTokenMs = res.FirstTokenMs
	if res.Success {
		ev.Usage = res.Usage
	}
	e.emit(ev)
}

func (e *Engine) emitFailover(st *requestState, cooled *model.Channel) {
	ev := st.base(PhaseFailover, e)
	ev.ChannelID, ev.ChannelName = cooled.ID, cooled.Name
	e.emit(ev)
}

// emitCompleted 由 serve 的 defer 调用（响应已写完后），冒 Completed 汇总事件并组装抓包。
func (e *Engine) emitCompleted(st *requestState) {
	ev := st.base(PhaseCompleted, e)
	ev.Outcome = st.outcome
	ev.HTTPStatus = st.httpStatus
	ev.Usage = st.usage
	ev.Capture = e.buildCapture(st)
	e.emit(ev)
}

// buildCapture 把采集到的原始头体组装成公开的 CaptureData（头打码、body 明文）。抓包未武装、
// 或 failed_only 模式下本请求不值得记录时返回 nil。
func (e *Engine) buildCapture(st *requestState) *CaptureData {
	if !st.capture {
		return nil
	}
	if e.settings.Current().CaptureMode == settings.CaptureModeFailedOnly && !captureWorthRecording(st) {
		return nil
	}
	cd := &CaptureData{
		ReqHeaders:          redactHeader(st.reqHeaders), // A 头含用户 sk-，打码
		ReqBody:             st.reqBody,
		StrippedUsage:       st.strippedUsage,
		CommittedThenFailed: st.committedThenFailed,
	}
	for i, c := range st.captures {
		ac := AttemptCapture{
			UpstreamURL:       redactURLKey(c.UpstreamURL),
			ReqHeaders:        redactHeader(c.ReqHeaders), // B 请求头含上游 key，打码
			ReqBody:           c.ReqBody,
			RespStatus:        c.RespStatus,
			RespHeaders:       c.RespHeaders, // C 响应头一般无密钥，不打码
			RespBody:          c.RespBody,
			RespBodyTruncated: c.RespBodyTruncated,
		}
		if i < len(st.attempts) { // 与 attempts 平行、同序；防御对齐
			ac.ChannelID = st.attempts[i].channelID
			ac.Model = st.attempts[i].model
			ac.Success = st.attempts[i].success
			ac.FailureClass = st.attempts[i].failureClass
			ac.PassedCommit = st.attempts[i].passedCommit
		}
		cd.Attempts = append(cd.Attempts, ac)
	}
	return cd
}

// captureWorthRecording 判定 failed_only 模式下本请求是否值得记录：非 success 收尾记；或任一
// 尝试失败（换上游后成功也记，便于对比）记；全程一次成功不记。
func captureWorthRecording(st *requestState) bool {
	if st.outcome != outcomeSuccess {
		return true
	}
	for _, a := range st.attempts {
		if !a.success {
			return true
		}
	}
	return false
}
