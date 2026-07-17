package optaris

import (
	"github.com/getoptaris/optaris-core/internal/proxy"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// hasSubscribers reports whether there are any OnEvent subscribers. Capture uses this to decide
// whether to arm (no subscribers means no capture).
func (e *Engine) hasSubscribers() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.subs) > 0
}

// emit dispatches one Event synchronously to all subscribers, recovering panics one by one — a bad
// subscriber shouldn't drag the request down. Subscribers should stay non-blocking (to persist,
// enqueue and return immediately).
func (e *Engine) emit(ev Event) {
	e.mu.RLock()
	subs := e.subs // copy the slice header; OnEvent's append happens under the write lock, so we read a consistent view here
	e.mu.RUnlock()
	for _, fn := range subs {
		func() {
			defer func() { _ = recover() }()
			fn(ev)
		}()
	}
}

// base fills one stage's Event with the request-level common fields.
func (st *requestState) base(phase Phase, ev *Engine) Event {
	return Event{
		Phase:      phase,
		At:         ev.now(),
		ReqID:      st.reqID,
		GroupID:    st.groupID,
		SessionID:  st.session,
		ClientType: st.clientType,
		Model:      st.model,
		Stream:     st.stream,
	}
}

// upstreamsTried counts the distinct upstream channels attempted (retries against the same channel
// are not double-counted). 0 when no channel was ever attempted (pre-flight rejection).
func (st *requestState) upstreamsTried() int {
	seen := map[string]struct{}{}
	for _, a := range st.attempts {
		if a.channelID != "" {
			seen[a.channelID] = struct{}{}
		}
	}
	return len(seen)
}

func (e *Engine) emitReceived(st *requestState) {
	ev := st.base(PhaseReceived, e)
	if st.capture {
		ev.Capture = e.buildLiveCapture(st) // A is known now — surface it live
	}
	e.emit(ev)
}

func (e *Engine) emitAttemptStart(st *requestState, ch *model.Channel, attempt int) {
	ev := st.base(PhaseAttemptStart, e)
	ev.ChannelID, ev.ChannelName, ev.Attempt = ch.ID, ch.Name, attempt
	e.emit(ev)
}

// emitUpstreamRequest fires when the gateway→upstream request (B) has been sent but its response
// isn't in yet, carrying a live snapshot that includes the in-flight B (RespStatus 0). It lets the
// control plane show "request sent upstream, awaiting response" — the prime hanging-upstream case.
func (e *Engine) emitUpstreamRequest(st *requestState, ch *model.Channel, attempt int) {
	ev := st.base(PhaseUpstreamRequest, e)
	ev.ChannelID, ev.ChannelName, ev.Attempt = ch.ID, ch.Name, attempt
	if st.capture {
		ev.Capture = e.buildLiveCapture(st)
	}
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
	if st.capture {
		ev.Capture = e.buildLiveCapture(st) // this attempt's B/C is now in st.captures — surface it live
	}
	e.emit(ev)
}

func (e *Engine) emitFailover(st *requestState, cooled *model.Channel) {
	ev := st.base(PhaseFailover, e)
	ev.ChannelID, ev.ChannelName = cooled.ID, cooled.Name
	e.emit(ev)
}

// emitCompleted is called by serve's defer (after the response is fully written), firing the
// Completed summary event and assembling the capture.
func (e *Engine) emitCompleted(st *requestState) {
	ev := st.base(PhaseCompleted, e)
	ev.ChannelID, ev.ChannelName = st.channelID, st.channelName // base() omits these; carry the served channel into the summary
	ev.Outcome = st.outcome
	ev.HTTPStatus = st.httpStatus
	ev.Usage = st.usage
	ev.UpstreamsTried = st.upstreamsTried()
	ev.Capture = e.buildCapture(st)
	e.emit(ev)
}

// buildCapture assembles the collected raw headers/bodies into the public CaptureData (headers
// redacted, body plaintext). Returns nil when capture wasn't armed, or when this request isn't
// worth recording under failed_only mode. This is the **final** capture, the one worth archiving.
func (e *Engine) buildCapture(st *requestState) *CaptureData {
	if !st.capture {
		return nil
	}
	if e.settings.Current().CaptureMode == settings.CaptureModeFailedOnly && !captureWorthRecording(st) {
		return nil
	}
	cd := &CaptureData{
		ReqHeaders:          redactHeader(st.reqHeaders), // A headers contain the user's sk-, redact
		ReqBody:             st.reqBody,
		StrippedUsage:       st.strippedUsage,
		CommittedThenFailed: st.committedThenFailed,
	}
	cd.Attempts = e.captureAttempts(st)
	return cd
}

// buildLiveCapture assembles the partial capture known so far, for the live in-progress view: A
// (client→gateway) + every finished attempt's B/C + the in-flight attempt's B (response not yet
// received, RespStatus 0). Unlike buildCapture it applies **no** failed_only filter — the live view
// always shows what is known; whether the request ends up worth archiving is decided later, at
// Completed. Headers redacted, body plaintext, exactly like buildCapture.
func (e *Engine) buildLiveCapture(st *requestState) *CaptureData {
	if !st.capture {
		return nil
	}
	cd := &CaptureData{
		ReqHeaders:          redactHeader(st.reqHeaders),
		ReqBody:             st.reqBody,
		StrippedUsage:       st.strippedUsage,
		CommittedThenFailed: st.committedThenFailed,
	}
	cd.Attempts = e.captureAttempts(st)
	if p := st.pendingCapture; p != nil {
		cd.Attempts = append(cd.Attempts, AttemptCapture{
			ChannelID:   st.pendingChannelID,
			Model:       st.pendingModel,
			UpstreamURL: redactURLKey(p.UpstreamURL),
			ReqHeaders:  redactHeader(p.ReqHeaders), // B headers contain the upstream key, redact
			ReqBody:     p.ReqBody,
			// RespStatus stays 0 → "awaiting upstream response"
		})
	}
	return cd
}

// captureAttempts maps the finished per-attempt raw captures (st.captures, parallel to st.attempts)
// into public AttemptCapture values, redacted. Shared by buildCapture and buildLiveCapture.
func (e *Engine) captureAttempts(st *requestState) []AttemptCapture {
	if len(st.captures) == 0 {
		return nil
	}
	out := make([]AttemptCapture, 0, len(st.captures))
	for i, c := range st.captures {
		ac := AttemptCapture{
			UpstreamURL:       redactURLKey(c.UpstreamURL),
			ReqHeaders:        redactHeader(c.ReqHeaders), // B request headers contain the upstream key, redact
			ReqBody:           c.ReqBody,
			RespStatus:        c.RespStatus,
			RespHeaders:       c.RespHeaders, // C response headers usually carry no secrets, not redacted
			RespBody:          c.RespBody,
			RespBodyTruncated: c.RespBodyTruncated,
		}
		if i < len(st.attempts) { // parallel to and in the same order as attempts; defensive alignment
			ac.ChannelID = st.attempts[i].channelID
			ac.Model = st.attempts[i].model
			ac.Success = st.attempts[i].success
			ac.FailureClass = st.attempts[i].failureClass
			ac.PassedCommit = st.attempts[i].passedCommit
		}
		out = append(out, ac)
	}
	return out
}

// captureWorthRecording decides whether this request is worth recording under failed_only mode:
// record if it ends non-success; or if any attempt failed (record even when it later succeeds on
// another upstream, for comparison); don't record a clean one-shot success.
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
