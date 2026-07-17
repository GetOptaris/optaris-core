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

// errBodyTooLarge is the sentinel for a request body exceeding the buffer limit (returned by
// readBuffered).
var errBodyTooLarge = errors.New("optaris: request body exceeds buffer limit")

// A request's final destination (written into the Completed event's Outcome).
const (
	outcomeSuccess        = "success"         // completed normally
	outcomeFailed         = "failed"          // all upstreams failed / timed out / failed after committing
	outcomeClientCanceled = "client_canceled" // client disconnected
	outcomeRejected       = "rejected"        // pre-flight failure (missing route context / 400 / 413 / 404)
)

// attemptRecord records the result of one attempt made against an upstream (appended one by one in
// the failover loop).
type attemptRecord struct {
	channelID    string
	model        string
	success      bool
	failureClass string
	errorText    string
	passedCommit bool
}

// requestState is the invisible seam carrier for a single request: created as soon as serve is
// entered, filled in gradually as the request progresses; each stage fires its Event from it, and
// the exit (defer) fires Completed and assembles the capture from it. Field-filling responsibility
// mirrors the original gateway's RequestContext.
type requestState struct {
	reqID      string
	receivedAt time.Time
	format     model.Format
	stream     bool
	model      string
	groupID    string
	ua         string
	clientType string
	session    string
	attempts   []attemptRecord
	usage      *usage.Normalized
	outcome    string
	httpStatus int

	// Channel that served (or last attempted) this request, recorded on every attempt so the
	// Completed summary can report it. On success it is the winning upstream; on all-failed it is
	// the last one tried; on a pre-flight rejection it stays empty (no channel was ever chosen).
	channelID   string
	channelName string

	// Capture (filled only when capture is true): A user headers+body + each attempt's B/C (parallel
	// and in the same order as attempts) + D markers.
	capture             bool
	reqHeaders          http.Header
	reqBody             []byte
	captures            []proxy.AttemptCapture
	strippedUsage       bool
	committedThenFailed bool

	// pendingCapture holds the in-flight attempt's B (gateway→upstream request) — set once the request
	// is sent upstream, before its response arrives, and cleared as soon as the attempt returns (its
	// full B/C then lives in captures). Only the live snapshot reads it; the final capture is built
	// purely from captures. pendingChannelID/pendingModel label that in-flight attempt.
	pendingCapture   *proxy.AttemptCapture
	pendingChannelID string
	pendingModel     string
}

// serve is the request-handling pipeline shared by all four formats: read route context → buffer
// body → extract → group validation → failover proxy. Regardless of success or failure, the
// deferred emitCompleted fires one Completed event after the response is written (including
// pre-flight rejections).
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
	st.clientType = cur.ClassifyClient(st.ua) // client identity from the UA, used to filter channels that restrict their client allowlist
	defer e.emitCompleted(st)                 // exit: runs only after the response is written (an ironclad ordering rule), fires Completed + assembles the capture

	// Whether to capture: master switch on + there are subscribers (with no subscribers, capturing is
	// pure waste). Only when enabled does it capture the A headers+body and each attempt's B/C.
	st.capture = cur.CaptureEnabled && e.hasSubscribers()
	if st.capture {
		st.reqHeaders = r.Header.Clone() // A headers: grab before reading the body, so pre-flight failures still keep headers
	}

	// fail-loud: the consumer did not inject route context via WithRoute (or GroupID is missing) —
	// this is a wiring bug, reported explicitly.
	if !hasRoute || rctx.GroupID == "" {
		e.reject(w, st, format, http.StatusUnauthorized, aierr.Unauthorized,
			"missing route context: inject RouteContext{GroupID} via optaris.WithRoute in your middleware")
		return
	}

	// 1. Buffer the request body (replayable, over-limit 413).
	body, err := readBuffered(r.Body, cur.MaxRequestBodyBytes)
	if errors.Is(err, errBodyTooLarge) {
		e.reject(w, st, format, http.StatusRequestEntityTooLarge, aierr.InvalidArgument, "request body exceeds buffer limit")
		return
	}
	if err != nil {
		e.reject(w, st, format, http.StatusBadRequest, aierr.InvalidArgument, "failed to read request body")
		return
	}
	if st.capture {
		st.reqBody = body // A body: store after reading succeeds
	}

	// 2. Extract model / streaming flag. A Gemini method that is unsupported → 404.
	modelName, stream, err := extract(r, format, body)
	if errors.Is(err, errGeminiUnsupportedMethod) {
		e.reject(w, st, format, http.StatusNotFound, aierr.NotFound,
			"unsupported Gemini method (only generateContent / streamGenerateContent are supported)")
		return
	}
	st.model, st.stream = modelName, stream

	// Session identifier: prefer the consumer-injected one; otherwise the optional hook; otherwise the
	// engine's built-in per-format extraction.
	if st.session == "" {
		if e.hooks.ExtractSession != nil {
			st.session = e.hooks.ExtractSession(format, r, body)
		} else {
			st.session = extractSession(r, format, body)
		}
	}

	e.emitReceived(st) // Received: model/stream/session known

	// 3. Group validation: the group specified by the route context must exist in the current
	//    snapshot.
	snap := e.cache.Current()
	if _, ok := snap.Group(rctx.GroupID); !ok {
		e.reject(w, st, format, http.StatusBadRequest, aierr.InvalidArgument, "the group specified by the route context does not exist")
		return
	}

	// 4. Failover orchestration: select an upstream → up to N+1 attempts on the same upstream → all
	//    failed → cool down that (channel, model) and switch to the next → the T3 soft timeout is only
	//    checked at upstream-switch boundaries → all failed/timed out returns an aggregated 502.
	//    Failure after committing is terminated by the proxy on the already-committed stream and does
	//    not enter this loop.
	failed := map[string]bool{}

	ch, err := e.selectNext(snap, rctx.GroupID, modelName, st.clientType, st.session, stream, cur, failed)
	if errors.Is(err, router.ErrNoCandidates) {
		e.reject(w, st, format, http.StatusBadRequest, aierr.InvalidArgument, "no available channel in the group can serve this request")
		return
	}

	n := cur.ResolveN(st.ua)
	deadline := e.now().Add(time.Duration(cur.T3FailoverTimeout))

	for {
		var res proxy.AttemptResult
		done := false
		for i := 0; i <= n; i++ {
			idx := i
			st.channelID, st.channelName = ch.ID, ch.Name // record the channel served/last-attempted for the Completed summary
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
				OnUpstreamRequest: func(b *proxy.AttemptCapture) {
					// Copy the B fields now: the proxy fills the response into this same struct
					// afterward, and the store marshals asynchronously, so it must not hold the live pointer.
					st.pendingCapture = &proxy.AttemptCapture{UpstreamURL: b.UpstreamURL, ReqHeaders: b.ReqHeaders, ReqBody: b.ReqBody}
					st.pendingChannelID, st.pendingModel = ch.ID, modelName
					e.emitUpstreamRequest(st, ch, idx)
				},
			})
			st.pendingCapture = nil // attempt returned; its full B/C now comes from res.Capture below
			st.attempts = append(st.attempts, attemptRecord{
				channelID:    ch.ID,
				model:        modelName,
				success:      res.Success,
				failureClass: res.FailClass,
				errorText:    res.RawErr,
				passedCommit: res.Committed,
			})
			if st.capture && res.Capture != nil {
				st.captures = append(st.captures, *res.Capture) // parallel and in the same order as attempts
				if res.StrippedUsage {
					st.strippedUsage = true
				}
			}
			e.emitAttemptEnd(st, ch, idx, res)
			if res.ClientCanceled || res.Success || res.Committed {
				done = true // terminal state: disconnected / success / committed (no more retries or upstream switches after committing)
				break
			}
			// pre-commit failure → continue the inner retry
		}
		if done {
			switch {
			case res.ClientCanceled:
				st.outcome, st.httpStatus = outcomeClientCanceled, 499
			case res.Success:
				st.outcome, st.httpStatus = outcomeSuccess, http.StatusOK
				st.usage = res.Usage
				// Session affinity: only on a clean success, stick the session to the channel that just
				// succeeded and renew the TTL.
				if cur.SessionAffinityEnabled && st.session != "" {
					e.affinity.Bind(rctx.GroupID, st.session, ch.ID, time.Duration(cur.SessionAffinityTTL))
				}
			default:
				// res.Committed && !Success: failed mid-way after committing; the in-stream error was already
				// written by the proxy and the 200 can no longer be changed.
				st.outcome, st.httpStatus = outcomeFailed, http.StatusOK
				st.committedThenFailed = true
			}
			return
		}

		// All N+1 inner attempts were pre-commit failures → cool down that (channel, model), and fold the
		// channel into failed.
		e.cooldown.Set(ch.ID, modelName, e.now().Add(time.Duration(cur.Cooldown)))
		failed[ch.ID] = true
		e.emitFailover(st, ch)

		// Upstream-switch boundary check for T3 (soft cap: only compares now >= deadline here, never
		// interrupts the inner retry).
		if !e.now().Before(deadline) {
			st.outcome, st.httpStatus = outcomeFailed, http.StatusBadGateway
			writeFailover502(w, format, st.reqID, true /* timedOut */, st.attempts)
			return
		}

		next, err := e.selectNext(snap, rctx.GroupID, modelName, st.clientType, st.session, stream, cur, failed)
		if errors.Is(err, router.ErrNoCandidates) {
			st.outcome, st.httpStatus = outcomeFailed, http.StatusBadGateway
			writeFailover502(w, format, st.reqID, false /* exhausted */, st.attempts)
			return
		}
		ch = next
	}
}

// selectNext picks the next upstream: it excludes already-failed channels and cooled (channel,
// model) pairs; if excluding only failed channels still leaves candidates but they're all in
// cooldown, it clears the cooldown on those (channel, model) pairs and reselects. Truly no
// candidates → ErrNoCandidates. Session affinity (session non-empty and the toggle on) acts as a
// side-path short-circuit: once the candidate set is computed, if the channel bound in the ledger
// is still in the candidate set, reuse it directly (skipping scoring).
func (e *Engine) selectNext(snap *cache.Snapshot, groupID, modelName, clientType, session string,
	stream bool, cur settings.Settings, failed map[string]bool) (*model.Channel, error) {

	cooledOrFailed := func(chID, m string) bool { return failed[chID] || e.cooldown.Cooled(chID, m) }
	cands := router.Candidates(snap, groupID, modelName, clientType, cooledOrFailed)
	if len(cands) == 0 {
		failedOnly := func(chID, m string) bool { return failed[chID] }
		cands = router.Candidates(snap, groupID, modelName, clientType, failedOnly)
		if len(cands) == 0 {
			return nil, router.ErrNoCandidates
		}
		for _, c := range cands { // these are all in cooldown → clear it, giving one more chance to probe
			e.cooldown.Clear(c.ID, modelName)
		}
	}
	if cur.SessionAffinityEnabled && session != "" {
		if chID, ok := e.affinity.Lookup(groupID, session); ok {
			for _, c := range cands {
				if c.ID == chID {
					return c, nil // affinity hit: reuse the last successful channel, skip Score/Select
				}
			}
		}
	}
	scored := router.Score(cands, modelName, e.window, cur.Weights, stream)
	return router.Select(scored, cur.ScoreEpsilon, rand.IntN)
}

// writeFailover502 writes the "all failed before commit" 502: it distinguishes overall timeout (T3)
// from all-upstreams- failed, with the message attaching every attempted upstream's error. It
// injects X-Optaris-Request-Id before writing the envelope.
func writeFailover502(w http.ResponseWriter, format model.Format, reqID string, timedOut bool, attempts []attemptRecord) {
	var b strings.Builder
	if timedOut {
		b.WriteString("failover overall timeout (T3); all attempted upstreams failed")
	} else {
		b.WriteString("all upstreams failed")
	}
	b.WriteString(": ")
	for i, a := range attempts {
		if i > 0 {
			b.WriteString("; ")
		}
		fmt.Fprintf(&b, "[%s/%s] %s: %s", a.channelID, a.model, a.failureClass, a.errorText)
	}
	w.Header().Set(proxy.HeaderRequestID, reqID)
	aierr.Write(w, format, http.StatusBadGateway, aierr.Upstream, b.String())
}

// reject finalizes a pre-flight failure: it sets outcome=rejected + httpStatus, then writes it out
// with the error envelope of the corresponding format. The Completed event is then emitted via
// serve's defer exit. It injects X-Optaris-Request-Id before writing the envelope.
func (e *Engine) reject(w http.ResponseWriter, st *requestState, format model.Format, httpStatus int, kind aierr.Kind, message string) {
	st.outcome = outcomeRejected
	st.httpStatus = httpStatus
	w.Header().Set(proxy.HeaderRequestID, st.reqID)
	aierr.Write(w, format, httpStatus, kind, message)
}

// readBuffered reads the request body fully into a buffer, capping it at limit+1 bytes with
// io.LimitReader: reading more than limit means it exceeds the buffer limit (errBodyTooLarge). The
// full buffer allows forwarding to be replayed.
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
