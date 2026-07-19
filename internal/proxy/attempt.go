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

// Failure classification: feeds AttemptRecord.FailureClass / request events. An empty string means
// success.
const (
	failTransport         = "transport"          // sending the request / connection failed
	failStatus            = "status"             // response status not 200
	failNoStart           = "no_start"           // first non-ping event is not a start event / stream ended still without a start event
	failT1Timeout         = "t1_timeout"         // streaming, pre-commit: waiting for the start event exceeded T1
	failNonStreamTO       = "non_stream_timeout" // non-streaming: timed out waiting for the full response
	failOversize          = "oversize"           // non-streaming response body exceeds the limit
	failPreCommitOversize = "precommit_oversize" // streaming pre-commit buffer exceeds the limit (start event never sent, data too large)
	failBadBody           = "bad_body"           // non-streaming body parse / validation failed
	failStreamBroken      = "stream_broken"      // post-commit mid-stream break / missing end event / T2 idle
	failNoFlusher         = "no_flusher"         // ResponseWriter does not support http.Flusher
)

// rawErrLimit is the truncation limit for raw error text (2KB, to avoid bloating the event store).
const rawErrLimit = 2 << 10

// Input is the full set of inputs required for a single attempt.
type Input struct {
	Channel  *model.Channel    // the selected upstream channel (BaseURL / APIKey)
	Format   model.Format      // the format used by the user
	Stream   bool              // whether streaming
	Model    string            // the model forwarded upstream (verbatim, fed to stats)
	Body     []byte            // buffered request body (replayable)
	Original *http.Request     // the original user request: source of path / query / headers
	Settings settings.Settings // T1/T2/non-streaming timeout + response body limit snapshot
	Window   *stats.Window     // feeds samples
	Capture  bool              // whether to capture: only when enabled are request/response headers and bodies collected (disabled = zero extra cost on the hot path)
	ReqID    string            // this request's ID (rc.ReqID): written back as the X-Optaris-Request-Id header on a successful response

	// OnCommitted is called synchronously once when this attempt crosses the commit line (writes out
	// 200, locks in the upstream). Streaming only, may be nil. It lets the upper layer surface
	// "commit" — an instant point buried inside proxy — as a real-time observability event.
	OnCommitted func()
	// OnFirstToken is called synchronously once when the first content token arrives in streaming (ms
	// = milliseconds from attempt start to first token). Streaming only, may be nil.
	OnFirstToken func(ms int64)
	// OnUpstreamRequest is called synchronously once, right after the gateway→upstream request (B) has
	// been built and is about to be sent, before its response is awaited. Fired only when Capture is
	// on, may be nil. The passed AttemptCapture has only B populated (UpstreamURL / ReqHeaders /
	// ReqBody; RespStatus is still 0); it lets the upper layer surface the in-flight upstream request
	// in the live "in progress" view. The callee must copy any fields it retains — the proxy keeps
	// mutating this same struct (filling the response) after the call returns.
	OnUpstreamRequest func(b *AttemptCapture)
}

// AttemptResult is the result of a single-upstream attempt, used by failover orchestration, usage /
// output-speed extraction, and event recording.
type AttemptResult struct {
	Committed      bool              // whether the commit line was crossed (streaming received a start event; always false for non-streaming)
	Success        bool              // crossed the commit line and finished fully and normally
	ClientCanceled bool              // caused by the user disconnecting (not counted as an upstream failure, no cooldown, no sample fed)
	FailClass      string            // failure classification (empty on success)
	RawErr         string            // raw error text, truncated to ≤2KB
	FirstTokenMs   *int64            // first-token timing (ms), streaming only and only once the first content event is received
	FirstContentAt time.Time         // arrival time of the first content-bearing event (for computing output speed)
	LastContentAt  time.Time         // arrival time of the last content-bearing event (for computing output speed)
	Usage          *usage.Normalized // normalized usage (filled only on success): supplies the output-speed sample / writes events
	Capture        *AttemptCapture   // capture data (non-nil only when in.Capture is enabled): B request + C response raw headers/body
	StrippedUsage  bool              // whether the usage chunk injected for stats was stripped (marker D: the final response body has one fewer usage chunk than the upstream response)
}

// AttemptCapture is the raw capture data of a single attempt (non-nil only when in.Capture is
// enabled): B (the request headers/body sent upstream) + C (the upstream response headers/body).
// Headers are **raw and unredacted** (they contain the upstream's real key) — redaction is done
// uniformly at the aiapi egress, proxy is only responsible for collecting. RespBody is taken from
// the upstream's raw bytes (before usageStripWriter strips anything), which is exactly what C
// needs.
type AttemptCapture struct {
	UpstreamURL       string      // the actual upstream URL requested (with query; key unredacted)
	ReqHeaders        http.Header // request headers sent upstream (raw, with the rewritten auth field)
	ReqBody           []byte      // request body sent upstream (the forwarding body)
	RespStatus        int         // upstream response status code (0 means no response was obtained, e.g. a connection failure)
	RespHeaders       http.Header // upstream response headers
	RespBody          []byte      // upstream response body (complete, including failure responses; truncated if it exceeds the limit after a streaming commit)
	RespBodyTruncated bool        // whether RespBody was truncated for exceeding MaxResponseBodyBytes
}

// Attempt performs a single pure-forwarding attempt against one upstream. Streaming follows "buffer
// until the start event (T1) → commit → receive-and-flush (T2, filtering pings) → normal finish on
// the end event"; non-streaming follows "wait for the full body (response timeout, LimitReader caps
// the size) → parse and validate". On a mid-stream failure after commit, a format-specific
// in-stream error is written on the already-committed stream and it is terminated. When the attempt
// ends it feeds one stats sample on its own (except on client disconnect).
//
// ctx should be the user request's r.Context(): when the client disconnects it is canceled, the
// upstream request is canceled with it and the connection is released, so no more tokens are burned
// for nothing; ctx.Err() distinguishes "user actively disconnected" from "upstream failure".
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

// recordSample feeds this attempt into the stats window. Client disconnects are not counted (no
// sample, no cooldown). Success rate + first token are always fed; the output-speed sample supplies
// OutputTokens/DurationMs only when "streaming + has usage and output>0 + the time gap between the
// first and last content events >0". Non-streaming / missing usage / gap≤0 supplies nothing —
// Window.Record has the same guard internally on the speed terms; checking it early here avoids
// pointlessly taking addresses.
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

// readErrSnippet reads the first ≤2KB of a (non-200, etc.) response body as raw error text.
func readErrSnippet(body io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(body, rawErrLimit))
	return string(b)
}

// trunc truncates a string to ≤2KB.
func trunc(s string) string {
	if len(s) > rawErrLimit {
		return s[:rawErrLimit]
	}
	return s
}

// snippet truncates a byte slice to a ≤2KB string.
func snippet(b []byte) string {
	if len(b) > rawErrLimit {
		b = b[:rawErrLimit]
	}
	return string(b)
}

// resetTimer safely resets a timer that may have already fired: Stop first, drain the stale value
// from the channel if it already fired, then Reset.
func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// doResult is the single value the request goroutine hands back to issueRequest.
type doResult struct {
	resp *http.Response
	err  error
}

// issueRequest sends req and waits for the upstream response headers, bounded by timer t and the
// caller's parent ctx. Crucially, t is armed by the caller *before* this call and REUSED for the
// caller's next phase (streaming: the first-event wait; non-streaming: the body read), so a single
// continuous budget spans "request sent → response headers → first event / full body". This is what
// closes the coverage gap: sharedClient.Do blocks until the response headers arrive, so arming the
// timeout only after Do returns (as the old code did) left the header-wait phase bounded by nothing
// but the transport's dial/TLS timeouts — a stall after connect but before headers hung forever.
//
// ctx is the parent (user) request context, watched only to detect a client disconnect — never our
// own timeout-cancel, which is why we watch ctx and not the reqCtx child. On abandonment (timeout or
// disconnect) it cancels the in-flight request and closes any response body that raced through, so
// no goroutine or connection leaks. Exactly one outcome is set: resp != nil (success), timedOut,
// canceled, or err != nil (transport error).
func issueRequest(ctx context.Context, cancel context.CancelFunc, req *http.Request, t *time.Timer) (resp *http.Response, timedOut, canceled bool, err error) {
	doCh := make(chan doResult, 1) // buffered: the goroutine sends exactly once and never blocks, even after we abandon it
	go func() { r, e := sharedClient.Do(req); doCh <- doResult{r, e} }()
	select {
	case <-ctx.Done():
		// Client disconnected: cancel the upstream request and drain the goroutine so it can't leak a
		// connection (Do returns promptly once the request ctx is canceled).
		cancel()
		if dr := <-doCh; dr.resp != nil {
			dr.resp.Body.Close()
		}
		return nil, false, true, nil
	case <-t.C:
		cancel()
		if dr := <-doCh; dr.resp != nil {
			dr.resp.Body.Close()
		}
		return nil, true, false, nil
	case dr := <-doCh:
		if dr.err != nil {
			if ctx.Err() != nil {
				// Do failed because the parent ctx (a child of which req was built with) was canceled: a
				// client disconnect, not an upstream failure.
				return nil, false, true, nil
			}
			return nil, false, false, dr.err
		}
		return dr.resp, false, false, nil
	}
}
