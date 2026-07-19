package proxy

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/usage"
)

// attemptNonStream handles a non-streaming attempt: wait for the full body (response timeout +
// LimitReader capped at the non-streaming response body limit) → parse and validate against the
// "expected success structure" → only pass through to the user if validation passes. Non-streaming
// outputs nothing to the user before it has the full body, so it is always safe to retry
// (Committed is always false).
func attemptNonStream(ctx context.Context, w http.ResponseWriter, in Input) (res AttemptResult) {
	// Capture (only when in.Capture is on): named return value + defer to close over all return paths.
	var ac *AttemptCapture
	if in.Capture {
		ac = &AttemptCapture{}
		defer func() { res.Capture = ac }()
	}

	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	req, err := buildUpstreamRequest(reqCtx, in, in.Body)
	if err != nil {
		res.FailClass, res.RawErr = failTransport, trunc(err.Error())
		return res
	}
	if ac != nil {
		ac.UpstreamURL = req.URL.String()
		ac.ReqHeaders = req.Header.Clone()
		ac.ReqBody = in.Body
		if in.OnUpstreamRequest != nil {
			in.OnUpstreamRequest(ac) // surface B (request sent upstream) before awaiting the response
		}
	}

	// Arm NonStreamTimeout before issuing the request so it covers the full "request sent → full body
	// read" interval — including the wait for response headers inside Do, which the old code left
	// unbounded. The same timer is reused by the body-read select below (a single continuous budget).
	nst := time.NewTimer(time.Duration(in.Settings.NonStreamTimeout))
	defer nst.Stop()

	resp, timedOut, canceled, derr := issueRequest(ctx, cancel, req, nst)
	switch {
	case canceled:
		res.ClientCanceled = true
		return res
	case timedOut:
		res.FailClass, res.RawErr = failNonStreamTO, "non-streaming response timed out"
		return res
	case derr != nil:
		res.FailClass, res.RawErr = failTransport, trunc(derr.Error())
		return res
	}
	defer resp.Body.Close()
	if ac != nil {
		ac.RespStatus = resp.StatusCode
		ac.RespHeaders = resp.Header.Clone()
	}

	if resp.StatusCode != http.StatusOK {
		if ac != nil {
			// Capture: read the full error body (truncated by the response limit); RawErr still capped at
			// 2KB.
			b, _ := io.ReadAll(io.LimitReader(resp.Body, in.Settings.MaxResponseBodyBytes+1))
			if int64(len(b)) > in.Settings.MaxResponseBodyBytes {
				b = b[:in.Settings.MaxResponseBodyBytes]
				ac.RespBodyTruncated = true
			}
			ac.RespBody = b
			res.FailClass, res.RawErr = failStatus, snippet(b)
		} else {
			res.FailClass, res.RawErr = failStatus, readErrSnippet(resp.Body)
		}
		return res
	}

	// Must use LimitReader capped at limit+1: reading past the limit means failure (avoids a huge
	// response blowing up memory). This differs from the 413 for an oversized request body — 413
	// rejects the user's request; here it's an abnormal upstream response, counted as an upstream
	// failure toward the success rate, retryable / switchable to another upstream.
	limit := in.Settings.MaxResponseBodyBytes
	type readRes struct {
		body []byte
		err  error
	}
	done := make(chan readRes, 1) // buffered 1: after an early return on timeout/cancel the goroutine can still finish sending and exit without leaking
	go func() {
		b, rerr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		done <- readRes{body: b, err: rerr}
	}()

	select {
	case <-ctx.Done():
		res.ClientCanceled = true
		return res
	case <-nst.C:
		res.FailClass, res.RawErr = failNonStreamTO, "non-streaming response timed out"
		return res
	case rr := <-done:
		if rr.err != nil {
			if ctx.Err() != nil {
				res.ClientCanceled = true
				return res
			}
			res.FailClass, res.RawErr = failTransport, trunc(rr.err.Error())
			return res
		}
		if int64(len(rr.body)) > limit {
			res.FailClass, res.RawErr = failOversize, "upstream response body exceeds the non-streaming limit"
			return res
		}
		if ac != nil {
			ac.RespBody = rr.body // full response body (recorded for both success and bad_body, to aid troubleshooting)
		}
		if !validateNonStream(in.Format, rr.body) {
			res.FailClass, res.RawErr = failBadBody, snippet(rr.body)
			return res
		}
		// Normalized usage taken from the top level of the full body (non-streaming produces no
		// first-token / output-speed sample).
		res.Usage = usage.ExtractNonStream(in.Format, rr.body)
		// Validation passed → pass through. Don't set Content-Length manually (we hold decompressed
		// plaintext; leave it to net/http to decide).
		copyRespHeaders(w, resp, in.ReqID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rr.body)
		res.Success = true
		return res
	}
}
