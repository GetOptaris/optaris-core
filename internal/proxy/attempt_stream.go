package proxy

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/internal/aierr"
	"github.com/getoptaris/optaris-core/internal/sse"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/usage"
)

// readMsg is one read result the reader goroutine sends to the main loop: data is the newly read
// raw bytes (a copy), err non-nil means the stream ended / a read error occurred (including
// io.EOF).
type readMsg struct {
	data []byte
	err  error
}

// attemptStream handles a streaming attempt: commit line + T1/T2 + verbatim forwarding + on
// post-commit failure write an in-stream error.
//
// Commit line: before the "start event" is received, bytes are buffered and not forwarded to the
// user; failures in this phase are retryable / switchable to another upstream (invisible to the
// user); receiving the start event commits (write the response header + start flushing to the user,
// lock in the upstream); after commit, a further failure is no longer retried and terminates the
// user's stream directly with an in-stream error.
func attemptStream(ctx context.Context, w http.ResponseWriter, in Input) (res AttemptResult) {
	// Capture (only when in.Capture is on): capBody accumulates the upstream's raw response bytes
	// (pre-commit buffer + all post-commit chunks, not stripped by usageStripWriter, exactly what C
	// needs), assigned to ac.RespBody via defer. capBody is appended only in the main-loop
	// goroutine, with no shared write with the reader goroutine, so there's no race.
	var ac *AttemptCapture
	var capBody []byte
	if in.Capture {
		ac = &AttemptCapture{}
		defer func() { ac.RespBody = capBody; res.Capture = ac }()
	}

	// Child ctx: on timeout / normal end, cancel() cancels the request to the upstream and unblocks
	// the reader goroutine; the parent ctx (the user's) is not canceled by us, so ctx.Err() only
	// reflects a client disconnect.
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// OpenAI Chat streaming: ensure include_usage=true for stats (computed forwarding body now, does
	// not overwrite the in.Body buffer). When the user didn't originally ask for usage (strip), the
	// outgoing stream must strip the extra usage chunk that appeared because of the injection. Other
	// formats forward body == in.Body and don't strip.
	fwdBody := in.Body
	strip := false
	if in.Format == model.FormatOpenAIChat {
		var userAsked bool
		fwdBody, userAsked = usage.InjectChatStreamIncludeUsage(in.Body)
		strip = !userAsked
	}

	req, err := buildUpstreamRequest(reqCtx, in, fwdBody)
	if err != nil {
		res.FailClass, res.RawErr = failTransport, trunc(err.Error())
		return res
	}
	// Anchor the first-token clock here, before the capture/OnUpstreamRequest work: the callback emits
	// synchronously to all subscribers, and a slow subscriber must not inflate the first-token metric
	// (it feeds routing scores, not just the live view).
	sentAt := time.Now()
	if ac != nil {
		ac.UpstreamURL = req.URL.String()
		ac.ReqHeaders = req.Header.Clone()
		ac.ReqBody = fwdBody // the body actually sent (for OpenAI Chat streaming, after injecting include_usage)
		if in.OnUpstreamRequest != nil {
			in.OnUpstreamRequest(ac) // surface B (request sent upstream) before awaiting the response
		}
	}

	// Arm T1 before issuing the request so it covers the full "request sent → first start event"
	// interval — including the wait for response headers inside Do, which the old code left unbounded.
	// The same t1 is reused by the main loop below (a single continuous deadline). Armed after the
	// OnUpstreamRequest capture callback so a slow subscriber doesn't eat the T1 budget.
	t1 := time.NewTimer(time.Duration(in.Settings.T1FirstEventTimeout))
	defer t1.Stop()

	resp, timedOut, canceled, derr := issueRequest(ctx, cancel, req, t1)
	switch {
	case canceled:
		res.ClientCanceled = true
		return res
	case timedOut:
		res.FailClass, res.RawErr = failT1Timeout, "timed out waiting for response headers"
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
			// The reader goroutine hasn't started yet, so reading resp.Body directly is safe: read the full
			// error body (truncated by the response limit).
			b, _ := io.ReadAll(io.LimitReader(resp.Body, in.Settings.MaxResponseBodyBytes+1))
			if int64(len(b)) > in.Settings.MaxResponseBodyBytes {
				b = b[:in.Settings.MaxResponseBodyBytes]
				ac.RespBodyTruncated = true
			}
			capBody = b // assigned to ac.RespBody via defer
			res.FailClass, res.RawErr = failStatus, snippet(b)
		} else {
			res.FailClass, res.RawErr = failStatus, readErrSnippet(resp.Body)
		}
		return res
	}

	// Reader goroutine: blocking-read resp.Body, copy each chunk and send it to the channel; on
	// stream end send {err}. When sending to the channel, select on reqCtx.Done() as a fallback to
	// avoid the goroutine blocking forever (leaking) after the main loop has already returned.
	msgs := make(chan readMsg)
	go func() {
		buf := make([]byte, 32*1024)
		for {
			n, rerr := resp.Body.Read(buf)
			if n > 0 {
				cp := make([]byte, n)
				copy(cp, buf[:n])
				select {
				case msgs <- readMsg{data: cp}:
				case <-reqCtx.Done():
					return
				}
			}
			if rerr != nil {
				select {
				case msgs <- readMsg{err: rerr}:
				case <-reqCtx.Done():
				}
				return
			}
		}
	}()

	flusher, hasFlusher := w.(http.Flusher)
	// Strip scenario: wrap w in a Flusher-capable stripping writer; commit / forwarding writes to w
	// all go through its filter. When Flusher is unsupported, don't wrap (commit still goes down the
	// failNoFlusher path, behavior unchanged).
	var sw *usageStripWriter
	if strip && hasFlusher {
		sw = newUsageStripWriter(w, flusher)
		w = sw
		flusher = sw
	}
	// When the stream ends after commit, flush down the last unterminated event left in the
	// stripping writer's buffer (only touch the underlying writer once committed).
	defer func() {
		if sw != nil && res.Committed {
			sw.finish()
		}
	}()

	scanner := &sse.Scanner{}
	classifier := sse.ClassifierFor(in.Format)
	state := sse.NewParseState()
	acc := usage.NewAccumulator(in.Format) // accumulate upstream usage frame by frame (taken from raw bytes, not stripped)

	var rawBuf []byte             // raw bytes buffered pre-commit (flushed out as a whole at commit)
	var t2 *time.Timer            // created only after commit: idle timer, reset by any upstream byte (incl. pings)
	var hardCap *time.Timer       // created at commit when MaxStreamDuration > 0: post-commit total-duration cap
	var hardCapC <-chan time.Time // nil until commit (stays nil when disabled); a nil channel never fires in select
	endSeen := false              // whether the end event has been seen
	// t1 was armed before the request was issued (above) and is reused here for the first-event wait.
	defer func() {
		if t2 != nil {
			t2.Stop()
		}
		if hardCap != nil {
			hardCap.Stop()
		}
	}()

	// commit performs the commit: write the response header + 200, flush out the buffered raw bytes
	// as a whole, start T2. Returns false when the ResponseWriter doesn't support Flusher (handled
	// as a 502 failure; no response header has been written before this point).
	commit := func() bool {
		if !hasFlusher {
			res.FailClass, res.RawErr = failNoFlusher, "ResponseWriter does not support http.Flusher"
			return false
		}
		copyRespHeaders(w, resp, in.ReqID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawBuf)
		flusher.Flush()
		res.Committed = true
		res.StrippedUsage = strip // commit succeeded + strip: the final response body will strip the injected usage chunk (marker D)
		t2 = time.NewTimer(time.Duration(in.Settings.T2IdleTimeout))
		if d := time.Duration(in.Settings.MaxStreamDuration); d > 0 {
			hardCap = time.NewTimer(d) // post-commit hard cap: anchored at commit, armed once, never reset
			hardCapC = hardCap.C
		}
		if in.OnCommitted != nil {
			in.OnCommitted()
		}
		return true
	}

	// classify processes a batch of frames: commit-line decision, timing, end marking. Returns true
	// when termination is decided (res already filled).
	classify := func(frames []sse.Frame, now time.Time) (done bool) {
		for _, f := range frames {
			cl := classifier.Classify(f, state)
			if cl.Ignore {
				continue // ping: doesn't participate in commit/end/usage decisions (T2 is reset at the byte level, so pings still keep the stream alive)
			}
			if cl.Usage != nil {
				acc.Add(cl.Usage) // accumulate the usage reported by the upstream (Claude merges message_start/delta)
			}
			if !res.Committed {
				if !cl.IsStart {
					res.FailClass, res.RawErr = failNoStart, "the first event is not a start event"
					return true
				}
				if !commit() {
					return true
				}
			}
			if cl.IsContent {
				res.LastContentAt = now
				if cl.IsFirstContent {
					res.FirstContentAt = now
					ms := now.Sub(sentAt).Milliseconds()
					res.FirstTokenMs = &ms
					if in.OnFirstToken != nil {
						in.OnFirstToken(ms)
					}
				}
			}
			if cl.IsEnd {
				endSeen = true
			}
		}
		return false
	}

	for {
		// Pre-commit use T1 (a single deadline, not reset per chunk); post-commit use T2 (reset by any
		// upstream byte, incl. pings — see the reset in the msgs case below).
		timeoutC := t1.C
		if res.Committed {
			timeoutC = t2.C
		}
		select {
		case <-ctx.Done():
			res.ClientCanceled = true
			return res
		case <-timeoutC:
			if res.Committed {
				aierr.WriteStream(w, in.Format, "upstream stream idle timeout")
				res.FailClass, res.RawErr = failStreamBroken, "T2 idle timeout"
				return res
			}
			res.FailClass, res.RawErr = failT1Timeout, "timed out waiting for the start event"
			return res
		case <-hardCapC:
			// Post-commit total-duration cap: the stream is still alive (bytes keep arriving) but has run
			// past MaxStreamDuration without ending → terminate with an in-stream error on the committed 200.
			aierr.WriteStream(w, in.Format, "upstream stream exceeded max duration")
			res.FailClass, res.RawErr = failStreamBroken, "max stream duration exceeded"
			return res
		case m := <-msgs:
			now := time.Now()
			if len(m.data) > 0 {
				// Any post-commit byte (including pings) proves the socket is still alive → reset the idle
				// timer. t2 is nil pre-commit; the committing message arms it fresh in commit() below.
				if t2 != nil {
					resetTimer(t2, time.Duration(in.Settings.T2IdleTimeout))
				}
				// Capture tee: accumulate the upstream's raw bytes (all of them, pre- and post-commit),
				// read-only side path — doesn't touch forwarding / timers / ctx. Over MaxResponseBodyBytes,
				// truncate the diagnostic copy and mark it, **without affecting the full stream forwarded to
				// the user**.
				if ac != nil && !ac.RespBodyTruncated {
					if remain := in.Settings.MaxResponseBodyBytes - int64(len(capBody)); remain > 0 {
						take := m.data
						if int64(len(take)) > remain {
							take = take[:remain]
							ac.RespBodyTruncated = true
						}
						capBody = append(capBody, take...)
					} else {
						ac.RespBodyTruncated = true
					}
				}
				if res.Committed {
					// Post-commit: forward this chunk verbatim.
					_, _ = w.Write(m.data)
					flusher.Flush()
				} else {
					// Pre-commit: buffer raw bytes, to be flushed out as a whole at commit. Reuse the
					// non-streaming response body limit as a safety valve: guard against an abnormal
					// upstream pushing unbounded data within the T1 window (especially continuous pings /
					// data with no frame boundary blowing up memory). Over-limit is handled as a pre-commit
					// failure (retryable / switchable to another upstream, invisible to the user).
					rawBuf = append(rawBuf, m.data...)
					if int64(len(rawBuf)) > in.Settings.MaxResponseBodyBytes {
						res.FailClass, res.RawErr = failPreCommitOversize, "pre-commit buffer exceeds the limit (upstream took too long to send the start event)"
						return res
					}
				}
				if classify(scanner.Feed(m.data), now) {
					return res
				}
			}
			if m.err != nil {
				// Client disconnect takes priority: a read error caused by the parent ctx being canceled is not
				// counted as an upstream failure (don't write an in-stream error, don't record a sample). We
				// only cancel the child ctx on return, so a ctx.Err() appearing mid-run must be a client
				// disconnect.
				if ctx.Err() != nil {
					res.ClientCanceled = true
					return res
				}
				// Stream end: the tail-frame bytes were already forwarded with the previous chunk, so here we
				// only classify (no re-forwarding).
				if classify(scanner.Flush(), now) {
					return res
				}
				if res.Committed {
					if endSeen {
						res.Usage = acc.Result() // report usage only on a normal end (missing usage → nil)
						res.Success = true
						return res
					}
					aierr.WriteStream(w, in.Format, "upstream stream ended midway (missing end event)")
					res.FailClass, res.RawErr = failStreamBroken, streamEndErr(m.err)
					return res
				}
				res.FailClass, res.RawErr = failNoStart, "upstream ended without sending a start event"
				return res
			}
		}
	}
}

// streamEndErr converts the underlying stream-end error into raw error text; a normal EOF (missing
// end event) gets a readable explanation.
func streamEndErr(err error) string {
	if err == nil || err == io.EOF {
		return "upstream connection interrupted"
	}
	return trunc(err.Error())
}
