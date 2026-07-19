package proxy

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/model"
)

// TestAttemptStream_Normal: normal streaming for all four formats — start→content→content→end,
// flushed in several chunks with small delays. Asserts: committed=success=true, first-token sample
// recorded, lastContentAt>firstContentAt, user receives the full stream, response headers passed
// through (Content-Type + custom header), window success rate=1.
func TestAttemptStream_Normal(t *testing.T) {
	cases := []struct {
		name   string
		format model.Format
		target string
		frames func() (start, content, end string)
	}{
		{"openai_chat", model.FormatOpenAIChat, "/v1/chat/completions", framesOpenAIChat},
		{"claude", model.FormatClaude, "/v1/messages", framesClaude},
		{"openai_responses", model.FormatOpenAIResponses, "/v1/responses", framesOpenAIResponses},
		{"gemini", model.FormatGemini, "/v1beta/models/m1:streamGenerateContent?alt=sse", framesGemini},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start, content, end := tc.frames()
			srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("X-Custom", "keep-me")
				w.WriteHeader(http.StatusOK)
				for _, f := range []string{start, content, content, end} {
					_, _ = io.WriteString(w, f)
					flush(w)
					time.Sleep(8 * time.Millisecond)
				}
			})

			in := mkInput(srv.URL, tc.format, true, tc.target, "{}", nil)
			rec, res := run(in)

			if !res.Committed || !res.Success {
				t.Fatalf("expected committed=success=true, got committed=%v success=%v failClass=%q",
					res.Committed, res.Success, res.FailClass)
			}
			if res.FirstTokenMs == nil {
				t.Errorf("should record first-token timing")
			}
			if !res.LastContentAt.After(res.FirstContentAt) {
				t.Errorf("lastContentAt(%v) should be later than firstContentAt(%v)", res.LastContentAt, res.FirstContentAt)
			}
			body := rec.Body.String()
			if !strings.Contains(body, start) || !strings.Contains(body, end) {
				t.Errorf("user did not receive the full stream; body=%q", body)
			}
			if got := rec.Header().Get("Content-Type"); got != "text/event-stream" {
				t.Errorf("Content-Type not passed through, got %q", got)
			}
			if got := rec.Header().Get("X-Custom"); got != "keep-me" {
				t.Errorf("custom header not passed through, got %q", got)
			}
			m := in.Window.Metrics("ch_1", "m1")
			if !m.HasSuccess || m.SuccessRate != 1 {
				t.Errorf("window success rate should be 1, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
			}
			if !m.HasFirstToken {
				t.Errorf("window should have a first-token sample")
			}
		})
	}
}

// TestAttemptStream_Non200: response code is not 200 → failure, not committed, window records one
// failure.
func TestAttemptStream_Non200(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	rec, res := run(in)

	if res.Committed || res.Success || res.FailClass != failStatus {
		t.Fatalf("expected not committed+status failure, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("must not write anything to the user when not committed, got %q", rec.Body.String())
	}
	if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 0 {
		t.Errorf("window should record one failure, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
	}
}

// TestAttemptStream_FirstEventNotStart: the first event is not a start event → no_start, not
// committed.
func TestAttemptStream_FirstEventNotStart(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"foo":"bar"}`+"\n\n") // neither start nor ping
		flush(w)
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	rec, res := run(in)

	if res.Committed || res.FailClass != failNoStart {
		t.Fatalf("expected no_start+not committed, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("must not write content when not committed, got %q", rec.Body.String())
	}
}

// TestAttemptStream_T1Timeout: never sends a start event → exceeds T1, failure, not committed
// (short T1 + real wait).
func TestAttemptStream_T1Timeout(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flush(w)
		<-r.Context().Done() // hang until the client (gateway) cancels
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	in.Settings.T1FirstEventTimeout = ms(40)

	rec, res := run(in)
	if res.Committed || res.FailClass != failT1Timeout {
		t.Fatalf("expected t1_timeout+not committed, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("must not write content when not committed, got %q", rec.Body.String())
	}
}

// TestAttemptStream_T1TimeoutBeforeHeaders: the upstream connects but never writes response headers
// (Do blocks). T1 must still fire — it covers "request sent → first event", not just "headers →
// first event". Before the fix this was unbounded and hung.
func TestAttemptStream_T1TimeoutBeforeHeaders(t *testing.T) {
	release := make(chan struct{})
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		// Never call WriteHeader/Flush: that keeps sharedClient.Do blocked on the response headers.
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	// Registered after mockUpstream's t.Cleanup(srv.Close), so it runs first (LIFO): unblock the
	// handler before srv.Close waits on it. A pre-header client disconnect isn't observed server-side
	// promptly, so we can't rely on r.Context() alone for fast teardown.
	t.Cleanup(func() { close(release) })
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	in.Settings.T1FirstEventTimeout = ms(40)

	start := time.Now()
	rec, res := run(in)
	if res.Committed || res.FailClass != failT1Timeout {
		t.Fatalf("expected t1_timeout+not committed, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("must not write content when not committed, got %q", rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Errorf("T1 did not cover the header-wait phase: took %v (want < 500ms)", elapsed)
	}
}

// TestAttemptStream_T2Idle: hangs after commit → exceeds T2, failure, committed, writes a
// format-specific in-stream error, records one failure.
func TestAttemptStream_T2Idle(t *testing.T) {
	start, content, _ := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start+content)
		flush(w)
		<-r.Context().Done() // hang after commit
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Settings.T2IdleTimeout = ms(40)

	rec, res := run(in)
	if !res.Committed || res.Success || res.FailClass != failStreamBroken {
		t.Fatalf("expected committed+stream_broken, got %+v", res)
	}
	if !strings.Contains(rec.Body.String(), "event: error") {
		t.Errorf("should write a Claude in-stream error, body=%q", rec.Body.String())
	}
	if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 0 {
		t.Errorf("window should record one failure, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
	}
}

// TestAttemptStream_PingResetsIdleTimer: after commit only pings arrive for well past the idle
// window, then a normal content+end follows → the pings keep the idle timer alive and the stream
// succeeds (any upstream byte, incl. pings, resets T2).
func TestAttemptStream_PingResetsIdleTimer(t *testing.T) {
	start, content, end := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start)
		flush(w)
		// Ping every 15ms for ~90ms (well past T2=40ms); each ping must reset the idle timer.
		tk := time.NewTicker(15 * time.Millisecond)
		defer tk.Stop()
		for i := 0; i < 6; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-tk.C:
				if _, err := io.WriteString(w, claudePing); err != nil {
					return
				}
				flush(w)
			}
		}
		// The stream survived the ping-only phase; finish normally.
		_, _ = io.WriteString(w, content+end)
		flush(w)
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Settings.T2IdleTimeout = ms(40)

	_, res := run(in)
	if !res.Committed || !res.Success {
		t.Fatalf("pings should reset the idle timer, expected committed+success, got %+v", res)
	}
}

// TestAttemptStream_MaxStreamDuration: after commit the upstream stays alive with pings but never
// ends; with the idle timer large, only the post-commit hard cap can terminate the stream.
func TestAttemptStream_MaxStreamDuration(t *testing.T) {
	start, _, _ := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start)
		flush(w)
		tk := time.NewTicker(15 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tk.C:
				if _, err := io.WriteString(w, claudePing); err != nil {
					return
				}
				flush(w)
			}
		}
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Settings.T2IdleTimeout = ms(1000)   // large: the idle timer must not fire first
	in.Settings.MaxStreamDuration = ms(80) // the hard cap is what terminates the stream

	rec, res := run(in)
	if !res.Committed || res.Success || res.FailClass != failStreamBroken {
		t.Fatalf("expected committed+stream_broken from the hard cap, got %+v", res)
	}
	if res.RawErr != "max stream duration exceeded" {
		t.Errorf("expected the max-duration RawErr, got %q", res.RawErr)
	}
	if !strings.Contains(rec.Body.String(), "event: error") {
		t.Errorf("should write a Claude in-stream error, body=%q", rec.Body.String())
	}
}

// TestAttemptStream_MaxDurationDisabled: MaxStreamDuration=0 → no post-commit hard cap; a long
// (ping-kept-alive) stream that eventually ends normally still succeeds.
func TestAttemptStream_MaxDurationDisabled(t *testing.T) {
	start, content, end := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start)
		flush(w)
		tk := time.NewTicker(15 * time.Millisecond)
		defer tk.Stop()
		for i := 0; i < 6; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-tk.C:
				if _, err := io.WriteString(w, claudePing); err != nil {
					return
				}
				flush(w)
			}
		}
		_, _ = io.WriteString(w, content+end)
		flush(w)
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Settings.T2IdleTimeout = ms(40)
	in.Settings.MaxStreamDuration = 0 // disabled

	_, res := run(in)
	if !res.Committed || !res.Success {
		t.Fatalf("with the hard cap disabled a normally-ending stream should succeed, got %+v", res)
	}
}

// TestAttemptStream_MissingEnd: upstream disconnects midway after commit, missing end event →
// committed+stream_broken.
func TestAttemptStream_MissingEnd(t *testing.T) {
	start, content, _ := framesOpenAIChat()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start+content)
		flush(w)
		// Return directly (close the connection) without sending [DONE].
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	rec, res := run(in)

	if !res.Committed || res.Success || res.FailClass != failStreamBroken {
		t.Fatalf("expected committed+stream_broken, got %+v", res)
	}
	if !strings.Contains(rec.Body.String(), "api_error") {
		t.Errorf("should write an OpenAI in-stream error (api_error), body=%q", rec.Body.String())
	}
}

// TestAttemptStream_GzipDecompress: upstream returns gzip-compressed SSE; the gateway (Transport
// transparent decompression) can correctly parse and forward the plaintext stream (verifies the
// path where stripping Accept-Encoding hands compression negotiation back to Transport).
func TestAttemptStream_GzipDecompress(t *testing.T) {
	start, content, end := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		_, _ = io.WriteString(gz, start+content+end)
		_ = gz.Close()
	})
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}",
		map[string]string{"Accept-Encoding": "gzip"})
	rec, res := run(in)

	if !res.Committed || !res.Success {
		t.Fatalf("gzip stream should decompress and parse successfully, got %+v", res)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "message_start") || !strings.Contains(body, "message_stop") {
		t.Errorf("decompressed plaintext stream is incomplete, body=%q", body)
	}
}

// TestAttemptStream_ClientCancel: user disconnects midway through the stream → ClientCanceled, no
// upstream-failure sample recorded.
func TestAttemptStream_ClientCancel(t *testing.T) {
	start, content, _ := framesClaude()
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, start+content)
		flush(w)
		<-r.Context().Done() // wait for the client (gateway) to disconnect
	})

	ctx, cancel := context.WithCancel(context.Background())
	in := mkInput(srv.URL, model.FormatClaude, true, "/v1/messages", "{}", nil)
	in.Original = in.Original.WithContext(ctx)

	rec := httptest.NewRecorder()
	done := make(chan AttemptResult, 1)
	go func() { done <- Attempt(ctx, rec, in) }()

	time.Sleep(30 * time.Millisecond) // wait until it commits, then disconnect
	cancel()

	res := <-done
	if !res.ClientCanceled {
		t.Fatalf("expected ClientCanceled, got %+v", res)
	}
	if m := in.Window.Metrics("ch_1", "m1"); m.HasSuccess {
		t.Errorf("client disconnect should not record a sample, but the window has a record")
	}
}

// TestAttemptStream_PreCommitBufferCap: pre-commit the upstream keeps pushing but never sends a
// start event (data with no frame boundary, scanner produces no frame, doesn't trigger no_start) →
// blows past the pre-commit buffer limit → precommit_oversize, not committed, writes no content,
// records one failure. Set MaxResponseBodyBytes small so it fires well before T1.
func TestAttemptStream_PreCommitBufferCap(t *testing.T) {
	srv, _ := mockUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flush(w)
		chunk := strings.Repeat("x", 1024) // no blank line → never forms a frame, never commits
		for {
			select {
			case <-r.Context().Done(): // cancel after the gateway declares failure, to stop spinning
				return
			default:
				if _, err := io.WriteString(w, chunk); err != nil {
					return
				}
				flush(w)
			}
		}
	})
	in := mkInput(srv.URL, model.FormatOpenAIChat, true, "/v1/chat/completions", "{}", nil)
	in.Settings.MaxResponseBodyBytes = 4096 // small limit

	rec, res := run(in)
	if res.Committed || res.Success || res.FailClass != failPreCommitOversize {
		t.Fatalf("expected precommit_oversize+not committed, got %+v", res)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("must not write content when not committed, got %d bytes", rec.Body.Len())
	}
	if m := in.Window.Metrics("ch_1", "m1"); !m.HasSuccess || m.SuccessRate != 0 {
		t.Errorf("should record one failure, got hasSuccess=%v rate=%v", m.HasSuccess, m.SuccessRate)
	}
}
