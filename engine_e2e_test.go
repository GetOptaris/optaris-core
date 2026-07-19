package optaris_test

import (
	"net/http"
	"testing"
	"time"

	optaris "github.com/getoptaris/optaris-core"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// waitFor polls until cond holds (the Completed event is emitted in the server's defer, which may
// lag slightly behind the client finishing the response read).
func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition (%v)", d)
}

func (rec *eventRecorder) waitCompleted(t *testing.T) optaris.Event {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool { _, ok := rec.completed(); return ok })
	ev, _ := rec.completed()
	return ev
}

// Four-format non-streaming success: proves all four Handlers work end-to-end and the Completed
// summary is correct.
func TestAllFormatsNonStreamSuccess(t *testing.T) {
	formats := []model.Format{
		model.FormatOpenAIChat, model.FormatOpenAIResponses, model.FormatClaude, model.FormatGemini,
	}
	for _, f := range formats {
		t.Run(string(f), func(t *testing.T) {
			up := newMockUpstream(t, upstreamConfig{format: f, emitUsage: true})
			cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
			rec := &eventRecorder{}
			te := newTestEngine(t, cfg)
			te.eng.OnEvent(rec.sink)

			resp, body := te.call(t, callFor(f, "test-model", false), "g1", "", "")
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
			}
			if up.Hits() != 1 {
				t.Fatalf("upstream hits = %d, want 1", up.Hits())
			}
			ev := rec.waitCompleted(t)
			if ev.Outcome != "success" || ev.HTTPStatus != http.StatusOK {
				t.Fatalf("completed = %+v, want success/200", ev)
			}
			if ev.Usage == nil {
				t.Fatalf("completed usage is nil, want non-nil")
			}
		})
	}
}

// Received → AttemptStart → AttemptEnd → Completed (non-streaming has no FirstToken/Committed).
func TestNonStreamPhaseSequence(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	cfg.Settings.DefaultRetryN = 0
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, body := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
	}
	rec.waitCompleted(t)
	want := []optaris.Phase{
		optaris.PhaseReceived, optaris.PhaseAttemptStart, optaris.PhaseAttemptEnd, optaris.PhaseCompleted,
	}
	got := rec.phases()
	if len(got) != len(want) {
		t.Fatalf("phases = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("phase[%d] = %d, want %d (full: %v)", i, got[i], want[i], got)
		}
	}
}

// Streaming: proves the proxy's commit/first-token instants are emitted in real time as
// PhaseCommitted / PhaseFirstToken.
func TestStreamingEmitsFirstTokenAndCommitted(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat, stream: true})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	cfg.Settings.DefaultRetryN = 0
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, body := te.call(t, callFor(model.FormatOpenAIChat, "test-model", true), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
	}
	ev := rec.waitCompleted(t)
	if ev.Outcome != "success" {
		t.Fatalf("outcome = %q, want success", ev.Outcome)
	}
	evs := rec.snapshot()
	if countPhase(evs, optaris.PhaseCommitted) != 1 {
		t.Fatalf("PhaseCommitted count = %d, want 1 (phases: %v)", countPhase(evs, optaris.PhaseCommitted), rec.phases())
	}
	if countPhase(evs, optaris.PhaseFirstToken) != 1 {
		t.Fatalf("PhaseFirstToken count = %d, want 1 (phases: %v)", countPhase(evs, optaris.PhaseFirstToken), rec.phases())
	}
}

// Failover: give the "bad channel" a lower price weight so it's picked first; after it fails
// entirely, cool it down and switch to the "good channel" for success.
func TestFailoverSwitchesUpstream(t *testing.T) {
	bad := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat, statusCode: http.StatusInternalServerError})
	good := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := optaris.Config{
		Channels: []model.Channel{
			{ID: "bad", Name: "bad", BaseURL: bad.URL(), APIKey: "x", Models: []string{"test-model"}, PriceWeight: 0, Enabled: true},
			{ID: "good", Name: "good", BaseURL: good.URL(), APIKey: "x", Models: []string{"test-model"}, PriceWeight: 100, Enabled: true},
		},
		Groups:   []model.Group{{ID: "g1", Name: "g1", ChannelIDs: []string{"bad", "good"}}},
		Settings: settings.Default(),
	}
	cfg.Settings.DefaultRetryN = 0 // one attempt per upstream, for cleaner assertions
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, body := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
	}
	if bad.Hits() != 1 || good.Hits() != 1 {
		t.Fatalf("hits bad=%d good=%d, want 1/1", bad.Hits(), good.Hits())
	}
	rec.waitCompleted(t)
	evs := rec.snapshot()
	if countPhase(evs, optaris.PhaseFailover) != 1 {
		t.Fatalf("PhaseFailover = %d, want 1", countPhase(evs, optaris.PhaseFailover))
	}
	if countPhase(evs, optaris.PhaseAttemptEnd) != 2 {
		t.Fatalf("PhaseAttemptEnd = %d, want 2", countPhase(evs, optaris.PhaseAttemptEnd))
	}
	ev, _ := rec.completed()
	if ev.Outcome != "success" {
		t.Fatalf("outcome = %q, want success", ev.Outcome)
	}
}

// Failover on a pre-header stall: upstream #1 accepts the connection but never sends response
// headers (sharedClient.Do blocks). T1 must fire during that header wait — before the fix it did
// not, so the request hung on the stalled upstream. With T1 firing, the stall is a pre-commit
// failure and routing fails over to the fast upstream #2. Distinguishes fixed from buggy: without
// the fix, upstream #1's 1s header delay eventually completes and it succeeds on its own (no
// failover, elapsed ≥ 1s); with the fix, T1 fires at 50ms and #2 serves the request.
func TestFailoverOnHeaderStall(t *testing.T) {
	bad := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat, stream: true, delayBeforeHeaders: time.Second})
	good := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat, stream: true})
	cfg := optaris.Config{
		Channels: []model.Channel{
			{ID: "bad", Name: "bad", BaseURL: bad.URL(), APIKey: "x", Models: []string{"test-model"}, PriceWeight: 0, Enabled: true},
			{ID: "good", Name: "good", BaseURL: good.URL(), APIKey: "x", Models: []string{"test-model"}, PriceWeight: 100, Enabled: true},
		},
		Groups:   []model.Group{{ID: "g1", Name: "g1", ChannelIDs: []string{"bad", "good"}}},
		Settings: settings.Default(),
	}
	cfg.Settings.DefaultRetryN = 0                                              // one attempt per upstream, for cleaner assertions
	cfg.Settings.T1FirstEventTimeout = settings.Duration(50 * time.Millisecond) // must fire during the header wait
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	start := time.Now()
	resp, body := te.call(t, callFor(model.FormatOpenAIChat, "test-model", true), "g1", "", "")
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
	}
	if bad.Hits() != 1 || good.Hits() != 1 {
		t.Fatalf("hits bad=%d good=%d, want 1/1", bad.Hits(), good.Hits())
	}
	if elapsed > 900*time.Millisecond {
		t.Fatalf("request took %v: T1 did not cut off the stalled header wait (want < 900ms)", elapsed)
	}
	rec.waitCompleted(t)
	evs := rec.snapshot()
	if countPhase(evs, optaris.PhaseFailover) != 1 {
		t.Fatalf("PhaseFailover = %d, want 1", countPhase(evs, optaris.PhaseFailover))
	}
	ev, _ := rec.completed()
	if ev.Outcome != "success" {
		t.Fatalf("outcome = %q, want success", ev.Outcome)
	}
}

// Missing route context → fail-loud 401.
func TestMissingRouteContextFailsLoud(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	te := newTestEngine(t, cfg)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "" /* no group injected */, "", "")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", resp.StatusCode)
	}
	if up.Hits() != 0 {
		t.Fatalf("upstream hits = %d, want 0 (should not forward)", up.Hits())
	}
}

// Group does not exist → 400.
func TestUnknownGroupRejected(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	te := newTestEngine(t, cfg)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "nope", "", "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

// RequestID echo: the RequestID injected by the consumer becomes Event.ReqID verbatim.
func TestRequestIDEchoed(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "my-req-123")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	ev := rec.waitCompleted(t)
	if ev.ReqID != "my-req-123" {
		t.Fatalf("ReqID = %q, want my-req-123", ev.ReqID)
	}
}

// Capture: once enabled, Completed carries CaptureData with auth headers redacted and body in
// plaintext.
func TestCaptureCarriedOnCompleted(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	cfg.Settings.DefaultRetryN = 0
	cfg.Settings.CaptureEnabled = true
	cfg.Settings.CaptureMode = settings.CaptureModeAll
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	ev := rec.waitCompleted(t)
	if ev.Capture == nil {
		t.Fatal("Completed.Capture is nil, want non-nil")
	}
	if len(ev.Capture.Attempts) != 1 {
		t.Fatalf("capture attempts = %d, want 1", len(ev.Capture.Attempts))
	}
	if ev.Capture.Attempts[0].RespStatus != http.StatusOK {
		t.Fatalf("attempt resp status = %d, want 200", ev.Capture.Attempts[0].RespStatus)
	}
	// The A-side auth header should be redacted: the client sent Authorization: Bearer user-secret.
	if got := ev.Capture.ReqHeaders.Get("Authorization"); got == "Bearer user-secret" || got == "" {
		t.Fatalf("A Authorization = %q, want redacted", got)
	}
}

// failed_only mode: a one-shot success is not captured.
func TestCaptureFailedOnlySkipsSuccess(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	cfg.Settings.DefaultRetryN = 0
	cfg.Settings.CaptureEnabled = true
	cfg.Settings.CaptureMode = settings.CaptureModeFailedOnly
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	ev := rec.waitCompleted(t)
	if ev.Capture != nil {
		t.Fatalf("a successful request under failed_only should not carry Capture, got %+v", ev.Capture)
	}
}

// firstPhase returns the first recorded event of the given phase.
func firstPhase(evs []optaris.Event, p optaris.Phase) (optaris.Event, bool) {
	for _, e := range evs {
		if e.Phase == p {
			return e, true
		}
	}
	return optaris.Event{}, false
}

// allPhase returns every recorded event of the given phase, in order.
func allPhase(evs []optaris.Event, p optaris.Phase) []optaris.Event {
	var out []optaris.Event
	for _, e := range evs {
		if e.Phase == p {
			out = append(out, e)
		}
	}
	return out
}

// Live capture: progress events carry a partial snapshot so the control plane can show an
// in-progress request step by step — A on Received, the in-flight B (RespStatus 0) on
// UpstreamRequest, and the finished B/C on AttemptEnd.
func TestLiveCaptureOnProgressPhases(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	cfg.Settings.DefaultRetryN = 0
	cfg.Settings.CaptureEnabled = true
	cfg.Settings.CaptureMode = settings.CaptureModeAll
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	rec.waitCompleted(t)
	evs := rec.snapshot()

	// Received: A is known, no attempts yet.
	received, ok := firstPhase(evs, optaris.PhaseReceived)
	if !ok || received.Capture == nil {
		t.Fatal("Received event missing live Capture")
	}
	if len(received.Capture.ReqBody) == 0 {
		t.Fatal("Received live Capture has empty A body")
	}
	if len(received.Capture.Attempts) != 0 {
		t.Fatalf("Received live Capture attempts = %d, want 0", len(received.Capture.Attempts))
	}
	// A-side auth header redacted in the live snapshot too (client sent Authorization: Bearer user-secret).
	if got := received.Capture.ReqHeaders.Get("Authorization"); got == "Bearer user-secret" {
		t.Fatalf("A Authorization = %q, want redacted in live snapshot", got)
	}

	// UpstreamRequest: the in-flight B is visible, response not in yet (RespStatus 0).
	upReq, ok := firstPhase(evs, optaris.PhaseUpstreamRequest)
	if !ok || upReq.Capture == nil {
		t.Fatal("UpstreamRequest event missing live Capture")
	}
	if len(upReq.Capture.Attempts) != 1 {
		t.Fatalf("UpstreamRequest live attempts = %d, want 1", len(upReq.Capture.Attempts))
	}
	if b := upReq.Capture.Attempts[0]; b.RespStatus != 0 || len(b.ReqBody) == 0 {
		t.Fatalf("in-flight B = {RespStatus:%d, ReqBody len:%d}, want {0, >0}", b.RespStatus, len(b.ReqBody))
	}

	// AttemptEnd: the attempt's full B/C is now present (RespStatus 200).
	attEnd, ok := firstPhase(evs, optaris.PhaseAttemptEnd)
	if !ok || attEnd.Capture == nil {
		t.Fatal("AttemptEnd event missing live Capture")
	}
	if len(attEnd.Capture.Attempts) != 1 {
		t.Fatalf("AttemptEnd live attempts = %d, want 1", len(attEnd.Capture.Attempts))
	}
	if attEnd.Capture.Attempts[0].RespStatus != http.StatusOK {
		t.Fatalf("AttemptEnd B/C RespStatus = %d, want 200", attEnd.Capture.Attempts[0].RespStatus)
	}
}

// Live capture under failed_only: progress events still carry the live snapshot (unfiltered), even
// though the final Completed capture is filtered out for a clean success.
func TestLiveCaptureUnfilteredUnderFailedOnly(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	cfg.Settings.DefaultRetryN = 0
	cfg.Settings.CaptureEnabled = true
	cfg.Settings.CaptureMode = settings.CaptureModeFailedOnly
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	ev := rec.waitCompleted(t)
	if ev.Capture != nil {
		t.Fatalf("failed_only clean success should not carry a final Capture, got %+v", ev.Capture)
	}
	// But the live snapshots on the progress phases must still be present.
	evs := rec.snapshot()
	if r, ok := firstPhase(evs, optaris.PhaseReceived); !ok || r.Capture == nil {
		t.Fatal("Received live Capture should exist even under failed_only")
	}
	if a, ok := firstPhase(evs, optaris.PhaseAttemptEnd); !ok || a.Capture == nil {
		t.Fatal("AttemptEnd live Capture should exist even under failed_only")
	}
}

// Live capture across a failover: the first upstream fails pre-commit, the engine switches to the
// second. This exercises pendingCapture's set/clear cycle over two attempts — each UpstreamRequest
// carries its own in-flight B (RespStatus 0), and the second AttemptEnd's live snapshot has both
// attempts' B/C accumulated (no leftover pending entry).
func TestLiveCaptureAcrossFailover(t *testing.T) {
	bad := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat, statusCode: http.StatusInternalServerError})
	good := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := optaris.Config{
		Channels: []model.Channel{
			{ID: "bad", Name: "bad", BaseURL: bad.URL(), APIKey: "up-secret", Models: []string{"test-model"}, PriceWeight: 0, Enabled: true},
			{ID: "good", Name: "good", BaseURL: good.URL(), APIKey: "up-secret", Models: []string{"test-model"}, PriceWeight: 100, Enabled: true},
		},
		Groups:   []model.Group{{ID: "g1", Name: "g1", ChannelIDs: []string{"bad", "good"}}},
		Settings: settings.Default(),
	}
	cfg.Settings.DefaultRetryN = 0 // one attempt per upstream, for cleaner assertions
	cfg.Settings.CaptureEnabled = true
	cfg.Settings.CaptureMode = settings.CaptureModeAll
	rec := &eventRecorder{}
	te := newTestEngine(t, cfg)
	te.eng.OnEvent(rec.sink)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	rec.waitCompleted(t)
	evs := rec.snapshot()

	// Two UpstreamRequest events, one per attempt; each carries its own in-flight B (RespStatus 0) as
	// the last attempt entry, labeled with the right channel.
	upReqs := allPhase(evs, optaris.PhaseUpstreamRequest)
	if len(upReqs) != 2 {
		t.Fatalf("UpstreamRequest count = %d, want 2", len(upReqs))
	}
	wantChannels := []string{"bad", "good"}
	for i, ev := range upReqs {
		if ev.Capture == nil || len(ev.Capture.Attempts) == 0 {
			t.Fatalf("UpstreamRequest[%d] missing live Capture attempts", i)
		}
		inflight := ev.Capture.Attempts[len(ev.Capture.Attempts)-1] // the pending B is appended last
		if inflight.RespStatus != 0 {
			t.Fatalf("UpstreamRequest[%d] in-flight B RespStatus = %d, want 0", i, inflight.RespStatus)
		}
		if inflight.ChannelID != wantChannels[i] {
			t.Fatalf("UpstreamRequest[%d] in-flight B ChannelID = %q, want %q", i, inflight.ChannelID, wantChannels[i])
		}
	}

	// Two AttemptEnd events. The second (good) one's live snapshot must hold both attempts' finished
	// B/C — no leftover pending entry (bad=500, good=200) — proving pendingCapture was cleared.
	attEnds := allPhase(evs, optaris.PhaseAttemptEnd)
	if len(attEnds) != 2 {
		t.Fatalf("AttemptEnd count = %d, want 2", len(attEnds))
	}
	last := attEnds[1]
	if last.Capture == nil || len(last.Capture.Attempts) != 2 {
		t.Fatalf("final AttemptEnd live attempts = %d, want 2", len(last.Capture.Attempts))
	}
	if s := last.Capture.Attempts[0].RespStatus; s != http.StatusInternalServerError {
		t.Fatalf("first attempt RespStatus = %d, want 500", s)
	}
	if s := last.Capture.Attempts[1].RespStatus; s != http.StatusOK {
		t.Fatalf("second attempt RespStatus = %d, want 200", s)
	}
}

// Config hot-reload: a group added via LoadConfig takes effect immediately for subsequent requests.
func TestLoadConfigHotReload(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	te := newTestEngine(t, cfg)

	// g2 does not exist yet → 400.
	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g2", "", "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("pre-reload status = %d, want 400", resp.StatusCode)
	}

	// Hot-reload: add g2 (reusing the same channel).
	newCfg := optaris.Config{
		Channels: []model.Channel{{ID: "ch1", Name: "ch1", BaseURL: up.URL(), APIKey: "x", Models: []string{"test-model"}, Enabled: true}},
		Groups: []model.Group{
			{ID: "g1", Name: "g1", ChannelIDs: []string{"ch1"}},
			{ID: "g2", Name: "g2", ChannelIDs: []string{"ch1"}},
		},
		Settings: settings.Default(),
	}
	te.eng.LoadConfig(newCfg)

	resp2, body2 := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g2", "", "")
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("post-reload status = %d, body = %s", resp2.StatusCode, body2)
	}
}

// Session affinity: two requests with the same session stick to the same channel (bound after the
// first success, reused on the second).
func TestSessionAffinityStickiness(t *testing.T) {
	a := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	b := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := optaris.Config{
		Channels: []model.Channel{
			{ID: "a", Name: "a", BaseURL: a.URL(), APIKey: "x", Models: []string{"test-model"}, Enabled: true},
			{ID: "b", Name: "b", BaseURL: b.URL(), APIKey: "x", Models: []string{"test-model"}, Enabled: true},
		},
		Groups:   []model.Group{{ID: "g1", Name: "g1", ChannelIDs: []string{"a", "b"}}},
		Settings: settings.Default(),
	}
	cfg.Settings.DefaultRetryN = 0
	te := newTestEngine(t, cfg)

	// OpenAI uses the session_id header; inject it into RouteContext.SessionID via X-Test-Session.
	for i := 0; i < 4; i++ {
		resp, body := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "sess-1", "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("call %d status = %d, body = %s", i, resp.StatusCode, body)
		}
	}
	// All 4 stick to the same channel: one upstream gets 4 hits, the other 0.
	if !((a.Hits() == 4 && b.Hits() == 0) || (a.Hits() == 0 && b.Hits() == 4)) {
		t.Fatalf("affinity not sticky: a=%d b=%d, want one of them 4 and the other 0", a.Hits(), b.Hits())
	}
}

// Channel client allowlist: a channel restricted to a client type serves only matching clients; a
// non-matching or unknown client finds no candidate and gets a 400. Client identity is classified
// from the User-Agent by the default client rules (claude → claude_code, codex → codex).
func TestChannelClientAllowlist(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	cfg.Channels[0].AllowedClients = []string{"claude_code"}
	te := newTestEngine(t, cfg)

	call := func(ua string) (int, string) {
		c := callFor(model.FormatOpenAIChat, "test-model", false)
		c.headers["User-Agent"] = ua
		resp, body := te.call(t, c, "g1", "", "")
		return resp.StatusCode, body
	}

	if code, body := call("claude-cli/1.0"); code != http.StatusOK {
		t.Fatalf("claude_code client should be served: status = %d, body = %s", code, body)
	}
	if code, _ := call("codex/1.0"); code != http.StatusBadRequest {
		t.Fatalf("codex client should get no candidate: status = %d, want 400", code)
	}
	if code, _ := call("Go-http-client/1.1"); code != http.StatusBadRequest {
		t.Fatalf("unknown client should get no candidate: status = %d, want 400", code)
	}
}
