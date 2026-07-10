package optaris_test

import (
	"net/http"
	"testing"
	"time"

	optaris "github.com/getoptaris/optaris-core"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// waitFor 轮询等待 cond 成立（Completed 事件在服务端 defer 里冒出，可能略晚于客户端读完响应）。
func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("等待条件超时（%v）", d)
}

func (rec *eventRecorder) waitCompleted(t *testing.T) optaris.Event {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool { _, ok := rec.completed(); return ok })
	ev, _ := rec.completed()
	return ev
}

// 四格式非流式成功：证明四个 Handler 都能跑通、Completed 汇总正确。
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

// Received → AttemptStart → AttemptEnd → Completed（非流式无 FirstToken/Committed）。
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

// 流式：证明 proxy 的 commit/first-token 瞬时点被实时冒成 PhaseCommitted / PhaseFirstToken。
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

// 失败转移：给「坏渠道」更低价格权重使其被先选，全败后冷却换到「好渠道」成功。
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
	cfg.Settings.DefaultRetryN = 0 // 每上游一次尝试，断言更干净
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

// 缺路由上下文 → fail-loud 401。
func TestMissingRouteContextFailsLoud(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	te := newTestEngine(t, cfg)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "" /* 不注入 group */, "", "")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", resp.StatusCode)
	}
	if up.Hits() != 0 {
		t.Fatalf("upstream hits = %d, want 0 (不该转发)", up.Hits())
	}
}

// 分组不存在 → 400。
func TestUnknownGroupRejected(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	te := newTestEngine(t, cfg)

	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "nope", "", "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

// RequestID 回显：使用方注入的 RequestID 原样成为 Event.ReqID。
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

// 抓包：开启后 Completed 携带 CaptureData，鉴权头已打码、body 明文。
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
	// A 头鉴权应打码：客户端发的是 Authorization: Bearer user-secret。
	if got := ev.Capture.ReqHeaders.Get("Authorization"); got == "Bearer user-secret" || got == "" {
		t.Fatalf("A Authorization = %q, want redacted", got)
	}
}

// failed_only 模式：一次成功不记抓包。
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
		t.Fatalf("failed_only 下成功请求不该带 Capture，got %+v", ev.Capture)
	}
}

// 配置热更新：LoadConfig 后新增分组对后续请求立即生效。
func TestLoadConfigHotReload(t *testing.T) {
	up := newMockUpstream(t, upstreamConfig{format: model.FormatOpenAIChat})
	cfg := singleChannelConfig("g1", "ch1", up.URL(), "test-model")
	te := newTestEngine(t, cfg)

	// g2 尚不存在 → 400。
	resp, _ := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g2", "", "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("pre-reload status = %d, want 400", resp.StatusCode)
	}

	// 热更新：加入 g2（复用同一渠道）。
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

// 会话亲和：同 session 的两次请求粘到同一渠道（第一次成功后绑定，第二次复用）。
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

	// OpenAI 走 header session_id；用 X-Test-Session 注入到 RouteContext.SessionID。
	for i := 0; i < 4; i++ {
		resp, body := te.call(t, callFor(model.FormatOpenAIChat, "test-model", false), "g1", "sess-1", "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("call %d status = %d, body = %s", i, resp.StatusCode, body)
		}
	}
	// 4 次全部粘到同一渠道：一个上游 4 次命中、另一个 0 次。
	if !((a.Hits() == 4 && b.Hits() == 0) || (a.Hits() == 0 && b.Hits() == 4)) {
		t.Fatalf("affinity not sticky: a=%d b=%d, want one of them 4 and the other 0", a.Hits(), b.Hits())
	}
}
