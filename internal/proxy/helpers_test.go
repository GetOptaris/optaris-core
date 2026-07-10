package proxy

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/getoptaris/optaris-core/internal/stats"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// reqSnapshot 是 mock 上游收到的请求要素快照（无锁值，供测试断言）。
type reqSnapshot struct {
	method   string
	path     string
	rawQuery string
	header   http.Header
}

// captured 在 mock 上游 handler 里记录收到的请求；用锁保护，供 -race 下跨 goroutine 安全读取。
type captured struct {
	mu   sync.Mutex
	snap reqSnapshot
}

func (c *captured) record(r *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.snap = reqSnapshot{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Clone()}
}

func (c *captured) load() reqSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snap
}

// mockUpstream 起一个 httptest.Server，先记录收到的请求，再交给 fn 产出响应。
func mockUpstream(t testingTB, fn http.HandlerFunc) (*httptest.Server, *captured) {
	cap := &captured{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cap.record(r)
		fn(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, cap
}

// testingTB 是 *testing.T 中本文件用到的子集（便于 helper 复用）。
type testingTB interface {
	Cleanup(func())
	Helper()
	Fatalf(string, ...any)
}

// testSettings 返回默认设置（T1/T2=60s、非流式=4m、响应体上限 20MB）。测试按需覆盖超时 / 上限。
func testSettings() settings.Settings { return settings.Default() }

// newWindow 起一份真实统计窗口（默认 10m/60 桶），供断言样本是否被记录。
func newWindow() *stats.Window { return stats.NewWindow(10*time.Minute, 60, time.Now) }

// mkInput 组装一次尝试的输入：渠道 BaseURL 指向 mock 上游，Original 用给定 target/headers/body。
func mkInput(srvURL string, format model.Format, stream bool, target, body string, hdr map[string]string) Input {
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	return Input{
		Channel:  &model.Channel{ID: "ch_1", Name: "ch_1", BaseURL: srvURL, APIKey: "sk-upstream"},
		Format:   format,
		Stream:   stream,
		Model:    "m1",
		Body:     []byte(body),
		Original: req,
		Settings: testSettings(),
		Window:   newWindow(),
	}
}

// flush 把 w 断言成 Flusher 并刷新（mock 上游用，制造边收边发的流）。
func flush(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// run 用一个 recorder 跑一次 Attempt（ctx 取自 in.Original，默认 background）。
func run(in Input) (*httptest.ResponseRecorder, AttemptResult) {
	rec := httptest.NewRecorder()
	res := Attempt(in.Original.Context(), rec, in)
	return rec, res
}

// ms 把毫秒数包装成 settings.Duration。
func ms(n int) settings.Duration { return settings.Duration(time.Duration(n) * time.Millisecond) }

// ---- 四格式的样本帧（与 internal/sse 各 classifier 判定对齐）----

// 每个返回 [开始, 内容, 结束] 三帧文本（已含 SSE 收尾空行）。
func framesOpenAIChat() (start, content, end string) {
	return `data: {"choices":[{"delta":{"role":"assistant"}}]}` + "\n\n",
		`data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n",
		"data: [DONE]\n\n"
}

func framesClaude() (start, content, end string) {
	return "event: message_start\n" + `data: {"type":"message_start","message":{"usage":{"input_tokens":1}}}` + "\n\n",
		"event: content_block_delta\n" + `data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}` + "\n\n",
		"event: message_stop\n" + `data: {"type":"message_stop"}` + "\n\n"
}

func framesOpenAIResponses() (start, content, end string) {
	return "event: response.created\n" + `data: {"type":"response.created"}` + "\n\n",
		"event: response.output_text.delta\n" + `data: {"type":"response.output_text.delta","delta":"hi"}` + "\n\n",
		"event: response.completed\n" + `data: {"type":"response.completed","response":{"usage":{"output_tokens":1}}}` + "\n\n"
}

// Gemini 首个真实 chunk 即开始事件且常含内容；这里拆成「仅含内容的开始 chunk」+「再一个内容
// chunk」+「带 finishReason 的结束 chunk」，便于制造 firstContentAt<lastContentAt。
func framesGemini() (start, content, end string) {
	return `data: {"candidates":[{"content":{"parts":[{"text":"a"}]}}]}` + "\n\n",
		`data: {"candidates":[{"content":{"parts":[{"text":"b"}]}}]}` + "\n\n",
		`data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"}]}` + "\n\n"
}

// claudePing 是一帧 Claude ping（Ignore），用于验证 ping 不参与判定 / 不重置 T2。
const claudePing = "event: ping\ndata: {\"type\":\"ping\"}\n\n"
