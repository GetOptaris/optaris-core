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

// reqSnapshot is a snapshot of the request elements the mock upstream received (a lock-free value,
// for test assertions).
type reqSnapshot struct {
	method   string
	path     string
	rawQuery string
	header   http.Header
}

// captured records the received request inside the mock upstream handler; lock-protected for safe
// cross-goroutine reads under -race.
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

// mockUpstream starts an httptest.Server that first records the received request, then hands off to
// fn to produce the response.
func mockUpstream(t testingTB, fn http.HandlerFunc) (*httptest.Server, *captured) {
	cap := &captured{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cap.record(r)
		fn(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, cap
}

// testingTB is the subset of *testing.T this file uses (to ease helper reuse).
type testingTB interface {
	Cleanup(func())
	Helper()
	Fatalf(string, ...any)
}

// testSettings returns the default settings (T1=60s, T2=90s, non-streaming=4m, response-body cap 20MB).
// Tests override timeouts / caps as needed.
func testSettings() settings.Settings { return settings.Default() }

// newWindow starts a real stats window (default 10m/60 buckets), for asserting whether samples were
// recorded.
func newWindow() *stats.Window { return stats.NewWindow(10*time.Minute, 60, time.Now) }

// mkInput assembles the input for one attempt: the channel BaseURL points at the mock upstream,
// Original uses the given target/headers/body.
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

// flush asserts w to a Flusher and flushes (used by the mock upstream to produce a
// receive-as-you-send stream).
func flush(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// run runs one Attempt with a recorder (ctx taken from in.Original, background by default).
func run(in Input) (*httptest.ResponseRecorder, AttemptResult) {
	rec := httptest.NewRecorder()
	res := Attempt(in.Original.Context(), rec, in)
	return rec, res
}

// ms wraps a millisecond count into settings.Duration.
func ms(n int) settings.Duration { return settings.Duration(time.Duration(n) * time.Millisecond) }

// ---- Sample frames for the four formats (aligned with each classifier's decisions in
// internal/sse) ----

// Each returns the three frame texts [start, content, end] (with the SSE trailing blank line
// included).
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

// Gemini's first real chunk is the start event and often carries content; here it's split into "a
// start chunk with content only" + "another content chunk" + "an end chunk with finishReason", to
// make firstContentAt<lastContentAt.
func framesGemini() (start, content, end string) {
	return `data: {"candidates":[{"content":{"parts":[{"text":"a"}]}}]}` + "\n\n",
		`data: {"candidates":[{"content":{"parts":[{"text":"b"}]}}]}` + "\n\n",
		`data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"}]}` + "\n\n"
}

// claudePing is one Claude ping frame (Ignore), used to verify ping does not participate in
// commit/end/usage decisions but (post-commit) still keeps the idle timer alive as an upstream byte.
const claudePing = "event: ping\ndata: {\"type\":\"ping\"}\n\n"
