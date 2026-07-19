package optaris_test

// Black-box test harness: drives the engine from outside the module as a "consumer" would — New +
// the four Handlers + a middleware that injects RouteContext via WithRoute + a configurable mock
// upstream. It verifies both behavior and whether the public API is sufficient for a real consumer.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	optaris "github.com/getoptaris/optaris-core"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// testEngine mounts the engine on an httptest.Server, fronted by a middleware that injects
// RouteContext from test headers.
type testEngine struct {
	eng *optaris.Engine
	srv *httptest.Server
}

// newTestEngine starts the engine and its front-end server with the given config. Middleware
// convention:
//   - X-Test-Group → RouteContext.GroupID (absent → no route context injected, used to test
//     fail-loud)
//   - X-Test-Req     → RouteContext.RequestID
//   - X-Test-Session → RouteContext.SessionID
func newTestEngine(t *testing.T, cfg optaris.Config, opts ...optaris.Option) *testEngine {
	t.Helper()
	eng := optaris.New(cfg, opts...)
	wrap := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if g := r.Header.Get("X-Test-Group"); g != "" {
				rc := optaris.RouteContext{
					GroupID:   g,
					RequestID: r.Header.Get("X-Test-Req"),
					SessionID: r.Header.Get("X-Test-Session"),
				}
				r = r.WithContext(optaris.WithRoute(r.Context(), rc))
			}
			h.ServeHTTP(w, r)
		})
	}
	mux := http.NewServeMux()
	mux.Handle("POST /v1/chat/completions", wrap(eng.OpenAIChatHandler()))
	mux.Handle("POST /v1/responses", wrap(eng.OpenAIResponsesHandler()))
	mux.Handle("POST /v1/messages", wrap(eng.ClaudeHandler()))
	mux.Handle("POST /v1beta/models/{modelAndMethod}", wrap(eng.GeminiHandler()))

	te := &testEngine{eng: eng, srv: httptest.NewServer(mux)}
	t.Cleanup(te.srv.Close)
	return te
}

// call sends one request; an empty group means no route context is injected. session/reqID may be
// empty.
func (te *testEngine) call(t *testing.T, c aiCall, group, session, reqID string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, te.srv.URL+c.path, strings.NewReader(c.body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	if group != "" {
		req.Header.Set("X-Test-Group", group)
	}
	if session != "" {
		req.Header.Set("X-Test-Session", session)
	}
	if reqID != "" {
		req.Header.Set("X-Test-Req", reqID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

// ---- config construction ----

// singleChannelConfig builds a minimal config of "one group + one channel (pointing at
// upstreamURL)".
func singleChannelConfig(groupID, channelID, upstreamURL, modelName string) optaris.Config {
	return optaris.Config{
		Channels: []model.Channel{{ID: channelID, Name: channelID, BaseURL: upstreamURL, APIKey: "up-secret", Models: []string{modelName}, Enabled: true}},
		Groups:   []model.Group{{ID: groupID, Name: groupID, ChannelIDs: []string{channelID}}},
		Settings: settings.Default(),
	}
}

// ---- mock upstream (ported from e2e/upstream_test.go, cfg.format switched to model.Format) ----

type upstreamConfig struct {
	format     model.Format
	stream     bool
	statusCode int
	statusBody string
	failFirstN int

	delayBeforeStart time.Duration
	hangAfterStart   time.Duration
	delayAfterStart  time.Duration

	// delayBeforeHeaders stalls the handler *before* writing any response header, so
	// sharedClient.Do stays blocked. This exercises the "request sent → response headers" phase
	// (covered by T1 / NonStreamTimeout after the fix), unlike delayBeforeStart which stalls only
	// after the 200 headers are already flushed.
	delayBeforeHeaders time.Duration

	emitUsage        bool
	onlyUsageIfAsked bool
}

type mockUpstream struct {
	srv      *httptest.Server
	hits     atomic.Int64
	mu       sync.Mutex
	lastBody []byte
}

func newMockUpstream(t *testing.T, cfg upstreamConfig) *mockUpstream {
	t.Helper()
	m := &mockUpstream{}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := m.hits.Add(1)
		body, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		m.lastBody = body
		m.mu.Unlock()

		// Stall before writing any response header (ctx-aware, so a gateway timeout that cancels the
		// request lets this handler return promptly and srv.Close doesn't hang).
		if cfg.delayBeforeHeaders > 0 {
			sleepOrDone(r.Context(), cfg.delayBeforeHeaders)
		}

		if cfg.failFirstN > 0 && n <= int64(cfg.failFirstN) {
			http.Error(w, `{"error":"mock transient failure"}`, http.StatusInternalServerError)
			return
		}
		if cfg.statusCode != 0 {
			sb := cfg.statusBody
			if sb == "" {
				sb = `{"error":"mock upstream failure"}`
			}
			http.Error(w, sb, cfg.statusCode)
			return
		}

		if !cfg.stream {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, nonStreamBody(cfg.format, cfg.emitUsage))
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, ok := w.(http.Flusher)
		if !ok {
			return
		}
		flusher.Flush()

		if cfg.delayBeforeStart > 0 {
			sleepOrDone(r.Context(), cfg.delayBeforeStart)
		}
		start, content, end := framesFor(cfg.format)
		_, _ = io.WriteString(w, start)
		flusher.Flush()
		if cfg.hangAfterStart > 0 {
			sleepOrDone(r.Context(), cfg.hangAfterStart)
			return
		}
		if cfg.delayAfterStart > 0 {
			sleepOrDone(r.Context(), cfg.delayAfterStart)
		}
		_, _ = io.WriteString(w, content)
		flusher.Flush()
		if cfg.format == model.FormatOpenAIChat && m.shouldEmitUsageChunk(cfg, body) {
			_, _ = io.WriteString(w, chatStreamUsageChunk)
			flusher.Flush()
		}
		_, _ = io.WriteString(w, end)
		flusher.Flush()
	}))
	t.Cleanup(m.srv.Close)
	return m
}

func sleepOrDone(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

func (m *mockUpstream) URL() string { return m.srv.URL }
func (m *mockUpstream) Hits() int64 { return m.hits.Load() }
func (m *mockUpstream) shouldEmitUsageChunk(cfg upstreamConfig, forwardedBody []byte) bool {
	if !cfg.emitUsage {
		return false
	}
	if cfg.onlyUsageIfAsked {
		return bodyHasIncludeUsage(forwardedBody)
	}
	return true
}

func bodyHasIncludeUsage(body []byte) bool {
	var top struct {
		StreamOptions struct {
			IncludeUsage bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	if json.Unmarshal(body, &top) != nil {
		return false
	}
	return top.StreamOptions.IncludeUsage
}

func framesFor(format model.Format) (start, content, end string) {
	switch format {
	case model.FormatClaude:
		return "event: message_start\n" + `data: {"type":"message_start","message":{"usage":{"input_tokens":7}}}` + "\n\n",
			"event: content_block_delta\n" + `data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}` + "\n\n",
			"event: message_stop\n" + `data: {"type":"message_stop"}` + "\n\n"
	case model.FormatOpenAIResponses:
		return "event: response.created\n" + `data: {"type":"response.created"}` + "\n\n",
			"event: response.output_text.delta\n" + `data: {"type":"response.output_text.delta","delta":"hi"}` + "\n\n",
			"event: response.completed\n" + `data: {"type":"response.completed","response":{"usage":{"input_tokens":11,"output_tokens":5}}}` + "\n\n"
	case model.FormatGemini:
		return `data: {"candidates":[{"content":{"parts":[{"text":"a"}]}}]}` + "\n\n",
			`data: {"candidates":[{"content":{"parts":[{"text":"b"}]}}]}` + "\n\n",
			`data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":9,"candidatesTokenCount":4}}` + "\n\n"
	default:
		return `data: {"choices":[{"delta":{"role":"assistant"}}]}` + "\n\n",
			`data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n",
			"data: [DONE]\n\n"
	}
}

const chatStreamUsageChunk = `data: {"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":40,` +
	`"prompt_tokens_details":{"cached_tokens":30},"completion_tokens_details":{"reasoning_tokens":12}}}` + "\n\n"

func nonStreamBody(format model.Format, withUsage bool) string {
	switch format {
	case model.FormatClaude:
		if withUsage {
			return `{"type":"message","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":70,"cache_read_input_tokens":30,"output_tokens":20}}`
		}
		return `{"type":"message","content":[{"type":"text","text":"hi"}]}`
	case model.FormatOpenAIResponses:
		if withUsage {
			return `{"output":[],"status":"completed","usage":{"input_tokens":100,"output_tokens":20,"input_tokens_details":{"cached_tokens":30}}}`
		}
		return `{"output":[],"status":"completed"}`
	case model.FormatGemini:
		if withUsage {
			return `{"candidates":[{"content":{"parts":[{"text":"hi"}]}}],"usageMetadata":{"promptTokenCount":100,"candidatesTokenCount":20,"cachedContentTokenCount":30}}`
		}
		return `{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}`
	default:
		if withUsage {
			return `{"choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":30}}}`
		}
		return `{"choices":[{"message":{"content":"hi"}}]}`
	}
}

// ---- request construction ----

type aiCall struct {
	path    string
	headers map[string]string
	body    string
}

func callFor(format model.Format, modelName string, stream bool) aiCall {
	switch format {
	case model.FormatClaude:
		return aiCall{path: "/v1/messages", headers: map[string]string{"x-api-key": "user-secret"},
			body: mustJSON(map[string]any{"model": modelName, "stream": stream, "messages": []any{}})}
	case model.FormatOpenAIResponses:
		return aiCall{path: "/v1/responses", headers: map[string]string{"Authorization": "Bearer user-secret"},
			body: mustJSON(map[string]any{"model": modelName, "stream": stream, "input": "hi"})}
	case model.FormatGemini:
		method := "generateContent"
		if stream {
			method = "streamGenerateContent"
		}
		return aiCall{path: "/v1beta/models/" + modelName + ":" + method, headers: map[string]string{"x-goog-api-key": "user-secret"},
			body: mustJSON(map[string]any{"contents": []any{}})}
	default:
		return aiCall{path: "/v1/chat/completions", headers: map[string]string{"Authorization": "Bearer user-secret"},
			body: mustJSON(map[string]any{"model": modelName, "stream": stream, "messages": []any{}})}
	}
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// ---- OnEvent collection ----

// eventRecorder thread-safely collects the events emitted by OnEvent, for asserting the phase
// sequence.
type eventRecorder struct {
	mu     sync.Mutex
	events []optaris.Event
}

func (rec *eventRecorder) sink(ev optaris.Event) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.events = append(rec.events, ev)
}

func (rec *eventRecorder) snapshot() []optaris.Event {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	out := make([]optaris.Event, len(rec.events))
	copy(out, rec.events)
	return out
}

func (rec *eventRecorder) phases() []optaris.Phase {
	evs := rec.snapshot()
	ps := make([]optaris.Phase, len(evs))
	for i, e := range evs {
		ps[i] = e.Phase
	}
	return ps
}

func (rec *eventRecorder) completed() (optaris.Event, bool) {
	for _, e := range rec.snapshot() {
		if e.Phase == optaris.PhaseCompleted {
			return e, true
		}
	}
	return optaris.Event{}, false
}

func countPhase(evs []optaris.Event, p optaris.Phase) int {
	n := 0
	for _, e := range evs {
		if e.Phase == p {
			n++
		}
	}
	return n
}
