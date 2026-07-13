package optaris

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// errGeminiUnsupportedMethod means the method segment of the Gemini path is not generateContent /
// streamGenerateContent (including when no colon can be split out). serve uses it to return a 404 +
// Gemini NOT_FOUND envelope.
var errGeminiUnsupportedMethod = errors.New("optaris: unsupported Gemini method")

// extract pulls the request model and streaming flag out of the request. Dispatched by format:
//   - OpenAI Chat / Responses / Claude: parse model and stream from the buffered body (best-effort;
//     bad JSON leaves model empty, and later routing closes it out with a "no candidates" 400).
//   - Gemini: model comes from the path segment and streaming is decided by the method name, **not
//     the body**; an invalid method returns errGeminiUnsupportedMethod.
//
// Note: the engine does not extract "user credentials" — auth is the consumer's concern. The
// inbound auth header is read directly from the original request by the proxy to decide its
// passthrough position (see internal/proxy/request.go), so it need not be extracted here.
func extract(r *http.Request, format model.Format, body []byte) (modelName string, stream bool, err error) {
	if format == model.FormatGemini {
		return extractGemini(r)
	}
	modelName, stream = parseBodyModelStream(body)
	return modelName, stream, nil
}

// extractGemini cuts model and method out of the Gemini path. To avoid binding to the consumer's
// route mounting style, it prefers reading the ServeMux wildcard {modelAndMethod}, falling back to
// parsing after /models/ in URL.Path when unavailable (Go 1.22 ServeMux's {x} only matches a whole
// segment and cannot match a colon within a segment, so strings.Cut is used to split).
func extractGemini(r *http.Request) (modelName string, stream bool, err error) {
	mm := r.PathValue("modelAndMethod")
	if mm == "" {
		if idx := strings.LastIndex(r.URL.Path, "/models/"); idx >= 0 {
			mm = r.URL.Path[idx+len("/models/"):]
		}
	}
	m, method, ok := strings.Cut(mm, ":")
	if !ok || (method != "generateContent" && method != "streamGenerateContent") {
		return "", false, errGeminiUnsupportedMethod
	}
	return m, method == "streamGenerateContent", nil
}

// parseBodyModelStream best-effort parses model and stream from the JSON body of the first three
// formats.
func parseBodyModelStream(body []byte) (modelName string, stream bool) {
	var b struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	_ = json.Unmarshal(body, &b) // tolerate bad JSON: leaves model empty → later routing reports no candidates
	return b.Model, b.Stream
}

// extractSession is the engine's built-in per-format extraction of the session identifier (used
// only for session affinity: hitting the upstream prompt cache to save money). Returns "" when
// unavailable, from which the caller determines "affinity not enabled" and routing is unchanged.
// Dispatched by format — the two clients differ in where the session id lives:
//   - OpenAI Chat / Responses (Codex CLI): HTTP header session_id (the community is pushing to
//     rename it to session-id, so try both).
//   - Claude Messages (Claude Code): metadata.user_id in the body — a JSON object string whose
//     inner session_id we unwrap; stable within a session, changes across sessions.
//   - Gemini / others: no session concept, returns "".
//
// ⚠️ Field names risk version drift (depending on the client version); if they drift, the consumer
// can override via Hooks.ExtractSession without forking the engine.
func extractSession(r *http.Request, format model.Format, body []byte) string {
	switch format {
	case model.FormatOpenAIChat, model.FormatOpenAIResponses:
		if s := r.Header.Get("session_id"); s != "" {
			return s
		}
		return r.Header.Get("session-id")
	case model.FormatClaude:
		return parseClaudeSession(body)
	default: // Gemini
		return ""
	}
}

// parseClaudeSession best-effort parses the session identifier from the Claude body's
// metadata.user_id. Claude Code sets user_id to a JSON object string, e.g.
//
//	{"device_id":"...","account_uuid":"...","session_id":"ebf6a0f7-..."}
//
// so we unwrap the inner session_id when present. Otherwise — older/other clients put a plain
// opaque string there, or a JSON object without session_id — we fall back to the raw user_id
// verbatim (still stable within a session, which is all affinity needs). Tolerates bad JSON /
// missing fields by returning empty.
func parseClaudeSession(body []byte) string {
	var b struct {
		Metadata struct {
			UserID string `json:"user_id"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(body, &b)
	userID := b.Metadata.UserID
	if userID == "" {
		return ""
	}
	// Claude Code nests identifiers inside a JSON object string; unwrap the per-session id when
	// present, otherwise keep the raw user_id verbatim.
	var inner struct {
		SessionID string `json:"session_id"`
	}
	if err := json.Unmarshal([]byte(userID), &inner); err == nil && inner.SessionID != "" {
		return inner.SessionID
	}
	return userID
}
