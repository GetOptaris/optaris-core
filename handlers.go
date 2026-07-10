package optaris

import (
	"net/http"

	"github.com/getoptaris/optaris-core/model"
)

// The four data-plane entry points, one http.Handler per inbound format, all sharing the same serve
// pipeline internally. The consumer mounts them on its own mux, wraps them with its own auth
// middleware, and injects RouteContext via WithRoute in that middleware.
//
// Suggested mount paths (matching each SDK's native path):
//   - OpenAIChatHandler      → POST /v1/chat/completions
//   - OpenAIResponsesHandler → POST /v1/responses
//   - ClaudeHandler          → POST /v1/messages
//   - GeminiHandler          → POST /v1beta/models/{modelAndMethod}
//
// Gemini's model:method is parsed from the path: it supports both the ServeMux wildcard mount above
// and mounting under an arbitrary prefix (falling back to parsing after /models/ in URL.Path, see
// extractGemini).

// OpenAIChatHandler returns the handler for the OpenAI Chat Completions format.
func (e *Engine) OpenAIChatHandler() http.Handler { return e.handlerFor(model.FormatOpenAIChat) }

// OpenAIResponsesHandler returns the handler for the OpenAI Responses format.
func (e *Engine) OpenAIResponsesHandler() http.Handler {
	return e.handlerFor(model.FormatOpenAIResponses)
}

// ClaudeHandler returns the handler for the Claude Messages format.
func (e *Engine) ClaudeHandler() http.Handler { return e.handlerFor(model.FormatClaude) }

// GeminiHandler returns the handler for the Gemini generateContent / streamGenerateContent format.
func (e *Engine) GeminiHandler() http.Handler { return e.handlerFor(model.FormatGemini) }

func (e *Engine) handlerFor(format model.Format) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.serve(w, r, format)
	})
}
