package optaris

import (
	"net/http"

	"github.com/getoptaris/optaris-core/model"
)

// 四个数据面入口，每种入站格式一个 http.Handler，内部共用同一条 serve 管道。使用方把它们挂到
// 自己的 mux 上、外面套自己的鉴权中间件，并在中间件里用 WithRoute 注入 RouteContext。
//
// 建议挂载路径（与各家 SDK 的原生路径一致）：
//   - OpenAIChatHandler      → POST /v1/chat/completions
//   - OpenAIResponsesHandler → POST /v1/responses
//   - ClaudeHandler          → POST /v1/messages
//   - GeminiHandler          → POST /v1beta/models/{modelAndMethod}
//
// Gemini 的 model:method 从 path 解析：既支持上面的 ServeMux 通配挂载，也支持任意前缀挂载
// （从 URL.Path 的 /models/ 之后回落解析，见 extractGemini）。

// OpenAIChatHandler 返回 OpenAI Chat Completions 格式的处理器。
func (e *Engine) OpenAIChatHandler() http.Handler { return e.handlerFor(model.FormatOpenAIChat) }

// OpenAIResponsesHandler 返回 OpenAI Responses 格式的处理器。
func (e *Engine) OpenAIResponsesHandler() http.Handler {
	return e.handlerFor(model.FormatOpenAIResponses)
}

// ClaudeHandler 返回 Claude Messages 格式的处理器。
func (e *Engine) ClaudeHandler() http.Handler { return e.handlerFor(model.FormatClaude) }

// GeminiHandler 返回 Gemini generateContent / streamGenerateContent 格式的处理器。
func (e *Engine) GeminiHandler() http.Handler { return e.handlerFor(model.FormatGemini) }

func (e *Engine) handlerFor(format model.Format) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.serve(w, r, format)
	})
}
