// Package aierr is the single source of truth for "AI API error envelopes": it centralizes the
// OpenAI (shared by Chat/Responses) / Claude / Gemini error structures and rendering logic in one
// place, reused by two kinds of callers without forming a circular dependency:
//   - internal/aiapi: pre-flight failures (401/400/413/404) and the pre-commit all-failed 502,
//     writing "status code + envelope" via Write.
//   - internal/proxy: post-commit mid-stream failure, writing an "in-format error" onto the
//     already-committed SSE stream via WriteStream.
//
// Don't mix the two error structures: /admin/* uses internal/adminerr's gateway
// JSON error structure; only /v1/*, /v1beta/* use this package's format envelopes.
package aierr

import "github.com/getoptaris/optaris-core/model"

// Kind is the semantic category of "the request cannot be served". The same kind renders into the
// values each client / SDK conventionally uses across the three envelopes (type / code / status);
// see the three helpers below for the mapping.
type Kind int

const (
	Unauthorized    Kind = iota // 401: key does not exist / has been disabled
	InvalidArgument             // 400 / 413: dangling group / empty group with no candidates / request body exceeds limit
	NotFound                    // 404: method not supported by Gemini
	Upstream                    // 502: all upstreams failed / overall timeout / post-commit mid-stream failure
)

// openAIError is the error envelope shared by OpenAI Chat / Responses:
// {"error":{"message","type","code","param":null}}.
type openAIError struct {
	Error openAIErrorBody `json:"error"`
}
type openAIErrorBody struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Code    *string `json:"code"`  // "invalid_api_key" for 401; null otherwise
	Param   any     `json:"param"` // always null
}

// claudeError is the Claude Messages error envelope: {"type":"error","error":{"type","message"}}.
type claudeError struct {
	Type  string          `json:"type"` // always "error"
	Error claudeErrorBody `json:"error"`
}
type claudeErrorBody struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

// geminiError is the Gemini error envelope: {"error":{"code":<int>,"message","status"}}.
type geminiError struct {
	Error geminiErrorBody `json:"error"`
}
type geminiErrorBody struct {
	Code    int    `json:"code"` // number consistent with HTTP
	Message string `json:"message"`
	Status  string `json:"status"`
}

// envelopeFor builds the serializable value of the corresponding envelope by format and kind.
// httpStatus is used for Gemini's code number.
func envelopeFor(format model.Format, httpStatus int, kind Kind, message string) any {
	switch format {
	case model.FormatClaude:
		return claudeError{Type: "error", Error: claudeErrorBody{Type: claudeErrType(kind), Message: message}}
	case model.FormatGemini:
		return geminiError{Error: geminiErrorBody{Code: httpStatus, Message: message, Status: geminiErrStatus(kind)}}
	default: // OpenAI Chat / Responses
		typ, code := openAIErrType(kind)
		return openAIError{Error: openAIErrorBody{Message: message, Type: typ, Code: code, Param: nil}}
	}
}

// openAIErrType returns the OpenAI envelope's type and code (when code is nil it serializes to
// null).
func openAIErrType(kind Kind) (typ string, code *string) {
	switch kind {
	case Unauthorized:
		c := "invalid_api_key"
		return "invalid_request_error", &c
	case Upstream:
		return "api_error", nil
	default: // InvalidArgument / NotFound
		return "invalid_request_error", nil
	}
}

// claudeErrType returns the Claude envelope's error.type.
func claudeErrType(kind Kind) string {
	switch kind {
	case Unauthorized:
		return "authentication_error"
	case Upstream:
		return "api_error"
	default:
		return "invalid_request_error"
	}
}

// geminiErrStatus returns the Gemini envelope's status.
func geminiErrStatus(kind Kind) string {
	switch kind {
	case Unauthorized:
		return "UNAUTHENTICATED"
	case NotFound:
		return "NOT_FOUND"
	case Upstream:
		return "UNAVAILABLE"
	default:
		return "INVALID_ARGUMENT"
	}
}
