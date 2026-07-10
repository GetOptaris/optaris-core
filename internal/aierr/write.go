package aierr

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/getoptaris/optaris-core/model"
)

// Write writes a failure response **with a status code** using "the error envelope of the format
// the user is using". **Only for /v1/*, /v1beta/***, never mixed with the admin interface's
// adminerr gateway JSON error structure.
//
// httpStatus is used both for WriteHeader and for the code number in the Gemini envelope; kind
// decides each format's type / status values. Used for pre-commit failures (before any response
// header has been written): 401/400/413/404 and the pre-commit all-failed 502.
func Write(w http.ResponseWriter, format model.Format, httpStatus int, kind Kind, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	if err := json.NewEncoder(w).Encode(envelopeFor(format, httpStatus, kind, message)); err != nil {
		slog.Error("failed to write AI error response", "format", format, "status", httpStatus, "err", err)
	}
}

// WriteStream writes an in-format error onto an **already-committed** SSE stream and then
// terminates (post-commit mid-stream failure: stream broken / missing end event / T2 idle timeout).
// At this point the response header and 200 status code have long been written, so it **cannot**
// write a status code again — it only appends one error event frame to the stream. The semantics
// are always Upstream (HTTP meaning 502, used only for the code number in the Gemini envelope).
//
// In-stream error shapes per format:
//   - Claude: event: error + data:{envelope}
//   - OpenAI (Chat/Responses): data:{envelope}, disconnects right after sending, **no more [DONE]**
//   - Gemini SSE: data:{envelope}
//
// Here it **reports only this one current upstream**'s mid-stream failure, not carrying "all
// upstream errors" (the latter is only used for the pre-commit all-failed 502). It Flushes right
// after writing (if w supports it), ensuring the error frame reaches the user immediately.
func WriteStream(w http.ResponseWriter, format model.Format, message string) {
	payload, err := json.Marshal(envelopeFor(format, http.StatusBadGateway, Upstream, message))
	if err != nil {
		slog.Error("failed to marshal in-stream error envelope", "format", format, "err", err)
		return
	}

	var frame []byte
	if format == model.FormatClaude {
		frame = append(frame, "event: error\n"...)
	}
	frame = append(frame, "data: "...)
	frame = append(frame, payload...)
	frame = append(frame, "\n\n"...)

	if _, err := w.Write(frame); err != nil {
		slog.Error("failed to write in-stream error", "format", format, "err", err)
		return
	}
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}
