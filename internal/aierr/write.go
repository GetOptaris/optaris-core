package aierr

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/getoptaris/optaris-core/model"
)

// Write 用「用户所用格式自身的错误信封」写出一个**带状态码**的失败响应。**只给 /v1/*、
// /v1beta/* 用**，与管理接口的 adminerr 网关 JSON 错误结构互不混用。
//
// httpStatus 同时用于 WriteHeader 与 Gemini 信封里的 code 数字；kind 决定各格式的
// type / status 取值。用于提交前（尚未写过响应头）的失败：401/400/413/404 与提交前全败的 502。
func Write(w http.ResponseWriter, format model.Format, httpStatus int, kind Kind, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	if err := json.NewEncoder(w).Encode(envelopeFor(format, httpStatus, kind, message)); err != nil {
		slog.Error("写出 AI 错误响应失败", "format", format, "status", httpStatus, "err", err)
	}
}

// WriteStream 在**已提交**的 SSE 流上写出格式内错误后即终止（提交后中途失败：流断 / 漏结束
// 事件 / T2 空闲超时）。此时响应头与 200 状态码早已写出，**不能**再写状态码——只往流里追加一帧
// 错误事件。语义恒为 Upstream（HTTP 含义 502，仅用于 Gemini 信封的 code 数字）。
//
// 各格式流内错误形态：
//   - Claude：event: error + data:{信封}
//   - OpenAI（Chat/Responses）：data:{信封}，发出后即断开、**不再发 [DONE]**
//   - Gemini SSE：data:{信封}
//
// 此处**只报当前这一个上游**的中途失败，不带「全部上游错误」（后者仅用于提交前全败的 502）。
// 写完即 Flush（若 w 支持），确保错误帧立刻抵达用户。
func WriteStream(w http.ResponseWriter, format model.Format, message string) {
	payload, err := json.Marshal(envelopeFor(format, http.StatusBadGateway, Upstream, message))
	if err != nil {
		slog.Error("序列化流内错误信封失败", "format", format, "err", err)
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
		slog.Error("写出流内错误失败", "format", format, "err", err)
		return
	}
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}
