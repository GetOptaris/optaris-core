package proxy

import (
	"bytes"
	"context"
	"net/http"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// buildUpstreamRequest 把用户请求改写成发往渠道上游的请求：
//   - URL = 去尾斜杠(渠道 BaseURL) + 收到请求的完整 path + 处理后的 query。
//   - query 原样透传，仅 Gemini 把 ?key= 换成渠道 key、并在流式时确保 alt=sse。
//   - headers 原样透传，仅替换鉴权位、位置不变；**删除 Accept-Encoding**（交还 Transport
//     自动 gzip 协商 + 透明解压，否则我们透传上去的 Accept-Encoding 会让 Transport 不解压，
//     拿到 gzip 压缩的 SSE 流直接解析失败）。
//   - body 用缓冲重放（bytes.NewReader）。调用方传入「转发用 body」：非 OpenAI-Chat-流式即
//     in.Body 原样；OpenAI Chat 流式则是注入 include_usage 后的 body（attempt_stream 现算、
//     不覆盖 in.Body 缓冲）。bytes.NewReader 让 http 按其长度自动设 Content-Length。
//   - 用传入 ctx 作请求 context（调用方用用户请求 ctx 的子 ctx，客户端断连即取消上游）。
func buildUpstreamRequest(ctx context.Context, in Input, body []byte) (*http.Request, error) {
	target := strings.TrimRight(in.Channel.BaseURL, "/") + in.Original.URL.Path
	if rq := buildQuery(in); rq != "" {
		target += "?" + rq
	}

	req, err := http.NewRequestWithContext(ctx, in.Original.Method, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	// 原样复制用户 header，再做两步剥离。
	req.Header = in.Original.Header.Clone()
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	// 1) 剥请求方向的逐跳头 + 残留 Content-Length（与响应侧 copyRespHeaders 对称）。
	stripHopByHopRequestHeaders(req.Header)
	// 2) 剥 Accept-Encoding：压缩协商交还 Transport（自动 gzip + 透明解压），否则透传上去会让
	//    Transport 不解压、拿到 gzip 压缩的 SSE 流直接解析失败。
	req.Header.Del("Accept-Encoding")

	// 仅替换鉴权凭证、位置不变；其余 header 原样透传。
	applyAuth(req, in)
	return req, nil
}

// buildQuery 产出转发用的 query string。非 Gemini 原样透传；Gemini 把 ?key= 换成渠道 key、
// 并在流式（streamGenerateContent）且未带 alt=sse 时注入 alt=sse（强制上游回 SSE，否则返回
// 的是流式 JSON 数组，SSE 分帧器不认）。非流式 generateContent 不注入。
func buildQuery(in Input) string {
	if in.Format != model.FormatGemini {
		return in.Original.URL.RawQuery // 原样透传
	}
	q := in.Original.URL.Query()
	if q.Has("key") {
		q.Set("key", in.Channel.APIKey)
	}
	if in.Stream && q.Get("alt") != "sse" {
		q.Set("alt", "sse")
	}
	return q.Encode()
}

// applyAuth 把鉴权凭证替换成渠道 api key、位置不变（按格式）：
//   - OpenAI Chat / Responses：Authorization: Bearer <key>
//   - Claude：透传用户用的鉴权头——用户用哪个头，转发就用哪个头（值换成渠道 key）。
//     x-api-key 优先（与 extract 的回落顺序一致）、缺失才用 Authorization: Bearer；同时
//     清掉未使用的另一个鉴权头，防止用户的网关 Key 经它泄漏给上游。
//   - Gemini：?key= 已在 buildQuery 换过；若用户用的是 x-goog-api-key 头则在此换。
func applyAuth(req *http.Request, in Input) {
	switch in.Format {
	case model.FormatGemini:
		if req.Header.Get("x-goog-api-key") != "" {
			req.Header.Set("x-goog-api-key", in.Channel.APIKey)
		}
	case model.FormatClaude:
		if req.Header.Get("x-api-key") != "" {
			req.Header.Set("x-api-key", in.Channel.APIKey)
			req.Header.Del("Authorization")
		} else {
			req.Header.Set("Authorization", "Bearer "+in.Channel.APIKey)
			req.Header.Del("x-api-key")
		}
	default: // OpenAI Chat / Responses
		req.Header.Set("Authorization", "Bearer "+in.Channel.APIKey)
	}
}
