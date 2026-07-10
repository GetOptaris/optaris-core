package proxy

import (
	"net/http"
	"net/textproto"
)

// HeaderRequestID 是网关在每个成功响应（流式提交 / 非流式成功）上回写的请求 ID 头：
// 值为本次请求的 rc.ReqID（req_ 前缀），供客户端与服务端事件 / 抓包按同一 id 关联排查。
const HeaderRequestID = "X-Optaris-Request-Id"

// hopByHop 是逐跳头集合：只对单段连接有意义，原样透传给下游会破坏连接 / 分块语义。
// 键为 textproto.CanonicalMIMEHeaderKey 规范化后的形式。
var hopByHop = map[string]struct{}{
	"Connection":          {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {}, // "TE" 规范化后即 "Te"
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

// stripHopByHopRequestHeaders 从转发用的请求头里剔除逐跳头与残留 Content-Length，与响应侧
// copyRespHeaders 对称：
//   - 逐跳头：只对单段连接有意义，转发给上游会破坏连接 / 分块语义（如透传 Connection: close
//     会害掉上游连接复用、残留 Transfer-Encoding 会与 Transport 自管的分块冲突）。
//   - Content-Length：body 用缓冲重放，长度交 net/http 按 req.ContentLength 自行设置，残留旧值
//     可能与实际不符。
//
// 不剥 Content-Encoding——请求 body 原样重放，其编码标记须随之保留（与响应侧相反）。
// hopByHop 的键已是 CanonicalMIMEHeaderKey 规范化形式，h.Del 也会规范化入参，故按集合逐个删即可。
func stripHopByHopRequestHeaders(h http.Header) {
	for k := range hopByHop {
		h.Del(k)
	}
	h.Del("Content-Length")
}

// copyRespHeaders 把上游响应头复制给下游 ResponseWriter，剔除逐跳头与 Content-Length /
// Content-Encoding：
//   - Content-Encoding：删了用户 Accept-Encoding 后 Transport 透明解压会自动移除它，但仍
//     显式跳过最稳妥（我们手里是解压后的明文）。
//   - Content-Length：流式本就没有；非流式手里是解压后明文、长度多半与上游原值不符——手动
//     设置会截断 / 挂起，交给 net/http 按实际写入字节自动决定。
//
// 流式提交与非流式成功共用。须在 WriteHeader 之前调用。
// requestID 非空时注入 X-Optaris-Request-Id 头（用 Set 覆盖上游同名头）。
func copyRespHeaders(w http.ResponseWriter, resp *http.Response, requestID string) {
	dst := w.Header()
	for k, vs := range resp.Header {
		ck := textproto.CanonicalMIMEHeaderKey(k)
		if _, hop := hopByHop[ck]; hop {
			continue
		}
		if ck == "Content-Length" || ck == "Content-Encoding" {
			continue
		}
		for _, v := range vs {
			dst.Add(ck, v)
		}
	}
	if requestID != "" {
		dst.Set(HeaderRequestID, requestID)
	}
}
