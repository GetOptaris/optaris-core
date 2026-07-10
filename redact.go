package optaris

import (
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
)

// 抓包出口对鉴权类头 / URL key 的打码。body 始终明文（含 prompt 与上游返回），仅头与
// Gemini 的 ?key= 打码——高熵凭证不该随诊断数据外泄。移植自原网关的 captures 包。

// redactKeys 是需要打码的鉴权类请求头（CanonicalMIMEHeaderKey 规范化形式）：
// 用户侧的 Authorization / x-api-key（含终端用户 sk-），上游侧替换后的 Authorization /
// x-api-key / x-goog-api-key（含上游真实 key）。两个方向都过同一套规则。
var redactKeys = map[string]struct{}{
	"Authorization":  {},
	"X-Api-Key":      {},
	"X-Goog-Api-Key": {},
}

// redactHeader 克隆 h 并对鉴权类头打码（其余头原样保留）；body 不在此处理（保留原文）。
// h 为 nil 返回 nil。Clone 后改的是副本，绝不动调用方传入的原始 header。
func redactHeader(h http.Header) http.Header {
	if h == nil {
		return nil
	}
	out := h.Clone()
	for k, vs := range out {
		if _, ok := redactKeys[textproto.CanonicalMIMEHeaderKey(k)]; !ok {
			continue
		}
		for i, v := range vs {
			vs[i] = redactValue(v)
		}
	}
	return out
}

// redactValue 打码一个鉴权头值：识别并保留 "Bearer " 前缀，只打码其后的 token。
func redactValue(v string) string {
	const prefix = "Bearer "
	if strings.HasPrefix(v, prefix) {
		return prefix + maskToken(v[len(prefix):])
	}
	return maskToken(v)
}

// maskToken 保留 token 前后各 4 位、中间用 **** 代替；长度 <= 8 的整体打码成 ****（空串保持空）。
func maskToken(s string) string {
	if s == "" {
		return ""
	}
	if len(s) <= 8 {
		return "****"
	}
	return s[:4] + "****" + s[len(s)-4:]
}

// redactURLKey 打码 URL query 里的 key 参数（Gemini 上游凭证走 ?key=<上游真实 key>）。
// 无 key 参数或解析失败时原样返回。
func redactURLKey(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	q := u.Query()
	if q.Get("key") == "" {
		return raw
	}
	q.Set("key", maskToken(q.Get("key")))
	u.RawQuery = q.Encode()
	return u.String()
}
