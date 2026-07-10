// Package idgen 只为引擎生成一次请求的关联 id。
//
// 资源 id（渠道 / 分组）与 API Key 密钥串的生成属使用方职责（配置与鉴权都在引擎外），
// 故引擎只需 NewRequestID 这一个产物。
package idgen

import (
	"crypto/rand"
	"encoding/base32"
)

// enc 用无填充的标准 base32（A-Z2-7，无 '=' 尾）：便于直接拼接前缀，长度恒定。
var enc = base32.StdEncoding.WithPadding(base32.NoPadding)

// randToken 读 nBytes 加密随机字节并 base32 编码。
//
// crypto/rand.Read 失败意味着操作系统熵源损坏——这是不可恢复的系统级故障，
// 继续返回弱随机远比直接崩溃危险，故 panic 而非吞掉错误。
func randToken(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		panic("idgen: crypto/rand 失败: " + err.Error())
	}
	return enc.EncodeToString(b)
}

// NewRequestID 生成一次请求的关联 id：req_ + 26 字符（128 bit）。当使用方未经
// RouteContext.RequestID 提供关联 id 时由引擎兜底生成，兼作观测事件与抓包的关联键。
func NewRequestID() string { return "req_" + randToken(16) }
