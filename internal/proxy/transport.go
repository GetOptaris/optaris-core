// Package proxy 实现「对单个上游的一次直通尝试」：同格式转发（目标 URL 拼接、仅替换鉴权
// 头、请求体重放）、按协议在上游原生格式上做失败判定与提交线判定、首 token 计时、
// T1/T2/非流式超时，并把首 token / 成功率样本喂入路由统计窗口。
//
// 本包只打**一个**上游、不重试不换上游——把「一次尝试」封装成 Attempt，供失败转移编排循环
// 复用、usage / 输出速度提取接入、用 AttemptResult 填事件尝试列表。
package proxy

import (
	"net"
	"net/http"
	"time"
)

// sharedTransport / sharedClient 是进程内共享的一份连接池。连接层超时**写死、不进设置接口**，
// 具体为：拨号 10s、TLS 握手 10s、每 host 最大空闲连接 64、空闲连接 90s。
//
// 故意**不设** Client.Timeout：T1/T2/非流式响应超时由 Attempt 用 select+time.After 自管；
// client 级总超时会把长流式响应一刀切断。
var sharedTransport = &http.Transport{
	Proxy: http.ProxyFromEnvironment,
	DialContext: (&net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext,
	ForceAttemptHTTP2:   true,
	MaxIdleConnsPerHost: 64,
	TLSHandshakeTimeout: 10 * time.Second,
	IdleConnTimeout:     90 * time.Second,
}

var sharedClient = &http.Client{Transport: sharedTransport}
