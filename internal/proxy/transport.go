// Package proxy implements "a single pass-through attempt against one upstream": same-format
// forwarding (target URL assembly, replacing only the auth header, request-body replay), failure
// and commit-line decisions on the upstream's native format per protocol, first-token timing,
// T1/T2/non-streaming timeouts, and feeds first-token / success-rate samples into the routing stats
// window.
//
// This package hits only **one** upstream, with no retry and no upstream switching — it wraps "one
// attempt" as Attempt, for the failover orchestration loop to reuse, for usage / output-speed
// extraction to plug into, and to fill the event attempt list via AttemptResult.
package proxy

import (
	"net"
	"net/http"
	"time"
)

// sharedTransport / sharedClient are a single process-wide connection pool. The connection-layer
// timeouts are **hard-coded, not exposed in the settings interface**, specifically: dial 10s, TLS
// handshake 10s, max idle conns per host 64, idle conn 90s.
//
// Client.Timeout is **deliberately unset**: T1/T2/non-streaming response timeouts are managed by
// Attempt with select+time.After; a client-level overall timeout would cut off a long streaming
// response outright.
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
