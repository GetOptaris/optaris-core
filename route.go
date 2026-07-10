package optaris

import "context"

// RouteContext 是使用方为**单次请求**注入的路由上下文，替代了传统网关的 token 机制。
// 使用方在自己的中间件里（鉴权 / 查库 / 算配额之后）把它经 WithRoute 塞进 r.Context()，
// 引擎的 Handler 用 RouteFrom 取出。前端类比：WithRoute 是 React Context 的 Provider，
// 引擎 Handler 是 useContext 的消费者。
type RouteContext struct {
	// GroupID 必填：本次请求路由到哪个分组。空 / 不存在则引擎回一个格式内错误（fail-loud）。
	GroupID string

	// RequestID 选填：使用方自己的关联 id。留空则引擎生成。原样回显为 Event.ReqID，
	// 使用方据此把 OnEvent 回调映射回「哪个用户消费」（记账全在使用方侧）。
	RequestID string

	// SessionID 选填：会话亲和标识。留空则引擎按请求格式自行提取（见 Hooks.ExtractSession）。
	SessionID string
}

// routeKey 是私有的 context key 类型，避免与其它包的 context 值碰撞。
type routeKey struct{}

// WithRoute 把 RouteContext 塞进 ctx，供引擎 Handler 取用。
func WithRoute(ctx context.Context, rc RouteContext) context.Context {
	return context.WithValue(ctx, routeKey{}, rc)
}

// RouteFrom 从 ctx 取出使用方注入的 RouteContext；未注入时 ok=false。
func RouteFrom(ctx context.Context) (RouteContext, bool) {
	rc, ok := ctx.Value(routeKey{}).(RouteContext)
	return rc, ok
}
