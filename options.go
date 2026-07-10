package optaris

import (
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/internal/affinity"
	"github.com/getoptaris/optaris-core/model"
)

// Hooks 是极少数**可选**的行为 hook，均有内置默认。与 RouteContext（必填注入）不同，
// 这些是「引擎有合理默认、但可被使用方覆盖」的口子。
type Hooks struct {
	// ExtractSession 覆盖引擎内置的按格式提取会话标识的逻辑。留 nil 用内置默认
	// （OpenAI 走 header session_id/session-id；Claude 走 body metadata.user_id；
	// Gemini 无）。当客户端字段随版本漂移时，使用方可用它适配而无需 fork 引擎。
	// 仅当 RouteContext.SessionID 为空时才会被调用。
	ExtractSession func(format model.Format, r *http.Request, body []byte) string
}

// Option 是 New 的可选配置项。
type Option func(*options)

type options struct {
	now      func() time.Time
	hooks    Hooks
	affinity affinity.Store
}

// WithClock 注入时钟（默认 time.Now）。测试可注入假时钟驱动 T1/T2/T3、冷却与统计窗口。
func WithClock(now func() time.Time) Option {
	return func(o *options) {
		if now != nil {
			o.now = now
		}
	}
}

// WithHooks 设置可选行为 hook。
func WithHooks(h Hooks) Option {
	return func(o *options) { o.hooks = h }
}

// WithAffinityStore 注入自定义会话亲和账本（默认进程内存实现）。为多实例共享
// （Redis 等）预留：换实现即可，引擎路由逻辑不变。
func WithAffinityStore(s affinity.Store) Option {
	return func(o *options) { o.affinity = s }
}
