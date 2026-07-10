package optaris

import (
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/internal/affinity"
	"github.com/getoptaris/optaris-core/model"
)

// Hooks are the very few **optional** behavior hooks, all with built-in defaults. Unlike
// RouteContext (which must be injected), these are the seams where "the engine has a sensible
// default, but the consumer can override it".
type Hooks struct {
	// ExtractSession overrides the engine's built-in per-format session-identifier extraction logic.
	// Leave nil to use the built-in default (OpenAI uses the session_id/session-id header; Claude uses
	// body metadata.user_id; Gemini has none). When client fields drift across versions, the consumer
	// can use it to adapt without forking the engine. Only called when RouteContext.SessionID is
	// empty.
	ExtractSession func(format model.Format, r *http.Request, body []byte) string
}

// Option is an optional configuration item for New.
type Option func(*options)

type options struct {
	now      func() time.Time
	hooks    Hooks
	affinity affinity.Store
}

// WithClock injects the clock (defaults to time.Now). Tests can inject a fake clock to drive
// T1/T2/T3, cooldowns, and the stats window.
func WithClock(now func() time.Time) Option {
	return func(o *options) {
		if now != nil {
			o.now = now
		}
	}
}

// WithHooks sets the optional behavior hooks.
func WithHooks(h Hooks) Option {
	return func(o *options) { o.hooks = h }
}

// WithAffinityStore injects a custom session-affinity ledger (defaults to the in-process memory
// implementation). Reserved for multi-instance sharing (Redis etc.): swap the implementation and
// the engine's routing logic is unchanged.
func WithAffinityStore(s affinity.Store) Option {
	return func(o *options) { o.affinity = s }
}
