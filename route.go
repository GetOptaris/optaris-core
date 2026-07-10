package optaris

import "context"

// RouteContext is the routing context the consumer injects for a **single request**, replacing the
// token mechanism of a traditional gateway. The consumer stuffs it into r.Context() via WithRoute
// in its own middleware (after auth / DB lookup / quota calculation), and the engine's Handler
// pulls it out via RouteFrom. Frontend analogy: WithRoute is a React Context Provider, and the
// engine Handler is the useContext consumer.
type RouteContext struct {
	// GroupID is required: which group this request routes to. Empty / nonexistent makes the engine
	// return an in-format error (fail-loud).
	GroupID string

	// RequestID is optional: the consumer's own correlation id. Left empty, the engine generates one.
	// Echoed verbatim as Event.ReqID, from which the consumer maps OnEvent callbacks back to "which
	// user consumed" (billing lives entirely on the consumer side).
	RequestID string

	// SessionID is optional: the session-affinity identifier. Left empty, the engine extracts it
	// itself per request format (see Hooks.ExtractSession).
	SessionID string
}

// routeKey is the private context key type, avoiding collisions with other packages' context
// values.
type routeKey struct{}

// WithRoute stuffs the RouteContext into ctx for the engine Handler to use.
func WithRoute(ctx context.Context, rc RouteContext) context.Context {
	return context.WithValue(ctx, routeKey{}, rc)
}

// RouteFrom pulls the consumer-injected RouteContext out of ctx; ok=false when none was injected.
func RouteFrom(ctx context.Context) (RouteContext, bool) {
	rc, ok := ctx.Value(routeKey{}).(RouteContext)
	return rc, ok
}
