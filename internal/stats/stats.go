// Package stats is runtime statistics: it maintains a time-bucketed sliding window (Window) of
// success rate / first-token time / output speed per (channel, model) pair, plus upstream cooldown
// state (Cooldown).
//
// This kind of data is the opposite of config-type data (internal/cache): written extremely
// frequently, but purely in-memory, not persisted, local to each instance, and naturally rebuilt
// after a restart via "cold-start optimistic defaults". Therefore it does not use cache's
// atomic.Pointer whole-snapshot reload model, but fine-grained short critical sections with
// sync.Mutex + map.
//
// Three external seams (called directly by the proxy / failover / routing):
//   - Window.Record(channelID, model, Sample): the entry point where the proxy feeds in a real
//     sample after each attempt ends.
//   - Cooldown.Set/Clear: failover writes / clears the cooldown when all N+1 attempts fail / all
//     candidates are cooled down.
//   - Cooldown.Cooled: excludes cooled-down (channel, model) during routing candidate filtering.
//
// See internal/router for how scoring consumes the window metrics.
package stats

// Sample is the statistical sample of one "attempt made to an upstream", fed by the proxy after
// each attempt ends into Window.Record.
//
// Field semantics:
//   - Success: whether this attempt "passed the commit line and finished completely and normally".
//     Every attempt counts toward the success-rate denominator, including the N retries on the same
//     upstream and attempts that failed before the commit line.
//   - FirstTokenMs / OutputTokens / DurationMs: produced for streaming only; left nil for
//     non-streaming.
//   - DurationMs = last content-event instant − first content-event instant (not the end-event
//     instant), used to compute speed; it is 0 when there is only one content event (first and last
//     in the same frame), and this sample's speed term is skipped.
type Sample struct {
	Success      bool
	FirstTokenMs *int64 // first-token response time (ms), streaming only
	OutputTokens *int64 // output tokens from upstream usage, streaming only
	DurationMs   *int64 // last content instant − first content instant (ms), used to compute speed, streaming only
	Stream       bool   // whether it is a streaming attempt
}

// Metrics is the aggregated metrics of a given (channel, model) within the current window, consumed
// by router scoring.
//
// Each of the three dynamic metrics carries a "has sample" bit: when HasXxx=false the corresponding
// value is meaningless (cold start / that kind of sample is missing, e.g. no first-token / speed
// sample when there are only non-streaming attempts), and router must treat it as "optimal"
// (normalized n=1) and must not let it participate in that metric's min/max computation.
type Metrics struct {
	SuccessRate   float64 // ∈ [0,1]
	HasSuccess    bool
	FirstTokenMs  float64 // milliseconds, mean of streaming samples within the window
	HasFirstToken bool
	OutSpeed      float64 // tokens/second, mean tps of samples within the window
	HasOutSpeed   bool
}

// key is the (channel, model) pair, shared by Window and Cooldown as the map key.
type key struct {
	channelID string
	model     string
}
