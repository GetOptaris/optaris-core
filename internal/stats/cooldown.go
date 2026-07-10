package stats

import (
	"sync"
	"time"
)

// Cooldown maintains cooldown state at (channel, model) granularity: while a pair is cooling down,
// routing's candidate filtering excludes it. Pure in-memory, concurrency-safe, using the same
// injected clock.
//
// Responsibility boundary (three methods):
//   - Set: failover writes the cooldown deadline after "all N+1 attempts failed".
//   - Cooled: queried during routing candidate filtering; returns true while cooling down.
//   - Clear: failover clears it when "all candidates are cooled down with none available", granting
//     one re-probe chance.
//
// Expiry is lazy: once the deadline is reached Cooled naturally returns false and deletes the key
// along the way (no background GC).
type Cooldown struct {
	mu    sync.Mutex
	until map[key]time.Time
	clock func() time.Time
}

// NewCooldown constructs the cooldown component. When clock is nil it uses time.Now.
func NewCooldown(clock func() time.Time) *Cooldown {
	if clock == nil {
		clock = time.Now
	}
	return &Cooldown{
		until: make(map[key]time.Time),
		clock: clock,
	}
}

// Set marks (channel, model) as cooled down until the until instant (called by failover).
func (c *Cooldown) Set(channelID, model string, until time.Time) {
	c.mu.Lock()
	c.until[key{channelID, model}] = until
	c.mu.Unlock()
}

// Cooled reports whether (channel, model) is currently cooling down (called by routing). Only now <
// until counts as cooling down; now == until is treated as released (cooldown lasts "up to this
// instant"). Expired entries are deleted along the way.
func (c *Cooldown) Cooled(channelID, model string) bool {
	now := c.clock()
	k := key{channelID, model}

	c.mu.Lock()
	defer c.mu.Unlock()

	until, ok := c.until[k]
	if !ok {
		return false
	}
	if !now.Before(until) { // now >= until → expired
		delete(c.until, k)
		return false
	}
	return true
}

// Clear immediately releases the cooldown of (channel, model) (called by failover).
func (c *Cooldown) Clear(channelID, model string) {
	c.mu.Lock()
	delete(c.until, key{channelID, model})
	c.mu.Unlock()
}
