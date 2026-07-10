// Package cache is the in-process memory cache layer for config-type data (channels / groups),
// realizing the "hot path reads memory only" convention: every AI request's routing and scoring
// only read the immutable snapshot here, never touching any storage on the request path.
//
// The engine does not touch persistence: the snapshot's contents are loaded wholesale by the
// consumer via Replace (corresponding to the public API's LoadConfig), and storing / loading
// happens entirely on the consumer's side.
//
// Design point — **atomic snapshot**: the read path fetches the current *Snapshot lock-free
// via atomic.Pointer, O(1); when loading new config it builds a brand-new snapshot and swaps
// the pointer wholesale, so it "takes effect immediately" and "does not affect in-flight requests"
// (an in-flight request fetches the snapshot once at the entry point and reuses the same one for
// its whole lifecycle).
package cache

import (
	"sync/atomic"

	"github.com/getoptaris/optaris-core/model"
)

// Cache holds the current config snapshot. Reads go through snap (lock-free); writes (Replace)
// build a new snapshot and atomically swap the pointer.
type Cache struct {
	snap atomic.Pointer[Snapshot]
}

// New builds the cache and puts in an empty snapshot as a placeholder, guaranteeing Current()
// does not return nil even before the first Replace.
func New() *Cache {
	c := &Cache{}
	c.snap.Store(emptySnapshot())
	return c
}

// Current fetches the current snapshot. For the read path only: lock-free, O(1). A request should
// fetch the snapshot once at the entry point and reuse the same one for its whole lifecycle, so
// it sees a consistent view (even if there is a concurrent Replace in the meantime).
func (c *Cache) Current() *Snapshot { return c.snap.Load() }

// Replace swaps the current snapshot wholesale with a brand-new config (atomic). Called by the
// engine's LoadConfig. Build new snapshot → atomic pointer swap: the old snapshot held by
// in-flight requests is unaffected, and new requests see the new config immediately.
func (c *Cache) Replace(channels []model.Channel, groups []model.Group) {
	c.snap.Store(buildSnapshot(channels, groups))
}
