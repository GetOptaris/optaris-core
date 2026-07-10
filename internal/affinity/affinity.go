// Package affinity maintains the "session → upstream channel" affinity ledger (sticky session); its
// sole purpose is to let clients carrying a session identifier (Claude Code / Codex CLI) hit the
// upstream prompt cache as much as possible within one session to save money. It is mutable at
// runtime, concurrency-safe, and uses an injectable clock.
//
// It is positioned as a best-effort side path: requests with no session are neither written nor
// read here, so their behavior is entirely unchanged. The ledger only records "which channel the
// (group, session) last succeeded on"; whether it is still usable is left entirely to the routing
// candidate set (not in the candidate set ≡ unusable), so this package knows nothing of enabled /
// cooled / supportsModel semantics — zero routing coupling.
//
// The current implementation is the in-memory Memory; the Store interface is reserved for a
// multi-instance shared implementation (Redis, etc.) — when that lands, only the implementation
// swaps, the selectNext / Bind call sites stay put. Across instances the per-instance local ledgers
// don't share, and the worst case is merely a discounted cache hit rate, not an error.
package affinity

import (
	"sync"
	"time"
)

// Store is the abstraction of the "(group, session) → upstream channel" affinity ledger.
type Store interface {
	// Lookup returns the channelID currently bound to (group, session); no binding / already expired
	// returns ok=false.
	Lookup(group, session string) (channelID string, ok bool)
	// Bind writes / refreshes (group, session)→channelID, with expiry time = now + ttl (every call
	// renews).
	Bind(group, session, channelID string, ttl time.Duration)
}

// afKey is the ledger's composite key: (group id, session identifier). The group dimension prevents
// cross-tenant session collisions and also naturally confines a binding to the candidate set within
// the same group.
type afKey struct {
	group   string
	session string
}

// afEntry is a single binding: the stuck channel id + expiry time (the lazy-expiry criterion).
type afEntry struct {
	channelID string
	expireAt  time.Time
}

// Memory is the in-memory implementation of Store: a sync.Mutex guards a single map, with lazy
// expiry (Lookup deletes expired entries in passing, no background GC, consistent with
// stats.Cooldown), and an injectable clock (the same clock as the server; tests advance a fake time
// to verify TTL).
//
// Lazy expiry can't clear dead entries that "are never looked up again after being written" — they
// occupy memory until squeezed out by the maxEntries cap, so the cap is the indispensable second
// line of defense. Each entry is about 250–400B, so 100k entries ≈ 25–40MB, which is very hard to
// hit in practice (100k active sessions within 10 minutes). The cap is a constant for now, to be
// promoted to a setting if needed.
type Memory struct {
	mu         sync.Mutex
	entries    map[afKey]afEntry
	clock      func() time.Time
	maxEntries int
}

var _ Store = (*Memory)(nil)

// NewMemory constructs the in-memory ledger. A nil clock defaults to time.Now (matching
// stats.NewCooldown). maxEntries <= 0 is treated as no cap (relying on lazy expiry alone to
// reclaim).
func NewMemory(maxEntries int, clock func() time.Time) *Memory {
	if clock == nil {
		clock = time.Now
	}
	return &Memory{
		entries:    make(map[afKey]afEntry),
		clock:      clock,
		maxEntries: maxEntries,
	}
}

// Lookup returns the channel id currently bound to (group, session). Lazy expiry: now >= expireAt
// is treated as no binding and deleted in passing (same approach as stats.Cooldown.Cooled).
func (m *Memory) Lookup(group, session string) (string, bool) {
	now := m.clock()
	k := afKey{group, session}

	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.entries[k]
	if !ok {
		return "", false
	}
	if !now.Before(e.expireAt) { // now >= expireAt → expired
		delete(m.entries, k)
		return "", false
	}
	return e.channelID, true
}

// Bind writes / renews (group, session)→channelID, with expiry time = clock() + ttl. When writing a
// new key and already at the cap, it evicts first (see evictIfFull); renewing an existing key
// doesn't trigger eviction.
func (m *Memory) Bind(group, session, channelID string, ttl time.Duration) {
	expireAt := m.clock().Add(ttl)
	k := afKey{group, session}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.entries[k]; !exists {
		m.evictIfFull()
	}
	m.entries[k] = afEntry{channelID: channelID, expireAt: expireAt}
}

// evictIfFull frees capacity to below the cap before writing a new key (called with the lock held).
// It first deletes all expired entries (the dead entries that lazy expiry can't clear are reclaimed
// here as well); if still >= the cap, it evicts one at a time in map range order (Go randomizes
// iteration) until a slot is freed. Simplicity first — no precise LRU/FIFO.
func (m *Memory) evictIfFull() {
	if m.maxEntries <= 0 || len(m.entries) < m.maxEntries {
		return
	}
	now := m.clock()
	for k, e := range m.entries {
		if !now.Before(e.expireAt) {
			delete(m.entries, k)
		}
	}
	for k := range m.entries { // still over the cap → evict randomly until a slot is freed
		if len(m.entries) < m.maxEntries {
			break
		}
		delete(m.entries, k)
	}
}
