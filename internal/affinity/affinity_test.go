package affinity

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// fakeClock is an advanceable fake clock, driving deterministic verification of TTL expiry /
// renewal (concurrency-safe, for -race cases).
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func TestMemory_BindThenLookupHit(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	m := NewMemory(100, clk.now)

	m.Bind("grp_1", "sess_a", "ch_x", 10*time.Minute)

	got, ok := m.Lookup("grp_1", "sess_a")
	if !ok || got != "ch_x" {
		t.Fatalf("binding hit: got=%q ok=%v, want ch_x/true", got, ok)
	}
}

func TestMemory_LookupUnboundMiss(t *testing.T) {
	m := NewMemory(100, (&fakeClock{t: time.Unix(0, 0)}).now)

	if got, ok := m.Lookup("grp_1", "nope"); ok {
		t.Fatalf("an unbound key should miss, but got got=%q ok=%v", got, ok)
	}
}

func TestMemory_DifferentGroupSameSessionIsolated(t *testing.T) {
	m := NewMemory(100, (&fakeClock{t: time.Unix(0, 0)}).now)

	m.Bind("grp_1", "sess_a", "ch_x", time.Minute)

	if _, ok := m.Lookup("grp_2", "sess_a"); ok {
		t.Fatal("the same session in different groups should be isolated (composite key), but it hit")
	}
}

func TestMemory_TTLExpiry(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	m := NewMemory(100, clk.now)

	m.Bind("grp_1", "sess_a", "ch_x", 10*time.Minute)

	// Exactly at expiry: now == expireAt counts as expired (consistent with Cooldown's now >= until).
	clk.advance(10 * time.Minute)
	if _, ok := m.Lookup("grp_1", "sess_a"); ok {
		t.Fatal("the expiry moment should be judged an expired miss")
	}
}

func TestMemory_BindRenews(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	m := NewMemory(100, clk.now)

	m.Bind("grp_1", "sess_a", "ch_x", 10*time.Minute)
	clk.advance(6 * time.Minute) // original expiry was at 10min
	m.Bind("grp_1", "sess_a", "ch_x", 10*time.Minute)

	// Past the original expiry point (10min), but within the renewed window (6+10=16min) → still a
	// hit.
	clk.advance(5 * time.Minute) // now=11min
	if _, ok := m.Lookup("grp_1", "sess_a"); !ok {
		t.Fatal("after renewal, passing the original expiry point should still hit")
	}
}

func TestMemory_EvictionRespectsMaxEntries(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	const max = 8
	m := NewMemory(max, clk.now)

	// Write far more distinct keys than the cap (long TTL, to keep expiry from muddling the eviction
	// path).
	for i := 0; i < max*5; i++ {
		m.Bind("grp_1", fmt.Sprintf("sess_%d", i), "ch_x", time.Hour)
		if n := m.size(); n > max {
			t.Fatalf("after write #%d the entry count %d exceeds the cap %d", i, n, max)
		}
	}
	if n := m.size(); n != max {
		t.Fatalf("after filling up it should be exactly the cap %d, got %d", max, n)
	}
}

func TestMemory_EvictionPrefersExpired(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	const max = 4
	m := NewMemory(max, clk.now)

	// Fill up with short-TTL entries.
	for i := 0; i < max; i++ {
		m.Bind("grp_1", fmt.Sprintf("old_%d", i), "ch_x", time.Minute)
	}
	clk.advance(2 * time.Minute) // all expired

	// Write one more new key: evictIfFull should reclaim expired entries first to free a slot, and the
	// new key hits.
	m.Bind("grp_1", "fresh", "ch_y", time.Hour)
	if got, ok := m.Lookup("grp_1", "fresh"); !ok || got != "ch_y" {
		t.Fatalf("the newly written fresh should hit: got=%q ok=%v", got, ok)
	}
}

func TestMemory_ConcurrentBindLookup(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	m := NewMemory(1000, clk.now)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				sess := fmt.Sprintf("sess_%d_%d", g, i%10)
				m.Bind("grp_1", sess, "ch_x", time.Minute)
				m.Lookup("grp_1", sess)
				if i%50 == 0 {
					clk.advance(time.Second)
				}
			}
		}(g)
	}
	wg.Wait()
}

// size returns the current entry count (test helper, reads under lock).
func (m *Memory) size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}
