package affinity

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// fakeClock 是可推进的假时钟，驱动 TTL 过期 / 续期的确定性验证（并发安全，供 -race 用例）。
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
		t.Fatalf("命中绑定: got=%q ok=%v，期望 ch_x/true", got, ok)
	}
}

func TestMemory_LookupUnboundMiss(t *testing.T) {
	m := NewMemory(100, (&fakeClock{t: time.Unix(0, 0)}).now)

	if got, ok := m.Lookup("grp_1", "nope"); ok {
		t.Fatalf("未绑定应 miss，却得 got=%q ok=%v", got, ok)
	}
}

func TestMemory_DifferentGroupSameSessionIsolated(t *testing.T) {
	m := NewMemory(100, (&fakeClock{t: time.Unix(0, 0)}).now)

	m.Bind("grp_1", "sess_a", "ch_x", time.Minute)

	if _, ok := m.Lookup("grp_2", "sess_a"); ok {
		t.Fatal("同 session 不同分组应隔离（复合 key），却命中了")
	}
}

func TestMemory_TTLExpiry(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	m := NewMemory(100, clk.now)

	m.Bind("grp_1", "sess_a", "ch_x", 10*time.Minute)

	// 恰好到期：now == expireAt 即视为过期（与 Cooldown 的 now >= until 一致）。
	clk.advance(10 * time.Minute)
	if _, ok := m.Lookup("grp_1", "sess_a"); ok {
		t.Fatal("到期时刻应判为过期 miss")
	}
}

func TestMemory_BindRenews(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	m := NewMemory(100, clk.now)

	m.Bind("grp_1", "sess_a", "ch_x", 10*time.Minute)
	clk.advance(6 * time.Minute) // 原到期在 10min
	m.Bind("grp_1", "sess_a", "ch_x", 10*time.Minute)

	// 越过原到期点（10min），但在续期后的新窗口（6+10=16min）内 → 仍命中。
	clk.advance(5 * time.Minute) // now=11min
	if _, ok := m.Lookup("grp_1", "sess_a"); !ok {
		t.Fatal("续期后越过原到期点应仍命中")
	}
}

func TestMemory_EvictionRespectsMaxEntries(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	const max = 8
	m := NewMemory(max, clk.now)

	// 写入远超上限的不同 key（长 TTL，避免过期混淆淘汰路径）。
	for i := 0; i < max*5; i++ {
		m.Bind("grp_1", fmt.Sprintf("sess_%d", i), "ch_x", time.Hour)
		if n := m.size(); n > max {
			t.Fatalf("第 %d 次写入后条目数 %d 超上限 %d", i, n, max)
		}
	}
	if n := m.size(); n != max {
		t.Fatalf("写满后应恰好为上限 %d，实得 %d", max, n)
	}
}

func TestMemory_EvictionPrefersExpired(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	const max = 4
	m := NewMemory(max, clk.now)

	// 填满短 TTL 条目。
	for i := 0; i < max; i++ {
		m.Bind("grp_1", fmt.Sprintf("old_%d", i), "ch_x", time.Minute)
	}
	clk.advance(2 * time.Minute) // 全部过期

	// 再写一个新 key：evictIfFull 应优先回收过期项腾位，新 key 命中。
	m.Bind("grp_1", "fresh", "ch_y", time.Hour)
	if got, ok := m.Lookup("grp_1", "fresh"); !ok || got != "ch_y" {
		t.Fatalf("新写入的 fresh 应命中: got=%q ok=%v", got, ok)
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

// size 返回当前条目数（测试辅助，持锁读）。
func (m *Memory) size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}
