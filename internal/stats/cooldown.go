package stats

import (
	"sync"
	"time"
)

// Cooldown 维护按 (渠道, 模型) 粒度的冷却状态：某二元组处于冷却中时，路由的候选筛选
// 会把它排除。纯内存、并发安全、用同一注入式 clock。
//
// 职责边界（三方法）：
//   - Set：失败转移在「N+1 次尝试全失败」后写入冷却截止时刻。
//   - Cooled：路由候选筛选时查询，冷却中返回 true。
//   - Clear：失败转移在「候选全部冷却、无可用」时清除，给一次重新探测机会。
//
// 过期是惰性的：到达截止时刻后 Cooled 自然返回 false，并顺手删除该 key（无后台 GC）。
type Cooldown struct {
	mu    sync.Mutex
	until map[key]time.Time
	clock func() time.Time
}

// NewCooldown 构造冷却组件。clock 为 nil 时取 time.Now。
func NewCooldown(clock func() time.Time) *Cooldown {
	if clock == nil {
		clock = time.Now
	}
	return &Cooldown{
		until: make(map[key]time.Time),
		clock: clock,
	}
}

// Set 把 (渠道, 模型) 标记为冷却至 until 时刻（失败转移调用）。
func (c *Cooldown) Set(channelID, model string, until time.Time) {
	c.mu.Lock()
	c.until[key{channelID, model}] = until
	c.mu.Unlock()
}

// Cooled 报告 (渠道, 模型) 当前是否处于冷却中（路由调用）。now < until 才算冷却中；
// now == until 即视为已解除（冷却「到此刻为止」）。已过期的条目顺手删除。
func (c *Cooldown) Cooled(channelID, model string) bool {
	now := c.clock()
	k := key{channelID, model}

	c.mu.Lock()
	defer c.mu.Unlock()

	until, ok := c.until[k]
	if !ok {
		return false
	}
	if !now.Before(until) { // now >= until → 已过期
		delete(c.until, k)
		return false
	}
	return true
}

// Clear 立即解除 (渠道, 模型) 的冷却（失败转移调用）。
func (c *Cooldown) Clear(channelID, model string) {
	c.mu.Lock()
	delete(c.until, key{channelID, model})
	c.mu.Unlock()
}
