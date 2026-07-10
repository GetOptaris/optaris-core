// Package affinity 维护「会话 → 上游渠道」的亲和账本（sticky session），唯一目的是让带
// session 标识的客户端（Claude Code / Codex CLI）在同一会话内尽量命中上游 prompt cache
// 省钱。运行时可变、并发安全、用注入式时钟。
//
// 定位是 best-effort 旁路：取不到 session 的请求不写也不查这里，行为完全不变。账本只记
// 「(分组, 会话) 上次成功落在哪个渠道」，是否仍可用一律交给路由候选集判定（不在候选集 ≡
// 不可用），故本包不认识 enabled / cooled / supportsModel 等语义，零路由耦合。
//
// 当前为纯内存实现 Memory，Store 接口为多实例共享实现（Redis 等）预留——届时只换实现，
// selectNext / Bind 调用点不改。多实例下各实例本地账本不互通，最坏只是缓存命中率打折、
// 不会出错。
package affinity

import (
	"sync"
	"time"
)

// Store 是「(分组, 会话) → 上游渠道」亲和账本的抽象。
type Store interface {
	// Lookup 取 (group, session) 当前绑定的 channelID；无绑定 / 已过期返回 ok=false。
	Lookup(group, session string) (channelID string, ok bool)
	// Bind 写入 / 刷新 (group, session)→channelID，过期时刻 = now + ttl（每次调用都续期）。
	Bind(group, session, channelID string, ttl time.Duration)
}

// afKey 是账本的复合 key：(分组 id, 会话标识)。带分组维度防跨租户 session 碰撞，也天然把
// 绑定限定在同分组的候选集内。
type afKey struct {
	group   string
	session string
}

// afEntry 是一条绑定：粘住的渠道 id + 过期时刻（惰性过期判据）。
type afEntry struct {
	channelID string
	expireAt  time.Time
}

// Memory 是 Store 的纯内存实现：sync.Mutex 保护一张 map，惰性过期（Lookup 时顺手删过期项，
// 无后台 GC，与 stats.Cooldown 一致），注入式 clock（与 server 同一时钟，测试推进假时间验
// TTL）。
//
// 惰性过期清不掉「写入后再无人 Lookup」的死条目——它们占内存直到被 maxEntries 上限淘汰挤掉，
// 故上限是必备的第二道防线。每条约 250–400B，10 万条 ≈ 25–40MB，实际极难触顶（10 分钟内 10
// 万活跃会话）。上限暂用常量，需要再提为设置项。
type Memory struct {
	mu         sync.Mutex
	entries    map[afKey]afEntry
	clock      func() time.Time
	maxEntries int
}

var _ Store = (*Memory)(nil)

// NewMemory 构造内存账本。clock 为 nil 时取 time.Now（对齐 stats.NewCooldown）。
// maxEntries <= 0 视为不限上限（仅靠惰性过期回收）。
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

// Lookup 取 (group, session) 当前绑定的渠道 id。惰性过期：now >= expireAt 视为无绑定并顺手
// 删除（与 stats.Cooldown.Cooled 同写法）。
func (m *Memory) Lookup(group, session string) (string, bool) {
	now := m.clock()
	k := afKey{group, session}

	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.entries[k]
	if !ok {
		return "", false
	}
	if !now.Before(e.expireAt) { // now >= expireAt → 已过期
		delete(m.entries, k)
		return "", false
	}
	return e.channelID, true
}

// Bind 写入 / 续期 (group, session)→channelID，过期时刻 = clock() + ttl。写入新 key 且已达
// 上限时先做淘汰（见 evictIfFull）；续期已有 key 不触发淘汰。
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

// evictIfFull 在写入新 key 前把容量腾到上限以下（已持锁调用）。先删所有已过期条目（惰性
// 过期清不掉的死条目在此一并回收）；若仍 >= 上限，按 map range 顺序（Go 迭代随机化）逐个
// 驱逐直到留出一个空位。简单为上，不追求精确 LRU/FIFO。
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
	for k := range m.entries { // 仍超上限 → 随机驱逐至留出空位
		if len(m.entries) < m.maxEntries {
			break
		}
		delete(m.entries, k)
	}
}
