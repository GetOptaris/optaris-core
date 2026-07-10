// Package optaris 是一个纯转发的 LLM API 路由引擎，作为库嵌入使用方的网关。
//
// 三条纪律：
//   - **零存储**：只持有内存里的配置快照，经 New / LoadConfig 灌入、Snapshot 取出；
//     持久化（sqlite / redis / 文件 / 无）全交给使用方。
//   - **零鉴权 / 零租户**：不认识 API Key，也不认识「用户」。每次请求路由到哪个分组由
//     使用方经 RouteContext 注入；「谁在消费」纯在使用方侧，靠可选的 RequestID 关联回 OnEvent。
//   - **纯观测**：请求生命周期各阶段经 OnEvent 同步冒出（含原文抓包），引擎自身不落盘。
//
// 数据面：每种入站格式一个 http.Handler（见 *Handler 方法），使用方挂到自己的 mux 上、
// 外面套自己的鉴权中间件。
package optaris

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/getoptaris/optaris-core/internal/affinity"
	"github.com/getoptaris/optaris-core/internal/cache"
	"github.com/getoptaris/optaris-core/internal/stats"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

const (
	affinityMaxEntries = 100_000 // 会话亲和账本上限（惰性过期 + 上限兜底，无后台 GC）
	statsBuckets       = 60      // 统计滑窗分桶数（桶宽 = StatsWindow / 60）
)

// Engine 是引擎实例，持有配置快照与运行时统计。构造后即可挂 Handler 处理请求；
// LoadConfig 可随时热更新配置，不影响在途请求。
type Engine struct {
	cache    *cache.Cache
	settings *settingsHolder
	window   *stats.Window
	cooldown *stats.Cooldown
	affinity affinity.Store
	now      func() time.Time
	hooks    Hooks

	mu   sync.RWMutex // 保护 subs 的注册与快照读取
	subs []func(Event)
}

// New 用一份初始配置构造引擎。统计滑窗的桶宽在此按 initial.Settings.StatsWindow **一次性
// 固定**（之后 LoadConfig 改设置不重建滑窗，避免清空已积累的样本）。
func New(initial Config, opts ...Option) *Engine {
	o := options{now: time.Now}
	for _, opt := range opts {
		opt(&o)
	}

	e := &Engine{
		cache:    cache.New(),
		settings: newSettingsHolder(initial.Settings),
		now:      o.now,
		hooks:    o.hooks,
	}
	e.window = stats.NewWindow(time.Duration(initial.Settings.StatsWindow), statsBuckets, e.now)
	e.cooldown = stats.NewCooldown(e.now)
	if o.affinity != nil {
		e.affinity = o.affinity
	} else {
		e.affinity = affinity.NewMemory(affinityMaxEntries, e.now)
	}
	e.cache.Replace(initial.Channels, initial.Groups)
	return e
}

// LoadConfig 用一份全新配置原子替换当前快照。后续请求立即生效，在途请求不受影响。
// 统计滑窗桶宽不随之重建（见 New）。
func (e *Engine) LoadConfig(c Config) {
	e.cache.Replace(c.Channels, c.Groups)
	e.settings.Replace(c.Settings)
}

// Snapshot 取回当前配置（供使用方持久化）。渠道 / 分组顺序不保证。
func (e *Engine) Snapshot() Config {
	snap := e.cache.Current()
	chPtrs := snap.Channels()
	channels := make([]model.Channel, 0, len(chPtrs))
	for _, ch := range chPtrs {
		channels = append(channels, *ch)
	}
	grPtrs := snap.Groups()
	groups := make([]model.Group, 0, len(grPtrs))
	for _, g := range grPtrs {
		groups = append(groups, *g)
	}
	return Config{Channels: channels, Groups: groups, Settings: e.settings.Current()}
}

// OnEvent 注册一个生命周期订阅者。回调在请求 goroutine 内**同步**调用、引擎会 recover
// panic；订阅者应保持**非阻塞**（要落盘就入队后立即返回）。可注册多个，按注册序调用。
func (e *Engine) OnEvent(fn func(Event)) {
	if fn == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.subs = append(e.subs, fn)
}

// settingsHolder 持有全局设置的原子快照。Settings 是值类型，用 atomic.Pointer 存其地址，
// 读 Current() 无锁取值拷贝，写 Replace 原子换指针。
type settingsHolder struct {
	p atomic.Pointer[settings.Settings]
}

func newSettingsHolder(s settings.Settings) *settingsHolder {
	h := &settingsHolder{}
	h.p.Store(&s)
	return h
}

// Current 返回当前设置的值拷贝（热路径在请求入口取一次、整生命周期复用）。
func (h *settingsHolder) Current() settings.Settings { return *h.p.Load() }

// Replace 原子替换当前设置。
func (h *settingsHolder) Replace(s settings.Settings) { h.p.Store(&s) }
