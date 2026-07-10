// Package cache 是配置类数据（渠道 / 分组）的进程内存缓存层，落实「热路径只读内存」
// 约定：每个 AI 请求的路由、打分都只读这里的不可变快照，绝不在请求路径上访问任何存储。
//
// 引擎不碰持久化：快照的内容由使用方经 Replace 整体灌入（对应公开 API 的 LoadConfig），
// 存储 / 加载在使用方一侧完成。
//
// 设计要点——**原子快照**：读路径经 atomic.Pointer 无锁取当前 *Snapshot，O(1)；
// 灌入新配置时造一份全新快照并整体替换指针，故「立即生效」且「不影响在途请求」
// （在途请求在入口取一次快照、整个生命周期复用同一份）。
package cache

import (
	"sync/atomic"

	"github.com/getoptaris/optaris-core/model"
)

// Cache 持有当前配置快照。读经 snap（无锁）；写（Replace）造新快照原子替换指针。
type Cache struct {
	snap atomic.Pointer[Snapshot]
}

// New 构造缓存并放入一份空快照占位，保证 Current() 在首次 Replace 前也不返回 nil。
func New() *Cache {
	c := &Cache{}
	c.snap.Store(emptySnapshot())
	return c
}

// Current 取当前快照。读路径专用：无锁、O(1)。请求应在入口取一次快照、整个生命周期
// 内复用同一份，从而看到一致视图（即便期间有并发 Replace）。
func (c *Cache) Current() *Snapshot { return c.snap.Load() }

// Replace 用一份全新配置整体替换当前快照（原子）。由引擎的 LoadConfig 调用。
// 造新快照 → 原子换指针：在途请求持有的旧快照不受影响，新请求即刻见到新配置。
func (c *Cache) Replace(channels []model.Channel, groups []model.Group) {
	c.snap.Store(buildSnapshot(channels, groups))
}
