package cache

import (
	"github.com/getoptaris/optaris-core/model"
)

// Snapshot 是配置类数据的一份**不可变内存快照**，带好供热路径 O(1) 查询的索引。
//
// 不可变 = 一旦由 buildSnapshot 造出便不再改动；要变更配置只能造一份全新的
// Snapshot 并由 Cache 用原子指针整体替换（见 cache.go）。因此持有某个 *Snapshot
// 的在途请求始终看到一致的视图，不受后续 Replace 影响。
//
// 字段全部小写不导出：外部只能经下方只读访问器读取，杜绝调用方原地修改而破坏
// 「不可变」契约。引擎无 API Key 概念，故快照只索引渠道与分组。
type Snapshot struct {
	channels map[string]*model.Channel // by ch_ id
	groups   map[string]*model.Group   // by grp_ id（含其 ChannelIDs 列表）
}

// emptySnapshot 造一份各索引非 nil 的空快照，供 Cache 在首次 Replace 之前占位
// （保证 Current() 永不返回 nil）。
func emptySnapshot() *Snapshot {
	return &Snapshot{
		channels: map[string]*model.Channel{},
		groups:   map[string]*model.Group{},
	}
}

// buildSnapshot 把整份渠道 / 分组数据摊平成带索引的快照。
//
// 关键：每个元素都取**独立副本**再取址（ch := channels[i]; m[ch.ID] = &ch），
// 使本快照持有的是与入参各自独立的**顶层结构体**。注意这是浅拷贝：切片字段
// （Channel.Models、Group.ChannelIDs）的底层数组仍与本次入参共享——但入参来自
// 使用方每次 LoadConfig 传入、即用即弃，故两份不同快照之间永不别名。
// 前提：访问器返回的指针**只读**（见下方注释）；若调用方原地改写切片字段，会越过
// 这层浅拷贝破坏不可变契约。
func buildSnapshot(channels []model.Channel, groups []model.Group) *Snapshot {
	s := &Snapshot{
		channels: make(map[string]*model.Channel, len(channels)),
		groups:   make(map[string]*model.Group, len(groups)),
	}
	for i := range channels {
		ch := channels[i]
		s.channels[ch.ID] = &ch
	}
	for i := range groups {
		g := groups[i]
		s.groups[g.ID] = &g
	}
	return s
}

// 以下访问器返回的指针指向快照内部的不可变对象，**调用方只读、禁止修改**
// （前端类比：把它当成 React state 里的值，读而不改）。

// Channel 按 ch_ id 查渠道。
func (s *Snapshot) Channel(id string) (*model.Channel, bool) {
	ch, ok := s.channels[id]
	return ch, ok
}

// Group 按 grp_ id 查分组。
func (s *Snapshot) Group(id string) (*model.Group, bool) {
	g, ok := s.groups[id]
	return g, ok
}

// Channels 返回全部渠道（供 Snapshot() 回取配置用）。顺序不保证——map 遍历序。
func (s *Snapshot) Channels() []*model.Channel {
	out := make([]*model.Channel, 0, len(s.channels))
	for _, ch := range s.channels {
		out = append(out, ch)
	}
	return out
}

// Groups 返回全部分组（供 Snapshot() 回取配置用）。顺序不保证。
func (s *Snapshot) Groups() []*model.Group {
	out := make([]*model.Group, 0, len(s.groups))
	for _, g := range s.groups {
		out = append(out, g)
	}
	return out
}
