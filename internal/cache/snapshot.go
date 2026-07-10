package cache

import (
	"github.com/getoptaris/optaris-core/model"
)

// Snapshot is an **immutable in-memory snapshot** of config-type data, carrying indexes
// ready for O(1) hot-path lookups.
//
// Immutable = once built by buildSnapshot it is never modified again; changing the config
// can only be done by building a brand-new Snapshot and having Cache replace the pointer
// atomically (see cache.go). Hence an in-flight request holding a given *Snapshot always
// sees a consistent view, unaffected by later Replace calls.
//
// All fields are lowercase and unexported: the outside can only read via the read-only
// accessors below, preventing callers from mutating in place and breaking the "immutable"
// contract. The engine has no notion of API keys, so the snapshot only indexes channels and groups.
type Snapshot struct {
	channels map[string]*model.Channel // by ch_ id
	groups   map[string]*model.Group   // by grp_ id (including its ChannelIDs list)
}

// emptySnapshot builds an empty snapshot with each index non-nil, for Cache to use as a
// placeholder before the first Replace (guaranteeing Current() never returns nil).
func emptySnapshot() *Snapshot {
	return &Snapshot{
		channels: map[string]*model.Channel{},
		groups:   map[string]*model.Group{},
	}
}

// buildSnapshot flattens the whole channel / group dataset into an indexed snapshot.
//
// Key point: each element is taken as an **independent copy** and then addressed
// (ch := channels[i]; m[ch.ID] = &ch), so this snapshot holds **top-level structs** that
// are independent from the arguments. Note this is a shallow copy: the backing arrays of
// slice fields (Channel.Models, Group.ChannelIDs) are still shared with the arguments —
// but the arguments come from the consumer's per-LoadConfig call and are used then discarded,
// so two different snapshots never alias each other. Precondition: the pointers returned by
// the accessors are **read-only** (see the comment below); if a caller mutates a slice field
// in place, it bypasses this shallow copy and breaks the immutability contract.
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

// The pointers returned by the accessors below point at the snapshot's internal immutable
// objects, **read-only for callers, mutation forbidden** (frontend analogy: treat it like a
// value in React state, read but don't mutate).

// Channel looks up a channel by ch_ id.
func (s *Snapshot) Channel(id string) (*model.Channel, bool) {
	ch, ok := s.channels[id]
	return ch, ok
}

// Group looks up a group by grp_ id.
func (s *Snapshot) Group(id string) (*model.Group, bool) {
	g, ok := s.groups[id]
	return g, ok
}

// Channels returns all channels (for Snapshot() to read the config back). Order is not
// guaranteed — map iteration order.
func (s *Snapshot) Channels() []*model.Channel {
	out := make([]*model.Channel, 0, len(s.channels))
	for _, ch := range s.channels {
		out = append(out, ch)
	}
	return out
}

// Groups returns all groups (for Snapshot() to read the config back). Order is not guaranteed.
func (s *Snapshot) Groups() []*model.Group {
	out := make([]*model.Group, 0, len(s.groups))
	for _, g := range s.groups {
		out = append(out, g)
	}
	return out
}
