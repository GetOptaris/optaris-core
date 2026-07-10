package cache

import (
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

func TestReplaceAndAccessors(t *testing.T) {
	c := New()
	// 空快照占位：Current 不返回 nil，查不到任何东西。
	if c.Current() == nil {
		t.Fatal("Current() 返回 nil，应为空快照占位")
	}
	if _, ok := c.Current().Channel("ch1"); ok {
		t.Fatal("空快照不该查到 ch1")
	}

	c.Replace(
		[]model.Channel{{ID: "ch1", Name: "c1", Models: []string{"m"}, Enabled: true}},
		[]model.Group{{ID: "g1", Name: "g1", ChannelIDs: []string{"ch1"}}},
	)
	snap := c.Current()
	if ch, ok := snap.Channel("ch1"); !ok || ch.Name != "c1" {
		t.Fatalf("Channel(ch1) = %+v, %v", ch, ok)
	}
	if g, ok := snap.Group("g1"); !ok || len(g.ChannelIDs) != 1 {
		t.Fatalf("Group(g1) = %+v, %v", g, ok)
	}
	if len(snap.Channels()) != 1 || len(snap.Groups()) != 1 {
		t.Fatalf("Channels=%d Groups=%d, want 1/1", len(snap.Channels()), len(snap.Groups()))
	}
}

func TestReplaceIsAtomicSwap(t *testing.T) {
	c := New()
	c.Replace([]model.Channel{{ID: "old", Enabled: true}}, nil)
	old := c.Current() // 持有旧快照

	c.Replace([]model.Channel{{ID: "new", Enabled: true}}, nil)

	// 旧快照不受后续 Replace 影响（不可变）。
	if _, ok := old.Channel("old"); !ok {
		t.Fatal("旧快照应仍含 old")
	}
	if _, ok := old.Channel("new"); ok {
		t.Fatal("旧快照不该含 new")
	}
	// 新快照反映新配置。
	if _, ok := c.Current().Channel("new"); !ok {
		t.Fatal("新快照应含 new")
	}
}
