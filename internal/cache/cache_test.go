package cache

import (
	"testing"

	"github.com/getoptaris/optaris-core/model"
)

func TestReplaceAndAccessors(t *testing.T) {
	c := New()
	// Empty snapshot placeholder: Current does not return nil, and finds nothing.
	if c.Current() == nil {
		t.Fatal("Current() returned nil, should be an empty snapshot placeholder")
	}
	if _, ok := c.Current().Channel("ch1"); ok {
		t.Fatal("empty snapshot should not find ch1")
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
	old := c.Current() // hold the old snapshot

	c.Replace([]model.Channel{{ID: "new", Enabled: true}}, nil)

	// The old snapshot is unaffected by later Replace calls (immutable).
	if _, ok := old.Channel("old"); !ok {
		t.Fatal("old snapshot should still contain old")
	}
	if _, ok := old.Channel("new"); ok {
		t.Fatal("old snapshot should not contain new")
	}
	// The new snapshot reflects the new config.
	if _, ok := c.Current().Channel("new"); !ok {
		t.Fatal("new snapshot should contain new")
	}
}
