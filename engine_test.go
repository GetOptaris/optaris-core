package optaris_test

import (
	"context"
	"testing"

	optaris "github.com/getoptaris/optaris-core"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

func TestSnapshotRoundTrip(t *testing.T) {
	cfg := optaris.Config{
		Channels: []model.Channel{
			{ID: "ch1", Name: "one", BaseURL: "http://a", APIKey: "k1", Models: []string{"m1"}, Enabled: true},
			{ID: "ch2", Name: "two", BaseURL: "http://b", APIKey: "k2", Models: []string{"m2"}, Enabled: false},
		},
		Groups:   []model.Group{{ID: "g1", Name: "grp", ChannelIDs: []string{"ch1", "ch2"}}},
		Settings: settings.Default(),
	}
	eng := optaris.New(cfg)
	got := eng.Snapshot()

	if len(got.Channels) != 2 || len(got.Groups) != 1 {
		t.Fatalf("snapshot channels=%d groups=%d, want 2/1", len(got.Channels), len(got.Groups))
	}
	byID := map[string]model.Channel{}
	for _, ch := range got.Channels {
		byID[ch.ID] = ch
	}
	if byID["ch1"].BaseURL != "http://a" || byID["ch2"].Enabled {
		t.Fatalf("snapshot channels content mismatch: %+v", got.Channels)
	}
	if got.Settings.DefaultRetryN != settings.Default().DefaultRetryN {
		t.Fatal("snapshot settings mismatch")
	}
}

func TestLoadConfigReplacesSnapshot(t *testing.T) {
	eng := optaris.New(optaris.Config{
		Groups:   []model.Group{{ID: "g1"}},
		Settings: settings.Default(),
	})
	eng.LoadConfig(optaris.Config{
		Channels: []model.Channel{{ID: "chX", Enabled: true}},
		Groups:   []model.Group{{ID: "g2"}},
		Settings: settings.Default(),
	})
	got := eng.Snapshot()
	if len(got.Channels) != 1 || got.Channels[0].ID != "chX" {
		t.Fatalf("channels after LoadConfig=%+v", got.Channels)
	}
	if len(got.Groups) != 1 || got.Groups[0].ID != "g2" {
		t.Fatalf("groups after LoadConfig=%+v", got.Groups)
	}
}

func TestGroupModels(t *testing.T) {
	eng := optaris.New(optaris.Config{
		Channels: []model.Channel{
			{ID: "ch1", Models: []string{"m2", "m1", "shared"}, Enabled: true},
			{ID: "ch2", Models: []string{"m3", "shared"}, Enabled: true}, // "shared" overlaps ch1
			{ID: "ch3", Models: []string{"disabled-only"}, Enabled: false},
			{ID: "ch4", Models: []string{"other-group"}, Enabled: true},
		},
		Groups: []model.Group{
			{ID: "g1", ChannelIDs: []string{"ch1", "ch2", "ch3"}},
			{ID: "empty", ChannelIDs: []string{}},
		},
		Settings: settings.Default(),
	})

	got := eng.GroupModels("g1")
	want := []string{"m1", "m2", "m3", "shared"} // deduped (shared once) + sorted, disabled ch3 excluded
	if len(got) != len(want) {
		t.Fatalf("GroupModels(g1) = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("GroupModels(g1) = %v, want %v", got, want)
		}
	}

	if got := eng.GroupModels("empty"); len(got) != 0 {
		t.Fatalf("GroupModels(empty) = %v, want []", got)
	}
	if got := eng.GroupModels("missing"); got == nil || len(got) != 0 {
		t.Fatalf("GroupModels(missing) = %v, want non-nil empty slice", got)
	}
}

func TestWithRouteRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, ok := optaris.RouteFrom(ctx); ok {
		t.Fatal("empty ctx should not carry a RouteContext")
	}
	rc := optaris.RouteContext{GroupID: "g1", RequestID: "r1", SessionID: "s1"}
	got, ok := optaris.RouteFrom(optaris.WithRoute(ctx, rc))
	if !ok || got != rc {
		t.Fatalf("RouteFrom = %+v, %v, want %+v", got, ok, rc)
	}
}
