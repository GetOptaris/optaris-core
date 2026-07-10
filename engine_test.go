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
