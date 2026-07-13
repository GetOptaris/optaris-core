package router

import (
	"errors"
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/internal/cache"
	"github.com/getoptaris/optaris-core/model"
)

var ts = time.Unix(1_700_000_000, 0).UTC()

// newSnapshot builds a snapshot using the engine's in-memory cache: Replace the whole set of
// channels / groups, then take Current().
func newSnapshot(t *testing.T, channels []model.Channel, groups []model.Group) *cache.Snapshot {
	t.Helper()
	c := cache.New()
	c.Replace(channels, groups)
	return c.Current()
}

func sampleCh(id string, models []string, enabled bool) model.Channel {
	return model.Channel{
		ID:          id,
		Name:        "channel-" + id,
		BaseURL:     "https://api.example.com",
		APIKey:      "upstream-" + id,
		Models:      models,
		PriceWeight: 1,
		Enabled:     enabled,
		CreatedAt:   ts,
		UpdatedAt:   ts,
	}
}

func notCooled(string, string) bool { return false }

func ids(chs []*model.Channel) []string {
	out := make([]string, len(chs))
	for i, ch := range chs {
		out[i] = ch.ID
	}
	return out
}

// ---- Candidates ----

func TestCandidatesFiltersAll(t *testing.T) {
	mods := []string{"gpt-4o"}
	channels := []model.Channel{
		sampleCh("ch_ok", mods, true),
		sampleCh("ch_disabled", mods, false),               // disabled
		sampleCh("ch_wrongmodel", []string{"other"}, true), // model mismatch
		sampleCh("ch_cooled", mods, true),                  // cooling down
	}
	groups := []model.Group{{
		ID:         "grp_1",
		Name:       "g",
		ChannelIDs: []string{"ch_ok", "ch_disabled", "ch_wrongmodel", "ch_cooled"},
		CreatedAt:  ts, UpdatedAt: ts,
	}}
	snap := newSnapshot(t, channels, groups)

	cooled := func(id, _ string) bool { return id == "ch_cooled" }
	got := Candidates(snap, "grp_1", "gpt-4o", "", cooled)
	if g := ids(got); len(g) != 1 || g[0] != "ch_ok" {
		t.Errorf("only ch_ok should remain, got %v", g)
	}
}

func TestCandidatesPreservesGroupOrder(t *testing.T) {
	mods := []string{"gpt-4o"}
	channels := []model.Channel{
		sampleCh("ch_a", mods, true),
		sampleCh("ch_b", mods, true),
		sampleCh("ch_c", mods, true),
	}
	groups := []model.Group{{ID: "grp_1", ChannelIDs: []string{"ch_c", "ch_a", "ch_b"}, CreatedAt: ts, UpdatedAt: ts}}
	snap := newSnapshot(t, channels, groups)

	// All channels pass the filter → output order should exactly match g.ChannelIDs in the snapshot
	// (the store determines that order; this test only verifies Candidates faithfully preserves it
	// rather than a random map order).
	g, _ := snap.Group("grp_1")
	want := g.ChannelIDs
	got := ids(Candidates(snap, "grp_1", "gpt-4o", "", notCooled))
	if len(got) != len(want) {
		t.Fatalf("count should match, want %v got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("should faithfully preserve g.ChannelIDs order, want %v got %v", want, got)
			break
		}
	}
}

func TestCandidatesGroupNotFound(t *testing.T) {
	snap := newSnapshot(t, nil, nil)
	if got := Candidates(snap, "grp_missing", "m", "", notCooled); got != nil {
		t.Errorf("missing group should return nil, got %v", ids(got))
	}
}

func TestCandidatesNoneMatch(t *testing.T) {
	channels := []model.Channel{sampleCh("ch_a", []string{"x"}, true)}
	groups := []model.Group{{ID: "grp_1", ChannelIDs: []string{"ch_a"}, CreatedAt: ts, UpdatedAt: ts}}
	snap := newSnapshot(t, channels, groups)

	got := Candidates(snap, "grp_1", "gpt-4o", "", notCooled)
	if got != nil {
		t.Errorf("no candidates should return nil, got %v", ids(got))
	}
	// No candidates → Select returns a distinguishable error.
	if _, err := Select(Score(got, "gpt-4o", fakeSource{}, weights(), true), 0.01, panicPick); !errors.Is(err, ErrNoCandidates) {
		t.Errorf("Select on empty candidates should return ErrNoCandidates, got %v", err)
	}
}

func TestCandidatesClientAllowlist(t *testing.T) {
	mods := []string{"gpt-4o"}
	open := sampleCh("ch_open", mods, true) // no allowlist → all clients
	restricted := sampleCh("ch_cc", mods, true)
	restricted.AllowedClients = []string{"claude_code"} // only claude_code
	channels := []model.Channel{open, restricted}
	groups := []model.Group{{ID: "grp_1", ChannelIDs: []string{"ch_open", "ch_cc"}, CreatedAt: ts, UpdatedAt: ts}}
	snap := newSnapshot(t, channels, groups)

	cases := []struct {
		name       string
		clientType string
		want       []string
	}{
		{"allowed client sees both", "claude_code", []string{"ch_open", "ch_cc"}},
		{"other client excluded from restricted", "codex", []string{"ch_open"}},
		{"unknown client excluded from restricted", "", []string{"ch_open"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ids(Candidates(snap, "grp_1", "gpt-4o", tc.clientType, notCooled))
			if len(got) != len(tc.want) {
				t.Fatalf("want %v, got %v", tc.want, got)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("want %v, got %v", tc.want, got)
				}
			}
		})
	}
}

// ---- Select ----

func panicPick(int) int { panic("pick should not be called (tied set has only one)") }

func TestSelectEmpty(t *testing.T) {
	if _, err := Select(nil, 0.01, panicPick); !errors.Is(err, ErrNoCandidates) {
		t.Errorf("empty → ErrNoCandidates, got %v", err)
	}
}

func TestSelectSingleBestNoPick(t *testing.T) {
	// Only a is within ε → return directly without calling pick.
	scores := []Scored{{Channel: chn("a", 1), Score: 1.0}, {Channel: chn("b", 1), Score: 0.5}}
	got, err := Select(scores, 0.01, panicPick)
	if err != nil || got.ID != "a" {
		t.Errorf("should return highest-scoring a, got %v err=%v", got, err)
	}
}

func TestSelectBestNotFirst(t *testing.T) {
	// The highest score should be picked correctly even when not first.
	scores := []Scored{{Channel: chn("a", 1), Score: 0.5}, {Channel: chn("b", 1), Score: 1.0}}
	got, err := Select(scores, 0.01, panicPick)
	if err != nil || got.ID != "b" {
		t.Errorf("should return highest-scoring b, got %v err=%v", got, err)
	}
}

func TestSelectEpsilonTiePicksEither(t *testing.T) {
	// 0.995 and 0.990 differ by 0.005 < ε=0.01 → tied; pick decides which.
	scores := []Scored{{Channel: chn("a", 1), Score: 0.995}, {Channel: chn("b", 1), Score: 0.990}}

	var gotN int
	a, _ := Select(scores, 0.01, func(n int) int { gotN = n; return 0 })
	if a.ID != "a" {
		t.Errorf("pick→0 should select a, got %v", a.ID)
	}
	if gotN != 2 {
		t.Errorf("tied set should be 2, pick received n=%d", gotN)
	}
	b, _ := Select(scores, 0.01, func(int) int { return 1 })
	if b.ID != "b" {
		t.Errorf("pick→1 should select b, got %v", b.ID)
	}
}

func TestSelectEpsilonExclusiveBoundary(t *testing.T) {
	// Gap exactly ε (0.01) → not tied (strictly less than) → only a remains.
	scores := []Scored{{Channel: chn("a", 1), Score: 1.0}, {Channel: chn("b", 1), Score: 0.99}}
	got, err := Select(scores, 0.01, panicPick)
	if err != nil || got.ID != "a" {
		t.Errorf("gap=ε should not be tied, should return a, got %v err=%v", got, err)
	}
}
