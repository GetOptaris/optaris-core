package router

import (
	"errors"
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/internal/cache"
	"github.com/getoptaris/optaris-core/model"
)

var ts = time.Unix(1_700_000_000, 0).UTC()

// newSnapshot 用引擎的内存缓存构建一份快照：Replace 整份渠道 / 分组后取 Current()。
func newSnapshot(t *testing.T, channels []model.Channel, groups []model.Group) *cache.Snapshot {
	t.Helper()
	c := cache.New()
	c.Replace(channels, groups)
	return c.Current()
}

func sampleCh(id string, models []string, enabled bool) model.Channel {
	return model.Channel{
		ID:          id,
		Name:        "渠道-" + id,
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
		sampleCh("ch_disabled", mods, false),               // 停用
		sampleCh("ch_wrongmodel", []string{"other"}, true), // 模型不匹配
		sampleCh("ch_cooled", mods, true),                  // 冷却中
	}
	groups := []model.Group{{
		ID:         "grp_1",
		Name:       "g",
		ChannelIDs: []string{"ch_ok", "ch_disabled", "ch_wrongmodel", "ch_cooled"},
		CreatedAt:  ts, UpdatedAt: ts,
	}}
	snap := newSnapshot(t, channels, groups)

	cooled := func(id, _ string) bool { return id == "ch_cooled" }
	got := Candidates(snap, "grp_1", "gpt-4o", cooled)
	if g := ids(got); len(g) != 1 || g[0] != "ch_ok" {
		t.Errorf("只应剩 ch_ok, 实得 %v", g)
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

	// 全部渠道都通过筛选 → 输出顺序应与快照里 g.ChannelIDs 完全一致（store 决定该顺序，
	// 本测试只验证 Candidates 忠实保留它、而非 map 随机序）。
	g, _ := snap.Group("grp_1")
	want := g.ChannelIDs
	got := ids(Candidates(snap, "grp_1", "gpt-4o", notCooled))
	if len(got) != len(want) {
		t.Fatalf("数量应一致, 期望 %v 实得 %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("应忠实保留 g.ChannelIDs 顺序, 期望 %v 实得 %v", want, got)
			break
		}
	}
}

func TestCandidatesGroupNotFound(t *testing.T) {
	snap := newSnapshot(t, nil, nil)
	if got := Candidates(snap, "grp_missing", "m", notCooled); got != nil {
		t.Errorf("分组不存在应返回 nil, 实得 %v", ids(got))
	}
}

func TestCandidatesNoneMatch(t *testing.T) {
	channels := []model.Channel{sampleCh("ch_a", []string{"x"}, true)}
	groups := []model.Group{{ID: "grp_1", ChannelIDs: []string{"ch_a"}, CreatedAt: ts, UpdatedAt: ts}}
	snap := newSnapshot(t, channels, groups)

	got := Candidates(snap, "grp_1", "gpt-4o", notCooled)
	if got != nil {
		t.Errorf("无候选应返回 nil, 实得 %v", ids(got))
	}
	// 无候选 → Select 返回可区分错误。
	if _, err := Select(Score(got, "gpt-4o", fakeSource{}, weights(), true), 0.01, panicPick); !errors.Is(err, ErrNoCandidates) {
		t.Errorf("空候选 Select 应返回 ErrNoCandidates, 实得 %v", err)
	}
}

// ---- Select ----

func panicPick(int) int { panic("pick 不应被调用（并列集只有一个）") }

func TestSelectEmpty(t *testing.T) {
	if _, err := Select(nil, 0.01, panicPick); !errors.Is(err, ErrNoCandidates) {
		t.Errorf("空 → ErrNoCandidates, 实得 %v", err)
	}
}

func TestSelectSingleBestNoPick(t *testing.T) {
	// 仅 a 在 ε 内 → 直接返回、不调 pick。
	scores := []Scored{{Channel: chn("a", 1), Score: 1.0}, {Channel: chn("b", 1), Score: 0.5}}
	got, err := Select(scores, 0.01, panicPick)
	if err != nil || got.ID != "a" {
		t.Errorf("应返回最高分 a, 实得 %v err=%v", got, err)
	}
}

func TestSelectBestNotFirst(t *testing.T) {
	// 最高分不在首位也应正确取到。
	scores := []Scored{{Channel: chn("a", 1), Score: 0.5}, {Channel: chn("b", 1), Score: 1.0}}
	got, err := Select(scores, 0.01, panicPick)
	if err != nil || got.ID != "b" {
		t.Errorf("应返回最高分 b, 实得 %v err=%v", got, err)
	}
}

func TestSelectEpsilonTiePicksEither(t *testing.T) {
	// 0.995 与 0.990 差 0.005 < ε=0.01 → 并列；pick 决定选谁。
	scores := []Scored{{Channel: chn("a", 1), Score: 0.995}, {Channel: chn("b", 1), Score: 0.990}}

	var gotN int
	a, _ := Select(scores, 0.01, func(n int) int { gotN = n; return 0 })
	if a.ID != "a" {
		t.Errorf("pick→0 应选 a, 实得 %v", a.ID)
	}
	if gotN != 2 {
		t.Errorf("并列集应为 2, pick 收到 n=%d", gotN)
	}
	b, _ := Select(scores, 0.01, func(int) int { return 1 })
	if b.ID != "b" {
		t.Errorf("pick→1 应选 b, 实得 %v", b.ID)
	}
}

func TestSelectEpsilonExclusiveBoundary(t *testing.T) {
	// 差恰为 ε（0.01）→ 不算并列（严格小于）→ 只剩 a。
	scores := []Scored{{Channel: chn("a", 1), Score: 1.0}, {Channel: chn("b", 1), Score: 0.99}}
	got, err := Select(scores, 0.01, panicPick)
	if err != nil || got.ID != "a" {
		t.Errorf("差=ε 不应并列, 应返回 a, 实得 %v err=%v", got, err)
	}
}
