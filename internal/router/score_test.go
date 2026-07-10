package router

import (
	"testing"

	"github.com/getoptaris/optaris-core/internal/stats"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// fakeSource 按 (渠道, 模型) 返回构造好的指标；缺 key 时返回零值 Metrics（三 Has 均
// false → 冷启动）。实现 MetricsSource，供 Score 测试注入精确指标，无需反推样本。
type fakeSource map[[2]string]stats.Metrics

func (s fakeSource) Metrics(channelID, model string) stats.Metrics {
	return s[[2]string{channelID, model}]
}

func approx(t *testing.T, got, want float64) {
	t.Helper()
	const eps = 1e-9
	if got-want > eps || want-got > eps {
		t.Errorf("got %v, 期望 %v", got, want)
	}
}

func approxSlice(t *testing.T, got, want []float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("长度 %d != 期望 %d", len(got), len(want))
	}
	for i := range got {
		approx(t, got[i], want[i])
	}
}

// chn 造一个最小渠道（Score 只看 ID 与 PriceWeight；筛选字段由 Candidates 用）。
func chn(id string, price float64) *model.Channel {
	return &model.Channel{ID: id, PriceWeight: price, Enabled: true}
}

const mdl = "m"

var allTrue = []bool{true, true, true}

func weights() settings.Weights { return settings.Default().Weights }

// ---- 归一化辅助函数（直测未导出函数）----

func TestNormLowerBetterRatio(t *testing.T) {
	// 验收：价格 [1,2,4] → [1,0.5,0.25]。
	approxSlice(t, normLowerBetter([]float64{1, 2, 4}, allTrue), []float64{1, 0.5, 0.25})
}

func TestNormHigherBetterRatio(t *testing.T) {
	// 验收：成功率 [0.5,1.0] → [0.5,1.0]。
	approxSlice(t, normHigherBetter([]float64{0.5, 1.0}, []bool{true, true}), []float64{0.5, 1.0})
}

func TestNormAllEqual(t *testing.T) {
	// 全相等（含越低/越高）→ 整列 1，不改排序。
	approxSlice(t, normLowerBetter([]float64{3, 3, 3}, allTrue), []float64{1, 1, 1})
	approxSlice(t, normHigherBetter([]float64{3, 3, 3}, allTrue), []float64{1, 1, 1})
}

func TestNormSingleValue(t *testing.T) {
	// 只有一个有效值（其余无样本）→ 该项 min==max → 整列 1。
	approxSlice(t, normLowerBetter([]float64{5, 0}, []bool{true, false}), []float64{1, 1})
}

func TestNormColdStartExcludedFromMinMax(t *testing.T) {
	// has=false 者记 1，且不参与 min/max：999 不应成为 max/min 污染整列。
	approxSlice(t, normLowerBetter([]float64{2, 4, 999}, []bool{true, true, false}), []float64{1, 0.5, 1})
	approxSlice(t, normHigherBetter([]float64{0.5, 1.0, 999}, []bool{true, true, false}), []float64{0.5, 1.0, 1})
}

func TestNormLowerBetterDivisionGuard(t *testing.T) {
	// 最优值为 0（免费渠道）：整列不应塌成 0，且排序不反转（n[0]>n[1]>n[2]>0）。
	n := normLowerBetter([]float64{0, 1, 2}, allTrue)
	approx(t, n[0], 1) // (0+eps)/(0+eps)=1
	if !(n[0] > n[1] && n[1] > n[2]) {
		t.Errorf("除零保护后排序应保持 n0>n1>n2, 实得 %v", n)
	}
	if n[1] <= 0 || n[2] <= 0 {
		t.Errorf("整列不应塌成 0, 实得 %v", n)
	}
}

func TestNormAllNoSamples(t *testing.T) {
	// 全无样本 → 整列 1。
	approxSlice(t, normHigherBetter([]float64{0, 0}, []bool{false, false}), []float64{1, 1})
}

// ---- Score ----

func TestScorePriceDominates(t *testing.T) {
	// 价格 [1,10]、动态项全冷启动(n=1)、默认 10:5:1:1、流式 → 低价者胜。
	cands := []*model.Channel{chn("a", 1), chn("b", 10)}
	got := Score(cands, mdl, fakeSource{}, settings.Default().Weights, true)
	if got[0].Score <= got[1].Score {
		t.Errorf("低价 a 应得分更高, 实得 a=%v b=%v", got[0].Score, got[1].Score)
	}
	// a：nPrice=1，动态全 1 → raw=17/wSum17=1。
	approx(t, got[0].Score, 1)
	// b：nPrice=0.1 → raw=(10*0.1+5+1+1)/17=8/17。
	approx(t, got[1].Score, 8.0/17.0)
}

func TestScoreNonStreamDegradation(t *testing.T) {
	// 价格相等、成功率相等，但首 token/速度差异巨大。
	src := fakeSource{
		{"a", mdl}: {SuccessRate: 1, HasSuccess: true, FirstTokenMs: 10, HasFirstToken: true, OutSpeed: 1000, HasOutSpeed: true},
		{"b", mdl}: {SuccessRate: 1, HasSuccess: true, FirstTokenMs: 9000, HasFirstToken: true, OutSpeed: 1, HasOutSpeed: true},
	}
	cands := []*model.Channel{chn("a", 2), chn("b", 2)}
	w := settings.Default().Weights

	// 非流式：丢首 token/速度 → 价格+成功率均相等 → 两者同分。
	ns := Score(cands, mdl, src, w, false)
	approx(t, ns[0].Score, ns[1].Score)
	approx(t, ns[0].Score, 1) // 全部 n=1

	// 流式：首 token/速度参与 → a 明显优于 b。
	st := Score(cands, mdl, src, w, true)
	if st[0].Score <= st[1].Score {
		t.Errorf("流式下 a(首token低/速度高)应胜, 实得 a=%v b=%v", st[0].Score, st[1].Score)
	}
}

func TestScoreColdStartIsOptimal(t *testing.T) {
	// 价格相等；成功率：a=1.0、b=0.5、c 冷启动(无样本)。非流式。
	// c 应被当最优(n=1)，与 a 并列居首；b 较低。
	src := fakeSource{
		{"a", mdl}: {SuccessRate: 1.0, HasSuccess: true},
		{"b", mdl}: {SuccessRate: 0.5, HasSuccess: true},
		// c 不在 map 中 → 冷启动
	}
	cands := []*model.Channel{chn("a", 2), chn("b", 2), chn("c", 2)}
	got := Score(cands, mdl, src, settings.Default().Weights, false)
	approx(t, got[0].Score, got[2].Score) // a 与 c 并列
	if got[1].Score >= got[0].Score {
		t.Errorf("b(成功率0.5)应低于 a/c, 实得 a=%v b=%v c=%v", got[0].Score, got[1].Score, got[2].Score)
	}
}

func TestScoreEmpty(t *testing.T) {
	if got := Score(nil, mdl, fakeSource{}, settings.Default().Weights, true); got != nil {
		t.Errorf("空候选应返回 nil, 实得 %v", got)
	}
}

func TestScoreInUnitInterval(t *testing.T) {
	// 归一化得分恒落在 (0,1]。
	src := fakeSource{
		{"a", mdl}: {SuccessRate: 0.9, HasSuccess: true, FirstTokenMs: 120, HasFirstToken: true, OutSpeed: 80, HasOutSpeed: true},
		{"b", mdl}: {SuccessRate: 0.6, HasSuccess: true, FirstTokenMs: 300, HasFirstToken: true, OutSpeed: 40, HasOutSpeed: true},
	}
	cands := []*model.Channel{chn("a", 1), chn("b", 3)}
	for _, stream := range []bool{true, false} {
		for _, s := range Score(cands, mdl, src, settings.Default().Weights, stream) {
			if s.Score <= 0 || s.Score > 1 {
				t.Errorf("stream=%v 得分应在(0,1], 实得 %v", stream, s.Score)
			}
		}
	}
}
