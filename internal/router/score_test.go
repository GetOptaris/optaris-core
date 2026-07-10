package router

import (
	"testing"

	"github.com/getoptaris/optaris-core/internal/stats"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// fakeSource returns constructed metrics by (channel, model); on a missing key it returns a
// zero-value Metrics (all three Has false → cold start). Implements MetricsSource, letting Score
// tests inject exact metrics without reverse-engineering samples.
type fakeSource map[[2]string]stats.Metrics

func (s fakeSource) Metrics(channelID, model string) stats.Metrics {
	return s[[2]string{channelID, model}]
}

func approx(t *testing.T, got, want float64) {
	t.Helper()
	const eps = 1e-9
	if got-want > eps || want-got > eps {
		t.Errorf("got %v, want %v", got, want)
	}
}

func approxSlice(t *testing.T, got, want []float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("length %d != want %d", len(got), len(want))
	}
	for i := range got {
		approx(t, got[i], want[i])
	}
}

// chn builds a minimal channel (Score only looks at ID and PriceWeight; filter fields are used by
// Candidates).
func chn(id string, price float64) *model.Channel {
	return &model.Channel{ID: id, PriceWeight: price, Enabled: true}
}

const mdl = "m"

var allTrue = []bool{true, true, true}

func weights() settings.Weights { return settings.Default().Weights }

// ---- normalization helpers (directly testing unexported functions) ----

func TestNormLowerBetterRatio(t *testing.T) {
	// Check: price [1,2,4] → [1,0.5,0.25].
	approxSlice(t, normLowerBetter([]float64{1, 2, 4}, allTrue), []float64{1, 0.5, 0.25})
}

func TestNormHigherBetterRatio(t *testing.T) {
	// Check: success rate [0.5,1.0] → [0.5,1.0].
	approxSlice(t, normHigherBetter([]float64{0.5, 1.0}, []bool{true, true}), []float64{0.5, 1.0})
}

func TestNormAllEqual(t *testing.T) {
	// All equal (both lower/higher) → whole column 1, ordering unchanged.
	approxSlice(t, normLowerBetter([]float64{3, 3, 3}, allTrue), []float64{1, 1, 1})
	approxSlice(t, normHigherBetter([]float64{3, 3, 3}, allTrue), []float64{1, 1, 1})
}

func TestNormSingleValue(t *testing.T) {
	// Only one valid value (the rest have no sample) → that item has min==max → whole column 1.
	approxSlice(t, normLowerBetter([]float64{5, 0}, []bool{true, false}), []float64{1, 1})
}

func TestNormColdStartExcludedFromMinMax(t *testing.T) {
	// has=false items record 1, and don't participate in min/max: 999 should not become max/min and
	// pollute the whole column.
	approxSlice(t, normLowerBetter([]float64{2, 4, 999}, []bool{true, true, false}), []float64{1, 0.5, 1})
	approxSlice(t, normHigherBetter([]float64{0.5, 1.0, 999}, []bool{true, true, false}), []float64{0.5, 1.0, 1})
}

func TestNormLowerBetterDivisionGuard(t *testing.T) {
	// Optimum is 0 (free channel): the whole column should not collapse to 0, and ordering does not
	// reverse (n[0]>n[1]>n[2]>0).
	n := normLowerBetter([]float64{0, 1, 2}, allTrue)
	approx(t, n[0], 1) // (0+eps)/(0+eps)=1
	if !(n[0] > n[1] && n[1] > n[2]) {
		t.Errorf("after division guard ordering should stay n0>n1>n2, got %v", n)
	}
	if n[1] <= 0 || n[2] <= 0 {
		t.Errorf("whole column should not collapse to 0, got %v", n)
	}
}

func TestNormAllNoSamples(t *testing.T) {
	// All no sample → whole column 1.
	approxSlice(t, normHigherBetter([]float64{0, 0}, []bool{false, false}), []float64{1, 1})
}

// ---- Score ----

func TestScorePriceDominates(t *testing.T) {
	// Price [1,10], dynamic items all cold start (n=1), default 10:5:1:1, streaming → the cheaper one
	// wins.
	cands := []*model.Channel{chn("a", 1), chn("b", 10)}
	got := Score(cands, mdl, fakeSource{}, settings.Default().Weights, true)
	if got[0].Score <= got[1].Score {
		t.Errorf("cheaper a should score higher, got a=%v b=%v", got[0].Score, got[1].Score)
	}
	// a: nPrice=1, dynamic all 1 → raw=17/wSum17=1.
	approx(t, got[0].Score, 1)
	// b: nPrice=0.1 → raw=(10*0.1+5+1+1)/17=8/17.
	approx(t, got[1].Score, 8.0/17.0)
}

func TestScoreNonStreamDegradation(t *testing.T) {
	// Price equal, success rate equal, but first-token/speed differ hugely.
	src := fakeSource{
		{"a", mdl}: {SuccessRate: 1, HasSuccess: true, FirstTokenMs: 10, HasFirstToken: true, OutSpeed: 1000, HasOutSpeed: true},
		{"b", mdl}: {SuccessRate: 1, HasSuccess: true, FirstTokenMs: 9000, HasFirstToken: true, OutSpeed: 1, HasOutSpeed: true},
	}
	cands := []*model.Channel{chn("a", 2), chn("b", 2)}
	w := settings.Default().Weights

	// Non-streaming: drop first-token/speed → price+success rate both equal → the two score the same.
	ns := Score(cands, mdl, src, w, false)
	approx(t, ns[0].Score, ns[1].Score)
	approx(t, ns[0].Score, 1) // all n=1

	// Streaming: first-token/speed participate → a clearly beats b.
	st := Score(cands, mdl, src, w, true)
	if st[0].Score <= st[1].Score {
		t.Errorf("under streaming a (low first-token/high speed) should win, got a=%v b=%v", st[0].Score, st[1].Score)
	}
}

func TestScoreColdStartIsOptimal(t *testing.T) {
	// Price equal; success rate: a=1.0, b=0.5, c cold start (no sample). Non-streaming.
	// c should be treated as the optimum (n=1), tied with a at the top; b is lower.
	src := fakeSource{
		{"a", mdl}: {SuccessRate: 1.0, HasSuccess: true},
		{"b", mdl}: {SuccessRate: 0.5, HasSuccess: true},
		// c not in the map → cold start
	}
	cands := []*model.Channel{chn("a", 2), chn("b", 2), chn("c", 2)}
	got := Score(cands, mdl, src, settings.Default().Weights, false)
	approx(t, got[0].Score, got[2].Score) // a tied with c
	if got[1].Score >= got[0].Score {
		t.Errorf("b (success rate 0.5) should be lower than a/c, got a=%v b=%v c=%v", got[0].Score, got[1].Score, got[2].Score)
	}
}

func TestScoreEmpty(t *testing.T) {
	if got := Score(nil, mdl, fakeSource{}, settings.Default().Weights, true); got != nil {
		t.Errorf("empty candidates should return nil, got %v", got)
	}
}

func TestScoreInUnitInterval(t *testing.T) {
	// Normalized scores always fall in (0,1].
	src := fakeSource{
		{"a", mdl}: {SuccessRate: 0.9, HasSuccess: true, FirstTokenMs: 120, HasFirstToken: true, OutSpeed: 80, HasOutSpeed: true},
		{"b", mdl}: {SuccessRate: 0.6, HasSuccess: true, FirstTokenMs: 300, HasFirstToken: true, OutSpeed: 40, HasOutSpeed: true},
	}
	cands := []*model.Channel{chn("a", 1), chn("b", 3)}
	for _, stream := range []bool{true, false} {
		for _, s := range Score(cands, mdl, src, settings.Default().Weights, stream) {
			if s.Score <= 0 || s.Score > 1 {
				t.Errorf("stream=%v score should be in (0,1], got %v", stream, s.Score)
			}
		}
	}
}
