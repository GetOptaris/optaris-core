package router

import (
	"math"

	"github.com/getoptaris/optaris-core/internal/stats"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// relEps is a relative epsilon for division-by-zero protection: when the optimum of a
// "lower is better" metric is 0 (e.g. a free channel with price weight 0), use
// (min+eps)/(x+eps) instead of min/x, with eps = that metric's max value × relEps. eps only
// shifts values slightly and does not change the function's monotonicity, so it never reverses
// the ordering.
const relEps = 1e-9

// MetricsSource is the source of dynamic metrics needed for scoring (looked up by (channel,
// model)). Abstracted into an interface for easy test injection of constructed samples;
// production passes *stats.Window.
type MetricsSource interface {
	Metrics(channelID, model string) stats.Metrics
}

// Scored is a candidate channel and its normalized score ∈ (0,1].
type Scored struct {
	Channel *model.Channel
	Score   float64
}

// Score scores the candidate set with a 4-metric ratio-normalized weighted score.
//
//   - Price (static, lower is better), success rate / first-token / speed (dynamic, taken from src
//     by (channel, model)).
//   - Normalization is done within the "current candidate set": lower is better n=min/x, higher is
//     better n=x/max; the optimum is always 1.
//   - Cold-start / no-sample entries for a metric: n=1 (the optimum) for that item, and it does not
//     participate in that metric's min/max (see the norm* implementations).
//   - stream=false uses the degraded formula: only price + success rate, dropping first-token and
//     speed.
//   - The raw weighted sum is divided by "the sum of the weights that participated this time", so
//     the score falls in (0,1] and is independent of the absolute magnitude of the weights.
func Score(candidates []*model.Channel, modelName string, src MetricsSource, w settings.Weights, stream bool) []Scored {
	n := len(candidates)
	if n == 0 {
		return nil
	}

	price := make([]float64, n)
	priceHas := make([]bool, n)
	succ := make([]float64, n)
	succHas := make([]bool, n)
	ft := make([]float64, n)
	ftHas := make([]bool, n)
	spd := make([]float64, n)
	spdHas := make([]bool, n)

	for i, ch := range candidates {
		price[i], priceHas[i] = ch.PriceWeight, true // price is static, always present
		m := src.Metrics(ch.ID, modelName)
		succ[i], succHas[i] = m.SuccessRate, m.HasSuccess
		ft[i], ftHas[i] = m.FirstTokenMs, m.HasFirstToken
		spd[i], spdHas[i] = m.OutSpeed, m.HasOutSpeed
	}

	nPrice := normLowerBetter(price, priceHas)
	nSucc := normHigherBetter(succ, succHas)
	var nFt, nSpd []float64
	if stream {
		nFt = normLowerBetter(ft, ftHas)
		nSpd = normHigherBetter(spd, spdHas)
	}

	wSum := w.Price + w.Success
	if stream {
		wSum += w.FirstToken + w.Speed
	}
	if wSum == 0 { // guard against a bad config (all four weights 0): avoid division by zero, degrade to not distinguishing candidates.
		wSum = 1
	}

	out := make([]Scored, n)
	for i, ch := range candidates {
		raw := w.Price*nPrice[i] + w.Success*nSucc[i]
		if stream {
			raw += w.FirstToken*nFt[i] + w.Speed*nSpd[i]
		}
		out[i] = Scored{Channel: ch, Score: raw / wSum}
	}
	return out
}

// normLowerBetter ratio-normalizes a "lower is better" metric to (0,1]: n=min/x.
//
//   - has[i]=false (cold start / no sample) → n[i]=1, and the item does not participate in min/max.
//   - all missing data or all equal (min==max, including only one valid value) → the whole column
//     records 1, ordering unchanged.
//   - optimum min==0 (division by zero) → switch to (min+eps)/(x+eps), eps=maxV*relEps, to prevent
//     the whole column collapsing to 0.
func normLowerBetter(vals []float64, has []bool) []float64 {
	n := make([]float64, len(vals))
	minV, maxV, any := math.Inf(1), math.Inf(-1), false
	for i, v := range vals {
		if !has[i] {
			continue
		}
		any = true
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	if !any || minV == maxV {
		for i := range n {
			n[i] = 1
		}
		return n
	}
	eps := 0.0
	if minV == 0 {
		eps = maxV * relEps
	}
	for i, v := range vals {
		if !has[i] {
			n[i] = 1
			continue
		}
		n[i] = (minV + eps) / (v + eps) // when eps=0 this degrades to minV/v
	}
	return n
}

// normHigherBetter ratio-normalizes a "higher is better" metric to (0,1]: n=x/max.
//
//   - has[i]=false → n[i]=1, and the item does not participate in min/max.
//   - all missing data or all equal (min==max) → the whole column records 1.
//   - no division-by-zero protection needed: max==0 can only happen when all valid values are 0,
//     which already falls into the min==max branch.
func normHigherBetter(vals []float64, has []bool) []float64 {
	n := make([]float64, len(vals))
	minV, maxV, any := math.Inf(1), math.Inf(-1), false
	for i, v := range vals {
		if !has[i] {
			continue
		}
		any = true
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	if !any || minV == maxV {
		for i := range n {
			n[i] = 1
		}
		return n
	}
	for i, v := range vals {
		if !has[i] {
			n[i] = 1
			continue
		}
		n[i] = v / maxV
	}
	return n
}
