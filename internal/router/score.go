package router

import (
	"math"

	"github.com/getoptaris/optaris-core/internal/stats"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// relEps 是除零保护用的相对极小量：当某「越低越好」指标的最优值为 0（如免费渠道价格
// 权重 0）时，用 (min+eps)/(x+eps) 代替 min/x，eps = 该指标最大值 × relEps。eps 只做微
// 小平移、不改函数单调性，故不会反转排序。
const relEps = 1e-9

// MetricsSource 是打分所需的动态指标来源（按 (渠道, 模型) 查）。抽成接口便于测试注入
// 构造样本；生产传 *stats.Window。
type MetricsSource interface {
	Metrics(channelID, model string) stats.Metrics
}

// Scored 是一个候选渠道及其归一化得分 ∈ (0,1]。
type Scored struct {
	Channel *model.Channel
	Score   float64
}

// Score 对候选集按四指标比值归一化加权打分。
//
//   - 价格（静态，越低越好）、成功率 / 首 token / 速度（动态，按 (渠道, model) 取自 src）。
//   - 归一化在「当前候选集」内做：越低越好 n=min/x，越高越好 n=x/max；最优恒为 1。
//   - 冷启动 / 某指标无样本者：该项 n=1（最优），且不参与该指标的 min/max（见 norm* 实现）。
//   - stream=false 走退化公式：只算价格 + 成功率，丢首 token 与速度。
//   - 原始加权和再除以「本次参与的权重之和」，得分落在 (0,1] 且与权重绝对量级无关。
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
		price[i], priceHas[i] = ch.PriceWeight, true // 价格静态、恒有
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
	if wSum == 0 { // 防御异常配置（四权重全 0）：避免除零，退化为不区分候选。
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

// normLowerBetter 对「越低越好」指标做比值归一化到 (0,1]：n=min/x。
//
//   - has[i]=false（冷启动 / 无样本）→ n[i]=1，且该项不参与 min/max。
//   - 全无数据或全相等（min==max，含只有一个有效值）→ 整列记 1，不改排序。
//   - 最优值 min==0（除零）→ 改用 (min+eps)/(x+eps)，eps=maxV*relEps，防止整列塌成 0。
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
		n[i] = (minV + eps) / (v + eps) // eps=0 时即退化为 minV/v
	}
	return n
}

// normHigherBetter 对「越高越好」指标做比值归一化到 (0,1]：n=x/max。
//
//   - has[i]=false → n[i]=1，且该项不参与 min/max。
//   - 全无数据或全相等（min==max）→ 整列记 1。
//   - 无需除零保护：max==0 只可能在所有有效值都为 0 时出现，那已落入 min==max 分支。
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
