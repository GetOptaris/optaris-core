// Package router 是路由的决策逻辑：从分组里筛出候选渠道（Candidates）、按四指标比值
// 归一化加权打分（Score）、在 ε 阈值内随机选最优（Select）。全部为纯函数，依赖经参数
// 注入（配置快照、动态指标来源、冷却谓词、随机源），不接代理、可用构造样本独立验收。
//
// 动态指标的统计窗口与冷却状态在 internal/stats。典型调用链（入口装配时）：
//
//	cands := router.Candidates(snap, groupID, model, cooldown.Cooled)
//	scored := router.Score(cands, model, window, settings.Weights, stream)
//	ch, err := router.Select(scored, settings.ScoreEpsilon, rand.IntN)
package router

import (
	"errors"

	"github.com/getoptaris/optaris-core/internal/cache"
	"github.com/getoptaris/optaris-core/model"
)

// ErrNoCandidates 表示没有任何可用候选渠道（分组不存在 / 空分组 / 候选全被筛除）。
// 供入口据此向客户端报「空分组 / 无候选」。
var ErrNoCandidates = errors.New("router: 无可用候选渠道")

// Candidates 从快照中筛出分组内的候选渠道：支持所请求 model（精确字符串匹配）、未手动停用、
// 未冷却。**不按请求格式筛选**——格式不是渠道配置项，请求该走哪种格式由 model + 上游能力
// 决定，错配视为用户配置问题（会在转发时失败并触发换上游）。按分组的 ChannelIDs 顺序返回
// （稳定有序，便于上层与测试断言）。分组不存在或无候选时返回 nil。
//
// cooled 是「该 (渠道, 模型) 是否冷却中」的谓词（生产传 stats.Cooldown.Cooled，测试传
// 桩），以依赖反转避免 router 耦合冷却组件的具体类型。
func Candidates(snap *cache.Snapshot, groupID, modelName string, cooled func(channelID, model string) bool) []*model.Channel {
	g, ok := snap.Group(groupID)
	if !ok {
		return nil
	}
	out := make([]*model.Channel, 0, len(g.ChannelIDs))
	for _, chID := range g.ChannelIDs {
		ch, ok := snap.Channel(chID)
		if !ok || !ch.Enabled {
			continue
		}
		if !supportsModel(ch, modelName) {
			continue
		}
		if cooled(chID, modelName) {
			continue
		}
		out = append(out, ch)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Select 取最高分；与最高分之差 < eps 的候选视为并列，在它们之间用 pick 随机选一个。
// pick(n) 须返回 [0,n) 内的索引（生产传 math/rand/v2 的 rand.IntN，测试传桩）；并列集
// 只有一个时直接返回、不调用 pick（确定性）。空候选返回 ErrNoCandidates。
func Select(scores []Scored, eps float64, pick func(n int) int) (*model.Channel, error) {
	if len(scores) == 0 {
		return nil, ErrNoCandidates
	}
	best := scores[0].Score
	for _, s := range scores[1:] {
		if s.Score > best {
			best = s.Score
		}
	}
	tied := make([]*model.Channel, 0, len(scores))
	for _, s := range scores {
		if best-s.Score < eps { // 严格小于 eps；best 自身差为 0，恒入选
			tied = append(tied, s.Channel)
		}
	}
	if len(tied) == 1 {
		return tied[0], nil
	}
	return tied[pick(len(tied))], nil
}

// supportsModel 报告渠道是否支持该模型（精确字符串匹配）。
func supportsModel(ch *model.Channel, m string) bool {
	for _, x := range ch.Models {
		if x == m {
			return true
		}
	}
	return false
}
