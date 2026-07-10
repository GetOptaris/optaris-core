// Package stats 是运行时统计：按 (渠道, 模型) 二元组维护成功率 / 首 token 时间 /
// 输出速度的时间分桶滑动窗口（Window），以及上游冷却状态（Cooldown）。
//
// 这类数据与配置类数据（internal/cache）相反：写频率极高、但纯内存、不持久化、各
// 实例本地，重启后按「冷启动乐观默认」自然重建。因此
// 不走 cache 的 atomic.Pointer 整体重载模型，而用 sync.Mutex + map 的细粒度短临界区。
//
// 三个外部接缝点（供代理 / 失败转移 / 路由直接调用）：
//   - Window.Record(channelID, model, Sample)：代理在每次尝试结束后喂入真实样本的入口。
//   - Cooldown.Set/Clear：失败转移在 N+1 次全败 / 候选全冷却时写入 / 清除冷却。
//   - Cooldown.Cooled：路由候选筛选时排除冷却中的 (渠道, 模型)。
//
// 打分如何消费窗口指标见 internal/router。
package stats

// Sample 是一次「向上游发起的尝试」的统计样本，由代理在每次尝试结束后喂入
// Window.Record。
//
// 字段口径：
//   - Success：该次尝试是否「通过提交线并完整正常结束」。每次尝试都计入成功率分母，
//     含同一上游的 N 次重试、含提交线之前就失败的尝试。
//   - FirstTokenMs / OutputTokens / DurationMs：仅流式产生；非流式留 nil。
//   - DurationMs = 末个内容事件时刻 − 首个内容事件时刻（不是结束事件时刻），用于算速度；
//     只有一个内容事件（首末同帧）时为 0，该样本的速度项会被跳过。
type Sample struct {
	Success      bool
	FirstTokenMs *int64 // 首 token 响应时间（ms），仅流式
	OutputTokens *int64 // 上游 usage 的输出 tokens，仅流式
	DurationMs   *int64 // 末内容时刻 − 首内容时刻（ms），用于算速度，仅流式
	Stream       bool   // 是否流式尝试
}

// Metrics 是某 (渠道, 模型) 在当前窗口内的聚合指标，供 router 打分消费。
//
// 三项动态指标各带一个「是否有样本」位：HasXxx=false 时对应数值无意义（冷启动 / 该
// 类样本缺失，如只有非流式尝试时没有首 token / 速度样本），router 必须把它当「最优」
// （归一化 n=1）处理，且不得让它参与该指标的 min/max 计算。
type Metrics struct {
	SuccessRate   float64 // ∈ [0,1]
	HasSuccess    bool
	FirstTokenMs  float64 // 毫秒，窗口内流式样本均值
	HasFirstToken bool
	OutSpeed      float64 // tokens/秒，窗口内样本 tps 均值
	HasOutSpeed   bool
}

// key 是 (渠道, 模型) 二元组，Window 与 Cooldown 共用作 map key。
type key struct {
	channelID string
	model     string
}
