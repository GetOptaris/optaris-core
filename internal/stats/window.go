package stats

import (
	"sync"
	"time"
)

// defaultNumBuckets 是滑动窗口默认的分桶数。窗口 10m / 60 桶 = 每桶 10s。
// 桶数越多、过期粒度越细，但每次读取聚合 O(numBuckets)。
const defaultNumBuckets = 60

// defaultWindow 是窗口总时长的回落默认（对齐 settings.Default().StatsWindow）。当传入
// window ≤ 0、或小到「window/桶数」整数截断为 0 时用它兜底——否则桶宽为 0 会让 epochOf
// 的整数除法 panic。defaultWindow/defaultNumBuckets 是编译期常量、恒 > 0（= 10s）。
const defaultWindow = 10 * time.Minute

// bucket 是一个时间分桶内、某 (渠道, 模型) 的累计量。
//
// epoch 标识本桶当前归属的时间片（= 样本时刻 / bucketWidth）；环形数组里同一槽位会被
// 不同 epoch 复用，故每次写入先比对 epoch：不符即视为「上一轮的陈旧数据」，整桶清零
// 重置成当前 epoch（惰性淘汰，无需后台 GC）。读取时只聚合 epoch 落在窗口内的桶。
type bucket struct {
	epoch     int64
	attempts  int64   // 成功率分母：窗口内全部尝试（含重试、含提交线前失败）
	successes int64   // 成功率分子：通过提交线并完整正常结束的尝试
	ftSumMs   int64   // 首 token 样本之和（ms）
	ftCount   int64   // 首 token 样本数（仅流式且有首 token）
	spdSumTPS float64 // 速度样本（tokens/秒）之和
	spdCount  int64   // 速度样本数（仅流式、有 usage、分母 > 0）
}

// Window 是按 (渠道, 模型) 维护的时间分桶滑动窗口统计。并发安全。
//
// 并发模型：每次 Record 只改一个桶、Metrics 只读一个 key 的环形数组，临界区极短，用
// 单个 sync.Mutex 足够（不套用 cache 的 atomic.Pointer 整体替换——那适合偶发整体重载，
// 不适合这里的高频按 key 单点写）。
//
// 计时基准用注入的 clock（func() time.Time），以便测试用假时钟精确控制时间推进、验证
// 样本过期；生产传 time.Now。
type Window struct {
	mu          sync.Mutex
	buckets     map[key][]bucket // 每个 (渠道,模型) 一条长 numBuckets 的环形数组
	numBuckets  int
	bucketWidth time.Duration
	clock       func() time.Time
}

// NewWindow 构造滑动窗口。window 为窗口总时长（如 10m），numBuckets ≤ 0 时取默认 60；
// 桶宽 = window / numBuckets。clock 为 nil 时取 time.Now。
//
// window ≤ 0、或小到桶宽整数截断为 0 时，整体回落默认窗口（10m/60）：否则桶宽为 0、
// epochOf 的整数除法会 panic。生产里 window 取自可被 PATCH 的 settings.StatsWindow，
// 该处暂未校验下界，故防御放在这里、让 stats 对任何配置都自洽。
func NewWindow(window time.Duration, numBuckets int, clock func() time.Time) *Window {
	if numBuckets <= 0 {
		numBuckets = defaultNumBuckets
	}
	if clock == nil {
		clock = time.Now
	}
	bucketWidth := window / time.Duration(numBuckets)
	if bucketWidth <= 0 {
		numBuckets = defaultNumBuckets
		bucketWidth = defaultWindow / defaultNumBuckets // 恒 > 0，且窗口语义自洽
	}
	return &Window{
		buckets:     make(map[key][]bucket),
		numBuckets:  numBuckets,
		bucketWidth: bucketWidth,
		clock:       clock,
	}
}

// epochOf 把时刻映射成时间片序号（= t / bucketWidth）。
func (w *Window) epochOf(t time.Time) int64 {
	return t.UnixNano() / int64(w.bucketWidth)
}

// Record 喂入一次尝试的样本（代理在每次尝试结束后调用）。
func (w *Window) Record(channelID, model string, s Sample) {
	ep := w.epochOf(w.clock())

	w.mu.Lock()
	defer w.mu.Unlock()

	k := key{channelID, model}
	ring := w.buckets[k]
	if ring == nil {
		ring = make([]bucket, w.numBuckets)
		w.buckets[k] = ring
	}
	idx := int(ep % int64(w.numBuckets))
	if ring[idx].epoch != ep {
		ring[idx] = bucket{epoch: ep} // 槽位被新时间片复用，清掉上一轮陈旧累计
	}
	b := &ring[idx]

	b.attempts++
	if s.Success {
		b.successes++
	}
	// 首 token：仅流式且拿到首 token 样本。
	if s.Stream && s.FirstTokenMs != nil {
		b.ftSumMs += *s.FirstTokenMs
		b.ftCount++
	}
	// 速度：仅流式、有 usage（OutputTokens）、且分母 DurationMs > 0（首末同帧时为 0，跳过）。
	if s.Stream && s.OutputTokens != nil && s.DurationMs != nil && *s.DurationMs > 0 {
		b.spdSumTPS += float64(*s.OutputTokens) / (float64(*s.DurationMs) / 1000.0)
		b.spdCount++
	}
}

// Metrics 聚合某 (渠道, 模型) 当前窗口内的指标。窗口内无任何样本（冷启动 / 样本全过期）
// 时返回零值（三个 HasXxx 均为 false），由 router 按「最优」处理。
func (w *Window) Metrics(channelID, model string) Metrics {
	cur := w.epochOf(w.clock())
	lo := cur - int64(w.numBuckets) + 1

	w.mu.Lock()
	defer w.mu.Unlock()

	ring := w.buckets[key{channelID, model}]
	if ring == nil {
		return Metrics{}
	}

	var attempts, successes, ftSum, ftCount, spdCount int64
	var spdSum float64
	for i := range ring {
		b := &ring[i]
		if b.epoch < lo || b.epoch > cur { // 窗口外（含从未写过的零值桶 epoch=0）跳过
			continue
		}
		attempts += b.attempts
		successes += b.successes
		ftSum += b.ftSumMs
		ftCount += b.ftCount
		spdSum += b.spdSumTPS
		spdCount += b.spdCount
	}

	var m Metrics
	if attempts > 0 {
		m.SuccessRate = float64(successes) / float64(attempts)
		m.HasSuccess = true
	}
	if ftCount > 0 {
		m.FirstTokenMs = float64(ftSum) / float64(ftCount)
		m.HasFirstToken = true
	}
	if spdCount > 0 {
		m.OutSpeed = spdSum / float64(spdCount)
		m.HasOutSpeed = true
	}
	return m
}
