package stats_test

import (
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/internal/stats"
)

// fakeClock 是可手动推进的假时钟，供 Window/Cooldown 注入。基准取一个大的固定时刻，
// 避开 epoch 0 / 负数边界（UnixNano 为 0 附近时分桶序号会贴近 0，干扰过期判定）。
type fakeClock struct{ t time.Time }

func newClock() *fakeClock {
	return &fakeClock{t: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}
}
func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func i64(v int64) *int64 { return &v }

// approx 浮点容差断言。
func approx(t *testing.T, got, want float64) {
	t.Helper()
	const eps = 1e-9
	if got-want > eps || want-got > eps {
		t.Errorf("got %v, 期望 %v", got, want)
	}
}

const (
	ch1 = "ch_1"
	m1  = "model-a"
)

// ---- Window ----

func TestWindowColdStartNoSamples(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	m := w.Metrics(ch1, m1)
	if m.HasSuccess || m.HasFirstToken || m.HasOutSpeed {
		t.Errorf("冷启动应三项均无样本, 实得 %+v", m)
	}
}

func TestWindowRecordThenMetrics(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// 3 次尝试：2 成 1 败 → 成功率 2/3。
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(100), OutputTokens: i64(200), DurationMs: i64(1000)})
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(300), OutputTokens: i64(100), DurationMs: i64(1000)})
	w.Record(ch1, m1, stats.Sample{Success: false, Stream: true})

	m := w.Metrics(ch1, m1)
	if !m.HasSuccess || !m.HasFirstToken || !m.HasOutSpeed {
		t.Fatalf("应三项均有样本, 实得 %+v", m)
	}
	approx(t, m.SuccessRate, 2.0/3.0)
	// 首 token 均值 = (100+300)/2 = 200（第三次失败无首 token 样本）。
	approx(t, m.FirstTokenMs, 200)
	// 速度样本：200tok/1s=200tps、100tok/1s=100tps → 均值 150tps。
	approx(t, m.OutSpeed, 150)
}

func TestWindowSuccessRateIncludesFailures(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// 1 成 3 败 → 分母含全部失败尝试 → 1/4。
	w.Record(ch1, m1, stats.Sample{Success: true})
	w.Record(ch1, m1, stats.Sample{Success: false})
	w.Record(ch1, m1, stats.Sample{Success: false})
	w.Record(ch1, m1, stats.Sample{Success: false})

	m := w.Metrics(ch1, m1)
	approx(t, m.SuccessRate, 0.25)
	if m.HasFirstToken || m.HasOutSpeed {
		t.Errorf("非流式尝试不应产生首 token / 速度样本, 实得 %+v", m)
	}
}

func TestWindowSpeedZeroDurationSkipped(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// 首末同帧 → DurationMs=0 → 速度样本跳过；但 success 与首 token 仍计入。
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(50), OutputTokens: i64(10), DurationMs: i64(0)})

	m := w.Metrics(ch1, m1)
	if !m.HasSuccess {
		t.Errorf("success 应计入")
	}
	if !m.HasFirstToken {
		t.Errorf("首 token 应计入")
	}
	if m.HasOutSpeed {
		t.Errorf("DurationMs=0 的速度样本应被跳过, 实得 OutSpeed=%v", m.OutSpeed)
	}
}

func TestWindowSpeedMissingUsageSkipped(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// 缺 usage（OutputTokens=nil）→ 速度样本不计入。
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(50), DurationMs: i64(1000)})

	m := w.Metrics(ch1, m1)
	if m.HasOutSpeed {
		t.Errorf("缺 usage 的速度样本应被跳过, 实得 OutSpeed=%v", m.OutSpeed)
	}
}

func TestWindowSamplesExpireAcrossWindow(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now) // 桶宽 10s

	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(100), OutputTokens: i64(200), DurationMs: i64(1000)})
	if m := w.Metrics(ch1, m1); !m.HasSuccess {
		t.Fatalf("刚写入应有样本")
	}

	// 推进刚好一个桶宽：旧样本仍在窗口内。
	clk.advance(10 * time.Second)
	if m := w.Metrics(ch1, m1); !m.HasSuccess {
		t.Errorf("推进一个桶宽后旧样本应仍在窗口内")
	}

	// 推进越过整窗（≥ 10m）：旧样本全部过期 → 回到冷启动。
	clk.advance(10*time.Minute + time.Second)
	m := w.Metrics(ch1, m1)
	if m.HasSuccess || m.HasFirstToken || m.HasOutSpeed {
		t.Errorf("越过整窗后样本应全部过期, 实得 %+v", m)
	}
}

func TestWindowOldBucketReusedNotDoubleCounted(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now) // 60 桶 × 10s

	w.Record(ch1, m1, stats.Sample{Success: true})
	// 推进整整 60 个桶宽（= 10m）：环形数组回到同一槽位，旧 epoch 不符应被清零，
	// 不能把 10 分钟前的样本算进来。
	clk.advance(60 * 10 * time.Second)
	w.Record(ch1, m1, stats.Sample{Success: false})

	m := w.Metrics(ch1, m1)
	// 只应看到第二次（失败）样本：分母 1、分子 0。
	approx(t, m.SuccessRate, 0)
}

func TestWindowGranularityPerChannelModel(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	w.Record(ch1, m1, stats.Sample{Success: true})
	w.Record(ch1, "model-b", stats.Sample{Success: false})
	w.Record("ch_2", m1, stats.Sample{Success: false})

	if m := w.Metrics(ch1, m1); !m.HasSuccess || m.SuccessRate != 1 {
		t.Errorf("(ch1,m1) 应独立=1, 实得 %+v", m)
	}
	if m := w.Metrics(ch1, "model-b"); m.SuccessRate != 0 {
		t.Errorf("(ch1,model-b) 应独立=0, 实得 %+v", m)
	}
	if m := w.Metrics("ch_2", m1); m.SuccessRate != 0 {
		t.Errorf("(ch_2,m1) 应独立=0, 实得 %+v", m)
	}
}

func TestWindowDefaultNumBuckets(t *testing.T) {
	clk := newClock()
	// numBuckets ≤ 0 应回落默认 60；桶宽 = 10m/60 = 10s。验证推进 10m+ 后过期。
	w := stats.NewWindow(10*time.Minute, 0, clk.now)
	w.Record(ch1, m1, stats.Sample{Success: true})
	clk.advance(11 * time.Minute)
	if m := w.Metrics(ch1, m1); m.HasSuccess {
		t.Errorf("默认 60 桶下推进 11m 应过期, 实得 %+v", m)
	}
}

func TestWindowDegenerateWindowFallsBack(t *testing.T) {
	// 退化 window（≤0，或小到「window/桶数」截断为 0 如 30ns/60=0）会让桶宽为 0、
	// epochOf 整数除零 panic。NewWindow 应回落默认 10m/60：逐个验证「不 panic + 回落到
	// 10m 量级窗口」（刚写入可读、推进 11m 过期）。生产里 window 来自可 PATCH 的
	// settings.StatsWindow，这条覆盖 stats_window=0 等非法配置不致崩溃。
	for _, badWindow := range []time.Duration{0, -time.Minute, 30 * time.Nanosecond} {
		clk := newClock()
		w := stats.NewWindow(badWindow, 60, clk.now)

		w.Record(ch1, m1, stats.Sample{Success: true}) // 不 panic 即过关
		if m := w.Metrics(ch1, m1); !m.HasSuccess {
			t.Errorf("window=%v 回落后刚写入应有样本, 实得 %+v", badWindow, m)
		}
		clk.advance(11 * time.Minute)
		if m := w.Metrics(ch1, m1); m.HasSuccess {
			t.Errorf("window=%v 回落默认 10m 窗口后推进 11m 应过期, 实得 %+v", badWindow, m)
		}
	}
}
