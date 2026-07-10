package stats_test

import (
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/internal/stats"
)

// fakeClock is a manually advanceable fake clock, injected into Window/Cooldown. Its basis is a
// large fixed instant, avoiding the epoch 0 / negative boundary (near UnixNano 0 the bucket index
// sticks close to 0, disturbing expiry decisions).
type fakeClock struct{ t time.Time }

func newClock() *fakeClock {
	return &fakeClock{t: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}
}
func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func i64(v int64) *int64 { return &v }

// approx is a floating-point tolerance assertion.
func approx(t *testing.T, got, want float64) {
	t.Helper()
	const eps = 1e-9
	if got-want > eps || want-got > eps {
		t.Errorf("got %v, want %v", got, want)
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
		t.Errorf("cold start should have no samples for all three, got %+v", m)
	}
}

func TestWindowRecordThenMetrics(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// 3 attempts: 2 succeed, 1 fails → success rate 2/3.
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(100), OutputTokens: i64(200), DurationMs: i64(1000)})
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(300), OutputTokens: i64(100), DurationMs: i64(1000)})
	w.Record(ch1, m1, stats.Sample{Success: false, Stream: true})

	m := w.Metrics(ch1, m1)
	if !m.HasSuccess || !m.HasFirstToken || !m.HasOutSpeed {
		t.Fatalf("should have samples for all three, got %+v", m)
	}
	approx(t, m.SuccessRate, 2.0/3.0)
	// first-token mean = (100+300)/2 = 200 (the third, failed attempt has no first-token sample).
	approx(t, m.FirstTokenMs, 200)
	// speed samples: 200tok/1s=200tps, 100tok/1s=100tps → mean 150tps.
	approx(t, m.OutSpeed, 150)
}

func TestWindowSuccessRateIncludesFailures(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// 1 succeeds, 3 fail → denominator includes all failed attempts → 1/4.
	w.Record(ch1, m1, stats.Sample{Success: true})
	w.Record(ch1, m1, stats.Sample{Success: false})
	w.Record(ch1, m1, stats.Sample{Success: false})
	w.Record(ch1, m1, stats.Sample{Success: false})

	m := w.Metrics(ch1, m1)
	approx(t, m.SuccessRate, 0.25)
	if m.HasFirstToken || m.HasOutSpeed {
		t.Errorf("non-streaming attempts should not produce first-token / speed samples, got %+v", m)
	}
}

func TestWindowSpeedZeroDurationSkipped(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// first and last in the same frame → DurationMs=0 → speed sample skipped; but success and first
	// token still count.
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(50), OutputTokens: i64(10), DurationMs: i64(0)})

	m := w.Metrics(ch1, m1)
	if !m.HasSuccess {
		t.Errorf("success should be counted")
	}
	if !m.HasFirstToken {
		t.Errorf("first token should be counted")
	}
	if m.HasOutSpeed {
		t.Errorf("a speed sample with DurationMs=0 should be skipped, got OutSpeed=%v", m.OutSpeed)
	}
}

func TestWindowSpeedMissingUsageSkipped(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	// missing usage (OutputTokens=nil) → speed sample not counted.
	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(50), DurationMs: i64(1000)})

	m := w.Metrics(ch1, m1)
	if m.HasOutSpeed {
		t.Errorf("a speed sample missing usage should be skipped, got OutSpeed=%v", m.OutSpeed)
	}
}

func TestWindowSamplesExpireAcrossWindow(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now) // bucket width 10s

	w.Record(ch1, m1, stats.Sample{Success: true, Stream: true, FirstTokenMs: i64(100), OutputTokens: i64(200), DurationMs: i64(1000)})
	if m := w.Metrics(ch1, m1); !m.HasSuccess {
		t.Fatalf("should have a sample right after writing")
	}

	// advance exactly one bucket width: the old sample is still within the window.
	clk.advance(10 * time.Second)
	if m := w.Metrics(ch1, m1); !m.HasSuccess {
		t.Errorf("after advancing one bucket width the old sample should still be within the window")
	}

	// advance past the whole window (≥ 10m): all old samples expire → back to cold start.
	clk.advance(10*time.Minute + time.Second)
	m := w.Metrics(ch1, m1)
	if m.HasSuccess || m.HasFirstToken || m.HasOutSpeed {
		t.Errorf("after passing the whole window all samples should be expired, got %+v", m)
	}
}

func TestWindowOldBucketReusedNotDoubleCounted(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now) // 60 buckets × 10s

	w.Record(ch1, m1, stats.Sample{Success: true})
	// advance a full 60 bucket widths (= 10m): the ring array returns to the same slot, and the
	// mismatched old epoch should be zeroed, so the sample from 10 minutes ago must not be counted.
	clk.advance(60 * 10 * time.Second)
	w.Record(ch1, m1, stats.Sample{Success: false})

	m := w.Metrics(ch1, m1)
	// only the second (failed) sample should be seen: denominator 1, numerator 0.
	approx(t, m.SuccessRate, 0)
}

func TestWindowGranularityPerChannelModel(t *testing.T) {
	clk := newClock()
	w := stats.NewWindow(10*time.Minute, 60, clk.now)

	w.Record(ch1, m1, stats.Sample{Success: true})
	w.Record(ch1, "model-b", stats.Sample{Success: false})
	w.Record("ch_2", m1, stats.Sample{Success: false})

	if m := w.Metrics(ch1, m1); !m.HasSuccess || m.SuccessRate != 1 {
		t.Errorf("(ch1,m1) should be independent =1, got %+v", m)
	}
	if m := w.Metrics(ch1, "model-b"); m.SuccessRate != 0 {
		t.Errorf("(ch1,model-b) should be independent =0, got %+v", m)
	}
	if m := w.Metrics("ch_2", m1); m.SuccessRate != 0 {
		t.Errorf("(ch_2,m1) should be independent =0, got %+v", m)
	}
}

func TestWindowDefaultNumBuckets(t *testing.T) {
	clk := newClock()
	// numBuckets ≤ 0 should fall back to the default 60; bucket width = 10m/60 = 10s. Verify expiry
	// after advancing 10m+.
	w := stats.NewWindow(10*time.Minute, 0, clk.now)
	w.Record(ch1, m1, stats.Sample{Success: true})
	clk.advance(11 * time.Minute)
	if m := w.Metrics(ch1, m1); m.HasSuccess {
		t.Errorf("under the default 60 buckets, advancing 11m should expire, got %+v", m)
	}
}

func TestWindowDegenerateWindowFallsBack(t *testing.T) {
	// A degenerate window (≤0, or so small that "window/buckets" truncates to 0, e.g. 30ns/60=0) makes
	// the bucket width 0 and epochOf's integer division-by-zero panic. NewWindow should fall back to
	// the default 10m/60: verify one by one "no panic + fall back to a 10m-scale window" (readable
	// right after writing, expires after advancing 11m). In production, window comes from the
	// PATCH-able settings.StatsWindow, and this covers illegal configs such as stats_window=0 not
	// crashing.
	for _, badWindow := range []time.Duration{0, -time.Minute, 30 * time.Nanosecond} {
		clk := newClock()
		w := stats.NewWindow(badWindow, 60, clk.now)

		w.Record(ch1, m1, stats.Sample{Success: true}) // passing means it did not panic
		if m := w.Metrics(ch1, m1); !m.HasSuccess {
			t.Errorf("after window=%v falls back, should have a sample right after writing, got %+v", badWindow, m)
		}
		clk.advance(11 * time.Minute)
		if m := w.Metrics(ch1, m1); m.HasSuccess {
			t.Errorf("after window=%v falls back to the default 10m window, advancing 11m should expire, got %+v", badWindow, m)
		}
	}
}
