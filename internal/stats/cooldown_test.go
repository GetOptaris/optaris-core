package stats_test

import (
	"testing"
	"time"

	"github.com/getoptaris/optaris-core/internal/stats"
)

func TestCooldownSetThenCooled(t *testing.T) {
	clk := newClock()
	c := stats.NewCooldown(clk.now)

	if c.Cooled(ch1, m1) {
		t.Errorf("未设置时不应冷却")
	}
	c.Set(ch1, m1, clk.now().Add(20*time.Second))
	if !c.Cooled(ch1, m1) {
		t.Errorf("Set 后应冷却中")
	}
}

func TestCooldownExpiresByClock(t *testing.T) {
	clk := newClock()
	c := stats.NewCooldown(clk.now)

	until := clk.now().Add(20 * time.Second)
	c.Set(ch1, m1, until)

	clk.advance(19 * time.Second)
	if !c.Cooled(ch1, m1) {
		t.Errorf("未到截止应仍冷却")
	}
	// now == until：视为已解除。
	clk.advance(1 * time.Second)
	if c.Cooled(ch1, m1) {
		t.Errorf("now==until 应已解除")
	}
}

func TestCooldownClear(t *testing.T) {
	clk := newClock()
	c := stats.NewCooldown(clk.now)

	c.Set(ch1, m1, clk.now().Add(time.Hour))
	c.Clear(ch1, m1)
	if c.Cooled(ch1, m1) {
		t.Errorf("Clear 后应立即解除")
	}
}

func TestCooldownGranularityPerChannelModel(t *testing.T) {
	clk := newClock()
	c := stats.NewCooldown(clk.now)

	c.Set(ch1, m1, clk.now().Add(time.Hour))
	if c.Cooled(ch1, "model-b") {
		t.Errorf("同渠道另一模型不应受影响")
	}
	if c.Cooled("ch_2", m1) {
		t.Errorf("另一渠道同模型不应受影响")
	}
	if !c.Cooled(ch1, m1) {
		t.Errorf("目标二元组应冷却中")
	}
}
