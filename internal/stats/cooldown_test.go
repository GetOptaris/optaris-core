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
		t.Errorf("should not be cooling down when not set")
	}
	c.Set(ch1, m1, clk.now().Add(20*time.Second))
	if !c.Cooled(ch1, m1) {
		t.Errorf("should be cooling down after Set")
	}
}

func TestCooldownExpiresByClock(t *testing.T) {
	clk := newClock()
	c := stats.NewCooldown(clk.now)

	until := clk.now().Add(20 * time.Second)
	c.Set(ch1, m1, until)

	clk.advance(19 * time.Second)
	if !c.Cooled(ch1, m1) {
		t.Errorf("should still be cooling down before the deadline")
	}
	// now == until: treated as released.
	clk.advance(1 * time.Second)
	if c.Cooled(ch1, m1) {
		t.Errorf("now==until should already be released")
	}
}

func TestCooldownClear(t *testing.T) {
	clk := newClock()
	c := stats.NewCooldown(clk.now)

	c.Set(ch1, m1, clk.now().Add(time.Hour))
	c.Clear(ch1, m1)
	if c.Cooled(ch1, m1) {
		t.Errorf("should be released immediately after Clear")
	}
}

func TestCooldownGranularityPerChannelModel(t *testing.T) {
	clk := newClock()
	c := stats.NewCooldown(clk.now)

	c.Set(ch1, m1, clk.now().Add(time.Hour))
	if c.Cooled(ch1, "model-b") {
		t.Errorf("another model on the same channel should not be affected")
	}
	if c.Cooled("ch_2", m1) {
		t.Errorf("the same model on another channel should not be affected")
	}
	if !c.Cooled(ch1, m1) {
		t.Errorf("the target pair should be cooling down")
	}
}
