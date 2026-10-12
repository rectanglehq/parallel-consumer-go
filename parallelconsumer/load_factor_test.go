package parallelconsumer

import (
	"testing"
	"time"
)

func TestLoadFactorStepsOnlyAfterWarmUpAndCooldown(t *testing.T) {
	start := time.Unix(100, 0)
	factor, err := NewLoadFactor(2, 4, start)
	if err != nil {
		t.Fatalf("NewLoadFactor() error = %v", err)
	}
	if factor.StepUp(start.Add(2*time.Second), true, true) {
		t.Fatal("factor stepped at warm-up boundary")
	}
	if !factor.StepUp(start.Add(2*time.Second+time.Nanosecond), true, true) {
		t.Fatal("factor did not step after warm-up")
	}
	if factor.Current() != 3 {
		t.Fatalf("Current() = %d, want 3", factor.Current())
	}
	if factor.StepUp(start.Add(4*time.Second+time.Nanosecond), true, true) {
		t.Fatal("factor stepped at cooldown boundary")
	}
	if !factor.StepUp(start.Add(4*time.Second+2*time.Nanosecond), true, true) {
		t.Fatal("factor did not step after cooldown")
	}
	if factor.Current() != 4 || factor.StepUp(start.Add(10*time.Second), true, true) {
		t.Fatalf("factor did not stop at maximum: %d", factor.Current())
	}
}

func TestLoadFactorRequiresLowQueueAndFulfilledRequest(t *testing.T) {
	start := time.Unix(100, 0)
	factor, err := NewLoadFactor(1, 3, start)
	if err != nil {
		t.Fatalf("NewLoadFactor() error = %v", err)
	}
	ready := start.Add(3 * time.Second)
	if factor.StepUp(ready, false, true) || factor.StepUp(ready, true, false) {
		t.Fatal("factor stepped without both readiness conditions")
	}
	if got := factor.Current(); got != 1 {
		t.Fatalf("Current() = %d, want 1", got)
	}
}
