package parallelconsumer

import (
	"errors"
	"sync"
	"time"
)

const (
	loadFactorWarmUp   = 2 * time.Second
	loadFactorCoolDown = 2 * time.Second
)

// LoadFactor adjusts the amount of queued work relative to the concurrency
// target. It grows only when the executor has room and the previous request was
// filled, so an idle queue does not cause needless buffering.
type LoadFactor struct {
	mu        sync.Mutex
	startedAt time.Time
	lastStep  time.Time
	current   int
	maximum   int
	fixed     bool
}

// NewLoadFactor creates an adjustable factor with the given initial and
// maximum values.
func NewLoadFactor(initial, maximum int, now time.Time) (*LoadFactor, error) {
	if initial < 1 || maximum < initial {
		return nil, errors.New("parallelconsumer: load factor bounds must be positive and maximum must be at least initial")
	}
	return &LoadFactor{
		startedAt: now,
		current:   initial,
		maximum:   maximum,
		fixed:     initial == maximum,
	}, nil
}

// NewFixedLoadFactor creates a factor that never steps.
func NewFixedLoadFactor(factor int, now time.Time) *LoadFactor {
	if factor < 1 {
		factor = 1
	}
	return &LoadFactor{
		startedAt: now,
		current:   factor,
		maximum:   factor,
		fixed:     true,
	}
}

// Current returns the factor currently in effect.
func (l *LoadFactor) Current() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.current
}

// Maximum returns the factor ceiling.
func (l *LoadFactor) Maximum() int {
	return l.maximum
}

// Fixed reports whether the factor is pinned at its ceiling.
func (l *LoadFactor) Fixed() bool {
	return l.fixed
}

// StepUp increases the factor by one when the executor queue is low and the
// previous work request was fulfilled. The warm-up and interval checks avoid
// rapid growth. The caller supplies now so scheduling decisions are
// deterministic.
func (l *LoadFactor) StepUp(now time.Time, queueLow, previousRequestFulfilled bool) bool {
	if !queueLow || !previousRequestFulfilled {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fixed || l.current >= l.maximum || now.Sub(l.startedAt) <= loadFactorWarmUp {
		return false
	}
	if !l.lastStep.IsZero() && now.Sub(l.lastStep) <= loadFactorCoolDown {
		return false
	}
	l.current++
	l.lastStep = now
	return true
}
