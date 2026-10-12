package parallelconsumer

import (
	"errors"
	"fmt"
	"time"
)

const (
	defaultBatchSize       = 1
	defaultMaxConcurrency  = 16
	defaultInitialLoad     = 2
	defaultMaximumLoad     = 100
	defaultCommitInterval  = 5 * time.Second
	defaultRetryInitial    = time.Second
	defaultRetryMaximum    = time.Second
	defaultRetryMultiplier = 1.0
)

// RetryPolicy configures the delay between attempts after a handler failure.
type RetryPolicy struct {
	InitialDelay time.Duration
	MaximumDelay time.Duration
	Multiplier   float64
}

// Options configures a processor. Zero values select defaults: key ordering,
// 16 concurrent handlers, one record per batch, and a five-second commit
// interval. Set KeyIdentity when decoded keys need a custom stable identity.
type Options[K, V any] struct {
	Consumer          Consumer[K, V]
	Ordering          Ordering
	MaxConcurrency    int
	BatchSize         int
	Retry             RetryPolicy
	CommitInterval    time.Duration
	InitialLoadFactor int
	MaximumLoadFactor int
	MessageBufferSize int
	MetadataPolicy    InvalidMetadataPolicy
	// KeyIdentity returns a stable identity for a decoded key. It is required
	// for key ordering because Go values such as []byte are not comparable.
	// Null keys use one shared identity within each partition.
	KeyIdentity func(K) string
}

// Validate returns a copy with defaults applied, or an error for an invalid
// configuration. It does not mutate the caller's Options value.
func (o Options[K, V]) Validate() (Options[K, V], error) {
	if o.Consumer == nil {
		return o, errors.New("parallelconsumer: Consumer is required")
	}
	if o.Ordering > OrderingUnordered {
		return o, fmt.Errorf("parallelconsumer: invalid ordering %d", o.Ordering)
	}
	if o.MaxConcurrency == 0 {
		o.MaxConcurrency = defaultMaxConcurrency
	}
	if o.MaxConcurrency < 1 {
		return o, errors.New("parallelconsumer: MaxConcurrency must be positive")
	}
	if o.BatchSize == 0 {
		o.BatchSize = defaultBatchSize
	}
	if o.BatchSize < 1 {
		return o, errors.New("parallelconsumer: BatchSize must be positive")
	}
	if o.Ordering == OrderingKey && o.KeyIdentity == nil {
		return o, errors.New("parallelconsumer: KeyIdentity is required for key ordering")
	}
	if o.MetadataPolicy != InvalidMetadataIgnore && o.MetadataPolicy != InvalidMetadataFail {
		return o, fmt.Errorf("parallelconsumer: invalid metadata policy %d", o.MetadataPolicy)
	}
	if o.CommitInterval == 0 {
		o.CommitInterval = defaultCommitInterval
	}
	if o.CommitInterval < 0 {
		return o, errors.New("parallelconsumer: CommitInterval cannot be negative")
	}
	if o.InitialLoadFactor == 0 {
		o.InitialLoadFactor = defaultInitialLoad
	}
	if o.MaximumLoadFactor == 0 {
		o.MaximumLoadFactor = defaultMaximumLoad
	}
	if o.InitialLoadFactor < 1 || o.MaximumLoadFactor < o.InitialLoadFactor {
		return o, errors.New("parallelconsumer: load factors must be positive and maximum must be at least initial")
	}
	if o.MessageBufferSize < 0 {
		return o, errors.New("parallelconsumer: MessageBufferSize cannot be negative")
	}
	if o.Retry.InitialDelay == 0 {
		o.Retry.InitialDelay = defaultRetryInitial
	}
	if o.Retry.MaximumDelay == 0 {
		o.Retry.MaximumDelay = max(defaultRetryMaximum, o.Retry.InitialDelay)
	}
	if o.Retry.Multiplier == 0 {
		o.Retry.Multiplier = defaultRetryMultiplier
	}
	if o.Retry.InitialDelay < 0 || o.Retry.MaximumDelay < o.Retry.InitialDelay {
		return o, errors.New("parallelconsumer: retry delays must be non-negative and maximum must be at least initial")
	}
	if o.Retry.Multiplier < 1 {
		return o, errors.New("parallelconsumer: Retry.Multiplier must be at least 1")
	}
	if o.MaxConcurrency > int(^uint(0)>>1)/o.BatchSize {
		return o, errors.New("parallelconsumer: MaxConcurrency * BatchSize overflows int")
	}
	return o, nil
}

// InFlightTarget returns the concurrency limit multiplied by the batch size.
func (o Options[K, V]) InFlightTarget() int {
	return o.MaxConcurrency * o.BatchSize
}

// NewLoadFactor returns the load factor for these options. A nonzero
// MessageBufferSize fixes the factor so the buffer target stays predictable.
func (o Options[K, V]) NewLoadFactor(now time.Time) (*LoadFactor, error) {
	validated, err := o.Validate()
	if err != nil {
		return nil, err
	}
	if validated.MessageBufferSize > 0 {
		target := validated.InFlightTarget()
		factor := validated.MessageBufferSize / target
		if validated.MessageBufferSize%target != 0 {
			factor++
		}
		return NewFixedLoadFactor(factor, now), nil
	}
	return NewLoadFactor(validated.InitialLoadFactor, validated.MaximumLoadFactor, now)
}
