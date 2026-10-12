package parallelconsumer

import (
	"context"
	"testing"
	"time"
)

type testConsumer struct{}

func (testConsumer) SetRebalanceHandler(RebalanceHandler) error { return nil }
func (testConsumer) Poll(context.Context, int) (PollResult[string, string], error) {
	return PollResult[string, string]{}, nil
}
func (testConsumer) CommitSync(context.Context, CommitRequest) error { return nil }
func (testConsumer) Pause(context.Context, []TopicPartition) error   { return nil }
func (testConsumer) Resume(context.Context, []TopicPartition) error  { return nil }
func (testConsumer) Close() error                                    { return nil }

func TestOptionsValidateAppliesDefaults(t *testing.T) {
	options, err := (Options[string, string]{Consumer: testConsumer{}, KeyIdentity: func(key string) string { return key }}).Validate()
	if err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	if options.Ordering != OrderingKey {
		t.Errorf("Ordering = %v, want key", options.Ordering)
	}
	if options.MaxConcurrency != 16 || options.BatchSize != 1 {
		t.Errorf("concurrency/batch = %d/%d, want 16/1", options.MaxConcurrency, options.BatchSize)
	}
	if options.CommitInterval != 5*time.Second {
		t.Errorf("CommitInterval = %v, want 5s", options.CommitInterval)
	}
	if options.Retry.InitialDelay != time.Second || options.Retry.MaximumDelay != time.Second || options.Retry.Multiplier != 1 {
		t.Errorf("Retry defaults = %#v, want one-second fixed delay", options.Retry)
	}
	if options.KeyIdentity == nil {
		t.Fatal("Validate() dropped KeyIdentity")
	}
}

func TestOptionsValidateRejectsInvalidConfigurations(t *testing.T) {
	valid := Options[string, string]{Consumer: testConsumer{}, KeyIdentity: func(key string) string { return key }}
	tests := []struct {
		name   string
		change func(*Options[string, string])
	}{
		{"missing consumer", func(o *Options[string, string]) { o.Consumer = nil }},
		{"invalid ordering", func(o *Options[string, string]) { o.Ordering = 99 }},
		{"zero concurrency", func(o *Options[string, string]) { o.MaxConcurrency = -1 }},
		{"zero batch size", func(o *Options[string, string]) { o.BatchSize = -1 }},
		{"negative commit interval", func(o *Options[string, string]) { o.CommitInterval = -time.Second }},
		{"inverted load factors", func(o *Options[string, string]) { o.InitialLoadFactor, o.MaximumLoadFactor = 4, 3 }},
		{"negative buffer size", func(o *Options[string, string]) { o.MessageBufferSize = -1 }},
		{"retry maximum below initial", func(o *Options[string, string]) {
			o.Retry = RetryPolicy{InitialDelay: 2 * time.Second, MaximumDelay: time.Second}
		}},
		{"retry multiplier below one", func(o *Options[string, string]) { o.Retry.Multiplier = 0.5 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := valid
			test.change(&options)
			if _, err := options.Validate(); err == nil {
				t.Fatal("Validate() returned no error")
			}
		})
	}
}

func TestOptionsValidateRequiresKeyIdentityForKeyOrdering(t *testing.T) {
	_, err := (Options[string, string]{Consumer: testConsumer{}}).Validate()
	if err == nil {
		t.Fatal("Validate() returned no error without KeyIdentity")
	}
}

func TestOptionsInFlightTargetAndPinnedLoadFactor(t *testing.T) {
	options := Options[string, string]{
		Consumer: testConsumer{}, KeyIdentity: func(key string) string { return key }, MaxConcurrency: 4, BatchSize: 3,
		MessageBufferSize: 25,
	}
	factor, err := options.NewLoadFactor(time.Unix(0, 0))
	if err != nil {
		t.Fatalf("NewLoadFactor() error = %v", err)
	}
	if got := options.InFlightTarget(); got != 12 {
		t.Errorf("InFlightTarget() = %d, want 12", got)
	}
	if got := factor.Current(); got != 3 {
		t.Errorf("pinned factor = %d, want ceil(25/12) = 3", got)
	}
	if !factor.Fixed() {
		t.Error("buffer-sized factor is not fixed")
	}
}
