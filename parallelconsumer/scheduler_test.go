package parallelconsumer

import (
	"errors"
	"testing"
	"time"
)

func TestSchedulerBatchesAvailableLanesAndLocksThem(t *testing.T) {
	options := Options[string, string]{
		Ordering: OrderingKey, BatchSize: 3,
		KeyIdentity: func(key string) string { return key },
	}
	scheduler := newWorkScheduler(options)
	now := time.Unix(100, 0)
	scheduler.enqueue([]Record[string, string]{
		{Topic: "t", Partition: 0, Offset: 1, Key: "a", KeyPresent: true},
		{Topic: "t", Partition: 0, Offset: 2, Key: "b", KeyPresent: true},
		{Topic: "t", Partition: 0, Offset: 3, Key: "a", KeyPresent: true},
	})

	batch := scheduler.takeBatch(now, 3)
	if batch == nil || len(batch.records) != 3 {
		t.Fatalf("takeBatch() = %#v, want a three-record batch", batch)
	}
	if scheduler.inFlightLanes() != 2 {
		t.Fatalf("in-flight lanes = %d, want 2", scheduler.inFlightLanes())
	}
	if next := scheduler.takeBatch(now, 3); next != nil {
		t.Fatalf("dispatched work while both lanes were active: %#v", next)
	}
	scheduler.finishBatch(batch, nil, now)
	if scheduler.queuedRecords() != 0 || scheduler.inFlightLanes() != 0 {
		t.Fatalf("scheduler not drained after success: queued=%d active=%d", scheduler.queuedRecords(), scheduler.inFlightLanes())
	}
}

func TestSchedulerRetriesBatchAndPreservesLaneOrder(t *testing.T) {
	options := Options[string, string]{
		Ordering: OrderingPartition, BatchSize: 1,
		Retry: RetryPolicy{InitialDelay: time.Second, MaximumDelay: 4 * time.Second, Multiplier: 2},
	}
	scheduler := newWorkScheduler(options)
	now := time.Unix(100, 0)
	scheduler.enqueue([]Record[string, string]{
		{Topic: "t", Partition: 0, Offset: 10},
		{Topic: "t", Partition: 0, Offset: 11},
	})

	first := scheduler.takeBatch(now, 1)
	if first == nil || first.records[0].record.Offset != 10 {
		t.Fatalf("first batch = %#v, want offset 10", first)
	}
	scheduler.finishBatch(first, errors.New("handler failed"), now)
	if next := scheduler.takeBatch(now.Add(time.Second-time.Nanosecond), 1); next != nil {
		t.Fatalf("retried before delay elapsed: %#v", next)
	}
	retry := scheduler.takeBatch(now.Add(time.Second), 1)
	if retry == nil || retry.records[0].record.Offset != 10 {
		t.Fatalf("retry batch = %#v, want retried offset 10 before offset 11", retry)
	}
	scheduler.finishBatch(retry, nil, now.Add(time.Second))
	second := scheduler.takeBatch(now.Add(time.Second), 1)
	if second == nil || second.records[0].record.Offset != 11 {
		t.Fatalf("second batch = %#v, want offset 11 after successful retry", second)
	}
}

func TestSchedulerRetryDelayCapsAtMaximum(t *testing.T) {
	scheduler := newWorkScheduler(Options[string, string]{
		Retry: RetryPolicy{InitialDelay: time.Second, MaximumDelay: 4 * time.Second, Multiplier: 2},
	})
	for retry, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second} {
		if got := scheduler.retryDelay(retry); got != want {
			t.Errorf("retryDelay(%d) = %v, want %v", retry, got, want)
		}
	}
}
