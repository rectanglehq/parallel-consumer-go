package parallelconsumer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type processorTestConsumer struct {
	mu          sync.Mutex
	handler     RebalanceHandler
	polled      bool
	commits     []CommitRequest
	closed      bool
	firstRecord Record[string, string]
}

func (c *processorTestConsumer) SetRebalanceHandler(handler RebalanceHandler) error {
	c.mu.Lock()
	c.handler = handler
	c.mu.Unlock()
	return handler.OnPartitionsAssigned(context.Background(), map[TopicPartition]OffsetAndMetadata{
		{Topic: "jobs", Partition: 0}: {Offset: 10},
	}, 1)
}

func (c *processorTestConsumer) Poll(ctx context.Context, _ int) (PollResult[string, string], error) {
	c.mu.Lock()
	if !c.polled {
		c.polled = true
		record := c.firstRecord
		c.mu.Unlock()
		return PollResult[string, string]{Records: []Record[string, string]{record}}, nil
	}
	c.mu.Unlock()
	<-ctx.Done()
	return PollResult[string, string]{}, ctx.Err()
}

func (c *processorTestConsumer) CommitSync(_ context.Context, offsets CommitRequest) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	commit := make(CommitRequest, len(offsets))
	for tp, offset := range offsets {
		commit[tp] = offset
	}
	c.commits = append(c.commits, commit)
	return nil
}

func (*processorTestConsumer) Pause(context.Context, []TopicPartition) error  { return nil }
func (*processorTestConsumer) Resume(context.Context, []TopicPartition) error { return nil }
func (c *processorTestConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func TestProcessorHandlesAndCommitsCompletedRecord(t *testing.T) {
	consumer := &processorTestConsumer{firstRecord: Record[string, string]{
		Topic: "jobs", Partition: 0, Offset: 10, Key: "order-1", KeyPresent: true, Value: "run",
	}}
	processor, err := NewProcessor(Options[string, string]{
		Consumer:       consumer,
		Ordering:       OrderingPartition,
		MaxConcurrency: 1,
		BatchSize:      1,
		CommitInterval: time.Hour,
		Retry:          RetryPolicy{InitialDelay: time.Millisecond, MaximumDelay: time.Millisecond},
	})
	if err != nil {
		t.Fatalf("NewProcessor() error = %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handled := make(chan []Record[string, string], 1)
	runDone := make(chan error, 1)
	go func() {
		runDone <- processor.Run(runCtx, func(_ context.Context, records []Record[string, string]) error {
			handled <- records
			return nil
		})
	}()
	select {
	case records := <-handled:
		if len(records) != 1 || records[0].Offset != 10 || records[0].Value != "run" {
			t.Fatalf("handled records = %#v, want the polled record", records)
		}
	case <-time.After(time.Second):
		t.Fatal("processor did not dispatch the polled record")
	}
	cancel()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after cancellation")
	}
	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	if len(consumer.commits) != 1 {
		t.Fatalf("commit count = %d, want 1", len(consumer.commits))
	}
	wantPartition := TopicPartition{Topic: "jobs", Partition: 0}
	if got := consumer.commits[0][wantPartition]; got != (OffsetAndMetadata{Offset: 11}) {
		t.Errorf("committed progress = %#v, want offset 11 without sparse metadata", got)
	}
	if !consumer.closed {
		t.Error("processor shutdown did not close its consumer")
	}
}
