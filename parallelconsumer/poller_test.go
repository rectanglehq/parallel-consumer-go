package parallelconsumer

import (
	"context"
	"testing"
	"time"
)

type blockingPollConsumer struct {
	entered chan struct{}
	paused  chan []TopicPartition
	closed  chan struct{}
}

func (c *blockingPollConsumer) SetRebalanceHandler(RebalanceHandler) error { return nil }
func (c *blockingPollConsumer) Poll(ctx context.Context, _ int) (PollResult[string, string], error) {
	select {
	case c.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return PollResult[string, string]{}, ctx.Err()
}
func (c *blockingPollConsumer) CommitSync(context.Context, CommitRequest) error { return nil }
func (c *blockingPollConsumer) Pause(_ context.Context, partitions []TopicPartition) error {
	c.paused <- partitions
	return nil
}
func (c *blockingPollConsumer) Resume(context.Context, []TopicPartition) error { return nil }
func (c *blockingPollConsumer) Close() error {
	close(c.closed)
	return nil
}

func TestConsumerPollerWakesPollToRunCommands(t *testing.T) {
	consumer := &blockingPollConsumer{
		entered: make(chan struct{}, 2),
		paused:  make(chan []TopicPartition, 1),
		closed:  make(chan struct{}),
	}
	poller := newConsumerPoller[string, string](consumer, 10)
	stopped := make(chan struct{})
	go func() {
		poller.run(context.Background())
		close(stopped)
	}()

	select {
	case <-consumer.entered:
	case <-time.After(time.Second):
		t.Fatal("poller did not enter Poll")
	}
	partitions := []TopicPartition{{Topic: "orders", Partition: 2}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := poller.pause(ctx, partitions); err != nil {
		t.Fatalf("pause() error = %v", err)
	}
	select {
	case got := <-consumer.paused:
		if len(got) != 1 || got[0] != partitions[0] {
			t.Fatalf("paused partitions = %#v, want %#v", got, partitions)
		}
	case <-time.After(time.Second):
		t.Fatal("poller did not execute pause after waking Poll")
	}
	if err := poller.close(ctx); err != nil {
		t.Fatalf("close() error = %v", err)
	}
	select {
	case <-consumer.closed:
	case <-time.After(time.Second):
		t.Fatal("poller did not close consumer")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("poller did not stop after close")
	}
}
