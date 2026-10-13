//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rectanglehq/parallel-consumer-go/franzgo"
	pc "github.com/rectanglehq/parallel-consumer-go/parallelconsumer"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	brokerStartupTimeout = 5 * time.Minute
	testTimeout          = 15 * time.Second
	providerEnv          = "PARALLEL_CONSUMER_TESTCONTAINER_PROVIDER"
)

var (
	seedBroker string
	topicID    atomic.Uint64
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), brokerStartupTimeout)
	defer cancel()

	containerOptions := []tc.ContainerCustomizer{
		redpanda.WithAutoCreateTopics(),
		tc.WithLogger(log.New(os.Stderr, "testcontainers: ", log.LstdFlags)),
	}
	provider := strings.ToLower(os.Getenv(providerEnv))
	if provider == "" && runtime.GOOS == "darwin" {
		provider = "podman"
	}
	if provider == "podman" || (provider == "" && strings.Contains(strings.ToLower(os.Getenv("DOCKER_HOST")), "podman")) {
		containerOptions = append(containerOptions, tc.WithProvider(tc.ProviderPodman))
	} else if provider != "" && provider != "docker" {
		fmt.Fprintf(os.Stderr, "%s must be 'docker' or 'podman', got %q\n", providerEnv, provider)
		os.Exit(1)
	}
	container, err := redpanda.Run(ctx, "docker.redpanda.com/redpandadata/redpanda:v25.2.4", containerOptions...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "start Redpanda container: %v\n", err)
		os.Exit(1)
	}
	seedBroker, err = container.KafkaSeedBroker(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "get Redpanda broker: %v\n", err)
		_ = container.Terminate(context.Background())
		os.Exit(1)
	}

	code := m.Run()
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := container.Terminate(cleanupCtx); err != nil {
		fmt.Fprintf(os.Stderr, "stop Redpanda container: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	cleanupCancel()
	os.Exit(code)
}

type runningProcessor struct {
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
	err      error
}

func startProcessor(t *testing.T, topic, group string, ordering pc.Ordering, concurrency int, handler pc.Handler[string, string]) *runningProcessor {
	t.Helper()

	consumer, err := franzgo.New(franzgo.Config[string, string]{
		GroupID:      group,
		KeyDecoder:   func(value []byte) (string, error) { return string(value), nil },
		ValueDecoder: func(value []byte) (string, error) { return string(value), nil },
		ClientOptions: []kgo.Opt{
			kgo.SeedBrokers(seedBroker),
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		},
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	processor, err := pc.NewProcessor(pc.Options[string, string]{
		Consumer:       consumer,
		Ordering:       ordering,
		KeyIdentity:    func(key string) string { return key },
		MaxConcurrency: concurrency,
		BatchSize:      1,
		CommitInterval: 100 * time.Millisecond,
		Retry:          pc.RetryPolicy{InitialDelay: 20 * time.Millisecond, MaximumDelay: 20 * time.Millisecond},
	})
	if err != nil {
		_ = consumer.Close()
		t.Fatalf("create processor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	running := &runningProcessor{cancel: cancel, done: make(chan error, 1)}
	go func() {
		running.done <- processor.Run(ctx, handler)
	}()
	t.Cleanup(func() { running.stop(t) })
	return running
}

func (p *runningProcessor) stop(t *testing.T) {
	t.Helper()
	p.stopOnce.Do(func() {
		p.cancel()
		select {
		case p.err = <-p.done:
		case <-time.After(testTimeout):
			p.err = errors.New("processor did not stop")
		}
	})
	if p.err != nil && !errors.Is(p.err, context.Canceled) {
		t.Errorf("processor stopped with error: %v", p.err)
	}
}

func newTopic() string {
	return fmt.Sprintf("pc-integration-%d", topicID.Add(1))
}

func produce(t *testing.T, topic, key, value string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(seedBroker), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}
	defer client.Close()
	if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(value)}).FirstErr(); err != nil {
		t.Fatalf("produce %q: %v", value, err)
	}
}

func receive(t *testing.T, records <-chan string) string {
	t.Helper()
	select {
	case value := <-records:
		return value
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for handler")
		return ""
	}
}

func TestConsumeAndCommit(t *testing.T) {
	topic, group := newTopic(), newTopic()
	produce(t, topic, "key", "before-restart")

	firstDelivery := make(chan string, 2)
	first := startProcessor(t, topic, group, pc.OrderingKey, 1, func(_ context.Context, records []pc.Record[string, string]) error {
		firstDelivery <- records[0].Value
		return nil
	})
	if got := receive(t, firstDelivery); got != "before-restart" {
		t.Fatalf("first delivery = %q", got)
	}
	time.Sleep(250 * time.Millisecond) // Let the processor observe completion and commit it.
	first.stop(t)

	produce(t, topic, "key", "after-restart")
	secondDelivery := make(chan string, 2)
	startProcessor(t, topic, group, pc.OrderingKey, 1, func(_ context.Context, records []pc.Record[string, string]) error {
		secondDelivery <- records[0].Value
		return nil
	})
	if got := receive(t, secondDelivery); got != "after-restart" {
		t.Fatalf("delivery after restart = %q, want committed progress to skip the first record", got)
	}
}

func TestOrderingByKey(t *testing.T) {
	topic := newTopic()
	produce(t, topic, "same", "first")
	produce(t, topic, "same", "second")

	entered := make(chan string, 2)
	release := make(chan struct{})
	startProcessor(t, topic, newTopic(), pc.OrderingKey, 2, func(ctx context.Context, records []pc.Record[string, string]) error {
		entered <- records[0].Value
		if records[0].Value == "first" {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	if got := receive(t, entered); got != "first" {
		t.Fatalf("first handler = %q", got)
	}
	select {
	case got := <-entered:
		t.Fatalf("same-key record %q ran before the first handler finished", got)
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	if got := receive(t, entered); got != "second" {
		t.Fatalf("second handler = %q", got)
	}
}

func TestOrderingByPartition(t *testing.T) {
	topic := newTopic()
	produce(t, topic, "first-key", "first")
	produce(t, topic, "second-key", "second")

	entered := make(chan string, 2)
	release := make(chan struct{})
	startProcessor(t, topic, newTopic(), pc.OrderingPartition, 2, func(ctx context.Context, records []pc.Record[string, string]) error {
		entered <- records[0].Value
		if records[0].Value == "first" {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	if got := receive(t, entered); got != "first" {
		t.Fatalf("first handler = %q", got)
	}
	select {
	case got := <-entered:
		t.Fatalf("partition record %q ran before the first handler finished", got)
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	if got := receive(t, entered); got != "second" {
		t.Fatalf("second handler = %q", got)
	}
}

func TestHandlerErrorRetriesBatch(t *testing.T) {
	topic := newTopic()
	produce(t, topic, "key", "retry-me")
	var attempts atomic.Int32
	succeeded := make(chan struct{}, 1)
	startProcessor(t, topic, newTopic(), pc.OrderingKey, 1, func(_ context.Context, records []pc.Record[string, string]) error {
		if got := attempts.Add(1); got == 1 {
			return errors.New("retry this batch")
		}
		succeeded <- struct{}{}
		return nil
	})
	select {
	case <-succeeded:
	case <-time.After(testTimeout):
		t.Fatal("handler batch was not retried successfully")
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("handler attempts = %d, want 2", got)
	}
}

func TestOffsetMetadataRestoresUnfinishedWork(t *testing.T) {
	topic, group := newTopic(), newTopic()
	produce(t, topic, "first", "unfinished")
	produce(t, topic, "second", "finished")

	firstStarted := make(chan struct{}, 1)
	secondFinished := make(chan struct{}, 1)
	first := startProcessor(t, topic, group, pc.OrderingUnordered, 2, func(ctx context.Context, records []pc.Record[string, string]) error {
		if records[0].Value == "unfinished" {
			firstStarted <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		secondFinished <- struct{}{}
		return nil
	})
	select {
	case <-firstStarted:
	case <-time.After(testTimeout):
		t.Fatal("unfinished record did not start")
	}
	select {
	case <-secondFinished:
	case <-time.After(testTimeout):
		t.Fatal("later record did not finish")
	}
	time.Sleep(350 * time.Millisecond) // Allow a periodic commit to persist sparse-work metadata.
	first.stop(t)

	restarted := make(chan string, 4)
	startProcessor(t, topic, group, pc.OrderingUnordered, 2, func(_ context.Context, records []pc.Record[string, string]) error {
		for _, record := range records {
			restarted <- record.Value
		}
		return nil
	})
	if got := receive(t, restarted); got != "unfinished" {
		t.Fatalf("first restored record = %q, want unfinished work", got)
	}
	select {
	case got := <-restarted:
		t.Fatalf("completed record %q was replayed", got)
	case <-time.After(300 * time.Millisecond):
	}
}
