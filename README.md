# Parallel Consumer for Go

An idiomatic Go library for processing Kafka records concurrently while
preserving ordering by key or partition. It is inspired by the
[Parallel Consumer project](https://github.com/confluentinc/parallel-consumer).

The library separates scheduling from Kafka access. The core depends on a small
`Consumer` interface, and the `franzgo` package adapts
[franz-go](https://github.com/twmb/franz-go).

## Ordering

- `OrderingKey` runs records with the same key in a partition sequentially.
  Supply `KeyIdentity` to turn decoded keys into stable strings.
- `OrderingPartition` runs one batch per partition at a time.
- `OrderingUnordered` allows records from the same partition to run concurrently.

Use partition ordering when order across keys matters. Key ordering allows more
parallelism when records for different keys are independent.

## Example

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/rectanglehq/parallel-consumer-go/franzgo"
	"github.com/rectanglehq/parallel-consumer-go/parallelconsumer"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	consumer, err := franzgo.New(franzgo.Config[string, string]{
		GroupID:      "workers",
		KeyDecoder:   func(b []byte) (string, error) { return string(b), nil },
		ValueDecoder: func(b []byte) (string, error) { return string(b), nil },
		ClientOptions: []kgo.Opt{
			kgo.SeedBrokers("localhost:9092"),
			kgo.ConsumeTopics("jobs"),
		},
	})
	if err != nil {
		return err
	}

	processor, err := parallelconsumer.NewProcessor(parallelconsumer.Options[string, string]{
		Consumer:    consumer,
		Ordering:    parallelconsumer.OrderingKey,
		KeyIdentity: func(key string) string { return key },
	})
	if err != nil {
		return errors.Join(err, consumer.Close())
	}
	return processor.Run(ctx, func(_ context.Context, records []parallelconsumer.Record[string, string]) error {
		for _, record := range records {
			fmt.Println(record.Value)
		}
		return nil
	})
}
```

`Run` owns polling and closes the consumer when it returns. A handler error
retries the batch, so handlers should be idempotent if they can fail after
producing side effects. Commits are synchronous; offset metadata preserves
unfinished work across restarts and uses the format shared with the Java
implementation for interoperability.

## Packages

- `parallelconsumer` contains the processor API and Kafka-independent core.
- `franzgo` provides the franz-go adapter.

## Integration tests

The Kafka integration suite starts a Redpanda container with Testcontainers.
Run it separately from the unit tests:

```sh
go test -tags=integration ./integration-test/...
```

On macOS with Podman, start the machine in rootful mode:

```sh
podman machine stop
podman machine set --rootful
podman machine start
export DOCKER_HOST="unix://$(podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}')"
```

Add `ryuk.container.privileged=true` to `~/.testcontainers.properties` so
Testcontainers' cleanup container can run. macOS defaults to Podman because
Testcontainers cannot reliably detect Podman there. Set
`PARALLEL_CONSUMER_TESTCONTAINER_PROVIDER=docker` to use Docker instead.
