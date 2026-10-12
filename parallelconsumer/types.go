// Package parallelconsumer processes Kafka records concurrently while
// preserving the ordering mode selected by the caller.
package parallelconsumer

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrClosed is returned when an operation is attempted after processor close.
var ErrClosed = errors.New("parallelconsumer: processor is closed")

// Ordering selects the concurrency lane used to schedule records.
type Ordering uint8

const (
	OrderingKey Ordering = iota
	OrderingPartition
	OrderingUnordered
)

func (o Ordering) String() string {
	switch o {
	case OrderingKey:
		return "key"
	case OrderingPartition:
		return "partition"
	case OrderingUnordered:
		return "unordered"
	default:
		return fmt.Sprintf("Ordering(%d)", o)
	}
}

// TopicPartition identifies a Kafka partition independently of a client
// library.
type TopicPartition struct {
	Topic     string
	Partition int32
}

// Header is a Kafka record header. Values are copied at the consumer boundary
// if the underlying client reuses its receive buffers.
type Header struct {
	Key   string
	Value []byte
}

// Record is a decoded Kafka record. Offset is the record's Kafka offset.
// KeyPresent distinguishes a null key from a non-null empty key.
type Record[K, V any] struct {
	Topic      string
	Partition  int32
	Offset     int64
	Timestamp  time.Time
	Key        K
	KeyPresent bool
	Value      V
	Headers    []Header
}

// TopicPartition returns the record's partition identity.
func (r Record[K, V]) TopicPartition() TopicPartition {
	return TopicPartition{Topic: r.Topic, Partition: r.Partition}
}

// Handler processes one batch. Returning an error retries the batch because a
// failed handler may have completed only some of its side effects.
type Handler[K, V any] func(context.Context, []Record[K, V]) error

// OffsetAndMetadata is a consumer-group commit value. Offset is Kafka's
// next-record position; Metadata preserves unfinished work across restarts.
type OffsetAndMetadata struct {
	Offset   int64
	Metadata string
}

// CommitRequest maps each partition to the next offset and its recovery data.
type CommitRequest map[TopicPartition]OffsetAndMetadata

// PollResult contains records returned by the Kafka client.
type PollResult[K, V any] struct {
	Records []Record[K, V]
}

// RebalanceHandler receives synchronous consumer-group ownership events.
// Implementations must return promptly; revocation handling may synchronously
// commit safe progress within the Kafka client's rebalance deadline.
type RebalanceHandler interface {
	OnPartitionsAssigned(context.Context, map[TopicPartition]OffsetAndMetadata, uint64) error
	OnPartitionsRevoked(context.Context, []TopicPartition, uint64) error
	OnPartitionsLost(context.Context, []TopicPartition, uint64)
}

// Consumer is the Kafka boundary required by the processor. Keeping it small
// lets the scheduling core work with different Kafka clients and deterministic
// test consumers. Poll must continue the client operations needed for group
// membership and heartbeats. CommitSync must finish before returning and
// preserve the supplied metadata.
type Consumer[K, V any] interface {
	SetRebalanceHandler(RebalanceHandler) error
	Poll(ctx context.Context, maxRecords int) (PollResult[K, V], error)
	CommitSync(ctx context.Context, offsets CommitRequest) error
	Pause(ctx context.Context, partitions []TopicPartition) error
	Resume(ctx context.Context, partitions []TopicPartition) error
	Close() error
}

// Processor runs user handlers concurrently according to its ordering mode.
// Run owns the polling and commit loop and returns on cancellation or a fatal
// consumer error. Close stops admission and releases processor-owned resources.
type Processor[K, V any] interface {
	Run(ctx context.Context, handler Handler[K, V]) error
	Pause()
	Resume()
	Close(ctx context.Context) error
}
