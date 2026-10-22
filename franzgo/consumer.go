// Package franzgo adapts franz-go to parallelconsumer.Consumer.
package franzgo

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	pc "github.com/rectanglehq/parallel-consumer-go/parallelconsumer"
)

// Decoder converts Kafka's byte representation to an application value.
type Decoder[T any] func([]byte) (T, error)

// Config configures the franz-go adapter. ClientOptions should include broker
// addresses and topic subscriptions; GroupID and InstanceID are added by this
// adapter so its group commits match its rebalance callbacks.
type Config[K, V any] struct {
	GroupID       string
	InstanceID    string
	KeyDecoder    Decoder[K]
	ValueDecoder  Decoder[V]
	ClientOptions []kgo.Opt
}

// Consumer owns a franz-go client configured for synchronous processor
// commits. Do not use the underlying client independently of this adapter.
type Consumer[K, V any] struct {
	client      *kgo.Client
	groupID     string
	instanceID  *string
	decodeKey   Decoder[K]
	decodeValue Decoder[V]

	mu          sync.RWMutex
	handler     pc.RebalanceHandler
	assignments map[pc.TopicPartition]struct{}
	generation  int32
	fatalErr    error
}

// New creates the franz-go client and installs the callbacks required to
// restore offset metadata and fence work on rebalance. Pass kgo.SeedBrokers,
// kgo.ConsumeTopics, and other client options in Config.ClientOptions.
func New[K, V any](config Config[K, V]) (*Consumer[K, V], error) {
	if config.GroupID == "" {
		return nil, errors.New("franzgo: GroupID is required")
	}
	if config.KeyDecoder == nil || config.ValueDecoder == nil {
		return nil, errors.New("franzgo: key and value decoders are required")
	}
	consumer := &Consumer[K, V]{
		groupID:     config.GroupID,
		decodeKey:   config.KeyDecoder,
		decodeValue: config.ValueDecoder,
		assignments: make(map[pc.TopicPartition]struct{}),
	}
	if config.InstanceID != "" {
		consumer.instanceID = &config.InstanceID
	}
	opts := append([]kgo.Opt(nil), config.ClientOptions...)
	opts = append(opts,
		kgo.ConsumerGroup(config.GroupID),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(consumer.onAssigned),
		kgo.OnOffsetsFetched(consumer.onOffsetsFetched),
		kgo.OnPartitionsRevoked(consumer.onRevoked),
		kgo.OnPartitionsLost(consumer.onLost),
	)
	if consumer.instanceID != nil {
		opts = append(opts, kgo.InstanceID(*consumer.instanceID))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("franzgo: create client: %w", err)
	}
	consumer.client = client
	return consumer, nil
}

// SetRebalanceHandler installs the processor's synchronous ownership handler.
func (c *Consumer[K, V]) SetRebalanceHandler(handler pc.RebalanceHandler) error {
	if handler == nil {
		return errors.New("franzgo: rebalance handler is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.handler != nil {
		return errors.New("franzgo: rebalance handler is already set")
	}
	c.handler = handler
	return nil
}

// Poll fetches at most maxRecords records and decodes them before returning.
func (c *Consumer[K, V]) Poll(ctx context.Context, maxRecords int) (pc.PollResult[K, V], error) {
	if err := c.currentFatalError(); err != nil {
		return pc.PollResult[K, V]{}, err
	}
	fetches := c.client.PollRecords(ctx, maxRecords)
	var pollErr error
	fetches.EachError(func(topic string, partition int32, err error) {
		var dataLoss *kgo.ErrDataLoss
		if errors.As(err, &dataLoss) {
			log.Printf("franzgo: poll detected data loss for %s[%d]: %v", topic, partition, err)
			return
		}
		if pollErr == nil {
			pollErr = fmt.Errorf("franzgo: poll records for %s[%d]: %w", topic, partition, err)
		}
	})
	if pollErr != nil {
		return pc.PollResult[K, V]{}, pollErr
	}
	result := pc.PollResult[K, V]{Records: make([]pc.Record[K, V], 0, fetches.NumRecords())}
	var decodeErr error
	fetches.EachRecord(func(record *kgo.Record) {
		if decodeErr != nil {
			return
		}
		var key K
		if record.Key != nil {
			decodedKey, err := c.decodeKey(cloneBytes(record.Key))
			if err != nil {
				decodeErr = fmt.Errorf("decode key at %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
				return
			}
			key = decodedKey
		}
		value, err := c.decodeValue(cloneBytes(record.Value))
		if err != nil {
			decodeErr = fmt.Errorf("decode value at %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
			return
		}
		headers := make([]pc.Header, len(record.Headers))
		for i, header := range record.Headers {
			headers[i] = pc.Header{Key: header.Key, Value: cloneBytes(header.Value)}
		}
		result.Records = append(result.Records, pc.Record[K, V]{
			Topic: record.Topic, Partition: record.Partition, Offset: record.Offset,
			Timestamp: record.Timestamp, Key: key, KeyPresent: record.Key != nil,
			Value: value, Headers: headers,
		})
	})
	if decodeErr != nil {
		return pc.PollResult[K, V]{}, decodeErr
	}
	if err := c.currentFatalError(); err != nil {
		return pc.PollResult[K, V]{}, err
	}
	return result, nil
}

// CommitSync synchronously commits offsets and attaches recovery metadata
// while franz-go builds its group-aware request.
func (c *Consumer[K, V]) CommitSync(ctx context.Context, offsets pc.CommitRequest) error {
	if len(offsets) == 0 {
		return nil
	}
	byTopic := make(map[string]map[int32]string)
	groupOffsets := make(map[string]map[int32]kgo.EpochOffset)
	for tp, committed := range offsets {
		metadataByPartition := byTopic[tp.Topic]
		if metadataByPartition == nil {
			metadataByPartition = make(map[int32]string)
			byTopic[tp.Topic] = metadataByPartition
		}
		metadataByPartition[tp.Partition] = committed.Metadata

		offsetsByPartition := groupOffsets[tp.Topic]
		if offsetsByPartition == nil {
			offsetsByPartition = make(map[int32]kgo.EpochOffset)
			groupOffsets[tp.Topic] = offsetsByPartition
		}
		offsetsByPartition[tp.Partition] = kgo.EpochOffset{Offset: committed.Offset}
	}

	ctx = kgo.PreCommitFnContext(ctx, func(request *kmsg.OffsetCommitRequest) error {
		return applyCommitMetadata(request, byTopic)
	})

	var commitErr error
	c.client.CommitOffsetsSync(ctx, groupOffsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, err error) {
		commitErr = commitResponseError(response, err)
	})
	return commitErr
}

func applyCommitMetadata(request *kmsg.OffsetCommitRequest, metadataByTopic map[string]map[int32]string) error {
	remaining := make(map[string]map[int32]struct{}, len(metadataByTopic))
	for topic, partitions := range metadataByTopic {
		remaining[topic] = make(map[int32]struct{}, len(partitions))
		for partition := range partitions {
			remaining[topic][partition] = struct{}{}
		}
	}
	for topicIndex := range request.Topics {
		topic := &request.Topics[topicIndex]
		metadataByPartition, ok := metadataByTopic[topic.Topic]
		if !ok {
			return fmt.Errorf("franzgo: commit request included unexpected topic %q", topic.Topic)
		}
		for partitionIndex := range topic.Partitions {
			partition := &topic.Partitions[partitionIndex]
			metadata, ok := metadataByPartition[partition.Partition]
			if !ok {
				return fmt.Errorf("franzgo: commit request included unexpected partition %s[%d]", topic.Topic, partition.Partition)
			}
			partition.Metadata = &metadata
			delete(remaining[topic.Topic], partition.Partition)
		}
	}
	for topic, partitions := range remaining {
		for partition := range partitions {
			return fmt.Errorf("franzgo: commit request omitted partition %s[%d]", topic, partition)
		}
	}
	return nil
}

func commitResponseError(response *kmsg.OffsetCommitResponse, err error) error {
	if err != nil {
		return fmt.Errorf("franzgo: offset commit: %w", err)
	}
	if response == nil {
		return errors.New("franzgo: offset commit returned no response")
	}
	for _, topic := range response.Topics {
		for _, partition := range topic.Partitions {
			if partition.ErrorCode != 0 {
				return fmt.Errorf("franzgo: commit topic %q partition %d: %w", topic.Topic, partition.Partition, kerr.ErrorForCode(partition.ErrorCode))
			}
		}
	}
	return nil
}

// Pause suspends fetching the specified partitions.
func (c *Consumer[K, V]) Pause(_ context.Context, partitions []pc.TopicPartition) error {
	c.client.PauseFetchPartitions(partitionMap(partitions))
	return nil
}

// Resume resumes fetching the specified partitions.
func (c *Consumer[K, V]) Resume(_ context.Context, partitions []pc.TopicPartition) error {
	c.client.ResumeFetchPartitions(partitionMap(partitions))
	return nil
}

// Close closes the franz-go client.
func (c *Consumer[K, V]) Close() error {
	c.client.Close()
	return nil
}

func (c *Consumer[K, V]) onAssigned(_ context.Context, client *kgo.Client, assignment map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.assignments = make(map[pc.TopicPartition]struct{})
	for topic, partitions := range assignment {
		for _, partition := range partitions {
			c.assignments[pc.TopicPartition{Topic: topic, Partition: partition}] = struct{}{}
		}
	}
	_, c.generation = client.GroupMetadata()
}

func (c *Consumer[K, V]) onOffsetsFetched(ctx context.Context, client *kgo.Client, response *kmsg.OffsetFetchResponse) error {
	c.mu.RLock()
	handler := c.handler
	assignments := make(map[pc.TopicPartition]struct{}, len(c.assignments))
	for tp := range c.assignments {
		assignments[tp] = struct{}{}
	}
	generation := c.generation
	c.mu.RUnlock()
	if handler == nil {
		return errors.New("franzgo: offsets fetched before a rebalance handler was installed")
	}
	committed := make(map[pc.TopicPartition]pc.OffsetAndMetadata, len(assignments))
	if response.ErrorCode != 0 {
		return fmt.Errorf("franzgo: fetch committed offsets: %w", kerr.ErrorForCode(response.ErrorCode))
	}
	addOffset := func(topic string, partition int32, offset int64, rawMetadata *string, errorCode int16) error {
		tp := pc.TopicPartition{Topic: topic, Partition: partition}
		if _, assigned := assignments[tp]; !assigned {
			return nil
		}
		if errorCode != 0 {
			return fmt.Errorf("franzgo: fetch committed offset %s[%d]: %w", topic, partition, kerr.ErrorForCode(errorCode))
		}
		metadata := ""
		if rawMetadata != nil {
			metadata = *rawMetadata
		}
		if offset < 0 {
			// The reset policy's actual position is selected by franz-go after
			// this callback. Zero is a safe lower bound; the first fetched
			// record advances progress to its real offset.
			offset = 0
			metadata = ""
		}
		committed[tp] = pc.OffsetAndMetadata{Offset: offset, Metadata: metadata}
		return nil
	}
	for _, topic := range response.Topics {
		for _, partition := range topic.Partitions {
			if err := addOffset(topic.Topic, partition.Partition, partition.Offset, partition.Metadata, partition.ErrorCode); err != nil {
				return err
			}
		}
	}
	var topicNamesByID map[[16]byte]string
	for _, group := range response.Groups {
		if group.Group != c.groupID {
			continue
		}
		if group.ErrorCode != 0 {
			return fmt.Errorf("franzgo: fetch committed offsets for group %q: %w", group.Group, kerr.ErrorForCode(group.ErrorCode))
		}
		for _, topic := range group.Topics {
			topicName := topic.Topic
			if topicName == "" {
				if topicNamesByID == nil {
					topics := make(map[string]struct{})
					for tp := range assignments {
						topics[tp.Topic] = struct{}{}
					}
					ids, err := c.topicIDs(ctx, topics)
					if err != nil {
						return fmt.Errorf("franzgo: resolve topic IDs from offset fetch: %w", err)
					}
					topicNamesByID = make(map[[16]byte]string, len(ids))
					for name, id := range ids {
						topicNamesByID[id] = name
					}
				}
				topicName = topicNamesByID[topic.TopicID]
				if topicName == "" {
					return fmt.Errorf("franzgo: offset fetch returned unknown topic ID %x", topic.TopicID)
				}
			}
			for _, partition := range topic.Partitions {
				if err := addOffset(topicName, partition.Partition, partition.Offset, partition.Metadata, partition.ErrorCode); err != nil {
					return err
				}
			}
		}
	}
	if len(committed) != len(assignments) {
		return fmt.Errorf("franzgo: offset fetch returned %d of %d assigned partitions", len(committed), len(assignments))
	}
	for tp := range assignments {
		if _, ok := committed[tp]; ok {
			continue
		}
		return fmt.Errorf("franzgo: offset fetch omitted assigned partition %s[%d]", tp.Topic, tp.Partition)
	}
	if err := handler.OnPartitionsAssigned(ctx, committed, uint64(max(generation, 0))); err != nil {
		return fmt.Errorf("franzgo: restore assigned partitions: %w", err)
	}
	return nil
}

func (c *Consumer[K, V]) topicIDs(ctx context.Context, requested map[string]struct{}) (map[string][16]byte, error) {
	req := kmsg.NewPtrMetadataRequest()
	for topic := range requested {
		name := topic
		req.Topics = append(req.Topics, kmsg.MetadataRequestTopic{Topic: &name})
	}
	response, err := c.client.RequestCachedMetadata(ctx, req, 0)
	if err != nil {
		return nil, err
	}
	ids := make(map[string][16]byte, len(requested))
	for _, topic := range response.Topics {
		if topic.Topic == nil {
			continue
		}
		if topic.ErrorCode != 0 {
			return nil, fmt.Errorf("metadata for topic %q: %w", *topic.Topic, kerr.ErrorForCode(topic.ErrorCode))
		}
		ids[*topic.Topic] = topic.TopicID
	}
	for topic := range requested {
		if _, ok := ids[topic]; !ok {
			return nil, fmt.Errorf("metadata response omitted topic %q", topic)
		}
	}
	return ids, nil
}

func (c *Consumer[K, V]) onRevoked(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	partitions := flattenPartitions(revoked)
	c.mu.RLock()
	handler, generation := c.handler, c.generation
	c.mu.RUnlock()
	if handler != nil {
		if err := handler.OnPartitionsRevoked(ctx, partitions, uint64(max(generation, 0))); err != nil {
			c.setFatalError(err)
		}
	}
	c.removeAssignments(partitions)
}

func (c *Consumer[K, V]) onLost(ctx context.Context, _ *kgo.Client, lost map[string][]int32) {
	partitions := flattenPartitions(lost)
	c.mu.RLock()
	handler := c.handler
	generation := c.generation
	c.mu.RUnlock()
	if handler != nil {
		handler.OnPartitionsLost(ctx, partitions, uint64(max(generation, 0)))
	}
	c.removeAssignments(partitions)
}

func (c *Consumer[K, V]) removeAssignments(partitions []pc.TopicPartition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, tp := range partitions {
		delete(c.assignments, tp)
	}
}

func (c *Consumer[K, V]) currentFatalError() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.fatalErr
}

func (c *Consumer[K, V]) setFatalError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fatalErr == nil {
		c.fatalErr = err
	}
}

func cloneBytes(input []byte) []byte {
	if input == nil {
		return nil
	}
	return append([]byte{}, input...)
}

func partitionMap(partitions []pc.TopicPartition) map[string][]int32 {
	result := make(map[string][]int32)
	for _, tp := range partitions {
		result[tp.Topic] = append(result[tp.Topic], tp.Partition)
	}
	return result
}

func flattenPartitions(partitions map[string][]int32) []pc.TopicPartition {
	var result []pc.TopicPartition
	for topic, topicPartitions := range partitions {
		for _, partition := range topicPartitions {
			result = append(result, pc.TopicPartition{Topic: topic, Partition: partition})
		}
	}
	return result
}

var _ pc.Consumer[string, string] = (*Consumer[string, string])(nil)
