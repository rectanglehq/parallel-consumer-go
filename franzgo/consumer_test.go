package franzgo

import (
	"context"
	"errors"
	"testing"

	pc "github.com/rectanglehq/parallel-consumer-go/parallelconsumer"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type rebalanceRecorder struct {
	assigned   map[pc.TopicPartition]pc.OffsetAndMetadata
	generation uint64
}

func (r *rebalanceRecorder) OnPartitionsAssigned(_ context.Context, assigned map[pc.TopicPartition]pc.OffsetAndMetadata, generation uint64) error {
	r.assigned = assigned
	r.generation = generation
	return nil
}

func (*rebalanceRecorder) OnPartitionsRevoked(context.Context, []pc.TopicPartition, uint64) error {
	return nil
}

func (*rebalanceRecorder) OnPartitionsLost(context.Context, []pc.TopicPartition, uint64) {}

func TestApplyCommitMetadataMatchesTopicPartitions(t *testing.T) {
	request := &kmsg.OffsetCommitRequest{
		Topics: []kmsg.OffsetCommitRequestTopic{
			{Topic: "jobs", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 1}, {Partition: 4}}},
			{Topic: "events", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 2}}},
		},
	}
	want := map[string]map[int32]string{
		"jobs":   {1: "job-one", 4: ""},
		"events": {2: "event-two"},
	}

	if err := applyCommitMetadata(request, want); err != nil {
		t.Fatalf("applyCommitMetadata() error = %v", err)
	}
	for _, topic := range request.Topics {
		for _, partition := range topic.Partitions {
			if partition.Metadata == nil {
				t.Fatalf("metadata for %s[%d] is nil", topic.Topic, partition.Partition)
			}
			if got, expected := *partition.Metadata, want[topic.Topic][partition.Partition]; got != expected {
				t.Errorf("metadata for %s[%d] = %q, want %q", topic.Topic, partition.Partition, got, expected)
			}
		}
	}
}

func TestApplyCommitMetadataRejectsRequestPartitionMismatch(t *testing.T) {
	tests := []struct {
		name     string
		request  *kmsg.OffsetCommitRequest
		metadata map[string]map[int32]string
	}{
		{
			name: "unexpected partition",
			request: &kmsg.OffsetCommitRequest{Topics: []kmsg.OffsetCommitRequestTopic{{
				Topic: "jobs", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 2}},
			}}},
			metadata: map[string]map[int32]string{"jobs": {1: "state"}},
		},
		{
			name: "omitted partition",
			request: &kmsg.OffsetCommitRequest{Topics: []kmsg.OffsetCommitRequestTopic{{
				Topic: "jobs", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 1}},
			}}},
			metadata: map[string]map[int32]string{"jobs": {1: "state", 2: "other"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := applyCommitMetadata(test.request, test.metadata); err == nil {
				t.Fatal("applyCommitMetadata() returned no error for mismatched partitions")
			}
		})
	}
}

func TestCommitResponseErrorReportsKafkaPartitionError(t *testing.T) {
	response := &kmsg.OffsetCommitResponse{Topics: []kmsg.OffsetCommitResponseTopic{{
		Topic: "jobs", Partitions: []kmsg.OffsetCommitResponseTopicPartition{{Partition: 4, ErrorCode: kerr.UnknownTopicOrPartition.Code}},
	}}}

	err := commitResponseError(response, nil)
	if !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatalf("commitResponseError() = %v, want unknown topic/partition error", err)
	}
}

func TestCommitResponseErrorWrapsRequestError(t *testing.T) {
	want := errors.New("broker unavailable")
	if err := commitResponseError(nil, want); !errors.Is(err, want) {
		t.Fatalf("commitResponseError() = %v, want wrapped request error", err)
	}
}

func TestOffsetsFetchedRestoresMetadataFromGroupResponse(t *testing.T) {
	metadata := "java-offset-state"
	partition := kmsg.NewOffsetFetchResponseGroupTopicPartition()
	partition.Partition = 4
	partition.Offset = 27
	partition.Metadata = &metadata
	consumer := &Consumer[string, string]{
		groupID: "workers",
		handler: &rebalanceRecorder{},
		assignments: map[pc.TopicPartition]struct{}{
			{Topic: "jobs", Partition: 4}: {},
		},
		generation: 12,
	}
	response := &kmsg.OffsetFetchResponse{
		Version: 8,
		Groups: []kmsg.OffsetFetchResponseGroup{{
			Group: "workers",
			Topics: []kmsg.OffsetFetchResponseGroupTopic{{
				Topic: "jobs", Partitions: []kmsg.OffsetFetchResponseGroupTopicPartition{partition},
			}},
		}},
	}
	if err := consumer.onOffsetsFetched(context.Background(), nil, response); err != nil {
		t.Fatalf("onOffsetsFetched() error = %v", err)
	}
	recorder := consumer.handler.(*rebalanceRecorder)
	wantPartition := pc.TopicPartition{Topic: "jobs", Partition: 4}
	if got := recorder.assigned[wantPartition]; got != (pc.OffsetAndMetadata{Offset: 27, Metadata: metadata}) {
		t.Errorf("restored commit = %#v, want offset 27 and original metadata", got)
	}
	if recorder.generation != 12 {
		t.Errorf("generation = %d, want 12", recorder.generation)
	}
}

func TestOffsetsFetchedUsesSafeBaseWhenNoCommitExists(t *testing.T) {
	consumer := &Consumer[string, string]{
		groupID: "workers",
		handler: &rebalanceRecorder{},
		assignments: map[pc.TopicPartition]struct{}{
			{Topic: "jobs", Partition: 1}: {},
		},
	}
	response := &kmsg.OffsetFetchResponse{
		Topics: []kmsg.OffsetFetchResponseTopic{{
			Topic:      "jobs",
			Partitions: []kmsg.OffsetFetchResponseTopicPartition{{Partition: 1, Offset: -1}},
		}},
	}
	if err := consumer.onOffsetsFetched(context.Background(), nil, response); err != nil {
		t.Fatalf("onOffsetsFetched() error = %v", err)
	}
	recorder := consumer.handler.(*rebalanceRecorder)
	if got := recorder.assigned[pc.TopicPartition{Topic: "jobs", Partition: 1}]; got != (pc.OffsetAndMetadata{Offset: 0}) {
		t.Errorf("restored uncommitted position = %#v, want offset 0 with empty metadata", got)
	}
}
