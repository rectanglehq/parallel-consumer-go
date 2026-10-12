package parallelconsumer

import "testing"

func TestLaneForKeyOrderingScopesByPartitionAndKey(t *testing.T) {
	identity := func(key []byte) string { return string(key) }
	first := Record[[]byte, string]{Topic: "orders", Partition: 1, Offset: 10, Key: []byte("same"), KeyPresent: true}
	second := first
	second.Offset = 11
	if laneFor(first, OrderingKey, identity) != laneFor(second, OrderingKey, identity) {
		t.Fatal("same key in the same partition received different lanes")
	}
	otherPartition := first
	otherPartition.Partition++
	if laneFor(first, OrderingKey, identity) == laneFor(otherPartition, OrderingKey, identity) {
		t.Fatal("same key in different partitions shared a lane")
	}
	otherKey := first
	otherKey.Key = []byte("different")
	if laneFor(first, OrderingKey, identity) == laneFor(otherKey, OrderingKey, identity) {
		t.Fatal("different keys in one partition shared a lane")
	}
}

func TestLaneForNullAndEmptyKeysAreDistinct(t *testing.T) {
	identity := func(key []byte) string { return string(key) }
	nullKey := Record[[]byte, string]{Topic: "orders", Partition: 1}
	emptyKey := nullKey
	emptyKey.KeyPresent = true
	if laneFor(nullKey, OrderingKey, identity) == laneFor(emptyKey, OrderingKey, identity) {
		t.Fatal("null and empty keys shared a lane")
	}
	if laneFor(nullKey, OrderingKey, identity) != laneFor(nullKey, OrderingKey, identity) {
		t.Fatal("null keys in one partition did not share a lane")
	}
}

func TestLaneForPartitionAndUnordered(t *testing.T) {
	first := Record[string, string]{Topic: "orders", Partition: 2, Offset: 10, Key: "a", KeyPresent: true}
	second := first
	second.Offset++
	identity := func(key string) string { return key }
	if laneFor(first, OrderingPartition, identity) != laneFor(second, OrderingPartition, identity) {
		t.Fatal("records in the same partition received different partition lanes")
	}
	if laneFor(first, OrderingUnordered, identity) == laneFor(second, OrderingUnordered, identity) {
		t.Fatal("different unordered records shared a lane")
	}
}
