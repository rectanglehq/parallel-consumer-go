package parallelconsumer

// lane identifies records that must not execute concurrently. Key lanes are
// scoped to a topic-partition so identical keys in separate partitions remain
// independent.
type lane struct {
	topicPartition TopicPartition
	key            string
	keyPresent     bool
	offset         int64
}

func laneFor[K, V any](record Record[K, V], ordering Ordering, keyIdentity func(K) string) lane {
	partition := record.TopicPartition()
	switch ordering {
	case OrderingKey:
		key := ""
		if record.KeyPresent {
			key = keyIdentity(record.Key)
		}
		return lane{topicPartition: partition, key: key, keyPresent: record.KeyPresent}
	case OrderingPartition:
		return lane{topicPartition: partition}
	default:
		return lane{topicPartition: partition, offset: record.Offset}
	}
}
