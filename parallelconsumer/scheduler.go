package parallelconsumer

import (
	"sort"
	"time"
)

type scheduledRecord[K, V any] struct {
	record     Record[K, V]
	lane       lane
	epoch      uint64
	sequence   uint64
	retries    int
	retryAfter time.Time
}

type scheduledBatch[K, V any] struct {
	records []*scheduledRecord[K, V]
	lanes   map[lane]struct{}
}

// workScheduler owns queued work and lane locks. It is intended to be called
// by the processor control goroutine; handlers never access it directly.
type workScheduler[K, V any] struct {
	ordering    Ordering
	batchSize   int
	keyIdentity func(K) string
	retry       RetryPolicy
	pending     []*scheduledRecord[K, V]
	active      map[lane]struct{}
	nextSeq     uint64
}

func newWorkScheduler[K, V any](options Options[K, V]) *workScheduler[K, V] {
	return &workScheduler[K, V]{
		ordering:    options.Ordering,
		batchSize:   options.BatchSize,
		keyIdentity: options.KeyIdentity,
		retry:       options.Retry,
		active:      make(map[lane]struct{}),
	}
}

func (s *workScheduler[K, V]) enqueue(records []Record[K, V]) {
	s.enqueueWithEpoch(records, nil)
}

func (s *workScheduler[K, V]) enqueueWithEpoch(records []Record[K, V], epochFor func(Record[K, V]) uint64) {
	for _, record := range records {
		item := &scheduledRecord[K, V]{
			record:   record,
			lane:     laneFor(record, s.ordering, s.keyIdentity),
			sequence: s.nextSeq,
		}
		if epochFor != nil {
			item.epoch = epochFor(record)
		}
		s.pending = append(s.pending, item)
		s.nextSeq++
	}
}

func (s *workScheduler[K, V]) discardPartitions(partitions map[TopicPartition]struct{}) {
	if len(partitions) == 0 || len(s.pending) == 0 {
		return
	}
	remaining := s.pending[:0]
	for _, item := range s.pending {
		if _, discard := partitions[item.record.TopicPartition()]; !discard {
			remaining = append(remaining, item)
		}
	}
	s.pending = remaining
}

// takeBatch returns the earliest eligible records, up to BatchSize. A lane is
// locked for the whole handler batch, so later records in that lane wait for
// the batch to finish. Independent lanes can share a batch to reduce handler
// calls. maxRecords bounds the records currently dispatched by the caller.
func (s *workScheduler[K, V]) takeBatch(now time.Time, maxRecords int) *scheduledBatch[K, V] {
	if maxRecords < 1 || len(s.pending) == 0 {
		return nil
	}
	limit := min(s.batchSize, maxRecords)
	selected := make(map[*scheduledRecord[K, V]]struct{}, limit)
	selectedLanes := make(map[lane]struct{}, limit)
	blockedLanes := make(map[lane]struct{})
	batch := &scheduledBatch[K, V]{lanes: make(map[lane]struct{})}

	for _, item := range s.pending {
		if len(batch.records) == limit {
			break
		}
		if _, blocked := blockedLanes[item.lane]; blocked {
			continue
		}
		if _, isActive := s.active[item.lane]; isActive {
			blockedLanes[item.lane] = struct{}{}
			continue
		}
		if _, alreadySelected := selectedLanes[item.lane]; !alreadySelected && now.Before(item.retryAfter) {
			blockedLanes[item.lane] = struct{}{}
			continue
		}
		selected[item] = struct{}{}
		selectedLanes[item.lane] = struct{}{}
		batch.lanes[item.lane] = struct{}{}
		batch.records = append(batch.records, item)
	}
	if len(batch.records) == 0 {
		return nil
	}
	remaining := s.pending[:0]
	for _, item := range s.pending {
		if _, ok := selected[item]; !ok {
			remaining = append(remaining, item)
		}
	}
	s.pending = remaining
	for key := range batch.lanes {
		s.active[key] = struct{}{}
	}
	return batch
}

// finishBatch releases each lane. On handler failure every record in the batch
// is retried, and a delayed record keeps later work in its lane from passing.
func (s *workScheduler[K, V]) finishBatch(batch *scheduledBatch[K, V], handlerErr error, now time.Time) {
	if batch == nil {
		return
	}
	for key := range batch.lanes {
		delete(s.active, key)
	}
	if handlerErr == nil {
		return
	}
	for _, item := range batch.records {
		delay := s.retryDelay(item.retries)
		item.retries++
		item.retryAfter = now.Add(delay)
		s.pending = append(s.pending, item)
	}
	sort.Slice(s.pending, func(i, j int) bool {
		return s.pending[i].sequence < s.pending[j].sequence
	})
}

func (s *workScheduler[K, V]) retryDelay(retryNumber int) time.Duration {
	delay := s.retry.InitialDelay
	for step := 0; step < retryNumber && delay < s.retry.MaximumDelay; step++ {
		next := float64(delay) * s.retry.Multiplier
		if next >= float64(s.retry.MaximumDelay) {
			return s.retry.MaximumDelay
		}
		delay = time.Duration(next)
	}
	if delay > s.retry.MaximumDelay {
		return s.retry.MaximumDelay
	}
	return delay
}

func (s *workScheduler[K, V]) inFlightLanes() int {
	return len(s.active)
}

func (s *workScheduler[K, V]) queuedRecords() int {
	return len(s.pending)
}

func (s *workScheduler[K, V]) retryWait(now time.Time) (time.Duration, bool) {
	seen := make(map[lane]struct{})
	var earliest time.Time
	for _, item := range s.pending {
		if _, ok := seen[item.lane]; ok {
			continue
		}
		seen[item.lane] = struct{}{}
		if _, active := s.active[item.lane]; active || item.retryAfter.IsZero() {
			continue
		}
		if earliest.IsZero() || item.retryAfter.Before(earliest) {
			earliest = item.retryAfter
		}
	}
	if earliest.IsZero() {
		return 0, false
	}
	if wait := earliest.Sub(now); wait > 0 {
		return wait, true
	}
	return 0, true
}
