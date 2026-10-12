package parallelconsumer

import (
	"errors"
	"math"
	"sort"
)

type partitionProgress struct {
	epoch         uint64
	owned         bool
	committedNext int64
	highestSeen   int64
	incomplete    []OffsetRange
	dirty         bool
	Unreadable    error
}

func newPartitionProgress(epoch uint64, offset int64, metadata string, policy InvalidMetadataPolicy) (*partitionProgress, error) {
	if offset < 0 {
		return nil, errors.New("parallelconsumer: committed offset cannot be negative")
	}
	state, err := DecodeOffsetMetadata(offset, metadata, policy)
	if err != nil {
		return nil, err
	}
	return &partitionProgress{
		epoch:         epoch,
		owned:         true,
		committedNext: offset,
		highestSeen:   state.HighestSeen,
		incomplete:    append([]OffsetRange(nil), state.Incomplete...),
		Unreadable:    state.Unreadable,
	}, nil
}

// admit returns false when restored metadata says the record is already
// complete. Other records become outstanding work.
func (p *partitionProgress) admit(offset int64) bool {
	if offset < 0 {
		return false
	}
	if offset <= p.highestSeen && !rangesContain(p.incomplete, offset) {
		return false
	}
	if offset > p.highestSeen {
		p.highestSeen = offset
		p.dirty = true
	}
	if !rangesContain(p.incomplete, offset) {
		p.incomplete = addOffset(p.incomplete, offset)
		p.dirty = true
	}
	return true
}

func (p *partitionProgress) complete(offset int64) {
	updated, removed := removeOffset(p.incomplete, offset)
	if removed {
		p.incomplete = updated
		p.dirty = true
	}
}

func (p *partitionProgress) commitValue() (OffsetAndMetadata, bool, error) {
	if !p.dirty || !p.owned {
		return OffsetAndMetadata{}, false, nil
	}
	next := p.highestSeen + 1
	if p.highestSeen == math.MaxInt64 {
		return OffsetAndMetadata{}, false, errors.New("parallelconsumer: highest seen offset cannot be MaxInt64")
	}
	if len(p.incomplete) != 0 && p.incomplete[0].Start < next {
		next = p.incomplete[0].Start
	}
	if next < p.committedNext {
		next = p.committedNext
	}
	metadata := ""
	if len(p.incomplete) != 0 {
		var err error
		metadata, err = EncodeOffsetMetadata(next, p.highestSeen, p.incomplete)
		if err != nil {
			return OffsetAndMetadata{}, false, err
		}
	}
	return OffsetAndMetadata{Offset: next, Metadata: metadata}, true, nil
}

func (p *partitionProgress) commitSucceeded(offset int64) {
	if offset > p.committedNext {
		p.committedNext = offset
	}
	// A commit covers the state sampled by the single control goroutine. A
	// later admission/completion sets dirty again before another commit.
	p.dirty = false
}

func rangesContain(ranges []OffsetRange, offset int64) bool {
	i := sort.Search(len(ranges), func(i int) bool { return ranges[i].End > offset })
	return i < len(ranges) && ranges[i].Start <= offset
}

func addOffset(ranges []OffsetRange, offset int64) []OffsetRange {
	if offset == math.MaxInt64 {
		return ranges
	}
	return clipOffsetRanges(append(ranges, OffsetRange{Start: offset, End: offset + 1}), 0, math.MaxInt64)
}

func removeOffset(ranges []OffsetRange, offset int64) ([]OffsetRange, bool) {
	updated := make([]OffsetRange, 0, len(ranges)+1)
	removed := false
	for _, interval := range ranges {
		if offset < interval.Start || offset >= interval.End {
			updated = append(updated, interval)
			continue
		}
		removed = true
		if interval.Start < offset {
			updated = append(updated, OffsetRange{Start: interval.Start, End: offset})
		}
		if offset < interval.End-1 {
			updated = append(updated, OffsetRange{Start: offset + 1, End: interval.End})
		}
	}
	return updated, removed
}
