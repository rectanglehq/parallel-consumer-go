package parallelconsumer

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/klauspost/compress/zstd"
)

const (
	maxOffsetMetadataSize = 4096
	maxBitSetEncodeBits   = 64 * 1024 * 1024
)

// InvalidMetadataPolicy controls how unreadable committed offset metadata is
// handled. Ignore replays from the committed offset; Fail returns an error.
type InvalidMetadataPolicy uint8

const (
	InvalidMetadataIgnore InvalidMetadataPolicy = iota
	InvalidMetadataFail
)

// OffsetRange is a half-open interval [Start, End) of incomplete offsets.
type OffsetRange struct {
	Start int64
	End   int64
}

// OffsetMetadataState describes completion state relative to a committed
// offset. HighestSeen is inclusive; Incomplete contains half-open ranges.
type OffsetMetadataState struct {
	HighestSeen int64
	Incomplete  []OffsetRange
	Unreadable  error
}

// IsIncomplete reports whether offset belongs to an incomplete interval.
func (s OffsetMetadataState) IsIncomplete(offset int64) bool {
	i := sort.Search(len(s.Incomplete), func(i int) bool { return s.Incomplete[i].End > offset })
	return i < len(s.Incomplete) && s.Incomplete[i].Start <= offset
}

// DecodeOffsetMetadata restores the completion map stored in Kafka commit
// metadata. Empty metadata means there is no completion map. Invalid input
// follows policy: Ignore returns a safe replay position and records the cause
// in Unreadable; Fail returns an error.
func DecodeOffsetMetadata(nextOffset int64, metadata string, policy InvalidMetadataPolicy) (OffsetMetadataState, error) {
	if policy != InvalidMetadataIgnore && policy != InvalidMetadataFail {
		return OffsetMetadataState{}, fmt.Errorf("parallelconsumer: invalid metadata policy %d", policy)
	}
	if nextOffset < 0 {
		return OffsetMetadataState{}, errors.New("parallelconsumer: next offset cannot be negative")
	}
	baseState := OffsetMetadataState{HighestSeen: nextOffset - 1}
	if metadata == "" {
		return baseState, nil
	}
	if len(metadata) > maxOffsetMetadataSize {
		return unreadableMetadata(baseState, policy, errors.New("metadata exceeds Kafka's 4096-byte limit"))
	}
	payload, err := base64.StdEncoding.DecodeString(metadata)
	if err != nil {
		return unreadableMetadata(baseState, policy, fmt.Errorf("invalid base64 metadata: %w", err))
	}
	if len(payload) == 0 {
		return unreadableMetadata(baseState, policy, errors.New("metadata has no codec magic byte"))
	}

	magic := payload[0]
	body := payload[1:]
	if magic == 1 || magic == 2 {
		return unreadableMetadata(baseState, policy, errors.New("metadata was written by Kafka Streams"))
	}
	if magic == 'L' || magic == 0xee {
		return unreadableMetadata(baseState, policy, errors.New("byte-array metadata codec has no decoder"))
	}

	compressed := false
	switch magic {
	case 'a', 'J', 's', 'p':
		compressed = true
	case 'l', 'n', 'o', 'e':
	default:
		return unreadableMetadata(baseState, policy, fmt.Errorf("unknown metadata magic byte 0x%02x", magic))
	}
	if compressed {
		decoder, decErr := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(1<<30))
		if decErr != nil {
			return unreadableMetadata(baseState, policy, fmt.Errorf("create zstd decoder: %w", decErr))
		}
		body, err = decoder.DecodeAll(body, nil)
		decoder.Close()
		if err != nil {
			return unreadableMetadata(baseState, policy, fmt.Errorf("decompress offset metadata: %w", err))
		}
	}

	var state OffsetMetadataState
	switch magic {
	case 'l', 'a':
		state, err = decodeBitSet(nextOffset, body, 2)
	case 'o', 's':
		state, err = decodeBitSet(nextOffset, body, 4)
	case 'n', 'J':
		state, err = decodeRunLengths(nextOffset, body, 2)
	case 'e', 'p':
		state, err = decodeRunLengths(nextOffset, body, 4)
	}
	if err != nil {
		return unreadableMetadata(baseState, policy, err)
	}
	return state, nil
}

func unreadableMetadata(fallback OffsetMetadataState, policy InvalidMetadataPolicy, cause error) (OffsetMetadataState, error) {
	if policy == InvalidMetadataFail {
		return OffsetMetadataState{}, fmt.Errorf("parallelconsumer: unreadable offset metadata: %w", cause)
	}
	fallback.Unreadable = cause
	return fallback, nil
}

func decodeBitSet(base int64, body []byte, lengthWidth int) (OffsetMetadataState, error) {
	if len(body) < lengthWidth {
		return OffsetMetadataState{}, errors.New("truncated bitset length")
	}
	var size int64
	if lengthWidth == 2 {
		size = int64(int16(binary.BigEndian.Uint16(body)))
	} else {
		size = int64(int32(binary.BigEndian.Uint32(body)))
	}
	if size < 0 {
		return OffsetMetadataState{}, fmt.Errorf("negative bitset length %d", size)
	}
	bytesNeeded := (size + 7) / 8
	if bytesNeeded > int64(len(body)-lengthWidth) {
		return OffsetMetadataState{}, fmt.Errorf("bitset declares %d bits but payload is truncated", size)
	}
	if size > math.MaxInt64-base {
		return OffsetMetadataState{}, errors.New("bitset offsets overflow int64")
	}

	state := OffsetMetadataState{HighestSeen: base + size - 1}
	var start int64 = -1
	data := body[lengthWidth:]
	for i := int64(0); i < size; i++ {
		complete := data[i/8]&(1<<uint(i%8)) != 0
		if !complete && start < 0 {
			start = base + i
		}
		if complete && start >= 0 {
			state.Incomplete = append(state.Incomplete, OffsetRange{Start: start, End: base + i})
			start = -1
		}
	}
	if start >= 0 {
		state.Incomplete = append(state.Incomplete, OffsetRange{Start: start, End: base + size})
	}
	return state, nil
}

func decodeRunLengths(base int64, body []byte, width int) (OffsetMetadataState, error) {
	if len(body) == 0 || len(body)%width != 0 {
		return OffsetMetadataState{}, errors.New("run-length payload has no complete entries")
	}
	initialHighest := base - 1
	if base == 0 {
		// Preserve the shared codec's zero-base sentinel.
		initialHighest = 0
	}
	state := OffsetMetadataState{HighestSeen: initialHighest}
	position := base
	incompleteRun := true
	for i := 0; i < len(body); i += width {
		var count int64
		if width == 2 {
			count = int64(int16(binary.BigEndian.Uint16(body[i:])))
		} else {
			count = int64(int32(binary.BigEndian.Uint32(body[i:])))
		}
		if count < 0 {
			return OffsetMetadataState{}, fmt.Errorf("negative run length %d", count)
		}
		if count > math.MaxInt64-position {
			return OffsetMetadataState{}, errors.New("run-length offsets overflow int64")
		}
		if incompleteRun {
			if count > 0 {
				state.Incomplete = append(state.Incomplete, OffsetRange{Start: position, End: position + count})
				state.HighestSeen = position + count - 1
			}
		} else {
			state.HighestSeen = position + count - 1
		}
		position += count
		incompleteRun = !incompleteRun
	}
	return state, nil
}

type offsetEncodingCandidate struct {
	magic byte
	body  []byte
}

// EncodeOffsetMetadata serializes completion state in the shared Kafka
// metadata format so another implementation can resume the same partition.
func EncodeOffsetMetadata(nextOffset, highestSeen int64, incomplete []OffsetRange) (string, error) {
	if nextOffset < 0 {
		return "", errors.New("parallelconsumer: next offset cannot be negative")
	}
	if highestSeen == -1 {
		highestSeen = nextOffset
	}
	if highestSeen < nextOffset-1 {
		highestSeen = nextOffset - 1
	}
	if highestSeen == math.MaxInt64 {
		return "", errors.New("parallelconsumer: completion range cannot end at MaxInt64")
	}
	length := highestSeen - nextOffset + 1
	if length < 0 {
		return "", errors.New("parallelconsumer: invalid completion range")
	}

	clipped := clipOffsetRanges(incomplete, nextOffset, highestSeen+1)
	candidates := make([]offsetEncodingCandidate, 0, 4)
	if length <= maxBitSetEncodeBits {
		if length <= math.MaxInt16 {
			candidates = append(candidates, offsetEncodingCandidate{'l', encodeBitSet(nextOffset, length, clipped, 2)})
		}
		if length <= math.MaxInt32 {
			candidates = append(candidates, offsetEncodingCandidate{'o', encodeBitSet(nextOffset, length, clipped, 4)})
		}
	}
	if runs := encodeRunLengths(nextOffset, length, clipped); len(runs) > 0 {
		if body, ok := encodeRunLengthBody(runs, 2); ok {
			candidates = append(candidates, offsetEncodingCandidate{'n', body})
		}
		if body, ok := encodeRunLengthBody(runs, 4); ok {
			candidates = append(candidates, offsetEncodingCandidate{'e', body})
		}
	}
	if len(candidates) == 0 {
		return "", errors.New("parallelconsumer: no compatible offset encoding fits this completion range")
	}

	compress := true
	for _, c := range candidates {
		if len(c.body) < 200 {
			compress = false
			break
		}
	}
	if compress {
		encoder, err := zstd.NewWriter(nil)
		if err != nil {
			return "", fmt.Errorf("create zstd encoder: %w", err)
		}
		for i := range candidates {
			candidates[i].body = encoder.EncodeAll(candidates[i].body, nil)
			switch candidates[i].magic {
			case 'l':
				candidates[i].magic = 'a'
			case 'o':
				candidates[i].magic = 's'
			case 'n':
				candidates[i].magic = 'J'
			case 'e':
				candidates[i].magic = 'p'
			}
		}
		encoder.Close()
	}

	best := candidates[0]
	for _, candidate := range candidates[1:] {
		if len(candidate.body) < len(best.body) {
			best = candidate
		}
	}
	payload := make([]byte, 1+len(best.body))
	payload[0] = best.magic
	copy(payload[1:], best.body)
	metadata := base64.StdEncoding.EncodeToString(payload)
	if len(metadata) > maxOffsetMetadataSize {
		return "", fmt.Errorf("parallelconsumer: encoded metadata is %d bytes; Kafka limit is %d", len(metadata), maxOffsetMetadataSize)
	}
	return metadata, nil
}

func encodeBitSet(base, length int64, incomplete []OffsetRange, width int) []byte {
	entryBytes := (length + 7) / 8
	body := make([]byte, width+int(entryBytes)+1)
	if width == 2 {
		binary.BigEndian.PutUint16(body, uint16(length))
	} else {
		binary.BigEndian.PutUint32(body, uint32(length))
	}
	// The wire format numbers bits least-significant first. Unset bits represent
	// incomplete work; all other represented offsets are complete.
	for i := int64(0); i < length; i++ {
		if !rangeContains(incomplete, base+i) {
			body[width+int(i/8)] |= 1 << uint(i%8)
		}
	}
	return body
}

func encodeRunLengths(base, length int64, incomplete []OffsetRange) []int64 {
	runs := make([]int64, 0, 2*len(incomplete)+1)
	position := int64(0)
	incompleteRun := true
	runLength := int64(0)
	for _, interval := range incomplete {
		start := interval.Start - base
		end := interval.End - base
		if start < position {
			start = position
		}
		if start > position {
			if incompleteRun {
				runs = append(runs, runLength)
				incompleteRun = false
				runLength = 0
			}
			runLength += start - position
			position = start
		}
		if position < end {
			if !incompleteRun {
				runs = append(runs, runLength)
				incompleteRun = true
				runLength = 0
			}
			runLength += end - position
			position = end
		}
	}
	if position < length {
		if incompleteRun {
			runs = append(runs, runLength)
			incompleteRun = false
			runLength = 0
		}
		runLength += length - position
	}
	runs = append(runs, runLength)
	return runs
}

func encodeRunLengthBody(runs []int64, width int) ([]byte, bool) {
	body := make([]byte, len(runs)*width)
	for i, count := range runs {
		if count < 0 || (width == 2 && count > math.MaxInt16) || (width == 4 && count > math.MaxInt32) {
			return nil, false
		}
		if width == 2 {
			binary.BigEndian.PutUint16(body[i*width:], uint16(count))
		} else {
			binary.BigEndian.PutUint32(body[i*width:], uint32(count))
		}
	}
	return body, true
}

func clipOffsetRanges(ranges []OffsetRange, start, end int64) []OffsetRange {
	clipped := make([]OffsetRange, 0, len(ranges))
	for _, interval := range ranges {
		if interval.End <= start || interval.Start >= end || interval.End <= interval.Start {
			continue
		}
		if interval.Start < start {
			interval.Start = start
		}
		if interval.End > end {
			interval.End = end
		}
		clipped = append(clipped, interval)
	}
	sort.Slice(clipped, func(i, j int) bool { return clipped[i].Start < clipped[j].Start })
	merged := clipped[:0]
	for _, interval := range clipped {
		if len(merged) == 0 || interval.Start > merged[len(merged)-1].End {
			merged = append(merged, interval)
			continue
		}
		if interval.End > merged[len(merged)-1].End {
			merged[len(merged)-1].End = interval.End
		}
	}
	return merged
}

func rangeContains(ranges []OffsetRange, offset int64) bool {
	i := sort.Search(len(ranges), func(i int) bool { return ranges[i].End > offset })
	return i < len(ranges) && ranges[i].Start <= offset
}
