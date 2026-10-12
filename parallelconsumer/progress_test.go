package parallelconsumer

import "testing"

func TestPartitionProgressCommitsSparseCompletionState(t *testing.T) {
	progress, err := newPartitionProgress(7, 10, "", InvalidMetadataFail)
	if err != nil {
		t.Fatalf("newPartitionProgress() error = %v", err)
	}
	if progress.admit(9) {
		t.Fatal("admit() accepted an offset before the committed position")
	}
	if !progress.admit(10) || !progress.admit(11) {
		t.Fatal("admit() rejected new offsets")
	}
	progress.complete(10)

	committed, dirty, err := progress.commitValue()
	if err != nil {
		t.Fatalf("commitValue() error = %v", err)
	}
	if !dirty {
		t.Fatal("commitValue() reported clean progress")
	}
	if committed.Offset != 11 {
		t.Fatalf("committed offset = %d, want 11", committed.Offset)
	}
	state, err := DecodeOffsetMetadata(committed.Offset, committed.Metadata, InvalidMetadataFail)
	if err != nil {
		t.Fatalf("DecodeOffsetMetadata() error = %v", err)
	}
	if state.HighestSeen != 11 || len(state.Incomplete) != 1 || state.Incomplete[0] != (OffsetRange{Start: 11, End: 12}) {
		t.Fatalf("decoded recovery state = %#v, want highest 11 and incomplete [11,12)", state)
	}

	progress.commitSucceeded(committed.Offset)
	if _, dirty, err := progress.commitValue(); err != nil || dirty {
		t.Fatalf("commitValue() after success = dirty %v, err %v; want clean", dirty, err)
	}
}

func TestPartitionProgressRestoresCompletedAndIncompleteOffsets(t *testing.T) {
	metadata, err := EncodeOffsetMetadata(20, 22, []OffsetRange{{Start: 21, End: 22}})
	if err != nil {
		t.Fatalf("EncodeOffsetMetadata() error = %v", err)
	}
	progress, err := newPartitionProgress(3, 20, metadata, InvalidMetadataFail)
	if err != nil {
		t.Fatalf("newPartitionProgress() error = %v", err)
	}
	if progress.admit(20) {
		t.Fatal("admit() accepted offset 20, already complete in restored state")
	}
	if !progress.admit(21) {
		t.Fatal("admit() rejected offset 21, marked incomplete in restored state")
	}
	if progress.admit(22) {
		t.Fatal("admit() accepted offset 22, already complete in restored state")
	}
}
