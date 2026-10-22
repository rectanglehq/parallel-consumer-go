package parallelconsumer

import (
	"encoding/base64"
	"reflect"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestDecodeOffsetMetadataJavaFixtures(t *testing.T) {
	tests := []struct {
		name     string
		metadata string
	}{
		{"bitset v1", "bAAEDQA="},
		{"run length v1", "bgAAAAEAAQAC"},
		{"bitset v2", "bwAAAAQNAA=="},
		{"run length v2", "ZQAAAAAAAAABAAAAAQAAAAI="},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state, err := DecodeOffsetMetadata(100, test.metadata, InvalidMetadataFail)
			if err != nil {
				t.Fatalf("DecodeOffsetMetadata() error = %v", err)
			}
			if state.HighestSeen != 103 {
				t.Errorf("HighestSeen = %d, want 103", state.HighestSeen)
			}
			want := []OffsetRange{{Start: 101, End: 102}}
			if !reflect.DeepEqual(state.Incomplete, want) {
				t.Errorf("Incomplete = %#v, want %#v", state.Incomplete, want)
			}
		})
	}
}

func TestEncodeOffsetMetadataJavaFixture(t *testing.T) {
	got, err := EncodeOffsetMetadata(100, 103, []OffsetRange{{Start: 101, End: 102}})
	if err != nil {
		t.Fatalf("EncodeOffsetMetadata() error = %v", err)
	}
	const want = "bAAEDQA="
	if got != want {
		t.Fatalf("EncodeOffsetMetadata() = %q, want Java fixture %q", got, want)
	}
}

func TestDecodeOffsetMetadataUnreadablePolicy(t *testing.T) {
	state, err := DecodeOffsetMetadata(20, "not base64", InvalidMetadataIgnore)
	if err != nil {
		t.Fatalf("ignore policy returned error: %v", err)
	}
	if state.HighestSeen != 19 || state.Unreadable == nil {
		t.Fatalf("ignore policy state = %#v, want safe fallback and decoding error", state)
	}
	if _, err := DecodeOffsetMetadata(20, "not base64", InvalidMetadataFail); err == nil {
		t.Fatal("fail policy returned no error")
	}
}

func TestDecodeOffsetMetadataEmpty(t *testing.T) {
	state, err := DecodeOffsetMetadata(0, "", InvalidMetadataFail)
	if err != nil {
		t.Fatalf("DecodeOffsetMetadata() error = %v", err)
	}
	if state.HighestSeen != -1 || len(state.Incomplete) != 0 {
		t.Fatalf("empty metadata state = %#v, want highest -1 and no incompletes", state)
	}
}

func TestDecodeOffsetMetadataCompressedForms(t *testing.T) {
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter() error = %v", err)
	}
	defer func() { _ = encoder.Close() }()

	forms := []struct {
		name  string
		magic byte
		body  []byte
	}{
		{"bitset v1", 'a', []byte{0, 4, 0x0d, 0}},
		{"bitset v2", 's', []byte{0, 0, 0, 4, 0x0d, 0}},
		{"run length v1", 'J', []byte{0, 0, 0, 1, 0, 1, 0, 2}},
		{"run length v2", 'p', []byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2}},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			payload := append([]byte{form.magic}, encoder.EncodeAll(form.body, nil)...)
			metadata := base64.StdEncoding.EncodeToString(payload)
			state, err := DecodeOffsetMetadata(100, metadata, InvalidMetadataFail)
			if err != nil {
				t.Fatalf("DecodeOffsetMetadata() error = %v", err)
			}
			if state.HighestSeen != 103 || !reflect.DeepEqual(state.Incomplete, []OffsetRange{{Start: 101, End: 102}}) {
				t.Fatalf("decoded state = %#v", state)
			}
		})
	}
}

func TestDecodeOffsetMetadataRejectsTruncatedBodies(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{"bitset", []byte{'l', 0, 16, 1}},
		{"run length", []byte{'n', 0}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			metadata := base64.StdEncoding.EncodeToString(test.data)
			if _, err := DecodeOffsetMetadata(10, metadata, InvalidMetadataFail); err == nil {
				t.Fatal("DecodeOffsetMetadata() returned no error for truncated body")
			}
		})
	}
}

func TestEncodeOffsetMetadataClipsAndMergesIncompleteRanges(t *testing.T) {
	got, err := EncodeOffsetMetadata(10, 14, []OffsetRange{
		{Start: 8, End: 11},
		{Start: 10, End: 12},
		{Start: 13, End: 16},
	})
	if err != nil {
		t.Fatalf("EncodeOffsetMetadata() error = %v", err)
	}
	state, err := DecodeOffsetMetadata(10, got, InvalidMetadataFail)
	if err != nil {
		t.Fatalf("DecodeOffsetMetadata() error = %v", err)
	}
	want := []OffsetRange{{Start: 10, End: 12}, {Start: 13, End: 15}}
	if state.HighestSeen != 14 || !reflect.DeepEqual(state.Incomplete, want) {
		t.Fatalf("decoded state = %#v, want highest 14 and ranges %#v", state, want)
	}
}
