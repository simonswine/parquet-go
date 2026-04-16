package parquet

import (
	"bytes"
	"io"
	"reflect"
	"testing"
)

func TestCoalesceRangesEmpty(t *testing.T) {
	result := coalesceRanges(nil, CoalesceConfig{})
	if result != nil {
		t.Fatalf("expected nil, got %v", result)
	}
}

func TestCoalesceRangesSingle(t *testing.T) {
	result := coalesceRanges([]ByteRange{{Offset: 100, Length: 50}}, CoalesceConfig{})
	if len(result) != 1 {
		t.Fatalf("expected 1 coalesced range, got %d", len(result))
	}
	if result[0].offset != 100 || result[0].length != 50 {
		t.Fatalf("expected {100, 50}, got {%d, %d}", result[0].offset, result[0].length)
	}
	if len(result[0].parts) != 1 || result[0].parts[0].originalIndex != 0 {
		t.Fatalf("unexpected parts: %v", result[0].parts)
	}
}

func TestCoalesceRangesAdjacent(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 100, Length: 50},
		{Offset: 150, Length: 30},
	}
	result := coalesceRanges(ranges, CoalesceConfig{})
	if len(result) != 1 {
		t.Fatalf("expected 1 coalesced range, got %d", len(result))
	}
	if result[0].offset != 100 || result[0].length != 80 {
		t.Fatalf("expected {100, 80}, got {%d, %d}", result[0].offset, result[0].length)
	}
	if len(result[0].parts) != 2 {
		t.Fatalf("expected 2 parts, got %d", len(result[0].parts))
	}
}

func TestCoalesceRangesSmallGap(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 100, Length: 50},
		{Offset: 200, Length: 30}, // gap of 50 bytes, within default 1MB
	}
	result := coalesceRanges(ranges, CoalesceConfig{})
	if len(result) != 1 {
		t.Fatalf("expected 1 coalesced range (gap=50 < 1MB), got %d", len(result))
	}
	if result[0].offset != 100 || result[0].length != 130 {
		t.Fatalf("expected {100, 130}, got {%d, %d}", result[0].offset, result[0].length)
	}
}

func TestCoalesceRangesLargeGap(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 0, Length: 100},
		{Offset: 2_000_000, Length: 100}, // gap of ~2MB, exceeds 1MB default
	}
	result := coalesceRanges(ranges, CoalesceConfig{})
	if len(result) != 2 {
		t.Fatalf("expected 2 coalesced ranges (gap > 1MB), got %d", len(result))
	}
}

func TestCoalesceRangesCustomMaxGap(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 0, Length: 100},
		{Offset: 200, Length: 100}, // gap of 100
	}

	// With MaxGapBytes=50, gap of 100 should NOT merge.
	result := coalesceRanges(ranges, CoalesceConfig{MaxGapBytes: 50})
	if len(result) != 2 {
		t.Fatalf("expected 2 ranges with MaxGapBytes=50, got %d", len(result))
	}

	// With MaxGapBytes=100, gap of 100 should merge.
	result = coalesceRanges(ranges, CoalesceConfig{MaxGapBytes: 100})
	if len(result) != 1 {
		t.Fatalf("expected 1 range with MaxGapBytes=100, got %d", len(result))
	}
}

func TestCoalesceRangesMaxRangeBytes(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 0, Length: 500},
		{Offset: 500, Length: 600}, // adjacent, total 1100
	}
	// MaxRangeBytes=1000 should prevent merging.
	result := coalesceRanges(ranges, CoalesceConfig{MaxRangeBytes: 1000})
	if len(result) != 2 {
		t.Fatalf("expected 2 ranges with MaxRangeBytes=1000, got %d", len(result))
	}

	// MaxRangeBytes=1100 should allow merging.
	result = coalesceRanges(ranges, CoalesceConfig{MaxRangeBytes: 1100})
	if len(result) != 1 {
		t.Fatalf("expected 1 range with MaxRangeBytes=1100, got %d", len(result))
	}
}

func TestCoalesceRangesUnsorted(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 300, Length: 50},
		{Offset: 100, Length: 50},
		{Offset: 200, Length: 50},
	}
	result := coalesceRanges(ranges, CoalesceConfig{})
	if len(result) != 1 {
		t.Fatalf("expected 1 coalesced range, got %d", len(result))
	}
	if result[0].offset != 100 || result[0].length != 250 {
		t.Fatalf("expected {100, 250}, got {%d, %d}", result[0].offset, result[0].length)
	}
	// Verify original indexes are preserved.
	if len(result[0].parts) != 3 {
		t.Fatalf("expected 3 parts, got %d", len(result[0].parts))
	}
	// Parts should reference original indexes 1, 2, 0 (sorted by offset).
	indexes := map[int]bool{}
	for _, p := range result[0].parts {
		indexes[p.originalIndex] = true
	}
	if !indexes[0] || !indexes[1] || !indexes[2] {
		t.Fatalf("expected original indexes 0, 1, 2 in parts")
	}
}

func TestCoalesceRangesOverlapping(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 100, Length: 100}, // 100-200
		{Offset: 150, Length: 100}, // 150-250, overlaps
	}
	result := coalesceRanges(ranges, CoalesceConfig{})
	if len(result) != 1 {
		t.Fatalf("expected 1 coalesced range, got %d", len(result))
	}
	if result[0].offset != 100 || result[0].length != 150 {
		t.Fatalf("expected {100, 150}, got {%d, %d}", result[0].offset, result[0].length)
	}
}

func TestCoalesceRangesMixedMergeAndSeparate(t *testing.T) {
	ranges := []ByteRange{
		{Offset: 0, Length: 100},
		{Offset: 100, Length: 100},       // adjacent to first
		{Offset: 5_000_000, Length: 100}, // far away
		{Offset: 5_000_100, Length: 100}, // adjacent to third
	}
	result := coalesceRanges(ranges, CoalesceConfig{})
	if len(result) != 2 {
		t.Fatalf("expected 2 coalesced ranges, got %d", len(result))
	}
	if result[0].offset != 0 || result[0].length != 200 {
		t.Fatalf("first range: expected {0, 200}, got {%d, %d}", result[0].offset, result[0].length)
	}
	if result[1].offset != 5_000_000 || result[1].length != 200 {
		t.Fatalf("second range: expected {5000000, 200}, got {%d, %d}", result[1].offset, result[1].length)
	}
}

// mockMultiRangeReader records calls and serves data from an underlying buffer.
type mockMultiRangeReader struct {
	data      []byte
	calls     [][]ByteRange
	callCount int
}

func (m *mockMultiRangeReader) ReadByteRanges(ranges []ByteRange) ([][]byte, error) {
	m.calls = append(m.calls, ranges)
	m.callCount++
	result := make([][]byte, len(ranges))
	for i, r := range ranges {
		buf := make([]byte, r.Length)
		copy(buf, m.data[r.Offset:r.Offset+r.Length])
		result[i] = buf
	}
	return result, nil
}

func TestReadCoalesced(t *testing.T) {
	// Create a 1KB buffer with known content.
	data := make([]byte, 1024)
	for i := range data {
		data[i] = byte(i % 256)
	}

	mock := &mockMultiRangeReader{data: data}

	ranges := []ByteRange{
		{Offset: 0, Length: 10},
		{Offset: 10, Length: 20},
		{Offset: 500, Length: 30},
		{Offset: 530, Length: 10},
	}

	result, err := readCoalesced(mock, ranges, CoalesceConfig{})
	if err != nil {
		t.Fatal(err)
	}

	if len(result) != 4 {
		t.Fatalf("expected 4 results, got %d", len(result))
	}

	// All ranges are within 1MB, so should be 1 coalesced fetch.
	if mock.callCount != 1 {
		t.Fatalf("expected 1 fetch call, got %d", mock.callCount)
	}

	// Verify data correctness.
	for i, r := range ranges {
		expected := data[r.Offset : r.Offset+r.Length]
		if !reflect.DeepEqual(result[i], expected) {
			t.Fatalf("range %d: data mismatch", i)
		}
	}
}

func TestReadCoalescedMultipleFetches(t *testing.T) {
	data := make([]byte, 10_000_000)
	for i := range data {
		data[i] = byte(i % 256)
	}

	mock := &mockMultiRangeReader{data: data}

	ranges := []ByteRange{
		{Offset: 0, Length: 100},
		{Offset: 5_000_000, Length: 100}, // 5MB away
	}

	result, err := readCoalesced(mock, ranges, CoalesceConfig{})
	if err != nil {
		t.Fatal(err)
	}

	if mock.callCount != 1 {
		t.Fatalf("expected 1 fetch call (with 2 ranges), got %d", mock.callCount)
	}
	if len(mock.calls[0]) != 2 {
		t.Fatalf("expected 2 ranges in fetch, got %d", len(mock.calls[0]))
	}

	for i, r := range ranges {
		expected := data[r.Offset : r.Offset+r.Length]
		if !reflect.DeepEqual(result[i], expected) {
			t.Fatalf("range %d: data mismatch", i)
		}
	}
}

func TestReadCoalescedEmpty(t *testing.T) {
	result, err := readCoalesced(nil, nil, CoalesceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if result != nil {
		t.Fatalf("expected nil, got %v", result)
	}
}

func TestMultiRangeReaderFromReaderAt(t *testing.T) {
	data := []byte("hello world, this is test data for multi range reader")
	reader := bytes.NewReader(data)

	mrr := asMultiRangeReader(reader)

	// Should be the fallback adapter, not the original reader.
	if _, ok := mrr.(*multiRangeReaderFromReaderAt); !ok {
		t.Fatal("expected multiRangeReaderFromReaderAt")
	}

	ranges := []ByteRange{
		{Offset: 0, Length: 5},
		{Offset: 6, Length: 5},
		{Offset: 13, Length: 4},
	}

	result, err := mrr.ReadByteRanges(ranges)
	if err != nil {
		t.Fatal(err)
	}

	expected := []string{"hello", "world", "this"}
	for i, exp := range expected {
		if string(result[i]) != exp {
			t.Fatalf("range %d: expected %q, got %q", i, exp, string(result[i]))
		}
	}
}

func TestAsMultiRangeReaderPassthrough(t *testing.T) {
	mock := &mockMultiRangeReader{data: make([]byte, 100)}

	// mockMultiRangeReader implements MultiRangeReader but not io.ReaderAt,
	// so we need a type that implements both.
	type both struct {
		io.ReaderAt
		MultiRangeReader
	}

	combined := &both{
		ReaderAt:         bytes.NewReader(make([]byte, 100)),
		MultiRangeReader: mock,
	}

	mrr := asMultiRangeReader(combined)
	if mrr != combined {
		t.Fatal("expected passthrough when reader already implements MultiRangeReader")
	}
}
