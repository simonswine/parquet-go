package parquet

import (
	"os"
	"reflect"
	"testing"
)

func TestPrefetchRowGroup(t *testing.T) {
	testFiles := []string{
		"testdata/alltypes_plain.parquet",
		"testdata/alltypes_plain.snappy.parquet",
		"testdata/alltypes_dictionary.parquet",
	}

	for _, path := range testFiles {
		t.Run(path, func(t *testing.T) {
			testPrefetchRowGroup(t, path)
		})
	}
}

func testPrefetchRowGroup(t *testing.T, path string) {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Open with tracking reader to count ReadAt calls.
	tracker := &trackingReaderAt{data: data}
	f, err := OpenFile(tracker, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}

	if len(f.RowGroups()) == 0 {
		t.Skip("no row groups")
	}

	// Read rows the normal way (baseline).
	baselineRows := readAllRows(t, f.RowGroups()[0])

	// Read rows via PrefetchRowGroup.
	rg := f.RowGroups()[0].(*FileRowGroup)
	prefetched, err := PrefetchRowGroup(rg, nil)
	if err != nil {
		t.Fatal(err)
	}

	prefetchedRows := readAllRows(t, prefetched)

	// Compare results.
	if len(baselineRows) != len(prefetchedRows) {
		t.Fatalf("row count mismatch: baseline=%d, prefetched=%d", len(baselineRows), len(prefetchedRows))
	}

	for i := range baselineRows {
		if !reflect.DeepEqual(baselineRows[i], prefetchedRows[i]) {
			t.Fatalf("row %d mismatch:\n  baseline:   %v\n  prefetched: %v", i, baselineRows[i], prefetchedRows[i])
		}
	}
}

func TestPrefetchRowGroupSelectedColumns(t *testing.T) {
	data, err := os.ReadFile("testdata/alltypes_plain.parquet")
	if err != nil {
		t.Fatal(err)
	}

	f, err := OpenFile(&trackingReaderAt{data: data}, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}

	rg := f.RowGroups()[0].(*FileRowGroup)
	numCols := len(rg.ColumnChunks())
	if numCols < 2 {
		t.Skip("need at least 2 columns")
	}

	// Only prefetch column 0.
	prefetched, err := PrefetchRowGroup(rg, []int{0})
	if err != nil {
		t.Fatal(err)
	}

	chunks := prefetched.ColumnChunks()
	if len(chunks) != numCols {
		t.Fatalf("expected %d chunks, got %d", numCols, len(chunks))
	}

	// Column 0 should be prefetched.
	if _, ok := chunks[0].(*prefetchedColumnChunk); !ok {
		t.Fatal("column 0 should be a prefetchedColumnChunk")
	}

	// Column 1 should be the original FileColumnChunk.
	if _, ok := chunks[1].(*FileColumnChunk); !ok {
		t.Fatal("column 1 should be a FileColumnChunk")
	}
}

func TestPrefetchRowGroupWithMultiRangeReader(t *testing.T) {
	data, err := os.ReadFile("testdata/alltypes_plain.parquet")
	if err != nil {
		t.Fatal(err)
	}

	mock := &mockTrackingMultiRangeReader{data: data}
	f, err := OpenFile(mock, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}

	rg := f.RowGroups()[0].(*FileRowGroup)
	mock.rangeCallCount = 0 // Reset after OpenFile

	prefetched, err := PrefetchRowGroup(rg, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Should have used ReadByteRanges (1 coalesced call for nearby columns).
	if mock.rangeCallCount == 0 {
		t.Fatal("expected ReadByteRanges to be called")
	}

	rows := readAllRows(t, prefetched)
	if len(rows) == 0 {
		t.Fatal("expected rows")
	}
}

// readAllRows reads all rows from a RowGroup and returns them.
func readAllRows(t *testing.T, rg RowGroup) []Row {
	t.Helper()
	rows := rg.Rows()
	defer rows.Close()

	var result []Row
	buf := make([]Row, 64)
	for {
		n, err := rows.ReadRows(buf)
		for i := 0; i < n; i++ {
			result = append(result, buf[i].Clone())
		}
		if err != nil {
			break
		}
	}
	return result
}

func TestBatchColumnReadsConfig(t *testing.T) {
	data, err := os.ReadFile("testdata/alltypes_plain.parquet")
	if err != nil {
		t.Fatal(err)
	}

	// Open file with BatchColumnReads enabled.
	f, err := OpenFile(&trackingReaderAt{data: data}, int64(len(data)), BatchColumnReads(true))
	if err != nil {
		t.Fatal(err)
	}

	// Read rows via the normal Rows() path — should auto-prefetch.
	baselineData, err2 := os.ReadFile("testdata/alltypes_plain.parquet")
	if err2 != nil {
		t.Fatal(err2)
	}
	f2, err := OpenFile(&trackingReaderAt{data: baselineData}, int64(len(baselineData)))
	if err != nil {
		t.Fatal(err)
	}

	baselineRows := readAllRows(t, f2.RowGroups()[0])
	batchedRows := readAllRows(t, f.RowGroups()[0])

	if len(baselineRows) != len(batchedRows) {
		t.Fatalf("row count mismatch: baseline=%d, batched=%d", len(baselineRows), len(batchedRows))
	}
	for i := range baselineRows {
		if !reflect.DeepEqual(baselineRows[i], batchedRows[i]) {
			t.Fatalf("row %d mismatch", i)
		}
	}
}

func TestMaxPrefetchBytes(t *testing.T) {
	data, err := os.ReadFile("testdata/alltypes_plain.parquet")
	if err != nil {
		t.Fatal(err)
	}

	// Open with a very small MaxPrefetchBytes so prefetching is skipped.
	mock := &mockTrackingMultiRangeReader{data: data}
	f, err := OpenFile(mock, int64(len(data)), BatchColumnReads(true), MaxPrefetchBytes(1))
	if err != nil {
		t.Fatal(err)
	}

	mock.rangeCallCount = 0

	// Reading rows should NOT trigger ReadByteRanges because the row group
	// compressed size exceeds MaxPrefetchBytes=1.
	rows := readAllRows(t, f.RowGroups()[0])
	if len(rows) == 0 {
		t.Fatal("expected rows")
	}
	if mock.rangeCallCount != 0 {
		t.Fatalf("expected no ReadByteRanges calls with MaxPrefetchBytes=1, got %d", mock.rangeCallCount)
	}

	// Now open with a large MaxPrefetchBytes so prefetching happens.
	mock2 := &mockTrackingMultiRangeReader{data: data}
	f2, err := OpenFile(mock2, int64(len(data)), BatchColumnReads(true), MaxPrefetchBytes(100<<20))
	if err != nil {
		t.Fatal(err)
	}

	mock2.rangeCallCount = 0
	rows2 := readAllRows(t, f2.RowGroups()[0])
	if len(rows2) == 0 {
		t.Fatal("expected rows")
	}
	if mock2.rangeCallCount == 0 {
		t.Fatal("expected ReadByteRanges calls with large MaxPrefetchBytes")
	}
}

func TestBatchedPageIndexReading(t *testing.T) {
	// Use a file that has page indexes.
	data, err := os.ReadFile("testdata/alltypes_tiny_pages.parquet")
	if err != nil {
		t.Fatal(err)
	}

	// Open with MultiRangeReader to trigger batched path.
	mock := &mockTrackingMultiRangeReader{data: data}
	f1, err := OpenFile(mock, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}

	// Open with plain reader for baseline.
	f2, err := OpenFile(&trackingReaderAt{data: data}, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}

	// Compare row group structures.
	if len(f1.RowGroups()) != len(f2.RowGroups()) {
		t.Fatalf("row group count mismatch: %d vs %d", len(f1.RowGroups()), len(f2.RowGroups()))
	}

	for i, rg := range f1.RowGroups() {
		baseRG := f2.RowGroups()[i]
		if rg.NumRows() != baseRG.NumRows() {
			t.Fatalf("row group %d: row count mismatch: %d vs %d", i, rg.NumRows(), baseRG.NumRows())
		}
	}

	// Verify we can read rows correctly.
	if len(f1.RowGroups()) > 0 {
		rows1 := readAllRows(t, f1.RowGroups()[0])
		rows2 := readAllRows(t, f2.RowGroups()[0])
		if len(rows1) != len(rows2) {
			t.Fatalf("row count mismatch: %d vs %d", len(rows1), len(rows2))
		}
	}
}

// trackingReaderAt wraps in-memory data and counts ReadAt calls.
type trackingReaderAt struct {
	data      []byte
	callCount int
}

func (r *trackingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.callCount++
	n := copy(p, r.data[off:])
	if n < len(p) {
		return n, &readAtError{off: off, len: len(p), size: len(r.data)}
	}
	return n, nil
}

type readAtError struct {
	off  int64
	len  int
	size int
}

func (e *readAtError) Error() string {
	return "short read"
}

// mockTrackingMultiRangeReader implements both io.ReaderAt and MultiRangeReader.
type mockTrackingMultiRangeReader struct {
	data           []byte
	rangeCallCount int
}

func (r *mockTrackingMultiRangeReader) ReadAt(p []byte, off int64) (int, error) {
	n := copy(p, r.data[off:])
	if n < len(p) {
		return n, &readAtError{off: off, len: len(p), size: len(r.data)}
	}
	return n, nil
}

func (r *mockTrackingMultiRangeReader) ReadByteRanges(ranges []ByteRange) ([][]byte, error) {
	r.rangeCallCount++
	result := make([][]byte, len(ranges))
	for i, br := range ranges {
		buf := make([]byte, br.Length)
		copy(buf, r.data[br.Offset:br.Offset+br.Length])
		result[i] = buf
	}
	return result, nil
}
