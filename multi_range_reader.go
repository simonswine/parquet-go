package parquet

import (
	"io"
	"sort"
)

// ByteRange represents a contiguous range of bytes in a file.
type ByteRange struct {
	Offset int64
	Length int64
}

// MultiRangeReader is an optional interface that io.ReaderAt implementations
// can satisfy to enable batched byte range fetching. When the parquet reader
// detects this interface, it collects all byte ranges needed for an operation
// and issues them as a single batch, allowing the implementation to coalesce
// nearby ranges and fetch them in parallel.
//
// Implementations wrapping object stores (S3, GCS, Azure, HTTP) should
// coalesce nearby ranges and issue parallel requests internally.
type MultiRangeReader interface {
	// ReadByteRanges fetches the specified byte ranges and returns the data
	// for each range. The returned slice must have the same length as ranges,
	// with each element containing the data for the corresponding range.
	ReadByteRanges(ranges []ByteRange) ([][]byte, error)
}

// CoalesceConfig controls how byte ranges are merged before fetching.
type CoalesceConfig struct {
	// MaxGapBytes is the maximum gap between two ranges that will cause them
	// to be merged into a single range. Gaps smaller than or equal to this
	// value are filled with (discarded) data to reduce the number of requests.
	// Default: 1MB.
	MaxGapBytes int64

	// MaxRangeBytes is the maximum size of a single coalesced range. If merging
	// two ranges would exceed this limit, they remain separate.
	// Default: 64MB.
	MaxRangeBytes int64
}

const (
	defaultCoalesceMaxGap   = 1 << 20 // 1MB
	defaultCoalesceMaxRange = 64 << 20 // 64MB
)

func (c CoalesceConfig) maxGap() int64 {
	if c.MaxGapBytes > 0 {
		return c.MaxGapBytes
	}
	return defaultCoalesceMaxGap
}

func (c CoalesceConfig) maxRange() int64 {
	if c.MaxRangeBytes > 0 {
		return c.MaxRangeBytes
	}
	return defaultCoalesceMaxRange
}

// coalescedRange represents a merged range and tracks which original
// ranges it covers, so results can be sliced back.
type coalescedRange struct {
	offset int64
	length int64
	parts  []rangePart
}

// rangePart maps an original range to a sub-slice within the coalesced data.
type rangePart struct {
	originalIndex  int
	internalOffset int64
	length         int64
}

// coalesceRanges takes a slice of ByteRange, sorts them by offset, merges
// nearby ones according to config, and returns the coalesced ranges plus
// a mapping to extract original ranges from the coalesced data.
//
// The returned coalescedRange slice is sorted by offset. Each part within
// a coalescedRange tracks the original index so results can be reordered.
func coalesceRanges(ranges []ByteRange, config CoalesceConfig) []coalescedRange {
	if len(ranges) == 0 {
		return nil
	}

	maxGap := config.maxGap()
	maxRange := config.maxRange()

	// Create index-tagged copy sorted by offset.
	type indexedRange struct {
		index  int
		offset int64
		length int64
	}
	sorted := make([]indexedRange, len(ranges))
	for i, r := range ranges {
		sorted[i] = indexedRange{index: i, offset: r.Offset, length: r.Length}
	}
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].offset < sorted[j].offset
	})

	// Build coalesced ranges.
	result := []coalescedRange{{
		offset: sorted[0].offset,
		length: sorted[0].length,
		parts: []rangePart{{
			originalIndex:  sorted[0].index,
			internalOffset: 0,
			length:         sorted[0].length,
		}},
	}}

	for i := 1; i < len(sorted); i++ {
		cur := &result[len(result)-1]
		curEnd := cur.offset + cur.length
		next := sorted[i]
		nextEnd := next.offset + next.length

		gap := next.offset - curEnd
		mergedEnd := max(curEnd, nextEnd)
		mergedLength := mergedEnd - cur.offset

		if gap <= maxGap && mergedLength <= maxRange {
			// Merge into current coalesced range.
			cur.length = mergedLength
			cur.parts = append(cur.parts, rangePart{
				originalIndex:  next.index,
				internalOffset: next.offset - cur.offset,
				length:         next.length,
			})
		} else {
			// Start a new coalesced range.
			result = append(result, coalescedRange{
				offset: next.offset,
				length: next.length,
				parts: []rangePart{{
					originalIndex:  next.index,
					internalOffset: 0,
					length:         next.length,
				}},
			})
		}
	}

	return result
}

// multiRangeReaderFromReaderAt wraps an io.ReaderAt to implement
// MultiRangeReader using individual ReadAt calls.
type multiRangeReaderFromReaderAt struct {
	reader io.ReaderAt
}

func (r *multiRangeReaderFromReaderAt) ReadByteRanges(ranges []ByteRange) ([][]byte, error) {
	result := make([][]byte, len(ranges))
	for i, br := range ranges {
		buf := make([]byte, br.Length)
		if _, err := r.reader.ReadAt(buf, br.Offset); err != nil {
			return nil, err
		}
		result[i] = buf
	}
	return result, nil
}

// asMultiRangeReader returns a MultiRangeReader for the given reader. If the
// reader already implements MultiRangeReader, it is returned directly.
// Otherwise, a fallback adapter using sequential ReadAt calls is returned.
func asMultiRangeReader(r io.ReaderAt) MultiRangeReader {
	if mrr, ok := r.(MultiRangeReader); ok {
		return mrr
	}
	return &multiRangeReaderFromReaderAt{reader: r}
}

// readCoalesced performs a coalesced read using the given MultiRangeReader.
// It merges the input ranges, fetches the coalesced ranges, then extracts
// and returns the data for each original range in the original order.
func readCoalesced(mrr MultiRangeReader, ranges []ByteRange, config CoalesceConfig) ([][]byte, error) {
	if len(ranges) == 0 {
		return nil, nil
	}

	coalesced := coalesceRanges(ranges, config)

	// Build the coalesced byte ranges for the actual fetch.
	fetchRanges := make([]ByteRange, len(coalesced))
	for i, cr := range coalesced {
		fetchRanges[i] = ByteRange{Offset: cr.offset, Length: cr.length}
	}

	fetched, err := mrr.ReadByteRanges(fetchRanges)
	if err != nil {
		return nil, err
	}

	// Extract original ranges from coalesced data. Each sub-slice is copied
	// into its own allocation so the larger coalesced buffer can be GC'd
	// once extraction is complete, rather than being pinned by sub-slices.
	result := make([][]byte, len(ranges))
	for i, cr := range coalesced {
		for _, part := range cr.parts {
			buf := make([]byte, part.length)
			copy(buf, fetched[i][part.internalOffset:part.internalOffset+part.length])
			result[part.originalIndex] = buf
		}
	}

	return result, nil
}
