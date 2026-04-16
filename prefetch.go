package parquet

import (
	"io"
)

// PrefetchRowGroup fetches column chunk data for the given row group in a
// single batched read, returning a RowGroup that reads from the prefetched
// in-memory data instead of the original file reader.
//
// The columns parameter specifies which column indices to prefetch. If nil,
// all columns are prefetched. Columns not listed in the prefetch set will
// fall back to reading from the original file reader.
//
// This is most beneficial when the underlying reader is backed by an object
// store (S3, GCS, Azure), where coalescing multiple byte range requests into
// fewer HTTP requests significantly reduces latency.
//
// Memory impact: the entire compressed page data for all selected columns is
// held in memory simultaneously. For a row group with many large columns, this
// can be substantial. Consider using the columns parameter to limit which
// columns are prefetched, or use MaxPrefetchBytes with BatchColumnReads to
// skip prefetching for oversized row groups.
//
// If the file's reader implements MultiRangeReader, it is used directly.
// Otherwise, a fallback adapter issues sequential ReadAt calls.
func PrefetchRowGroup(rg *FileRowGroup, columns []int) (RowGroup, error) {
	mrr := asMultiRangeReader(rg.file.reader)

	allColumns := rg.ColumnChunks()
	if columns == nil {
		columns = make([]int, len(allColumns))
		for i := range columns {
			columns[i] = i
		}
	}

	// Build byte ranges for selected columns.
	type columnRange struct {
		col        int
		baseOffset int64
	}
	columnRanges := make([]columnRange, len(columns))
	ranges := make([]ByteRange, len(columns))
	for i, col := range columns {
		cc := allColumns[col].(*FileColumnChunk)
		offset := cc.chunk.MetaData.DataPageOffset
		if dictOffset := cc.chunk.MetaData.DictionaryPageOffset; dictOffset > 0 {
			offset = dictOffset
		}
		columnRanges[i] = columnRange{col: col, baseOffset: offset}
		ranges[i] = ByteRange{
			Offset: offset,
			Length: cc.chunk.MetaData.TotalCompressedSize,
		}
	}

	data, err := readCoalesced(mrr, ranges, CoalesceConfig{})
	if err != nil {
		return nil, err
	}

	// Build a map from column index to prefetched data and offset.
	type prefetchedData struct {
		data       []byte
		baseOffset int64
	}
	prefetched := make(map[int]prefetchedData, len(columns))
	for i, cr := range columnRanges {
		prefetched[cr.col] = prefetchedData{
			data:       data[i],
			baseOffset: cr.baseOffset,
		}
	}

	chunks := make([]ColumnChunk, len(allColumns))
	for i, cc := range allColumns {
		if pd, ok := prefetched[i]; ok {
			chunks[i] = &prefetchedColumnChunk{
				FileColumnChunk: cc.(*FileColumnChunk),
				data:            pd.data,
				baseOffset:      pd.baseOffset,
			}
		} else {
			chunks[i] = cc
		}
	}

	return &prefetchedRowGroup{
		base:   rg,
		chunks: chunks,
	}, nil
}

// prefetchedRowGroup wraps a FileRowGroup and overrides column chunk reading
// to use prefetched in-memory data.
type prefetchedRowGroup struct {
	base    *FileRowGroup
	chunks  []ColumnChunk
}

func (g *prefetchedRowGroup) NumRows() int64                 { return g.base.NumRows() }
func (g *prefetchedRowGroup) Schema() *Schema                { return g.base.Schema() }
func (g *prefetchedRowGroup) SortingColumns() []SortingColumn { return g.base.SortingColumns() }
func (g *prefetchedRowGroup) ColumnChunks() []ColumnChunk     { return g.chunks }

func (g *prefetchedRowGroup) Rows() Rows {
	rowGroup := RowGroup(g)
	if g.base.file.config.ReadMode == ReadModeAsync {
		rowGroup = AsyncRowGroup(rowGroup)
	}
	return NewRowGroupRowReader(rowGroup)
}

// prefetchedColumnChunk wraps a FileColumnChunk to serve pages from
// prefetched in-memory data.
type prefetchedColumnChunk struct {
	*FileColumnChunk
	data       []byte
	baseOffset int64 // absolute file offset where data starts
}

func (c *prefetchedColumnChunk) Pages() Pages {
	// PagesFrom calls init which creates an io.SectionReader at the column
	// chunk's absolute file offset. We provide an offsetReaderAt that maps
	// those absolute offsets into our in-memory buffer.
	reader := &offsetReaderAt{data: c.data, base: c.baseOffset}
	pages := Pages(c.FileColumnChunk.PagesFrom(reader))
	if c.FileColumnChunk.file.config.ReadMode == ReadModeAsync {
		pages = AsyncPages(pages)
	}
	return pages
}

// offsetReaderAt is an io.ReaderAt that serves data from an in-memory buffer
// as if it were located at a given base offset within a larger file.
type offsetReaderAt struct {
	data []byte
	base int64
}

func (r *offsetReaderAt) ReadAt(p []byte, off int64) (int, error) {
	off -= r.base
	if off < 0 || off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
