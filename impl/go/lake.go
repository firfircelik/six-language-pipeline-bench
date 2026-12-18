package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

var mem = memory.DefaultAllocator
var tsUTC = &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}

const batchRows = 65536

// pqSink streams record batches into one Parquet file; it writes to a temp name and renames on close (atomic publish).
type pqSink struct {
	f          *os.File
	fw         *pqarrow.FileWriter
	rb         *array.RecordBuilder
	n          int
	rows       int64
	tmp, final string
	st         *stageTimes
}

func newSink(path string, sc *arrow.Schema) (*pqSink, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return nil, err
	}
	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithCompressionLevel(3), parquet.WithMaxRowGroupLength(65536), parquet.WithDictionaryDefault(true), parquet.WithStats(true))
	fw, err := pqarrow.NewFileWriter(sc, syncCloser{f}, props, pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	return &pqSink{f: f, fw: fw, rb: array.NewRecordBuilder(mem, sc), tmp: tmp, final: path}, nil
}

func (s *pqSink) rowDone() error {
	s.n++
	s.rows++
	if s.n >= batchRows {
		return s.flush()
	}
	return nil
}

func (s *pqSink) flush() error {
	if s.n == 0 {
		return nil
	}
	t0 := time.Now()
	defer func() {
		if s.st != nil {
			s.st.Write += time.Since(t0).Seconds()
		}
	}()
	rec := s.rb.NewRecordBatch()
	defer rec.Release()
	s.n = 0
	return s.fw.WriteBuffered(rec)
}

func (s *pqSink) close() error {
	if err := s.flush(); err != nil {
		return err
	}
	if err := s.fw.Close(); err != nil {
		return err
	}
	s.rb.Release()
	if err := os.Rename(s.tmp, s.final); err != nil {
		return err
	}
	return syncDir(filepath.Dir(s.final))
}

func syncDir(d string) error {
	f, err := os.Open(d)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// helpers to append into RecordBuilder fields
func (s *pqSink) i64(i int, v int64)   { s.rb.Field(i).(*array.Int64Builder).Append(v) }
func (s *pqSink) i32(i int, v int32)   { s.rb.Field(i).(*array.Int32Builder).Append(v) }
func (s *pqSink) f64(i int, v float64) { s.rb.Field(i).(*array.Float64Builder).Append(v) }
func (s *pqSink) str(i int, v string)  { s.rb.Field(i).(*array.StringBuilder).Append(v) }
func (s *pqSink) ts(i int, v int64) {
	s.rb.Field(i).(*array.TimestampBuilder).Append(arrow.Timestamp(v))
}
func (s *pqSink) b(i int, v bool) { s.rb.Field(i).(*array.BooleanBuilder).Append(v) }
func (s *pqSink) null(i int)      { s.rb.Field(i).AppendNull() }
func (s *pqSink) strOrNull(i int, v *string) {
	if v == nil {
		s.null(i)
	} else {
		s.str(i, *v)
	}
}
func (s *pqSink) i64OrNull(i int, v *int64) {
	if v == nil {
		s.null(i)
	} else {
		s.i64(i, *v)
	}
}
func (s *pqSink) bOrNull(i int, v *bool) {
	if v == nil {
		s.null(i)
	} else {
		s.b(i, *v)
	}
}
func (s *pqSink) tsOrNull(i int, v *int64) {
	if v == nil {
		s.null(i)
	} else {
		s.ts(i, *v)
	}
}

// readTable reads selected columns of a Parquet file into an Arrow table.
func readTable(path string, cols []string) (arrow.Table, error) {
	rdr, err := file.OpenParquetFile(path, false)
	if err != nil {
		return nil, err
	}
	defer rdr.Close()
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{Parallel: true, BatchSize: batchRows}, mem)
	if err != nil {
		return nil, err
	}
	sc, err := fr.Schema()
	if err != nil {
		return nil, err
	}
	idx := make([]int, 0, len(cols))
	for _, c := range cols {
		fi := sc.FieldIndices(c)
		if len(fi) == 0 {
			return nil, fmt.Errorf("%s: column %q missing", path, c)
		}
		idx = append(idx, fi[0])
	}
	rgs := make([]int, rdr.NumRowGroups())
	for i := range rgs {
		rgs[i] = i
	}
	return fr.ReadRowGroups(context.Background(), idx, rgs)
}

// colChunks returns the chunks of a named column.
func colChunks(t arrow.Table, name string) []arrow.Array {
	return t.Column(t.Schema().FieldIndices(name)[0]).Data().Chunks()
}

// syncCloser fsyncs the file when the Parquet writer closes it (contract: outputs are fsynced before exit).
type syncCloser struct{ *os.File }

func (s syncCloser) Close() error {
	if err := s.File.Sync(); err != nil {
		return err
	}
	return s.File.Close()
}
