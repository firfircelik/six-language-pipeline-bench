//! Parquet helpers: frozen common settings (zstd 3, row group = batch = 65,536, dictionary + statistics on, Arrow schema stored).
use arrow::array::*;
use arrow::datatypes::*;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const BATCH: usize = 65536;

pub fn props() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_max_row_group_row_count(Some(BATCH))
        .set_dictionary_enabled(true)
        .build()
}

pub fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

pub enum Col {
    I64(Int64Builder),
    I32(Int32Builder),
    F64(Float64Builder),
    Str(StringBuilder),
    Ts(TimestampMicrosecondBuilder),
    Bool(BooleanBuilder),
}

impl Col {
    fn new(t: &DataType) -> Col {
        match t {
            DataType::Int64 => Col::I64(Int64Builder::with_capacity(BATCH)),
            DataType::Int32 => Col::I32(Int32Builder::with_capacity(BATCH)),
            DataType::Float64 => Col::F64(Float64Builder::with_capacity(BATCH)),
            DataType::Utf8 => Col::Str(StringBuilder::with_capacity(BATCH, BATCH * 16)),
            DataType::Boolean => Col::Bool(BooleanBuilder::with_capacity(BATCH)),
            DataType::Timestamp(_, _) => Col::Ts(TimestampMicrosecondBuilder::with_capacity(BATCH).with_timezone("UTC")),
            _ => panic!("unsupported type {t:?}"),
        }
    }
    fn finish(&mut self) -> ArrayRef {
        match self {
            Col::I64(b) => Arc::new(b.finish()),
            Col::I32(b) => Arc::new(b.finish()),
            Col::F64(b) => Arc::new(b.finish()),
            Col::Str(b) => Arc::new(b.finish()),
            Col::Ts(b) => Arc::new(b.finish()),
            Col::Bool(b) => Arc::new(b.finish()),
        }
    }
}

/// Row-oriented sink writing <path>.tmp then renaming on close.
pub struct Sink {
    path: PathBuf,
    schema: SchemaRef,
    pub cols: Vec<Col>,
    n: usize,
    w: ArrowWriter<File>,
}

impl Sink {
    pub fn new(path: &Path, schema: SchemaRef) -> std::io::Result<Sink> {
        std::fs::create_dir_all(path.parent().unwrap())?;
        let f = File::create(tmp(path))?;
        let w = ArrowWriter::try_new(f, schema.clone(), Some(props())).map_err(std::io::Error::other)?;
        let cols = schema.fields().iter().map(|f| Col::new(f.data_type())).collect();
        Ok(Sink { path: path.to_path_buf(), schema, cols, n: 0, w })
    }
    pub fn i64(&mut self, i: usize, v: Option<i64>) { if let Col::I64(b) = &mut self.cols[i] { b.append_option(v) } else { panic!("col {i}") } }
    pub fn i32(&mut self, i: usize, v: Option<i32>) { if let Col::I32(b) = &mut self.cols[i] { b.append_option(v) } else { panic!("col {i}") } }
    pub fn f64(&mut self, i: usize, v: Option<f64>) { if let Col::F64(b) = &mut self.cols[i] { b.append_option(v) } else { panic!("col {i}") } }
    pub fn str(&mut self, i: usize, v: Option<&str>) { if let Col::Str(b) = &mut self.cols[i] { b.append_option(v) } else { panic!("col {i}") } }
    pub fn ts(&mut self, i: usize, v: Option<i64>) { if let Col::Ts(b) = &mut self.cols[i] { b.append_option(v) } else { panic!("col {i}") } }
    pub fn bool(&mut self, i: usize, v: Option<bool>) { if let Col::Bool(b) = &mut self.cols[i] { b.append_option(v) } else { panic!("col {i}") } }
    pub fn end_row(&mut self) -> std::io::Result<()> {
        self.n += 1;
        if self.n >= BATCH { self.flush()?; }
        Ok(())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        if self.n == 0 { return Ok(()); }
        let t0 = std::time::Instant::now();
        let r = self.flush_inner();
        crate::stage::write_add(t0.elapsed().as_secs_f64());
        r
    }
    fn flush_inner(&mut self) -> std::io::Result<()> {
        let arrays: Vec<ArrayRef> = self.cols.iter_mut().map(|c| c.finish()).collect();
        let b = RecordBatch::try_new(self.schema.clone(), arrays).map_err(std::io::Error::other)?;
        self.w.write(&b).map_err(std::io::Error::other)?;
        self.n = 0;
        Ok(())
    }
    pub fn close(mut self) -> std::io::Result<()> {
        self.flush()?;
        let f = self.w.into_inner().map_err(std::io::Error::other)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(tmp(&self.path), &self.path)
    }
}

fn tmp(p: &Path) -> PathBuf {
    let mut s = p.as_os_str().to_owned();
    s.push(".tmp");
    PathBuf::from(s)
}

/// Read a parquet file fully; string and large_string are normalised to Utf8 (CONTRACT: readers accept both).
pub fn read_all(path: &Path) -> std::io::Result<Vec<RecordBatch>> {
    let f = File::open(path)?;
    let r = ParquetRecordBatchReaderBuilder::try_new(f).map_err(std::io::Error::other)?.with_batch_size(BATCH).build().map_err(std::io::Error::other)?;
    let mut out = Vec::new();
    for b in r {
        out.push(b.map_err(std::io::Error::other)?);
    }
    Ok(out)
}

pub fn col_str(b: &RecordBatch, name: &str) -> StringArray {
    let a = b.column_by_name(name).unwrap_or_else(|| panic!("missing column {name}"));
    let c = arrow::compute::cast(a, &DataType::Utf8).expect("cast to utf8");
    c.as_any().downcast_ref::<StringArray>().unwrap().clone()
}
pub fn col_i64(b: &RecordBatch, name: &str) -> Int64Array {
    let a = b.column_by_name(name).unwrap_or_else(|| panic!("missing column {name}"));
    let c = arrow::compute::cast(a, &DataType::Int64).expect("cast to int64");
    c.as_any().downcast_ref::<Int64Array>().unwrap().clone()
}
pub fn col_f64(b: &RecordBatch, name: &str) -> Float64Array {
    let a = b.column_by_name(name).unwrap_or_else(|| panic!("missing column {name}"));
    let c = arrow::compute::cast(a, &DataType::Float64).expect("cast to f64");
    c.as_any().downcast_ref::<Float64Array>().unwrap().clone()
}
pub fn col_bool(b: &RecordBatch, name: &str) -> BooleanArray {
    let a = b.column_by_name(name).unwrap_or_else(|| panic!("missing column {name}"));
    a.as_any().downcast_ref::<BooleanArray>().expect("bool column").clone()
}
pub fn col_ts(b: &RecordBatch, name: &str) -> Int64Array {
    let a = b.column_by_name(name).unwrap_or_else(|| panic!("missing column {name}"));
    let c = arrow::compute::cast(a, &DataType::Int64).expect("ts to int64");
    c.as_any().downcast_ref::<Int64Array>().unwrap().clone()
}
