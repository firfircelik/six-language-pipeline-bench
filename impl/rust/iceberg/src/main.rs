//! Iceberg stage (CONTRACT section 1, SEMANTICS section 5) with iceberg-rust: SQL catalog on SQLite (same JDBC-style catalog schema PyIceberg and
//! iceberg-go use), local filesystem warehouse, format V2. Timed work: create, append snapshot 1, add column, append snapshot 2, read, row count.
use arrow_array::{ArrayRef, RecordBatch};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_sql::{SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlBindStyle, SqlCatalogBuilder};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;
use std::collections::HashMap;
use std::sync::Arc;

type E = Box<dyn std::error::Error + Send + Sync>;

fn flag(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned())
}

fn ice_type(t: &arrow_schema::DataType) -> PrimitiveType {
    use arrow_schema::DataType::*;
    match t {
        Int64 => PrimitiveType::Long, Int32 => PrimitiveType::Int, Float64 => PrimitiveType::Double, Boolean => PrimitiveType::Boolean,
        Utf8 | LargeUtf8 | Utf8View => PrimitiveType::String, other => panic!("unsupported {other:?}"),
    }
}

/// cast the source columns onto the iceberg-derived arrow schema (carries PARQUET:field_id metadata)
fn conform(b: &RecordBatch, target: &arrow_schema::SchemaRef) -> Result<RecordBatch, E> {
    let cols: Vec<ArrayRef> = target.fields().iter().map(|f| {
        let c = b.column_by_name(f.name()).expect("column");
        arrow_cast::cast(c, f.data_type()).expect("cast")
    }).collect();
    Ok(RecordBatch::try_new(target.clone(), cols)?)
}

async fn append(catalog: &dyn Catalog, ident: &TableIdent, batch: RecordBatch, tag: &str) -> Result<iceberg::table::Table, E> {
    let table = catalog.load_table(ident).await?;
    let schema = table.metadata().current_schema().clone();
    let target = Arc::new(schema_to_arrow_schema(&schema)?);
    let batch = conform(&batch, &target)?;
    let props = WriterProperties::builder().set_compression(parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::try_new(3)?)).build();
    let pw = ParquetWriterBuilder::new(props, schema);
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(pw, table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?, DefaultFileNameGenerator::new(tag.to_string(), None, DataFileFormat::Parquet));
    let mut w = DataFileWriterBuilder::new(rolling).build(None).await?;
    w.write(batch).await?;
    let files = w.close().await?;
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx)?;
    Ok(tx.commit(catalog).await?)
}

async fn count(table: &iceberg::table::Table, snap: Option<i64>) -> Result<(usize, usize), E> {
    let mut sb = table.scan();
    if let Some(s) = snap { sb = sb.snapshot_id(s); }
    let batches: Vec<RecordBatch> = sb.build()?.to_arrow().await?.try_collect().await?;
    Ok((batches.iter().map(|b| b.num_rows()).sum(), batches.first().map(|b| b.num_columns()).unwrap_or(0)))
}

async fn run(lake: &str, out: &str) -> Result<serde_json::Value, E> {
    let t0 = std::time::Instant::now();
    let out = std::path::absolute(out)?;
    let _ = std::fs::remove_dir_all(&out);
    std::fs::create_dir_all(out.join("warehouse"))?;
    // source: canonical gold, ordered by id
    let f = std::fs::File::open(std::path::Path::new(lake).join("gold/pr_features.parquet"))?;
    let r = ParquetRecordBatchReaderBuilder::try_new(f)?.build()?;
    let bs: Vec<RecordBatch> = r.collect::<Result<_, _>>()?;
    let full = arrow_select::concat::concat_batches(&bs[0].schema(), &bs)?;
    let idx = arrow_ord::sort::sort_to_indices(full.column_by_name("id").unwrap(), None, None)?;
    let full = arrow_select::take::take_record_batch(&full, &idx)?;
    let n = full.num_rows(); let half = n / 2;
    let sch = full.schema();
    let fields: Vec<Arc<NestedField>> = sch.fields().iter().filter(|f| f.name() != "draft").enumerate()
        .map(|(i, f)| Arc::new(NestedField::optional(i as i32 + 1, f.name(), Type::Primitive(ice_type(f.data_type()))))).collect();
    let schema1 = Schema::builder().with_fields(fields).build()?;
    let catalog = SqlCatalogBuilder::default().with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory)).load("local", HashMap::from([
        (SQL_CATALOG_PROP_URI.to_string(), format!("sqlite:{}?mode=rwc", out.join("catalog.db").display())),
        (SQL_CATALOG_PROP_WAREHOUSE.to_string(), format!("file://{}", out.join("warehouse").display())),
        (SQL_CATALOG_PROP_BIND_STYLE.to_string(), SqlBindStyle::QMark.to_string()),
    ])).await?;
    let ns = NamespaceIdent::new("gold".into());
    catalog.create_namespace(&ns, HashMap::new()).await?;
    let creation = TableCreation::builder().name("pr_features".into()).schema(schema1)
        .format_version(iceberg::spec::FormatVersion::V2).build();   // PROTOCOL 8: V2 pinned
    catalog.create_table(&ns, creation).await?;
    let ident = TableIdent::new(ns.clone(), "pr_features".into());
    let t1 = append(&catalog, &ident, full.slice(0, half), "s1").await?;
    let snap1 = t1.metadata().current_snapshot().unwrap().snapshot_id();
    let tx = Transaction::new(&t1);
    let tx = tx.update_schema().add_column(AddColumn::optional("draft", Type::Primitive(PrimitiveType::Boolean))).apply(tx)?;
    tx.commit(&catalog).await?;
    let t2 = append(&catalog, &ident, full.slice(half, n - half), "s2").await?;
    let (rc, cc) = count(&t2, None).await?;
    let (r1, c1) = count(&t2, Some(snap1)).await?;
    if rc != n { return Err(format!("row count check failed: {rc} != {n}").into()); }
    let ml = t2.metadata_location().unwrap_or("").replace("file://", "");
    let fv = format!("{:?}", t2.metadata().format_version());
    let res = serde_json::json!({"stage": "iceberg", "ok": true, "rows_source": n, "snapshot1_rows": half, "snapshot2_rows": n - half,
        "rows_current": rc, "cols_current": cc, "rows_snapshot1": r1, "cols_snapshot1": c1, "snapshots": t2.metadata().snapshots().count(),
        "format_version": fv, "catalog": "sql (sqlite, iceberg-catalog-sql 0.11.0)", "metadata_location": ml, "seconds": t0.elapsed().as_secs_f64()});
    std::fs::write(out.join("_result.json"), serde_json::to_string_pretty(&res)?)?;
    Ok(serde_json::json!({"stage": "iceberg", "ok": true, "seconds": t0.elapsed().as_secs_f64()}))
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let lake = flag(&args, "--lake").expect("--lake");
    let out = flag(&args, "--out").expect("--out");
    let workers: usize = flag(&args, "--workers").and_then(|w| w.parse().ok()).unwrap_or(1);
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(workers.max(1)).enable_all().build().unwrap();
    match rt.block_on(run(&lake, &out)) {
        Ok(v) => println!("{v}"),
        Err(e) => { eprintln!("error: {e}"); std::process::exit(1) }
    }
}
