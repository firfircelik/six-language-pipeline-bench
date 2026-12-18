package javadata;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static javadata.Pq.T.*;

/** Iceberg stage with Apache Iceberg Java: JDBC catalog on SQLite (same iceberg_tables schema PyIceberg / iceberg-go / iceberg-rust use),
 *  local filesystem warehouse, format V2. Timed work: create, append snapshot 1, add column, append snapshot 2, read, row count. */
final class Ice {
    static final Pq.Col[] SRC = Pq.cols("id", I64, "repo_name", STR, "merged", BOOL, "additions", I64, "deletions", I64, "changed_files", I64, "commits", I64,
        "comments", I64, "review_comments", I64, "hours_open", F64, "hour", I32, "repo_events", I64, "is_member", BOOL, "draft", BOOL);

    static Object cell(org.apache.parquet.example.data.Group g, int i, Pq.T t) {
        return switch (t) { case I64, TS -> Pq.lng(g, i); case I32 -> Pq.i32(g, i); case F64 -> Pq.dbl(g, i); case BOOL -> Pq.bool(g, i); case STR -> Pq.str(g, i); };
    }

    static Map<String, Object> run(Path lake, Path out) throws Exception {
        long t0 = System.nanoTime();
        List<Object[]> rows = new ArrayList<>();
        Pq.read(lake.resolve("gold/pr_features.parquet"), SRC, g -> { Object[] r = new Object[SRC.length]; for (int i = 0; i < r.length; i++) r[i] = cell(g, i, SRC[i].type()); rows.add(r); });
        rows.sort(Comparator.comparingLong(r -> (Long) r[0]));
        int n = rows.size(), half = n / 2;
        deleteTree(out); Files.createDirectories(out.resolve("warehouse"));
        List<Types.NestedField> fs = new ArrayList<>();
        for (int i = 0; i < SRC.length - 1; i++) {                 // snapshot-1 schema = every column except draft
            org.apache.iceberg.types.Type ty = switch (SRC[i].type()) { case I64 -> Types.LongType.get(); case I32 -> Types.IntegerType.get(); case F64 -> Types.DoubleType.get();
                case BOOL -> Types.BooleanType.get(); default -> Types.StringType.get(); };
            fs.add(Types.NestedField.optional(i + 1, SRC[i].name(), ty));
        }
        Schema schema1 = new Schema(fs);
        JdbcCatalog cat = new JdbcCatalog();
        Map<String, String> props = new HashMap<>();
        props.put("uri", "jdbc:sqlite:" + out.resolve("catalog.db")); props.put("warehouse", out.resolve("warehouse").toString());
        props.put("io-impl", LocalFileIO.class.getName()); props.put("jdbc.schema-version", "V1");
        cat.initialize("local", props);
        cat.createNamespace(Namespace.of("gold"));
        TableIdentifier ident = TableIdentifier.of("gold", "pr_features");
        cat.createTable(ident, schema1, PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        Table t1 = cat.loadTable(ident);
        append(t1, rows.subList(0, half), "s1");
        t1 = cat.loadTable(ident);
        long snap1 = t1.currentSnapshot().snapshotId();
        t1.updateSchema().addColumn("draft", Types.BooleanType.get(), "added later: schema evolution").commit();
        Table t2 = cat.loadTable(ident);
        append(t2, rows.subList(half, n), "s2");
        t2 = cat.loadTable(ident);
        long rc = 0; try (CloseableIterable<Record> it = IcebergGenerics.read(t2).build()) { for (Record r : it) rc++; }
        long r1 = 0; try (CloseableIterable<Record> it = IcebergGenerics.read(t2).useSnapshot(snap1).build()) { for (Record r : it) r1++; }
        if (rc != n) throw new IllegalStateException("row count check failed: " + rc + " != " + n);
        int cols1 = t2.schemas().get(t2.snapshot(snap1).schemaId()).columns().size();
        int fv = ((BaseTable) t2).operations().current().formatVersion();
        String ml = ((BaseTable) t2).operations().current().metadataFileLocation();
        if (ml.startsWith("file://")) ml = ml.substring(7); else if (ml.startsWith("file:")) ml = ml.substring(5);
        LinkedHashMap<String, Object> res = new LinkedHashMap<>();
        res.put("stage", "iceberg"); res.put("ok", true); res.put("rows_source", n); res.put("snapshot1_rows", half); res.put("snapshot2_rows", n - half);
        res.put("rows_current", rc); res.put("cols_current", t2.schema().columns().size()); res.put("rows_snapshot1", r1); res.put("cols_snapshot1", cols1);
        int ns = 0; for (Snapshot s : t2.snapshots()) ns++;
        res.put("snapshots", ns); res.put("format_version", fv); res.put("catalog", "jdbc (sqlite, iceberg-core JdbcCatalog 1.12.0)");
        res.put("metadata_location", ml); res.put("seconds", (System.nanoTime() - t0) / 1e9);
        cat.close();
        Ds.writeSync(out.resolve("_result.json"), Etl.OM.writeValueAsBytes(res));
        Etl.fsyncTree(out, 0);
        LinkedHashMap<String, Object> o = new LinkedHashMap<>(); o.put("stage", "iceberg"); o.put("ok", true); o.put("seconds", res.get("seconds"));
        return o;
    }

    static void append(Table t, List<Object[]> rows, String tag) throws Exception {
        Schema sc = t.schema(); List<Types.NestedField> cols = sc.columns();
        Path file = Path.of(t.location(), "data", tag + "-" + UUID.randomUUID() + ".parquet");
        Files.createDirectories(file.getParent());
        DataWriter<Record> w = Parquet.writeData(t.io().newOutputFile(file.toString())).schema(sc).createWriterFunc(GenericParquetWriter::create)
            .set("write.parquet.compression-codec", "zstd").set("write.parquet.compression-level", "3").overwrite().withSpec(PartitionSpec.unpartitioned()).build();
        try (w) {
            for (Object[] r : rows) {
                GenericRecord rec = GenericRecord.create(sc);
                for (int i = 0; i < cols.size(); i++) {
                    int src = -1; for (int j = 0; j < SRC.length; j++) if (SRC[j].name().equals(cols.get(i).name())) src = j;
                    rec.set(i, r[src]);
                }
                w.write(rec);
            }
        }
        t.newFastAppend().appendFile(w.toDataFile()).commit();
    }

    static void deleteTree(Path p) throws java.io.IOException {
        if (!Files.exists(p)) return;
        try (var s = Files.walk(p)) { s.sorted(Comparator.reverseOrder()).forEach(x -> x.toFile().delete()); }
    }
}
