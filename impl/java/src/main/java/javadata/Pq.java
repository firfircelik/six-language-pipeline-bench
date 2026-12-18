package javadata;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Parquet helpers (parquet-java 1.17.1): frozen common settings = zstd 3, row group = 65,536 rows, dictionary + statistics on, optional columns. */
final class Pq {
    static final int BATCH = 65536;
    enum T { I64, I32, F64, STR, TS, BOOL }
    record Col(String name, T type) {}

    static Col[] cols(Object... nt) {
        Col[] c = new Col[nt.length / 2];
        for (int i = 0; i < c.length; i++) c[i] = new Col((String) nt[2 * i], (T) nt[2 * i + 1]);
        return c;
    }

    static MessageType schema(String name, Col[] cols) {
        Types.MessageTypeBuilder b = Types.buildMessage();
        for (Col c : cols) {
            switch (c.type) {
                case I64 -> b.optional(PrimitiveTypeName.INT64).named(c.name);
                case I32 -> b.optional(PrimitiveTypeName.INT32).named(c.name);
                case F64 -> b.optional(PrimitiveTypeName.DOUBLE).named(c.name);
                case BOOL -> b.optional(PrimitiveTypeName.BOOLEAN).named(c.name);
                case STR -> b.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named(c.name);
                case TS -> b.optional(PrimitiveTypeName.INT64).as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS)).named(c.name);
            }
        }
        return b.named(name);
    }

    /** one reusable row; unset columns are written as NULL */
    static final class Row {
        final long[] l; final Object[] o; final boolean[] set;
        Row(int n) { l = new long[n]; o = new Object[n]; set = new boolean[n]; }
        void i64(int i, long v) { l[i] = v; set[i] = true; }
        void i64(int i, Long v) { if (v != null) { l[i] = v; set[i] = true; } }
        void bool(int i, boolean v) { l[i] = v ? 1 : 0; set[i] = true; }
        void bool(int i, Boolean v) { if (v != null) { l[i] = v ? 1 : 0; set[i] = true; } }
        void f64(int i, double v) { l[i] = Double.doubleToRawLongBits(v); set[i] = true; }
        void str(int i, String s) { if (s != null) { o[i] = s; set[i] = true; } }
        void clear() { java.util.Arrays.fill(set, false); }
    }

    static final class RowSupport extends WriteSupport<Row> {
        final MessageType mt; final Col[] cols; RecordConsumer rc;
        RowSupport(MessageType mt, Col[] cols) { this.mt = mt; this.cols = cols; }
        @Override public WriteContext init(Configuration c) { return new WriteContext(mt, Map.of()); }
        @Override public void prepareForWrite(RecordConsumer r) { rc = r; }
        @Override public void write(Row r) {
            rc.startMessage();
            for (int i = 0; i < cols.length; i++) {
                if (!r.set[i]) continue;
                rc.startField(cols[i].name, i);
                switch (cols[i].type) {
                    case I64, TS -> rc.addLong(r.l[i]);
                    case I32 -> rc.addInteger((int) r.l[i]);
                    case BOOL -> rc.addBoolean(r.l[i] != 0);
                    case F64 -> rc.addDouble(Double.longBitsToDouble(r.l[i]));
                    case STR -> rc.addBinary(Binary.fromString((String) r.o[i]));
                }
                rc.endField(cols[i].name, i);
            }
            rc.endMessage();
        }
    }

    /** buffered, fsync-on-close local output (CONTRACT: every output file is fsynced) */
    static final class FOut extends PositionOutputStream {
        final FileOutputStream fos; final BufferedOutputStream bo; long pos;
        FOut(Path p) throws IOException { Files.createDirectories(p.getParent()); fos = new FileOutputStream(p.toFile()); bo = new BufferedOutputStream(fos, 1 << 20); }
        @Override public long getPos() { return pos; }
        @Override public void write(int b) throws IOException { bo.write(b); pos++; }
        @Override public void write(byte[] b, int off, int len) throws IOException { bo.write(b, off, len); pos += len; }
        @Override public void flush() throws IOException { bo.flush(); }
        @Override public void close() throws IOException { bo.flush(); fos.getFD().sync(); fos.close(); }
    }
    record LocalOut(Path p) implements OutputFile {
        @Override public PositionOutputStream create(long blockSizeHint) throws IOException { return new FOut(p); }
        @Override public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException { return new FOut(p); }
        @Override public boolean supportsBlockSize() { return false; }
        @Override public long defaultBlockSize() { return 0; }
    }
    static final class WB extends ParquetWriter.Builder<Row, WB> {
        final WriteSupport<Row> ws;
        WB(OutputFile f, WriteSupport<Row> ws) { super(f); this.ws = ws; }
        @Override protected WB self() { return this; }
        @Override protected WriteSupport<Row> getWriteSupport(Configuration c) { return ws; }
    }

    static ParquetWriter<Row> writer(Path file, RowSupport ws) throws IOException {
        Configuration conf = new Configuration(false);
        conf.setInt("parquet.compression.codec.zstd.level", 3);
        return new WB(new LocalOut(file), ws).withConf(conf).withCompressionCodec(CompressionCodecName.ZSTD).withDictionaryEncoding(true)
            .withWriteMode(ParquetFileWriter.Mode.OVERWRITE).withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
            .withRowGroupSize(1L << 30).withRowGroupRowCountLimit(BATCH).withValidation(false).build();
    }

    /** row-oriented sink: writes <path>.tmp, renames on close */
    static final class Sink implements Closeable {
        final Path path, tmp; final ParquetWriter<Row> w; final Row row;
        Sink(Path path, Col[] cols) throws IOException {
            this.path = path; this.tmp = path.resolveSibling(path.getFileName() + ".tmp");
            Files.createDirectories(path.getParent());
            row = new Row(cols.length);
            w = writer(tmp, new RowSupport(schema("schema", cols), cols));
        }
        void end() throws IOException { w.write(row); row.clear(); }
        private boolean closed;
        @Override public void close() throws IOException { if (closed) return; closed = true; w.close(); Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE); }
    }

    static final class RB extends ParquetReader.Builder<Group> {
        final ReadSupport<Group> rs;
        RB(Path p) { super(new LocalInputFile(p)); rs = new GroupReadSupport(); }
        @Override protected ReadSupport<Group> getReadSupport() { return rs; }
    }

    /** read selected columns (projection), call f per row with group field indexes in projection order */
    interface RowFn { void row(Group g) throws IOException; }
    static void read(Path file, Col[] projection, RowFn f) throws IOException {
        MessageType mt = schema("schema", projection);
        try (ParquetReader<Group> r = new RB(file).set(ReadSupport.PARQUET_READ_SCHEMA, mt.toString()).build()) {
            for (Group g = r.read(); g != null; g = r.read()) f.row(g);
        }
    }
    static Long lng(Group g, int i) { return g.getFieldRepetitionCount(i) == 0 ? null : g.getLong(i, 0); }
    static String str(Group g, int i) { return g.getFieldRepetitionCount(i) == 0 ? null : g.getString(i, 0); }
    static Boolean bool(Group g, int i) { return g.getFieldRepetitionCount(i) == 0 ? null : g.getBoolean(i, 0); }
    static Double dbl(Group g, int i) { return g.getFieldRepetitionCount(i) == 0 ? null : g.getDouble(i, 0); }
    static Integer i32(Group g, int i) { return g.getFieldRepetitionCount(i) == 0 ? null : g.getInteger(i, 0); }

    /** partitions dt=../hour=../part.parquet sorted by partition key */
    static List<Map.Entry<String, Path>> partitions(Path dir) throws IOException {
        List<Map.Entry<String, Path>> out = new ArrayList<>();
        if (!Files.isDirectory(dir)) return out;
        try (var ds = Files.newDirectoryStream(dir)) {
            for (Path d : ds) {
                if (!Files.isDirectory(d)) continue;
                try (var hs = Files.newDirectoryStream(d)) {
                    for (Path h : hs) {
                        Path f = h.resolve("part.parquet");
                        if (Files.exists(f)) out.add(Map.entry(d.getFileName() + "/" + h.getFileName(), f));
                    }
                }
            }
        }
        out.sort(Map.Entry.comparingByKey());
        return out;
    }
}
