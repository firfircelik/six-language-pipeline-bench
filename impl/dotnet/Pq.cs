using ParquetSharp;

namespace DotData;

public enum T { I64, I32, F64, STR, TS, BOOL }
public record Col(string Name, T Type);

/** Parquet helpers (ParquetSharp 26.0.0 = Apache Arrow C++ parquet, the same engine family pyarrow uses): zstd 3, 65,536-row groups, dictionary + statistics on, optional columns. */
public sealed class Sink : IDisposable
{
    public const int BATCH = 65536;
    public static readonly long EpochTicks = DateTime.UnixEpoch.Ticks;
    readonly Col[] cols; readonly string path, tmp; readonly ParquetFileWriter w; readonly Array[] buf; int n;

    public static Col[] Cols(params object[] nt) { var c = new Col[nt.Length / 2]; for (int i = 0; i < c.Length; i++) c[i] = new Col((string)nt[2 * i], (T)nt[2 * i + 1]); return c; }

    static Column MakeColumn(Col c) => c.Type switch
    {
        T.I64 => new Column<long?>(c.Name), T.I32 => new Column<int?>(c.Name), T.F64 => new Column<double?>(c.Name), T.STR => new Column<string>(c.Name),
        T.BOOL => new Column<bool?>(c.Name), T.TS => new Column<DateTime?>(c.Name, LogicalType.Timestamp(true, TimeUnit.Micros)), _ => throw new ArgumentException()
    };
    static Array MakeBuf(T t) => t switch
    {
        T.I64 => new long?[BATCH], T.I32 => new int?[BATCH], T.F64 => new double?[BATCH], T.STR => new string[BATCH], T.BOOL => new bool?[BATCH], _ => new DateTime?[BATCH]
    };

    public Sink(string path, Col[] cols)
    {
        this.cols = cols; this.path = path; tmp = path + ".tmp";
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        using var props = new WriterPropertiesBuilder().Compression(Compression.Zstd).CompressionLevel(3).Build();
        w = new ParquetFileWriter(tmp, cols.Select(MakeColumn).ToArray(), props);
        buf = cols.Select(c => MakeBuf(c.Type)).ToArray();
    }
    public void I64(int i, long? v) { if (v.HasValue) ((long?[])buf[i])[n] = v; }
    public void I32(int i, int v) => ((int?[])buf[i])[n] = v;
    public void F64(int i, double v) => ((double?[])buf[i])[n] = v;
    public void Str(int i, string s) { if (s != null) ((string[])buf[i])[n] = s; }
    public void Bool(int i, bool? v) { if (v.HasValue) ((bool?[])buf[i])[n] = v; }
    public void Ts(int i, long us) => ((DateTime?[])buf[i])[n] = new DateTime(EpochTicks + us * 10, DateTimeKind.Utc);
    public void End() { if (++n == BATCH) Flush(); }

    void Flush()
    {
        if (n == 0) return;
        double t0 = StageTime.Now();
        using (var rg = w.AppendRowGroup())
        {
            for (int i = 0; i < cols.Length; i++)
            {
                switch (cols[i].Type)
                {
                    case T.I64: { using var lw = rg.NextColumn().LogicalWriter<long?>(); lw.WriteBatch(((long?[])buf[i]).AsSpan(0, n)); break; }
                    case T.I32: { using var lw = rg.NextColumn().LogicalWriter<int?>(); lw.WriteBatch(((int?[])buf[i]).AsSpan(0, n)); break; }
                    case T.F64: { using var lw = rg.NextColumn().LogicalWriter<double?>(); lw.WriteBatch(((double?[])buf[i]).AsSpan(0, n)); break; }
                    case T.STR: { using var lw = rg.NextColumn().LogicalWriter<string>(); lw.WriteBatch(((string[])buf[i]).AsSpan(0, n)); break; }
                    case T.BOOL: { using var lw = rg.NextColumn().LogicalWriter<bool?>(); lw.WriteBatch(((bool?[])buf[i]).AsSpan(0, n)); break; }
                    default: { using var lw = rg.NextColumn().LogicalWriter<DateTime?>(); lw.WriteBatch(((DateTime?[])buf[i]).AsSpan(0, n)); break; }
                }
                Array.Clear(buf[i]);
            }
            rg.Close();
        }
        n = 0;
        StageTime.WriteS += StageTime.Now() - t0;
    }
    bool disposed;
    public void Dispose()
    {
        if (disposed) return; disposed = true;
        Flush(); w.Close(); w.Dispose();
        using (var h = File.OpenHandle(tmp)) RandomAccess.FlushToDisk(h);
        File.Move(tmp, path, true);
    }
}

public sealed class PFile : IDisposable
{
    readonly ParquetFileReader r; readonly Dictionary<string, int> idx = new();
    public PFile(string path)
    {
        r = new ParquetFileReader(path);
        var sc = r.FileMetaData.Schema; for (int i = 0; i < sc.NumColumns; i++) idx[sc.Column(i).Name] = i;
    }
    public T1[] Col<T1>(string name)
    {
        int ci = idx[name]; var parts = new List<T1[]>(); long total = 0;
        for (int g = 0; g < r.FileMetaData.NumRowGroups; g++)
        {
            using var rg = r.RowGroup(g); int nr = (int)rg.MetaData.NumRows;
            using var cr = rg.Column(ci).LogicalReader<T1>(); parts.Add(cr.ReadAll(nr)); total += nr;
        }
        if (parts.Count == 1) return parts[0];
        var o = new T1[total]; long p = 0; foreach (var a in parts) { a.CopyTo(o, p); p += a.Length; }
        return o;
    }
    public void Dispose() => r.Dispose();

    public static List<KeyValuePair<string, string>> Partitions(string dir)
    {
        var o = new List<KeyValuePair<string, string>>();
        if (!Directory.Exists(dir)) return o;
        foreach (var d in Directory.GetDirectories(dir)) foreach (var h in Directory.GetDirectories(d))
        { var f = Path.Combine(h, "part.parquet"); if (File.Exists(f)) o.Add(new(Path.GetFileName(d) + "/" + Path.GetFileName(h), f)); }
        o.Sort((a, b) => string.CompareOrdinal(a.Key, b.Key));
        return o;
    }
}
