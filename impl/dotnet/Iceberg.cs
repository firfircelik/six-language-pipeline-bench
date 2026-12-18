using System.Diagnostics;
using System.Text.Json;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO.Local;
using ParquetSharp;

namespace DotData;

/** Iceberg stage (contract v1) with EngineeredWood.Iceberg 0.4.0 (managed .NET, experimental, pre-1.0: labelled RISKY) and a Hadoop-style filesystem catalog;
 * data files written by ParquetSharp with Iceberg field ids in the Parquet schema.
 * snapshot 1 = first floor(n/2) rows of gold/pr_features (ordered by id) WITHOUT column draft; add optional boolean draft;
 * snapshot 2 = remaining rows WITH draft. Same flow as impl/python/iceberg.py. */
public static class Iceberg
{
    static readonly (string Name, T Type)[] Cols = {
        ("id", T.I64), ("repo_name", T.STR), ("merged", T.BOOL), ("additions", T.I64), ("deletions", T.I64), ("changed_files", T.I64),
        ("commits", T.I64), ("comments", T.I64), ("review_comments", T.I64), ("hours_open", T.F64), ("hour", T.I32), ("repo_events", T.I64),
        ("is_member", T.BOOL), ("draft", T.BOOL) };

    static IcebergType Ice(T t) => t switch
    {
        T.I64 => new LongType(), T.I32 => new IntegerType(), T.F64 => new DoubleType(), T.STR => new StringType(), T.BOOL => new BooleanType(),
        _ => throw new ArgumentException()
    };

    static Column PCol(int i, int fieldId) => Cols[i].Type switch
    {
        T.I64 => new Column<long?>(Cols[i].Name, LogicalType.None(), fieldId),
        T.I32 => new Column<int?>(Cols[i].Name, LogicalType.None(), fieldId),
        T.F64 => new Column<double?>(Cols[i].Name, LogicalType.None(), fieldId),
        T.STR => new Column<string>(Cols[i].Name, LogicalType.None(), fieldId),
        T.BOOL => new Column<bool?>(Cols[i].Name, LogicalType.None(), fieldId),
        _ => throw new ArgumentException()
    };

    static void WriteData(string path, Dictionary<string, Array> data, int[] order, int from, int to, int ncols)
    {
        var cols = new Column[ncols];
        for (int i = 0; i < ncols; i++) cols[i] = PCol(i, i + 1);
        int n = to - from;
        using var props = new WriterPropertiesBuilder().Compression(Compression.Zstd).Build();
        using (var w = new ParquetFileWriter(path, cols, props))
        {
            using var rg = w.AppendRowGroup();
            for (int i = 0; i < ncols; i++)
            {
                var src = data[Cols[i].Name];
                switch (Cols[i].Type)
                {
                    case T.I64: { var a = (long?[])src; var b = new long?[n]; for (int k = 0; k < n; k++) b[k] = a[order[from + k]]; using var cw = rg.NextColumn().LogicalWriter<long?>(); cw.WriteBatch(b); break; }
                    case T.I32: { var a = (int?[])src; var b = new int?[n]; for (int k = 0; k < n; k++) b[k] = a[order[from + k]]; using var cw = rg.NextColumn().LogicalWriter<int?>(); cw.WriteBatch(b); break; }
                    case T.F64: { var a = (double?[])src; var b = new double?[n]; for (int k = 0; k < n; k++) b[k] = a[order[from + k]]; using var cw = rg.NextColumn().LogicalWriter<double?>(); cw.WriteBatch(b); break; }
                    case T.STR: { var a = (string[])src; var b = new string[n]; for (int k = 0; k < n; k++) b[k] = a[order[from + k]]; using var cw = rg.NextColumn().LogicalWriter<string>(); cw.WriteBatch(b); break; }
                    case T.BOOL: { var a = (bool?[])src; var b = new bool?[n]; for (int k = 0; k < n; k++) b[k] = a[order[from + k]]; using var cw = rg.NextColumn().LogicalWriter<bool?>(); cw.WriteBatch(b); break; }
                }
            }
            rg.Close();
        }
        using (var h = File.OpenHandle(path)) RandomAccess.FlushToDisk(h);
    }

    static DataFile DF(string path, int rows) => new DataFile
    {
        Content = FileContent.Data, FilePath = "file://" + path, FileFormat = FileFormat.Parquet,
        RecordCount = rows, FileSizeInBytes = new FileInfo(path).Length
    };

    public static object Run(string lake, string outDir)
    {
        var t0 = Stopwatch.StartNew();
        string outp = Path.GetFullPath(outDir);
        if (Directory.Exists(outp)) Directory.Delete(outp, true);
        string wh = Path.Combine(outp, "warehouse");
        Directory.CreateDirectory(wh);

        string src = Path.Combine(lake, "gold", "pr_features.parquet");
        var data = new Dictionary<string, Array>();
        int n;
        using (var pf = new PFile(src))
        {
            foreach (var c in Cols)
            {
                data[c.Name] = c.Type switch
                {
                    T.I64 => pf.Col<long?>(c.Name), T.I32 => pf.Col<int?>(c.Name), T.F64 => pf.Col<double?>(c.Name),
                    T.STR => pf.Col<string>(c.Name), _ => pf.Col<bool?>(c.Name)
                };
            }
            n = ((long?[])data["id"]).Length;
        }
        var ids = (long?[])data["id"];
        var order = Enumerable.Range(0, n).ToArray();
        Array.Sort(order, (a, b) => ids[a]!.Value.CompareTo(ids[b]!.Value));
        int half = n / 2;

        var fs = new LocalTableFileSystem(wh, null);
        var cat = new FileSystemCatalog(fs);
        var ns = new Namespace(new[] { "gold" });
        cat.CreateNamespaceAsync(ns, null).GetAwaiter().GetResult();
        var fields = new List<NestedField>();
        for (int i = 0; i < Cols.Length - 1; i++) fields.Add(new NestedField(i + 1, Cols[i].Name, Ice(Cols[i].Type), true, null, null, null));
        var schema = new Schema(0, fields, new List<int>());
        var id = new TableIdentifier(ns, "pr_features");
        var props = new Dictionary<string, string> { ["format-version"] = "2" };
        var tbl = cat.CreateTableAsync(id, schema, PartitionSpec.Unpartitioned, EngineeredWood.Iceberg.SortOrder.Unsorted, Path.Combine(wh, "gold", "pr_features"), props).GetAwaiter().GetResult();
        string loc = tbl.Metadata.Location;
        string locPath = loc.StartsWith("file://") ? loc.Substring(7) : Path.Combine(wh, loc);
        if (!Path.IsPathRooted(locPath)) locPath = Path.Combine(wh, locPath);
        string dataDir = Path.Combine(locPath, "data");
        Directory.CreateDirectory(dataDir);

        var ops = new TableOperations(fs);
        string f1 = Path.Combine(dataDir, "part1.parquet");
        WriteData(f1, data, order, 0, half, Cols.Length - 1);
        var md = ops.AppendFilesAsync(tbl.Metadata, new List<DataFile> { DF(f1, half) }).GetAwaiter().GetResult();
        tbl = cat.UpdateTableAsync(id, md).GetAwaiter().GetResult();
        long snap1 = tbl.Metadata.CurrentSnapshotId!.Value;

        md = new SchemaUpdate(tbl.Metadata).AddColumn("draft", new BooleanType(), false, "added later: schema evolution").Apply();
        tbl = cat.UpdateTableAsync(id, md).GetAwaiter().GetResult();

        string f2 = Path.Combine(dataDir, "part2.parquet");
        WriteData(f2, data, order, half, n, Cols.Length);
        md = ops.AppendFilesAsync(tbl.Metadata, new List<DataFile> { DF(f2, n - half) }).GetAwaiter().GetResult();
        tbl = cat.UpdateTableAsync(id, md).GetAwaiter().GetResult();

        AvroFix.FixDir(Path.Combine(locPath, "metadata"));

        // latest metadata file written by the catalog
        string metaDir = Path.Combine(locPath, "metadata");
        var metas = Directory.GetFiles(metaDir, "*.metadata.json").OrderBy(p => p, StringComparer.Ordinal).ToArray();
        string latest = metas.Length > 0 ? metas[^1] : null;
        string hint = Path.Combine(metaDir, "version-hint.text");
        if (File.Exists(hint))
        {
            string v = File.ReadAllText(hint).Trim();
            var cand = metas.Where(p => Path.GetFileName(p).StartsWith(v + "-") || Path.GetFileName(p).StartsWith("v" + v + ".")).ToArray();
            if (cand.Length > 0) latest = cand[^1];
        }
        var res = new Dictionary<string, object>
        {
            ["stage"] = "iceberg", ["ok"] = true, ["rows_source"] = n, ["snapshot1_rows"] = half, ["snapshot2_rows"] = n - half,
            ["snapshot1_id"] = snap1, ["snapshots"] = tbl.Metadata.Snapshots.Count, ["format_version"] = tbl.Metadata.FormatVersion,
            ["metadata_location"] = latest, ["metadata_candidates"] = metas.Select(Path.GetFileName).ToArray(),
            ["engine"] = "EngineeredWood.Iceberg 0.4.0 (filesystem catalog) + ParquetSharp 26.0.0", ["seconds"] = t0.Elapsed.TotalSeconds
        };
        File.WriteAllText(Path.Combine(outp, "_result.json"), JsonSerializer.Serialize(res, new JsonSerializerOptions { WriteIndented = true }));
        return new Dictionary<string, object> { ["stage"] = "iceberg", ["ok"] = true, ["seconds"] = t0.Elapsed.TotalSeconds };
    }
}
