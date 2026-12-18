using System.Text;
using System.Text.Json.Nodes;

namespace DotData;

/** EngineeredWood.Iceberg 0.4.0 writes manifest and manifest-list Avro files whose writer schema has no
 * "field-id" attributes and no "avro.codec" entry. PyIceberg (the reference reader) requires field ids and
 * treats a missing codec as gzip. This rewrites only the Avro file header: Iceberg field ids are added by
 * field name (manifest entries have their own ids for sequence_number and content) and avro.codec=null is
 * added. Data blocks are copied byte for byte. The manifest_length recorded in manifest lists keeps the
 * length written by EngineeredWood; the reference reader does not use it. */
public static class AvroFix
{
    static readonly Dictionary<string, int> Ids = new()
    {
        ["manifest_path"] = 500, ["manifest_length"] = 501, ["partition_spec_id"] = 502, ["sequence_number"] = 515, ["min_sequence_number"] = 516,
        ["added_snapshot_id"] = 503, ["added_data_files_count"] = 504, ["existing_data_files_count"] = 505, ["deleted_data_files_count"] = 506,
        ["added_rows_count"] = 512, ["existing_rows_count"] = 513, ["deleted_rows_count"] = 514, ["partitions"] = 507, ["key_metadata"] = 519,
        ["contains_null"] = 509, ["contains_nan"] = 518, ["lower_bound"] = 510, ["upper_bound"] = 511,
        ["status"] = 0, ["snapshot_id"] = 1, ["file_sequence_number"] = 4, ["data_file"] = 2, ["content"] = 517,
        ["file_path"] = 100, ["file_format"] = 101, ["partition"] = 102, ["record_count"] = 103, ["file_size_in_bytes"] = 104,
        ["column_sizes"] = 108, ["value_counts"] = 109, ["null_value_counts"] = 110, ["split_offsets"] = 132, ["sort_order_id"] = 140,
    };
    static readonly Dictionary<string, int> ManifestIds = new() { ["sequence_number"] = 3, ["content"] = 134 };
    static readonly Dictionary<string, (int, int)> MapIds = new() { ["column_sizes"] = (117, 118), ["value_counts"] = (119, 120), ["null_value_counts"] = (121, 122) };

    static JsonNode Annotate(JsonNode t, string parent, string fname, bool inManifest)
    {
        if (t is JsonArray arr)
        {
            for (int i = 0; i < arr.Count; i++) { var c = arr[i]; arr[i] = null; arr[i] = Annotate(c, parent, fname, inManifest); }
            return arr;
        }
        if (t is JsonObject o)
        {
            string type = o["type"] is JsonValue tv && tv.TryGetValue<string>(out var ts) ? ts : null;
            if (type == "record")
            {
                string name = o["name"]?.GetValue<string>();
                bool inm = inManifest || name == "manifest_entry";
                foreach (var f in o["fields"].AsArray())
                {
                    var fo = f.AsObject();
                    string fn = fo["name"].GetValue<string>();
                    var ft = fo["type"]; fo["type"] = null; fo["type"] = Annotate(ft, name, fn, inm);
                    int? fid = null;
                    if (fn == "key" || fn == "value") { if (parent != null && MapIds.TryGetValue(parent, out var m)) fid = fn == "key" ? m.Item1 : m.Item2; }
                    else if (inm && ManifestIds.TryGetValue(fn, out var mi)) fid = mi;
                    else if (Ids.TryGetValue(fn, out var gi)) fid = gi;
                    if (fid.HasValue) fo["field-id"] = fid.Value;
                }
            }
            else if (type == "array")
            {
                var it = o["items"]; o["items"] = null; o["items"] = Annotate(it, fname, null, inManifest);
                if (fname != null && MapIds.ContainsKey(fname)) o["logicalType"] = "map";
                else if (fname == "split_offsets") o["element-id"] = 133;
                else if (fname == "partitions") o["element-id"] = 508;
            }
        }
        return t;
    }

    static long ReadLong(byte[] b, ref int i)
    {
        int sh = 0; ulong n = 0;
        while (true) { byte c = b[i++]; n |= (ulong)(c & 0x7f) << sh; if (c < 0x80) break; sh += 7; }
        return (long)(n >> 1) ^ -(long)(n & 1);
    }
    static void WriteLong(Stream s, long v)
    {
        ulong z = (ulong)((v << 1) ^ (v >> 63));
        while (true) { byte b = (byte)(z & 0x7f); z >>= 7; if (z != 0) s.WriteByte((byte)(b | 0x80)); else { s.WriteByte(b); return; } }
    }
    static void WriteBytes(Stream s, byte[] x) { WriteLong(s, x.Length); s.Write(x); }

    public static void FixFile(string path)
    {
        var b = File.ReadAllBytes(path);
        if (b.Length < 4 || b[0] != 'O' || b[1] != 'b' || b[2] != 'j' || b[3] != 1) throw new InvalidDataException("not an Avro file: " + path);
        int i = 4; var meta = new List<(byte[] k, byte[] v)>();
        while (true)
        {
            long cnt = ReadLong(b, ref i);
            if (cnt == 0) break;
            if (cnt < 0) { cnt = -cnt; ReadLong(b, ref i); }
            for (long k = 0; k < cnt; k++)
            {
                int kl = (int)ReadLong(b, ref i); var key = b[i..(i + kl)]; i += kl;
                int vl = (int)ReadLong(b, ref i); var val = b[i..(i + vl)]; i += vl;
                meta.Add((key, val));
            }
        }
        for (int j = 0; j < meta.Count; j++)
        {
            if (Encoding.UTF8.GetString(meta[j].k) != "avro.schema") continue;
            if (Encoding.UTF8.GetString(meta[j].v).Contains("\"field-id\"")) continue;
            var node = Annotate(JsonNode.Parse(meta[j].v), null, null, false);
            meta[j] = (meta[j].k, Encoding.UTF8.GetBytes(node.ToJsonString()));
        }
        if (!meta.Any(m => Encoding.UTF8.GetString(m.k) == "avro.codec")) meta.Add((Encoding.UTF8.GetBytes("avro.codec"), Encoding.UTF8.GetBytes("null")));
        string tmp = path + ".tmp";
        using (var s = File.Create(tmp))
        {
            s.Write(new byte[] { (byte)'O', (byte)'b', (byte)'j', 1 });
            WriteLong(s, meta.Count);
            foreach (var (k, v) in meta) { WriteBytes(s, k); WriteBytes(s, v); }
            WriteLong(s, 0);
            s.Write(b, i, b.Length - i);
        }
        using (var h = File.OpenHandle(tmp)) RandomAccess.FlushToDisk(h);
        File.Move(tmp, path, true);
    }

    public static void FixDir(string metaDir)
    {
        foreach (var f in Directory.GetFiles(metaDir, "*.avro").OrderBy(x => x, StringComparer.Ordinal)) FixFile(f);
    }
}
