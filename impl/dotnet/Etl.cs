using System.Buffers.Binary;
using System.Globalization;
using System.IO.Compression;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace DotData;

/** ETL stage: gz NDJSON -> bronze/silver Parquet per hour (parallel across hour files), sequential commit (DQ, drift, state), then gold.
 *  Semantics: SEMANTICS.md section 2. JSON: System.Text.Json Utf8JsonReader over the raw line bytes, payload kept verbatim from token byte offsets. */
public static class Etl
{
    public const int TOPKEY_SAMPLE = 2000;
    public const long HOUR_US = 3_600_000_000L;
    public const long NULL_TS = long.MinValue;
    public static readonly JsonSerializerOptions OPT = new() { WriteIndented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
    static readonly Col[] BRONZE = Sink.Cols("id", T.I64, "type", T.STR, "created_at", T.TS, "actor_id", T.I64, "actor_login", T.STR, "repo_id", T.I64,
        "repo_name", T.STR, "org_login", T.STR, "public", T.BOOL, "payload", T.STR);
    static readonly Col[] SILVER = Sink.Cols("id", T.I64, "type", T.STR, "created_at", T.TS, "actor_login", T.STR, "repo_name", T.STR, "org_login", T.STR, "action", T.STR);
    static readonly Col[] PR = Sink.Cols("id", T.I64, "created_at", T.TS, "repo_name", T.STR, "action", T.STR, "number", T.I64, "merged", T.BOOL, "additions", T.I64,
        "deletions", T.I64, "changed_files", T.I64, "commits", T.I64, "comments", T.I64, "review_comments", T.I64, "pr_created_at", T.TS, "pr_closed_at", T.TS,
        "draft", T.BOOL, "author_association", T.STR);
    static readonly Regex NAME = new(@"^(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$", RegexOptions.Compiled);

    public sealed class LongSet
    {
        long[] t = new long[1 << 16]; bool[] u = new bool[1 << 16]; int n;
        public bool Add(long k)
        {
            if (n * 2 >= t.Length) Grow();
            ulong h = (ulong)k * 0x9E3779B97F4A7C15UL; int m = t.Length - 1, i = (int)((h ^ (h >> 32)) & (uint)m);
            while (u[i]) { if (t[i] == k) return false; i = (i + 1) & m; }
            u[i] = true; t[i] = k; n++; return true;
        }
        void Grow()
        {
            var ot = t; var ou = u; t = new long[ot.Length * 2]; u = new bool[ot.Length * 2]; n = 0;
            for (int i = 0; i < ot.Length; i++) if (ou[i]) Add(ot[i]);
        }
    }

    /** strict UTF-8 (RFC 3629): rejects overlongs, surrogates, > U+10FFFF, truncated sequences */
    static bool ValidUtf8(byte[] b, int s, int e)
    {
        int i = s;
        while (i < e)
        {
            int c0 = b[i];
            if (c0 < 0x80) { i++; continue; }
            if (c0 >= 0xC2 && c0 <= 0xDF) { if (i + 1 >= e || (b[i + 1] & 0xC0) != 0x80) return false; i += 2; }
            else if (c0 >= 0xE0 && c0 <= 0xEF)
            {
                if (i + 2 >= e) return false;
                int c1 = b[i + 1], c2 = b[i + 2];
                if ((c1 & 0xC0) != 0x80 || (c2 & 0xC0) != 0x80) return false;
                if (c0 == 0xE0 && c1 < 0xA0) return false;
                if (c0 == 0xED && c1 >= 0xA0) return false;
                i += 3;
            }
            else if (c0 >= 0xF0 && c0 <= 0xF4)
            {
                if (i + 3 >= e) return false;
                int c1 = b[i + 1], c2 = b[i + 2], c3 = b[i + 3];
                if ((c1 & 0xC0) != 0x80 || (c2 & 0xC0) != 0x80 || (c3 & 0xC0) != 0x80) return false;
                if (c0 == 0xF0 && c1 < 0x90) return false;
                if (c0 == 0xF4 && c1 >= 0x90) return false;
                i += 4;
            }
            else return false;
        }
        return true;
    }

    static bool Leap(int y) => (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    static long DaysFromCivil(int y, int m, int d)
    {
        y -= m <= 2 ? 1 : 0;
        int era = (int)Math.Floor(y / 400.0);
        int yoe = y - era * 400;
        int doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
        int doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        return (long)era * 146097 + doe - 719468;
    }
    static int Dig(string s, int at, int len)
    {
        int v = 0;
        for (int i = 0; i < len; i++) { char c = s[at + i]; if (c < '0' || c > '9') return -1; v = v * 10 + (c - '0'); }
        return v;
    }
    /** RFC 3339 with offset -> UTC microseconds, NULL_TS when not parseable (same rules as the Java/Rust rows) */
    public static long ToUs(string s)
    {
        int n = s.Length;
        if (n < 20) return NULL_TS;
        int y = Dig(s, 0, 4), mo = Dig(s, 5, 2), d = Dig(s, 8, 2), h = Dig(s, 11, 2), mi = Dig(s, 14, 2), se = Dig(s, 17, 2);
        if (y < 0 || mo < 0 || d < 0 || h < 0 || mi < 0 || se < 0) return NULL_TS;
        char tc = s[10];
        if (tc != 'T' && tc != 't' && tc != ' ') return NULL_TS;
        if (mo < 1 || mo > 12 || d < 1 || h > 23 || mi > 59 || se > 59) return NULL_TS;
        int dim = mo == 2 ? (Leap(y) ? 29 : 28) : (mo == 4 || mo == 6 || mo == 9 || mo == 11 ? 30 : 31);
        if (d > dim) return NULL_TS;
        int p = 19; long frac = 0;
        if (s[p] == '.')
        {
            int q = p + 1, k = 0;
            while (q < n && s[q] >= '0' && s[q] <= '9') { if (k < 6) frac = frac * 10 + (s[q] - '0'); k++; q++; }
            if (k == 0) return NULL_TS;
            for (int z = Math.Min(k, 6); z < 6; z++) frac *= 10;
            p = q;
        }
        if (p >= n) return NULL_TS;
        long off; char zc = s[p];
        if ((zc == 'Z' || zc == 'z') && p == n - 1) off = 0;
        else if ((zc == '+' || zc == '-') && p + 6 == n && s[p + 3] == ':')
        {
            int oh = Dig(s, p + 1, 2), om = Dig(s, p + 4, 2);
            if (oh < 0 || om < 0 || oh > 23 || om > 59) return NULL_TS;
            off = (zc == '-' ? -1 : 1) * (oh * 3600L + om * 60L);
        }
        else return NULL_TS;
        long days = DaysFromCivil(y, mo, d);
        return ((days * 86400L + h * 3600L + mi * 60L + se - off) * 1_000_000L) + frac;
    }
    public static string FmtUs(long us)
    {
        long sec = Math.DivRem(us, 1_000_000L, out long r); if (r < 0) sec--;
        return new DateTime(DateTime.UnixEpoch.Ticks + sec * TimeSpan.TicksPerSecond, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
    }

    static bool Truthy(object v) => v switch
    {
        null => false, bool b => b, string s => s.Length > 0, long l => l != 0, BigInteger bi => !bi.IsZero, double d => d != 0.0,
        Dictionary<string, object> m => m.Count > 0, List<object> l => l.Count > 0, _ => true
    };
    static long? AsInt(object v) => v is long l ? l : null;
    static bool? AsBool(object v) => v is bool b ? b : null;
    static string AsStr(object v) => v as string;
    static string GetStr(Dictionary<string, object> m, string k, string dflt) { if (m == null || !m.TryGetValue(k, out var v)) return dflt; return AsStr(v); }
    static long? GetI64(Dictionary<string, object> m, string k, long? dflt) { if (m == null || !m.TryGetValue(k, out var v)) return dflt; return AsInt(v); }
    static Dictionary<string, object> Obj(object v) => v as Dictionary<string, object>;

    static readonly object TRUE = true, FALSE = false;
    static object ReadVal(ref Utf8JsonReader rd)
    {
        switch (rd.TokenType)
        {
            case JsonTokenType.Null: return null;
            case JsonTokenType.True: return TRUE;
            case JsonTokenType.False: return FALSE;
            case JsonTokenType.String: return rd.GetString();
            case JsonTokenType.Number:
            {
                var sp = rd.ValueSpan; bool isInt = true;
                foreach (var c in sp) if (c == (byte)'.' || c == (byte)'e' || c == (byte)'E') { isInt = false; break; }
                if (isInt) { if (rd.TryGetInt64(out long l)) return l; return BigInteger.Parse(Encoding.ASCII.GetString(sp), CultureInfo.InvariantCulture); }
                if (rd.TryGetDouble(out double dv)) return dv;
                return double.Parse(Encoding.ASCII.GetString(sp), CultureInfo.InvariantCulture);
            }
            case JsonTokenType.StartObject:
            {
                var m = new Dictionary<string, object>();
                while (rd.Read() && rd.TokenType == JsonTokenType.PropertyName) { string k = rd.GetString(); rd.Read(); m[k] = ReadVal(ref rd); }
                return m;
            }
            case JsonTokenType.StartArray:
            {
                var l = new List<object>();
                while (rd.Read() && rd.TokenType != JsonTokenType.EndArray) l.Add(ReadVal(ref rd));
                return l;
            }
            default: throw new FormatException("unexpected token " + rd.TokenType);
        }
    }
    public static string Quote(string s)
    {
        var sb = new StringBuilder(s.Length + 2).Append('"');
        foreach (char c in s)
        {
            switch (c)
            {
                case '"': sb.Append("\\\""); break;
                case '\\': sb.Append("\\\\"); break;
                case '\n': sb.Append("\\n"); break;
                case '\r': sb.Append("\\r"); break;
                case '\t': sb.Append("\\t"); break;
                default: if (c < 0x20) sb.Append("\\u").Append(((int)c).ToString("x4")); else sb.Append(c); break;
            }
        }
        return sb.Append('"').ToString();
    }

    sealed class Ev
    {
        public object Id, Type, CreatedAt, Actor, Repo, Org, Pub, PAction, PNumber;
        public bool HasPayload, PFalsy, PObj; public string PRaw;
        public readonly List<string> PrKeys = new(); public readonly object[] Pr = new object[11]; public readonly List<string> Keys = new();
        public void Reset()
        {
            Id = Type = CreatedAt = Actor = Repo = Org = Pub = null; HasPayload = false; PFalsy = true; PObj = false; PRaw = null; PAction = PNumber = null;
            PrKeys.Clear(); Array.Clear(Pr); Keys.Clear();
        }
    }
    static int PrSlot(ref Utf8JsonReader rd)
    {
        if (rd.ValueTextEquals("merged"u8)) return 0; if (rd.ValueTextEquals("additions"u8)) return 1; if (rd.ValueTextEquals("deletions"u8)) return 2;
        if (rd.ValueTextEquals("changed_files"u8)) return 3; if (rd.ValueTextEquals("commits"u8)) return 4; if (rd.ValueTextEquals("comments"u8)) return 5;
        if (rd.ValueTextEquals("review_comments"u8)) return 6; if (rd.ValueTextEquals("created_at"u8)) return 7; if (rd.ValueTextEquals("closed_at"u8)) return 8;
        if (rd.ValueTextEquals("draft"u8)) return 9; if (rd.ValueTextEquals("author_association"u8)) return 10;
        return -1;
    }
    // ---------- JsonDocument variant (parser swap, 2026-12-17) ----------
    static object NodeVal(JsonElement n)
    {
        switch (n.ValueKind)
        {
            case JsonValueKind.Null: case JsonValueKind.Undefined: return null;
            case JsonValueKind.True: return TRUE;
            case JsonValueKind.False: return FALSE;
            case JsonValueKind.String: return n.GetString();
            case JsonValueKind.Number:
            {
                string sp = n.GetRawText(); bool isInt = true;
                foreach (var c in sp) if (c == '.' || c == 'e' || c == 'E') { isInt = false; break; }
                if (isInt) { if (n.TryGetInt64(out long l)) return l; return BigInteger.Parse(sp, CultureInfo.InvariantCulture); }
                if (n.TryGetDouble(out double dv)) return dv;
                return double.Parse(sp, CultureInfo.InvariantCulture);
            }
            case JsonValueKind.Object:
            {
                var m = new Dictionary<string, object>();
                foreach (var p in n.EnumerateObject()) m[p.Name] = NodeVal(p.Value);
                return m;
            }
            case JsonValueKind.Array:
            {
                var l = new List<object>();
                foreach (var c in n.EnumerateArray()) l.Add(NodeVal(c));
                return l;
            }
            default: throw new FormatException("unexpected");
        }
    }
    static int PrSlotName(string k) => k switch { "merged" => 0, "additions" => 1, "deletions" => 2, "changed_files" => 3, "commits" => 4, "comments" => 5,
        "review_comments" => 6, "created_at" => 7, "closed_at" => 8, "draft" => 9, "author_association" => 10, _ => -1 };

    static void ParseDoc(ReadOnlySpan<byte> b, Ev ev, bool wantKeys)
    {
        using var doc = JsonDocument.Parse(b.ToArray(), new JsonDocumentOptions { MaxDepth = 1000 });
        var root = doc.RootElement;
        if (root.ValueKind != JsonValueKind.Object) throw new FormatException("not an object");
        // trailing content: JsonDocument.Parse rejects trailing non-whitespace content
        foreach (var p in root.EnumerateObject())
        {
            string k = p.Name;
            if (wantKeys) ev.Keys.Add(k);
            switch (k)
            {
                case "id": ev.Id = NodeVal(p.Value); break;
                case "type": ev.Type = NodeVal(p.Value); break;
                case "created_at": ev.CreatedAt = NodeVal(p.Value); break;
                case "actor": ev.Actor = NodeVal(p.Value); break;
                case "repo": ev.Repo = NodeVal(p.Value); break;
                case "org": ev.Org = NodeVal(p.Value); break;
                case "public": ev.Pub = NodeVal(p.Value); break;
                case "payload": PayloadDoc(p.Value, ev, b); break;
            }
        }
    }
    static void PayloadDoc(JsonElement v, Ev ev, ReadOnlySpan<byte> b)
    {
        ev.HasPayload = true; ev.PAction = ev.PNumber = null; ev.PrKeys.Clear(); Array.Clear(ev.Pr); ev.PObj = false;
        switch (v.ValueKind)
        {
            case JsonValueKind.Object:
            {
                ev.PObj = true; bool any = false;
                foreach (var p in v.EnumerateObject())
                {
                    any = true;
                    if (p.Name == "action") ev.PAction = NodeVal(p.Value);
                    else if (p.Name == "number") ev.PNumber = NodeVal(p.Value);
                    else if (p.Name == "pull_request")
                    {
                        ev.PrKeys.Clear(); Array.Clear(ev.Pr);
                        if (p.Value.ValueKind == JsonValueKind.Object)
                            foreach (var q in p.Value.EnumerateObject()) { ev.PrKeys.Add(q.Name); int slot = PrSlotName(q.Name); if (slot >= 0) ev.Pr[slot] = NodeVal(q.Value); }
                    }
                }
                ev.PFalsy = !any; ev.PRaw = RawPayloadSlice(b);
                break;
            }
            case JsonValueKind.Array:
            {
                bool any = false; foreach (var c in v.EnumerateArray()) { any = true; break; }
                ev.PFalsy = !any; ev.PRaw = RawPayloadSlice(b);
                break;
            }
            case JsonValueKind.String: { string t = v.GetString(); ev.PRaw = Quote(t); ev.PFalsy = t.Length == 0; break; }
            case JsonValueKind.Number: { string t = v.GetRawText(); ev.PRaw = t; ev.PFalsy = double.Parse(t, CultureInfo.InvariantCulture) == 0.0; break; }
            case JsonValueKind.True: ev.PRaw = "true"; ev.PFalsy = false; break;
            case JsonValueKind.False: ev.PRaw = "false"; ev.PFalsy = true; break;
            default: ev.PRaw = "null"; ev.PFalsy = true; break;
        }
    }
    /** verbatim source text of the top-level "payload" value; offsets located with Utf8JsonReader (same offsets the reader variant uses) */
    static string RawPayloadSlice(ReadOnlySpan<byte> b)
    {
        var rd = new Utf8JsonReader(b, new JsonReaderOptions { MaxDepth = 1000 });
        rd.Read();
        while (rd.Read() && rd.TokenType == JsonTokenType.PropertyName)
        {
            bool isP = rd.ValueTextEquals("payload"u8);
            rd.Read();
            if (isP)
            {
                long s = rd.TokenStartIndex;
                rd.Skip();
                long e = rd.BytesConsumed;
                return Encoding.UTF8.GetString(b.Slice((int)s, (int)(e - s)));
            }
            rd.Skip();
        }
        throw new FormatException("payload not found");
    }

    /** parse one NDJSON line (the slice b starts at the line start; payload offsets are relative to it); throws when not a single valid JSON object */
    static void Parse(ReadOnlySpan<byte> b, Ev ev, bool wantKeys)
    {
        var rd = new Utf8JsonReader(b, new JsonReaderOptions { MaxDepth = 1000 });
        if (!rd.Read() || rd.TokenType != JsonTokenType.StartObject) throw new FormatException("not an object");
        while (rd.Read())
        {
            if (rd.TokenType == JsonTokenType.EndObject) break;
            if (wantKeys) ev.Keys.Add(rd.GetString());
            int kind = rd.ValueTextEquals("id"u8) ? 1 : rd.ValueTextEquals("type"u8) ? 2 : rd.ValueTextEquals("created_at"u8) ? 3 : rd.ValueTextEquals("actor"u8) ? 4
                : rd.ValueTextEquals("repo"u8) ? 5 : rd.ValueTextEquals("org"u8) ? 6 : rd.ValueTextEquals("public"u8) ? 7 : rd.ValueTextEquals("payload"u8) ? 8 : 0;
            rd.Read();
            switch (kind)
            {
                case 1: ev.Id = ReadVal(ref rd); break; case 2: ev.Type = ReadVal(ref rd); break; case 3: ev.CreatedAt = ReadVal(ref rd); break;
                case 4: ev.Actor = ReadVal(ref rd); break; case 5: ev.Repo = ReadVal(ref rd); break; case 6: ev.Org = ReadVal(ref rd); break;
                case 7: ev.Pub = ReadVal(ref rd); break; case 8: ReadPayload(ref rd, ev, b); break;
                default: rd.Skip(); break;
            }
        }
        if (rd.Read()) throw new FormatException("trailing content");
    }
    static void ReadPayload(ref Utf8JsonReader rd, Ev ev, ReadOnlySpan<byte> b)
    {
        long s = rd.TokenStartIndex;
        ev.HasPayload = true; ev.PAction = ev.PNumber = null; ev.PrKeys.Clear(); Array.Clear(ev.Pr); ev.PObj = false;
        switch (rd.TokenType)
        {
            case JsonTokenType.StartObject:
            {
                bool any = false;
                while (rd.Read() && rd.TokenType == JsonTokenType.PropertyName)
                {
                    any = true;
                    int kind = rd.ValueTextEquals("action"u8) ? 1 : rd.ValueTextEquals("number"u8) ? 2 : rd.ValueTextEquals("pull_request"u8) ? 3 : 0;
                    rd.Read();
                    switch (kind) { case 1: ev.PAction = ReadVal(ref rd); break; case 2: ev.PNumber = ReadVal(ref rd); break; case 3: ReadPr(ref rd, ev); break; default: rd.Skip(); break; }
                }
                long e = rd.BytesConsumed;
                ev.PRaw = Encoding.UTF8.GetString(b.Slice((int)s, (int)(e - s))); ev.PFalsy = !any; ev.PObj = true;
                break;
            }
            case JsonTokenType.StartArray:
            {
                bool any = false;
                while (rd.Read() && rd.TokenType != JsonTokenType.EndArray) { any = true; rd.Skip(); }
                long e = rd.BytesConsumed;
                ev.PRaw = Encoding.UTF8.GetString(b.Slice((int)s, (int)(e - s))); ev.PFalsy = !any;
                break;
            }
            case JsonTokenType.String: { string t = rd.GetString(); ev.PRaw = Quote(t); ev.PFalsy = t.Length == 0; break; }
            case JsonTokenType.Number: { string t = Encoding.ASCII.GetString(rd.ValueSpan); ev.PRaw = t; ev.PFalsy = double.Parse(t, CultureInfo.InvariantCulture) == 0.0; break; }
            case JsonTokenType.True: ev.PRaw = "true"; ev.PFalsy = false; break;
            case JsonTokenType.False: ev.PRaw = "false"; ev.PFalsy = true; break;
            default: ev.PRaw = "null"; ev.PFalsy = true; break;
        }
    }
    static void ReadPr(ref Utf8JsonReader rd, Ev ev)
    {
        ev.PrKeys.Clear(); Array.Clear(ev.Pr);
        if (rd.TokenType != JsonTokenType.StartObject) { rd.Skip(); return; }
        while (rd.Read() && rd.TokenType == JsonTokenType.PropertyName)
        {
            ev.PrKeys.Add(rd.GetString()); int slot = PrSlot(ref rd); rd.Read();
            if (slot >= 0) ev.Pr[slot] = ReadVal(ref rd); else rd.Skip();
        }
    }

    sealed class Lines : IDisposable
    {
        readonly Stream input; public byte[] Buf = new byte[1 << 20]; int pos, lim, scan; bool eof; public int S, E;
        public Lines(Stream s) { input = s; }
        public bool Next()
        {
            while (true)
            {
                int k = scan < lim ? new ReadOnlySpan<byte>(Buf, scan, lim - scan).IndexOf((byte)'\n') : -1;
                if (k >= 0) { S = pos; E = scan + k; pos = E + 1; scan = pos; return true; }
                scan = lim;
                if (eof) { if (pos < lim) { S = pos; E = lim; pos = scan = lim; return true; } return false; }
                if (pos > 0) { Buffer.BlockCopy(Buf, pos, Buf, 0, lim - pos); lim -= pos; scan -= pos; pos = 0; }
                if (lim == Buf.Length) Array.Resize(ref Buf, Buf.Length * 2);
                int n = input.Read(Buf, lim, Buf.Length - lim);
                if (n <= 0) eof = true; else lim += n;
            }
        }
        public void Dispose() => input.Dispose();
    }

    public static string Sha256(string p)
    {
        using var f = new FileStream(p, FileMode.Open, FileAccess.Read, FileShare.Read, 1 << 20, FileOptions.SequentialScan);
        return Convert.ToHexStringLower(SHA256.HashData(f));
    }
    static (long day, int hour)? ParseName(string p)
    {
        var m = NAME.Match(Path.GetFileName(p));
        if (!m.Success) return null;
        int h = int.Parse(m.Groups[2].Value);
        if (h > 23) return null;
        if (!DateOnly.TryParseExact(m.Groups[1].Value, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var d)) return null;
        return (d.DayNumber - 719162L, h);
    }
    static void Inc(SortedDictionary<string, long> m, string k) { m.TryGetValue(k, out long v); m[k] = v + 1; }

    static readonly ThreadLocal<StageAcc> STAGES = new(() => new StageAcc());
    sealed class HourResult
    {
        public Dictionary<string, object> Rep = new(); public long StartUs; public string Key, File, Sha;
        public StageAcc Stages;
        public long LinesIn, RowsOk, Quar, EmptyAr, PrClosed, PrMissing; public SortedSet<string> PrKeys;
    }

    static HourResult ProcessHour(string path, string lake)
    {
        long t0 = System.Diagnostics.Stopwatch.GetTimestamp();
        var nm = ParseName(path) ?? throw new IOException("bad file name " + path);
        string fn = Path.GetFileName(path);
        var mm = NAME.Match(fn);
        string key = "dt=" + mm.Groups[1].Value + "/hour=" + nm.hour.ToString("00");
        long lo = (nm.day * 86400L + nm.hour * 3600L) * 1_000_000L, hi = lo + HOUR_US;
        string qpath = Path.Combine(lake, "quarantine", key, "rejects.jsonl");
        Directory.CreateDirectory(Path.GetDirectoryName(qpath));
        string qtmp = qpath + ".tmp";
        long linesIn = 0, rowsOk = 0, dup = 0, emptyAr = 0, orgNull = 0, prEvents = 0, prClosed = 0, prMissing = 0;
        var quarantined = new SortedDictionary<string, long>(StringComparer.Ordinal); var typeCounts = new SortedDictionary<string, long>(StringComparer.Ordinal);
        var topKeys = new SortedSet<string>(StringComparer.Ordinal); var prKeys = new SortedSet<string>(StringComparer.Ordinal);
        var seen = new LongSet(); var ev = new Ev();
        using (var bronze = new Sink(Path.Combine(lake, "bronze/events", key, "part.parquet"), BRONZE))
        using (var silver = new Sink(Path.Combine(lake, "silver/events", key, "part.parquet"), SILVER))
        using (var prs = new Sink(Path.Combine(lake, "silver/pull_requests", key, "part.parquet"), PR))
        using (var qraw = new FileStream(qtmp, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 16))
        using (var rd = new Lines(new GZipStream(new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1 << 16, FileOptions.SequentialScan), CompressionMode.Decompress)))
        {
            var ST = new StageAcc();
            StageTime.WriteS = 0;
            double clk = StageTime.Now();
            bool done = false;
            while (!done)
            {
                var chunk = new List<byte[]>();
                int csize = 0;
                while (csize < (1 << 20))
                {
                    if (!rd.Next()) { done = true; break; }
                    chunk.Add(rd.Buf[rd.S..rd.E]);
                    csize += rd.E - rd.S + 1;
                }
                double now = StageTime.Now(); ST.Read += now - clk; clk = now;
                var parsed = new List<(byte[] line, long no, Ev pev, bool ok)>(chunk.Count);
                foreach (var ln_ in chunk)
                {
                    int s = 0, e = ln_.Length;
                    if (e == s) continue;
                    linesIn++;
                    byte[] b = ln_; int r = s;
                    while (r < e && (b[r] == ' ' || b[r] == '\t' || b[r] == '\r' || b[r] == '\n')) r++;
                    if (r >= e) { parsed.Add((ln_, linesIn, null, false)); continue; }
                    var pev = new Ev();
                    bool ok = b[r] == '{' && ValidUtf8(b, s, e);
                    if (ok)
                    {
                        try { if (StageTime.Doc) ParseDoc(new ReadOnlySpan<byte>(b, s, e - s), pev, linesIn <= TOPKEY_SAMPLE); else Parse(new ReadOnlySpan<byte>(b, s, e - s), pev, linesIn <= TOPKEY_SAMPLE); }
                        catch (Exception ex) when (ex is JsonException || ex is FormatException || ex is InvalidOperationException || ex is ArgumentException || ex is OverflowException) { ok = false; }
                    }
                    parsed.Add((ln_, linesIn, ok ? pev : null, ok));
                }
                now = StageTime.Now(); ST.Parse += now - clk; clk = now;
                double wbefore = StageTime.WriteS;
                foreach (var it in parsed)
                {
                    byte[] ln_ = it.line; long lnNo = it.no;
                    int s = 0, e = ln_.Length;
                    byte[] b = ln_;
                    if (!it.ok) { Quarantine(qraw, quarantined, "malformed_json", lnNo, b, s, e, null); continue; }
                    ev = it.pev;
                if (lnNo <= TOPKEY_SAMPLE) foreach (var k in ev.Keys) topKeys.Add(k);
                long? eid = IdOf(ev.Id);
                string etype = ev.Type is string t && t.Length > 0 ? t : null;
                if (eid == null || etype == null || !Truthy(ev.CreatedAt)) { Quarantine(qraw, quarantined, "missing_required", lnNo, b, s, e, Qid(ev.Id)); continue; }
                long ts = ev.CreatedAt is string cs ? ToUs(cs) : NULL_TS;
                if (ts == NULL_TS) { Quarantine(qraw, quarantined, "bad_timestamp", lnNo, b, s, e, Qid(ev.Id)); continue; }
                if (ts < lo || ts >= hi) { Quarantine(qraw, quarantined, "out_of_window", lnNo, b, s, e, Qid(ev.Id)); continue; }
                if (!seen.Add(eid.Value)) { dup++; continue; }
                rowsOk++; Inc(typeCounts, etype);
                var actor = Obj(ev.Actor); var repo = Obj(ev.Repo); var org = Obj(ev.Org);
                string alogin = GetStr(actor, "login", ""), rname = GetStr(repo, "name", "");
                if (actor == null || !actor.TryGetValue("login", out var lv) || !Truthy(lv) || repo == null || !repo.TryGetValue("name", out var nv) || !Truthy(nv)) emptyAr++;
                string orgLogin = org != null ? GetStr(org, "login", "") : null;
                if (orgLogin == null) orgNull++;
                bool pub = Truthy(ev.Pub);
                string praw = ev.HasPayload && !ev.PFalsy ? ev.PRaw : "{}";
                bronze.I64(0, eid); bronze.Str(1, etype); bronze.Ts(2, ts); bronze.I64(3, GetI64(actor, "id", 0L)); bronze.Str(4, alogin);
                bronze.I64(5, GetI64(repo, "id", 0L)); bronze.Str(6, rname); bronze.Str(7, orgLogin); bronze.Bool(8, pub); bronze.Str(9, praw);
                bronze.End();
                string action = etype != "PushEvent" && ev.PObj ? AsStr(ev.PAction) : null;
                if (etype == "PullRequestEvent")
                {
                    prEvents++;
                    foreach (var k in ev.PrKeys) prKeys.Add(k);
                    var p = ev.Pr; bool? merged = AsBool(p[0]); long? add = AsInt(p[1]);
                    prs.I64(0, eid); prs.Ts(1, ts); prs.Str(2, rname); prs.Str(3, action); prs.I64(4, ev.PObj ? AsInt(ev.PNumber) : null); prs.Bool(5, merged); prs.I64(6, add);
                    prs.I64(7, AsInt(p[2])); prs.I64(8, AsInt(p[3])); prs.I64(9, AsInt(p[4])); prs.I64(10, AsInt(p[5])); prs.I64(11, AsInt(p[6]));
                    string c1 = AsStr(p[7]), c2 = AsStr(p[8]);
                    long u1 = c1 == null ? NULL_TS : ToUs(c1), u2 = c2 == null ? NULL_TS : ToUs(c2);
                    if (u1 != NULL_TS) prs.Ts(12, u1);
                    if (u2 != NULL_TS) prs.Ts(13, u2);
                    prs.Bool(14, AsBool(p[9])); prs.Str(15, AsStr(p[10]));
                    prs.End();
                    if (action == "closed") { prClosed++; if (merged == null || add == null) prMissing++; }
                }
                silver.I64(0, eid); silver.Str(1, etype); silver.Ts(2, ts); silver.Str(3, alogin); silver.Str(4, rname); silver.Str(5, orgLogin); silver.Str(6, action);
                silver.End();
                }
                now = StageTime.Now(); ST.Trans += (now - clk) - (StageTime.WriteS - wbefore); clk = now;
            }
            double tc = StageTime.Now();
            bronze.Dispose(); silver.Dispose(); prs.Dispose();
            ST.Write = StageTime.WriteS + (StageTime.Now() - tc);
            STAGES.Value = ST;
            qraw.Flush(true);
        }
        File.Move(qtmp, qpath, true);
        var res = new HourResult { Key = key, File = fn, StartUs = lo, LinesIn = linesIn, RowsOk = rowsOk, Quar = quarantined.Values.Sum(), EmptyAr = emptyAr, PrClosed = prClosed, PrMissing = prMissing, PrKeys = prKeys };
        res.Sha = Sha256(path);
        var rep = res.Rep;
        rep["file"] = fn; rep["key"] = key; rep["sha256"] = res.Sha; var fi = new FileInfo(path); rep["bytes"] = (fi.ResolveLinkTarget(true) as FileInfo ?? fi).Length;
        rep["lines_in"] = linesIn; rep["rows_ok"] = rowsOk; rep["dup_in_file"] = dup; rep["quarantined"] = quarantined;
        rep["empty_actor_or_repo"] = emptyAr; rep["org_null"] = orgNull; rep["pr_events"] = prEvents; rep["pr_closed"] = prClosed;
        rep["pr_closed_missing_features"] = prMissing; rep["type_counts"] = typeCounts;
        rep["top_level_keys_sampled"] = topKeys.ToList(); rep["pull_request_keys"] = prKeys.ToList();
        rep["seconds"] = System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalSeconds;
        res.Stages = STAGES.Value;
        return res;
    }
    /** id: str -> int(str), bool -> 0/1, int64, float (finite, |x| < 9.2e18) truncated; anything else -> null */
    static long? IdOf(object v)
    {
        if (v is string s) return long.TryParse(s.Trim(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long l) ? l : null;
        if (v is bool b) return b ? 1L : 0L;
        if (v is long x) return x;
        if (v is double d && double.IsFinite(d) && Math.Abs(d) < 9.2e18) return (long)d;
        return null;
    }
    static string Qid(object v) => v switch { string s => s, long or BigInteger => Convert.ToString(v, CultureInfo.InvariantCulture), bool b => b ? "True" : "False", _ => null };
    static void Quarantine(Stream qf, SortedDictionary<string, long> q, string reason, long ln, byte[] b, int s, int e, string id)
    {
        Inc(q, reason);
        string raw = Encoding.UTF8.GetString(b, s, e - s);
        string line = "{\"reason\": " + Quote(reason) + ", \"id\": " + (id == null ? "null" : Quote(id)) + ", \"line_no\": " + ln + ", \"raw\": " + Quote(raw) + "}\n";
        var bytes = Encoding.UTF8.GetBytes(line); qf.Write(bytes, 0, bytes.Length);
    }

    static void WriteJsonAtomic(string p, string json)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(p));
        string tmp = p + ".tmp";
        File.WriteAllText(tmp, json, new UTF8Encoding(false));
        File.Move(tmp, p, true);
    }
    static SortedSet<string> StrSet(JsonNode n) { var o = new SortedSet<string>(StringComparer.Ordinal); if (n is JsonArray a) foreach (var x in a) o.Add(x.GetValue<string>()); return o; }

    static List<string> Commit(List<HourResult> reps, JsonObject st, string lake)
    {
        var failed = new List<string>();
        foreach (var hr in reps)
        {
            var rep = hr.Rep; var cur = hr.PrKeys;
            if (StrSet(st["pr_schema_baseline"]).Count == 0 && cur.Count > 0) { var a = new JsonArray(); foreach (var k in cur) a.Add(k); st["pr_schema_baseline"] = a; }
            var bas = StrSet(st["pr_schema_baseline"]);
            var added = new SortedSet<string>(cur, StringComparer.Ordinal); added.ExceptWith(bas);
            var removed = new SortedSet<string>(bas, StringComparer.Ordinal); removed.ExceptWith(cur);
            rep["pr_keys_added_vs_baseline"] = added.ToList(); rep["pr_keys_removed_vs_baseline"] = removed.ToList();
            double linesIn = hr.LinesIn, rowsOk = hr.RowsOk, prClosed = hr.PrClosed;
            var checks = new Dictionary<string, object>
            {
                ["quarantine_rate_le_1pct"] = hr.Quar <= 0.01 * linesIn,
                ["empty_actor_repo_le_0.1pct"] = hr.EmptyAr <= 0.001 * rowsOk,
                ["closed_pr_features_present_ge_95pct"] = prClosed == 0 || hr.PrMissing <= 0.05 * prClosed,
                ["pr_schema_no_removed_keys"] = removed.Count == 0
            };
            bool prOk = (bool)checks["closed_pr_features_present_ge_95pct"];
            rep["checks"] = checks; rep["pr_ok"] = prOk;
            if (!prOk) failed.Add(hr.Key);
            WriteJsonAtomic(Path.Combine(lake, "_dq", hr.Key, "dq.json"), JsonSerializer.Serialize(rep, OPT));
            var ent = new JsonObject { ["sha256"] = hr.Sha, ["key"] = hr.Key, ["rows_ok"] = hr.RowsOk, ["pr_ok"] = prOk, ["loaded_at"] = DateTime.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture) };
            st["loaded"].AsObject()[hr.File] = ent;
            string end = FmtUs(hr.StartUs + HOUR_US);
            if (string.CompareOrdinal(end, st["watermark"].GetValue<string>()) > 0) st["watermark"] = end;
            WriteJsonAtomic(Path.Combine(lake, "_state.json"), st.ToJsonString(OPT));
        }
        return failed;
    }

    [DllImport("libc", SetLastError = true)] static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags);
    [DllImport("libc", SetLastError = true)] static extern int fsync(int fd);
    [DllImport("libc", SetLastError = true)] static extern int close(int fd);
    public static void Fsync(string p) { int fd = open(p, 0); if (fd >= 0) { fsync(fd); close(fd); } }
    static void FsyncTree(string root, DateTime since)
    {
        foreach (var d in Directory.EnumerateDirectories(root, "*", SearchOption.AllDirectories)) Fsync(d);
        foreach (var f in Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories)) if (File.GetLastWriteTimeUtc(f) >= since) Fsync(f);
        Fsync(root);
    }

    static double R6(double v) => Math.Round(v * 1e6) / 1e6;
    static Dictionary<string, object> StageSummary(HourResult[] reps, double goldS, double hoursWall)
    {
        double r = 0, p = 0, t = 0, w = 0;
        foreach (var h in reps) if (h?.Stages != null) { r += h.Stages.Read; p += h.Stages.Parse; t += h.Stages.Trans; w += h.Stages.Write; }
        return new Dictionary<string, object> { ["read_gunzip_s"] = R6(r), ["parse_s"] = R6(p), ["transform_validate_s"] = R6(t), ["write_parquet_s"] = R6(w),
            ["gold_s"] = R6(goldS), ["hours_wall_s"] = R6(hoursWall),
            ["note"] = "read/parse/transform/write are sums over hour workers (overlap in wall time); gold_s includes commit, gold and fsync" };
    }

    public static Dictionary<string, object> Run(string raw, string lake, int workers, bool force)
    {
        long t0 = System.Diagnostics.Stopwatch.GetTimestamp();
        var since = DateTime.UtcNow.AddSeconds(-1);
        Directory.CreateDirectory(lake);
        JsonObject st; string sp = Path.Combine(lake, "_state.json");
        if (File.Exists(sp)) st = JsonNode.Parse(File.ReadAllText(sp)).AsObject();
        else st = new JsonObject { ["watermark"] = "", ["loaded"] = new JsonObject(), ["pr_schema_baseline"] = new JsonArray() };
        var files = Directory.GetFiles(raw, "*.json.gz").ToList(); files.Sort(StringComparer.Ordinal);
        var todo = new List<string>(); int skipped = 0; var loaded = st["loaded"].AsObject();
        foreach (var f in files)
        {
            if (ParseName(f) == null) throw new IOException("bad input name " + f);
            if (loaded.TryGetPropertyValue(Path.GetFileName(f), out var ent) && ent != null && !force && Sha256(f) == ent["sha256"]?.GetValue<string>()) { skipped++; continue; }
            todo.Add(f);
        }
        todo.Sort((a, b) => { var x = ParseName(a).Value; var y = ParseName(b).Value; return (x.day * 24 + x.hour).CompareTo(y.day * 24 + y.hour); });
        var reps = new HourResult[todo.Count];
        try { Parallel.For(0, todo.Count, new ParallelOptions { MaxDegreeOfParallelism = Math.Max(1, workers) }, i => reps[i] = ProcessHour(todo[i], lake)); }
        catch (AggregateException ae) { throw ae.InnerExceptions[0]; }
        double t1 = System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalSeconds;
        long rowsOk = reps.Sum(h => h.RowsOk), quarantined = reps.Sum(h => h.Quar);
        var rl = reps.ToList();
        var failed = rl.Count == 0 ? new List<string>() : Commit(rl, st, lake);
        var gold = rl.Count == 0 ? new Dictionary<string, object>() : Gold.Build(lake, workers);
        FsyncTree(lake, since);
        return new Dictionary<string, object>
        {
            ["stage"] = "etl", ["ok"] = true, ["lang"] = "dotnet", ["workers"] = workers, ["files_seen"] = todo.Count + skipped, ["files_loaded"] = todo.Count, ["files_skipped"] = skipped,
            ["rows_ok"] = rowsOk, ["quarantined"] = quarantined, ["dq_failed_hours"] = failed, ["gold"] = gold, ["hours_s"] = t1, ["total_s"] = System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalSeconds,
            ["json_parser"] = StageTime.ParserName, ["stage_times"] = StageSummary(reps, System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalSeconds - t1, t1)
        };
    }
}
