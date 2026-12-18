using System.Text.Json.Nodes;

namespace DotData;

/** Gold tables rebuilt from ALL silver partitions (dedupe by id across hours: earliest partition wins, then file order). */
public static class Gold
{
    sealed class FileData { public long[] Id; public long[] Ts; public byte[] Ty; public int[] Rl; public int N; public List<string> Dict = new(); }
    sealed record PrRow(long Id, string Repo, bool Merged, long[] Ints, double Hours, int Hour, bool Member, bool Draft);
    static int TypeCode(string t) => t switch { "PushEvent" => 0, "PullRequestEvent" => 1, "IssuesEvent" => 2, "IssueCommentEvent" => 3, "WatchEvent" => 4, "ForkEvent" => 5, _ => 6 };
    static T1[] Parallel_<T1>(List<Func<T1>> jobs, int workers)
    {
        var o = new T1[jobs.Count];
        try { Parallel.For(0, jobs.Count, new ParallelOptions { MaxDegreeOfParallelism = Math.Max(1, workers) }, i => o[i] = jobs[i]()); }
        catch (AggregateException ae) { throw ae.InnerExceptions[0]; }
        return o;
    }
    static FileData ReadEvents(string f)
    {
        using var pf = new PFile(f);
        var id = pf.Col<long?>("id"); var ty = pf.Col<string>("type"); var rn = pf.Col<string>("repo_name"); var ts = pf.Col<DateTime?>("created_at");
        var d = new FileData { N = id.Length, Id = new long[id.Length], Ts = new long[id.Length], Ty = new byte[id.Length], Rl = new int[id.Length] };
        var idx = new Dictionary<string, int>();
        for (int i = 0; i < d.N; i++)
        {
            d.Id[i] = id[i].Value; d.Ty[i] = (byte)TypeCode(ty[i]); d.Ts[i] = (ts[i].Value.Ticks - Sink.EpochTicks) / 10;
            string r = rn[i];
            if (r == null) d.Rl[i] = -1;
            else { if (!idx.TryGetValue(r, out int k)) { k = d.Dict.Count; d.Dict.Add(r); idx[r] = k; } d.Rl[i] = k; }
        }
        return d;
    }
    static List<PrRow> ReadPr(string f)
    {
        using var pf = new PFile(f);
        var id = pf.Col<long?>("id"); var ca = pf.Col<DateTime?>("created_at"); var rn = pf.Col<string>("repo_name"); var act = pf.Col<string>("action"); var mg = pf.Col<bool?>("merged");
        var ints = new[] { "additions", "deletions", "changed_files", "commits", "comments", "review_comments" }.Select(c => pf.Col<long?>(c)).ToArray();
        var pc = pf.Col<DateTime?>("pr_created_at"); var pcl = pf.Col<DateTime?>("pr_closed_at"); var dr = pf.Col<bool?>("draft"); var aa = pf.Col<string>("author_association");
        var o = new List<PrRow>();
        for (int i = 0; i < id.Length; i++)
        {
            if (act[i] != "closed" || mg[i] == null || pc[i] == null || pcl[i] == null) continue;
            var x = new long[6]; bool skip = false;
            for (int j = 0; j < 6; j++) { if (ints[j][i] == null) { skip = true; break; } x[j] = ints[j][i].Value; }
            if (skip) continue;
            long us1 = (pc[i].Value.Ticks - Sink.EpochTicks) / 10, us2 = (pcl[i].Value.Ticks - Sink.EpochTicks) / 10, cus = (ca[i].Value.Ticks - Sink.EpochTicks) / 10;
            long fl = (long)Math.Floor(cus / 3_600_000_000.0);
            int hour = (int)(((fl % 24) + 24) % 24);
            o.Add(new PrRow(id[i].Value, rn[i], mg[i].Value, x, (us2 - us1) / 3.6e9, hour, aa[i] == "OWNER" || aa[i] == "MEMBER" || aa[i] == "COLLABORATOR", dr[i] == true));
        }
        return o;
    }
    public static Dictionary<string, object> Build(string lake, int workers)
    {
        var parts = PFile.Partitions(Path.Combine(lake, "silver/events"));
        var data = Parallel_(parts.Select(p => (Func<FileData>)(() => ReadEvents(p.Value))).ToList(), workers);
        var seen = new Etl.LongSet(); var names = new Dictionary<string, int>(); var nameList = new List<string> { null };
        long[] cnt = new long[7 * 1024]; int nNames = 1;
        var minute = new Dictionary<long, long[]>(); long lastM = long.MinValue; long[] lastC = null; long eventsIn = 0, dedup = 0;
        for (int fi = 0; fi < data.Length; fi++)
        {
            var d = data[fi]; var map = new int[d.Dict.Count]; Array.Fill(map, -1);
            for (int i = 0; i < d.N; i++)
            {
                eventsIn++;
                if (!seen.Add(d.Id[i])) continue;
                dedup++;
                int gi;
                if (d.Rl[i] < 0) gi = 0;
                else
                {
                    gi = map[d.Rl[i]];
                    if (gi < 0)
                    {
                        string nm = d.Dict[d.Rl[i]];
                        if (!names.TryGetValue(nm, out int k)) { k = nNames++; names[nm] = k; nameList.Add(nm); if (nNames * 7 > cnt.Length) Array.Resize(ref cnt, cnt.Length * 2); }
                        gi = k; map[d.Rl[i]] = gi;
                    }
                }
                int t = d.Ty[i];
                if (t < 6) cnt[gi * 7 + t]++;
                cnt[gi * 7 + 6]++;
                long ts = d.Ts[i], m = ts - (((ts % 60_000_000L) + 60_000_000L) % 60_000_000L);
                if (m != lastM) { if (!minute.TryGetValue(m, out lastC)) { lastC = new long[1]; minute[m] = lastC; } lastM = m; }
                lastC[0]++;
            }
            data[fi] = null;
        }
        Directory.CreateDirectory(Path.Combine(lake, "gold"));
        var ord = Enumerable.Range(0, nNames).ToArray();
        Array.Sort(ord, (a, b) => a == 0 ? (b == 0 ? 0 : -1) : b == 0 ? 1 : string.CompareOrdinal(nameList[a], nameList[b]));
        int emitted = 0;
        using (var w = new Sink(Path.Combine(lake, "gold/repo_activity.parquet"), Sink.Cols("repo_name", T.STR, "push", T.I64, "pr", T.I64, "issues", T.I64, "comment", T.I64, "watch", T.I64, "fork", T.I64, "total", T.I64)))
        {
            foreach (int gi in ord)
            {
                if (gi == 0 && cnt[6] == 0) continue;
                emitted++;
                w.Str(0, nameList[gi]);
                for (int j = 0; j < 7; j++) w.I64(j + 1, cnt[gi * 7 + j]);
                w.End();
            }
        }
        var mk = minute.Keys.ToArray(); Array.Sort(mk);
        using (var w = new Sink(Path.Combine(lake, "gold/minute_rates.parquet"), Sink.Cols("minute", T.TS, "events", T.I64)))
            foreach (long m in mk) { w.Ts(0, m); w.I64(1, minute[m][0]); w.End(); }
        var pj = new List<Func<List<PrRow>>>();
        foreach (var p in PFile.Partitions(Path.Combine(lake, "silver/pull_requests")))
        {
            var dq = JsonNode.Parse(File.ReadAllText(Path.Combine(lake, "_dq", p.Key, "dq.json")));
            if (dq["pr_ok"] is JsonValue v && v.TryGetValue<bool>(out bool ok) && ok) pj.Add(() => ReadPr(p.Value));
        }
        var pseen = new Etl.LongSet(); var rows = new List<PrRow>();
        foreach (var l in Parallel_(pj, workers)) foreach (var r in l) if (pseen.Add(r.Id)) rows.Add(r);
        rows.Sort((a, b) => a.Id.CompareTo(b.Id));
        using (var w = new Sink(Path.Combine(lake, "gold/pr_features.parquet"), Sink.Cols("id", T.I64, "repo_name", T.STR, "merged", T.BOOL, "additions", T.I64, "deletions", T.I64, "changed_files", T.I64,
            "commits", T.I64, "comments", T.I64, "review_comments", T.I64, "hours_open", T.F64, "hour", T.I32, "repo_events", T.I64, "is_member", T.BOOL, "draft", T.BOOL)))
        {
            foreach (var r in rows)
            {
                w.I64(0, r.Id); w.Str(1, r.Repo); w.Bool(2, r.Merged);
                for (int j = 0; j < 6; j++) w.I64(3 + j, r.Ints[j]);
                w.F64(9, r.Hours); w.I32(10, r.Hour);
                int gi = r.Repo == null ? 0 : names.GetValueOrDefault(r.Repo, -1);
                w.I64(11, gi < 0 ? 0 : cnt[gi * 7 + 6]); w.Bool(12, r.Member); w.Bool(13, r.Draft);
                w.End();
            }
        }
        return new Dictionary<string, object> { ["events_in"] = eventsIn, ["events_deduped"] = dedup, ["repos"] = emitted, ["pr_features"] = rows.Count };
    }
}
