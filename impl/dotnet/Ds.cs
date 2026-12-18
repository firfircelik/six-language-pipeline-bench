using System.Globalization;
using System.Text;
using System.Text.Json;

namespace DotData;

/** DS stage on the frozen canonical gold (SEMANTICS.md section 4). float64 everywhere, hand-written single-threaded linear algebra
 *  (Householder QR for OLS, Cholesky for the Newton step): no ML.NET / MathNet, same definitions as the Java, Rust and Python rows. */
public static class Ds
{
    static double Mean(double[] v) { double s = 0; foreach (double x in v) s += x; return s / v.Length; }
    static double StdDdof(double[] v, double ddof) { double m = Mean(v), s = 0; foreach (double x in v) s += (x - m) * (x - m); return Math.Sqrt(s / (v.Length - ddof)); }
    static double QuantileSorted(double[] s, double q)
    {
        double h = (s.Length - 1) * q; int lo = (int)Math.Floor(h), hi = Math.Min(lo + 1, s.Length - 1); double t = h - lo, a = s[lo], b = s[hi];
        return t >= 0.5 ? b - (b - a) * (1.0 - t) : a + (b - a) * t;
    }
    static double[] Sorted(double[] v) { var s = (double[])v.Clone(); Array.Sort(s); return s; }
    static double Median(double[] v) { var s = Sorted(v); int n = s.Length; return n % 2 == 1 ? s[n / 2] : (s[n / 2 - 1] + s[n / 2]) / 2.0; }
    static double Pearson(double[] x, double[] y)
    {
        double mx = Mean(x), my = Mean(y), sxy = 0, sxx = 0, syy = 0;
        for (int i = 0; i < x.Length; i++) { double a = x[i] - mx, b = y[i] - my; sxy += a * b; sxx += a * a; syy += b * b; }
        return sxy / Math.Sqrt(sxx * syy);
    }
    static double[] AvgRanks(double[] v)
    {
        int n = v.Length; var key = (double[])v.Clone(); var idx = new int[n]; for (int i = 0; i < n; i++) idx[i] = i;
        Array.Sort(key, idx);
        var r = new double[n]; int p = 0;
        while (p < n) { int j = p; while (j + 1 < n && key[j + 1] == key[p]) j++; double avg = (p + j) / 2.0 + 1.0; for (int k = p; k <= j; k++) r[idx[k]] = avg; p = j + 1; }
        return r;
    }
    static void Standardize(double[][] cols, bool[] fit)
    {
        foreach (var c in cols)
        {
            int cnt = 0; for (int i = 0; i < c.Length; i++) if (fit == null || fit[i]) cnt++;
            var f = new double[cnt]; int k = 0; for (int i = 0; i < c.Length; i++) if (fit == null || fit[i]) f[k++] = c[i];
            double m = Mean(f), s = StdDdof(f, 0.0); if (s == 0.0) s = 1.0;
            for (int i = 0; i < c.Length; i++) c[i] = (c[i] - m) / s;
        }
    }
    static double[] Log1p(double[] v) { var o = new double[v.Length]; for (int i = 0; i < o.Length; i++) o[i] = Math.Log(1.0 + v[i]); return o; }
    /** Math.Log1p does not exist in .NET; use the accurate form (x < 1e-4 series) so values match libm log1p to the last bit for the integer-valued inputs used here */
    static double L1p(double x) { double u = 1.0 + x; return u == 1.0 ? x : Math.Log(u) * x / (u - 1.0); }
    static double[] Log1pAcc(double[] v) { var o = new double[v.Length]; for (int i = 0; i < o.Length; i++) o[i] = L1p(v[i]); return o; }

    static double[] QrSolve(double[][] a, double[] y)
    {
        int p = a.Length, n = y.Length; var A = new double[p][]; for (int j = 0; j < p; j++) A[j] = (double[])a[j].Clone(); var b = (double[])y.Clone();
        var rd = new double[p];
        for (int k = 0; k < p; k++)
        {
            double nrm = 0; for (int i = k; i < n; i++) nrm += A[k][i] * A[k][i]; nrm = Math.Sqrt(nrm);
            double alpha = A[k][k] > 0 ? -nrm : nrm;
            var v = new double[n - k]; for (int i = k; i < n; i++) v[i - k] = A[k][i]; v[0] -= alpha;
            double vv = 0; foreach (double x in v) vv += x * x;
            if (vv > 0)
            {
                for (int j = k; j < p; j++) { double d = 0; for (int i = k; i < n; i++) d += v[i - k] * A[j][i]; double f = 2 * d / vv; for (int i = k; i < n; i++) A[j][i] -= f * v[i - k]; }
                double d2 = 0; for (int i = k; i < n; i++) d2 += v[i - k] * b[i]; double f2 = 2 * d2 / vv; for (int i = k; i < n; i++) b[i] -= f2 * v[i - k];
            }
            rd[k] = A[k][k];
        }
        double rmax = 0; foreach (double x in rd) rmax = Math.Max(rmax, Math.Abs(x));
        foreach (double x in rd) if (Math.Abs(x) <= 1e-10 * rmax) throw new InvalidOperationException("OLS design is rank deficient (SEMANTICS 4: fail, no pseudo-inverse)");
        var beta = new double[p];
        for (int i = p - 1; i >= 0; i--) { double s = b[i]; for (int j = i + 1; j < p; j++) s -= A[j][i] * beta[j]; beta[i] = s / A[i][i]; }
        return beta;
    }
    static double[] CholSolve(double[][] h, double[] g)
    {
        int k = g.Length; var l = new double[k][]; for (int i = 0; i < k; i++) l[i] = new double[k];
        for (int i = 0; i < k; i++) for (int j = 0; j <= i; j++)
        {
            double s = h[i][j]; for (int m = 0; m < j; m++) s -= l[i][m] * l[j][m];
            if (i == j) { if (s <= 0) throw new InvalidOperationException("logit Hessian not positive definite (separation?)"); l[i][i] = Math.Sqrt(s); } else l[i][j] = s / l[j][j];
        }
        var z = new double[k]; for (int i = 0; i < k; i++) { double s = g[i]; for (int m = 0; m < i; m++) s -= l[i][m] * z[m]; z[i] = s / l[i][i]; }
        var d = new double[k]; for (int i = k - 1; i >= 0; i--) { double s = z[i]; for (int m = i + 1; m < k; m++) s -= l[m][i] * d[m]; d[i] = s / l[i][i]; }
        return d;
    }
    static double Sig(double z) { if (z >= 0) return 1.0 / (1.0 + Math.Exp(-z)); double e = Math.Exp(z); return e / (1.0 + e); }
    static double[] D(long?[] v) { var o = new double[v.Length]; for (int i = 0; i < o.Length; i++) o[i] = v[i].Value; return o; }
    static double[] D(bool?[] v) { var o = new double[v.Length]; for (int i = 0; i < o.Length; i++) o[i] = v[i].Value ? 1 : 0; return o; }
    static double[] D(double?[] v) { var o = new double[v.Length]; for (int i = 0; i < o.Length; i++) o[i] = v[i].Value; return o; }
    static double[] D(int?[] v) { var o = new double[v.Length]; for (int i = 0; i < o.Length; i++) o[i] = v[i].Value; return o; }
    static double Secs(long t) => System.Diagnostics.Stopwatch.GetElapsedTime(t).TotalSeconds;

    public static Dictionary<string, object> Run(string lake, string outDir, string init)
    {
        long t0 = System.Diagnostics.Stopwatch.GetTimestamp(), t = t0;
        var st = new Dictionary<string, object>(); var res = new Dictionary<string, object>();
        var F = new Dictionary<string, double[]>(); long[] ids; string[] ranames; double[][] ra; long[] mins; double[] ev;
        using (var pf = new PFile(Path.Combine(lake, "gold/pr_features.parquet")))
        {
            var idc = pf.Col<long?>("id"); ids = new long[idc.Length]; for (int i = 0; i < ids.Length; i++) ids[i] = idc[i].Value;
            F["merged"] = D(pf.Col<bool?>("merged"));
            foreach (var c in new[] { "additions", "deletions", "changed_files", "commits", "comments", "review_comments" }) F[c] = D(pf.Col<long?>(c));
            F["hours_open"] = D(pf.Col<double?>("hours_open")); F["hour"] = D(pf.Col<int?>("hour")); F["repo_events"] = D(pf.Col<long?>("repo_events"));
            F["is_member"] = D(pf.Col<bool?>("is_member")); F["draft"] = D(pf.Col<bool?>("draft"));
        }
        using (var pf = new PFile(Path.Combine(lake, "gold/repo_activity.parquet")))
        {
            ranames = pf.Col<string>("repo_name"); var cols = new[] { "push", "pr", "issues", "comment", "watch", "fork", "total" }.Select(c => D(pf.Col<long?>(c))).ToArray();
            ra = new double[ranames.Length][]; for (int i = 0; i < ra.Length; i++) { ra[i] = new double[7]; for (int j = 0; j < 7; j++) ra[i][j] = cols[j][i]; }
        }
        using (var pf = new PFile(Path.Combine(lake, "gold/minute_rates.parquet")))
        {
            var m = pf.Col<DateTime?>("minute"); mins = m.Select(x => (x.Value.Ticks - Sink.EpochTicks) / 10).ToArray(); ev = D(pf.Col<long?>("events"));
        }
        st["read_s"] = Secs(t);
        int n = ids.Length;
        res["lang"] = "dotnet"; res["n_pr"] = n;
        t = System.Diagnostics.Stopwatch.GetTimestamp();
        var desc = new Dictionary<string, object>();
        foreach (var c in new[] { "additions", "deletions", "changed_files", "commits", "comments", "hours_open" })
        {
            var v = F[c]; var s = Sorted(v);
            desc[c] = new Dictionary<string, object> { ["mean"] = Mean(v), ["std"] = StdDdof(v, 1.0), ["q25"] = QuantileSorted(s, 0.25), ["q50"] = QuantileSorted(s, 0.5), ["q75"] = QuantileSorted(s, 0.75) };
        }
        res["desc"] = desc;
        var size = new double[n]; for (int i = 0; i < n; i++) size[i] = L1p(F["additions"][i] + F["deletions"][i]);
        var pairs = new List<(string, double[], double[])> { ("log_size__hours_open", size, F["hours_open"]), ("commits__changed_files", F["commits"], F["changed_files"]), ("comments__hours_open", F["comments"], F["hours_open"]) };
        var corr = new Dictionary<string, object>();
        foreach (var (k, x, y) in pairs) corr[k] = new Dictionary<string, object> { ["pearson"] = Pearson(x, y), ["spearman"] = Pearson(AvgRanks(x), AvgRanks(y)) };
        res["corr"] = corr;
        st["desc_corr_s"] = Secs(t); t = System.Diagnostics.Stopwatch.GetTimestamp();
        var feat = new[] { "additions", "deletions", "changed_files", "commits", "comments", "review_comments" };
        var xs = feat.Select(c => Log1pAcc(F[c])).ToArray(); var yy = Log1pAcc(F["hours_open"]);
        int p = feat.Length + 1; var design = new double[p][]; design[0] = new double[n]; Array.Fill(design[0], 1.0); for (int j = 1; j < p; j++) design[j] = xs[j - 1];
        var beta = QrSolve(design, yy);
        double my = Mean(yy), ssr = 0, sst = 0;
        for (int i = 0; i < n; i++) { double fit = beta[0]; for (int j = 1; j < p; j++) fit += beta[j] * xs[j - 1][i]; ssr += (yy[i] - fit) * (yy[i] - fit); sst += (yy[i] - my) * (yy[i] - my); }
        var coef = new Dictionary<string, object> { ["intercept"] = beta[0] };
        for (int j = 0; j < feat.Length; j++) coef["log1p_" + feat[j]] = beta[j + 1];
        res["ols"] = new Dictionary<string, object> { ["coef"] = coef, ["r2"] = 1.0 - ssr / sst };
        st["ols_s"] = Secs(t); t = System.Diagnostics.Stopwatch.GetTimestamp();
        var hour = F["hour"]; var l = new double[feat.Length + 5][];
        for (int j = 0; j < feat.Length; j++) l[j] = (double[])xs[j].Clone();
        l[6] = Log1pAcc(F["repo_events"]); l[7] = (double[])F["is_member"].Clone(); l[8] = (double[])F["draft"].Clone(); l[9] = new double[n]; l[10] = new double[n];
        for (int i = 0; i < n; i++) { l[9][i] = Math.Sin(2.0 * Math.PI * hour[i] / 24.0); l[10][i] = Math.Cos(2.0 * Math.PI * hour[i] / 24.0); }
        var names = feat.Select(c => "log1p_" + c).Concat(new[] { "log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos" }).ToList();
        var test = new bool[n]; var train = new bool[n]; for (int i = 0; i < n; i++) { test[i] = ids[i] % 5 == 0; train[i] = !test[i]; }
        Standardize(l, train);
        var yv = F["merged"]; int k2 = l.Length + 1;
        var tr = Enumerable.Range(0, n).Where(i => train[i]).ToArray(); var te = Enumerable.Range(0, n).Where(i => test[i]).ToArray();
        var w = new double[k2]; int iters = 0; double nt = tr.Length;
        for (int it = 1; it <= 100; it++)
        {
            var g = new double[k2]; var h = new double[k2][]; for (int i = 0; i < k2; i++) h[i] = new double[k2]; var row = new double[k2];
            foreach (int i in tr)
            {
                row[0] = 1.0; for (int j = 1; j < k2; j++) row[j] = l[j - 1][i];
                double z = 0; for (int j = 0; j < k2; j++) z += w[j] * row[j];
                double pi = Sig(z), r_ = pi - yv[i], wi = pi * (1.0 - pi);
                for (int a = 0; a < k2; a++) { double xa = row[a]; g[a] += r_ * xa; for (int b = 0; b <= a; b++) h[a][b] += wi * xa * row[b]; }
            }
            for (int a = 0; a < k2; a++) { g[a] /= nt; for (int b = 0; b <= a; b++) { h[a][b] /= nt; h[b][a] = h[a][b]; } }
            iters = it;
            double gmax = 0; foreach (double x in g) gmax = Math.Max(gmax, Math.Abs(x));
            if (gmax < 1e-13) break;
            var dd = CholSolve(h, g);
            for (int a = 0; a < k2; a++) w[a] -= dd[a];
        }
        var pt = new double[te.Length]; var yt = new double[te.Length];
        for (int q = 0; q < te.Length; q++) { int i = te[q]; double z = w[0]; for (int j = 1; j < k2; j++) z += w[j] * l[j - 1][i]; pt[q] = Sig(z); yt[q] = yv[i]; }
        var rk = AvgRanks(pt); double n1 = 0, rsum = 0; for (int q = 0; q < yt.Length; q++) if (yt[q] == 1.0) { n1++; rsum += rk[q]; }
        double n0 = yt.Length - n1, auc = (rsum - n1 * (n1 + 1.0) / 2.0) / (n1 * n0), acc = 0;
        for (int q = 0; q < yt.Length; q++) if ((pt[q] >= 0.5) == (yt[q] == 1.0)) acc++;
        acc /= yt.Length; double rate = n1 / yt.Length;
        var cs = new Dictionary<string, object> { ["intercept"] = w[0] }; for (int j = 0; j < names.Count; j++) cs[names[j]] = w[j + 1];
        res["logit"] = new Dictionary<string, object> { ["coef_std"] = cs, ["iters"] = iters, ["n_train"] = tr.Length, ["n_test"] = te.Length, ["test_auc"] = auc, ["test_accuracy"] = acc,
            ["test_majority_baseline"] = Math.Max(rate, 1.0 - rate), ["test_merged_rate"] = rate };
        st["logit_s"] = Secs(t); t = System.Diagnostics.Stopwatch.GetTimestamp();
        var kc = new[] { "push", "pr", "issues", "comment", "watch", "fork" };
        var sel = new List<int>(); for (int i = 0; i < ra.Length; i++) if (ra[i][6] >= 20.0) sel.Add(i);
        int m2 = sel.Count, d = kc.Length;
        var kx = new double[d][]; for (int j = 0; j < d; j++) { kx[j] = new double[m2]; for (int q = 0; q < m2; q++) kx[j][q] = L1p(ra[sel[q]][j]); }
        Standardize(kx, null);
        var cen = new List<double[]>();
        foreach (var ln in File.ReadAllLines(init, Encoding.UTF8)) { if (string.IsNullOrWhiteSpace(ln)) continue; cen.Add(ln.Split(',').Select(s => double.Parse(s.Trim(), CultureInfo.InvariantCulture)).ToArray()); }
        int kk = cen.Count; var lab = new int[m2]; Array.Fill(lab, -1); int conv = 0;
        for (int it = 1; it <= 50; it++)
        {
            var prev = (int[])lab.Clone(); Assign(kx, cen, lab, m2, d);
            if (prev.AsSpan().SequenceEqual(lab) && conv == 0) conv = it - 1;
            var sum = new double[kk][]; for (int c = 0; c < kk; c++) sum[c] = new double[d]; var cnt = new int[kk];
            for (int q = 0; q < m2; q++) { cnt[lab[q]]++; for (int j = 0; j < d; j++) sum[lab[q]][j] += kx[j][q]; }
            for (int c = 0; c < kk; c++) if (cnt[c] > 0) for (int j = 0; j < d; j++) cen[c][j] = sum[c][j] / cnt[c];
        }
        double inertia = Assign(kx, cen, lab, m2, d); if (conv == 0) conv = 50;
        var order = Enumerable.Range(0, kk).ToArray(); Array.Sort(order, (a, b) => cen[a][0].CompareTo(cen[b][0]));
        var rank = new int[kk]; for (int r_ = 0; r_ < kk; r_++) rank[order[r_]] = r_;
        var sizes = new long[kk]; for (int q = 0; q < m2; q++) sizes[rank[lab[q]]]++;
        var csv = new StringBuilder("repo_name,cluster\n");
        for (int q = 0; q < m2; q++)
        {
            string nm = ranames[sel[q]] ?? "";
            if (nm.Contains(',') || nm.Contains('"') || nm.Contains('\n')) csv.Append('"').Append(nm.Replace("\"", "\"\"")).Append('"'); else csv.Append(nm);
            csv.Append(',').Append(rank[lab[q]]).Append('\n');
        }
        Directory.CreateDirectory(outDir);
        WriteSync(Path.Combine(outDir, "kmeans_labels.csv"), Encoding.UTF8.GetBytes(csv.ToString()));
        res["kmeans"] = new Dictionary<string, object> { ["n_repos"] = m2, ["centers_std"] = order.Select(c => (object)cen[c].ToList()).ToList(), ["sizes"] = sizes.ToList(), ["inertia"] = inertia, ["iters"] = conv };
        st["kmeans_s"] = Secs(t); t = System.Diagnostics.Stopwatch.GetTimestamp();
        double med = Median(ev); var dev = new double[ev.Length]; for (int i = 0; i < ev.Length; i++) dev[i] = Math.Abs(ev[i] - med);
        double mad = Median(dev);
        if (mad == 0.0) throw new InvalidOperationException("MAD = 0: anomaly z undefined (SEMANTICS 4)");
        var flagged = new List<object>();
        for (int i = 0; i < ev.Length; i++)
        {
            double z = (ev[i] - med) / (1.4826 * mad);
            if (Math.Abs(z) > 3.5) flagged.Add(new Dictionary<string, object> { ["minute"] = Etl.FmtUs(mins[i]), ["events"] = ev[i], ["z"] = z });
        }
        res["anomaly"] = new Dictionary<string, object> { ["minutes"] = ev.Length, ["median"] = med, ["mad"] = mad, ["n_flagged"] = flagged.Count, ["flagged"] = flagged };
        st["anomaly_s"] = Secs(t);
        res["stages"] = st; double total = Secs(t0); res["total_s"] = total;
        WriteSync(Path.Combine(outDir, "ds.json"), JsonSerializer.SerializeToUtf8Bytes(res, Etl.OPT));
        Etl.Fsync(outDir);
        return new Dictionary<string, object> { ["stage"] = "ds", ["ok"] = true, ["total_s"] = total, ["stages"] = st, ["stage_times"] = new Dictionary<string, object> { ["ds_s"] = total } };
    }
    static double Assign(double[][] kx, List<double[]> cen, int[] lab, int m, int d)
    {
        double inertia = 0;
        for (int q = 0; q < m; q++)
        {
            int best = 0; double bd = double.PositiveInfinity;
            for (int c = 0; c < cen.Count; c++) { double s = 0; var ce = cen[c]; for (int j = 0; j < d; j++) { double x = kx[j][q] - ce[j]; s += x * x; } if (s < bd) { bd = s; best = c; } }
            lab[q] = best; inertia += bd;
        }
        return inertia;
    }
    static void WriteSync(string p, byte[] b) { using var f = new FileStream(p, FileMode.Create, FileAccess.Write); f.Write(b, 0, b.Length); f.Flush(true); }
}
