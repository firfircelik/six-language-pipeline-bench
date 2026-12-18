package javadata;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static javadata.Pq.T.*;

/** DS stage on the frozen canonical gold (SEMANTICS.md section 4). float64 everywhere, hand-written single-threaded linear algebra
 *  (Householder QR for OLS, Cholesky for the Newton step): no GPL/commercial ML library, same definitions as the Rust and Python rows. */
final class Ds {
    static double mean(double[] v) { double s = 0; for (double x : v) s += x; return s / v.length; }
    static double stdDdof(double[] v, double ddof) { double m = mean(v), s = 0; for (double x : v) s += (x - m) * (x - m); return Math.sqrt(s / (v.length - ddof)); }
    /** numpy default (type 7) linear interpolation, numpy's lerp form */
    static double quantileSorted(double[] s, double q) {
        double h = (s.length - 1) * q; int lo = (int) Math.floor(h), hi = Math.min(lo + 1, s.length - 1); double t = h - lo, a = s[lo], b = s[hi];
        return t >= 0.5 ? b - (b - a) * (1.0 - t) : a + (b - a) * t;
    }
    static double[] sorted(double[] v) { double[] s = v.clone(); Arrays.sort(s); return s; }
    static double median(double[] v) { double[] s = sorted(v); int n = s.length; return n % 2 == 1 ? s[n / 2] : (s[n / 2 - 1] + s[n / 2]) / 2.0; }
    static double pearson(double[] x, double[] y) {
        double mx = mean(x), my = mean(y), sxy = 0, sxx = 0, syy = 0;
        for (int i = 0; i < x.length; i++) { double a = x[i] - mx, b = y[i] - my; sxy += a * b; sxx += a * a; syy += b * b; }
        return sxy / Math.sqrt(sxx * syy);
    }
    /** average ranks (1-based); ties share the mean rank */
    static double[] avgRanks(double[] v) {
        int n = v.length; long[] key = new long[n];
        Integer[] idx = new Integer[n]; for (int i = 0; i < n; i++) idx[i] = i;
        Arrays.sort(idx, (a, b) -> Double.compare(v[a], v[b]));
        double[] r = new double[n]; int i = 0;
        while (i < n) { int j = i; while (j + 1 < n && v[idx[j + 1]] == v[idx[i]]) j++; double avg = (i + j) / 2.0 + 1.0; for (int k = i; k <= j; k++) r[idx[k]] = avg; i = j + 1; }
        return r;
    }
    static void standardize(double[][] cols, boolean[] fit) {
        for (double[] c : cols) {
            int cnt = 0; for (int i = 0; i < c.length; i++) if (fit == null || fit[i]) cnt++;
            double[] f = new double[cnt]; int k = 0; for (int i = 0; i < c.length; i++) if (fit == null || fit[i]) f[k++] = c[i];
            double m = mean(f), s = stdDdof(f, 0.0); if (s == 0.0) s = 1.0;
            for (int i = 0; i < c.length; i++) c[i] = (c[i] - m) / s;
        }
    }
    static double[] col(List<double[]> rows, int j) { double[] o = new double[rows.size()]; for (int i = 0; i < o.length; i++) o[i] = rows.get(i)[j]; return o; }
    static double[] log1p(double[] v) { double[] o = new double[v.length]; for (int i = 0; i < o.length; i++) o[i] = Math.log1p(v[i]); return o; }

    /** Householder QR least squares; throws on rank deficiency (SEMANTICS 4: fail, no pseudo-inverse). cols: p columns of length n; returns beta. */
    static double[] qrSolve(double[][] a, double[] y) {
        int p = a.length, n = y.length; double[][] A = new double[p][]; for (int j = 0; j < p; j++) A[j] = a[j].clone(); double[] b = y.clone();
        double[] rd = new double[p];
        for (int k = 0; k < p; k++) {
            double nrm = 0; for (int i = k; i < n; i++) nrm += A[k][i] * A[k][i]; nrm = Math.sqrt(nrm);
            double alpha = A[k][k] > 0 ? -nrm : nrm;
            double[] v = new double[n - k]; for (int i = k; i < n; i++) v[i - k] = A[k][i]; v[0] -= alpha;
            double vv = 0; for (double x : v) vv += x * x;
            if (vv > 0) {
                for (int j = k; j < p; j++) { double d = 0; for (int i = k; i < n; i++) d += v[i - k] * A[j][i]; double f = 2 * d / vv; for (int i = k; i < n; i++) A[j][i] -= f * v[i - k]; }
                double d = 0; for (int i = k; i < n; i++) d += v[i - k] * b[i]; double f = 2 * d / vv; for (int i = k; i < n; i++) b[i] -= f * v[i - k];
            }
            rd[k] = A[k][k];
        }
        double rmax = 0; for (double x : rd) rmax = Math.max(rmax, Math.abs(x));
        for (double x : rd) if (Math.abs(x) <= 1e-10 * rmax) throw new IllegalStateException("OLS design is rank deficient (SEMANTICS 4: fail, no pseudo-inverse)");
        double[] beta = new double[p];
        for (int i = p - 1; i >= 0; i--) { double s = b[i]; for (int j = i + 1; j < p; j++) s -= A[j][i] * beta[j]; beta[i] = s / A[i][i]; }
        return beta;
    }
    /** solve H d = g with Cholesky (H symmetric positive definite, lower triangle used) */
    static double[] cholSolve(double[][] h, double[] g) {
        int k = g.length; double[][] l = new double[k][k];
        for (int i = 0; i < k; i++) for (int j = 0; j <= i; j++) {
            double s = h[i][j]; for (int m = 0; m < j; m++) s -= l[i][m] * l[j][m];
            if (i == j) { if (s <= 0) throw new IllegalStateException("logit Hessian not positive definite (separation?)"); l[i][i] = Math.sqrt(s); } else l[i][j] = s / l[j][j];
        }
        double[] z = new double[k]; for (int i = 0; i < k; i++) { double s = g[i]; for (int m = 0; m < i; m++) s -= l[i][m] * z[m]; z[i] = s / l[i][i]; }
        double[] d = new double[k]; for (int i = k - 1; i >= 0; i--) { double s = z[i]; for (int m = i + 1; m < k; m++) s -= l[m][i] * d[m]; d[i] = s / l[i][i]; }
        return d;
    }
    static double sig(double z) { if (z >= 0) return 1.0 / (1.0 + Math.exp(-z)); double e = Math.exp(z); return e / (1.0 + e); }

    static Map<String, Object> run(Path lake, Path out, Path init) throws IOException {
        long t0 = System.nanoTime();
        LinkedHashMap<String, Object> st = new LinkedHashMap<>(), res = new LinkedHashMap<>();
        long t = System.nanoTime();
        Pq.Col[] prc = Pq.cols("id", I64, "merged", BOOL, "additions", I64, "deletions", I64, "changed_files", I64, "commits", I64, "comments", I64, "review_comments", I64,
            "hours_open", F64, "hour", I32, "repo_events", I64, "is_member", BOOL, "draft", BOOL);
        List<double[]> pr = new ArrayList<>();
        Pq.read(lake.resolve("gold/pr_features.parquet"), prc, g -> {
            double[] r = new double[13]; r[0] = Pq.lng(g, 0); r[1] = Pq.bool(g, 1) ? 1 : 0;
            for (int j = 2; j <= 7; j++) r[j] = Pq.lng(g, j); r[8] = Pq.dbl(g, 8); r[9] = Pq.i32(g, 9); r[10] = Pq.lng(g, 10); r[11] = Pq.bool(g, 11) ? 1 : 0; r[12] = Pq.bool(g, 12) ? 1 : 0;
            pr.add(r);
        });
        List<String> ranames = new ArrayList<>(); List<double[]> ra = new ArrayList<>();
        Pq.read(lake.resolve("gold/repo_activity.parquet"), Pq.cols("repo_name", STR, "push", I64, "pr", I64, "issues", I64, "comment", I64, "watch", I64, "fork", I64, "total", I64), g -> {
            ranames.add(Pq.str(g, 0)); double[] r = new double[7]; for (int j = 0; j < 7; j++) r[j] = Pq.lng(g, j + 1); ra.add(r);
        });
        List<Long> mins = new ArrayList<>(); List<Double> evs = new ArrayList<>();
        Pq.read(lake.resolve("gold/minute_rates.parquet"), Pq.cols("minute", TS, "events", I64), g -> { mins.add(Pq.lng(g, 0)); evs.add((double) Pq.lng(g, 1)); });
        st.put("read_s", (System.nanoTime() - t) / 1e9);
        int n = pr.size();
        res.put("lang", "java"); res.put("n_pr", n);
        long[] ids = new long[n]; for (int i = 0; i < n; i++) ids[i] = (long) pr.get(i)[0];
        String[] cn = {"merged", "additions", "deletions", "changed_files", "commits", "comments", "review_comments", "hours_open", "hour", "repo_events", "is_member", "draft"};
        HashMap<String, double[]> F = new HashMap<>();
        for (int j = 0; j < cn.length; j++) F.put(cn[j], col(pr, j + 1));

        t = System.nanoTime();
        LinkedHashMap<String, Object> desc = new LinkedHashMap<>();
        for (String c : new String[]{"additions", "deletions", "changed_files", "commits", "comments", "hours_open"}) {
            double[] v = F.get(c), s = sorted(v);
            LinkedHashMap<String, Object> d = new LinkedHashMap<>();
            d.put("mean", mean(v)); d.put("std", stdDdof(v, 1.0)); d.put("q25", quantileSorted(s, 0.25)); d.put("q50", quantileSorted(s, 0.5)); d.put("q75", quantileSorted(s, 0.75));
            desc.put(c, d);
        }
        res.put("desc", desc);
        double[] size = new double[n]; for (int i = 0; i < n; i++) size[i] = Math.log1p(F.get("additions")[i] + F.get("deletions")[i]);
        LinkedHashMap<String, double[][]> pairs = new LinkedHashMap<>();
        pairs.put("log_size__hours_open", new double[][]{size, F.get("hours_open")});
        pairs.put("commits__changed_files", new double[][]{F.get("commits"), F.get("changed_files")});
        pairs.put("comments__hours_open", new double[][]{F.get("comments"), F.get("hours_open")});
        LinkedHashMap<String, Object> corr = new LinkedHashMap<>();
        for (var e : pairs.entrySet()) {
            double[] x = e.getValue()[0], y = e.getValue()[1];
            LinkedHashMap<String, Object> c = new LinkedHashMap<>(); c.put("pearson", pearson(x, y)); c.put("spearman", pearson(avgRanks(x), avgRanks(y))); corr.put(e.getKey(), c);
        }
        res.put("corr", corr);
        st.put("desc_corr_s", (System.nanoTime() - t) / 1e9);

        t = System.nanoTime();
        String[] feat = {"additions", "deletions", "changed_files", "commits", "comments", "review_comments"};
        double[][] xs = new double[feat.length][]; for (int j = 0; j < feat.length; j++) xs[j] = log1p(F.get(feat[j]));
        double[] y = log1p(F.get("hours_open"));
        int p = feat.length + 1;
        double[][] design = new double[p][]; design[0] = new double[n]; Arrays.fill(design[0], 1.0); for (int j = 1; j < p; j++) design[j] = xs[j - 1];
        double[] beta = qrSolve(design, y);
        double my = mean(y), ssr = 0, sst = 0;
        for (int i = 0; i < n; i++) { double fit = beta[0]; for (int j = 1; j < p; j++) fit += beta[j] * xs[j - 1][i]; ssr += (y[i] - fit) * (y[i] - fit); sst += (y[i] - my) * (y[i] - my); }
        LinkedHashMap<String, Object> coef = new LinkedHashMap<>(); coef.put("intercept", beta[0]);
        for (int j = 0; j < feat.length; j++) coef.put("log1p_" + feat[j], beta[j + 1]);
        LinkedHashMap<String, Object> ols = new LinkedHashMap<>(); ols.put("coef", coef); ols.put("r2", 1.0 - ssr / sst); res.put("ols", ols);
        st.put("ols_s", (System.nanoTime() - t) / 1e9);

        t = System.nanoTime();
        double[] hour = F.get("hour");
        double[][] l = new double[feat.length + 5][];
        for (int j = 0; j < feat.length; j++) l[j] = xs[j].clone();
        l[6] = log1p(F.get("repo_events")); l[7] = F.get("is_member").clone(); l[8] = F.get("draft").clone();
        l[9] = new double[n]; l[10] = new double[n];
        for (int i = 0; i < n; i++) { l[9][i] = Math.sin(2.0 * Math.PI * hour[i] / 24.0); l[10][i] = Math.cos(2.0 * Math.PI * hour[i] / 24.0); }
        List<String> names = new ArrayList<>(); for (String c : feat) names.add("log1p_" + c); names.addAll(List.of("log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos"));
        boolean[] test = new boolean[n], train = new boolean[n]; for (int i = 0; i < n; i++) { test[i] = ids[i] % 5 == 0; train[i] = !test[i]; }
        standardize(l, train);
        double[] yv = F.get("merged");
        int k = l.length + 1;
        int[] tr = java.util.stream.IntStream.range(0, n).filter(i -> train[i]).toArray(), te = java.util.stream.IntStream.range(0, n).filter(i -> test[i]).toArray();
        double[] w = new double[k]; int iters = 0; double nt = tr.length;
        for (int it = 1; it <= 100; it++) {
            double[] g = new double[k]; double[][] h = new double[k][k]; double[] row = new double[k];
            for (int i : tr) {
                row[0] = 1.0; for (int j = 1; j < k; j++) row[j] = l[j - 1][i];
                double z = 0; for (int j = 0; j < k; j++) z += w[j] * row[j];
                double pi = sig(z), r_ = pi - yv[i], wi = pi * (1.0 - pi);
                for (int a = 0; a < k; a++) { double xa = row[a]; g[a] += r_ * xa; for (int b = 0; b <= a; b++) h[a][b] += wi * xa * row[b]; }
            }
            for (int a = 0; a < k; a++) { g[a] /= nt; for (int b = 0; b <= a; b++) { h[a][b] /= nt; h[b][a] = h[a][b]; } }
            iters = it;
            double gmax = 0; for (double x : g) gmax = Math.max(gmax, Math.abs(x));
            if (gmax < 1e-13) break;
            double[] d = cholSolve(h, g);
            for (int a = 0; a < k; a++) w[a] -= d[a];
        }
        double[] pt = new double[te.length], yt = new double[te.length];
        for (int q = 0; q < te.length; q++) { int i = te[q]; double z = w[0]; for (int j = 1; j < k; j++) z += w[j] * l[j - 1][i]; pt[q] = sig(z); yt[q] = yv[i]; }
        double[] rk = avgRanks(pt); double n1 = 0, rsum = 0; for (int q = 0; q < yt.length; q++) if (yt[q] == 1.0) { n1++; rsum += rk[q]; }
        double n0 = yt.length - n1, auc = (rsum - n1 * (n1 + 1.0) / 2.0) / (n1 * n0), acc = 0;
        for (int q = 0; q < yt.length; q++) if ((pt[q] >= 0.5) == (yt[q] == 1.0)) acc++;
        acc /= yt.length; double rate = n1 / yt.length;
        LinkedHashMap<String, Object> cs = new LinkedHashMap<>(); cs.put("intercept", w[0]); for (int j = 0; j < names.size(); j++) cs.put(names.get(j), w[j + 1]);
        LinkedHashMap<String, Object> logit = new LinkedHashMap<>();
        logit.put("coef_std", cs); logit.put("iters", iters); logit.put("n_train", tr.length); logit.put("n_test", te.length); logit.put("test_auc", auc);
        logit.put("test_accuracy", acc); logit.put("test_majority_baseline", Math.max(rate, 1.0 - rate)); logit.put("test_merged_rate", rate);
        res.put("logit", logit);
        st.put("logit_s", (System.nanoTime() - t) / 1e9);

        t = System.nanoTime();
        String[] kc = {"push", "pr", "issues", "comment", "watch", "fork"};
        List<Integer> sel = new ArrayList<>(); for (int i = 0; i < ra.size(); i++) if (ra.get(i)[6] >= 20.0) sel.add(i);
        int m = sel.size(), d = kc.length;
        double[][] kx = new double[d][m]; for (int j = 0; j < d; j++) for (int q = 0; q < m; q++) kx[j][q] = Math.log1p(ra.get(sel.get(q))[j]);
        standardize(kx, null);
        List<double[]> cen = new ArrayList<>();
        for (String ln : Files.readAllLines(init, StandardCharsets.UTF_8)) { if (ln.isBlank()) continue; String[] pp = ln.split(","); double[] c = new double[pp.length]; for (int j = 0; j < pp.length; j++) c[j] = Double.parseDouble(pp[j].trim()); cen.add(c); }
        int kk = cen.size(); int[] lab = new int[m]; Arrays.fill(lab, -1); int conv = 0;
        for (int it = 1; it <= 50; it++) {
            int[] prev = lab.clone(); assign(kx, cen, lab, m, d);
            if (Arrays.equals(lab, prev) && conv == 0) conv = it - 1;
            double[][] sum = new double[kk][d]; int[] cnt = new int[kk];
            for (int q = 0; q < m; q++) { cnt[lab[q]]++; for (int j = 0; j < d; j++) sum[lab[q]][j] += kx[j][q]; }
            for (int c = 0; c < kk; c++) if (cnt[c] > 0) for (int j = 0; j < d; j++) cen.get(c)[j] = sum[c][j] / cnt[c];
        }
        double inertia = assign(kx, cen, lab, m, d); if (conv == 0) conv = 50;
        Integer[] order = new Integer[kk]; for (int i = 0; i < kk; i++) order[i] = i;
        Arrays.sort(order, (a, b) -> Double.compare(cen.get(a)[0], cen.get(b)[0]));
        int[] rank = new int[kk]; for (int r_ = 0; r_ < kk; r_++) rank[order[r_]] = r_;
        long[] sizes = new long[kk]; for (int q = 0; q < m; q++) sizes[rank[lab[q]]]++;
        StringBuilder csv = new StringBuilder("repo_name,cluster\n");
        for (int q = 0; q < m; q++) {
            String nm = ranames.get(sel.get(q)); if (nm == null) nm = "";
            if (nm.contains(",") || nm.contains("\"") || nm.contains("\n")) csv.append('"').append(nm.replace("\"", "\"\"")).append('"'); else csv.append(nm);
            csv.append(',').append(rank[lab[q]]).append('\n');
        }
        Files.createDirectories(out);
        writeSync(out.resolve("kmeans_labels.csv"), csv.toString().getBytes(StandardCharsets.UTF_8));
        List<Object> centers = new ArrayList<>(); for (int c : order) { List<Double> r_ = new ArrayList<>(); for (double x : cen.get(c)) r_.add(x); centers.add(r_); }
        List<Object> sz = new ArrayList<>(); for (long x : sizes) sz.add(x);
        LinkedHashMap<String, Object> km = new LinkedHashMap<>(); km.put("n_repos", m); km.put("centers_std", centers); km.put("sizes", sz); km.put("inertia", inertia); km.put("iters", conv);
        res.put("kmeans", km);
        st.put("kmeans_s", (System.nanoTime() - t) / 1e9);

        t = System.nanoTime();
        double[] ev = new double[evs.size()]; for (int i = 0; i < ev.length; i++) ev[i] = evs.get(i);
        double med = median(ev); double[] dev = new double[ev.length]; for (int i = 0; i < ev.length; i++) dev[i] = Math.abs(ev[i] - med);
        double mad = median(dev);
        if (mad == 0.0) throw new IllegalStateException("MAD = 0: anomaly z undefined (SEMANTICS 4)");
        List<Object> flagged = new ArrayList<>();
        for (int i = 0; i < ev.length; i++) {
            double z = (ev[i] - med) / (1.4826 * mad);
            if (Math.abs(z) > 3.5) { LinkedHashMap<String, Object> f = new LinkedHashMap<>(); f.put("minute", Etl.fmtUs(mins.get(i))); f.put("events", ev[i]); f.put("z", z); flagged.add(f); }
        }
        LinkedHashMap<String, Object> an = new LinkedHashMap<>(); an.put("minutes", ev.length); an.put("median", med); an.put("mad", mad); an.put("n_flagged", flagged.size()); an.put("flagged", flagged);
        res.put("anomaly", an);
        st.put("anomaly_s", (System.nanoTime() - t) / 1e9);
        res.put("stages", st); res.put("total_s", (System.nanoTime() - t0) / 1e9);
        writeSync(out.resolve("ds.json"), Etl.OM.writeValueAsBytes(res));
        Etl.fsync(out);
        LinkedHashMap<String, Object> o = new LinkedHashMap<>(); o.put("stage", "ds"); o.put("ok", true); o.put("total_s", res.get("total_s")); o.put("stages", st); o.put("stage_times", java.util.Map.of("ds_s", res.get("total_s")));
        return o;
    }

    static double assign(double[][] kx, List<double[]> cen, int[] lab, int m, int d) {
        double inertia = 0;
        for (int q = 0; q < m; q++) {
            int best = 0; double bd = Double.POSITIVE_INFINITY;
            for (int c = 0; c < cen.size(); c++) { double s = 0; double[] ce = cen.get(c); for (int j = 0; j < d; j++) { double x = kx[j][q] - ce[j]; s += x * x; } if (s < bd) { bd = s; best = c; } }
            lab[q] = best; inertia += bd;
        }
        return inertia;
    }
    static void writeSync(Path p, byte[] b) throws IOException {
        try (var f = new java.io.FileOutputStream(p.toFile())) { f.write(b); f.getFD().sync(); }
    }
}
