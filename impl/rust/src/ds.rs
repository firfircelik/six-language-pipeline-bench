//! DS stage on the frozen canonical gold (SEMANTICS.md section 4). float64 everywhere, single-threaded linear algebra (faer, Par::Seq) for determinism.
use crate::pq::*;
use arrow::array::Array;
use faer::Mat;
use faer::linalg::solvers::{Solve, SolveLstsq};
use serde_json::{json, Map, Value as J};
use std::io::Write;
use std::path::Path;
use std::time::Instant;

type R<T> = Result<T, String>;

fn mean(v: &[f64]) -> f64 { v.iter().sum::<f64>() / v.len() as f64 }
fn std_ddof(v: &[f64], ddof: f64) -> f64 { let m = mean(v); (v.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / (v.len() as f64 - ddof)).sqrt() }
/// numpy default (type 7) linear interpolation, numpy's lerp form
fn quantile_sorted(s: &[f64], q: f64) -> f64 {
    let h = (s.len() - 1) as f64 * q;
    let lo = h.floor() as usize;
    let hi = (lo + 1).min(s.len() - 1);
    let t = h - lo as f64;
    let (a, b) = (s[lo], s[hi]);
    if t >= 0.5 { b - (b - a) * (1.0 - t) } else { a + (b - a) * t }
}
fn sorted(v: &[f64]) -> Vec<f64> { let mut s = v.to_vec(); s.sort_by(|a, b| a.total_cmp(b)); s }
fn median(v: &[f64]) -> f64 { let s = sorted(v); let n = s.len(); if n % 2 == 1 { s[n / 2] } else { (s[n / 2 - 1] + s[n / 2]) / 2.0 } }
fn pearson(x: &[f64], y: &[f64]) -> f64 {
    let (mx, my) = (mean(x), mean(y));
    let (mut sxy, mut sxx, mut syy) = (0.0, 0.0, 0.0);
    for i in 0..x.len() { let (a, b) = (x[i] - mx, y[i] - my); sxy += a * b; sxx += a * a; syy += b * b; }
    sxy / (sxx * syy).sqrt()
}
/// average ranks (1-based), ties share the mean rank
fn avg_ranks(v: &[f64]) -> Vec<f64> {
    let mut idx: Vec<usize> = (0..v.len()).collect();
    idx.sort_by(|&a, &b| v[a].total_cmp(&v[b]));
    let mut r = vec![0.0; v.len()];
    let mut i = 0;
    while i < idx.len() {
        let mut j = i;
        while j + 1 < idx.len() && v[idx[j + 1]] == v[idx[i]] { j += 1; }
        let avg = (i + j) as f64 / 2.0 + 1.0;
        for k in i..=j { r[idx[k]] = avg; }
        i = j + 1;
    }
    r
}
fn standardize_cols(cols: &mut [Vec<f64>], fit_mask: Option<&[bool]>) {
    for c in cols.iter_mut() {
        let fit: Vec<f64> = match fit_mask { Some(m) => c.iter().zip(m).filter(|(_, k)| **k).map(|(x, _)| *x).collect(), None => c.clone() };
        let m = mean(&fit);
        let mut s = std_ddof(&fit, 0.0);
        if s == 0.0 { s = 1.0; } // sklearn StandardScaler convention for constant columns
        for x in c.iter_mut() { *x = (*x - m) / s; }
    }
}

pub fn run(lake: &Path, out: &Path, init: &Path, _workers: usize) -> R<J> {
    faer::set_global_parallelism(faer::Par::Seq);
    let t0 = Instant::now();
    let mut st = Map::new();
    let e = |x: std::io::Error| x.to_string();
    let t = Instant::now();
    let pr = read_all(&lake.join("gold/pr_features.parquet")).map_err(e)?;
    let ra = read_all(&lake.join("gold/repo_activity.parquet")).map_err(e)?;
    let mr = read_all(&lake.join("gold/minute_rates.parquet")).map_err(e)?;
    let fcol = |bs: &[arrow::record_batch::RecordBatch], c: &str| -> Vec<f64> {
        let mut v = Vec::new();
        for b in bs { let a = col_f64(b, c); for i in 0..a.len() { v.push(a.value(i)); } }
        v
    };
    let f = |c: &str| fcol(&pr, c);
    let mut ids: Vec<i64> = Vec::new();
    for b in &pr { let a = col_i64(b, "id"); for i in 0..a.len() { ids.push(a.value(i)); } }
    st.insert("read_s".into(), json!(t.elapsed().as_secs_f64()));
    let n = ids.len();
    let mut out_j = Map::new();
    out_j.insert("lang".into(), json!("rust"));
    out_j.insert("n_pr".into(), json!(n));

    let t = Instant::now();
    let mut desc = Map::new();
    for c in ["additions", "deletions", "changed_files", "commits", "comments", "hours_open"] {
        let v = f(c);
        let s = sorted(&v);
        desc.insert(c.into(), json!({"mean": mean(&v), "std": std_ddof(&v, 1.0), "q25": quantile_sorted(&s, 0.25), "q50": quantile_sorted(&s, 0.5), "q75": quantile_sorted(&s, 0.75)}));
    }
    out_j.insert("desc".into(), J::Object(desc));
    let size: Vec<f64> = f("additions").iter().zip(f("deletions")).map(|(a, d)| (a + d).ln_1p()).collect();
    let pairs = [("log_size__hours_open", size.clone(), f("hours_open")), ("commits__changed_files", f("commits"), f("changed_files")),
                 ("comments__hours_open", f("comments"), f("hours_open"))];
    let mut corr = Map::new();
    for (k, x, y) in &pairs {
        corr.insert((*k).into(), json!({"pearson": pearson(x, y), "spearman": pearson(&avg_ranks(x), &avg_ranks(y))}));
    }
    out_j.insert("corr".into(), J::Object(corr));
    st.insert("desc_corr_s".into(), json!(t.elapsed().as_secs_f64()));

    // OLS via Householder QR (faer); rank deficiency => error
    let t = Instant::now();
    let feat = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"];
    let xs: Vec<Vec<f64>> = feat.iter().map(|c| f(c).iter().map(|x| x.ln_1p()).collect()).collect();
    let y: Vec<f64> = f("hours_open").iter().map(|x| x.ln_1p()).collect();
    let p = feat.len() + 1;
    let xm = Mat::<f64>::from_fn(n, p, |i, j| if j == 0 { 1.0 } else { xs[j - 1][i] });
    let ym = Mat::<f64>::from_fn(n, 1, |i, _| y[i]);
    let qr = xm.qr();
    let r = qr.R();
    let rmax = (0..p).map(|i| r[(i, i)].abs()).fold(0.0, f64::max);
    if (0..p).any(|i| r[(i, i)].abs() <= 1e-10 * rmax) { return Err("OLS design is rank deficient (SEMANTICS 4: fail, no pseudo-inverse)".into()); }
    let beta = qr.solve_lstsq(&ym);
    let my = mean(&y);
    let (mut ssr, mut sst) = (0.0, 0.0);
    for i in 0..n {
        let mut fit = beta[(0, 0)];
        for j in 1..p { fit += beta[(j, 0)] * xs[j - 1][i]; }
        ssr += (y[i] - fit).powi(2); sst += (y[i] - my).powi(2);
    }
    let mut coef = Map::new();
    coef.insert("intercept".into(), json!(beta[(0, 0)]));
    for (j, c) in feat.iter().enumerate() { coef.insert(format!("log1p_{c}"), json!(beta[(j + 1, 0)])); }
    out_j.insert("ols".into(), json!({"coef": coef, "r2": 1.0 - ssr / sst}));
    st.insert("ols_s".into(), json!(t.elapsed().as_secs_f64()));

    // Logistic regression: unpenalized MLE, Newton with Cholesky (faer), train-standardized features
    let t = Instant::now();
    let hour = f("hour");
    let mut l: Vec<Vec<f64>> = xs.clone();
    l.push(f("repo_events").iter().map(|x| x.ln_1p()).collect());
    l.push(f("is_member")); l.push(f("draft"));
    l.push(hour.iter().map(|h| (2.0 * std::f64::consts::PI * h / 24.0).sin()).collect());
    l.push(hour.iter().map(|h| (2.0 * std::f64::consts::PI * h / 24.0).cos()).collect());
    let names: Vec<String> = feat.iter().map(|c| format!("log1p_{c}")).chain(["log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos"].iter().map(|s| s.to_string())).collect();
    let test: Vec<bool> = ids.iter().map(|i| i % 5 == 0).collect();
    let train: Vec<bool> = test.iter().map(|t| !t).collect();
    standardize_cols(&mut l, Some(&train));
    let yv = f("merged");
    let k = l.len() + 1;
    let tr: Vec<usize> = (0..n).filter(|&i| train[i]).collect();
    let te: Vec<usize> = (0..n).filter(|&i| test[i]).collect();
    let row = |i: usize, j: usize| if j == 0 { 1.0 } else { l[j - 1][i] };
    let mut w = vec![0.0; k];
    let mut iters = 0;
    let sig = |z: f64| if z >= 0.0 { 1.0 / (1.0 + (-z).exp()) } else { let e = z.exp(); e / (1.0 + e) };
    let nt = tr.len() as f64;
    for it in 1..=100 {
        let mut g = vec![0.0; k];
        let mut h = Mat::<f64>::zeros(k, k);
        for &i in &tr {
            let z: f64 = (0..k).map(|j| w[j] * row(i, j)).sum();
            let pi = sig(z);
            let r_ = pi - yv[i];
            let wi = pi * (1.0 - pi);
            for a in 0..k {
                let xa = row(i, a);
                g[a] += r_ * xa;
                for b in 0..=a { h[(a, b)] += wi * xa * row(i, b); }
            }
        }
        for a in 0..k { g[a] /= nt; for b in 0..=a { h[(a, b)] /= nt; h[(b, a)] = h[(a, b)]; } }
        iters = it;
        let gmax = g.iter().fold(0.0f64, |m, x| m.max(x.abs()));
        if gmax < 1e-13 { break; }
        let llt = h.llt(faer::Side::Lower).map_err(|_| "logit Hessian not positive definite (separation?)".to_string())?;
        let gm = Mat::<f64>::from_fn(k, 1, |i, _| g[i]);
        let d = llt.solve(&gm);
        for a in 0..k { w[a] -= d[(a, 0)]; }
    }
    let pt: Vec<f64> = te.iter().map(|&i| sig((0..k).map(|j| w[j] * row(i, j)).sum())).collect();
    let yt: Vec<f64> = te.iter().map(|&i| yv[i]).collect();
    let rk = avg_ranks(&pt);
    let n1 = yt.iter().filter(|&&v| v == 1.0).count() as f64;
    let n0 = yt.len() as f64 - n1;
    let rsum: f64 = rk.iter().zip(&yt).filter(|(_, v)| **v == 1.0).map(|(r, _)| r).sum();
    let auc = (rsum - n1 * (n1 + 1.0) / 2.0) / (n1 * n0);
    let acc = pt.iter().zip(&yt).filter(|(p, y)| (**p >= 0.5) == (**y == 1.0)).count() as f64 / yt.len() as f64;
    let rate = n1 / yt.len() as f64;
    let mut cs = Map::new();
    cs.insert("intercept".into(), json!(w[0]));
    for (j, nm) in names.iter().enumerate() { cs.insert(nm.clone(), json!(w[j + 1])); }
    out_j.insert("logit".into(), json!({"coef_std": cs, "iters": iters, "n_train": tr.len(), "n_test": te.len(), "test_auc": auc,
        "test_accuracy": acc, "test_majority_baseline": rate.max(1.0 - rate), "test_merged_rate": rate}));
    st.insert("logit_s".into(), json!(t.elapsed().as_secs_f64()));

    // K-means: Lloyd, centers from file, exactly 50 iterations, ties -> lowest index, empty cluster keeps its center
    let t = Instant::now();
    let kc = ["push", "pr", "issues", "comment", "watch", "fork"];
    let total = fcol(&ra, "total");
    let mut names_r: Vec<String> = Vec::new();
    for b in &ra { let a = col_str(b, "repo_name"); for i in 0..a.len() { names_r.push(a.value(i).to_string()); } }
    let sel: Vec<usize> = (0..total.len()).filter(|&i| total[i] >= 20.0).collect();
    let mut kx: Vec<Vec<f64>> = kc.iter().map(|c| { let v = fcol(&ra, c); sel.iter().map(|&i| v[i].ln_1p()).collect() }).collect();
    standardize_cols(&mut kx, None);
    let m = sel.len();
    let txt = std::fs::read_to_string(init).map_err(e)?;
    let mut cen: Vec<Vec<f64>> = txt.lines().filter(|l| !l.trim().is_empty()).map(|l| l.split(',').map(|x| x.trim().parse::<f64>().unwrap()).collect()).collect();
    let kk = cen.len();
    let assign = |cen: &Vec<Vec<f64>>, lab: &mut Vec<usize>| -> f64 {
        let mut inertia = 0.0;
        for i in 0..m {
            let (mut best, mut bd) = (0usize, f64::INFINITY);
            for (c, ce) in cen.iter().enumerate() {
                let d: f64 = (0..kc.len()).map(|j| (kx[j][i] - ce[j]).powi(2)).sum();
                if d < bd { bd = d; best = c; }
            }
            lab[i] = best; inertia += bd;
        }
        inertia
    };
    let mut lab = vec![usize::MAX; m];
    let mut conv_iter = 0;
    for it in 1..=50 {
        let prev = lab.clone();
        assign(&cen, &mut lab);
        if lab == prev && conv_iter == 0 { conv_iter = it - 1; }
        let mut sum = vec![vec![0.0; kc.len()]; kk];
        let mut cnt = vec![0usize; kk];
        for i in 0..m { cnt[lab[i]] += 1; for j in 0..kc.len() { sum[lab[i]][j] += kx[j][i]; } }
        for c in 0..kk { if cnt[c] > 0 { for j in 0..kc.len() { cen[c][j] = sum[c][j] / cnt[c] as f64; } } }
    }
    let inertia = assign(&cen, &mut lab);
    if conv_iter == 0 { conv_iter = 50; }
    let mut order: Vec<usize> = (0..kk).collect();
    order.sort_by(|&a, &b| cen[a][0].total_cmp(&cen[b][0]));
    let mut rank = vec![0usize; kk];
    for (r_, &c) in order.iter().enumerate() { rank[c] = r_; }
    let mut sizes = vec![0usize; kk];
    for &l_ in &lab { sizes[rank[l_]] += 1; }
    let mut csv = String::from("repo_name,cluster\n");
    for (ii, &i) in sel.iter().enumerate() {
        let nm = &names_r[i];
        if nm.contains(',') || nm.contains('"') || nm.contains('\n') { csv.push_str(&format!("\"{}\"", nm.replace('"', "\"\""))); } else { csv.push_str(nm); }
        csv.push_str(&format!(",{}\n", rank[lab[ii]]));
    }
    std::fs::create_dir_all(out).map_err(e)?;
    write_sync(&out.join("kmeans_labels.csv"), csv.as_bytes()).map_err(e)?;
    out_j.insert("kmeans".into(), json!({"n_repos": m, "centers_std": order.iter().map(|&c| cen[c].clone()).collect::<Vec<_>>(), "sizes": sizes,
        "inertia": inertia, "iters": conv_iter}));
    st.insert("kmeans_s".into(), json!(t.elapsed().as_secs_f64()));

    // MAD anomaly detection
    let t = Instant::now();
    let ev = fcol(&mr, "events");
    let mut mins: Vec<i64> = Vec::new();
    for b in &mr { let a = col_ts(b, "minute"); for i in 0..a.len() { mins.push(a.value(i)); } }
    let med = median(&ev);
    let mad = median(&ev.iter().map(|x| (x - med).abs()).collect::<Vec<_>>());
    if mad == 0.0 { return Err("MAD = 0: anomaly z undefined (SEMANTICS 4)".into()); }
    let mut flagged = Vec::new();
    for i in 0..ev.len() {
        let z = (ev[i] - med) / (1.4826 * mad);
        if z.abs() > 3.5 {
            let ts = chrono::DateTime::from_timestamp_micros(mins[i]).unwrap().format("%Y-%m-%dT%H:%M:%SZ").to_string();
            flagged.push(json!({"minute": ts, "events": ev[i], "z": z}));
        }
    }
    out_j.insert("anomaly".into(), json!({"minutes": ev.len(), "median": med, "mad": mad, "n_flagged": flagged.len(), "flagged": flagged}));
    st.insert("anomaly_s".into(), json!(t.elapsed().as_secs_f64()));
    out_j.insert("stages".into(), J::Object(st.clone()));
    out_j.insert("total_s".into(), json!(t0.elapsed().as_secs_f64()));
    write_sync(&out.join("ds.json"), serde_json::to_string_pretty(&J::Object(out_j.clone())).unwrap().as_bytes()).map_err(e)?;
    std::fs::File::open(out).and_then(|d| d.sync_all()).map_err(e)?;
    Ok(json!({"stage": "ds", "ok": true, "total_s": t0.elapsed().as_secs_f64(), "stages": st, "stage_times": {"ds_s": t0.elapsed().as_secs_f64()}}))
}

fn write_sync(p: &Path, b: &[u8]) -> std::io::Result<()> {
    let mut f = std::fs::File::create(p)?;
    f.write_all(b)?;
    f.sync_all()
}
