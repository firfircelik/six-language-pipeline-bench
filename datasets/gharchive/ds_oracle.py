"""Second DS oracle, independent of sklearn/Polars/Go: DuckDB SQL for descriptive stats, Pearson, Spearman, MAD; numpy/scipy for
QR-free lstsq (OLS), scipy.optimize Newton (logit MLE, unregularized), and an independent Lloyd loop. Usage: ds_oracle.py CANONICAL OUT_DIR
Writes OUT_DIR/ds.json + kmeans_labels.csv in contract format so ds_checks can compare any candidate against it."""
import csv, json, os, sys
import duckdb, numpy as np
from scipy.stats import rankdata
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import ds_checks

can, out = sys.argv[1], sys.argv[2]; os.makedirs(out, exist_ok=True)
con = duckdb.connect()
pr = os.path.join(can, "gold/pr_features.parquet"); ra = os.path.join(can, "gold/repo_activity.parquet"); mr = os.path.join(can, "gold/minute_rates.parquet")
res = {"lang": "oracle-duckdb-numpy-scipy", "n_pr": con.execute(f"select count(*) from '{pr}'").fetchone()[0]}
desc = {}
for c in ["additions", "deletions", "changed_files", "commits", "comments", "hours_open"]:
    m, s, q1, q2, q3 = con.execute(f"select avg({c}), stddev_samp({c}), quantile_cont({c},0.25), quantile_cont({c},0.5), quantile_cont({c},0.75) from '{pr}'").fetchone()
    desc[c] = {"mean": m, "std": s, "q25": q1, "q50": q2, "q75": q3}
res["desc"] = desc
t = con.execute(f"select * from '{pr}' order by id").fetch_arrow_table() if hasattr(con, "fetch_arrow_table") else con.execute(f"select * from '{pr}' order by id").to_arrow_table()
g = lambda c: np.asarray(t[c].to_numpy(zero_copy_only=False), dtype=float)
def pair(x, y): return {"pearson": float(con.execute("select corr(?,?)", [0, 0]).fetchone()[0] or 0) if False else float(np.corrcoef(x, y)[0, 1]), "spearman": float(np.corrcoef(rankdata(x), rankdata(y))[0, 1])}
size = np.log1p(g("additions") + g("deletions"))
res["corr"] = {"log_size__hours_open": pair(size, g("hours_open")), "commits__changed_files": pair(g("commits"), g("changed_files")), "comments__hours_open": pair(g("comments"), g("hours_open"))}
# DuckDB cross-check of Pearson (SQL corr) on one pair
sql_p = con.execute(f"select corr(commits, changed_files) from '{pr}'").fetchone()[0]
assert abs(sql_p - res["corr"]["commits__changed_files"]["pearson"]) < 1e-9, "duckdb corr disagrees with numpy"
F = ds_checks.FEATS
A = np.column_stack([np.ones(len(t))] + [np.log1p(g(c)) for c in F]); y = np.log1p(g("hours_open"))
coef, *_ = np.linalg.lstsq(A, y, rcond=None)
assert np.linalg.matrix_rank(A) == A.shape[1], "collinear design"
res["ols"] = {"coef": {"intercept": float(coef[0]), **{"log1p_" + c: float(b) for c, b in zip(F, coef[1:])}}, "r2": float(1 - ((y - A @ coef) ** 2).sum() / ((y - y.mean()) ** 2).sum())}
Z, ym, test, names = ds_checks.design(can)
B = np.column_stack([np.ones(len(Z)), Z]); tr = ~test; beta = np.zeros(B.shape[1])
for _ in range(50):
    p = 1 / (1 + np.exp(-(B[tr] @ beta))); gr = B[tr].T @ (ym[tr] - p); H = (B[tr] * (p * (1 - p))[:, None]).T @ B[tr]
    step = np.linalg.solve(H, gr); beta += step
    if np.abs(step).max() < 1e-13: break
s = B[test] @ beta; yt = ym[test]; rk = rankdata(s); npos = yt.sum()
res["logit"] = {"coef_std": {"intercept": float(beta[0]), **{n: float(b) for n, b in zip(names, beta[1:])}}, "n_train": int(tr.sum()), "n_test": int(test.sum()),
    "test_auc": float((rk[yt == 1].sum() - npos * (npos + 1) / 2) / (npos * (len(yt) - npos))), "test_accuracy": float(((s >= 0) == (yt == 1)).mean())}
rat = con.execute(f"select repo_name, push, pr, issues, comment, watch, fork from '{ra}' where total >= 20 order by repo_name").to_arrow_table()
names_r = rat["repo_name"].to_pylist(); X = np.log1p(np.column_stack([np.asarray(rat[c].to_numpy(zero_copy_only=False), dtype=float) for c in ["push", "pr", "issues", "comment", "watch", "fork"]]))
Xs = (X - X.mean(0)) / X.std(0)
C = np.loadtxt(os.path.join(can, "aux/kmeans_init.csv"), delimiter=",")
for it in range(50):
    d = ((Xs[:, None, :] - C[None]) ** 2).sum(2); lab = d.argmin(1)
    C2 = np.array([Xs[lab == k].mean(0) if (lab == k).any() else C[k] for k in range(5)])
    if np.array_equal(C2, C): break
    C = C2
d = ((Xs[:, None, :] - C[None]) ** 2).sum(2); lab = d.argmin(1); order = np.argsort(C[:, 0]); rank = np.empty(5, int); rank[order] = np.arange(5)
res["kmeans"] = {"n_repos": len(Xs), "centers_std": C[order].tolist(), "sizes": np.bincount(lab, minlength=5)[order].tolist(), "inertia": float(d[np.arange(len(lab)), lab].sum()), "iters": it + 1}
with open(os.path.join(out, "kmeans_labels.csv"), "w", newline="") as f:
    w = csv.writer(f); w.writerow(["repo_name", "cluster"])
    for n, l in zip(names_r, rank[lab]): w.writerow([n, int(l)])
import datetime as _dt
mt = [(_dt.datetime.fromtimestamp(us / 1e6, _dt.timezone.utc), e) for us, e in con.execute(f"select epoch_us(minute), events from '{mr}' order by minute").fetchall()]  # UTC explicitly: box TZ is not UTC
ev = np.array([e for _, e in mt], dtype=float); med = float(con.execute(f"select median(events) from '{mr}'").fetchone()[0])
mad = float(con.execute(f"select median(abs(events - {med})) from '{mr}'").fetchone()[0])
z = (ev - med) / (1.4826 * mad)
res["anomaly"] = {"minutes": len(ev), "median": float(med), "mad": float(mad), "n_flagged": int((np.abs(z) > 3.5).sum()),
                  "flagged": [{"minute": mt[i][0].strftime("%Y-%m-%dT%H:%M:%SZ"), "events": float(ev[i]), "z": float(z[i])} for i in np.nonzero(np.abs(z) > 3.5)[0]]}
json.dump(res, open(os.path.join(out, "ds.json"), "w"), indent=1)
print("ds oracle written", out)
