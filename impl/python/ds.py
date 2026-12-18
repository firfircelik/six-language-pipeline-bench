"""Python reference data science on the gold tables (Polars + NumPy + SciPy + scikit-learn)."""
import argparse, json, os, sys, time
t0 = time.perf_counter()
ap = argparse.ArgumentParser()
ap.add_argument("--lake", required=True); ap.add_argument("--out", required=True); ap.add_argument("--workers", type=int, default=1); ap.add_argument("--init", required=True)
args = ap.parse_args()
os.environ["POLARS_MAX_THREADS"] = str(args.workers)  # must be set before polars is imported
import numpy as np
import polars as pl
from scipy.stats import spearmanr
from sklearn.linear_model import LinearRegression, LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import roc_auc_score
from sklearn.cluster import KMeans
t_import = time.perf_counter() - t0
lake = args.lake
from threadpoolctl import threadpool_limits
threadpool_limits(args.workers)
os.makedirs(args.out, exist_ok=True)
st = {"import_s": t_import}

t = time.perf_counter()
pr = pl.read_parquet(f"{lake}/gold/pr_features.parquet")
ra = pl.read_parquet(f"{lake}/gold/repo_activity.parquet")
mr = pl.read_parquet(f"{lake}/gold/minute_rates.parquet")
st["read_s"] = time.perf_counter() - t
out = {"lang": "python", "n_pr": pr.height}

t = time.perf_counter()
desc = {}
for c in ["additions", "deletions", "changed_files", "commits", "comments", "hours_open"]:
    v = pr[c].cast(pl.Float64).to_numpy()
    q = np.quantile(v, [.25, .5, .75])
    desc[c] = {"mean": float(v.mean()), "std": float(v.std(ddof=1)), "q25": float(q[0]), "q50": float(q[1]), "q75": float(q[2])}
out["desc"] = desc
f = lambda c: pr[c].cast(pl.Float64).to_numpy()
size = np.log1p(f("additions") + f("deletions"))
pairs = {"log_size__hours_open": (size, f("hours_open")), "commits__changed_files": (f("commits"), f("changed_files")),
         "comments__hours_open": (f("comments"), f("hours_open"))}
out["corr"] = {k: {"pearson": float(np.corrcoef(x, y)[0, 1]), "spearman": float(spearmanr(x, y).statistic)} for k, (x, y) in pairs.items()}
st["desc_corr_s"] = time.perf_counter() - t

t = time.perf_counter()
feat = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"]
X = np.column_stack([np.log1p(f(c)) for c in feat]); y = np.log1p(f("hours_open"))
ols = LinearRegression().fit(X, y)
coef = {"intercept": float(ols.intercept_)} | {"log1p_" + c: float(b) for c, b in zip(feat, ols.coef_)}
out["ols"] = {"coef": coef, "r2": float(ols.score(X, y))}
st["ols_s"] = time.perf_counter() - t

t = time.perf_counter()
hour = f("hour")
L = np.column_stack([X, np.log1p(f("repo_events")), f("is_member"), f("draft"), np.sin(2 * np.pi * hour / 24), np.cos(2 * np.pi * hour / 24)])
names = ["log1p_" + c for c in feat] + ["log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos"]
test = (pr["id"].to_numpy() % 5) == 0
sc = StandardScaler().fit(L[~test])
Ltr, Lte = sc.transform(L[~test]), sc.transform(L[test])
ytr, yte = f("merged")[~test], f("merged")[test]
lr = LogisticRegression(alpha=0.0, solver="newton-cholesky", tol=1e-12, max_iter=200).fit(Ltr, ytr)
p = lr.predict_proba(Lte)[:, 1]
out["logit"] = {"coef_std": {"intercept": float(lr.intercept_[0])} | {n: float(b) for n, b in zip(names, lr.coef_[0])},
                "iters": int(lr.n_iter_[0]), "n_train": int((~test).sum()), "n_test": int(test.sum()),
                "test_auc": float(roc_auc_score(yte, p)), "test_accuracy": float(((p >= 0.5) == (yte == 1)).mean()),
                "test_majority_baseline": float(max(yte.mean(), 1 - yte.mean())), "test_merged_rate": float(yte.mean())}
st["logit_s"] = time.perf_counter() - t

t = time.perf_counter()
kc = ["push", "pr", "issues", "comment", "watch", "fork"]
sel = ra.filter(pl.col("total") >= 20)
K = StandardScaler().fit_transform(np.log1p(sel.select(kc).to_numpy().astype(float)))
m = len(K); init = np.loadtxt(args.init, delimiter=",")
km = KMeans(n_clusters=5, init=init, n_init=1, max_iter=50, tol=0.0, algorithm="lloyd").fit(K)
o = np.argsort(km.cluster_centers_[:, 0])
rank = np.empty(5, dtype=int); rank[o] = np.arange(5)
pl.DataFrame({"repo_name": sel["repo_name"], "cluster": rank[km.labels_]}).write_csv(os.path.join(args.out, "kmeans_labels.csv"))
out["kmeans"] = {"n_repos": m, "centers_std": km.cluster_centers_[o].tolist(), "sizes": np.bincount(km.labels_, minlength=5)[o].tolist(),
                 "inertia": float(km.inertia_), "iters": int(km.n_iter_)}
st["kmeans_s"] = time.perf_counter() - t

t = time.perf_counter()
ev = mr["events"].cast(pl.Float64).to_numpy()
med = float(np.median(ev)); mad = float(np.median(np.abs(ev - med)))
z = (ev - med) / (1.4826 * mad)
fl = np.where(np.abs(z) > 3.5)[0]
out["anomaly"] = {"minutes": len(ev), "median": med, "mad": mad, "n_flagged": int(len(fl)),
                  "flagged": [{"minute": mr["minute"][int(i)].strftime("%Y-%m-%dT%H:%M:%SZ"), "events": float(ev[i]), "z": float(z[i])} for i in fl]}
st["anomaly_s"] = time.perf_counter() - t
out["stages"] = st
out["total_s"] = time.perf_counter() - t0
with open(os.path.join(args.out, "ds.json"), "w") as f_:
    json.dump(out, f_, indent=1); f_.flush(); os.fsync(f_.fileno())
print(json.dumps({"stage": "ds", "ok": True, "total_s": out["total_s"], "stages": st, "stage_times": {"ds_s": out["total_s"]}}))
