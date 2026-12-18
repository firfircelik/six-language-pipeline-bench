#!/usr/bin/env python3
"""Synthetic known-answer set for the gharchive DS stage (validates the CHECKERS and the ORACLE, independent of any real data).
  known_answer.py make  DIR              write a canonical-shaped gold dir with planted truth (+ aux/kmeans_init.csv)
  known_answer.py check DIR OUT [OUT..]  assert each candidate's ds.json against the planted truth (exit 1 on failure)
Planted truth: (1) OLS target is an EXACT linear function of the log1p features -> coefficients recovered, R2 == 1;
(2) one planted spike in a minute series whose median/MAD are known -> exactly that minute flagged, z known in closed form;
(3) five separated clusters of 100 repos -> all labels recovered, cluster sizes [100]*5, inertia identical across impls."""
import json, os, sys
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
import datetime as dt

TRUE = {"intercept": 1.5, "log1p_additions": 0.3, "log1p_deletions": -0.2, "log1p_changed_files": 0.1, "log1p_commits": 0.05, "log1p_comments": 0.02, "log1p_review_comments": 0.01}
FEAT = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"]


def make(d):
    rng = np.random.default_rng(7); n = 3000
    cols = {c: rng.integers(0, 400, n).astype(np.int64) for c in FEAT}
    yv = TRUE["intercept"] + sum(TRUE["log1p_" + c] * np.log1p(cols[c]) for c in FEAT)
    ids = np.arange(1000, 1000 + n, dtype=np.int64)
    pr = pa.table({"id": ids, "repo_name": pa.array([f"o/r{i % 50}" for i in range(n)], pa.large_string()), "merged": rng.random(n) < 0.5, **cols,
                   "hours_open": np.expm1(yv), "hour": rng.integers(0, 12, n).astype(np.int32), "repo_events": rng.integers(1, 500, n).astype(np.int64),
                   "is_member": rng.random(n) < 0.3, "draft": rng.random(n) < 0.1})
    base = [(8, 4, 4, 4, 4, 4), (30, 4, 4, 4, 4, 4), (60, 60, 4, 4, 4, 4), (100, 4, 60, 60, 4, 4), (200, 4, 4, 4, 100, 80)]
    rows = []
    for c, b in enumerate(base):
        for i in range(100):
            v = [x + (i % 3) for x in b]; rows.append((f"c{c}/repo{i}", *v))
    ra = pa.table({"repo_name": pa.array([r[0] for r in rows], pa.large_string()), **{k: np.array([r[j + 1] for r in rows], dtype=np.int64) for j, k in enumerate(["push", "pr", "issues", "comment", "watch", "fork"])}})
    ra = ra.append_column("total", pa.array(np.array([sum(r[1:]) for r in rows], dtype=np.int64)))
    t0 = dt.datetime(2025, 9, 3, 0, 0, tzinfo=dt.timezone.utc); ev = np.array([100 + (i % 5) for i in range(720)], dtype=np.int64); ev[400] = 5000
    mr = pa.table({"minute": pa.array([t0 + dt.timedelta(minutes=i) for i in range(720)], pa.timestamp("us", tz="UTC")), "events": ev})
    os.makedirs(f"{d}/gold", exist_ok=True); os.makedirs(f"{d}/aux", exist_ok=True)
    for name, t in (("pr_features", pr), ("repo_activity", ra), ("minute_rates", mr)): pq.write_table(t, f"{d}/gold/{name}.parquet")
    K = np.log1p(np.column_stack([ra[k].to_numpy() for k in ["push", "pr", "issues", "comment", "watch", "fork"]]).astype(float))
    Z = (K - K.mean(0)) / K.std(0); init = np.array([Z[c * 100] for c in range(5)]); np.savetxt(f"{d}/aux/kmeans_init.csv", init, delimiter=",", fmt="%.17g")
    print("synthetic known-answer set written to", d)


def check(d, outs):
    ok_all = True
    for out in outs:
        ds = json.load(open(f"{out}/ds.json")); res = []
        def add(n, ok, det=""): res.append((n, ok, det))
        coef = ds["ols"]["coef"]; worst = max(abs(coef[k] - v) for k, v in TRUE.items())
        add("OLS recovers planted coefficients (abs <= 1e-9)", worst <= 1e-9, f"worst {worst:.2e}")
        add("OLS R2 == 1 (abs <= 1e-12)", abs(ds["ols"]["r2"] - 1) <= 1e-12, f"{ds['ols']['r2']}")
        an = ds["anomaly"]; z_true = (5000 - 102) / (1.4826 * 1.0)
        add("exactly the planted minute flagged", an["n_flagged"] == 1 and an["flagged"][0]["minute"] == "2025-09-03T06:40:00Z", str(an["flagged"]))
        add("median=102 MAD=1 and z closed form", an["median"] == 102 and an["mad"] == 1 and abs(an["flagged"][0]["z"] - z_true) < 1e-9, f"{an['median']} {an['mad']} z={an['flagged'][0]['z']} vs {z_true}")
        km = ds["kmeans"]; lab = open(f"{out}/kmeans_labels.csv").read().strip().splitlines()[1:]
        lab = {a.split(",")[0]: int(a.split(",")[1]) for a in lab}
        add("kmeans sizes [100]*5", km["sizes"] == [100] * 5, str(km["sizes"]))
        add("kmeans labels == planted clusters (ordered by center[0])", all(lab[f"c{c}/repo{i}"] == c for c in range(5) for i in range(100)), "")
        for n, ok, det in res:
            print(("PASS" if ok else "FAIL"), os.path.basename(out.rstrip("/")), n, det); ok_all &= ok
    sys.exit(0 if ok_all else 1)


if __name__ == "__main__":
    if sys.argv[1] == "make": make(sys.argv[2])
    else: check(sys.argv[2], sys.argv[3:])
