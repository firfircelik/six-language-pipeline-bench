"""GH Archive DS checker with PRE-REGISTERED tolerance bands (see DATASET.md section 3). check() returns [{name,status,detail}]."""
import csv, json, os
import numpy as np
import pyarrow.parquet as pq

BANDS = {  # written before any candidate result existed; changing a band after seeing results requires a PROTOCOL changelog entry
    "desc_rel": 1e-9, "corr_abs": 1e-9, "ols_coef_abs": 1e-7, "ols_r2_abs": 1e-9,
    "logit_coef_abs": 1e-6, "logit_grad_inf": 1e-7, "auc_abs": 1e-9,
    "kmeans_center_abs": 1e-6, "kmeans_inertia_rel": 1e-9, "anomaly_z_abs": 1e-9, "anomaly_stat_abs": 0.0,
}
FEATS = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"]


def _load(d):
    return json.load(open(os.path.join(d, "ds.json")))


def _labels(d):
    with open(os.path.join(d, "kmeans_labels.csv"), newline="") as f:
        r = csv.reader(f); next(r)
        return {a: int(b) for a, b in r}


def design(canonical):
    """Independent re-construction of the logistic design matrix from the canonical gold (DATASET.md 3.4)."""
    t = pq.read_table(os.path.join(canonical, "gold/pr_features.parquet")).sort_by("id")
    g = lambda c: np.asarray(t[c].to_numpy(zero_copy_only=False), dtype=float)
    cols = [np.log1p(g(c)) for c in FEATS] + [np.log1p(g("repo_events")), g("is_member"), g("draft"),
            np.sin(2 * np.pi * g("hour") / 24), np.cos(2 * np.pi * g("hour") / 24)]
    names = ["log1p_" + c for c in FEATS] + ["log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos"]
    ids = np.asarray(t["id"].to_numpy(zero_copy_only=False)); test = ids % 5 == 0
    X = np.column_stack(cols); mu, sd = X[~test].mean(0), X[~test].std(0)   # population std, train statistics
    Z = (X - mu) / sd
    return Z, g("merged"), test, names


def check(cand, ref, canonical, params, label="reference", oracle=False):
    res = []
    def add(n, ok, d=""): res.append({"name": f"ds vs {label}: {n}", "status": "PASS" if ok else "FAIL", "detail": d})
    try:
        c, r = _load(cand), _load(ref)
    except Exception as e:
        add("outputs readable", False, str(e)[:160]); return res
    add("n_pr exact", c["n_pr"] == r["n_pr"], f"{c['n_pr']} vs {r['n_pr']}")
    worst = 0.0
    for col, st in r["desc"].items():
        for k, v in st.items():
            cv = c["desc"][col][k]; worst = max(worst, abs(cv - v) / max(abs(v), abs(cv), 1e-300) if (cv != v) else 0.0)
    add(f"descriptive stats rel<={BANDS['desc_rel']:g}", worst <= BANDS["desc_rel"], f"max rel {worst:.2e}")
    w = max(abs(c["corr"][k][m] - r["corr"][k][m]) for k in r["corr"] for m in ("pearson", "spearman"))
    add(f"Pearson/Spearman abs<={BANDS['corr_abs']:g}", w <= BANDS["corr_abs"], f"max abs {w:.2e}")
    w = max(abs(c["ols"]["coef"][k] - v) for k, v in r["ols"]["coef"].items())
    add(f"OLS coefficients abs<={BANDS['ols_coef_abs']:g}", w <= BANDS["ols_coef_abs"], f"max abs {w:.2e}")
    add(f"OLS R2 abs<={BANDS['ols_r2_abs']:g}", abs(c["ols"]["r2"] - r["ols"]["r2"]) <= BANDS["ols_r2_abs"], f"{abs(c['ols']['r2'] - r['ols']['r2']):.2e}")
    cl, rl = c["logit"], r["logit"]
    add("logit n_train/n_test exact", (cl["n_train"], cl["n_test"]) == (rl["n_train"], rl["n_test"]), "")
    w = max(abs(cl["coef_std"][k] - v) for k, v in rl["coef_std"].items())
    add(f"logit coefficients abs<={BANDS['logit_coef_abs']:g}", w <= BANDS["logit_coef_abs"], f"max abs {w:.2e}")
    add(f"AUC abs<={BANDS['auc_abs']:g}", abs(cl["test_auc"] - rl["test_auc"]) <= BANDS["auc_abs"], f"{abs(cl['test_auc'] - rl['test_auc']):.2e}")
    add("accuracy exact", cl["test_accuracy"] == rl["test_accuracy"], f"{cl['test_accuracy']} vs {rl['test_accuracy']}")
    if not oracle:  # solver-independent optimality + self-consistency (computed from the canonical data, not from any implementation)
        Z, y, test, names = design(canonical)
        beta = np.array([cl["coef_std"]["intercept"]] + [cl["coef_std"][n] for n in names])
        A = np.column_stack([np.ones(len(Z)), Z]); tr = ~test
        p = 1 / (1 + np.exp(-(A[tr] @ beta)))
        g = np.abs(A[tr].T @ (p - y[tr]) / tr.sum()).max()
        add(f"logit gradient inf-norm<={BANDS['logit_grad_inf']:g} (recomputed on train set)", g <= BANDS["logit_grad_inf"], f"{g:.2e}")
        from scipy.stats import rankdata
        s = A[test] @ beta; yt = y[test]; rk = rankdata(s)   # average ranks = ties count 0.5
        npos = yt.sum(); auc = (rk[yt == 1].sum() - npos * (npos + 1) / 2) / (npos * (len(yt) - npos))
        add("reported AUC consistent with reported coefficients (avg-rank ties)", abs(auc - cl["test_auc"]) <= 1e-9, f"{abs(auc - cl['test_auc']):.2e}")
    ck, rk_ = c["kmeans"], r["kmeans"]
    add("kmeans sizes exact", ck["sizes"] == rk_["sizes"], f"{ck['sizes']} vs {rk_['sizes']}")
    w = max(abs(a - b) for x, y_ in zip(ck["centers_std"], rk_["centers_std"]) for a, b in zip(x, y_))
    add(f"kmeans centers abs<={BANDS['kmeans_center_abs']:g}", w <= BANDS["kmeans_center_abs"], f"{w:.2e}")
    add("kmeans inertia rel", abs(ck["inertia"] - rk_["inertia"]) / rk_["inertia"] <= BANDS["kmeans_inertia_rel"], "")
    try:
        lc, lr = _labels(cand), _labels(ref)
        same = lc == lr
        if not same and set(lc) == set(lr):  # identical partition up to label permutation?
            pairs = {}
            for k in lr: pairs.setdefault(lr[k], set()).add(lc[k])
            inv = {}
            for k in lr: inv.setdefault(lc[k], set()).add(lr[k])
            same = all(len(v) == 1 for v in pairs.values()) and all(len(v) == 1 for v in inv.values())
            add("kmeans assignments identical up to label permutation", same, "" if same else "partitions differ")
        else:
            add("kmeans assignments identical", same, f"{sum(lc.get(k) != v for k, v in lr.items())} repos differ")
    except Exception as e:
        add("kmeans labels readable", False, str(e)[:120])
    ca, ra = c["anomaly"], r["anomaly"]
    add("anomaly median/MAD/n exact", (ca["median"], ca["mad"], ca["minutes"], ca["n_flagged"]) == (ra["median"], ra["mad"], ra["minutes"], ra["n_flagged"]),
        f"{(ca['median'], ca['mad'], ca['n_flagged'])} vs {(ra['median'], ra['mad'], ra['n_flagged'])}")
    fc = {f["minute"]: f for f in ca["flagged"]}; fr = {f["minute"]: f for f in ra["flagged"]}
    zw = max([abs(fc[k]["z"] - v["z"]) for k, v in fr.items() if k in fc] or [0])
    add("anomaly flagged minutes identical, z within band", set(fc) == set(fr) and zw <= BANDS["anomaly_z_abs"], f"{sorted(fc)} vs {sorted(fr)}, z {zw:.1e}")
    return res
