"""Python LANGUAGE-NATIVE DS on the gold tables: pure Python (math, statistics-free hand code), pyarrow only as the Parquet codec.
Definitions mirror impl/python/ds.py: numpy linear quantile, sample std, average-rank Spearman, OLS (normal equations, solved by
Gauss-Jordan), train-standardized unpenalized Newton logistic regression (tol 1e-12, max 200), Mann-Whitney AUC,
Lloyd k-means (50 iterations, tol 0, final assignment, clusters ranked by standardized center[0]), MAD with 1.4826."""
import argparse, csv, json, math, os, time
t0 = time.perf_counter()
import pyarrow.parquet as pq   # format codec only

ap = argparse.ArgumentParser()
ap.add_argument("--lake", required=True); ap.add_argument("--out", required=True); ap.add_argument("--workers", type=int, default=1); ap.add_argument("--init", required=True)
args = ap.parse_args()
os.makedirs(args.out, exist_ok=True)
st = {"import_s": time.perf_counter() - t0}


def cols(path):
    t = pq.read_table(path)
    return {n: t.column(n).to_pylist() for n in t.column_names}, t


t = time.perf_counter()
PR, _ = cols(f"{args.lake}/gold/pr_features.parquet")
RA, _ = cols(f"{args.lake}/gold/repo_activity.parquet")
MR, MRT = cols(f"{args.lake}/gold/minute_rates.parquet")
st["read_s"] = time.perf_counter() - t
n = len(PR["id"])
out = {"lang": "python-native", "n_pr": n}
f = {c: [float(v) for v in PR[c]] for c in ["additions", "deletions", "changed_files", "commits", "comments", "review_comments",
                                            "hours_open", "hour", "repo_events", "is_member", "draft", "merged"]}


def quantile_linear(v, q):
    s = sorted(v); m = len(s)
    pos = q * (m - 1); lo = math.floor(pos); hi = min(lo + 1, m - 1); g = pos - lo
    return s[lo] + (s[hi] - s[lo]) * g if g >= 0.5 else s[hi] - (s[hi] - s[lo]) * (1 - g)   # numpy _lerp


def mean(v):
    return math.fsum(v) / len(v)


t = time.perf_counter()
desc = {}
for c in ["additions", "deletions", "changed_files", "commits", "comments", "hours_open"]:
    v = f[c]; mu = mean(v)
    desc[c] = {"mean": mu, "std": math.sqrt(math.fsum((x - mu) ** 2 for x in v) / (len(v) - 1)),
               "q25": quantile_linear(v, .25), "q50": quantile_linear(v, .5), "q75": quantile_linear(v, .75)}
out["desc"] = desc


def pearson(x, y):
    mx, my = mean(x), mean(y)
    sxy = math.fsum((a - mx) * (b - my) for a, b in zip(x, y))
    return sxy / math.sqrt(math.fsum((a - mx) ** 2 for a in x) * math.fsum((b - my) ** 2 for b in y))


def ranks(v):
    order = sorted(range(len(v)), key=v.__getitem__)
    r = [0.0] * len(v); i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and v[order[j + 1]] == v[order[i]]:
            j += 1
        avg = (i + j) / 2 + 1
        for k in range(i, j + 1):
            r[order[k]] = avg
        i = j + 1
    return r


size = [math.log1p(a + d) for a, d in zip(f["additions"], f["deletions"])]
pairs = {"log_size__hours_open": (size, f["hours_open"]), "commits__changed_files": (f["commits"], f["changed_files"]),
         "comments__hours_open": (f["comments"], f["hours_open"])}
out["corr"] = {k: {"pearson": pearson(x, y), "spearman": pearson(ranks(x), ranks(y))} for k, (x, y) in pairs.items()}
st["desc_corr_s"] = time.perf_counter() - t


def solve(A, b):
    """Gauss-Jordan with partial pivoting on a copy; raises on a singular pivot."""
    m = len(b); M = [row[:] + [b[i]] for i, row in enumerate(A)]
    for c in range(m):
        piv = max(range(c, m), key=lambda r: abs(M[r][c]))
        if abs(M[piv][c]) < 1e-300:
            raise ArithmeticError("singular system")
        M[c], M[piv] = M[piv], M[c]
        pv = M[c][c]
        M[c] = [x / pv for x in M[c]]
        for r in range(m):
            if r != c and M[r][c] != 0.0:
                fac = M[r][c]
                M[r] = [x - fac * y for x, y in zip(M[r], M[c])]
    return [M[i][m] for i in range(m)]


def lstsq(X, y):
    p = len(X[0])
    G = [[math.fsum(r[i] * r[j] for r in X) for j in range(p)] for i in range(p)]
    b = [math.fsum(r[i] * yy for r, yy in zip(X, y)) for i in range(p)]
    return solve(G, b)


t = time.perf_counter()
feat = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"]
L1 = {c: [math.log1p(v) for v in f[c]] for c in feat + ["hours_open", "repo_events"]}
X = [[1.0] + [L1[c][i] for c in feat] for i in range(n)]
y = L1["hours_open"]
beta = lstsq(X, y)
coef = {"intercept": beta[0]} | {"log1p_" + c: b for c, b in zip(feat, beta[1:])}
my = mean(y)
sst = math.fsum((v - my) ** 2 for v in y)
sse = math.fsum((yy - math.fsum(b * x for b, x in zip(beta, row))) ** 2 for row, yy in zip(X, y))
out["ols"] = {"coef": coef, "r2": 1 - sse / sst}
st["ols_s"] = time.perf_counter() - t

t = time.perf_counter()
L = [[L1[c][i] for c in feat] + [L1["repo_events"][i], f["is_member"][i], f["draft"][i],
     math.sin(2 * math.pi * f["hour"][i] / 24), math.cos(2 * math.pi * f["hour"][i] / 24)] for i in range(n)]
names = ["log1p_" + c for c in feat] + ["log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos"]
test = [(pid % 5) == 0 for pid in PR["id"]]
tr = [i for i in range(n) if not test[i]]; te = [i for i in range(n) if test[i]]
k = len(names)
mu = [mean([L[i][j] for i in tr]) for j in range(k)]
sd = []
for j in range(k):   # StandardScaler: population std, 0 -> 1
    v = math.sqrt(math.fsum((L[i][j] - mu[j]) ** 2 for i in tr) / len(tr))
    sd.append(v if v != 0 else 1.0)
Ztr = [[1.0] + [(L[i][j] - mu[j]) / sd[j] for j in range(k)] for i in tr]
Zte = [[1.0] + [(L[i][j] - mu[j]) / sd[j] for j in range(k)] for i in te]
ytr = [f["merged"][i] for i in tr]; yte = [f["merged"][i] for i in te]
p1 = k + 1
w = [0.0] * p1
iters = 0
for it in range(200):
    iters = it + 1
    g = [0.0] * p1
    H = [[0.0] * p1 for _ in range(p1)]
    for z, yy in zip(Ztr, ytr):
        eta = math.fsum(a * b for a, b in zip(w, z))
        pr_ = 1 / (1 + math.exp(-eta)) if eta >= 0 else math.exp(eta) / (1 + math.exp(eta))
        d = pr_ - yy; s = pr_ * (1 - pr_)
        for a in range(p1):
            g[a] += d * z[a]
            sz = s * z[a]
            Ha = H[a]
            for b in range(a, p1):
                Ha[b] += sz * z[b]
    for a in range(p1):
        for b in range(a):
            H[a][b] = H[b][a]
    step = solve(H, g)
    w = [a - b for a, b in zip(w, step)]
    if max(abs(s) for s in step) < 1e-12:   # note: sklearn stops on its own criterion; coefficient tolerance is checked by the verifier
        break


def sig(z):
    eta = math.fsum(a * b for a, b in zip(w, z))
    return 1 / (1 + math.exp(-eta)) if eta >= 0 else math.exp(eta) / (1 + math.exp(eta))


p = [sig(z) for z in Zte]


def auc(scores, labels):
    r = ranks(scores)
    pos = [rr for rr, l in zip(r, labels) if l == 1]; npos = len(pos); nneg = len(labels) - npos
    return (math.fsum(pos) - npos * (npos + 1) / 2) / (npos * nneg)


out["logit"] = {"coef_std": {"intercept": w[0]} | {nm: b for nm, b in zip(names, w[1:])}, "iters": iters,
                "n_train": len(tr), "n_test": len(te), "test_auc": auc(p, yte),
                "test_accuracy": sum(1 for pp, yy in zip(p, yte) if (pp >= 0.5) == (yy == 1)) / len(te),
                "test_majority_baseline": max(mean(yte), 1 - mean(yte)), "test_merged_rate": mean(yte)}
st["logit_s"] = time.perf_counter() - t

t = time.perf_counter()
kc = ["push", "pr", "issues", "comment", "watch", "fork"]
sel = [i for i in range(len(RA["repo_name"])) if RA["total"][i] >= 20]
raw = [[math.log1p(float(RA[c][i])) for c in kc] for i in sel]
m = len(raw); d = len(kc)
cmu = [mean([r[j] for r in raw]) for j in range(d)]
csd = []
for j in range(d):
    v = math.sqrt(math.fsum((r[j] - cmu[j]) ** 2 for r in raw) / m)
    csd.append(v if v != 0 else 1.0)
K = [[(r[j] - cmu[j]) / csd[j] for j in range(d)] for r in raw]
with open(args.init) as fh:
    init = [[float(x) for x in ln.split(",")] for ln in fh if ln.strip()]
C = [c[:] for c in init]; Kc = 5


def assign(C):
    lab = []; inertia = 0.0
    for x in K:
        best, bd = 0, None
        for c in range(Kc):
            dd = math.fsum((a - b) ** 2 for a, b in zip(x, C[c]))
            if bd is None or dd < bd:
                best, bd = c, dd
        lab.append(best); inertia += bd
    return lab, inertia


for it in range(50):
    lab, _ = assign(C)
    newC = []
    for c in range(Kc):
        mem = [x for x, l in zip(K, lab) if l == c]
        newC.append([mean([x[j] for x in mem]) for j in range(d)] if mem else C[c][:])
    shift = math.fsum((a - b) ** 2 for c0, c1 in zip(C, newC) for a, b in zip(c0, c1))
    C = newC
    if shift <= 0.0:   # sklearn tol=0: stop only when centers do not move at all
        break
lab, inertia = assign(C)
o = sorted(range(Kc), key=lambda c: C[c][0])
rank = [0] * Kc
for r_, c in enumerate(o):
    rank[c] = r_
sizes = [0] * Kc
for l in lab:
    sizes[l] += 1
with open(os.path.join(args.out, "kmeans_labels.csv"), "w", newline="") as fh:
    wr = csv.writer(fh); wr.writerow(["repo_name", "cluster"])
    for i, l in zip(sel, lab):
        wr.writerow([RA["repo_name"][i], rank[l]])
out["kmeans"] = {"n_repos": m, "centers_std": [C[c] for c in o], "sizes": [sizes[c] for c in o], "inertia": inertia, "iters": it + 1}
st["kmeans_s"] = time.perf_counter() - t

t = time.perf_counter()
ev = [float(v) for v in MR["events"]]
med = quantile_linear(ev, 0.5); mad = quantile_linear([abs(x - med) for x in ev], 0.5)
if mad == 0:
    raise SystemExit("MAD is 0: anomaly rule undefined")
z = [(x - med) / (1.4826 * mad) for x in ev]
fl = [i for i in range(len(ev)) if abs(z[i]) > 3.5]
mins = MRT.column("minute").to_pylist()
out["anomaly"] = {"minutes": len(ev), "median": med, "mad": mad, "n_flagged": len(fl),
                  "flagged": [{"minute": mins[i].strftime("%Y-%m-%dT%H:%M:%SZ"), "events": ev[i], "z": z[i]} for i in fl]}
st["anomaly_s"] = time.perf_counter() - t
out["stages"] = st
out["total_s"] = time.perf_counter() - t0
with open(os.path.join(args.out, "ds.json"), "w") as f_:
    json.dump(out, f_, indent=1); f_.flush(); os.fsync(f_.fileno())
print(json.dumps({"stage": "ds", "ok": True, "total_s": out["total_s"], "stages": st, "stage_times": {"ds_s": out["total_s"]}}))
