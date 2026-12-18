#!/usr/bin/env python3
"""Read-only post-run audit of the 5-plan MAIN chain. Reads results/main-*; writes only results/audit/MAIN_TABLES.json."""
import json, os, glob, statistics as st, collections, subprocess
ROOT = "/workspace/go-data-lab"; os.chdir(ROOT)
AUD = "results/audit"
NATIVE = ["go", "rust", "python-native", "java", "dotnet", "julia"]
PROD = ["python"]
def track(row):
    r = row.replace("-default", "")
    if r in ("python", "python-A", "python-B"): return "production_stack"
    return "language_native"
def load(p): return [json.loads(l) for l in open(p)]
def pct(xs, q):
    xs = sorted(xs); k = (len(xs) - 1) * q; f = int(k); c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)
def summ(xs):
    xs = list(xs)
    if not xs: return None
    return {"n": len(xs), "median": st.median(xs), "q1": pct(xs, .25), "q3": pct(xs, .75), "iqr": pct(xs, .75) - pct(xs, .25),
            "p95": pct(xs, .95), "min": min(xs), "max": max(xs)}
def r3(x): return None if x is None else round(x, 3)

plans = {"main-full": "results/main-full/raw.jsonl", "main-profile": "results/main-profile/raw.jsonl",
         "main-table": "results/main-table/raw.jsonl", "main-startup-small": "results/main-startup-small/raw.jsonl"}
data = {k: load(v) for k, v in plans.items()}
stress = load("results/main-stress/runs.jsonl")
T = {}

# ---------- event counts ----------
man = json.load(open("results/data_manifest.json"))
man = [x for x in man if "lines" in x]
EV12 = sum(x["lines"] for x in man); EV12_OK = sum(x["rows_ok"] for x in man)
dupf = AUD + "/linecount_scale.json"
lc = json.load(open(dupf)); ev168 = lc["total_lines_168h"]; ev48 = lc["total_lines_48h"]
small_lines = None
try:
    import gzip
    small_lines = sum(1 for l in gzip.open("data/faults/2025-09-03-11.json.gz", "rb") if l.strip())
except Exception as e:
    small_lines = str(e)
T["event_counts"] = {"main_12h_lines_manifest": EV12, "main_12h_rows_ok_manifest": EV12_OK, "scale48_lines": ev48, "scale168_lines": ev168,
                     "startup_small_fixture_lines": small_lines, "denominator_note": "vCPU-s per 1M events uses input lines (events read) from results/data_manifest.json"}

# ---------- inventory ----------
inv = {}
for k, rows in data.items():
    steal = [r["steal_frac"] for r in rows]
    ver = collections.Counter(str(r.get("verified", "absent")) for r in rows)
    exits = collections.Counter(r["exit"] for r in rows)
    sj = json.load(open(f"results/{k}/summary.json"))
    inv[k] = {"file": plans[k], "runs": len(rows), "exit_codes": dict(exits), "nonzero_exit": sum(1 for r in rows if r["exit"] != 0),
              "verified_counts": dict(ver), "reruns": sum(1 for r in rows if r.get("rerun_reason")),
              "steal_frac": {"max": max(steal), "median": st.median(steal), "mean": st.mean(steal), "n_gt_0.001": sum(1 for s in steal if s > 0.001)},
              "aa_gate": sj.get("aa"), "first_ts": min(r["ts"] for r in rows), "last_ts": max(r["ts"] for r in rows)}
so = collections.Counter(r.get("outcome") for r in stress)
st_steal = [r["steal_frac"] for r in stress if r.get("steal_frac") is not None]
by_cell = collections.defaultdict(collections.Counter)
for r in stress: by_cell[r.get("cell", r["key"])][r.get("outcome")] += 1
inv["main-stress"] = {"file": "results/main-stress/runs.jsonl", "runs": len(stress), "outcomes": dict(so),
                      "by_cell": {k: dict(v) for k, v in by_cell.items()},
                      "steal_frac": {"max": max(st_steal), "median": st.median(st_steal), "n_records_with_steal": len(st_steal)},
                      "verified_counts": dict(collections.Counter(str(r.get("verified", "absent")) for r in stress)),
                      "aa_gate": "none (single run per cell; repeated12h = 10 reps, drift only)",
                      "first_ts": min(r["ts"] for r in stress), "last_ts": max(r["ts"] for r in stress)}
T["inventory"] = inv

# ---------- main-full ----------
def cell_stats(rows, events):
    w = [r["wall_s"] for r in rows]
    cpu = [r["cpu_user_s"] + r["cpu_sys_s"] for r in rows]
    steady = [r for r in rows if r["block"] > 0]
    out = {"n": len(rows), "wall_s": {k: r3(v) if isinstance(v, float) else v for k, v in summ(w).items()},
           "first_block_wall_s": r3(next((r["wall_s"] for r in rows if r["block"] == 0), None)),
           "steady_median_wall_s": r3(st.median([r["wall_s"] for r in steady])) if steady else None,
           "vcpu_s": {k: r3(v) if isinstance(v, float) else v for k, v in summ(cpu).items()},
           "vcpu_s_per_1M_events": r3(st.median(cpu) / (events / 1e6)) if events else None,
           "cpu_user_s_median": r3(st.median([r["cpu_user_s"] for r in rows])), "cpu_sys_s_median": r3(st.median([r["cpu_sys_s"] for r in rows])),
           "maxrss_mb_median": r3(st.median([r["maxrss_mb"] for r in rows])),
           "peak_rss_sum_mb_sampled_median": r3(st.median([r["peak_rss_sum_mb_sampled"] for r in rows])),
           "avg_cores_median": r3(st.median([c / ww for c, ww in zip(cpu, w)])),
           "verified": dict(collections.Counter(str(r.get("verified")) for r in rows))}
    stg = collections.defaultdict(list)
    for r in rows:
        for kk, vv in (r.get("stage_times") or {}).items():
            if isinstance(vv, (int, float)): stg[kk].append(vv)
    if stg: out["stage_median_s"] = {kk: r3(st.median(v)) for kk, v in stg.items()}
    parsers = collections.Counter(r.get("json_parser") for r in rows if r.get("json_parser"))
    if parsers: out["json_parser"] = dict(parsers)
    return out
mf = collections.defaultdict(list)
for r in data["main-full"]: mf[(r["stage"], r["workers"], r["label"])].append(r)
full = {}
for (stage, w, label), rows in sorted(mf.items()):
    full.setdefault(f"{stage}|w{w}", {})[label] = cell_stats(rows, EV12 if stage != "version" else None)
T["main_full"] = full

# ---------- profile ----------
mp = collections.defaultdict(list)
for r in data["main-profile"]: mp[(r["stage"], r["label"])].append(r)
prof = {}
for row in ["go", "rust", "python", "python-native", "java", "dotnet", "julia"]:
    for stage in ["etl", "ds"]:
        tuned_label = "python-A" if row == "python" else row
        t = mp[(stage, tuned_label)]; d = mp[(stage, row + "-default")]
        tm = st.median([r["wall_s"] for r in t]); dm = st.median([r["wall_s"] for r in d])
        tc = st.median([r["cpu_user_s"] + r["cpu_sys_s"] for r in t]); dc = st.median([r["cpu_user_s"] + r["cpu_sys_s"] for r in d])
        e = {"track": track(row), "tuned_label": tuned_label, "tuned": cell_stats(t, EV12), "default": cell_stats(d, EV12),
             "wall_delta_tuned_vs_default_pct": r3((tm - dm) / dm * 100), "vcpu_delta_tuned_vs_default_pct": r3((tc - dc) / dc * 100),
             "tuned_cmds": sorted(set(" ".join(r["cmd"]) for r in t)), "default_cmds": sorted(set(" ".join(r["cmd"]) for r in d))}
        if row == "python":
            tb = st.median([r["wall_s"] for r in mp[(stage, "python-B")]])
            e["python_B_tuned_median_wall_s"] = r3(tb)
        prof.setdefault(stage, {})[row] = e
T["main_profile"] = prof

# ---------- table ----------
mt = collections.defaultdict(list)
for r in data["main-table"]: mt[(r["workers"], r["label"])].append(r)
tab = {}
for (w, label), rows in sorted(mt.items()):
    tab.setdefault(f"table|w{w}", {})[label] = cell_stats(rows, None)
    tab[f"table|w{w}"][label]["verify_detail"] = sorted(set(r.get("verify_detail", "") for r in rows))
    tab[f"table|w{w}"][label]["cmd"] = " ".join(rows[0]["cmd"])
T["main_table"] = tab

# ---------- startup small ----------
ms = collections.defaultdict(list)
for r in data["main-startup-small"]: ms[(r["workers"], r["label"])].append(r)
ss = {}
for (w, label), rows in sorted(ms.items()):
    e = cell_stats(rows, small_lines if isinstance(small_lines, int) else None)
    b0 = [r for r in rows if r["block"] == 0][0]
    e["block0"] = {"wall_s": r3(b0["wall_s"]), "verified": b0.get("verified"), "verify_detail": b0.get("verify_detail")}
    e["blocks_1_9_median_wall_s"] = r3(st.median([r["wall_s"] for r in rows if r["block"] > 0]))
    e["verified_by_block"] = {r["block"]: r.get("verified", "absent") for r in rows}
    ss.setdefault(f"etl_small|w{w}", {})[label] = e
T["main_startup_small"] = ss

# version stage = process startup proxy
ver = {}
for (stage, w, label), rows in mf.items():
    if stage == "version" and w == 1:
        ver[label] = {"median_wall_s": r3(st.median([r["wall_s"] for r in rows])), "p95_wall_s": r3(pct([r["wall_s"] for r in rows], .95)),
                      "median_maxrss_mb": r3(st.median([r["maxrss_mb"] for r in rows])), "stdout": rows[0]["stdout"].strip()[:600]}
T["version_startup_w1"] = ver

# ---------- footprints ----------
def du(p):
    if not os.path.exists(p): return None
    out = subprocess.run(["du", "-sbL", p], capture_output=True, text=True).stdout.split()
    return int(out[0]) if out else None
fp = {}
cands = {
 "go": ["impl/go/godatalab", "impl/go/bin"],
 "rust": ["impl/rust/bin", "impl/rust/target/release/rsdata", "impl/rust/target/sysalloc"],
 "python": ["impl/python/.venv"],
 "python-native": ["impl/python/.venv", "/usr/lib/python3.13"],
 "java": ["impl/java/target", "/workspace/toolchains/jdk"],
 "dotnet": ["impl/dotnet/artifacts", "/workspace/toolchains/dotnet"],
 "julia": ["impl/julia", "/workspace/toolchains/julia", "/workspace/toolchains/julia-depot"],
}
for row, ps in cands.items():
    fp[row] = {p: du(p) for p in ps}
fp["_listings"] = {}
for p in ["impl/rust/bin", "impl/go/bin", "impl/dotnet/artifacts", "impl/java/target", "impl/java/target/lib"]:
    if os.path.isdir(p):
        fp["_listings"][p] = {f: os.path.getsize(os.path.join(p, f)) for f in sorted(os.listdir(p)) if os.path.isfile(os.path.join(p, f))}
T["footprint_bytes"] = fp

# ---------- stress ----------
S = collections.defaultdict(list)
for r in stress: S[r.get("cell")].append(r)
stress_t = {}
for cell, rows in S.items():
    ev = {"scale48": ev48, "scale168": ev168}.get(cell, EV12)
    lst = []
    for r in rows:
        e = {k: r.get(k) for k in ["key", "row", "workers", "outcome", "exit", "wall_s", "cpu_s", "maxrss_mb", "peak_rss_sum_mb_sampled", "steal_frac",
                                    "verified", "verify_fail", "verified_clickhouse_oracle", "faults_quarantine_ok", "faults_detail", "error", "stderr_tail",
                                    "cap", "cap_mechanism", "cap_role", "rep", "oracle_ch", "timeout_s"]}
        e["track"] = track(r["row"]) if r.get("row") else None
        if r.get("cpu_s") is not None and ev: e["vcpu_s_per_1M_events"] = r3(r["cpu_s"] / (ev / 1e6))
        lst.append(e)
    stress_t[cell] = lst
rep = collections.defaultdict(list)
for r in S.get("repeated12h", []): rep[r["row"]].append(r)
rept = {}
for row, rows in rep.items():
    rows = sorted(rows, key=lambda r: r["rep"]); w = [r["wall_s"] for r in rows]
    s = summ(w)
    first3 = st.median(w[:3]); last3 = st.median(w[-3:])
    rept[row] = {"track": track(row), "walls": w, "median": r3(s["median"]), "iqr": r3(s["iqr"]), "min": r3(s["min"]), "max": r3(s["max"]),
                 "drift_last3_vs_first3_pct": r3((last3 - first3) / first3 * 100), "outcomes": dict(collections.Counter(r["outcome"] for r in rows)),
                 "verify_fail_nonempty": sum(1 for r in rows if r.get("verify_fail"))}
stress_t["repeated12h_summary"] = rept
T["main_stress"] = stress_t

# ---------- faults repro comparison (audit-only reruns kept in probe_out) ----------
def read_q(lake):
    out = {}
    for p in glob.glob(os.path.join(lake, "quarantine", "*", "*", "rejects.jsonl")):
        key = "/".join(p.split(os.sep)[-3:-1])
        rows = []
        with open(p, "rb") as f:
            for l in f:
                try: j = json.loads(l.decode("utf-8"))
                except UnicodeDecodeError as e:
                    rows.append(("DECODE_ERROR", str(e))); continue
                rows.append((j.get("line_no"), j.get("reason"), j.get("id")))
        out[key] = rows
    return out
fq = {}
for tag in ["faults_1pct", "faults_10pct"]:
    base = read_q(f"{AUD}/probe_out/{tag}_python")
    for row in ["dotnet", "java", "julia"]:
        lake = f"{AUD}/probe_out/{tag}_{row}"
        if not os.path.isdir(lake): fq[f"{tag}|{row}"] = "not reproduced"; continue
        q = read_q(lake)
        info = {"files_cand": len(q), "files_ref": len(base)}
        diffs = []
        for k in sorted(set(base) | set(q)):
            b = base.get(k, []); c = q.get(k, [])
            if b != c:
                sb, sc = set(map(tuple, b)), set(map(tuple, c))
                ex_missing = sorted(sb - sc, key=str)[:3]; ex_extra = sorted(sc - sb, key=str)[:3]
                # line_no offset?
                offs = collections.Counter()
                bm = collections.defaultdict(list)
                for x in b: bm[(x[1], x[2]) if len(x) == 3 else x].append(x[0])
                diffs.append({"partition": k, "n_ref": len(b), "n_cand": len(c), "missing": len(sb - sc), "extra": len(sc - sb),
                              "example_missing_in_cand": [list(map(str, x)) for x in ex_missing], "example_extra_in_cand": [list(map(str, x)) for x in ex_extra],
                              "decode_errors_cand": sum(1 for x in c if x and x[0] == "DECODE_ERROR")})
        info["partitions_differing"] = len(diffs); info["diffs"] = diffs
        # dq lines_in
        dqd = []
        for p in sorted(glob.glob(f"{AUD}/probe_out/{tag}_python/_dq/*/*/dq.json")):
            k = "/".join(p.split(os.sep)[-3:-1]); cp = p.replace(f"{tag}_python", f"{tag}_{row}")
            if not os.path.exists(cp): continue
            rp = json.load(open(p)); rc = json.load(open(cp))
            for f in ["lines_in", "rows_ok", "quarantined", "bytes", "dup_in_file"]:
                if rp.get(f) != rc.get(f): dqd.append({"partition": k, "field": f, "ref": rp.get(f), "cand": rc.get(f)})
        info["dq_diffs"] = dqd
        # raw bytes check: does rejects file contain invalid utf-8?
        bad = []
        for p in glob.glob(os.path.join(lake, "quarantine", "*", "*", "rejects.jsonl")):
            try: open(p, encoding="utf-8").read()
            except UnicodeDecodeError as e: bad.append([p, str(e)])
        info["rejects_utf8_decode_errors"] = bad
        fq[f"{tag}|{row}"] = info
T["faults_repro_compare"] = fq

json.dump(T, open(f"{AUD}/MAIN_TABLES.json", "w"), indent=1, default=str)
print("written", os.path.getsize(f"{AUD}/MAIN_TABLES.json"))
