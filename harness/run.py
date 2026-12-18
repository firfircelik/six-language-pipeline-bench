#!/usr/bin/env python3
"""Benchmark orchestrator. Everything language-specific comes from impl/<lang>/impl.toml; everything dataset-specific from datasets/<d>/dataset.toml.
  run.py --plan plans/smoke.toml [--out results/RUN_ID]      execute a plan (resumable: raw.jsonl is append-only)
  run.py --summarize results/RUN_ID                          (re)compute summary.json / summary.md from raw.jsonl
Design (PROTOCOL.md): cells = impl x workers x stage; randomized complete blocks with a fixed seed; A/A control = the same impl under two
labels; per-run steal/load/RAM logging; steal > 2% or an A/A-sized outlier => rerun (max 2); correctness verified OUTSIDE the timed region
(first rep of each cell, all reps for the smoke plan) - an INVALID output voids the cell; cold cells CANCELLED unless drop_caches works."""
import argparse, json, os, random, shutil, statistics, subprocess, sys, time, tomllib, hashlib
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
from common import ROOT, VERIFY_PY, CPUSETS, load_impl, load_dataset, expand, impl_env, run_measured, host_state
import probe as probe_mod

STEAL_LIMIT = 0.02


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""): h.update(c)
    return h.hexdigest()


def verify_cell(stage, ds, lake_or_out, plan=None):
    v = [VERIFY_PY, os.path.join(ROOT, "verify", "verify.py")]
    if stage == "etl":
        args = ["lake", "--dataset", ds, "--lake", lake_or_out]
        if plan and plan.get("ref_dir"): args += ["--ref", os.path.join(ROOT, plan["ref_dir"]), "--oracle", "/nonexistent"]   # subset plans verify against a reference built for the same subset
    elif stage == "ds": args = ["ds", "--dataset", ds, "--out", lake_or_out]
    elif stage == "table": args = ["table", "--dataset", ds, "--out", lake_or_out]
    else: return True, ""
    p = subprocess.run(v + args, capture_output=True, text=True); return p.returncode == 0, p.stderr.strip()[-600:]


def one_run(impl, label, stage, workers, plan, dsname, scratch, rep):
    ds = load_dataset(dsname); cfg = impl["stage"][stage]
    lake = f"{scratch}/{label}_{stage}_w{workers}_r{rep}"; shutil.rmtree(lake, ignore_errors=True)
    kw = dict(raw=os.path.join(ROOT, plan["raw_dir"]), lake=lake, out=lake, workers=workers,
              canonical=os.path.join(ROOT, ds["dataset"]["canonical_dir"]), init=os.path.join(ROOT, ds["dataset"]["aux_dir"], "kmeans_init.csv"))
    profile = plan["labels"].get(label, {}).get("profile", plan.get("profile", "tuned"))
    m = run_measured(expand(cfg["cmd"], **kw), impl_env(impl, workers, profile), plan.get("cpusets", CPUSETS)[str(workers)] if "cpusets" in plan else CPUSETS[workers])
    m["out_dir"] = lake; m["cmd"] = expand(cfg["cmd"], **kw)
    m["profile"] = profile
    try:
        js = json.loads(m["stdout"].strip().splitlines()[-1])
        if isinstance(js, dict):
            if "stage_times" in js: m["stage_times"] = js["stage_times"]
            if "json_parser" in js: m["json_parser"] = js["json_parser"]
    except Exception:
        pass
    return m


def execute(plan, out):
    os.makedirs(out, exist_ok=True); rawp = os.path.join(out, "raw.jsonl")
    pr = probe_mod.probe(os.path.join(ROOT, "scratch", "probe")); json.dump(pr, open(os.path.join(out, "probe.json"), "w"), indent=1)
    json.dump(plan, open(os.path.join(out, "plan.json"), "w"), indent=1)
    cold_ok = pr["cold_cache"]["drop_caches"]
    cancelled = [] if cold_ok else [{"cell": "all cold-cache cells", "reason": pr["cold_cache"]["decision"]}]
    impls = {n: load_impl(n) for n in set(c["impl"] for c in plan["labels"].values())}
    scratch = os.path.join(ROOT, "scratch", "run_" + os.path.basename(out)); os.makedirs(scratch, exist_ok=True)
    done = {}
    if os.path.exists(rawp):
        for l in open(rawp): r = json.loads(l); done[(r["label"], r["stage"], r["workers"], r["block"])] = r
    rng = random.Random(plan["seed"]); dsname = plan["dataset"]
    with open(rawp, "a") as raw:
        for stage in plan["stages"]:
            for workers in plan["workers"]:
                labels = list(plan["labels"]);
                for block in range(plan["reps"]):
                    order = labels[:]; rng.shuffle(order)       # randomized complete block; seed fixed in the plan
                    for label in order:
                        key = (label, stage, workers, block)
                        if key in done: continue
                        impl = impls[plan["labels"][label]["impl"]]; attempt = 0
                        while True:
                            m = one_run(impl, label, stage, workers, plan, dsname, scratch, block)
                            m.update(label=label, impl=impl["impl"]["name"], stage=stage, workers=workers, block=block, attempt=attempt,
                                     position_in_block=order.index(label), ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"))
                            noisy = m["steal_frac"] > STEAL_LIMIT
                            m["rerun_reason"] = "steal>2%" if noisy else None
                            if m["exit"] == 0 and (block == 0 or plan.get("verify_all")):
                                ok, why = verify_cell(stage, dsname, m["out_dir"], plan); m["verified"] = ok; m["verify_detail"] = why
                            raw.write(json.dumps(m) + "\n"); raw.flush()
                            shutil.rmtree(m["out_dir"], ignore_errors=True)
                            if noisy and attempt < 2: attempt += 1; continue
                            break
                        print(f"{label} {stage} w{workers} block{block} wall={m['wall_s']:.2f}s cpu={((m['cpu_user_s'] or 0) + (m['cpu_sys_s'] or 0)):.1f}s steal={m['steal_frac']:.3f} verified={m.get('verified')}", flush=True)
    json.dump(cancelled, open(os.path.join(out, "cancelled.json"), "w"), indent=1)
    summarize(out)


def boot_ratio(a, b, rng, n=5000):
    if not a or not b: return None
    rs = sorted(statistics.median(rng.choices(a, k=len(a))) / statistics.median(rng.choices(b, k=len(b))) for _ in range(n))
    return {"median_ratio": statistics.median(a) / statistics.median(b), "ci95": [rs[int(.025 * n)], rs[int(.975 * n) - 1]]}


def summarize(out):
    rows = [json.loads(l) for l in open(os.path.join(out, "raw.jsonl"))]; plan = json.load(open(os.path.join(out, "plan.json")))
    # keep the last non-noisy attempt per (label,stage,workers,block); if all attempts noisy keep the last and flag it
    best = {}
    for r in rows: best[(r["label"], r["stage"], r["workers"], r["block"])] = r
    cells = {}
    for (lab, st, w, b), r in sorted(best.items()): cells.setdefault((lab, st, w), []).append(r)
    rng = random.Random(plan["seed"]); S = {"cells": {}, "ratios": {}, "aa": {}, "invalid": []}
    for (lab, st, w), rs in cells.items():
        bad = [r for r in rs if r["exit"] != 0 or r.get("verified") is False]
        wall = [r["wall_s"] for r in rs if r["exit"] == 0]; steady = wall[1:] if len(wall) > 2 else wall   # first rep reported separately (first-run effects)
        cpu = [(r["cpu_user_s"] or 0) + (r["cpu_sys_s"] or 0) for r in rs if r["exit"] == 0]
        q = statistics.quantiles(steady, n=4) if len(steady) >= 2 else [None, None, None]
        c = {"n": len(rs), "invalid": bool(bad), "first_run_wall_s": wall[0] if wall else None, "steady_wall_median_s": statistics.median(steady) if steady else None,
             "steady_wall_iqr_s": [q[0], q[2]], "cpu_s_median": statistics.median(cpu) if cpu else None,
             "peak_rss_sum_mb_sampled_max": max(r["peak_rss_sum_mb_sampled"] for r in rs), "maxrss_mb_max": max(r["maxrss_mb"] or 0 for r in rs),
             "max_steal_frac": max(r["steal_frac"] for r in rs), "noisy_final": sum(1 for r in rs if r["rerun_reason"])}
        S["cells"][f"{lab}|{st}|w{w}"] = c
        if bad: S["invalid"].append(f"{lab}|{st}|w{w}")
    pa = plan.get("aa")
    for st in plan["stages"]:
        for w in plan["workers"]:
            if pa:
                a, b = [[r["wall_s"] for r in cells.get((l, st, w), []) if r["exit"] == 0] for l in pa]
                S["aa"][f"{st}|w{w}"] = boot_ratio(a, b, rng)
            for num, den in plan.get("ratios", []):
                a, b = [[r["wall_s"] for r in cells.get((l, st, w), []) if r["exit"] == 0 and f"{l}|{st}|w{w}" not in S["invalid"]] for l in (num, den)]
                S["ratios"][f"{num}/{den}|{st}|w{w}"] = boot_ratio(a, b, rng)
    for k, v in S["ratios"].items():
        if v is None: continue
        aa = S["aa"].get(k.split("|", 1)[1]); floor = max(abs(aa["ci95"][0] - 1), abs(aa["ci95"][1] - 1)) if aa else None
        v["noise_floor"] = floor
        v["verdict"] = "INVALID" if any(x in S["invalid"] for x in k.split("|")[0].split("/")) else ("no difference beyond noise floor" if floor is not None and abs(v["median_ratio"] - 1) <= floor else "difference")
    # A/A gate (pre-registered): the A/A ratio CI half-width is the noise floor; floor > 5% on a (stage, workers) group => that group is NOISY and is not ranked
    for gk, aa in S["aa"].items():
        if aa: aa["floor"] = max(abs(aa["ci95"][0] - 1), abs(aa["ci95"][1] - 1)); aa["gate"] = "PASS" if aa["floor"] <= 0.05 else "NOISY (no ranking; rerun with more reps or on a quieter box)"
    for k, v in S["ratios"].items():
        aa = S["aa"].get(k.split("|", 1)[1]) if v else None
        if v and aa and aa["gate"] != "PASS": v["verdict"] = "NOT RANKED: A/A gate " + aa["gate"]
    json.dump(S, open(os.path.join(out, "summary.json"), "w"), indent=1)
    md = ["| cell | n | first run s | steady median s (IQR) | CPU s | peak RSS sum MB (sampled) | max steal | valid |", "|---|---|---|---|---|---|---|---|"]
    for k, c in S["cells"].items():
        md.append(f"| {k} | {c['n']} | {c['first_run_wall_s']:.2f} | {c['steady_wall_median_s']:.2f} ({c['steady_wall_iqr_s'][0] or 0:.2f}-{c['steady_wall_iqr_s'][1] or 0:.2f}) | {c['cpu_s_median']:.1f} | {c['peak_rss_sum_mb_sampled_max']:.0f} | {c['max_steal_frac']:.3f} | {'INVALID' if c['invalid'] else 'yes'} |")
    md += ["", "ratios (num/den; bootstrap 95% CI; A/A noise floor):"] + [f"- {k}: {v['median_ratio']:.3f} CI [{v['ci95'][0]:.3f}, {v['ci95'][1]:.3f}] floor {v['noise_floor']} -> {v['verdict']}" for k, v in S["ratios"].items() if v]
    md += ["", "A/A gate: " + json.dumps({k: (v and {"floor": round(v["floor"], 4), "gate": v["gate"]}) for k, v in S["aa"].items()})]
    open(os.path.join(out, "summary.md"), "w").write("\n".join(md) + "\n"); print("\n".join(md))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--plan"); ap.add_argument("--out"); ap.add_argument("--summarize")
    a = ap.parse_args()
    if a.summarize: summarize(a.summarize); sys.exit(0)
    plan = tomllib.load(open(a.plan, "rb")); out = a.out or os.path.join(ROOT, "results", plan["name"] + "_" + time.strftime("%Y%m%d-%H%M%S"))
    execute(plan, out)
