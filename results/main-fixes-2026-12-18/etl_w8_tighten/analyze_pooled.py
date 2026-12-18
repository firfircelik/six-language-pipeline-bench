#!/usr/bin/env python3
"""Post-fix analysis of the etl w8 tightening run (2026-12-18): standalone and pooled with main-full etl w8.
Uses the same bootstrap ratio and A/A floor definition as harness/run.py (median ratio, 5000 resamples, floor = max |CI bound - 1|)."""
import json, random, statistics, os
ROOT = "/workspace/go-data-lab"
def load(p, stage="etl", w=8):
    best = {}
    for l in open(p):
        r = json.loads(l)
        if r["stage"] == stage and r["workers"] == w: best[(r["label"], r["block"])] = r
    cells = {}
    for (lab, b), r in sorted(best.items(), key=lambda x: x[0][1]):
        if r["exit"] == 0: cells.setdefault(lab, []).append(r["wall_s"])
    return cells
def boot_ratio(a, b, rng, n=5000):
    rs = sorted(statistics.median(rng.choices(a, k=len(a))) / statistics.median(rng.choices(b, k=len(b))) for _ in range(n))
    return statistics.median(a) / statistics.median(b), [rs[int(.025 * n)], rs[int(.975 * n) - 1]]
main = load(f"{ROOT}/results/main-full/raw.jsonl")
tight = load(f"{ROOT}/results/main-fixes-2026-12-18/etl_w8_tighten/raw.jsonl")
out = {}
for name, cells in (("main_full_original", main), ("tighten_standalone", tight), ("pooled", {k: main[k] + tight.get(k, []) for k in main})):
    rng = random.Random(2026121802)
    aa_r, aa_ci = boot_ratio(cells["python-B"], cells["python-A"], rng)
    floor = max(abs(aa_ci[0] - 1), abs(aa_ci[1] - 1))
    res = {"n": {k: len(v) for k, v in cells.items()}, "median_wall_s": {k: round(statistics.median(v), 3) for k, v in cells.items()},
           "aa_pythonB_over_pythonA": {"ratio": round(aa_r, 4), "ci95": [round(x, 4) for x in aa_ci], "floor_pct": round(100 * floor, 2), "gate": "PASS" if floor <= 0.05 else "NOISY"}}
    ratios = {}
    for row in ("go", "rust", "dotnet", "java", "python-native", "julia"):
        rr, ci = boot_ratio(cells[row], cells["python-A"], rng)
        ratios[f"{row}/python-A"] = {"ratio": round(rr, 4), "ci95": [round(x, 4) for x in ci]}
    res["ratios"] = ratios
    gr, gci = boot_ratio(cells["go"], cells["python-A"], rng)
    gap = abs(gr - 1)
    res["go_vs_pythonA"] = {"go_median_s": round(statistics.median(cells["go"]), 3), "pythonA_median_s": round(statistics.median(cells["python-A"]), 3),
                            "go_over_pythonA": round(gr, 4), "ci95": [round(x, 4) for x in gci], "gap_pct": round(100 * gap, 2),
                            "ci_excludes_1": gci[0] > 1 or gci[1] < 1,
                            "separated_beyond_aa_floor": gap > floor}
    out[name] = res
json.dump(out, open(f"{ROOT}/results/main-fixes-2026-12-18/etl_w8_tighten/pooled_analysis.json", "w"), indent=2)
print(json.dumps(out, indent=1))
