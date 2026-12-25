#!/usr/bin/env python3
"""Build LEADERBOARD.md from the verified baseline result files. Re-run after adding a verified submission."""
import json, os
HERE = os.path.dirname(os.path.abspath(__file__))
LAB = os.path.dirname(os.path.dirname(HERE))
GF = os.path.join(LAB, "part5-grand-finale")
J = lambda p: json.load(open(p if p.startswith("/") else os.path.join(LAB, p)))
A = J("part2-wikipedia-scd2/results/summary.json")["tables"]["main_w8"]
B = J("part3-openalex-joins/results/mem_cliff_summary.json")["table"]
C = J("part4-streaming-sigkill/results/summary.json")["languages"]
O = J(os.path.join(GF, "oom-test/results/oom_summary.json"))["final_pass"]
S = J(os.path.join(GF, "s3-lakehouse/results/s3_summary.json"))["languages"]
P = J(os.path.join(GF, "p99-serving/results/p99_summary.json"))["languages"]
LANGS = ["rust", "go", "python", "java", "dotnet", "julia"]
N = {"rust": "Rust 1.85", "go": "Go 1.27", "python": "Python 3.13", "java": "Java 25", "dotnet": ".NET 11", "julia": "Julia 1.13.5"}
def rank(vals, lower=True):
    order = sorted([l for l in vals if vals[l] is not None], key=lambda l: vals[l], reverse=not lower)
    return {l: order.index(l) + 1 for l in order}
def table(title, metric, vals, fmt, extra_cols=()):
    rk = rank(vals, lower="higher" not in metric)
    out = [f"### {title}", "", f"Metric: {metric}.", "", "| Rank | Language | Value |" + "".join(f" {c} |" for c, _ in extra_cols), "|---:|---|---:|" + "---:|" * len(extra_cols)]
    for l in sorted(LANGS, key=lambda l: (rk.get(l, 99))):
        v = vals[l]
        out.append(f"| {rk.get(l, 'n/a')} | {N[l]} | {fmt(v) if v is not None else 'failed'} |" + "".join(f" {f(l)} |" for _, f in extra_cols))
    out.append("")
    return out
L = ["# Community Leaderboard: Six-Language Data Pipeline Benchmark", "",
     "Baseline medians of the six reference implementations, read directly from the verified result files by `build_leaderboard.py`. Only runs that passed the independent verifier count. Lower is better unless the metric says higher is better.", "",
     "Reference host: Intel Xeon, 8 vCPU, 16 GiB RAM, Linux. Submission timings are re-measured by maintainers on this host; see `impl.toml.schema`, the example `impl.toml` and `verifier/verify.py`.", "",
     "## Workload A: Wikipedia multilingual Unicode + CDC / SCD Type 2", ""]
L += table("A, main fixture, w=8", "steady wall-time median (s), lower is better", {l: A[l]["steady_wall_med_s"] for l in LANGS}, lambda v: f"{v:.3f}",
           [("Peak RSS (MB)", lambda l: f"{A[l]['peak_rss_mb_med']:.1f}"), ("Verified runs", lambda l: str(A[l]['n_ok']))])
L += ["## Workload B: OpenAlex multi-way joins + out-of-core spill", ""]
for key, lab in (("unconstrained", "unconstrained"), ("2 GB", "self-enforced 2 GB"), ("1 GB", "self-enforced 1 GB")):
    L += table(f"B, main fixture, w=8, {lab}", "wall-time median (s), lower is better", {l: B[l][key]["wall_median_s"] for l in LANGS}, lambda v: f"{v:.3f}",
               [("Peak RSS (MB)", lambda l, key=key: f"{B[l][key]['peak_rss_median_mb']:.1f}"), ("Status", lambda l, key=key: B[l][key]["status"])])
L += ["Status `PASS_EXCEEDED` means the run verified but its peak RSS was above the self-enforced limit.", ""]
L += ["## Workload C: event-time streaming windows + late events + SIGKILL recovery", ""]
L += table("C, clean steady runs", "throughput median (events/s), higher is better", {l: C[l]["clean_throughput_eps_median"] for l in LANGS}, lambda v: f"{v:,.0f}",
           [("Clean wall (s)", lambda l: f"{C[l]['clean_wall_s_median']:.3f}"), ("Peak RSS (MB)", lambda l: f"{C[l]['clean_peak_rss_mb_median']:.1f}")])
L += table("C, crash recovery after mid-flight SIGKILL", "recovery wall-time median (s), lower is better", {l: C[l]["recovery_wall_s_median"] for l in LANGS}, lambda v: f"{v:.3f}",
           [("Exactly-once verified", lambda l: f"{C[l]['crash_verify_pass']}/{C[l]['crash_runs']}")])
L += ["## Extension: real cgroup v2 hard memory cap (Workload B inside memory.max)", ""]
for lim in ("2048", "1024"):
    L += table(f"cgroup memory.max = {lim} MiB", "wall-time median over completed and verified runs (s), lower is better", {l: O[lim][l]["wall_median_s"] for l in LANGS}, lambda v: f"{v:.3f}",
               [("Completed + verified", lambda l, lim=lim: f"{O[lim][l]['completed_verified']}/{O[lim][l]['runs']}"),
                ("Kernel OOM killed", lambda l, lim=lim: str(O[lim][l]['kernel_oom_killed'])),
                ("Runtime OOM error", lambda l, lim=lim: str(O[lim][l]['runtime_oom_errors']))])
L += ["Languages with no completed run are listed as failed and are not ranked.", ""]
L += ["## Extension: local MinIO (S3) lakehouse I/O", ""]
L += table("S3 lakehouse I/O, 100 JSONL shards to 8 partitioned Parquet files", "wall-time median (s), lower is better", {l: S[l]["wall_median_s"] for l in LANGS}, lambda v: f"{v:.3f}",
           [("Peak RSS (MB)", lambda l: f"{S[l]['peak_rss_median_mb']:.1f}"), ("Verified 9/9", lambda l: f"{S[l]['verified_9_9']}/{S[l]['measured_runs']}")])
L += ["## Extension: concurrent p99 tail latency (64 workers)", ""]
L += table("Serving, 64 concurrent workers", "p99 latency median (ms), lower is better", {l: P[l]["p99_median_ms"] for l in LANGS}, lambda v: f"{v:.3f}",
           [("p99.9 (ms)", lambda l: f"{P[l]['p999_median_ms']:.3f}"), ("Throughput (req/s)", lambda l: f"{P[l]['throughput_median_rps']:,}"),
            ("Peak RSS (MB)", lambda l: f"{P[l]['peak_rss_median_mb']:.1f}"), ("Verified identical", lambda l: f"{P[l]['verified_identical_301']}/{P[l]['starts_total_incl_warmup']}")])
L += ["## Sources", "",
      "- `part2-wikipedia-scd2/results/summary.json`", "- `part3-openalex-joins/results/mem_cliff_summary.json`", "- `part4-streaming-sigkill/results/summary.json`",
      "- `part5-grand-finale/oom-test/results/oom_summary.json`", "- `part5-grand-finale/s3-lakehouse/results/s3_summary.json`", "- `part5-grand-finale/p99-serving/results/p99_summary.json`"]
open(os.path.join(HERE, "LEADERBOARD.md"), "w").write("\n".join(L) + "\n")
print("written")
