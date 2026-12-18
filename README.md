# Six-language data pipeline benchmark, Part 1: GH Archive

[![Benchmark CI](https://github.com/firfircelik/six-language-pipeline-bench/actions/workflows/benchmark-ci.yml/badge.svg)](https://github.com/firfircelik/six-language-pipeline-bench/actions/workflows/benchmark-ci.yml)

One messy, production-shaped data pipeline across **six languages** (Go, Rust, Python, Java, .NET, Julia) and **seven rows**, with an independent verifier that checks every output before any timing counts.

- **Full article (canonical):** [Six Languages, One Messy Pipeline: A Data Platform Architect's Benchmark of GH Archive ETL](https://firatcelik.tech/writing/six-languages-one-messy-pipeline-gh-archive-benchmark)
- **Author:** Firat Celik, Senior Data Platform Architect at Orbislabs
- **Pipeline:** hourly gzipped GH Archive JSON -> strict parse & UTF-8 check -> quarantine bad lines -> deduplicate by event id -> bronze/silver/gold Parquet (`zstd` L3, 65,536-row groups) + `dq.json` + incremental `_state.json` -> data science stage (OLS, logit, k-means, MAD) -> Apache Iceberg V2 table stage.
- **Stress matrix:** 12 h primary cell, 48 h and 168 h (7-day) scale points, 1% and 10% fault injection, oversubscription, hot-hour skew, and 2 GB / 4 GB memory caps.

![Primary 12h ETL wall time and vCPU-s per 1M events across all 7 rows](article/charts/01_primary_etl_w8.png)

## TL;DR results (12 h ETL, 8 workers, warm cache, medians of 10 blocks, all verified)

| track | row | median wall s | vCPU-s / 1M events |
|---|---|---:|---:|
| language-native | Rust | 11.303 | 32.151 |
| language-native | .NET | 13.674 | 38.778 |
| language-native | Java | 15.548 | 45.005 |
| production stack | Python-A (Polars / PyArrow / pysimdjson) | 18.381 | 54.388 |
| language-native | Go | 19.342 | 53.868 |
| language-native | Python-native (stdlib json, pure Python) | 36.256 | 84.316 |
| language-native | Julia | 74.786 | 142.029 |

The A/A noise floor of this cell is 6.93% (`NOISY` against the pre-registered 5% gate). Production Python and Go differed by 5.23% in the original run, inside that band, so they are not formally ranked against each other. See [`results/audit/MAIN_SUMMARY_FINAL.md`](results/audit/MAIN_SUMMARY_FINAL.md) for full tables, post-fix reruns, and caveats.

![Architect trade-off quadrant: compute efficiency vs implementation complexity](article/charts/08_architect_tradeoff_quadrant.png)

## Tracks

| track | rows | question |
|---|---|---|
| language-native | Go, Rust, Java, .NET, Julia, Python-native (stdlib json, pure Python) | what the language and its own ecosystem do |
| production stack | Python-A (Polars / PyArrow / pysimdjson) | what a Python team would ship |

Rust, Java, .NET and Julia use their own ecosystems, so their production row is their language-native row. Iceberg V2 results are reported as ecosystem maturity and excluded from speed ranking.

## Notable findings & audit trail

- **7-day (168 h) timeout bug caught and fixed:** .NET and Java initially hit the 5400 s timeout on 168 h due to a bug in our own `LongSet` (bucket from top 24 hash bits). After a one-line fix each, post-fix reruns finished in **143.658 s** (.NET) and **140.774 s** (Java) and passed verification.
- **Fault injection & edge cases:** .NET symlink `dq.json` bytes, .NET/Java quarantine line-number offsets, and Julia raw invalid UTF-8 quarantine at 1% faults were all caught by the verifier, fixed, and re-verified. At 10% faults Julia still crashes because `Parquet2.jl` cannot compute statistics on an empty table.
- **Memory caps depend on mechanism:** Java, Go and Julia passed 2 GB and 4 GB heap caps; `RLIMIT_AS` address-space limits broke managed runtimes and Rust's virtual reservations at startup.
- **Real upstream duplicates:** The 168 h GH Archive input contains 13 duplicate event ids present upstream.

## Challenge a row or add your language / engine

Think C++, Zig, DuckDB, DataFusion, Elixir, or a better-tuned row in one of the six languages can beat these numbers without failing the verifier? PRs are welcome:

1. Add `impl/<name>/` with an `impl.toml` following [`CONTRACT.md`](CONTRACT.md) and [`SEMANTICS.md`](SEMANTICS.md).
2. Pass `verify/verify.py` on the smoke fixture, fault-injection fixtures, DS tolerances, and S1-S5 incremental scenarios.
3. Open a pull request with your lockfiles and raw JSONL results.

## Repository layout

| path | contents |
|---|---|
| `PROTOCOL.md` | pre-registered design, tracks, statistics, A/A noise gate, cancellations, changelog |
| `CONTRACT.md` | what every implementation must do (stages, CLI, output layout) |
| `SEMANTICS.md` | frozen transformation and DS semantics |
| `DECISIONS.md` | owner decisions and implementation notes |
| `DATASET.md`, `datasets/gharchive/` | dataset description, fault list, oracles, DS checks |
| `impl/{go,rust,python,python-native,java,dotnet,julia}/` | the seven implementations, `impl.toml` and lockfiles |
| `harness/` | orchestrator, host probe, scenarios |
| `verify/` | independent verifier (numpy + pyarrow) |
| `plans/` | smoke, full, main plans, stress driver, tightening plan |
| `tools/`, `scripts/` | bootstrap, version checks, memory cap wrapper, data download |
| `reference/` | Python reference and oracle manifests |
| `results/main-*/` | raw JSONL records, summaries, probes for the main plans |
| `results/main-fixes-2026-12-18/` | post-fix reruns, recomputed verification, duplicate report, etl w8 tightening |
| `results/audit/` | audit report, final summary, tables, diagnosis |
| `Dockerfile` | pinned toolchains (reference spec) |
| `.github/workflows/benchmark-ci.yml` | builds all rows and runs syntax/smoke/faults checks |
| `article/` | article markdown, publication charts (`article/charts/`), cover image |

Not in the repository: `data/` (download with `scripts/fetch_data.sh`, sha256 in `results/data_manifest.json`), `scratch/`, `lake/`, virtualenvs, build outputs and binaries.

## Reproduce

1. Install the toolchains listed in `Dockerfile` (Go 1.27.3, Rust 1.100.1, Temurin 25.0.5.1+2, Maven 3.9.16, .NET SDK 11.0.101, Julia 1.13.5, Python 3.13), under `/workspace/toolchains` or adjust the launchers.
2. Build everything: `tools/bootstrap.sh` (Python from hash-pinned lockfiles).
3. Fetch the pinned input: `scripts/fetch_data.sh`.
4. Check the machine: `tools/.venv/bin/python harness/probe.py`.
5. Plumbing check only: `tools/.venv/bin/python harness/run.py --plan plans/smoke.toml`.
6. Main plans: `plans/main_full.toml`, `plans/main_profile.toml`, `plans/main_table.toml`, `plans/main_startup_small.toml`, and the stress driver `plans/main_stress.sh`. `plans/main_chain.sh` runs them in sequence.

Timings were measured on a shared 8 vCPU, 16 GB cloud VM. Expect different absolute numbers on other hardware; compare ratios and verification outcomes.

## License

MIT License. See [LICENSE](LICENSE).
