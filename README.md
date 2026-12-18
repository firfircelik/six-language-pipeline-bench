# Six-language data pipeline benchmark, Part 1: GH Archive

One production-shaped pipeline, six languages (Go, Rust, Python, Java, .NET, Julia), and a verifier that decides whether a result counts before anyone looks at a timing.

The pipeline reads hourly gzipped GH Archive JSON, parses it strictly, quarantines bad lines, deduplicates by event id, and writes bronze, silver and gold Parquet with data quality reports and incremental state. It adds a data science stage (descriptive statistics, OLS, logistic regression, k-means, MAD anomalies) and an Iceberg V2 table stage. Stress cells add 48 h and 168 h scale points, oversubscription, a hot-hour skew, repeated runs, 1% and 10% fault injection, and 2 GB / 4 GB memory caps.

Author: Firat Celik, Senior Data Platform Architect at Orbislabs.

Repository: https://github.com/firfircelik/six-language-pipeline-bench

Article: https://firatcelik.tech/writing/six-languages-one-messy-pipeline-gh-archive-benchmark

## Tracks

| track | rows | question |
|---|---|---|
| language-native | Go, Rust, Java, .NET, Julia, Python-native (stdlib json, pure Python) | what the language and its own ecosystem do |
| production stack | Python + Polars / PyArrow / pysimdjson | what a Python team would ship |

Rust, Java, .NET and Julia use their own ecosystems, so their production row is their language-native row. Iceberg results are reported as ecosystem maturity and are excluded from speed ranking.

## Headline results (12 h ETL, 8 workers, warm cache, medians of 10 blocks, all verified)

| track | row | median wall s | vCPU-s / 1M events |
|---|---|---|---|
| language-native | Rust | 11.303 | 32.151 |
| language-native | .NET | 13.674 | 38.778 |
| language-native | Java | 15.548 | 45.005 |
| production stack | Python-A | 18.381 | 54.388 |
| language-native | Go | 19.342 | 53.868 |
| language-native | Python-native | 36.256 | 84.316 |
| language-native | Julia | 74.786 | 142.029 |

The A/A noise floor of this cell is 6.93% (NOISY against the pre-registered 5% gate). Production Python and Go differ by 5.23% in the original run, inside that band. See `results/audit/MAIN_SUMMARY_FINAL.md` for the full tables, the post-fix reruns and every caveat.

Known findings, all documented with their audit trail:

- The original 168 h timeouts of .NET and Java (5400 s) were a bug in our own `LongSet` (bucket from the top 24 hash bits). After a one-line fix each, the post-fix reruns finished in 143.658 s (.NET) and 140.774 s (Java) and verified.
- .NET reported wrong dq `bytes` on symlink inputs (scale48). Fixed and re-verified.
- .NET and Java shifted quarantine line numbers on injected faults. Fixed and re-verified.
- Julia wrote raw invalid UTF-8 into the quarantine at 1% faults. Fixed and re-verified. At 10% faults Julia still crashes because Parquet2.jl cannot compute statistics on an empty table.
- The 168 h input contains 13 duplicate event ids that are present upstream in GH Archive.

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
| `Dockerfile` | pinned toolchains (not built yet: Docker was not available on the measurement box) |
| `.github/workflows/benchmark-ci.yml` | build all rows, smoke and faults verification (not run on GitHub yet) |
| `article/` | article draft, LinkedIn teaser draft, cover image |

Not in the repository: `data/` (download with `scripts/fetch_data.sh`, sha256 in `results/data_manifest.json`), `scratch/`, `lake/`, virtualenvs, build outputs and binaries.

## Reproduce

1. Install the toolchains listed in `Dockerfile` (Go 1.27.3, Rust 1.100.1, Temurin 25.0.5.1+2, Maven 3.9.16, .NET SDK 11.0.101, Julia 1.13.5, Python 3.13), under `/workspace/toolchains` or adjust the launchers.
2. Build everything: `tools/bootstrap.sh` (Python from hash-pinned lockfiles).
3. Fetch the pinned input: `scripts/fetch_data.sh`.
4. Check the machine: `tools/.venv/bin/python harness/probe.py`.
5. Plumbing check only: `tools/.venv/bin/python harness/run.py --plan plans/smoke.toml`.
6. Main plans: `plans/main_full.toml`, `plans/main_profile.toml`, `plans/main_table.toml`, `plans/main_startup_small.toml`, and the stress driver `plans/main_stress.sh`. `plans/main_chain.sh` runs them in sequence.

Timings were measured on a shared 8 vCPU, 16 GB cloud VM. Expect different absolute numbers on other hardware; compare ratios and verification outcomes.

## Contributing

The harness reads each implementation only through `impl/<lang>/impl.toml`. To add a language or engine, add a directory that follows `CONTRACT.md`, pass the verifier on the lake, faults, DS and scenario checks, and open a pull request with your raw results.

## License

MIT License. See [LICENSE](LICENSE).
