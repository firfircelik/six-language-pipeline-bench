<!--
Publication metadata (not part of the article body)

Title:    Six Languages, One Messy Pipeline: A Data Platform Architect's Benchmark of GH Archive ETL
Subtitle: Go, Rust, Python, Java, .NET and Julia on incremental ETL, Iceberg V2, 7-day scale, fault injection and memory caps, with every output verified before any timing counts
Slug:     six-languages-one-messy-pipeline-gh-archive-benchmark
Own site: https://firatcelik.tech/writing/six-languages-one-messy-pipeline-gh-archive-benchmark  (canonical)
Author:   Firat Celik, Senior Data Platform Architect at Orbislabs

Tags, firatcelik.tech: data engineering, benchmark, rust, go, python, etl, iceberg, parquet
Tags, DEV.to (max 4):  dataengineering, benchmark, rust, python
Tags, CoderLegion (max 4): dataengineering, benchmark, etl, architecture

Cover: article/cover.jpg (2688x1512)
Canonical for DEV.to and CoderLegion copies: the own-site URL above ("published elsewhere before" ticked)
-->

# Six Languages, One Messy Pipeline: A Data Platform Architect's Benchmark of GH Archive ETL

*Go, Rust, Python, Java, .NET and Julia on incremental ETL, Iceberg V2, 7-day scale, fault injection and memory caps, with every output verified before any timing counts.*

By Firat Celik, Senior Data Platform Architect at Orbislabs

## TL;DR for architects

When a customer asks "which language should our ingestion pipelines be written in?", the honest answer is that the language is only one of the decisions. The others are the engine behind the language, how much compute the job burns per million events, how the runtime behaves when a container memory limit is hit, how long a cold process takes to start, how mature the table-format libraries are, and how many lines of code the team has to own.

This is Part 1 of a benchmark series. It runs the same production-shaped pipeline, hourly gzipped GH Archive JSON to bronze, silver and gold Parquet, with quarantine, data quality reports, incremental state, a data science stage and an Iceberg V2 table stage, in six languages. Every output is checked by an independent verifier before its timing is allowed into a table.

What I would take away as an architect:

- **Rust** had the lowest wall time and the lowest vCPU-seconds per million events on the primary cell (12 h ETL, 8 workers): 11.303 s and 32.15 vCPU-s / 1M events. It also failed both memory caps, which on this box could only be applied to Rust as an address-space limit.
- **.NET** and **Java** were second and third on the primary cell. Both hit the 5400 s timeout on the 7-day (168 h) scale point in the original run. The cause was a bug in our own hand-written hash set, not a runtime limit. After a one-line fix each, they finished in 143.658 s and 140.774 s and passed verification.
- **Production Python** (Polars, PyArrow, pysimdjson) and **Go** were close on the primary cell. The original gap (Go 5.23% slower) was inside the measured noise band. After extra repetitions Go was about 8% slower in wall time, but the noise gate still failed, so I do not present a formal rank for this pair.
- **Python-native** (stdlib JSON, pure Python) cost about twice the wall time of production Python, which is the price of not using a native engine.
- **Julia** was the slowest row on every ETL cell, had the longest startup (about 9.7 s just to load the runtime), and crashed on 10% injected faults because of an upstream Parquet library limitation.
- Under memory caps the result depends on the capping mechanism. Java, Go and Julia passed 2 GB and 4 GB heap caps. The address-space limit (RLIMIT_AS) broke managed runtimes at startup.
- The Iceberg V2 stage worked for six of seven rows, with caveats for .NET. It is reported as ecosystem maturity and excluded from speed ranking.

All numbers below come from the raw records in the public repository. Where a result was corrected after the original run, the original and the corrected value are both shown.

## Why another benchmark, and what this one adds

Existing benchmarks answer adjacent questions well:

- The [DuckDB Labs db-benchmark](https://duckdblabs.github.io/db-benchmark/) (a continuation of the H2O.ai benchmark) compares group-by and join operations across dataframe libraries and embedded engines, starting from clean, loaded data.
- [Polars PDS-H](https://pola.rs/benchmarks/) adapts the TPC-H decision-support queries to compare dataframe and SQL engines on flat relational tables.
- [ClickBench](https://benchmark.clickhouse.com/) and [ClickHouse JSONBench](https://github.com/ClickHouse/JSONBench) compare analytical database systems on flat tables and on JSON.
- The [One Billion Row Challenge](https://github.com/gunnarmorling/1brc) pushed text parsing and aggregation in Java, and set a useful bar for strict output checking.
- A [TU Delft student project](https://luiscruz.github.io/course_sustainableSE/2026/p1_measuring_software/g8_programming_languages_data_ingestion.html) compared Python, Java, Go and Rust on JSONL to Parquet ingestion with a focus on energy.
- The [Zenodo Round-Trip Change Matrix](https://zenodo.org/records/23808907) records what happens to tables written by one data engine interface and read by another, which is the interoperability question behind any lakehouse.

None of these measures a full application-level pipeline across language ecosystems: decompression, messy nested JSON, validation, quarantine, deduplication, incremental state, data quality, a table format and a statistics stage, all in one run. That is the gap this series targets. Part 1 uses GH Archive. Part 2 (Wikipedia) will add dense Unicode text and CDC/SCD2, and Part 3 (OpenAlex) large joins and out-of-core work.

## The pipeline under test

The input is the pinned GH Archive window 2025-09-03 hours 0 to 11: 12 hourly files, 1,019,233,874 bytes compressed, 1,873,148 events, 65,244 closed pull requests. The exact bytes and sha256 hashes are in `results/data_manifest.json`.

Each implementation must do the same work:

1. **ETL**: read and gunzip each hourly file, parse nested JSON strictly, validate, quarantine bad lines with a reason code, deduplicate by event id, and write bronze, silver and gold Parquet partitioned by `dt` and `hour`.
2. **Incremental state**: keep `_state.json` with a watermark and the loaded files, so a rerun skips files that are already loaded. Scenarios S1 to S5 cover a fixture, out-of-order backfill, a no-op rerun, a forced reload and schema drift.
3. **Data quality**: write a `dq.json` per partition (lines in, bytes, counts, checks).
4. **Data science stage**: descriptive statistics, correlations, OLS, unpenalized logistic regression, k-means and MAD anomaly detection on the frozen canonical gold, with pre-registered tolerance bands.
5. **Iceberg table stage**: create a V2 table, append snapshot 1, add a column, append snapshot 2, read the current snapshot and check the row count.

```mermaid
flowchart LR
  A[GH Archive hourly .json.gz] --> B[gunzip and strict JSON parse]
  B --> C{valid?}
  C -- no --> Q[quarantine rejects.jsonl]
  C -- yes --> D[bronze / silver Parquet]
  D --> E[gold Parquet + dq.json + _state.json]
  E --> F[DS stage]
  E --> G[Iceberg V2 table stage]
  D --> V[Independent verifier]
  E --> V
  Q --> V
  F --> V
  G --> V
```

Common settings were frozen before measuring: Parquet zstd level 3, row group and write batch of 65,536 rows, dictionary encoding and statistics on, Arrow schema stored. The batch size started at 1,048,576 rows, but Python with 8 workers was OOM-killed, so 65,536 became the common value for every language.

## Two tracks: language-native and production stack

Several fast "language" libraries are bindings to shared Rust or C++ engines. Comparing Python plus Polars with hand-written Go would mostly compare engines. So every row carries a track label, and the two tracks answer different questions.

| track | rows | question it answers |
|---|---|---|
| language-native | Go, Rust, Java, .NET, Julia, Python-native | what is the language and its own ecosystem good at |
| production stack | Python + Polars / PyArrow / pysimdjson (`python-A`, run twice as `python-B` for the A/A control) | what would a Python team actually ship |

Details per row:

- **Rust**: only native Rust crates (sonic-rs, flate2 on zlib-rs, arrow-rs/parquet, faer). Its production row is its language-native row.
- **Go**: native Go code, encoding/json, arrow-go, gonum.
- **Java**: JVM libraries only (Jackson streaming, parquet-java).
- **.NET**: BCL (System.Text.Json, GZipStream) plus ParquetSharp, which wraps the Apache Arrow C++ Parquet writer through P/Invoke.
- **Julia**: a hand-written strict JSON parser, CodecZlib, Parquet2.jl.
- **Python-native**: CPython stdlib json and pure-Python transforms and DS. PyArrow is used only as the Parquet codec. It is the reference row of the native track.
- **Python production**: Polars (Rust engine), pysimdjson (C++ simdjson), NumPy, SciPy and scikit-learn.

Tables in this article show both tracks side by side because a platform decision usually compares "what we would ship", but I never describe a cross-track gap as a language result.

## Implementations and versions

Versions were printed by each row's `version` stage during the main run.

| row | runtime | JSON | Parquet | other key libraries | code lines (tokei 12.1.2) |
|---|---|---|---|---|---|
| Go | go1.27.3, CGO off | encoding/json | arrow-go v18.9.0 | gonum v0.17.0, iceberg-go v0.8.0 | 1627 |
| Rust | rustc 1.100.1 | sonic-rs 0.5.12 (pre-1.0, RISKY) | arrow / parquet 60.2.0 | flate2 1.1.11, zlib-rs 0.6.9, faer 0.24.4 (pre-1.0, RISKY), mimalloc 0.1.52 | 1013 |
| Python production | CPython 3.13.5 | pysimdjson 8.0.0 | PyArrow 26.0.1 (via Polars 2.2.0) | numpy 2.5.5, scipy 1.18.1, scikit-learn 1.10.0, PyIceberg 0.12.0 | 406 |
| Python-native | CPython 3.13.5 | stdlib json | PyArrow 26.0.1 (codec only) | PyIceberg 0.12.0 | 564 |
| Java | Temurin 25.0.5.1+2 | jackson-core 2.23.1 | parquet-java 1.17.1, zstd-jni 1.5.7-3 | Iceberg Java 1.12.0, sqlite-jdbc 3.55.0.0 | 1162 |
| .NET | .NET SDK 11.0.101 (runtime 11.0.1) | System.Text.Json | ParquetSharp 26.0.0 | EngineeredWood.Iceberg 0.4.0 (RISKY) | 990 |
| Julia | Julia 1.13.5 | hand-written strict parser | Parquet2 0.2.37 | CodecZlib 0.7.9, JSON 1.13.4 | 1187 |

Library eligibility was pre-registered: stable release, maintained, shippable license, version 1.0 or later unless no alternative exists (then labelled RISKY). **orjson was excluded** because of unpatched critical vulnerabilities (PYSEC-2026-4403 to PYSEC-2026-4406, reported on 2026-12-10) and was replaced by pysimdjson 8.0.0, with a stdlib fallback for integers wider than 64 bits so big integers round-trip exactly.

Rust is built with lto=fat, codegen-units=1, panic=abort, and target-cpu=x86-64-v3 (AVX2), deliberately not `native`, so results do not depend on this VM's AVX-512.

## Method

**Machine.** A shared cloud VM: 8 vCPU Intel Xeon under a hypervisor, 16 GB RAM (16,002 MB reported), kernel 6.12.115+, x86_64, ext4 on virtio disk (probe: about 933 MB/s fsynced write, 1,808 MB/s read). Other agents use the same box, so this is not a quiet dedicated machine. Absolute times carry noise, and results are a snapshot of one machine.

**Design.** Language x workers {1, 2, 4, 8} x stage {version, etl, ds}, plus table, startup-small and stress plans. Within each (stage, workers) group, every block contains each label once in a seeded random order (randomized complete blocks), which spreads drift on the shared box across languages. The full plan has 10 repetitions per cell.

**Primary metric (pre-registered).** ETL end-to-end wall time, 8 workers, warm cache, output verified VALID. Everything else is secondary.

**A/A noise gate (pre-registered).** The same Python production implementation runs under two labels, python-A and python-B, interleaved in the same blocks. The bootstrap 95% CI of their ratio gives the noise floor. If the floor is at most 5%, the group passes. Above 5% the group is marked NOISY. A gap inside the floor is reported as "no difference beyond noise floor".

**Timing and resources.** Wall time is measured by the harness around the process. CPU-seconds are user plus sys of the process tree from wait4. Peak memory is the sum of RSS over the process and its descendants sampled every 100 ms, a sampled lower bound, plus the kernel maxrss. It is labelled "sampled RSS, not memory.peak", because cgroup memory.peak is not available on this box.

**Cache.** All runs are warm cache. Cold-cache cells are cancelled, because dropping the page cache is denied without root. Startup is measured separately by the `version` stage and by the small-input plan.

**Verification.** `verify/verify.py` uses only numpy and pyarrow. Lake outputs are compared against the Python reference and an independent DuckDB-SQL oracle. The DS stage is compared against the reference and the oracle within pre-registered bands, plus a synthetic known-answer set. Iceberg tables are read back with one PyIceberg reader. A cell whose output fails verification is invalid and never ranked.

**Labels used below.** ORIGINAL means the main chain, which finished on 2026-12-18 at 01:42 TR. POST-FIX means targeted reruns on 2026-12-18 between 02:24 and 03:16 TR, after the fixes described later. The original records were not modified.

### Run inventory

| plan | runs | verified | window (TR) |
|---|---|---|---|
| main-full | 960 | 960 True | 2026-12-17 02:27 to 16:18 |
| main-profile | 300 | 300 True | 2026-12-17 16:18 to 18:34 |
| main-table | 140 | 140 True | 2026-12-17 18:34 to 18:37 |
| main-startup-small | 160 | block 0 compared with the wrong reference (fixed later) | 2026-12-17 18:37 to 18:51 |
| main-stress | 148 | see stress section | 2026-12-17 18:53 to 2026-12-18 01:41 |

## Results: the primary cell, ETL at 8 workers

12 h input, 1,873,148 events, median of 10 blocks, all verified.

| track | row | median wall s | IQR | vCPU-s | vCPU-s / 1M events | maxrss MB | peak RSS sum MB (sampled) | avg cores |
|---|---|---|---|---|---|---|---|---|
| language-native | Rust | 11.303 | 11.126-11.650 | 60.223 | 32.151 | 3068.2 | 3049.5 | 5.33 |
| language-native | .NET | 13.674 | 12.919-14.447 | 72.637 | 38.778 | 7699.2 | 7693.3 | 5.32 |
| language-native | Java | 15.548 | 15.220-15.931 | 84.301 | 45.005 | 3910.1 | 3909.6 | 5.43 |
| production stack | Python-A | 18.381 | 17.671-19.181 | 101.877 | 54.388 | 1471.3 | 9105.4 | 5.54 |
| production stack | Python-B (A/A twin) | 18.499 | 17.814-18.821 | 102.040 | 54.475 | 1470.0 | 9077.5 | 5.56 |
| language-native | Go | 19.342 | 19.112-19.752 | 100.903 | 53.868 | 6175.8 | 6176.7 | 5.26 |
| language-native | Python-native | 36.256 | 34.999-36.819 | 157.936 | 84.316 | 1444.4 | 9282.5 | 4.37 |
| language-native | Julia | 74.786 | 72.857-75.179 | 266.042 | 142.029 | 7284.5 | 7285.4 | 3.58 |

The A/A floor for this cell is 6.93%, so the cell is NOISY by the pre-registered rule. Adjacent gaps by median wall time:

| faster | slower | gap | vs floor 6.93% |
|---|---|---|---|
| Rust 11.303 | .NET 13.674 | +20.98% | above |
| .NET 13.674 | Java 15.548 | +13.70% | above |
| Java 15.548 | Python-A 18.381 | +18.22% | above |
| Python-A 18.381 | Go 19.342 | +5.23% | inside the noise band |
| Go 19.342 | Python-native 36.256 | +87.45% | above |
| Python-native 36.256 | Julia 74.786 | +106.27% | above |

So only the order of production Python and Go is unresolved in the original run. The tightening run is covered further down.

Two readings matter for cost. First, **vCPU-s / 1M events** is the compute a cloud job pays for, independent of how well it parallelizes. Rust uses 32.15, .NET 38.78 and Java 45.01, while production Python (54.39) and Go (53.87) are close to each other. Second, Python's memory picture depends on the metric: maxrss of the largest single process is about 1.5 GB, but the sampled sum over its multiprocessing workers is about 9.1 GB. Sizing a container from the wrong one of these two numbers is a common mistake.

![Primary cell, ETL at 8 workers: horizontal bars of median wall time in seconds and vCPU-seconds per 1M events for Rust, .NET, Java, Python-A, Go, Python-native and Julia](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/01_primary_etl_w8.png)

*Primary cell, ETL at 8 workers: median wall time (left) and compute cost in vCPU-s per 1M events (right). Rust leads both, and the Python-A vs Go gap sits inside the noise gate.*


## Scaling with workers

ETL median wall seconds, 12 h input, 10 blocks per cell.

| track | row | w1 | w2 | w4 | w8 |
|---|---|---|---|---|---|
| language-native | Rust | 58.277 | 30.116 | 16.008 | 11.303 |
| language-native | .NET | 61.512 | 33.810 | 19.282 | 13.674 |
| language-native | Java | 73.079 | 39.010 | 21.686 | 15.548 |
| production stack | Python-A | 93.575 | 48.295 | 25.981 | 18.381 |
| production stack | Python-B | 93.751 | 48.376 | 25.942 | 18.499 |
| language-native | Go | 98.102 | 51.124 | 27.512 | 19.342 |
| language-native | Python-native | 150.314 | 81.690 | 46.876 | 36.256 |
| language-native | Julia | 206.958 | 128.606 | 86.333 | 74.786 |

A/A floors: etl w1 1.10%, w2 1.74%, w4 1.52% (all PASS), w8 6.93% (NOISY).

At one worker the order is the same, and the single-thread gaps are wider between the compiled rows and Python: Rust 58.277 s, .NET 61.512 s, Java 73.079 s, Python-A 93.575 s, Go 98.102 s. From 1 to 8 workers, wall time drops by about 5.2x for Rust (58.277 to 11.303) and about 5.1x for Python-A (93.575 to 18.381), but only about 2.8x for Julia (206.958 to 74.786). Julia averaged 3.58 cores at w8, against 5.26 to 5.56 for the other rows. For a platform that pays per core-hour, parallel efficiency is part of the cost, not just single-thread speed.

![Worker scaling: ETL median wall time at 1, 2, 4 and 8 workers for all seven rows on a log scale](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/02_worker_scaling.png)

*ETL wall time from 1 to 8 workers. Rust, .NET and Python-A drop by about 5x, while Julia drops only about 2.8x and averages 3.58 cores at w8.*


### Where the ETL time goes

Stage seconds are sums over hour workers and overlap in wall time. Java writes rows one by one through ParquetWriter, so its row encoding is counted in transform/validate and its write column is only the sink close. Stage columns are therefore not directly comparable across rows. They are useful inside one row.

| row (etl w8) | parser | read/gunzip | parse | transform/validate | write Parquet | gold |
|---|---|---|---|---|---|---|
| Rust | sonic-rs | 20.453 | 10.628 | 12.013 | 18.637 | 1.164 |
| .NET | System.Text.Json Utf8JsonReader | 13.418 | 31.855 | 2.306 | 31.021 | 1.530 |
| Java | jackson-streaming | 18.500 | 18.780 | 34.295 | 1.314 | 2.918 |
| Python-A | simdjson | 21.531 | 33.030 | 18.482 | 33.455 | 0.579 |
| Go | encoding/json | 29.741 | 22.897 | 28.266 | 28.290 | 1.713 |
| Python-native | stdlib | 22.377 | 47.911 | 56.207 | 29.651 | 10.017 |
| Julia | native Julia parser | 67.763 | 130.173 | 18.020 | 126.755 | 10.966 |

For Julia, decompression, parsing and Parquet writing are all large. For Python-native, parsing and the pure-Python transform dominate, and its gold stage (10.017 s summed) is far above production Python (0.579 s).

![Where the ETL time goes: 100% stacked bars of read/gunzip, parse, transform/validate, write Parquet and gold stage shares at etl w8, with total worker-seconds per row](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/06_etl_stage_breakdown.png)

*Share of summed worker-seconds by ETL stage at w8. In Java, row encoding through ParquetWriter is counted in transform/validate, so its write Parquet segment is only the sink close.*


## Data science stage

Median wall seconds, 10 blocks.

| track | row | ds w1 | ds w2 | ds w4 | ds w8 |
|---|---|---|---|---|---|
| language-native | Rust | 0.221 | 0.225 | 0.208 | 0.233 |
| language-native | Go | 0.384 | 0.348 | 0.332 | 0.330 |
| language-native | .NET | 0.688 | 0.719 | 0.705 | 0.688 |
| production stack | Python-A | 1.175 | 1.266 | 1.326 | 1.383 |
| production stack | Python-B | 1.186 | 1.262 | 1.324 | 1.390 |
| language-native | Java | 3.461 | 1.863 | 1.721 | 1.747 |
| language-native | Python-native | 7.245 | 7.215 | 7.203 | 7.170 |
| language-native | Julia | 19.289 | 18.958 | 18.629 | 18.626 |

The ds w8 A/A floor is 9.10% (NOISY), but every adjacent gap is above it: Rust to Go +41.63%, Go to .NET +108.48%, .NET to Python-A +101.02%, Python-A to Java +26.32%, Java to Python-native +310.42%, Python-native to Julia +159.78%. The gate fails because of the spread of the A/A ratio, not because rows overlap. The DS stage is small in absolute terms (under 2 s for most rows at w8), so for this pipeline it rarely decides the platform. It does show that library stacks such as scikit-learn do not automatically beat careful hand-written float64 code on small inputs, and that thread pool startup can eat the gain: production Python's vCPU-s at ds w8 is 4.526 for 1.383 s of wall time.

## Default vs tuned settings

Each row ran with runtime defaults and with its production configuration ("tuned"), at w8, 10 reps. Delta = (tuned - default) / default, so negative means tuned is faster.

| row | what "tuned" changes | etl w8 default s | etl w8 tuned s | etl wall delta | ds w8 default s | ds w8 tuned s | ds wall delta |
|---|---|---|---|---|---|---|---|
| Go | production config | 19.947 | 19.602 | -1.73% | 0.342 | 0.341 | -0.25% |
| Rust | mimalloc instead of system allocator | 11.750 | 12.212 | +3.93% | 0.225 | 0.251 | +11.23% |
| Python production | production config | 18.120 | 18.560 | +2.43% | 1.382 | 1.360 | -1.58% |
| Python-native | production config | 36.466 | 35.872 | -1.63% | 6.814 | 7.389 | +8.43% |
| Java | ParallelGC, -Xms256m, -Xmx6g | 16.271 | 15.845 | -2.62% | 1.813 | 1.857 | +2.46% |
| .NET | Server GC + TieredPGO instead of workstation GC | 24.372 | 13.792 | -43.41% | 0.645 | 0.742 | +15.04% |
| Julia | production config | 72.640 | 74.418 | +2.45% | 19.088 | 19.370 | +1.48% |

The A/A floors here are 7.49% (etl) and 12.40% (ds), both NOISY. Only .NET shows a difference above the floor. Tuned .NET is 43.41% faster on etl w8 in wall time while vCPU-s changes only -2.84%, so the gain is parallelism, not less work. On ds w8 tuned .NET is 15.04% slower in wall time and uses 29.41% more vCPU-s. The practical lesson: for .NET batch jobs, the GC mode is a first-order setting, and the best choice for a long ETL is not automatically the best for a short DS step. Rust with mimalloc was not measurably faster than the system allocator here.

![Default vs tuned settings at etl w8: dumbbell chart from default to tuned wall seconds for all seven rows, with .NET highlighted](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/07_default_vs_tuned_dumbbell.png)

*Default vs tuned ETL wall time at w8. .NET with Server GC and TieredPGO is the only row whose change exceeds the 7.49% A/A floor, but on ds w8 tuned .NET was 15.04% slower.*

## Startup and footprint

**Runtime start.** The `version` stage loads the runtime and every library the pipeline uses, without data. Median wall seconds at w1: Rust 0.005, Go 0.007, .NET 0.062, Python-native 0.139, Java 0.457, Python-A 1.462, Python-B 1.463, Julia 9.727. One python-A run at w4 took 92.684 s (p95 51.699 s) against a median of 1.516 s. Version w2, w4 and w8 are A/A NOISY, so treat these as startup indicators only.

**Small input.** ETL on the 20,019-line faults fixture, fresh process per block. This is startup plus JIT dominated. The OS page cache cannot be dropped, so none of this is a cold-cache measurement.

| track | row | etl_small w1 median s | etl_small w8 median s | etl_small w8 maxrss MB |
|---|---|---|---|---|
| language-native | Rust | 0.955 | 0.961 | 315.1 |
| language-native | .NET | 1.365 | 1.326 | 403.0 |
| language-native | Go | 1.421 | 1.400 | 419.7 |
| production stack | Python-A | 1.505 | 1.569 | 446.9 |
| production stack | Python-B | 1.608 | 1.627 | 447.0 |
| language-native | Java | 4.727 | 2.018 | 438.3 |
| language-native | Python-native | 2.147 | 2.247 | 428.6 |
| language-native | Julia | 28.238 | 27.058 | 967.7 |

A/A floors: 21.52% (w1) and 7.74% (w8), both NOISY. In the original run, block 0 of this plan was compared with the full 12 h reference because the plan had no `ref_dir`, so all 16 block-0 runs were logged `verified=False`. That was a plan configuration issue, not wrong output. After adding a reference built from `data/faults`, a POST-FIX check verified all 7 rows.

For short-lived jobs, serverless functions or per-file micro-batches, startup dominates. Julia pays about 28 s for a job that takes Rust under 1 s. For a nightly batch of minutes, startup is noise.

![Two panels: cold runtime start in seconds for each row on the left, and data science stage wall time at ds w8 on the right](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/04_startup_and_ds.png)

*Runtime start (left) and the data science stage at w8 (right). Julia pays about 9.7 s to start, and on ds w8 Rust leads while Julia trails at 18.626 s.*


**Footprint on disk** (installed-directory sizes, not minimal deployment sizes; venvs and SDKs include packages and tools not used at runtime):

| row | application artifact | runtime / toolchain |
|---|---|---|
| Go | `impl/go/godatalab` 53.0 MB; `impl/go/bin` (3 binaries) 146.8 MB | statically linked, none |
| Rust | `rsdata` 15.1 MB; `rsdata-iceberg` 19.1 MB | statically linked, none |
| Python production | `impl/python/.venv` 766.2 MB | system CPython 3.13 |
| Python-native | shares `impl/python/.venv` (766.2 MB) | `/usr/lib/python3.13` 25.6 MB |
| Java | `impl/java/target` (classes + jars, incl. Hadoop/Iceberg) 104.3 MB | JDK 316.7 MB |
| .NET | `impl/dotnet/artifacts` 26.5 MB (includes ParquetSharpNative.so 24.3 MB) | SDK + runtime 550.6 MB |
| Julia | sources 0.1 MB | Julia 1074.5 MB + depot 251.5 MB |

For container images and edge deployments, a 15 MB Rust binary or a 53 MB Go binary is a different operational proposition from a runtime plus packages measured in hundreds of MB.

## Stress: scale, skew, repetition and faults

The stress driver runs each cell once per row (except repeated12h, 10 times), so these cells have no A/A gate. Treat them as single observations. In the original stress records many cells were logged `verified=None` because of a driver reporting bug: the `verified` field was overwritten with the faults quarantine result. The stored `verify_fail` lists show the real outcome, and the driver is fixed.

### Scale

| track | row | scale12 wall s | scale48 wall s | scale168 ORIGINAL wall s | scale168 POST-FIX wall s |
|---|---|---|---|---|---|
| language-native | Rust | 12.596 | 39.207 | 133.477 | not rerun |
| language-native | .NET | 15.443 | 48.386 | timeout at 5400 s | **143.658** |
| language-native | Java | 15.722 | 45.877 | timeout at 5400 s | **140.774** |
| production stack | Python | 18.113 | 57.505 | 182.983 | not rerun |
| language-native | Go | 19.069 | 66.309 | 215.922 | not rerun |
| language-native | Python-native | 36.819 | 133.679 | 414.223 | not rerun |
| language-native | Julia | 76.601 | 229.365 | 690.335 | not rerun |

Line counts: 12 h = 1,873,148, 48 h = 7,652,404, 168 h = 25,122,244.

scale168 POST-FIX details (w8):

| row | wall s | vCPU-s | vCPU-s / 1M lines | maxrss MB | verification vs Python reference |
|---|---|---|---|---|---|
| Rust (ORIGINAL) | 133.477 | 819.47 | 32.62 | 4057 | passed |
| Java (POST-FIX) | 140.774 | 887.48 | 35.33 | 6448.8 | verified=True |
| .NET (POST-FIX) | 143.658 | 829.82 | 33.03 | 8298.5 | verified=True |
| Python (ORIGINAL) | 182.983 | 1306.03 | 51.99 | 4293 | passed |
| Go (ORIGINAL) | 215.922 | 1330.46 | 52.96 | 9498 | passed |
| Python-native (ORIGINAL) | 414.223 | 2074.82 | 82.59 | 10507 | passed |
| Julia (ORIGINAL) | 690.335 | 2901.00 | 115.48 | 6628 | passed |

The post-fix rows ran later (about 02:36 to 02:43 TR) than the original rows, on the same shared box, with steal about 0.004%.

scale168 is verified against the Python production reference. The DuckDB and ClickHouse oracles refused this input because of 13 upstream duplicate ids, and the DuckDB oracle also ran out of disk while spilling during the original run.

### The scale168 timeouts: our bug, not a language limit

In the original run .NET and Java were killed at the 5400 s timeout (3 x 1800 s). Both finished the hourly processing and committed, then sat at about 1.1 cores for the rest of the time in the gold stage.

Both rows use the same hand-written open-addressing `LongSet` for gold deduplication, and both computed the bucket from the top 24 hash bits only (`>> 40` in .NET, `>>> 40` in Java). Every home bucket was therefore in [0, 2^24). That is correct while the table has at most 2^24 slots, which holds up to 2^23 = 8,388,608 distinct ids at the 50% load factor. The 12 h input (1,873,148 lines) and 48 h (7,652,404 lines) stayed below that limit. At 168 h (25,122,244 lines) the table grows to 2^26 slots, the first 2^24 slots fill, and every later insert probes linearly across a growing filled prefix. The cost becomes roughly quadratic, in a single-threaded merge loop.

The fix mixes the hash before masking: `long h = k * C; (int)((h ^ (h >>> 32)) & m)` in Java and the `ulong` equivalent in .NET. Results for 12 h and 48 h do not change, because there the indexing was already in range. Only the .NET and Java scale168 cells were rerun, and both passed verification. This diagnosis came from code inspection plus recorded CPU, RSS and commit ordering. No profiler trace of the hung processes exists.

The lesson for architects is uncomfortable but useful: a scaling cliff that looks like a runtime problem can be one line in shared hand-written code. Scale tests at sizes that cross internal thresholds (here 2^24 slots) are what expose it. A 12 h or 48 h test would never have shown it.

![7-day scale, scale168 at 8 workers: horizontal bars of wall time for all seven rows, with the .NET and Java before and after fix callout](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/03_scale168_before_after.png)

*scale168 (25.1M lines, 8 workers) after the one-line LongSet fix. .NET and Java had hit the 5400 s timeout and now finish in 143.7 s and 140.8 s.*


### The .NET symlink bug at scale48

Original scale48 .NET finished in 48.386 s but had 48 dq `bytes` diffs. The outcome stayed `ok` because of the driver overwrite bug. On Linux, `new FileInfo(path).Length` returns the length of a symlink itself, not of its target. The scale48 and scale168 inputs are symlink farms, so .NET wrote `bytes` = 54 (the length of the link target string) instead of the file size 80,285,683 for the probed file. Only the dq metadata field was affected, not the tables. After resolving the link target first, the POST-FIX scale48 .NET run took 49.469 s and verified, and the post-fix scale168 .NET run also passed.

### Oversubscription, skew and repetition

| track | row | oversub w16 s | oversub w32 s | skew_hot s | repeated12h median s | repeated IQR | drift last3 vs first3 |
|---|---|---|---|---|---|---|---|
| language-native | Rust | 11.209 | 9.137 | 23.231 | 11.797 | 1.184 | 1.28% |
| language-native | .NET | 14.125 | 13.678 | 22.954 | 14.215 | 1.416 | 4.48% |
| language-native | Java | 14.425 | 14.474 | 28.323 | 16.343 | 1.341 | -8.38% |
| production stack | Python | 17.168 | 14.879 | 36.306 | 18.669 | 1.089 | 4.92% |
| language-native | Go | 17.103 | 16.659 | 40.025 | 19.816 | 1.119 | -1.94% |
| language-native | Python-native | 30.863 | 36.046 | 65.315 | 35.710 | 1.595 | -1.30% |
| language-native | Julia | 76.083 | 76.485 | 96.215 | 74.440 | 4.337 | -4.23% |

Oversubscription asks for 16 or 32 workers on 8 vCPUs. The skew input triples the largest hour (by compressed bytes) with two copies whose ids are offset, so the copies are new valid events with the same large payloads. Repeated12h runs the 12 h ETL ten times back to back; all 70 runs were ok and passed verification. .NET was slightly faster than Rust on the single skew observation (22.954 s vs 23.231 s), a reversal that a single run cannot separate from noise.

### Fault injection

The stress driver injects the published fault types (F1 to F12: truncated JSON, invalid UTF-8, non-object JSON, missing or invalid ids, bad timestamps, out-of-window records, duplicates, oversized integers) at 1% and 10%.

| track | row | faults 1% ORIGINAL | faults 1% POST-FIX s | faults 10% ORIGINAL | faults 10% POST-FIX s |
|---|---|---|---|---|---|
| language-native | Rust | ok, 11.571 s | not rerun | ok, 13.920 s | not rerun |
| language-native | .NET | invalid_output | 16.085, verified | invalid_output | 16.852, verified |
| language-native | Java | invalid_output | 17.523, verified | invalid_output | 18.125, verified |
| production stack | Python | ok, 20.913 s | not rerun | ok, 21.500 s | not rerun |
| language-native | Go | ok, 21.302 s | not rerun | ok, 23.508 s | not rerun |
| language-native | Python-native | ok, 36.432 s | not rerun | ok, 39.467 s | not rerun |
| language-native | Julia | driver_error | 77.037, verified | crash (exit 1) | 74.677, crash (exit 1) |

Faults vCPU-s / 1M in the audit uses the 12 h line count as denominator; the fault variants add injected lines, so those values are slightly overstated.

What went wrong, and what was fixed:

- **.NET and Java line numbers.** Both rejected exactly the same lines as the reference (14,063 at 1%, 140,499 at 10%), but `line_no` was shifted down and dq `lines_in` was lower by 1 to 3 (1%) or 2 to 14 (10%) per affected hour. Root cause: both rows process each hour in about 1 MiB chunks. The second (transform) pass contained `linesIn = lnNo;`, which rewound the counter to the last valid line of the chunk. When the last line of a chunk was rejected, it was lost from the count, and every later line number in the hour shifted. Removing that one assignment fixed both rows, and the post-fix reruns verified.
- **Julia at 1%.** Julia wrote rejected raw bytes unchanged into the quarantine file, so invalid UTF-8 lines left raw 0xff bytes there, and the driver's strict UTF-8 reader raised a decode error. After replacing invalid bytes with U+FFFD, as the other rows do, Julia passed.
- **Julia at 10%.** Still crashes with exit 1: `ArgumentError: reducing over an empty collection is not allowed`. Reproduced in isolation: writing an empty table with `Parquet2.FileWriter(...; compute_statistics=true)` raises exactly this error. At 10% faults at least one Parquet output of an hour has 0 rows, and Parquet2.jl cannot compute statistics on an empty column. This is an upstream library limitation, or a missing guard in the Julia writer path. It is **not fixed** and is reported as a Julia finding on heavily corrupted input.

For platforms that ingest third-party data, the quarantine path is where correctness bugs hide, because it is the least exercised code. Line numbers in a quarantine file are how operators find the bad record in the source, so a shifted line number is a real operational defect even when the right lines are rejected.

## Memory caps

The 12 h ETL ran at w8 under 2 GB and 4 GB caps. cgroup `memory.max` is not writable on this box, so the caps use two mechanisms. The primary mechanism is an in-runtime heap limit for Go (`GOMEMLIMIT`, soft), Java (`-Xmx`), .NET (`DOTNET_GCHeapHardLimit`) and Julia (`--heap-size-hint`, soft), and `RLIMIT_AS` for Python, Python-native and Rust. The secondary mechanism applies `RLIMIT_AS` to Go, Java, .NET and Julia as well.

| row | primary mechanism | 2 GB | 2 GB wall s | 4 GB | 4 GB wall s |
|---|---|---|---|---|---|
| Java | -Xmx | ok, verified | 16.368 | ok, verified | 16.484 |
| Go | GOMEMLIMIT (soft) | ok, verified | 28.295 | ok, verified | 19.098 |
| Julia | --heap-size-hint (soft) | ok, verified | 97.158 | ok, verified | 77.491 |
| Python-native | RLIMIT_AS | crash (exit 1), ArrowMemoryError | 14.775 | ok, verified | 36.611 |
| Python | RLIMIT_AS | crash (exit 1), MemoryError | 2.835 | crash (exit -6), native allocation abort | 18.921 |
| Rust | RLIMIT_AS | crash (exit -6), allocation failed | 0.372 | crash (exit -6), allocation failed | 1.011 |
| .NET | DOTNET_GCHeapHardLimit | crash (exit 1), OutOfMemoryException | 3.618 | crash (exit 1), ParquetException | 8.243 |

Secondary RLIMIT_AS runs: every one of Go, Java, .NET and Julia failed or timed out, most at startup. Examples: .NET at 2 GB reported "Failed to create RW mapping for RX memory", the JVM exited after 0.018 s, and Julia at 2 GB ran until the 1800 s timeout. These measure address-space reservation by managed runtimes, not real memory use, and are reported as cap-mechanism limits.

Caveats that matter for reading this table:

- Results are comparable only within the same mechanism. Go and Julia limits are soft. Julia passed the 2 GB hint with a sampled peak RSS sum of 5660 MB, above 2 GB.
- RLIMIT_AS is per process, so each Python multiprocessing worker gets the full cap. That is why sampled peak RSS sums can exceed the cap.
- The .NET failure at 4 GB reports a Parquet writer consistency error ("Column 10 had 65536 while previous column had 0"), not an out-of-memory message. It may be a secondary error after an allocation failure in native ParquetSharp, which is not established.
- The Rust failures happened early (0.372 s and 1.011 s). A reservation by mimalloc is possible but not confirmed.
- A cgroup `memory.max` cap would be the fair cross-runtime method, but it is not available here.

The architect's reading: Java's `-Xmx` gives predictable behaviour under a hard heap cap. Go degrades gracefully under a soft limit (28.295 s at 2 GB vs 19.098 s at 4 GB). If your platform enforces memory with Kubernetes limits, those are cgroup limits on resident memory, which is closer to neither mechanism here. Treat this section as evidence about limit behaviour, not as a memory ranking.

![Architect's reliability matrix: pass, fail, caveat and N/A for each row across memcap 2G and 4G, faults 1% and 10%, scale168 post-fix and Iceberg V2](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/05_stress_memcap_matrix.png)

*Reliability across memory caps, fault injection, 7-day scale after the fixes, and Iceberg V2. Only Java passed both primary heap caps, and Julia still crashes at 10% faults.*


## The etl w8 noise tightening

The original etl w8 cell was NOISY (A/A floor 6.93%), and the Python-A vs Go gap (5.23%) was inside that band. Six extra randomized complete blocks were run on 2026-12-18 between 02:53 and 03:16 TR, with all 7 rows plus the A/A twin. .NET and Java ran with the post-fix binaries; their medians are within the original spread.

| set | n per row | A/A ratio python-A/python-B (95% CI) | A/A floor | gate | python-A median s | Go median s | Go/python-A (95% CI) | Go slower in blocks |
|---|---|---|---|---|---|---|---|---|
| ORIGINAL main-full | 10 | 0.994 [0.940, 1.069] | 6.93% | NOISY | 18.381 | 19.342 | 1.052 [0.998, 1.113] | 8/10 |
| POST-FIX tighten, standalone | 6 | 0.976 [0.907, 1.025] | 9.27% | NOISY | 17.802 | 19.322 | 1.085 [1.054, 1.155] | 6/6 |
| pooled ORIGINAL + POST-FIX | 16 | 0.971 [0.942, 1.041] | 5.79% | NOISY | 17.864 | 19.342 | 1.083 [1.019, 1.104] | 14/16 |

The extra blocks did not bring the A/A floor under the 5% gate. On the pre-registered rule, pooled Go/python-A = +8.28% is above the pooled floor of 5.79%, and its CI excludes 1. So the pooled data point to Go being slower than production Python at etl w8, but the cell still fails the A/A gate. Wording I will stand behind: Go is about 8% slower than production Python at etl w8 (pooled n=16, CI excludes 1, Go slower in 14 of 16 blocks); the A/A floor is 5.8%, above the 5% gate.

Caveats: pooling mixes original binaries with post-fix .NET/Java binaries, and the pooled python-A median (17.864 s) is lower than the original (18.381 s), which widens the apparent gap. CPU tells a different story: pooled median vCPU-s is 101.55 for python-A and 100.55 for Go, so the wall gap is not extra work but parallel efficiency or scheduling. The other etl w8 neighbours stay clearly separated.

## Ecosystem maturity: Iceberg V2

Iceberg is reported as ecosystem maturity, not speed. The catalog plan was one REST catalog (Lakekeeper), which is blocked on this box because it needs a PostgreSQL server. The fallback is an SQL catalog on SQLite with a local filesystem warehouse. Format version V2 is pinned. Every output is read back with one PyIceberg reader.

| row | Iceberg implementation | status | table w1 median s | table w8 median s |
|---|---|---|---|---|
| Rust | iceberg-rust | native, verified | 0.094 | 0.098 |
| Go | iceberg-go | native, verified | 0.225 | 0.183 |
| .NET | EngineeredWood.Iceberg 0.4.0 | verified, RISKY/experimental | 0.392 | 0.394 |
| Python-native | PyIceberg 0.12.0 | verified | 0.840 | 0.876 |
| Python production | PyIceberg 0.12.0 | verified | 0.862 | 0.892 |
| Java | Apache Iceberg Java 1.12.0 | verified | 4.439 | 1.862 |
| Julia | none | out of scope (exits 3) | N/A | N/A |

All 140 table runs verified. The table w1 A/A floor is 4.68% (PASS), w8 is 6.05% (NOISY). Times are listed for completeness only.

Caveats: .NET's library is pre-1.0 and described by its authors as experimental. Its Avro manifests lack field-id attributes and `avro.codec`, and `AvroFix.cs` patches the file header after commit. It also uses a Hadoop-style filesystem catalog, not the SQLite catalog of the other rows. Julia has no Iceberg stage in this benchmark. For a lakehouse decision, the maturity of the Iceberg writer in your language can matter more than a few seconds of ETL.

## The 13 upstream duplicates

An independent Python scan of the 168 hourly files found 25,122,244 lines, 25,122,231 unique event ids, and **13 duplicate ids** (13 extra rows), all within the same hour, each id appearing exactly twice. This matches the ClickHouse oracle's `dups=13` and the DATASET.md list. The duplicated file `2025-09-04-15.json.gz` is byte-identical to a fresh upstream download, and each pair is byte-identical, so the duplicates come from upstream GH Archive, not from download or fault injection.

| event id | file |
|---|---|
| 54259754938 | 2025-09-04-15.json.gz |
| 54259755435 | 2025-09-04-15.json.gz |
| 54259755605 | 2025-09-04-15.json.gz |
| 54259755686 | 2025-09-04-15.json.gz |
| 54259756077 | 2025-09-04-15.json.gz |
| 54302208065 | 2025-09-05-12.json.gz |
| 54311598642 | 2025-09-05-15.json.gz |
| 54311598868 | 2025-09-05-15.json.gz |
| 54311612937 | 2025-09-05-15.json.gz |
| 54345343429 | 2025-09-06-23.json.gz |
| 54399440510 | 2025-09-08-14.json.gz |
| 54460787350 | 2025-09-09-15.json.gz |
| 54478362028 | 2025-09-09-23.json.gz |

scale48 has 5 of them. The oracles keep their strict clean-input rule, so by owner decision the scale48 and scale168 cells are verified against the Python production reference. The implementations deduplicate by id, so the lake output is well defined.

## Bugs found, and the audit trail

| # | finding | root cause | status |
|---|---|---|---|
| 1 | .NET and Java scale168 timeout at 5400 s | LongSet bucket from top 24 hash bits | fixed (one line each), rerun and verified |
| 2 | .NET scale48 dq `bytes` diffs | `FileInfo.Length` on symlinks returns link length on Linux | fixed, rerun and verified |
| 3 | stress `verified=None` | driver overwrote `verified` | fixed, original records recomputed from `verify_fail` |
| 4 | .NET and Java faults line_no / lines_in shift | second pass rewound the line counter | fixed, rerun and verified |
| 5 | Julia faults 1% driver_error | raw invalid UTF-8 bytes in quarantine | fixed, rerun and verified |
| 6 | Julia faults 10% crash | Parquet2.jl statistics on an empty table | not fixed, reported as finding |
| 7 | startup-small block 0 `verified=False` | missing `ref_dir` for the small fixture | fixed, re-verified |

Recomputed verification of the original stress records, verified true / false / other: scale12 7/0/0, oversub_w16 7/0/0, oversub_w32 7/0/0, skew_hot 7/0/0, repeated12h 70/0/0, scale48 6/1/0 (.NET bytes), scale168 5/0/2 (.NET and Java timeouts), faults_1pct 4/2/1, faults_10pct 4/2/1.

Five of these seven (1 to 5) were bugs in our own implementations or the stress driver, one was a plan configuration issue, and one is an upstream library limitation. The implementation and driver bugs were found only because every output was verified against independent references. That is the strongest argument for verification-first benchmarking.

## Decision matrix for a platform architect

| criterion | Rust | .NET | Java | Python production | Go | Python-native | Julia |
|---|---|---|---|---|---|---|---|
| ETL w8 wall (12 h) | 11.303 s | 13.674 s | 15.548 s | 18.381 s | 19.342 s | 36.256 s | 74.786 s |
| vCPU-s / 1M events (etl w8) | 32.15 | 38.78 | 45.01 | 54.39 | 53.87 | 84.32 | 142.03 |
| scale168 wall | 133.477 s | 143.658 s (post-fix) | 140.774 s (post-fix) | 182.983 s | 215.922 s | 414.223 s | 690.335 s |
| 2 GB / 4 GB primary cap | fail / fail (RLIMIT_AS) | fail / fail (heap hard limit) | pass / pass (-Xmx) | fail / fail (RLIMIT_AS) | pass / pass (soft) | fail / pass (RLIMIT_AS) | pass / pass (soft hint) |
| runtime start, version w1 | 0.005 s | 0.062 s | 0.457 s | 1.462 s | 0.007 s | 0.139 s | 9.727 s |
| small input etl w8 | 0.961 s | 1.326 s | 2.018 s | 1.569 s | 1.400 s | 2.247 s | 27.058 s |
| faults 10% (after fixes) | ok | ok | ok | ok | ok | ok | crash |
| Iceberg V2 | native | RISKY/experimental | native | native | native | native | out of scope |
| code lines (tokei) | 1013 | 990 | 1162 | 406 | 1627 | 564 | 1187 |

How I would use this with a customer:

- **Batch throughput and compute cost dominate** (large hourly or daily loads): Rust, then .NET and Java, used the least compute per million events.
- **Team productivity and ecosystem dominate**: production Python wrote the pipeline in 406 code lines and stayed within about 1.6x of Rust on wall time at w8. Its multiprocessing memory must be sized on the sum over workers.
- **Predictable behaviour under hard memory limits**: Java passed both heap caps with almost unchanged time (16.368 s and 16.484 s).
- **Short-lived or frequent invocations**: Rust, Go and .NET start fast. Julia's startup cost makes it a poor fit for short jobs.
- **Iceberg in the write path**: check the maturity of the writer for your language first. Julia had no Iceberg stage here, and .NET relied on an experimental pre-1.0 library with a manifest workaround.

![Architect's trade-off: bubble scatter of disk footprint in MB on a log scale against vCPU-s per 1M events at etl w8, bubble size is peak RSS](https://raw.githubusercontent.com/firfircelik/six-language-pipeline-bench/main/article/charts/08_architect_tradeoff_quadrant.png)

*Deployment footprint against compute per 1M events at etl w8, with bubble size for peak RSS. Rust and Go sit in the compact, low-compute corner, while Julia is both the largest and the most expensive.*


## Limitations and caveats

- Shared box: absolute times carry noise, several cells fail the 5% A/A gate, and results are a snapshot of one machine. No cross-hardware check is included in v1.
- Warm cache only. Cold-cache cells were cancelled because the page cache cannot be dropped.
- Memory is sampled RSS, not cgroup memory.peak. Memory caps use heap limits or RLIMIT_AS, not cgroup limits.
- Stress cells are single observations without an A/A gate.
- Post-fix reruns ran later than the original runs on the same shared box.
- Stage breakdown columns are not directly comparable across rows (Java row encoding).
- Footprint numbers are installed-directory sizes.
- The in-language parser swap was prepared but is not part of the reported results.
- The Dockerfile has not been built (Docker is not installed on the box), and the CI workflow has not run on GitHub. `data/` is not in the repository, so data-dependent CI steps need fixtures restored first.
- Julia faults at 10% remains a crash.

## Reproducibility

Code, raw results and the audit trail are in the public repository: https://github.com/firfircelik/six-language-pipeline-bench

The repository contains the seven implementations with lockfiles, the harness, plans, verifier, protocol, contract and semantics documents, raw JSONL records for every main plan, the audit and post-fix records, a Dockerfile with pinned toolchains (Go 1.27.3, Rust 1.100.1, Temurin 25.0.5.1+2, Maven 3.9.16, .NET SDK 11.0.101, Julia 1.13.5) and a GitHub Actions workflow that builds all rows and verifies them on the smoke and faults fixtures. Input files are fetched by script and checked against sha256 hashes.

If you want another engine or language in the comparison, the harness is driven only by `impl/<lang>/impl.toml`, so a pull request that adds a row and passes the verifier is the most useful contribution.

## What's next

Part 2 moves to Wikipedia data: dense Unicode text plus CDC/SCD2. Part 3 uses OpenAlex for large joins and out-of-core work. A cross-hardware check on an isolated machine is planned as v1.1.
