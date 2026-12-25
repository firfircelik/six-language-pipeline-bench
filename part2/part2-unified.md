# Six Languages, Three Workloads, One Platform Question: Unicode CDC, Out-of-Core Joins, and SIGKILL Recovery on Kubernetes, Plus the Grand Finale

*By Firat Celik, Senior Data Platform Architect*

[Part 1 of this series](https://firatcelik.tech/writing/six-languages-one-messy-pipeline-gh-archive-benchmark) ran six language runtimes (Rust, Go, Python, Java, .NET and Julia) through a schema-heavy GH Archive JSON ETL pipeline, and Rust won. The code, fixtures, raw logs and verifiers for Part 1 are in the public repository [firfircelik/six-language-pipeline-bench](https://github.com/firfircelik/six-language-pipeline-bench). This Part 2 continues the same series on the same six runtimes, with the same rule that only independently verified runs count. The natural follow-up question from a platform owner is not "which language is fastest", but "which runtime gives me the cheapest, densest and most reliable data platform when the workload changes shape".

This unified Part 2 answers that with three very different production-shaped workloads, all measured on the same Intel Xeon host (8 vCPUs, 16,002 MiB RAM, Debian 13, Linux 6.12.115+), all checked by independent verifiers, and all translated into a Cloud TCO and Kubernetes pod-density scorecard:

- **Workload A: Wikipedia multilingual Unicode + CDC / SCD Type 2.** Real Wikimedia snapshots in Turkish, Japanese, Arabic, Russian and English, strict UTF-8 validation, NFC normalization, quarantine, and stateful SCD2 history.
- **Workload B: OpenAlex multi-way joins + out-of-core spill.** Four-table joins with array explosions (17,753,591 exploded edges), run unconstrained and under self-enforced 4 GB, 2 GB and 1 GB memory limits with spill to disk.
- **Workload C: Event-time streaming windows + late events + mid-flight SIGKILL.** 2.5 million events, 60 s tumbling event-time windows, a 30 s lateness allowance, deduplication, durable checkpoints, and a kill in the middle of the stream followed by `--resume`.

The short version: **no runtime wins everything, and the failures that matter are not the leaderboard gaps.** .NET wins both batch workloads. Rust dominates streaming and stays the most memory-efficient runtime almost everywhere. Java hits a GC cliff at the 2 GB cap that disappears again at 1 GB. Durable checkpointing consumes up to 55% of streaming time. And two runtimes that "passed" a 1 GB limit would be OOMKilled by a real 1 GiB Kubernetes memory limit. The finale then tested that prediction with a real kernel cgroup limit, added S3 lakehouse I/O and concurrent serving, and opened a community leaderboard.

## TL;DR for Data Platform Architects

1. **.NET 11 wins batch.** Workload A: 60.90 s steady median, lowest CPU cost (861.7 vCPU-s / 1M lines). Workload B unconstrained: 21.80 s, ahead of Python (32.29 s) and Rust (34.67 s).
2. **Rust owns memory and streaming.** Lowest peak RSS in Workload A (4,453.0 MiB) and in Workload B at 2 GB (663.5 MiB) and 1 GB (655.8 MiB). In Workload C it is first on throughput (2,030,052 events/s), first on recovery after SIGKILL (1.080 s), and smallest on memory (81.9 MiB).
3. **Java's GC cliff is at 2 GB, not 1 GB.** Workload B: Java slows down +83.9% at the 2 GB cap (48.38 s to 88.98 s, reps 58.66 / 88.98 / 102.30 s, IQR 21.82 s), but only +12.5% at the 1 GB cap (54.45 s).
4. **Rust and Go never paid a spill penalty.** At 1 GB, Rust is -3.3% and Go -0.0% versus unconstrained, with peak RSS of 655.8 MiB and 714.0 MiB.
5. **Self-enforced limits are not Kubernetes limits.** At `--mem-limit-mb 1024`, .NET peaked at 1,046.9 MiB and Julia at 1,791.5 MiB. Both finished and verified, but a 1 GiB cgroup memory limit would OOMKill them. They need a 2 GiB pod limit.
6. **Exactly-once recovery worked everywhere, at a price.** All 18 crash runs (6 languages x 3) were confirmed SIGKILLed, resumed, and produced output byte-identical to the independent oracle and to the clean run. But checkpoint time was 52.8% (Rust), 55.2% (Go), 52.6% (.NET), 41.0% (Python), 33.1% (Java) and 18.2% (Julia) of internal run time.
7. **Pod density is a CPU story for 8-worker batch pods and a memory story for small streaming pods.** With an 8 vCPU request, a 16 vCPU / 32 GiB node fits exactly one Workload A or B pod per node for every language. For single-threaded Workload C pods, memory decides: 102 pods per node at a 256 MiB limit class (Rust, Go, Python) versus 51 at 512 MiB (.NET, Java, Julia).
8. **The real cgroup test confirmed Julia and softened the .NET prediction.** Inside a kernel `memory.max` of 1024 MiB, Julia was OOMKilled in 3/3 runs. .NET completed 2/3 and threw `System.OutOfMemoryException` once, with peak RSS around 805 MB instead of the 1,046.9 MiB it reached under the self-enforced limit. Rust, Go, Python and Java passed 3/3.
9. **Rust wins S3 lakehouse I/O and concurrent serving.** MinIO round trip (list, download, compact, multipart upload): Rust 2.245 s, .NET 3.757 s, Julia 19.534 s. Serving with 64 concurrent workers: Rust p99 0.982 ms, .NET 2.995 ms, Go 3.012 ms, Python 48.159 ms, Julia 59.893 ms.

![Winner heatmap across six axes](charts/14_workload_winner_heatmap.png)

![Workload A wall time and IQR](charts/01_workload_a_wall_iqr.png)

## 1. Why These Three Workloads, and Why Together

A lakehouse platform rarely runs one shape of job. A typical Bronze to Silver to Gold estate mixes:

- **Text-heavy CDC ingestion** (Workload A), where decompression, Unicode handling and Parquet writes dominate, and where correctness bugs hide in encoding edge cases.
- **Relational enrichment and aggregation** (Workload B), where joins, explosions and skew dominate, and where the working set decides whether a job fits in memory or has to spill.
- **Streaming and recovery** (Workload C), where per-event latency, state size, checkpoint durability and restart behavior decide whether a pipeline is operationally safe.

Choosing a runtime, a pod size and a memory limit from one workload is how teams end up with nodes that look cheap on paper and OOMKill at 03:00. Measuring all three on the same box, with the same verification discipline, makes the trade-offs visible.

## 2. Common Methodology

### Hardware and host

| Item | Value |
|---|---|
| CPU | Intel(R) Xeon(R) Processor, 8 vCPUs |
| RAM | 16,002 MiB, no swap (recorded for Workload B) |
| OS / kernel | Debian GNU/Linux 13 (trixie), Linux 6.12.115+, glibc 2.41 |
| Storage | ext4 on /workspace (recorded for Workload B) |

### Runtime versions

| Language | Workload A | Workload B | Workload C |
|---|---|---|---|
| Rust | rustc 1.85.1 (lto=thin, codegen-units=1, panic=abort), arrow/parquet 54 | rustc 1.85.1, arrow/parquet 54, serde_json 1 | rustc 1.85.1 |
| Go | go1.27.3, CGO off, arrow-go v18.9.0, klauspost/gzip v1.20.3 | go1.27.3, CGO off, arrow-go v18.9.0, klauspost/compress v1.20.3 | go1.27.3 |
| Python | CPython 3.13.5, PyArrow 26.0.1 | CPython 3.15.0, orjson 3.13.0, PyArrow 26.0.1, DuckDB 2.0.1 | Python 3.13.5 |
| Java | Temurin OpenJDK 25.0.5.1 LTS, ParallelGC, -Xmx6g, parquet-java 1.17.1, Jackson 2.23.1 | OpenJDK 25.0.5.1 LTS, ParallelGC -Xmx6g unconstrained; G1GC with -Xmx = 65% of the limit when --mem-limit-mb is set; parquet-java 1.17.1, Jackson 2.23.1 | OpenJDK 25.0.5.1 LTS, ParallelGC, -Xms256m -Xmx6g |
| .NET | .NET 11.0.1, TieredPGO, ServerGC, ICU globalization, ParquetSharp 26.0.0 | .NET 11.0.1, TieredPGO, ServerGC, ParquetSharp 26.0.0 | .NET SDK 11.0.101 |
| Julia | Julia 1.13.5, utf8proc, Parquet2.jl 0.2.37 | Julia 1.13.5, project pinned by Manifest.toml | Julia 1.13.5 |

**Track caveat for Workload B:** the Python implementation is the production engine track (orjson + PyArrow + DuckDB out-of-core SQL), while the other five are language-native implementations. Python's very low vCPU-seconds in Workload B (21.1 vCPU-s unconstrained) reflects DuckDB doing the join work, so CPU cost comparisons that include Python in Workload B are not language-vs-language comparisons. Wall time and peak RSS remain comparable as end-to-end pipeline results.

### Measurement rules

- **Wall time** is process spawn to exit and includes runtime startup (JVM start, .NET start, Julia compilation and package loading).
- **Peak RSS** is measured over the whole process tree. Workload B uses max(wait4 ru_maxrss, 50 ms /proc descendant RSS sum); Workload C samples the process tree every 2 ms. Values labeled "MB" in the result files are MiB (KiB / 1024).
- **Steady-state medians** exclude the warmup / first repetition where the protocol defines one. Workload A: repetition 0 is reported as first/cold, repetitions 1 to 3 form the steady median and IQR. Workloads B and C: 1 warmup + 3 measured runs (Workload B 4 GB and 1 GB points: 3 measured runs, no warmup, seeded random order per repetition).
- **Pinning:** Workloads A and B pin CPUs with `taskset` (0-7 for w=8, 0-3 for w=4) and runtime thread settings. Workload C runs single-threaded event loops.
- **Verification first:** unverified runs do not count. Workload A uses 18 checks, Workload B uses 20 checks, Workload C compares three output files byte-for-byte against an independent stdlib oracle.

## 3. Workload A: Wikipedia Multilingual Unicode + CDC / SCD Type 2

> **Punch line:** .NET is the fastest batch runtime (60.90 s), but Rust does the same verified SCD2 job in less than half the memory (4,453.0 MiB versus 9,085.7 MiB).

### Dataset and contract

- **Source:** 40 real Wikimedia `pages-articles` XML dumps, eight monthly snapshots (2026-05-01 to 2026-12-01) across trwiki, jawiki, arwiki, ruwiki and simplewiki, MD5-verified against Wikimedia and logged with SHA-256.
- **main fixture:** 1.6 GB compressed, 8 monthly batches, 185,649 lines, 23,727 distinct pages, 60,115 SCD2 rows.
- **Fault fixtures:** `faults_1pct` (92 quarantined rows) and `faults_10pct` (928 quarantined rows across 6 fault classes: invalid UTF-8, duplicate key, missing page id, malformed JSON, bad timestamp, out-of-order timestamp).
- **Outputs:** `scd2_pages.parquet`, `cdc_events.parquet`, `quarantine.parquet`, `dq_summary.json`, `_checkpoint.json`, Parquet zstd level 3, fsync on output files and directory.

### Primary results (main, w=8)

| Rank | Language | First/Cold (s) | Steady Median (s) | IQR (s) | vCPU-s / 1M | Peak RSS (MiB) | Peak RSS (GiB) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | .NET 11 | 59.15 | **60.90** | 4.07 | **861.7** | 9,085.7 | 8.87 |
| 2 | Java 25 | 70.81 | 71.12 | **0.65** | 1,039.1 | 6,262.8 | 6.12 |
| 3 | Rust 1.85 | 79.88 | 82.19 | 5.82 | 882.4 | **4,453.0** | **4.35** |
| 4 | Go 1.27 | 103.10 | 109.28 | 11.04 | 1,599.4 | 9,818.5 | 9.59 |
| 5 | Python 3.13 | 115.12 | 115.79 | 99.71 | 1,974.4 | 11,677.4 | 11.40 |
| 6 | Julia 1.13 | 160.31 | 176.63 | 77.40 | 2,232.9 | 6,543.0 | 6.39 |

All 24 primary runs completed with 0 timeouts and verified outputs. .NET is fastest and cheapest in CPU, Java is the most predictable (0.65 s IQR), and Rust uses the least memory by a wide margin.

![Workload A peak RSS](charts/02_workload_a_peak_rss.png)

![Speed versus memory Pareto frontier](charts/15_pareto_speed_vs_memory.png)

The Pareto view puts speed and memory on the same picture. In Workload A the frontier has three runtimes: Rust (smallest memory), Java and .NET (fastest). In Workload B at the 1 GB cap only Rust and .NET remain on the frontier, and in Workload C Rust alone dominates every other runtime on both axes.

### Where the time went

Steady-state median stage timers on main, w=8:

| Language | Read + Gunzip (s) | Parse + Unicode NFC + Clean (s) | SCD2 State (s) | Parquet Write + fsync (s) |
|---|---:|---:|---:|---:|
| .NET 11 | **17.95** | **16.71** | 0.10 | 23.22 |
| Java 25 | 27.22 | 21.64 | 0.16 | **19.48** |
| Rust 1.85 | 24.74 | 27.78 | 0.19 | 26.72 |
| Go 1.27 | 36.99 | 36.58 | 0.11 | 33.19 |
| Python 3.13 | 30.31 | 51.61 | 0.38 | 28.57 |
| Julia 1.13 | 52.15 | 60.24 | 0.14 | 39.90 |

The SCD Type 2 state logic itself costs between 0.10 s and 0.38 s in every language. More than 99% of the time is decompression, JSON parsing with Unicode NFC cleaning, and Parquet serialization. Teams that spend weeks tuning SCD2 merge SQL while ignoring gzip and Unicode throughput are optimizing the wrong stage.

### Incremental 6+2, idempotent reruns and fault injection

| Language | Incremental 6+2 (s) | Idempotent rerun (s) | faults_1pct (s) | faults_10pct (s) |
|---|---:|---:|---:|---:|
| Java 25 | **39.65** | 2.66 | 8.37 | 8.37 |
| .NET 11 | 45.66 | 2.61 | 6.17 | **6.17** |
| Rust 1.85 | 52.18 | **2.21** | **6.16** | 6.41 |
| Go 1.27 | 61.15 | 2.46 | 9.57 | 9.87 |
| Python 3.13 | 67.69 | 2.56 | 10.83 | 11.03 |
| Julia 1.13 | 97.31 | 17.50 | 32.66 | 33.16 |

Java wins the incremental CDC case. On idempotent no-op reruns five languages finish between 2.21 s and 2.66 s, while Julia pays 17.50 s for startup and compilation even when nothing is processed. All six languages survived 10% faults with flat latency.

### Correctness and memory traps found in Workload A

- **Four Unicode versions on one box:** Python 15.1.0, Java and .NET 16.0.0, Go and Julia 17.0.0, Rust 18.0.0. NFC and category Cc were stable across versions for this dataset, but cross-language content hashing in a lakehouse needs explicit Unicode governance.
- **Silent lone surrogates:** Go `encoding/json` and Java Jackson accepted unpaired `\uD800..\uDFFF` escapes without error until explicit guards were added.
- **.NET globalization:** `InvariantGlobalization=true` had to be turned off so .NET loads the system ICU 76.1 library for NFC.
- **Arrow and Parquet limits at 1.6 GB:** Rust arrow-rs hit the 32-bit `Utf8` 2 GiB offset panic (fixed with `LargeUtf8` and 4,096-row batches). Go arrow-go hit a 12.2 GB write OOM and later a 12.3 GB incremental `ReadTable()` OOM (fixed with `LargeString`, small flushes and a streaming reader). Java hit an OOM from UTF-16 `String` inflation plus 1 GiB row groups (fixed with UTF-8 `byte[]` and 128 MiB row groups). Julia Parquet2.jl crashed on empty tables with statistics enabled and OOMed with 65,536-row groups.
- **The verifier itself OOMed** at 13 to 14 GB until it was rewritten to stream `text_clean` in 2,048-row batches, bringing it down to 2.45 GB. Reconciliation jobs must be engineered as streaming systems too.

### Memory caps in Workload A (no spill path)

Under 4 GB and 2 GB caps, every implementation with a hard cap (Rust and Python via RLIMIT_AS, Java via `-Xmx`, .NET via `DOTNET_GCHeapHardLimit`) failed with OOM, which is expected because even Rust's natural peak is 4,453.0 MiB. Go (`GOMEMLIMIT`) and Julia (`--heap-size-hint`) use soft targets: they exceeded the cap (Go 4,834.59 MiB at 4 GiB and 4,800.89 MiB at 2 GiB; Julia 5,662.08 MiB and 5,538.75 MiB) and finished verified. This is exactly why Workload B adds an explicit spill path.

## 4. Workload B: OpenAlex Multi-Way Joins and Out-of-Core Spill

> **Punch line:** Tightening the memory limit does not slow every runtime equally: Rust and Go spill almost for free, while Java loses 83.9% at 2 GB and gets most of it back at 1 GB.

### Dataset and contract

- **Source:** public OpenAlex snapshot (2026-10-14), `works`, `authors`, `institutions`, `sources`, SHA-256 manifests.
- **main fixture:** 2,535.3 MB compressed, about 633k works, exploded edges 17,753,591 (work_authors 2,825,816 + work_author_inst 2,456,473 + citation_edges 12,471,302).
- **Pipeline:** 4-table multi-way joins including a citation self-join, deduplication by `updated_date`, aggregations into `inst_year_metrics.parquet`, `source_citation_flow.parquet`, `top_authors_rollup.parquet`, plus `quarantine.parquet`, `dq_summary.json` and `_checkpoint.json`.
- **Spill:** with `--mem-limit-mb` and `--spill-dir`, implementations partition intermediate state to disk and must produce outputs identical to the unconstrained run.
- **Verification:** 20 checks per verified run, streaming comparison against DuckDB-built references.

### The 4-point memory curve (main, w=8)

| Language | Wall uncon. (s) | Wall 4 GB (s) | Wall 2 GB (s) | Wall 1 GB (s) | RSS uncon. (MiB) | RSS 4 GB (MiB) | RSS 2 GB (MiB) | RSS 1 GB (MiB) | 4 GB vs uncon. | 2 GB vs uncon. | 1 GB vs uncon. | 1 GB status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| .NET 11 | **21.80** | **24.18** | **24.69** | **24.16** | 2,420.4 | 1,020.8 | 1,041.1 | 1,046.9 | +10.9% | +13.3% | +10.8% | PASS_EXCEEDED |
| Python 3.15 + DuckDB | 32.29 | 30.16 | 39.04 | 37.01 | **1,289.6** | 1,310.3 | 970.6 | 863.4 | -6.6% | +20.9% | +14.6% | PASS_HONORED |
| Rust 1.85 | 34.67 | 34.57 | 34.23 | 33.53 | 1,416.6 | **649.9** | **663.5** | **655.8** | -0.3% | -1.3% | -3.3% | PASS_HONORED |
| Go 1.27 | 38.24 | 35.68 | 38.19 | 38.23 | 3,061.1 | 843.3 | 848.9 | 714.0 | -6.7% | -0.1% | -0.0% | PASS_HONORED |
| Java 25 | 48.38 | 52.47 | 88.98 | 54.45 | 4,909.9 | 1,371.8 | 1,359.7 | 986.1 | +8.5% | **+83.9%** | +12.5% | PASS_HONORED |
| Julia 1.13 | 178.27 | 168.26 | 170.34 | 174.81 | 3,091.4 | 1,835.0 | 1,862.9 | 1,791.5 | -5.6% | -4.4% | -1.9% | PASS_EXCEEDED |

The Milestone 3 matrix (unconstrained, 2 GB, skew_faults, idempotent rerun) ran 84 runs (72 measured + 12 warmup) with 0 failures and 24/24 verifications at 20/20. The 4 GB and 1 GB points added 36 runs with 0 failures and 12/12 verifications at 20/20.

![Workload B wall time curve](charts/03_workload_b_spill_wall_curve.png)

![Workload B slowdown](charts/05_workload_b_spill_slowdown.png)

### Finding B1: Java's GC cliff sits at 2 GB

Java's unconstrained peak RSS was 4,909.9 MiB, the largest in the matrix. At 4 GB it slowed +8.5%. At 2 GB it slowed **+83.9%**, and the three measured repetitions spread widely (58.66 s, 88.98 s, 102.30 s, IQR 21.82 s), while CPU cost rose from 265.59 to 423.75 vCPU-s (+59.5%). At 1 GB, Java recovered to 54.45 s (+12.5%) with a tight IQR of 1.39 s and 986.1 MiB peak RSS.

Two facts from the Java launcher (`part3-openalex-joins/impl/java/bin/javadata-p3`) are important for interpreting this. First, unconstrained Java runs use ParallelGC with -Xmx6g, but whenever --mem-limit-mb is passed the launcher switches to **G1GC** and sets -Xmx to 65% of the limit: 2,662 MB at 4 GB, 1,331 MB at 2 GB and 665 MB at 1 GB. So the capped points differ from the unconstrained point in both heap size and collector. Second, the spill path itself is the same at all three caps: Java wrote the same 525.3 MB in 64 spill files at 4 GB, 2 GB and 1 GB.

The cliff is therefore measured, but its root cause was not profiled. Plausible contributors, which remain hypotheses, are G1GC behavior with a 1,331 MB heap at the 2 GB setting (concurrent marking and mixed collections competing with 8 workers), heap sizing that interacts badly with the partitioning buffers at that specific budget, and run-to-run variance (the 2 GB repetitions span 58.66 s to 102.30 s). A GC log comparison across the three caps would settle it and is a good candidate for a follow-up or a community PR. Whatever the mechanism, the operational lesson is clear: **a memory limit is a tuning parameter with non-monotonic effects on managed runtimes, and launchers that change collectors or heap ratios under a limit are part of the system under test.** Do not assume that tightening a limit changes performance smoothly. Benchmark the exact limit, collector and heap setting you intend to run on the pod.

### Finding B2: Rust and Go spill for free

Rust stayed between 33.53 s and 34.67 s across all four points, and Go between 35.68 s and 38.24 s. Both cut peak RSS sharply: Rust from 1,416.6 MiB unconstrained to 655.8 MiB at 1 GB, Go from 3,061.1 MiB to 714.0 MiB. For a platform team this means predictable latency under tight limits, which is worth more than a small unconstrained lead.

### Finding B3: .NET is fastest but pays a spill tax and misses 1 GiB

.NET remains the fastest at every point (21.80 s unconstrained, 24.18 s, 24.69 s, 24.16 s), a spill penalty of about 11% to 13%. Its peak RSS under caps settles around 1.02 to 1.05 GiB, and at the 1 GB cap it reached 1,046.9 MiB, above 1,024 MiB.

### Finding B4: Julia has a memory floor near 1.8 GB

Julia's peak RSS under caps was 1,835.0 MiB (4 GB), 1,862.9 MiB (2 GB) and 1,791.5 MiB (1 GB). It did not slow down (between -5.6% and -1.9% versus unconstrained), but it could not get below roughly 1.8 GB, and it stayed the slowest by a factor of about 7 versus .NET.

![Workload B peak RSS curve](charts/04_workload_b_spill_peak_rss_curve.png)

### Finding B5: Self-enforced limits versus Kubernetes limits

`--mem-limit-mb` is honored by each implementation's own spill logic. It is not a kernel-enforced cgroup limit. Status `PASS_EXCEEDED` means the run finished and verified but its peak RSS exceeded the requested limit. At 1 GB that happened for .NET (1,046.9 MiB median, 1,047.1 MiB max) and Julia (1,791.5 MiB median, 1,856.4 MiB max). **In Kubernetes, a pod with `resources.limits.memory: 1Gi` running either of these would be OOMKilled.** The minimum safe pod limit for both is 2 GiB, which halves their memory-side pod density compared with a 1 GiB limit.

### Spill volume

Spill bytes written on main: .NET and Julia 687.3 MB (64 files), Rust and Go 565.8 MB (64 files), Java 525.3 MB (64 files), Python 372.0 MB (57 files). Relative to the 2,535.3 MB compressed input, that is 0.271, 0.223, 0.207 and 0.147 respectively. No spill files were left behind after exit.

### Skew, faults and idempotent reruns

| Language | skew_faults w=4 (s) | skew RSS (MiB) | Idempotent rerun, smoke w=4 (s) |
|---|---:|---:|---:|
| Rust 1.85 | **3.12** | **132.9** | **0.021** |
| Go 1.27 | 3.26 | 313.9 | **0.021** |
| .NET 11 | 4.04 | 284.1 | 0.102 |
| Python | 4.31 | 634.2 | 0.182 |
| Java 25 | 12.40 | 1,385.7 | 0.323 |
| Julia 1.13 | 33.04 | 1,023.2 | 9.913 |

On the skewed and dirty fixture the ranking changes again: Rust and Go lead, and Java drops behind Python. On no-op idempotent reruns Julia again pays a startup and compilation cost (9.913 s).

## 5. Workload C: Event-Time Streaming, Late Events and SIGKILL Recovery

> **Punch line:** All six runtimes recovered from a mid-flight SIGKILL with byte-identical output, but durable checkpoints consumed 33% to 55% of internal run time for five of them, and Rust was first on throughput, recovery and memory.

### Dataset and semantics

- **Input:** `events.jsonl`, 2,524,950 rows (2,500,000 unique events + 24,950 duplicate rows), 225.6 MB, seed 20261224, 5,000 keys with a Zipf-like distribution. About 10% of events are delayed 1 to 60 s and about 2% are delayed 91 to 240 s.
- **Windows:** 60 s tumbling event-time windows, 30 s watermark lateness allowance, deduplication by `event_id`. Late events go to a side output. All values are integer cents, so there is no floating-point drift.
- **Checkpoints:** every 250,000 rows, written as tmp file, `fsync`, atomic `rename`, directory `fsync`, with a CRC32 and footer. All six implementations write the same checkpoint bytes (100,100,265 bytes across 10 checkpoints).
- **Resume:** load the newest valid checkpoint, restore dedup state, aggregates, late output and watermark, and continue at `last_committed_seq + 1`. Replaying the tail cannot double count.
- **Crash protocol:** 3 crash runs per language. The harness polls the checkpoint directory every 2 ms and sends SIGKILL to the process tree a random 40 to 160 ms after the checkpoint at seq 1,249,999 (the 5th checkpoint, about 50% of the stream), confirms the death was SIGKILL, restarts with `--resume`, and verifies.

### Clean steady runs

| Language | Median wall (s) | Throughput (events/s) | Peak RSS (MiB) | Checkpoint time (s) | Checkpoint overhead | Recovery (s) | Crash total (s) | RSS on resume (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Rust 1.85 | **1.244** | **2,030,052** | **81.9** | **0.643** | 52.8% | **1.080** | **1.571** | **81.4** |
| Go 1.27 | 1.849 | 1,365,719 | 148.7 | 1.018 | 55.2% | 1.436 | 1.978 | 153.7 |
| .NET 11 | 2.021 | 1,249,205 | 361.0 | 1.014 | 52.6% | 1.821 | 2.659 | 351.1 |
| Java 25 | 2.667 | 946,640 | 310.6 | 0.857 | 33.1% | 2.160 | 3.445 | 361.3 |
| Python 3.13 | 6.416 | 393,565 | 211.1 | 2.575 | 41.0% | 3.676 | 6.031 | 222.6 |
| Julia 1.13 | 7.514 | 336,037 | 464.8 | 1.070 | **18.2%** | 6.279 | 10.130 | 475.9 |

![Workload C throughput](charts/06_workload_c_throughput.png)

### Crash recovery results

All 18 crash runs were confirmed SIGKILLed. In 17 of 18, the process had written 5 checkpoints and resumed from seq 1,249,999. In one Rust run, the 6th checkpoint had already landed before the kill, so it resumed from seq 1,499,999. Every recovered output passed verification against the oracle and byte-for-byte against the same language's clean output, and there is exactly 1 distinct output hash set across all clean and recovered runs of all languages:

- `windows.jsonl` sha256 `2c4d7ce472c508755a287caaf17d7171d233511461cdc6a6c944d6dd2ecdbbbd`
- `late_events.jsonl` sha256 `72bdca4b53d5a674a5b2cf2beb5c49fd769761f0dab42c75cb4e0ebbf146690c`
- `metrics.json` sha256 `81c5618021a30d5ef64e7183d556027c4d3ac95cdd288877ede5aae4ec4dde67`

![Workload C clean vs SIGKILL recovery](charts/07_workload_c_clean_vs_sigkill_recovery.png)

Recovery time scales with how much of the stream remains plus startup cost: Rust 1.080 s, Go 1.436 s, .NET 1.821 s, Java 2.160 s, Python 3.676 s, Julia 6.279 s. The crash total (time before kill + recovery) is 1.571 s for Rust versus 10.130 s for Julia.

### Finding C1: The checkpoint fsync tax

Checkpoint overhead is checkpoint seconds divided by internal run time. It ranges from 18.2% (Julia) to 55.2% (Go): Go 55.2%, Rust 52.8%, .NET 52.6%, Python 41.0%, Java 33.1%, Julia 18.2%. Julia's low percentage is partly because its processing itself is slow, not because its checkpoint is cheap (1.070 s, similar to Go and .NET).

For platform design this matters more than it first appears. Durability guarantees are paid in fsync latency on every checkpoint. On network-attached or shared storage, fsync is usually slower than on the local ext4 used here, so the tax can grow. Checkpoint interval, storage class and whether the pipeline truly needs per-checkpoint durability are capacity decisions, not just code decisions.

![Workload C checkpoint fsync overhead](charts/08_workload_c_checkpoint_fsync_overhead.png)

### Finding C2: Correctness depends on indexing discipline

Binary checkpoint formats mix 0-based offsets with languages whose arrays are 1-based. The Julia Workload C source documents this explicitly (`off is 0-based` on its 64-bit reader, which indexes with `off+1`). The brief for this article also refers to a Julia 1-based indexing bug caught by the verifier during development. The published result files contain only passing runs (every clean and crash run verified), and no pre-fix audit log was retained for Workloads B or C, so this article does not describe that bug beyond noting the risk. The general lesson stands: an independent byte-for-byte oracle is what turns an indexing slip into a failed check instead of silently wrong window counts.

## 6. Cloud TCO and Kubernetes Pod-Density Scorecard

> **Punch line:** .NET leads raw speed (0.907), but Rust leads the balanced architectural score (0.934) because memory, pod density and recovery count too.

The scorecard is computed by `scripts/compute_tco_k8s.py` from the verified result files only. Full tables are in `results/tco_k8s_scorecard.md` and `results/tco_k8s_scorecard.json`.

### Assumptions (stated so anyone can recompute)

- **Node:** 16 vCPU / 32 GiB RAM, with 20% headroom reserved, so usable = 12.8 vCPU and 26,214.4 MiB.
- **CPU request per pod:** 8 vCPU for Workloads A and B (both ran with 8 pinned workers), 1 vCPU for Workload C (single-threaded event loops).
- **Schedulable pod density** = min(floor(usable RAM / pod memory), floor(usable vCPU / CPU request)).
- **Memory-only pod density** = floor(usable RAM / pod memory). This is the packing ceiling when CPU requests are lowered or pods from different workloads share the node.
- **Pod memory** uses limit classes: the smallest of 256 MiB, 512 MiB, 1, 2, 4, 8, 16, 32 GiB that fits the measured median peak RSS, raised to the minimum safe limit where the self-enforced cap was exceeded.
- **Reference rates:** AWS us-east-1 Linux on-demand, c7i.4xlarge at $0.7140 per hour (16 vCPU, 32 GiB) and m7i.4xlarge at $0.8064 per hour (16 vCPU, 64 GiB), from the AWS public price list published 2026-12-24T01:39:42Z. These are reference rates for relative comparison only. They exclude storage, network, spill disk I/O, idle time, discounts and regional differences.
- **Dedicated-node cost** = wall_s / 3600 x hourly rate (the job owns the node). **Packed cost** = dedicated cost / schedulable density.
- **Rows:** A = 185,649 input lines, B = 17,753,591 exploded edges, C = 2,524,950 input rows.

### Pod density and cost highlights (c7i.4xlarge reference rate)

| Workload | Language | Wall (s) | Peak RSS (MiB) | Min safe limit | Schedulable pods/node | Memory-only pods/node | Dedicated $/100 runs | Dedicated $/1B rows |
|---|---|---:|---:|---|---:|---:|---:|---:|
| A | .NET 11 | 60.897 | 9,085.7 | 16 GiB | 1 | 1 | 1.2078 | 65.0577 |
| A | Java 25 | 71.115 | 6,262.8 | 8 GiB | 1 | 3 | 1.4104 | 75.9739 |
| A | Rust 1.85 | 82.192 | 4,453.0 | 8 GiB | 1 | 3 | 1.6301 | 87.8077 |
| A | Python 3.13 | 115.792 | 11,677.4 | 16 GiB | 1 | 1 | 2.2965 | 123.7034 |
| B 1 GB | .NET 11 | 24.159 | 1,046.9 | 2 GiB (over 1 GiB) | 1 | 12 | 0.4792 | 0.2699 |
| B 1 GB | Rust 1.85 | 33.535 | 655.8 | 1 GiB | 1 | 25 | 0.6651 | 0.3746 |
| B 1 GB | Java 25 | 54.446 | 986.1 | 1 GiB | 1 | 25 | 1.0798 | 0.6082 |
| B 1 GB | Julia 1.13 | 174.812 | 1,791.5 | 2 GiB (over 1 GiB) | 1 | 12 | 3.4671 | 1.9529 |
| C clean | Rust 1.85 | 1.244 | 81.9 | 256 MiB | 12 | 102 | 0.0247 | 0.0977 |
| C clean | .NET 11 | 2.021 | 361.0 | 512 MiB | 12 | 51 | 0.0401 | 0.1588 |
| C clean | Julia 1.13 | 7.514 | 464.8 | 512 MiB | 12 | 51 | 0.1490 | 0.5902 |

(The table shows selected rows; the full scorecard covers all six languages in six scenarios: A, B unconstrained, B 2 GB, B 1 GB, C clean and C recovery.)

**What an architect should take from this:**

- **Batch pods are CPU-bound on density.** An 8 vCPU request on a node with 12.8 usable vCPUs allows one A or B pod per node whatever the language. Memory still matters for bin packing with other pods: in Workload A, Rust, Java and Julia fit in an 8 GiB limit (3 per node by memory), while .NET, Go and Python need 16 GiB (1 per node by memory).
- **Spill changes the density math in Workload B.** At the 1 GB cap, Rust, Go, Python and Java fit a 1 GiB limit (25 per node by memory), while .NET and Julia need 2 GiB (12 per node by memory).
- **Streaming pods are memory-bound once CPU requests are small.** At 1 vCPU per pod, 12 pods fit by CPU, but by memory a 256 MiB class fits 102 and a 512 MiB class fits 51.
- **Cost follows wall time when density is equal.** Dedicated-node cost per run is proportional to wall time, so .NET is cheapest per run in A and B, and Rust is cheapest in C.

![Cloud TCO and pod density](charts/10_cloud_tco_k8s_pod_density.png)

### Normalized architectural scorecard

Each component is a ratio to the best language in each scenario (1.0 = best), aggregated with the geometric mean across A, B unconstrained, B 2 GB, B 1 GB and C clean. Recovery uses the median `--resume` time after SIGKILL. The composite is the unweighted mean of the four components; the weights are a choice, not a measurement.

| Language | Speed | Memory efficiency | Pod density (memory only) | Recovery | Composite |
|---|---:|---:|---:|---:|---:|
| Rust | 0.753 | 0.981 | 1.000 | 1.000 | **0.934** |
| Go | 0.614 | 0.597 | 0.699 | 0.752 | 0.665 |
| .NET | **0.907** | 0.473 | 0.454 | 0.593 | 0.607 |
| Python | 0.491 | 0.599 | 0.803 | 0.294 | 0.546 |
| Java | 0.467 | 0.437 | 0.570 | 0.500 | 0.493 |
| Julia | 0.170 | 0.365 | 0.565 | 0.172 | 0.318 |

Rust leads the balanced scorecard because it is near the top on memory, density and recovery while staying competitive on speed. .NET leads pure speed but gives back ground on memory and density. If your platform is latency-bound batch with generous node memory, weight speed higher and .NET moves up. If it is a dense multi-tenant Kubernetes cluster, weight memory and density higher and Rust moves further ahead.

![Cross-workload scorecard](charts/09_cross_workload_scorecard.png)

## Mathematical Proofs and Worked Calculations

> **Punch line:** Every headline in this article can be recomputed by hand from the verified JSON result files. The five calculations below show exactly how.

All inputs below are medians (or per-run values where stated) from `part2-wikipedia-scd2/results/summary.json`, `part3-openalex-joins/results/mem_cliff_summary.json`, `part4-streaming-sigkill/results/raw.jsonl` and `results/tco_k8s_scorecard.json`. Percentages in the tables earlier in this article are rounded to one decimal; the calculations use the unrounded ratios.

### M1. Dispersion and stability: relative IQR

**Formula.** Relative dispersion = IQR / median, where IQR is the interquartile range of the measured repetitions. Lower means more predictable run times.

**D = IQR(T) / median(T)**

**Worked example, Java at the Workload B 2 GB cap.** The three measured repetitions were 58.660 s, 88.981 s and 102.301 s, with median 88.981 s and IQR 21.821 s:

**D(Java, 2 GB) = 21.821 / 88.981 = 0.2452 = 24.5%**

| Workload B point | Median wall (s) | IQR (s) | Relative IQR |
|---|---:|---:|---:|
| Java, unconstrained | 48.376 | 1.378 | 2.8% |
| Java, 4 GB | 52.471 | 1.923 | 3.7% |
| **Java, 2 GB** | 88.981 | 21.821 | **24.5%** |
| Java, 1 GB | 54.446 | 1.389 | 2.6% |
| Rust, unconstrained | 34.673 | 0.728 | 2.1% |
| Rust, 2 GB | 34.230 | 1.246 | 3.6% |
| Rust, 1 GB | 33.535 | 1.697 | 5.1% |
| .NET, 2 GB | 24.692 | 1.054 | 4.3% |
| Go, 2 GB | 38.190 | 1.856 | 4.9% |

Java is stable at every other point (2.6% to 3.7%), and Rust stays between 2.1% and 5.1% at every cap. Only Java at 2 GB jumps to 24.5%, about 8.6 times its own unconstrained dispersion (24.52 / 2.85 = 8.6). With three repetitions the IQR is a coarse statistic, but the spread itself is plain in the raw repetitions: 58.66 s to 102.30 s.

For comparison, in Workload A the relative IQR is 0.9% for Java (0.651 / 71.115), 6.7% for .NET (4.066 / 60.897), 7.1% for Rust (5.819 / 82.192), and 86.1% for Python (99.705 / 115.792).

### M2. Spill elasticity

**Formula.** Spill elasticity is the percentage change in wall time divided by the percentage change in peak RSS, both relative to the same language's unconstrained run:

**E_spill = %ΔT / %ΔR**

**%ΔT = (T_cap / T_unconstrained − 1) × 100**

**%ΔR = (R_cap / R_unconstrained − 1) × 100**

When the cap lowers memory (%ΔR < 0), E near 0 means the memory was saved for free, a negative E means the saving cost time, and a positive E means the capped run was faster. The sign convention only holds when %ΔR is negative, which is true for every capped point below except Python at 4 GB.

**Worked examples at the 2 GB cap.**

- **Rust:** %ΔT = (34.230 / 34.673 - 1) x 100 = -1.28%; %ΔR = (663.5 / 1,416.6 - 1) x 100 = -53.16%; E = -1.28 / -53.16 = **+0.024**
- **Go:** %ΔT = (38.190 / 38.238 - 1) x 100 = -0.13%; %ΔR = (848.9 / 3,061.1 - 1) x 100 = -72.27%; E = -0.13 / -72.27 = **+0.002**
- **.NET:** %ΔT = (24.692 / 21.799 - 1) x 100 = +13.27%; %ΔR = (1,041.1 / 2,420.4 - 1) x 100 = -56.99%; E = 13.27 / -56.99 = **-0.233**
- **Java:** %ΔT = (88.981 / 48.376 - 1) x 100 = +83.94%; %ΔR = (1,359.7 / 4,909.9 - 1) x 100 = -72.31%; E = 83.94 / -72.31 = **-1.161**

| Language | 2 GB: %ΔT | 2 GB: %ΔR | 2 GB: E | 1 GB: %ΔT | 1 GB: %ΔR | 1 GB: E |
|---|---:|---:|---:|---:|---:|---:|
| Rust | -1.28% | -53.16% | +0.024 | -3.28% | -53.71% | +0.061 |
| Go | -0.13% | -72.27% | +0.002 | -0.02% | -76.68% | +0.000 |
| Julia | -4.45% | -39.74% | +0.112 | -1.94% | -42.05% | +0.046 |
| .NET | +13.27% | -56.99% | -0.233 | +10.83% | -56.75% | -0.191 |
| Python | +20.88% | -24.74% | -0.844 | +14.61% | -33.05% | -0.442 |
| Java | **+83.94%** | -72.31% | **-1.161** | +12.55% | -79.92% | -0.157 |

Reading: at 2 GB, Java pays about 1.16% of extra wall time for every 1% of memory it gives up, while Rust and Go pay essentially nothing. At 1 GB, Java's elasticity returns to -0.157, close to .NET's -0.191. Julia's positive elasticity is real but comes with a memory floor: it only gives up about 40% of its RSS.

![Spill elasticity quadrant](charts/16_spill_elasticity_quadrant.png)

### M3. Checkpoint durability tax

**Formula.** Internal streaming time splits into compute and durable checkpointing:

**T_internal = T_compute + N_ckpt × T_ckpt**

**Tax = (N_ckpt × T_ckpt) / T_internal**

Each clean run writes N_ckpt = 10 checkpoints, 100,100,265 bytes in total, so each checkpoint is 10,010,026.5 bytes (about 10.0 MB, 9.55 MiB), written as a temporary file, fsynced, renamed, with a directory fsync. T_ckpt is the measured checkpoint time per checkpoint, and it includes serialization, fsync and rename.

**Worked example, Rust, clean run 3** (the run whose tax equals the published median tax of 52.8%):

**T_internal = 0.641925 + 10 × 0.071718 = 0.641925 + 0.717179 = 1.359104 s**

**Tax(Rust) = 0.717179 / 1.359104 = 0.5277 = 52.8%**

| Language | Run | T_compute (s) | 10 x T_ckpt (s) | T_internal (s) | Tax | Published median tax |
|---|---|---:|---:|---:|---:|---:|
| Rust | rep 3 | 0.641925 | 0.717179 | 1.359104 | 52.8% | 52.8% |
| Go | rep 3 | 0.822370 | 1.013590 | 1.835960 | 55.2% | 55.2% |
| .NET | rep 3 | 0.910181 | 1.009172 | 1.919353 | 52.6% | 52.6% |
| Java | rep 1 | 1.732969 | 0.856643 | 2.589612 | 33.1% | 33.1% |
| Python | rep 2 | 3.619507 | 2.513148 | 6.132655 | 41.0% | 41.0% |
| Julia | rep 1 | 4.798910 | 1.069743 | 5.868653 | 18.2% | 18.2% |

Each row is the run whose tax is the median of the three clean runs, so the equation balances exactly. The model also shows the lever: the tax depends on N_ckpt x T_ckpt relative to compute. If the same Rust run checkpointed half as often (5 checkpoints) at the same per-checkpoint cost, checkpoint time would be 5 x 0.071718 = 0.358590 s and the tax would fall to 0.358590 / (0.641925 + 0.358590) = 35.8%, at the cost of replaying more rows after a crash. That projection assumes per-checkpoint cost stays constant; it was not measured.

### M4. Kubernetes pod density and cloud TCO

**Formulas.**

**P_node = min( floor(C_usable / c_req) , floor(M_usable / m_req) )**

**Cost_100 = 100 × (T_med / 3600) × (R_node / P_node)**

With C_usable = 16 x 0.8 = 12.8 vCPU, M_usable = 32,768 x 0.8 = 26,214.4 MiB, and R_node = $0.7140 per hour (c7i.4xlarge). P_node = 1 gives the dedicated-node cost.

**Worked examples, Workload A (c_req = 8 vCPU).**

- .NET: m_req = 16 GiB = 16,384 MiB. P = min(floor(12.8 / 8), floor(26,214.4 / 16,384)) = min(1, 1) = 1. Cost_100 = 100 x 60.897 / 3600 x 0.7140 = **$1.2078**
- Rust: m_req = 8 GiB = 8,192 MiB. P = min(1, floor(26,214.4 / 8,192)) = min(1, 3) = 1. Cost_100 = 100 x 82.192 / 3600 x 0.7140 = **$1.6301**
- Python: m_req = 16 GiB. P = min(1, 1) = 1. Cost_100 = 100 x 115.792 / 3600 x 0.7140 = **$2.2965**

So in Workload A, Rust costs 1.6301 / 1.2078 = 1.35 times .NET, and Python costs 2.2965 / 1.2078 = 1.90 times .NET, per 100 runs.

**Worked examples, Workload C clean (c_req = 1 vCPU).**

- Rust: m_req = 256 MiB. P = min(floor(12.8 / 1), floor(26,214.4 / 256)) = min(12, 102) = 12. Dedicated Cost_100 = 100 x 1.243786 / 3600 x 0.7140 = $0.0247; packed = 0.0247 / 12 = **$0.0021**
- .NET: m_req = 512 MiB. P = min(12, floor(26,214.4 / 512)) = min(12, 51) = 12. Dedicated = 100 x 2.021245 / 3600 x 0.7140 = $0.0401; packed = **$0.0033**
- Python: m_req = 256 MiB. P = 12. Dedicated = 100 x 6.415578 / 3600 x 0.7140 = $0.1272; packed = **$0.0106**

CPU requests bind in both cases for Workload C (12 < 51 or 102), so packing divides every language's cost by 12, and the ranking stays the same as wall time. Memory-only density matters when CPU requests are lowered: then Rust and Python (256 MiB) could reach 102 pods per node and .NET (512 MiB) 51.

![Cost per 100 runs](charts/18_cost_per_100_runs_breakdown.png)

### M5. Normalized multi-objective architectural score

**Formula.** For each scenario s in {A, B unconstrained, B 2 GB, B 1 GB, C clean}, a language gets a ratio to the best language in that scenario. Components are aggregated with the geometric mean, and recovery uses the median `--resume` time:

**S_speed(l) = [ Π_s ( min_k T(s,k) / T(s,l) ) ]^(1/5)**

**S_mem(l) = [ Π_s ( min_k R(s,k) / R(s,l) ) ]^(1/5)**

**S_dens(l) = [ Π_s ( D(s,l) / max_k D(s,k) ) ]^(1/5)**

**S_rec(l) = min_k T_resume(k) / T_resume(l)**

**S(l) = [ S_speed(l) + S_mem(l) + S_dens(l) + S_rec(l) ] / 4**

**Worked calculation.**

| Scenario | Rust speed | Rust memory | Rust density | .NET speed | .NET memory | .NET density |
|---|---:|---:|---:|---:|---:|---:|
| A, main w=8 | 60.897 / 82.192 = 0.7409 | 4,453.0 / 4,453.0 = 1.0000 | 3 / 3 = 1.0000 | 1.0000 | 4,453.0 / 9,085.7 = 0.4901 | 1 / 3 = 0.3333 |
| B, unconstrained | 21.799 / 34.673 = 0.6287 | 1,289.6 / 1,416.6 = 0.9103 | 12 / 12 = 1.0000 | 1.0000 | 1,289.6 / 2,420.4 = 0.5328 | 6 / 12 = 0.5000 |
| B, 2 GB | 24.692 / 34.230 = 0.7214 | 1.0000 | 25 / 25 = 1.0000 | 1.0000 | 663.5 / 1,041.1 = 0.6373 | 12 / 25 = 0.4800 |
| B, 1 GB | 24.159 / 33.535 = 0.7204 | 1.0000 | 25 / 25 = 1.0000 | 1.0000 | 655.8 / 1,046.9 = 0.6264 | 12 / 25 = 0.4800 |
| C, clean | 1.0000 | 1.0000 | 102 / 102 = 1.0000 | 1.244 / 2.021 = 0.6154 | 81.9 / 361.0 = 0.2268 | 51 / 102 = 0.5000 |
| **Geometric mean** | **0.7530** | **0.9814** | **1.0000** | **0.9075** | **0.4729** | **0.4536** |

Recovery: Rust 1.0799 / 1.0799 = 1.0000; .NET 1.0799 / 1.8208 = 0.5931.

**S(Rust) = (0.7530 + 0.9814 + 1.0000 + 1.0000) / 4 = 3.7344 / 4 = 0.9336 ≈ 0.934**

**S(.NET) = (0.9075 + 0.4729 + 0.4536 + 0.5931) / 4 = 2.4271 / 4 = 0.6068 ≈ 0.607**

.NET leads raw speed (0.9075 versus 0.7530) because it is the fastest in all four batch scenarios. Rust wins the balanced score because .NET gives up more on memory (0.4729), density (0.4536) and recovery (0.5931) than Rust gives up on speed. The equal weights are a design choice: if speed counted for more than the other three components combined, .NET would lead.


## 7. Grand Finale Extensions: Real cgroup Caps, S3 Lakehouse I/O, Concurrent Serving and a Community Leaderboard

The three workloads above ran on one machine with local disk, and the Workload B memory limits were enforced by each implementation itself. To close that gap, this finale adds three measured extensions on the same host, all six languages each, plus a community submission format. The extensions live in `part5-grand-finale/`.

### 7.1 Real cgroup v2 hard memory cap (OOM boundary)

> **Punch line:** Under a real 1024 MiB kernel limit, Julia was OOMKilled in 3/3 runs, while .NET survived 2/3 and failed once with its own OutOfMemoryException instead of a kernel kill.

**Question.** Caveat 3 below says the Workload B limits are self-enforced. What happens when the kernel enforces the limit?

**Method.** cgroup v2 with the `memory` controller is available on this host, but the unprivileged user cannot create cgroups, and neither systemd nor Docker is installed. With `sudo`, a dedicated cgroup `/sys/fs/cgroup/finale` was created. Each run moved its whole process tree into that cgroup with `memory.max` set to 2048 MiB or 1024 MiB and `memory.swap.max=0`, so the kernel counts anonymous memory plus page cache and kills with SIGKILL when memory cannot be reclaimed. The existing Workload B binaries (OpenAlex joins, main fixture, w=8) were reused unchanged and also received `--mem-limit-mb` equal to the cgroup limit. 3 repetitions per language and limit, page cache dropped before each run, CPUs 0-7. Every run that exited 0 was checked with the Workload B verifier (20/20).

| Language | 2048 MiB: completed + verified | 2048 MiB: median wall (s) | 2048 MiB: median peak RSS (MB) | 1024 MiB: completed + verified | 1024 MiB: outcome at 1024 MiB | 1024 MiB: median wall (s) | 1024 MiB: median peak RSS (MB) |
|---|---:|---:|---:|---:|---|---:|---:|
| .NET 11 | 3/3 | 22.953 | 994.6 | 2/3 | 1 run threw `System.OutOfMemoryException` (exit 134) | 26.524 | 804.9 |
| Rust 1.85 | 3/3 | 33.651 | 668.8 | 3/3 | completed | 33.918 | 651.9 |
| Python 3.13 | 3/3 | 35.706 | 994.0 | 3/3 | completed | 36.352 | 868.3 |
| Go 1.27 | 3/3 | 38.166 | 817.1 | 3/3 | completed | 36.619 | 710.9 |
| Java 25 | 3/3 | 58.489 | 1361.3 | 3/3 | completed | 56.168 | 946.4 |
| Julia 1.13.5 | 3/3 | 167.124 | 1744.3 | 0/3 | kernel OOMKilled, exit 137, `oom_kill` event in 3/3 | n/a | 1011.7 |

Median wall at 1024 MiB for .NET is over its 2 successful runs (27.970 s and 25.079 s).

![Cgroup v2 OOM boundary](charts/13_oom_boundary.png)

**Findings.**

- **At 2048 MiB all six runtimes survived the hard cap** and verified 20/20 in every run.
- **Julia confirms the prediction.** Its memory floor near 1.8 GB does not fit in 1024 MiB, and the kernel killed it in 3/3 runs (exit 137). An earlier full pass of the same matrix also killed Julia 3/3 at 1024 MiB.
- **.NET is the surprise, in both directions.** Under the self-enforced 1 GB limit .NET peaked at 1,046.9 MiB, so the earlier expectation was a kernel OOMKill at 1 GiB. Under the real 1024 MiB cgroup, .NET's peak RSS dropped to about 805 MB and it completed and verified in 2 of 3 runs. The third run did not get a kernel OOMKill either: the runtime itself threw `System.OutOfMemoryException` (exit 134). In the earlier pass, .NET completed 3/3 at 1024 MiB. So .NET at 1 GiB is fragile rather than reliably dead, and the failure mode is a managed exception, not SIGKILL.
- **Java stayed slow and variable but alive.** At 1024 MiB its runs took 56.168 s, 51.302 s and 105.258 s; at 2048 MiB 54.584 s, 94.488 s and 58.489 s. This matches the variability seen in the self-enforced matrix.
- **Measurement caveat.** The cgroup `memory.peak` counter could not be reset between runs on this kernel, so cgroup usage was sampled from `memory.current` every 20 ms. The sampled cgroup peak reaches the limit in every run, because the page cache of input and spill files is charged to the cgroup. The kernel reclaims that cache (thousands of `max` events per run) instead of killing, unless anonymous memory alone does not fit.

### 7.2 Local MinIO (S3) lakehouse I/O

> **Punch line:** On S3-compatible object storage Rust wins at 2.245 s, and the batch winner .NET follows at 1.67x.

**Workload.** A real MinIO server on loopback. The Workload C event stream (2,524,950 rows, 225,552,362 bytes) was split into 100 JSONL shards in bucket `raw/`. Each implementation lists the shards (`ListObjectsV2`), downloads all 100 in parallel with 8 workers, parses JSONL and computes aggregates, compacts the rows into 8 partitioned Parquet files (`key_bucket = key % 8`, sorted, uncompressed), multipart-uploads them in 5 MiB parts (23 parts per run) to `curated/<lang>/`, and writes a manifest with per-file SHA-256. 1 warmup + 3 measured runs per language, page cache dropped before each run. Wall time is process start to exit and includes runtime startup.

| Rank | Language | Median wall (s) | Measured runs (s) | vs Rust | Input MiB/s | Median peak RSS (MB) | Verified 9/9 |
|---:|---|---:|---|---:|---:|---:|---:|
| 1 | Rust | 2.245 | 2.243, 2.245, 2.265 | 1.00x | 95.82 | 372.3 | 3/3 |
| 2 | .NET 11 | 3.757 | 4.320, 3.629, 3.757 | 1.67x | 57.25 | 635.0 | 3/3 |
| 3 | Python | 4.530 | 4.326, 4.674, 4.530 | 2.02x | 47.48 | 752.5 | 3/3 |
| 4 | Go | 5.577 | 5.515, 5.747, 5.577 | 2.48x | 38.57 | 718.6 | 3/3 |
| 5 | Java 25 | 6.821 | 6.874, 6.307, 6.821 | 3.04x | 31.54 | 1716.6 | 3/3 |
| 6 | Julia 1.13.5 | 19.534 | 18.551, 20.734, 19.534 | 8.70x | 11.01 | 989.4 | 3/3 |

Stage medians in seconds, self-reported by each implementation:

| Language | List | Download | Parse + aggregate | Parquet write | Multipart upload |
|---|---:|---:|---:|---:|---:|
| Rust | 0.010 | 0.201 | 1.069 | 0.328 | 0.596 |
| .NET 11 | 0.116 | 0.217 | 2.180 | 0.433 | 0.692 |
| Python | 0.010 | 0.244 | 3.252 | 0.181 | 0.662 |
| Go | 0.015 | 0.178 | 4.408 | 0.375 | 0.579 |
| Java 25 | 0.083 | 0.379 | 1.367 | 3.080 | 1.162 |
| Julia 1.13.5 | 0.183 | 0.411 | 9.392 | 2.324 | 1.532 |

![S3 lakehouse I/O](charts/11_s3_lakehouse_io.png)

**Findings.**

- **Rust wins object-storage I/O** at 2.245 s, with the lowest peak RSS (372.3 MB). .NET, the batch winner, is second at 1.67x.
- **The network part is not the differentiator on loopback.** Download medians are between 0.178 s (Go) and 0.411 s (Julia). The gaps come from parsing and aggregation (Julia 9.392 s, Go 4.408 s) and, for Java, from Parquet writing (3.080 s versus 0.149 s to 0.433 s for Python, Rust, Go and .NET).
- **Verification.** Every measured run passed 9/9 checks, including row-by-row equality with an independent oracle built from the local shards, and a separate re-verification after the benchmark also passed 9/9 for all six languages. Output sizes differ slightly (101,011,407 to 101,145,400 bytes) because the Parquet writers encode pages differently; the decoded rows are identical.
- **Scope.** This is S3-compatible object storage on the same host, not a remote cloud bucket, and it does not include Iceberg or Delta table commits or concurrent commit conflicts.

### 7.3 Concurrent p99 tail latency (serving layer)

> **Punch line:** With 64 concurrent workers, Rust's p99 is 0.982 ms, and .NET and Go tie on p99 (2.995 ms versus 3.012 ms) but not on p99.9 (13.000 ms versus 4.133 ms).

**Workload.** One small HTTP/1.1 server per language over 50,000 `(key, 60 s window)` aggregate records. `GET /query?key=K&min_val=M` filters, sorts and returns JSON with totals and the top 20 records. A single Go load generator runs a closed loop with HTTP/1.1 keep-alive, 64 concurrent workers, 5,000 warmup and 20,000 measured requests over a fixed list of 1,000 queries. Per language, 1 warmup server start and 3 measured starts. Server on CPUs 0-3, load generator on CPUs 4-7. Before each load run, 301 verification queries were replayed and had to be byte-identical to the Python reference.

| Rank by p99 | Language | p50 (ms) | p99 (ms) | p99.9 (ms) | p99 per start (ms) | Throughput (req/s) | Peak RSS (MB) | Errors |
|---:|---|---:|---:|---:|---|---:|---:|---:|
| 1 | Rust | 0.203 | 0.982 | 3.705 | 1.266, 0.982, 0.888 | 251,887 | 14.0 | 0 |
| 2 | .NET 11 | 0.601 | 2.995 | 13.000 | 4.794, 2.995, 2.362 | 85,450 | 136.7 | 0 |
| 3 | Go | 0.411 | 3.012 | 4.133 | 2.749, 3.012, 3.025 | 101,258 | 17.7 | 0 |
| 4 | Java 25 | 1.569 | 4.909 | 10.236 | 4.909, 4.306, 5.778 | 38,162 | 232.3 | 0 |
| 5 | Python | 44.024 | 48.159 | 51.845 | 48.159, 48.158, 48.174 | 1,421 | 35.3 | 0 |
| 6 | Julia 1.13.5 | 47.966 | 59.893 | 64.158 | 59.893, 59.829, 59.906 | 1,343 | 371.2 | 0 |

![Concurrent p99 latency](charts/12_concurrent_p99_latency.png)

![p99 tail amplification](charts/17_p99_tail_amplification.png)

**Findings.**

- **Rust leads the tail**: p99 0.982 ms, 251,887 req/s, 14.0 MB peak RSS, all responses identical on 4/4 starts.
- **.NET and Go are tied on p99** (2.995 ms versus 3.012 ms), but not on the far tail: Go p99.9 is 4.133 ms, .NET p99.9 is 13.000 ms. Go also delivered more throughput (101,258 versus 85,450 req/s) with much less memory (17.7 MB versus 136.7 MB). .NET throughput varied widely between starts (56,331 to 98,801 req/s).
- **Python and Julia sit around 44 to 48 ms at p50** with flat tails (p99 / p50 of 1.09 and 1.25) and about 1,400 req/s. Flat latency at that level, with 64 workers waiting, points to requests being served largely one at a time rather than to occasional GC pauses; this was not profiled.
- **Scope.** This is a serving-layer bonus measurement, not a batch or lakehouse workload. It is included because the gap is large and relevant for teams that serve lakehouse aggregates through an API.

### 7.4 Community leaderboard

`part2-unified-release/community/` contains a submission manifest format (`impl.toml` with `impl.toml.schema`), a manifest checker (`verifier/verify.py`), a GitHub Actions workflow that validates manifests on pull requests, and `LEADERBOARD.md` with the verified baseline medians of all six languages for Workloads A, B and C and the three extensions. The workflow validates manifests only; correctness is checked by the workload verifiers, and leaderboard timings are re-measured by maintainers on the reference host.

## 8. Failure Modes and Operational Risks

| Failure mode | Evidence | Platform impact | Mitigation |
|---|---|---|---|
| Java 2 GB GC cliff | +83.9% wall time at 2 GB, IQR 21.82 s, versus +12.5% at 1 GB | Unpredictable SLAs when a limit is "tightened" | Benchmark the exact pod limit together with the collector and heap ratio the launcher picks (G1GC, -Xmx 65% of the limit) |
| Self-enforced cap overrun | .NET 1,046.9 MiB and Julia 1,791.5 MiB at `--mem-limit-mb 1024` | OOMKill under a 1 GiB Kubernetes limit | Set 2 GiB limits for these two, or enforce with cgroup limits in testing |
| Real 1 GiB cgroup cap | Julia OOMKilled 3/3 (exit 137); .NET `OutOfMemoryException` in 1/3 (exit 134) | Pod restarts, or a managed exception that may not restart the pod | Test the exact `memory.max`; give Julia 2 GiB; treat .NET at 1 GiB as fragile |
| Julia memory floor | About 1.8 GB peak at 4, 2 and 1 GB caps | Cannot be packed into 1 GiB pods | Use larger pods or a different runtime for dense workloads |
| Checkpoint fsync tax | 18.2% to 55.2% of internal streaming time | Throughput loss grows on slower storage | Tune checkpoint interval, storage class, group commit |
| Indexing discipline in binary checkpoints | 0-based offsets versus 1-based arrays | Silent state corruption on resume | Independent byte-for-byte oracle verification |
| Workload A hard caps | OOM for Rust, Python, Java, .NET at 4 GB and 2 GB without spill | Pipeline failure when working set exceeds RAM | Require spill paths for large text workloads |
| Unicode version drift | Four Unicode versions across six runtimes | Divergent content hashes across engines | Pin and document Unicode versions |
| Startup and JIT cost | Julia 17.50 s (A) and 9.913 s (B) on no-op reruns | Orchestrated no-op checks become expensive | Batch checks, keep warm processes |

## 9. Architect Decision Matrix

> **Punch line:** There is no single winner: choose .NET for batch SLAs, Rust for dense, streaming and object-storage platforms, and benchmark the exact memory limit you plan to deploy.

| Platform priority | Best fit | Evidence | Watch out for |
|---|---|---|---|
| Fastest batch SLA, lowest batch compute cost | .NET 11 | A 60.90 s, B unconstrained 21.80 s, B 1 GB 24.16 s | High RSS in A (9,085.7 MiB); exceeds 1 GiB at the B 1 GB cap |
| Dense Kubernetes, tight memory, streaming | Rust 1.85 | Lowest RSS in A, B 2 GB, B 1 GB and C; C throughput 2,030,052 events/s; recovery 1.080 s | Trails .NET on batch wall time |
| Predictable incremental CDC | Java 25 | A incremental 6+2 39.65 s, A IQR 0.65 s | 2 GB GC cliff in B (+83.9%) |
| Simple operations, flat behavior under caps | Go 1.27 | B flat across caps, C second on throughput and recovery | A RSS 9,818.5 MiB; highest checkpoint overhead (55.2%) |
| Engine-backed Python analytics | Python + DuckDB (B) | B unconstrained 32.29 s, low CPU seconds | Engine track, not language-native; A RSS 11,677.4 MiB |
| Numerical shops already on Julia | Julia 1.13 | Correct everywhere, survived faults | Slowest in A, B and C; 1.8 GB memory floor; startup cost |

## 10. Honest Caveats

1. **Single host, single run series.** All results come from one 8 vCPU Xeon VM. Absolute numbers will differ on other hardware, storage and kernel versions.
2. **Workload B Python is an engine track.** Its CPU seconds are not comparable with language-native implementations.
3. **Self-enforced memory limits.** Workload B limits are not cgroup limits. Section 7.1 now measures a real cgroup v2 `memory.max`; it was created with `sudo` on this VM, not by Kubernetes, and the cgroup peak had to be sampled because `memory.peak` could not be reset.
4. **The Java cliff mechanism was not profiled.** The non-monotonic pattern is measured; the explanation above is a hypothesis.
5. **Checkpoint overhead includes serialization, fsync and rename**, measured inside each implementation, and depends on the local ext4 filesystem.
6. **Cost figures are reference calculations**, not cloud bills.
7. **Workload A single-worker runs** had host suspend/resume gaps, so no formal scaling claim is made from them.
8. **S3 is local.** The lakehouse I/O extension uses MinIO on loopback, so network latency to a remote bucket is not represented, and Iceberg or Delta commits are not tested.
9. **Serving results are a bonus.** The p99 extension is one small query shape on loopback with a closed-loop generator; it does not model production traffic mixes.

## 11. Reproduction and Community

Each workload directory contains its protocol, implementations, harness, verifier, datasets manifest and raw JSONL logs: `part2-wikipedia-scd2/`, `part3-openalex-joins/` and `part4-streaming-sigkill/`. The unified scorecard and charts are generated from those result files by `part2-unified-release/scripts/compute_tco_k8s.py` and `part2-unified-release/scripts/make_charts.py`. The finale extensions have their own protocols, harnesses, verifiers and raw logs under `part5-grand-finale/oom-test/`, `part5-grand-finale/s3-lakehouse/` and `part5-grand-finale/p99-serving/`; charts 11 to 13 are generated by `part2-unified-release/scripts/make_finale_charts.py`, and the community leaderboard by `part2-unified-release/community/build_leaderboard.py`.

If you think a runtime can do better, for example a tuned Java GC at 2 GB, a lower .NET memory floor, or a faster durable checkpoint, add it through a pull request to the public harness. If it passes the independent verifier on the same fixtures, it can be measured on the same box and added to the tables.

## 12. Series Links and References

- **Part 1 article (canonical):** [Six languages, one messy pipeline: GH Archive benchmark](https://firatcelik.tech/writing/six-languages-one-messy-pipeline-gh-archive-benchmark)
- **Part 1 code, data manifests, raw logs and verifiers:** [github.com/firfircelik/six-language-pipeline-bench](https://github.com/firfircelik/six-language-pipeline-bench)
- **Part 2 workload sources:** `part2-wikipedia-scd2/`, `part3-openalex-joins/`, `part4-streaming-sigkill/` and `part5-grand-finale/` in the benchmark repository, with the unified release in `part2-unified-release/`.
- **Community submissions:** `part2-unified-release/community/impl.toml` and `LEADERBOARD.md`.
