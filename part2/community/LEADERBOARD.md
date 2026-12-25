# Community Leaderboard: Six-Language Data Pipeline Benchmark

Baseline medians of the six reference implementations, read directly from the verified result files by `build_leaderboard.py`. Only runs that passed the independent verifier count. Lower is better unless the metric says higher is better.

Reference host: Intel Xeon, 8 vCPU, 16 GiB RAM, Linux. Submission timings are re-measured by maintainers on this host; see `impl.toml.schema`, the example `impl.toml` and `verifier/verify.py`.

## Workload A: Wikipedia multilingual Unicode + CDC / SCD Type 2

### A, main fixture, w=8

Metric: steady wall-time median (s), lower is better.

| Rank | Language | Value | Peak RSS (MB) | Verified runs |
|---:|---|---:|---:|---:|
| 1 | .NET 11 | 60.897 | 9085.7 | 4 |
| 2 | Java 25 | 71.115 | 6262.8 | 4 |
| 3 | Rust 1.85 | 82.192 | 4453.0 | 4 |
| 4 | Go 1.27 | 109.276 | 9818.5 | 4 |
| 5 | Python 3.13 | 115.792 | 11677.4 | 4 |
| 6 | Julia 1.13.5 | 176.633 | 6543.0 | 4 |

## Workload B: OpenAlex multi-way joins + out-of-core spill

### B, main fixture, w=8, unconstrained

Metric: wall-time median (s), lower is better.

| Rank | Language | Value | Peak RSS (MB) | Status |
|---:|---|---:|---:|---:|
| 1 | .NET 11 | 21.799 | 2420.4 | OK |
| 2 | Python 3.13 | 32.294 | 1289.6 | OK |
| 3 | Rust 1.85 | 34.673 | 1416.6 | OK |
| 4 | Go 1.27 | 38.238 | 3061.1 | OK |
| 5 | Java 25 | 48.376 | 4909.9 | OK |
| 6 | Julia 1.13.5 | 178.271 | 3091.4 | OK |

### B, main fixture, w=8, self-enforced 2 GB

Metric: wall-time median (s), lower is better.

| Rank | Language | Value | Peak RSS (MB) | Status |
|---:|---|---:|---:|---:|
| 1 | .NET 11 | 24.692 | 1041.1 | PASS_HONORED |
| 2 | Rust 1.85 | 34.230 | 663.5 | PASS_HONORED |
| 3 | Go 1.27 | 38.190 | 848.9 | PASS_HONORED |
| 4 | Python 3.13 | 39.038 | 970.6 | PASS_HONORED |
| 5 | Java 25 | 88.981 | 1359.7 | PASS_HONORED |
| 6 | Julia 1.13.5 | 170.344 | 1862.9 | PASS_HONORED |

### B, main fixture, w=8, self-enforced 1 GB

Metric: wall-time median (s), lower is better.

| Rank | Language | Value | Peak RSS (MB) | Status |
|---:|---|---:|---:|---:|
| 1 | .NET 11 | 24.159 | 1046.9 | PASS_EXCEEDED |
| 2 | Rust 1.85 | 33.535 | 655.8 | PASS_HONORED |
| 3 | Python 3.13 | 37.013 | 863.4 | PASS_HONORED |
| 4 | Go 1.27 | 38.231 | 714.0 | PASS_HONORED |
| 5 | Java 25 | 54.446 | 986.1 | PASS_HONORED |
| 6 | Julia 1.13.5 | 174.812 | 1791.5 | PASS_EXCEEDED |

Status `PASS_EXCEEDED` means the run verified but its peak RSS was above the self-enforced limit.

## Workload C: event-time streaming windows + late events + SIGKILL recovery

### C, clean steady runs

Metric: throughput median (events/s), higher is better.

| Rank | Language | Value | Clean wall (s) | Peak RSS (MB) |
|---:|---|---:|---:|---:|
| 1 | Rust 1.85 | 2,030,052 | 1.244 | 81.9 |
| 2 | Go 1.27 | 1,365,719 | 1.849 | 148.7 |
| 3 | .NET 11 | 1,249,205 | 2.021 | 361.0 |
| 4 | Java 25 | 946,640 | 2.667 | 310.6 |
| 5 | Python 3.13 | 393,565 | 6.416 | 211.1 |
| 6 | Julia 1.13.5 | 336,037 | 7.514 | 464.8 |

### C, crash recovery after mid-flight SIGKILL

Metric: recovery wall-time median (s), lower is better.

| Rank | Language | Value | Exactly-once verified |
|---:|---|---:|---:|
| 1 | Rust 1.85 | 1.080 | 3/3 |
| 2 | Go 1.27 | 1.436 | 3/3 |
| 3 | .NET 11 | 1.821 | 3/3 |
| 4 | Java 25 | 2.160 | 3/3 |
| 5 | Python 3.13 | 3.676 | 3/3 |
| 6 | Julia 1.13.5 | 6.279 | 3/3 |

## Extension: real cgroup v2 hard memory cap (Workload B inside memory.max)

### cgroup memory.max = 2048 MiB

Metric: wall-time median over completed and verified runs (s), lower is better.

| Rank | Language | Value | Completed + verified | Kernel OOM killed | Runtime OOM error |
|---:|---|---:|---:|---:|---:|
| 1 | .NET 11 | 22.953 | 3/3 | 0 | 0 |
| 2 | Rust 1.85 | 33.651 | 3/3 | 0 | 0 |
| 3 | Python 3.13 | 35.706 | 3/3 | 0 | 0 |
| 4 | Go 1.27 | 38.166 | 3/3 | 0 | 0 |
| 5 | Java 25 | 58.489 | 3/3 | 0 | 0 |
| 6 | Julia 1.13.5 | 167.124 | 3/3 | 0 | 0 |

### cgroup memory.max = 1024 MiB

Metric: wall-time median over completed and verified runs (s), lower is better.

| Rank | Language | Value | Completed + verified | Kernel OOM killed | Runtime OOM error |
|---:|---|---:|---:|---:|---:|
| 1 | .NET 11 | 26.524 | 2/3 | 0 | 1 |
| 2 | Rust 1.85 | 33.918 | 3/3 | 0 | 0 |
| 3 | Python 3.13 | 36.352 | 3/3 | 0 | 0 |
| 4 | Go 1.27 | 36.619 | 3/3 | 0 | 0 |
| 5 | Java 25 | 56.168 | 3/3 | 0 | 0 |
| n/a | Julia 1.13.5 | failed | 0/3 | 3 | 0 |

Languages with no completed run are listed as failed and are not ranked.

## Extension: local MinIO (S3) lakehouse I/O

### S3 lakehouse I/O, 100 JSONL shards to 8 partitioned Parquet files

Metric: wall-time median (s), lower is better.

| Rank | Language | Value | Peak RSS (MB) | Verified 9/9 |
|---:|---|---:|---:|---:|
| 1 | Rust 1.85 | 2.245 | 372.3 | 3/3 |
| 2 | .NET 11 | 3.757 | 635.0 | 3/3 |
| 3 | Python 3.13 | 4.530 | 752.5 | 3/3 |
| 4 | Go 1.27 | 5.577 | 718.6 | 3/3 |
| 5 | Java 25 | 6.821 | 1716.6 | 3/3 |
| 6 | Julia 1.13.5 | 19.534 | 989.4 | 3/3 |

## Extension: concurrent p99 tail latency (64 workers)

### Serving, 64 concurrent workers

Metric: p99 latency median (ms), lower is better.

| Rank | Language | Value | p99.9 (ms) | Throughput (req/s) | Peak RSS (MB) | Verified identical |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Rust 1.85 | 0.982 | 3.705 | 251,887 | 14.0 | 4/4 |
| 2 | .NET 11 | 2.995 | 13.000 | 85,450 | 136.7 | 4/4 |
| 3 | Go 1.27 | 3.012 | 4.133 | 101,258 | 17.7 | 4/4 |
| 4 | Java 25 | 4.909 | 10.236 | 38,162 | 232.3 | 4/4 |
| 5 | Python 3.13 | 48.159 | 51.845 | 1,421 | 35.3 | 4/4 |
| 6 | Julia 1.13.5 | 59.893 | 64.158 | 1,343 | 371.2 | 4/4 |

## Sources

- `part2-wikipedia-scd2/results/summary.json`
- `part3-openalex-joins/results/mem_cliff_summary.json`
- `part4-streaming-sigkill/results/summary.json`
- `part5-grand-finale/oom-test/results/oom_summary.json`
- `part5-grand-finale/s3-lakehouse/results/s3_summary.json`
- `part5-grand-finale/p99-serving/results/p99_summary.json`
