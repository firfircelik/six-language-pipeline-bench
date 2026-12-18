# LinkedIn teaser (draft for review, not posted)

Attach `article/cover.png` before publishing. LinkedIn cannot add an image to a post after it is published.

Article URL: https://firatcelik.tech/writing/six-languages-one-messy-pipeline-gh-archive-benchmark
Repo URL in the first comment: https://github.com/firfircelik/six-language-pipeline-bench

## Post

Character count: 2207. Hashtags: 3.

---8<--- post start ---8<---

Six languages, one messy pipeline: what a platform architect should compare before choosing.

As a data platform architect I rarely get asked "which language is fastest". The real question is what a pipeline costs to run, how it behaves under a memory limit, how fast it starts, how mature its Iceberg writer is, and how much code the team has to own.

So I built the same production-shaped pipeline in Go, Rust, Python, Java, .NET and Julia: hourly gzipped GH Archive JSON to bronze, silver and gold Parquet, with quarantine, data quality, incremental state, a data science stage and an Iceberg V2 table stage. Every output was verified against independent references before its timing counted.

Two tracks, kept apart: language-native rows (Go, Rust, Java, .NET, Julia, stdlib Python) and the production Python stack (Polars, PyArrow, pysimdjson).

12 h ETL, 8 workers, median wall time and vCPU-seconds per 1M events:

- Rust: 11.303 s, 32.15 vCPU-s
- .NET: 13.674 s, 38.78 vCPU-s
- Java: 15.548 s, 45.01 vCPU-s
- Python production stack: 18.381 s, 54.39 vCPU-s
- Go: 19.342 s, 53.87 vCPU-s
- Python-native: 36.256 s, 84.32 vCPU-s
- Julia: 74.786 s, 142.03 vCPU-s

What mattered more than the ranking:

- .NET and Java timed out after 90 minutes on the 7-day scale point. It was not the runtime. It was one line in our own hash set that only broke past 2^24 table slots. After a one-line fix each, they finished in 143.658 s and 140.774 s and verified.
- Production Python and Go are close. Pooled over 16 blocks Go is about 8% slower in wall time, but the A/A noise floor is 5.8%, above the pre-registered 5% gate, so I do not give this pair a formal rank.
- Under memory caps the mechanism decides. Java, Go and Julia passed 2 GB and 4 GB heap caps. An address-space limit broke managed runtimes at startup.
- Startup splits the field: Rust 0.005 s and Go 0.007 s to load the runtime, Julia 9.727 s.
- Julia crashed on 10% injected faults because Parquet2.jl cannot write statistics for an empty table.

The full method, all tables, failure modes and caveats are in the article: https://firatcelik.tech/writing/six-languages-one-messy-pipeline-gh-archive-benchmark

#DataEngineering #Benchmarking #Rust

---8<--- post end ---8<---

## First Comment

Character count: 684. Limit: under 1,250.

---8<--- first comment start ---8<---

Code, raw results and audit trail: https://github.com/firfircelik/six-language-pipeline-bench

Sources:
DuckDB Labs db-benchmark: https://duckdblabs.github.io/db-benchmark/
Polars PDS-H benchmarks: https://pola.rs/benchmarks/
ClickBench: https://benchmark.clickhouse.com/
ClickHouse JSONBench: https://github.com/ClickHouse/JSONBench
One Billion Row Challenge: https://github.com/gunnarmorling/1brc
TU Delft student project on JSONL to Parquet ingestion: https://luiscruz.github.io/course_sustainableSE/2026/p1_measuring_software/g8_programming_languages_data_ingestion.html
Round-Trip Change Matrix (Zenodo): https://zenodo.org/records/23808907
GH Archive: https://www.gharchive.org/

---8<--- first comment end ---8<---
