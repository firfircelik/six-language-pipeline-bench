# PROTOCOL: cross-language data pipeline benchmark

Status: foundation, written 2026-12-14, BEFORE any cross-language timing result exists. Everything marked PRE-REGISTERED is frozen now; changing it later requires a changelog entry (section 15) and a visible note in the article. Deadline for the first article: Friday 2026-12-18.
The product is the benchmark itself: the same full pipeline (incremental ETL of gz JSON to bronze/silver/gold Parquet, data quality and drift, Iceberg, a data science stage) in six languages (Python, Go, Rust, JVM, Julia, C#/.NET), with a verifier that decides whether a result counts before anyone looks at a timing.

## 1. Rules that override everything else
1. A cell whose output fails the verifier is INVALID and is never ranked. The equivalence matrix (who passed which check) is shown BEFORE any timing.
2. No number is fabricated, rounded for effect or copied from a research file. Versions are verified on the real registries (`tools/verify_versions.py`, output in `results/meta/`) and pinned with lockfiles and hashes. The three research files in `research/` are UNVERIFIED leads.
3. Where a language cannot do something, the cell says N/A with the reason. No hacks to fill a cell.
4. Differences smaller than the measured noise floor are reported as "no difference".
5. Nothing is published, pushed or posted by this project without the owner's approval.

## 2. Tracks (what a result means)
Every result carries a track label and, per stage, the execution engine, because several fast "language" libraries are bindings to shared Rust/C++ engines (DuckDB, Polars, DataFusion, Arrow C++, Velox, chDB, Acero, Daft, Sail, Bodo, FireDucks, Kotlin DataFrame over its engines, DataFrames.jl and similar).
- **production stack**: anything allowed, including a native engine called from the language. Answers "what would I ship".
- **language-native**: parsing, transformation and data science run in the language itself (its runtime and ecosystem); format codecs (Parquet, Iceberg, compression) may be libraries. Answers "what is the language itself good at".
- **engine-parity control** (optional, cheap): the same DuckDB SQL called from each language binding, to show how much of a "language" result is the shared engine.
Results of different tracks are never ranked against each other. Iceberg is reported as ecosystem maturity and is excluded from every speed ranking.
Current state: Go uses native Go code (arrow-go, gonum) and is a language-native candidate. Rust uses only native Rust crates (sonic-rs, flate2 on zlib-rs, arrow-rs/parquet, faer, iceberg-rust), so its production row IS its language-native row (one row, labelled both). Python production uses Polars (Rust engine) plus pysimdjson (C++ simdjson) and is production-stack only; per DECISIONS.md D1 a language-native Python row (stdlib json plus pure Python) is the reference row of the native track and is still to be written.

## 3. Design
Factors: language x workers {1, 8} x stage {etl, ds, table, startup} x cache state. The primary comparison fixes workers = 8 and a warm cache. Randomization: within each (stage, workers) group every block contains each label once in an order drawn from a seeded shuffle (seed is in the plan file), so drift in the shared box is spread across languages (randomized complete blocks). Plans live in `plans/*.toml`: `smoke` (2 of 12 hours, plumbing only, never a result), `reduced` (12 hours, 5 reps), `full` (12 hours, 10 reps).
Cold cache cells are **CANCELLED on this box** (section 7); they are listed in `cancelled.json` of every run, not relabelled.
Why the reduced plan: the full matrix of the owner's earlier request (load x data size x index settings x embedded/network x cold/warm) does not exist for this workload. The pipeline has no index, load or network mode; data size is one 12-hour window (about 1.0 GB gz) plus a 48-hour scale point (section 12); cold is impossible (section 7). What remains is language x workers x stage with 5 to 10 reps.
Time estimate from the earlier Go/Python runs (12 h window, ETL only): w8 about 20 s (Go) and 16-18 s (Python), w1 about 102 s (Go) and 82 s (Python). One block of six languages plus the A/A control is therefore about 7 x (100 + 20) = 14 min; reduced (5 blocks) is about 70 min of ETL plus verification (about 15 min for the first reps), full (10 blocks) about 2.5 h. DS and Iceberg stages take seconds. These estimates are re-measured by the smoke run and will be corrected in the changelog.

## 4. Primary metric and statistics (PRE-REGISTERED)
Primary: **ETL end-to-end wall time, 8 workers, warm cache, output verified VALID**, per language, as a ratio to the Python reference with a bootstrap 95% confidence interval (5,000 resamples of the per-rep values, fixed seed). Everything else (1 worker, CPU-seconds, memory, DS, Iceberg, startup, LOC, artifact size, build time) is secondary and labelled as such.
Per cell we report median and IQR of the steady reps (the first rep is reported separately as "first run"; k >= 5 reps so at least 4 steady), the raw reps in `raw.jsonl`, and CPU-seconds next to wall time (CPU = user+sys from wait4, so parallel efficiency is visible). Ratios are always shown with the absolute times. Reps are 5 for the reduced plan, 10 for the full plan; more if the A/A gate fails.
A/A gate (section 5) decides whether a ratio may be called a difference at all.

## 5. The machine, the shared-box caveat and noise control
The owner decided that published timings run on THIS shared box (8 vCPU Intel Xeon under a hypervisor, 16 GB RAM, ext4 on virtio disk, kernel 6.12). Other agents use the same box, so this is NOT a quiet dedicated machine. Consequences, stated honestly in the article: absolute times carry noise, the box is not suitable for claims below the measured noise floor, and results are a snapshot of one machine.
Controls (all implemented in `harness/`):
- **A/A control**: the same Python implementation runs under two labels (python-A, python-B) interleaved in the same blocks. The bootstrap CI of their ratio gives the **noise floor** for that (stage, workers) group. PRE-REGISTERED gate: floor <= 5% passes; above 5% the group is marked NOISY and is not ranked (rerun with more reps or when the box is quieter). Ratios inside the floor are reported as "no difference beyond noise floor".
- **Per-run host log**: load average, MemAvailable, CPU PSI, and steal (from /proc/stat, fraction of CPU time stolen during the run) before and after every run.
- **Rerun rule**: a run with steal > 2% is rerun (up to 2 extra attempts; all attempts stay in raw.jsonl, the last attempt is used, and a cell that is still noisy is flagged). Outliers that are not visible as steal (a 22 s run among 16 s runs did happen in the smoke test with steal 0.000) are exactly what the A/A control and the median/IQR are for.
- **OS pinning**: `taskset` to cpu 0 (1 worker) or cpus 0-7 (8 workers). Pinning does not stop other agents from using the same cores; it only removes our own scheduler migration.
- **Thread variables** set for every run: OMP/OPENBLAS/MKL/NUMEXPR/VECLIB_NUM_THREADS, RAYON_NUM_THREADS, POLARS_MAX_THREADS, GOMAXPROCS, JULIA_NUM_THREADS, DOTNET_PROCESSOR_COUNT, DUCKDB_THREADS; JVM adds `-XX:ActiveProcessorCount` in impl.toml.
- **Hardware record** (`probe.json` in every results dir): CPU model, AVX2 and AVX-512 flags (present, with the caveat that a hypervisor controls what the guest may use and that AVX-512 can lower clocks), governor and turbo files (not exposed on this VM, so reported as unknown, not as "performance"), real total and available RAM at the start (about 11-12 of 16 GB available at the last probes; one earlier check had 13 of 15 GB in use by other work), disk type and fsynced throughput (virtio ext4, about 1.0 GB/s write and 1.8 GB/s read in the probe).

## 6. Time, CPU and memory definitions
- **Wall time**: monotonic clock around the process (spawn to exit), measured by the harness, not by the implementation.
- **CPU-seconds**: user + sys of the process tree from wait4 rusage.
- **Peak memory**: sum of the resident set sizes of the process and its descendants, sampled every 100 ms (a sampled lower bound of the true peak; short spikes between samples are missed). We also record the kernel's largest single-process maxrss. The preferred method (cgroup `memory.peak` and `memory.stat` anon via `systemd-run --scope`) is IMPOSSIBLE here (no systemd, cgroup not writable); it is therefore flagged in every table as "sampled RSS, not memory.peak". It would be used on a machine that allows it.
- **Startup**: the `version` stage (imports and loads every library the pipeline uses) is its own measurement, so runtime and library start-up cost, including JIT where present, is not hidden inside or subtracted from ETL.
- **Build time** is its own column (from `[build]` in impl.toml, measured separately, not part of any run). **Artifact size** is the size of a runnable closed package including the runtime (impl.toml `[artifact]`): a static binary for Go, the whole venv for Python, the self-contained publish for .NET, a jlink/CDS/native-image result for the JVM, a sysimage or app for Julia.
- **LOC**: code lines (no blank, no comment, no config, no generated code) from the globs in impl.toml. `harness/loc.py` is the interim counter; the published numbers must be re-measured with tokei (no release asset was reachable from this box, so tokei is not installed yet).
- Uncompressed bytes of the input window and per-file sizes are recorded in `results/data_manifest.json` and shown in the article.

## 7. Cold cache, warm cache, JIT
- Warm cache: the input files are read once before the block (the harness does not evict anything), so reps measure CPU and processing, not the disk.
- Cold cache requires `sync` plus `echo 3 > /proc/sys/vm/drop_caches` with residency verified (fincore/vmtouch or mincore) and logged. **On this box drop_caches is denied (not root); fincore and vmtouch are not installed.** Decision (PRE-REGISTERED): all cold cells are CANCELLED and listed as such. A single-file `posix_fadvise(DONTNEED)` does work here (verified with mincore) and may be offered as a clearly named "inputs evicted" variant. It is never called cold, because it leaves the page cache, dentries, the runtime and the libraries untouched.
- Fresh-process time (cold start including runtime start, library load and JIT) is reported in the "first run" column and the startup stage. Steady state is the median of reps 2..k. No claim of true steady state is made for JIT runtimes without plotting the per-rep series (Barrett et al.), which `raw.jsonl` supports.
- Julia is reported with and without a sysimage; the JVM with a pinned JDK, pinned GC and fixed -Xms/-Xmx, plus AppCDS and native-image as labelled variants; .NET as framework-dependent and self-contained/AOT variants if they build. Variants are separate rows, never merged.
- Every implementation must fsync its outputs (CONTRACT section 1). The harness cannot observe it without strace, so it is a declared and reviewed property. All implementations write to the same filesystem.

## 8. Iceberg contract
Timed work: create table, append snapshot 1, add one column, append snapshot 2, read the current snapshot, row-count check (SEMANTICS section 5). De-duplication happens before the append; no upsert or merge. Verification: every language's output is read back with ONE reference reader, PyIceberg `StaticTable` from the metadata location in `_result.json`, checking schema, two snapshots, time travel, content hash and the null count of the new column.
- **One catalog (DECISIONS D3)**: the owner chose one REST catalog, Lakekeeper v0.15.3 (release with a linux x86_64 binary exists, verified 2026-12-14). It is BLOCKED on this box: Lakekeeper supports only PostgreSQL 15+ as its backing store and has no local-filesystem storage profile (S3, ADLS, GCS, OneLake, STACKIT only, per its 0.15.x storage docs), and this box has only the PostgreSQL 17 client tools (no initdb, pg_ctl or postgres server binaries, no root to install them). A rootless setup would need a PostgreSQL server build plus MinIO or SeaweedFS plus Lakekeeper migrate/bootstrap; that is more than the modest effort allowed for this step. **Fallback in use**: every language writes through an SQL catalog on SQLite with the JDBC-style `iceberg_tables` schema that PyIceberg (SqlCatalog), iceberg-go (sql catalog), iceberg-rust (iceberg-catalog-sql 0.11.0) and Java (JdbcCatalog) share, with a local filesystem warehouse; .NET and Julia will need a bridge (to be labelled). Verification does not depend on the catalog (PyIceberg StaticTable reads metadata_location).
- **Format version pinned: V2** (DECISIONS D3, broadest client support). Read back from metadata on 2026-12-14: Go, Python and Rust outputs all have format-version 2. iceberg-rust rejects `format-version` as a table property; the Rust code sets it through `TableCreation::format_version(V2)`.
- **Native or bridge is labelled per language**: Go iceberg-go, Python PyIceberg and Rust iceberg-rust 0.11.0 are native (iceberg-rust 0.11.0 supports fast append and UpdateSchemaAction add-column, used here; it pins arrow/parquet 58.x, so the Rust Iceberg binary is built separately from the ETL binary which uses arrow-rs 60.2.0); Julia RustyIceberg.jl is a Rust FFI bridge (version 0.6.4 on the General registry, pre-1.0, and its writer needs a GitHub install); .NET would go through DuckDB.NET over a REST catalog; JVM uses the Apache Iceberg Java library; Rust uses iceberg-rust. Known upstream interoperability bugs to check against: iceberg-rust issue 2068 (closed, "column iceberg_type does not exist") and issue 2365 (closed, manifest partition-spec serialization not interoperable with Java, C++ and PyIceberg). Both were verified to exist on 2026-12-14; their fixes' presence in the pinned version is checked at pin time.
Because ecosystem maturity differs a lot, Iceberg results are a table of "works / works with caveat / N/A and why", not a speed ranking.

## 9. Library eligibility (PRE-REGISTERED, written before any library is chosen)
A library is eligible for the published implementation if all hold: (a) a stable release on the real registry, not yanked, verified with `tools/verify_versions.py`; (b) maintained: a release in the last 12 months or an owner statement that it is complete; (c) a license the owner can ship (permissive, or weak copyleft used unmodified); GPL/AGPL/commercial-only is excluded and listed; (d) version 1.0 or later, unless no alternative exists, in which case it is allowed and labelled RISKY in every table; (e) no known unpatched critical vulnerability on the day of the run.
Exclusions list (initial, 2026-12-14): **orjson 3.10.6 through 3.13.0** (unpatched critical vulnerabilities reported by Trail of Bits on 2026-12-10; 3.13.0 is the latest release on PyPI today, so there is no fixed version). Replaced on 2026-12-14 by pysimdjson 8.0.0 (DECISIONS D2). Behaviour measured with the fixture: strict UTF-8 (F2 rejected), non-objects rejected, integers wider than 64 bits raise BIGINT_ERROR, so those lines fall back to stdlib json (exact), and integers between 2^63 and 2^64 parse as Python ints and become NULL in int64 columns. msgspec 0.23.0 is a possible later RISKY variant.
Rust crate exceptions to rule (d): sonic-rs 0.5.12 and faer 0.24.4 are pre-1.0 and are labelled RISKY; the alternatives (simd-json 0.19.0, linfa 0.9.0) are pre-1.0 as well, so there is no 1.0 option. Smile (JVM): the research file claimed 7.4.0; the Maven search for com.github.haifengl:smile-core returned 4.3.0, so that coordinate and its license (GPL/commercial risk) must be re-verified before use.
Scorecard per implementation (printed next to results): number of direct and transitive dependencies, build time, native toolchain needs (CGO, BLAS, JNI/FFM, system libraries), license risk, pre-1.0 count, engine labels. A JVM baseline (Spark local) is an optional reference row only if it costs little; otherwise future work.

## 10. Fairness and tuning (PRE-REGISTERED common settings, freeze before measuring)
| setting | value | note |
|---|---|---|
| Parquet compression | zstd level 3 | all languages |
| row group size = write batch | 65,536 rows | |
| dictionary encoding, statistics | on | |
| Arrow schema stored | yes | |
| string types read | string and large_string both accepted | Polars writes large_string |
| gzip decode | library default | decode cost is part of the pipeline |
| Input | the same bytes, `results/data_manifest.json` sha256 | |
| Workers | 1 or 8, pinned | |
| Per-language tuning | only in impl.toml `[env.*]`, recorded | GC, heap, JIT flags |
Julia revision (2026-12-21) uses single-threaded BLAS and 65,536-row groups. Parquet2 uses dictionaries for pooled string columns and splits a full Bronze payload column into 32 pages. It omits string min/max statistics, dictionary page offsets and the required embedded Arrow schema. Record this deviation when comparing physical output sizes and write times. The published runs used the earlier implementation.

Rust build (part of the fairness record): rustc 1.100.1 pinned in rust-toolchain.toml, release profile lto=fat, codegen-units=1, panic=abort, strip; target-cpu=x86-64-v3 (AVX2/FMA/BMI2) in impl/rust/.cargo/config.toml, deliberately NOT native: results must not depend on this VM's AVX-512 and the binary must run on readers' machines. Global allocator mimalloc. Linear algebra single-threaded (faer Par::Seq) for determinism, like the Go row.
Tuning log (what was changed and why, 2026-12-14): Go and Python batch size was first 1,048,576 rows; Python with 8 workers was OOM-killed (a whole hour buffered), so the common batch became 65,536 for every language. Go uses GOGC=100 (default) and GOMAXPROCS = workers. Python uses PYTHONHASHSEED=0 and multiprocessing for hour-level parallelism. No other tuning has been applied. All tuning must be done before the freeze commit; tuning after seeing results of a language voids its results.

## 11. Verification (what makes a cell valid)
`verify/verify.py` (numpy + pyarrow only, independent of any implementation's engine):
- `lake`: row hashes (order independent), schemas, partition sets, float columns (relative 1e-9), bronze payload sample, DQ reports, state file, quarantined (line_no, reason, id) set, against the Python reference AND an independent DuckDB-SQL oracle (3-way; the oracle is used by the verifier only and is never a contestant).
- `ds`: against the Python reference AND the oracle, with pre-registered bands (DATASET.md). `verify/known_answer.py`: a synthetic set with planted truth for OLS, the anomaly detector and k-means.
- `table`: Iceberg read-back. `faults`: the published fault list (datasets/gharchive/FAULTS.md). `harness/scenarios.py`: S1 fixture, S2 out-of-order backfill, S3 no-op rerun, S4 force, S5 schema drift.
Results of the first checks (2026-12-14): see README.md section "Status". Mutual checking found three real bugs in the foundation (a timezone leak in the oracle, Go accepting invalid UTF-8, Python/orjson losing a big integer) which is the point of having three computations.

## 12. Scale point, N/A, roadmap, future work
- 48-hour scale point (PLANNED, not run): the same pipeline on 48 hourly files to show scaling; it needs the data fetched (about 4 GB gz) and about 4x the time; decided after the 12-hour results exist and weekly capacity is known.
- Datasets: this is article 1 of a series. GH Archive now, Wikipedia next, OpenAlex after (DATASET.md section 5). Contract, verifier and harness are dataset-agnostic; only `datasets/<name>/` changes.
- Future work: Spark local reference row, native-image and AppCDS variants, GPU none.

## 13. Citations (checked to exist on 2026-12-14)
Barrett et al., "Virtual Machine Warmup Blows Hot and Cold", OOPSLA 2017 (arXiv 1602.00602, fetched). Maricq et al., "Taming Performance Variability", OSDI 2018 (USENIX page fetched). Hoefler and Belli, "Scientific Benchmarking of Parallel Computing Systems", SC 2015 (PDF fetched). Georges, Buytaert and Eeckhout, "Statistically Rigorous Java Performance Evaluation", OOPSLA 2007, and Mytkowicz et al., "Producing Wrong Data Without Doing Anything Obviously Wrong", ASPLOS 2009, are well known and listed in the research file but were NOT re-fetched here; check before citing in print.

## 14. One-command reproduction
```
scripts/fetch_data.sh                      # pinned window + sha256 check
tools/bootstrap.sh                         # (to write) builds all impls and venvs from lockfiles
tools/.venv/bin/python harness/run.py --plan plans/reduced.toml
```
`tools/bootstrap.sh` builds go, python and rust (and the verifier venv) from their lockfiles; JVM, Julia and .NET do not exist yet. Python pins are exact but not yet hash-pinned (TODO before publication).

## 15. Changelog
- 2026-12-15: JVM row added (impl/java, Java 25, production = language-native); VALID on lake, faults, scenarios S1-S5, DS, known-answer set and Iceberg read-back. See DECISIONS.md. The running PILOT driver was started before this row existed and does not include it.
- 2026-12-14 (evening): Python language-native reference row added (impl/python-native, D1) and verified. Python deps hash-pinned (requirements.lock, --require-hashes). LOC measured with tokei 12.1.2.
- 2026-12-14 (harness fix): run_measured used to poll wait4 every 100 ms, so wall times were quantized by up to +0.1 s (visible on sub-second stages). Memory sampling now runs in a side thread and the main thread blocks on wait4; child stdout goes to a temp file. The first Rust smoke is kept as results/smoke_rust_superseded_quantized_timer. Rust version output now reports arrow/parquet 60.2.0 correctly (the workspace lock also holds 58.4.2 for the iceberg binary).
- 2026-12-14 (later): owner decisions D1-D7 recorded in DECISIONS.md. Python production JSON parser orjson -> pysimdjson 8.0.0 with stdlib fallback for >64-bit integers. Rust implementation added (production = language-native). Lakekeeper blocked (no PostgreSQL server binaries), SQLite SQL catalog fallback documented. Format V2 pinned and verified for go, python, rust.
- 2026-12-14: foundation written. MAD z-score pinned as (x - median) / (1.4826 * MAD) (an earlier draft multiplied by 0.6745, which differs in the 5th digit and made the reference stale; the reference was regenerated). Logistic regression pinned as unpenalized. Payload canonicalization changed to arbitrary-precision JSON after the F12 finding. Go fixed to reject invalid UTF-8. Quarantine (line_no, reason, id) added to the verified manifest. Timezone leak in the oracle fixed. Watermark semantics fixed to the exclusive end of the latest hour.
- 2026-12-15: .NET row added (impl/dotnet, C#, .NET 11.0.101, ParquetSharp 26.0.0); VALID on 12 h lake (68), faults, scenarios S1-S5, DS (32) and known-answer set; Iceberg stage PENDING. Not in the running PILOT.
