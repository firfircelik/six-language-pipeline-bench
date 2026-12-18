## 7. Root-cause diagnosis of flagged anomalies

### 7.1 scale168 timeouts: .NET (5400.178 s) and Java (5400.233 s)

Records (`results/main-stress/runs.jsonl`):
- `scale168|dotnet|w8`: outcome `timeout`, exit -9, wall 5400.178, cpu_s 6090.43 (1.13 cores on average), maxrss 7605 MB.
- `scale168|java|w8`: outcome `timeout`, exit -9, wall 5400.233, cpu_s 6145.83 (1.14 cores on average), maxrss 6429 MB.
- Timeout = `3 * hours_expected_s` = 3 * 1800 = 5400 s (`plans/main_stress.py:334`, `phase_scale(168, 1800)`).
- For comparison, the 5 finishers: rust 133.477 s, python 182.983 s, go 215.922 s, python-native 414.223 s, julia 690.335 s.

Stage: both pipelines write `_state.json` during `commit` of the hourly dq reports, and only then call `Gold.Build`:
- .NET: `impl/dotnet/Etl.cs:622` writes `_state.json` inside `Commit`; `Etl.cs:671` calls `Commit(...)` and `Etl.cs:672` calls `Gold.Build(lake, workers)`.
- Java: `impl/java/src/main/java/javadata/Etl.java:578` writes `_state.json`; line 628 `commit(...)`, line 629 `Gold.build(lake, workers)`.
So the earlier observation that .NET wrote `_state.json` about 2.5 min in and then sat at ~100% of one core for ~87 min means the hour processing, parquet writing and commit were finished, and the time went into the gold stage. The lake directories were deleted by the driver (`finally: shutil.rmtree(lake)`), so the `_state.json` mtime could not be re-checked in this audit.

Exact cause, identical in both rows: the gold dedup set `LongSet`.
- .NET `impl/dotnet/Etl.cs:31-46`: `int m = t.Length - 1, i = (int)((((ulong)k * 0x9E3779B97F4A7C15UL) >> 40)) & m;`
- Java `impl/java/src/main/java/javadata/Etl.java:48-60`: `int m = t.length - 1, i = (int) ((k * 0x9E3779B97F4A7C15L) >>> 40) & m;`
- Used in gold at .NET `Gold.cs:57,66` (`seen.Add`) and Java `Gold.java:69,80` (`seen.add`).

`>> 40` / `>>> 40` keeps the top 24 bits of the multiplied hash, so the home index is always in `[0, 2^24)` = `[0, 16777216)`, whatever the table size. The table starts at 2^16 and doubles when `n * 2 >= t.Length` (load factor 0.5).
- Up to 2^23 = 8,388,608 distinct ids the table has at most 2^24 slots, and the indexing is correct. The 12 h input has 1,873,148 lines and scale48 has 7,652,404 lines, both under that limit. Both rows finished scale48 (Java 45.877 s, .NET 48.386 s).
- scale168 has 25,122,244 lines, so the table grows to 2^26 = 67,108,864 slots. Once more than 2^24 keys are inserted, slots `[0, 2^24)` are full. Every further insert starts inside that full prefix and probes forward one slot at a time until it finds an empty slot past 2^24. The probe length grows with the number of keys above 2^24, so the insertion cost becomes quadratic. The gold merge loop is single-threaded, which matches ~1.1 cores.
- The pr_features dedup (`pseen`) uses the same `LongSet`, but closed-PR counts are far below 8.4 M, so it is not affected.

Classification: **implementation bug in our own code, fixable cleanly.** It is not a Parquet, GC or library limitation. The fix is to derive the shift from the table size, e.g. Java `i = (int) ((k * 0x9E3779B97F4A7C15L) >>> (64 - Integer.numberOfTrailingZeros(t.length))) & m` (or mix the hash and mask with `& m`), and the same in C#. Results for 12 h and 48 h do not change, because there the indexing was already within range. Recommended: fix both rows, rerun only `scale168|dotnet` and `scale168|java`, and add a dated note that the first run hit this bug. Until that rerun, the article must report both as `timeout > 5400 s` with the bug explanation, not as a language limit.

Caveat: this diagnosis comes from code inspection plus the recorded CPU/RSS and the `_state.json` ordering. No profiler trace of the hung processes exists, and no fixed rerun was done in this audit.

### 7.2 scale168 verification, `verified=None`, 13 upstream duplicates, DuckDB disk spill

- `results/main-stress/refs/scale168/` **exists**: `manifest.json` (434,090 bytes, 2026-12-17 21:08 TR) and `floats/gold__pr_features.parquet` (7,678,362 bytes). It is the Python production reference built by `build_ref`.
- The 5 finished scale168 runs (python-native, rust, go, julia, python) have `verify_fail: []` and the `verified` key present with value null. `plans/main_stress.py:286-288` ran the comparison against the Python reference and stored the result. Then lines 289-293 ran: `if extra and extra.get("oracle_ch") and os.path.exists(...manifest.json)` was false because `oracle_ch` = `/nonexistent`, so the `else` at line 292-293 executed `rec["verified"] = rec.get("faults_quarantine_ok")`, which is None. **The 5 runs passed verification against the Python reference.** The logged `verified=None` is a driver reporting bug.
- The same overwrite affects oversub_w16, oversub_w32, skew_hot, repeated12h (all `verify_fail: []`) and scale48. For scale48 .NET, `verify_fail` is non-empty, but the outcome stayed `ok` because line 294 checked `verified` after it had been overwritten.
- DuckDB oracle scale168: `results/main-chain/chain.log` 21:11:57 TR: `_duckdb.IOException: IO Error: Could not write file "/workspace/go-data-lab/scratch/main-stress/duckdb_tmp/duckdb_temp_924437_0_storage_DEFAULT-5.tmp": No space left on device`. The spill directory is empty now. `/workspace` has 45 GB free at audit time, so the disk was full during that phase and freed later. Even with disk space, the oracle would refuse the input: the clickhouse oracle failed at 21:13:06 TR with `AssertionError: oracle requires clean input (bad=0, dups=13)` (`datasets/gharchive/oracle_clickhouse.py:53`).
- scale48: both oracles failed with `oracle requires clean input (bad=0, dups=5)` (19:40:41 and 19:41:03 TR).
- The 13 duplicates: `DATASET.md` records 5 byte-identical duplicate ids in `2025-09-04-15.json.gz` (54259754938, 54259755435, 54259755605, 54259755686, 54259756077), plus 8 more in the 168 h set: 2025-09-05-12 (1), 2025-09-05-15 (3), 2025-09-06-23 (1), 2025-09-08-14 (1), 2025-09-09-15 (1), 2025-09-09-23 (1). All are byte-identical repeats already present upstream. An independent re-count was started in this audit (`results/audit/dupcheck_168h.py`) but produced no output file, so the per-id list above is taken from DATASET.md.
- Needed for the article: nothing more for the 5 finishers, beyond fixing the driver overwrite (or reading `verify_fail`) and stating "verified against the Python production reference; DuckDB/ClickHouse oracles refused the input (13 upstream duplicate ids; DuckDB also ran out of disk)". The .NET/Java reruns should be verified the same way. Optionally rerun the DuckDB oracle for scale168 with dedup allowed and enough free disk, as an independent cross-check.

### 7.3 faults_1pct and faults_10pct

Because the stress driver deletes each lake, the faults cells were rerun for audit only, with outputs kept in `results/audit/probe_out/` (`faults_repro.sh`). Python was rerun as the comparison baseline. faults_10pct Julia was not rerun (the audit was stopped).

| cell | row | logged outcome | logged detail |
|---|---|---|---|
| faults_1pct | dotnet | invalid_output, exit 0, verified=False | `vs reference: quarantined (line_no, reason, id) identical: 14063 vs 14063 rejected lines`; `vs reference: dq reports (contract fields): 7 diffs, e.g. [('dt=2025-09-03/hour=01', 'lines_in'), ...]`; quarantine_check e.g. `{"file": "2025-09-03-1.json.gz", "missing": 1100, "unexpected": 1100}` |
| faults_1pct | java | invalid_output, exit 0, verified=False | same two verify_fail entries and same quarantine_check detail as .NET |
| faults_1pct | julia | driver_error, exit 0 | `UnicodeDecodeError: 'utf-8' codec can't decode byte 0xff in position 2208: invalid start byte` |
| faults_10pct | dotnet | invalid_output, exit 0, verified=False | `quarantined (line_no, reason, id) identical: 140499 vs 140499 rejected lines`; `dq reports (contract fields): 12 diffs`; e.g. `{"file": "2025-09-03-0.json.gz", "missing": 10090, "unexpected": 10089}` |
| faults_10pct | java | invalid_output, exit 0, verified=False | same as .NET 10% |
| faults_10pct | julia | crash(exit=1), 75.791 s | no stderr stored |

rust, go, python and python-native passed both fault rates with quarantine_check True.

.NET and Java (reproduced): rejected-line counts are identical to the Python reference in every partition, but the `line_no` values are shifted down. Examples from the 1% rerun, hour=01: reference `(100032, malformed_json)`, `(100102, missing_required, 54168058846)`; .NET/Java `(100031, malformed_json)`, `(100101, missing_required, 54168058846)`. dq `lines_in` is lower in .NET/Java: 1% hour=01 160585 vs 160584, hour=06 161342 vs 161339, hour=10 165394 vs 165392 (7 partitions). 10%: hour=00 163484 vs 163478, hour=01 174895 vs 174886, hour=08 178311 vs 178297 (12 partitions). .NET and Java are identical to each other. The fault inputs have no empty lines (`\n\n` count 0) and no `\r` bytes, and both readers split on `\n` only (.NET `Etl.cs:400-418`, Java `Etl.java:362-377`), the same as Python `stagetime.Lines`. So blank-line handling does not explain it. Some lines are counted by Python but not by .NET/Java, or numbered differently. **The exact mechanism was not isolated before wrap-up.** Next step: diff the line counts per chunk on one affected hour (e.g. `data/scale/faults_1pct/2025-09-03-1.json.gz`). Until then, report these as real dq/quarantine line-number mismatches of .NET and Java on injected faults, with the cause open.

Julia 1%: reproduced. `results/audit/probe_out/faults_1pct_julia/quarantine/.../rejects.jsonl` fails strict UTF-8 decoding in all 12 partitions (e.g. hour=01 `byte 0xff in position 744`). dq reports of Julia match Python (0 dq diffs). Julia writes `raw = String(b[s:e])` (`impl/julia/etl.jl:334`) into the rejects file, which keeps invalid bytes. Python writes `line.decode("utf-8", "replace")`. So this is a Julia quarantine-output bug, and the driver check (`plans/main_stress.py:266`, strict UTF-8) turns it into `driver_error` instead of a verification failure. The Julia run itself exited 0.

Julia 10%: exit 1 after 75.791 s. stderr is not recorded for non-memcap stress cells, and the rerun was not done, so the cause is unknown. It may be related to the invalid bytes, but that is not established.

### 7.4 scale48 .NET: 48 dq `bytes` diffs

Logged: `verify_fail = ["vs reference: dq reports (contract fields): 48 diffs, e.g. [('dt=2025-09-03/hour=00', 'bytes'), ... ('dt=2025-09-03/hour=03', 'bytes')]"]`, outcome `ok` (masked by the overwrite bug in 7.2), wall 48.386 s.

Cause: `impl/dotnet/Etl.cs:559` `rep["bytes"] = new FileInfo(path).Length;`. On Linux, .NET `FileInfo.Length` returns the size of the symlink, not of its target. Probe `results/audit/symlink_len_probe.cs` (.NET 11.0.101):
- `scratch/main-stress/raw_48h/2025-09-03-0.json.gz`: `FileInfo.Length=54`, `LinkTarget=/workspace/go-data-lab/data/scale/2025-09-03-0.json.gz`, followed size 80285683
- `data/scale/2025-09-03-0.json.gz`: `FileInfo.Length=52`
- `data/raw/2025-09-03-0.json.gz` (regular file): `FileInfo.Length=80285683`

The reference manifest has `dt=2025-09-03/hour=00` bytes = 80285683. scale12, faults and skew inputs are regular files, so .NET matched there. scale48 and scale168 are symlink directories (`scale_raw` -> `link_dir`). **Implementation bug, easy fix**: use the followed size (e.g. `ResolveLinkTarget(true)` or `FileStream.Length`). Output tables are not affected, only the dq `bytes` field. scale168 .NET timed out before verification, so the same diff would be expected there.

### 7.5 main-startup-small: block 0 `verified=False`, later blocks no verification

- `plans/main_startup_small.toml`: `raw_dir = "data/faults"`, `verify_all = false`, no `ref_dir`.
- `harness/run.py:81-82`: verification runs when `block == 0 or plan.get("verify_all")`. So only the 16 block-0 runs have a `verified` key, and blocks 1-9 have none.
- `harness/run.py:27` uses a plan `ref_dir` only if present. Otherwise the default 12 h reference is used. All 16 block-0 runs have the identical detail: `silver/pull_requests row count 1673 vs 135048`, `gold/repo_activity row count 11762 vs 512322`, `silver/events row hashes ... 12 partitions differ`.
- `data/faults/2025-09-03-11.json.gz` has 20,019 lines (the full hour has 160,472). The outputs match a 1-file fixture (gold repos 11762 equals the `gold.repos` in the run stdout), and they were compared with the 12 h reference.
- Conclusion: configuration issue in the plan (missing subset reference), not wrong output. Timings are usable. Fix: build a reference for `data/faults` and set `ref_dir`, then re-verify the kept outputs or rerun block 0 only. The outputs were deleted after each run, so re-verification needs a rerun.

### 7.6 memcap2G and memcap4G

Mechanism (`tools/memcap.py`): with `MEMCAP_MODE=heap` (primary), Java gets `-Xmx`, Go `GOMEMLIMIT` (soft), .NET `DOTNET_GCHeapHardLimit`, Julia `--heap-size-hint` (soft, "forces GC above the hint, not a hard limit"), and python/python-native/rust get `RLIMIT_AS`. With `MEMCAP_MODE=as` (secondary) every row gets `RLIMIT_AS`. RLIMIT_AS is per process, so Python multiprocessing workers each get the full cap. That is why `peak_rss_sum_mb_sampled` can exceed the cap.

| cell | row | mechanism | outcome | classification |
|---|---|---|---|---|
| 2G | python-native | RLIMIT_AS | exit 1, 14.775 s, `pyarrow.lib.ArrowMemoryError: realloc of size 218103808 failed` | real allocation failure under a 2 GB address-space cap per process |
| 2G | python | RLIMIT_AS | exit 1, 2.835 s, `MemoryError` | real memory failure under the cap |
| 2G | rust | RLIMIT_AS | exit -6, 0.372 s, `memory allocation of 67108864 bytes failed` | allocation failure early (possible reservation by mimalloc, not confirmed) |
| 2G | dotnet | DOTNET_GCHeapHardLimit | exit 1, 3.618 s, `error: OutOfMemoryException: Exception of type 'System.OutOfMemoryException' was thrown.` | real heap-limit OOM |
| 2G | dotnet | RLIMIT_AS | exit -6, 0.231 s, `Failed to create RW mapping for RX memory. This can be caused by insufficient memory or hitting the limit of memory mappings on Linux (vm.map_max_count).` | RLIMIT_AS incompatibility at runtime start |
| 2G | julia | heap-size-hint (soft) | ok, 97.158 s, verified=True, peak RSS sum 5660 MB | passed, but the hint is soft and RSS went above 2 GB |
| 2G | julia | RLIMIT_AS | timeout, exit -9, 1800.008 s, peak RSS sum 149 MB | no crash. The process ran until the 1800 s timeout. Cause not diagnosable from the stored data (stderr_tail empty) |
| 2G | go | GOMEMLIMIT | ok, 28.295 s, verified=True | passed (soft limit) |
| 2G | go | RLIMIT_AS | exit 2, 0.111 s, runtime traceback ending `runtime.gcBgMarkStartWorkers.gowrap1()` `/usr/local/go/src/runtime/mgc.go:1711` | Go runtime abort from address-space reservation |
| 2G | java | -Xmx | ok, 16.368 s, verified=True | passed |
| 2G | java | RLIMIT_AS | exit 1, 0.018 s, stderr_tail empty | JVM failed at start (typical for RLIMIT_AS; message not captured) |
| 4G | python | RLIMIT_AS | exit -6, 18.921 s, `memory allocation of 524288 bytes failed` + `note: run with RUST_BACKTRACE=1` | native (Rust-based) allocation abort, e.g. inside a Rust extension. Real allocation failure under the cap |
| 4G | python-native | RLIMIT_AS | ok, 36.611 s, verified=True | passed |
| 4G | rust | RLIMIT_AS | exit -6, 1.011 s, `memory allocation of 268435456 bytes failed` | allocation failure early under the cap |
| 4G | java | -Xmx | ok, 16.484 s, verified=True | passed |
| 4G | java | RLIMIT_AS | exit 1, 0.018 s, stderr_tail empty | JVM start failure under RLIMIT_AS |
| 4G | julia | heap-size-hint (soft) | ok, 77.491 s, verified=True | passed (soft) |
| 4G | julia | RLIMIT_AS | exit -6, 12.105 s, Julia crash backtrace through `loader_exe.c:58`, `Allocations: 159086084 ... GC: 70` | crash under RLIMIT_AS |
| 4G | dotnet | DOTNET_GCHeapHardLimit | exit 1, 8.243 s, `error: ParquetException: N7parquet16ParquetExceptionE (message: 'Column 10 had 65536 while previous column had 0')` | failed under the heap cap, but the message is a Parquet writer consistency error, not an OOM message. Possibly a secondary error after an allocation failure in native ParquetSharp. Not established |
| 4G | dotnet | RLIMIT_AS | exit -6, 0.087 s, `terminate called after throwing an instance of 'Exception*'` | native abort at start under RLIMIT_AS |
| 4G | go | GOMEMLIMIT | ok, 19.098 s, verified=True | passed (soft) |
| 4G | go | RLIMIT_AS | exit 2, 1.163 s, same GC goroutine traceback as 2G | RLIMIT_AS incompatibility |

Summary: the secondary RLIMIT_AS results for Go, Java, .NET and Julia measure address-space reservation and must be reported as "cap mechanism limit", as `tools/memcap.py` already says. The primary results are comparable only within the same mechanism: heap caps for Go/Java/.NET/Julia (and the Julia/Go limits are soft), RLIMIT_AS per process for Python/Python-native/Rust. A cgroup `memory.max` cap would be the fair cross-runtime method, but cgroup control is not writable on this box.

## 8. A/A noise gate deep dive (v1 upgrade #3)

main-full, adjacent rows by median wall time (python-B excluded as the A/A twin). "Gap" = (slower - faster) / faster.

**etl w8** (A/A floor 6.93%, NOISY):
- rust 11.303 -> dotnet 13.674: +20.98% (above)
- dotnet 13.674 -> java 15.548: +13.70% (above)
- java 15.548 -> python-A 18.381: +18.22% (above)
- python-A 18.381 -> go 19.342: **+5.23% (inside the noise band)**
- go 19.342 -> python-native 36.256: +87.45% (above)
- python-native 36.256 -> julia 74.786: +106.27% (above)

So at etl w8 only the order of Python (production) vs Go is unresolved. The other ranks are separated.

**ds w8** (A/A floor 9.10%, NOISY):
- rust 0.233 -> go 0.330: +41.63%
- go 0.330 -> dotnet 0.688: +108.48%
- dotnet 0.688 -> python-A 1.383: +101.02%
- python-A 1.383 -> java 1.747: +26.32%
- java 1.747 -> python-native 7.170: +310.42%
- python-native 7.170 -> julia 18.626: +159.78%

All adjacent ds w8 gaps are above the floor, so the ds w8 ranking is already separated even though the gate is NOISY. The gate fails because of the spread of the A/A ratio, not because rows overlap.

Per-block A/A ratios (python-B / python-A):
- etl w8: 0.9771, 1.0029, 0.9612, 0.9831, 1.0402, 0.9708, 0.9824, 1.0790, 1.0040, 1.0263
- ds w8: 1.0433, 1.0124, 0.9248, 0.9593, 0.9818, 1.1138, 0.8394, 1.0253, 0.9853, 1.0265

Other NOISY cells in main-full: version w2 (9.36%), w4 (17.95%), w8 (5.33%) (startup only), ds w2 (9.12%). etl w1/w2/w4, ds w1/w4 and version w1 PASS.

main-profile: etl w8 floor 7.49%, ds w8 floor 12.40%, both NOISY. Tuned vs default gaps are inside the noise for every row except .NET (etl 76.71%, ds 15.04%).

Recommendation: one targeted extra-reps rerun of `etl|w8` only (all rows, same randomized blocks). If the floor scales roughly with 1/sqrt(n), bringing 6.93% below the 5.23% Python-Go gap needs about (6.93/5.23)^2 = 1.76x the reps, i.e. about 18 reps in total. A 30-rep run would give about 4.0% and leave margin. Pooling with the existing 10 reps is acceptable if the box conditions match. `ds|w8` does not need a rerun for ranking. Report its NOISY gate with the adjacent-gap table. If the Python-Go etl w8 order is not needed for the article's thesis, the rerun can be skipped and the pair reported as "tied within noise".

## 9. Recommended next actions before repo and article

Upgrade #1 (cost and startup metrics):
- vCPU-s / 1M events is computed for all main-full etl/ds cells and stress cells (tables above, `MAIN_TABLES.json`).
- Footprint sizes are collected. Label them as installed-directory sizes.
- Cold start: use `version` w1 and startup-small, with the note that startup-small verification is invalid until a subset reference exists.

Upgrade #2 (Dockerfile, pre-registration tag, CI): no blockers from the data. Pin the toolchain versions from the `version` stdout.

Upgrade #3 (noise and duplicates):
- Optional targeted etl w8 extra reps (see section 8).
- Document the 13 upstream duplicate ids from DATASET.md.

Fixes before publishing (each needs owner approval, since they change implementations or the driver):
1. Fix `LongSet` hash shift in .NET and Java, then rerun scale168 for both and verify against `refs/scale168`.
2. Fix .NET dq `bytes` for symlinks (`FileInfo.Length`), then re-verify scale48 .NET.
3. Fix the stress driver overwrite at `plans/main_stress.py:292-293`, then recompute `verified` from stored `verify_fail` (no rerun needed for finished cells).
4. Julia quarantine `raw` field: escape or replace invalid UTF-8. Then rerun faults for Julia, and capture stderr for the 10% crash.
5. Isolate the .NET/Java fault line-number shift.
6. startup-small: add a `data/faults` reference via `ref_dir` and re-verify.
7. Report memcap with the mechanism per row, and mark RLIMIT_AS secondary failures as cap-mechanism limits.

## 10. Files written by this audit

- `results/audit/analyze.py`, `results/audit/MAIN_TABLES.json`, `results/audit/MAIN_AUDIT_2026-12-18.md`, `results/audit/report.py`, `results/audit/tables_dump.txt`
- `results/audit/linecount_scale.json` (48 h / 168 h line counts), `results/audit/dupcheck_168h.py` (no output produced)
- `results/audit/symlink_len_probe.cs` (.NET FileInfo.Length probe)
- `results/audit/faults_repro.sh`, `results/audit/probe_out/` (audit reruns of faults for python, dotnet, java, julia 1%; java 10% lake has no gold output, rerun incomplete)
