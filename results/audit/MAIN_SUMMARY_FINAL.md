# MAIN summary, final (original MAIN run + post-fix reruns), 2026-12-18

Scope: the 5 MAIN plans of the six-language GH Archive benchmark in `/workspace/go-data-lab/`. This file merges the read-only audit (`results/audit/MAIN_AUDIT_2026-12-18.md`) with the post-fix reruns stored in `results/main-fixes-2026-12-18/`.

Labelling rule: **ORIGINAL** = MAIN chain, finished 2026-12-18 01:42 TR, before any fix. **POST-FIX** = reruns on 2026-12-18 between 02:24 and 03:16 TR, after the fixes listed below. No file under `results/main-*` other than `results/main-fixes-2026-12-18/` was modified or deleted. All times are Europe/Istanbul (TR).

Tracks: **language-native** = Go, Rust, Python-native, Java, .NET, Julia. **Production stack** = Python + Polars/PyArrow/pysimdjson (`python-A`, `python-B` = A/A twin).

## 1. Fixes applied on 2026-12-18 (source changes)

| # | File | Change | Reason |
|---|---|---|---|
| 1 | `impl/java/src/main/java/javadata/Etl.java:52` | `(int)((k * C) >>> 40) & m` -> `long h = k * C; (int)((h ^ (h >>> 32)) & m)` | LongSet bucket used only the top 24 hash bits; quadratic gold dedup once the table passed 2^24 slots (scale168) |
| 2 | `impl/dotnet/Etl.cs:37` | `>> 40` -> `ulong h = (ulong)k * C; (int)((h ^ (h >> 32)) & (uint)m)` | same bug, same LongSet |
| 3 | `impl/dotnet/Etl.cs:558` | `new FileInfo(path).Length` -> `(fi.ResolveLinkTarget(true) as FileInfo ?? fi).Length` | on Linux FileInfo.Length of a symlink is the link length, so dq `bytes` was wrong on symlink inputs (scale48/scale168) |
| 4 | `impl/dotnet/Etl.cs:508`, `impl/java/.../Etl.java:456` | removed `linesIn = lnNo;` in the second (transform) pass; top-key sampling now tests `lnNo` | root cause of the faults line_no / lines_in shift (see 3.3) |
| 5 | `impl/julia/etl.jl` (`quarantine!`) | new `utf8_replace` writes invalid UTF-8 bytes in rejected `raw` as U+FFFD, like the other rows | Julia quarantine output was not valid UTF-8 |
| 6 | `plans/main_stress.py:292-293` | removed the `else` that overwrote `verified` with `faults_quarantine_ok`; now only a failed faults quarantine check sets `verified=False` | driver reporting bug (`verified=None`) |
| 7 | `plans/main_startup_small.toml` | added `ref_dir = "reference/gharchive/python-ref-faults"`; reference built from `data/faults` with the Python production row | block 0 was compared with the 12 h reference |

Both .NET and Java were rebuilt after the fixes (`source /workspace/toolchains/env.sh`), before any rerun.

## 2. scale168 (168 h, 25,122,244 lines, w8)

| row | ORIGINAL outcome | ORIGINAL wall s | POST-FIX wall s | POST-FIX vCPU-s | POST-FIX vCPU-s / 1M lines | POST-FIX maxrss MB | verification vs `refs/scale168` |
|---|---|---|---|---|---|---|---|
| rust | ok | 133.477 | not rerun | 819.47 (orig) | 32.62 | 4057 (orig) | passed (verify_fail []) |
| dotnet | timeout at 5400 s | 5400.178 | **143.658** | 829.82 | 33.03 | 8298.5 | **verified=True**, verify_fail [] (POST-FIX, 02:36 TR) |
| java | timeout at 5400 s | 5400.233 | **140.774** | 887.48 | 35.33 | 6448.8 | **verified=True**, verify_fail [] (POST-FIX, 02:43 TR) |
| python | ok | 182.983 | not rerun | 1306.03 (orig) | 51.99 | 4293 (orig) | passed |
| go | ok | 215.922 | not rerun | 1330.46 (orig) | 52.96 | 9498 (orig) | passed |
| python-native | ok | 414.223 | not rerun | 2074.82 (orig) | 82.59 | 10507 (orig) | passed |
| julia | ok | 690.335 | not rerun | 2901.00 (orig) | 115.48 | 6628 (orig) | passed |

Source: `results/main-fixes-2026-12-18/scale168_fixes.jsonl`. The ORIGINAL timeouts were an implementation bug (LongSet), not a runtime or library limit. After the fix .NET and Java finish scale168 in about 141-144 s, second and third behind Rust. Caveat: the post-fix rows ran later (about 02:36-02:43 TR) than the ORIGINAL rows, on the same shared box; steal was about 0.004%.

Verification note: scale168 is checked against the Python production reference. The DuckDB and ClickHouse oracles refused this input because of 13 upstream duplicate ids (section 5).

## 3. Other fixes and reruns

### 3.1 scale48 .NET (symlink `bytes`)
- ORIGINAL: wall 48.386 s, verify_fail = 48 dq `bytes` diffs (masked as outcome ok by the driver bug).
- POST-FIX (02:24 TR): wall 49.469 s, vCPU-s 281.04, maxrss 9914.8 MB, **verified=True**, verify_fail []. Source: `scale48_dotnet_fix.json`.
- scale168 .NET post-fix also passed, so the symlink fix covers both symlink inputs.

### 3.2 Stress driver `verified` overwrite
- Fixed in `plans/main_stress.py`. Recomputed verification of the ORIGINAL `results/main-stress/runs.jsonl` from `verify_fail == []` (and faults quarantine check): `stress_verified_recomputed.json`.
- Recomputed per cell (verified true / false / other): scale12 7/0/0, oversub_w16 7/0/0, oversub_w32 7/0/0, skew_hot 7/0/0, repeated12h 70/0/0, scale48 6/1/0 (.NET bytes), scale168 5/0/2 (.NET and Java timeouts), faults_1pct 4/2/1 (.NET, Java false; Julia driver_error), faults_10pct 4/2/1 (.NET, Java false; Julia crash). memcap cells that did not exit 0 are counted as other.

### 3.3 faults: .NET and Java line_no / lines_in shift, root cause and fix
- Root cause: both rows process each hour in ~1 MiB chunks. The first pass counts every non-empty line into `linesIn`. The second pass contained `linesIn = lnNo;`, which rewound the counter to the last *valid* line of the chunk. When the last line of a chunk was malformed (rejected), that line was lost from the count, and every later line number in the hour was shifted down by one per such chunk boundary. More injected faults means more malformed lines at chunk ends, which matches 1-3 lines per hour at 1% and 2-14 at 10%. The line readers themselves split on `\n` correctly; it was a counter bug, not a reader bug.
- Fix: removed the assignment (one line per row). Line numbers of rejected lines now come from the first pass only.
- POST-FIX reruns (02:25-02:29 TR), `faults_fixes.jsonl`:

| cell | row | ORIGINAL | POST-FIX wall s | vCPU-s | verified | quarantine check |
|---|---|---|---|---|---|---|
| faults_1pct | dotnet | invalid_output | 16.085 | 84.63 | True | True |
| faults_1pct | java | invalid_output | 17.523 | 93.29 | True | True |
| faults_1pct | julia | driver_error (UTF-8) | 77.037 | 273.27 | True | True |
| faults_10pct | dotnet | invalid_output | 16.852 | 90.09 | True | True |
| faults_10pct | java | invalid_output | 18.125 | 98.40 | True | True |
| faults_10pct | julia | crash(exit=1) | 74.677 | 283.75 | False (crash exit 1) | n/a |

### 3.4 Julia faults
- 1%: fixed by the UTF-8 replacement in the quarantine `raw` field; passes.
- 10%: still crashes with exit 1. Captured stderr: `error: ArgumentError: reducing over an empty collection is not allowed; consider supplying `init` to the reducer`. Reproduced in isolation: writing an empty table with `Parquet2.FileWriter(...; compute_statistics=true)` raises exactly this error inside `Base._extrema`. So at 10% faults at least one Parquet output of an hour (bronze/silver/pull_requests) has 0 rows, and Parquet2.jl cannot compute statistics on an empty column. This is an upstream library limitation (or a missing guard in `impl/julia/pq.jl` `close_sink!`), not caused by the UTF-8 bug. Not fixed: a fix means changing the empty-file write path (for example disabling statistics for empty tables) and needs a decision. Report as a Julia finding on heavily corrupted input.

### 3.5 startup-small reference
- Built `reference/gharchive/python-ref-faults` from `data/faults` and wired `ref_dir`.
- POST-FIX verification check, 1 block, w1, all 7 rows **verified=True**: go 1.351 s, rust 0.775 s, python 1.411 s, python-native 2.045 s, java 4.601 s, dotnet 1.290 s, julia 26.901 s. Source: `startup_small_verify.json`. The ORIGINAL startup-small timings stay usable; only their verification flag was wrong.

## 4. main-full etl w8 and the A/A noise check (upgrade #3)

Tightening run: `plans/main_etl_w8_tighten.toml`, 6 randomized complete blocks, all 7 rows + A/A twin, 02:53-03:16 TR, block 0 verified=True for all rows, steal ~0. Output: `results/main-fixes-2026-12-18/etl_w8_tighten/`. Note: .NET and Java ran with the post-fix binaries (hash and counter fixes); their medians are within the ORIGINAL spread.

| set | n per row | A/A ratio python-A/python-B (95% CI) | A/A floor | gate (floor <= 5%) | python-A median s | go median s | go/python-A (95% CI) | Go slower in blocks |
|---|---|---|---|---|---|---|---|---|
| ORIGINAL main-full | 10 | 0.994 [0.940, 1.069] | 6.93% | NOISY | 18.381 | 19.342 | 1.052 [0.998, 1.113] | 8/10 |
| POST-FIX tighten, standalone | 6 | 0.976 [0.907, 1.025] | 9.27% | NOISY | 17.802 | 19.322 | 1.085 [1.054, 1.155] | 6/6 |
| pooled ORIGINAL + POST-FIX | 16 | 0.971 [0.942, 1.041] | 5.79% | NOISY | 17.864 | 19.342 | 1.083 [1.019, 1.104] | 14/16 |

Reading:
- The extra 6 blocks did not bring the A/A floor under the pre-registered 5% gate. Standalone it was wider (9.27%); pooled it fell from 6.93% to 5.79%, still NOISY.
- On the pre-registered rule (a gap counts only if it is above the A/A floor), pooled go/python-A = +8.28% is above the pooled floor 5.79%, and its bootstrap CI excludes 1. So the pooled data point to Go being slower than production Python at etl w8, but the cell as a whole still fails the A/A gate, so the article should not present a formal rank for this pair without saying so. Suggested wording: "Go is about 8% slower than production Python at etl w8 (pooled n=16, CI excludes 1, Go slower in 14 of 16 blocks); the A/A floor is 5.8%, above the 5% gate."
- Caveat: pooling mixes ORIGINAL binaries with post-fix .NET/Java binaries, and python-A pooled median (17.864 s) is lower than ORIGINAL (18.381 s), which widens the apparent gap.
- CPU tells a different story: pooled median vCPU-s python-A 101.55 vs go 100.55, so the wall gap is not extra work; it is parallel efficiency / scheduling.
- The other etl w8 neighbours stay clearly separated (rust < dotnet < java < python-A/go < python-native < julia).

## 5. scale168 upstream duplicates (upgrade #3)

Independent Python scan of `scratch/main-stress/raw_168h` (168 files): 25,122,244 lines, 25,122,231 unique event ids, **13 duplicate ids, 13 extra rows**, all within the same hour (0 cross-hour), each id appearing exactly twice. Matches ClickHouse `dups=13` and the DATASET.md list.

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

Source: `results/main-fixes-2026-12-18/scale168_duplicates_report.json`.

## 6. Cells unchanged by the fixes (ORIGINAL, from the audit)
- main-full: all 960 runs verified=True. etl w8 medians: rust 11.303, dotnet 13.674, java 15.548, python-A 18.381, python-B 18.499, go 19.342, python-native 36.256, julia 74.786 s.
- Stress scale12, oversub w16/w32, skew_hot, repeated12h: all verified (recomputed).
- memcap2G primary: Java 16.368 s, Go 28.295 s, Julia 97.158 s passed; .NET, Python, Python-native, Rust failed. memcap4G primary: Java 16.484, Go 19.098, Python-native 36.611, Julia 77.491 s passed; .NET, Python, Rust failed. Secondary RLIMIT_AS runs are cap-mechanism limits, not comparable runtime failures. Report memcap per mechanism (see audit 7.6).
- The post-fix .NET/Java changes (hash mixing, line counter, symlink length) do not change outputs on clean inputs; block 0 of the tightening run verified=True for .NET and Java.

## 7. Reproducibility and CI (upgrade #2)
- `/workspace/go-data-lab/Dockerfile`: Debian trixie-slim, toolchains installed under `/workspace/toolchains` (the path the launchers use), pinned Go 1.27.3, Rust 1.100.1, Temurin 25.0.5.1+2, Maven 3.9.16, .NET SDK 11.0.101, Julia 1.13.5; hash-pinned Python venvs; builds mirror `tools/bootstrap.sh`. Download URLs checked (HTTP 200). **Not built**: docker is not installed on the box.
- `/workspace/go-data-lab/.github/workflows/benchmark-ci.yml`: builds all rows, checks syntax, runs `plans/smoke.toml` and verifies all 7 rows on `data/faults` against `reference/gharchive/python-ref-faults`. YAML and bash syntax checked. **Not run on GitHub.** Open point: `data/` is gitignored, so the data-dependent steps will skip with a warning until the small fixtures are restored in CI (release asset or download + reference rebuild).
- Not a git repository yet (`git status`: not a git repository). No commit, tag, push or GitHub repo was created.

## 8. Open items before README and article
1. Julia faults_10pct crash (Parquet2 empty-table statistics): decide fix vs documented finding.
2. etl w8 A/A gate still NOISY (pooled 5.79%); decide wording for Python vs Go.
3. CI fixture availability (data/ gitignored).
4. Dockerfile build not verified (no docker on the box).
5. Owner review and approval before git init, pre-registration tag, repo creation and publishing.
