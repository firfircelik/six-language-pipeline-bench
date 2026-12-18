# CONTRACT (dataset-agnostic implementation contract)

An implementation is a directory `impl/<lang>/` containing the code, an `impl.toml` (the only thing the harness reads about it) and its lockfile. It implements up to three stages as separate CLI commands. A dataset plugs in through `datasets/<name>/dataset.toml`, which lists input glob, table schemas, DQ fields, DS params, oracle and Iceberg settings. Contract version: 1.

## 1. Stages and CLI (placeholders are filled by the harness from impl.toml)
| stage | inputs | outputs | success signal |
|---|---|---|---|
| `etl` | `--raw DIR` (files matching the dataset input glob), `--lake DIR` (created or updated in place), `--workers N`, `--force` | bronze/silver/gold Parquet partitions, `_dq/<partition>/dq.json`, `_state.json`, `quarantine/<partition>/rejects.jsonl` | exit 0 and last stdout line is JSON `{"stage":"etl","ok":true,"files_seen":..,"files_loaded":..,"files_skipped":..,"rows_ok":..,"quarantined":..}` |
| `ds` | `--lake CANONICAL_DIR`, `--init kmeans_init.csv`, `--out DIR`, `--workers N` | `ds.json`, `kmeans_labels.csv` (formats in DATASET.md) | exit 0 and a JSON line with `"ok":true` |
| `table` (Iceberg) | `--lake CANONICAL_DIR`, `--out DIR`, `--workers N` | an Iceberg table whose location is recorded in `DIR/_result.json` as `metadata_location` (absolute path) | exit 0 and `"ok":true` |
| `version` | none | one JSON line with runtime and library versions (this is also the startup measurement target) | exit 0 |

Rules: the stage must be self-contained (no network at run time), write nothing outside `--lake`/`--out`, honour `--workers` as the maximum parallelism (the harness also pins CPUs with taskset and sets every thread env var), and fsync every output file and directory before exit. Exit code non-zero or a missing success line voids the cell.

## 2. Output layout (etl)
```
<lake>/bronze/events/dt=YYYY-MM-DD/hour=HH/*.parquet      (dataset-specific table names come from dataset.toml)
<lake>/silver/{events,pull_requests}/dt=../hour=../*.parquet
<lake>/gold/{repo_activity,minute_rates,pr_features}.parquet   or a directory of parquet parts
<lake>/_dq/dt=../hour=../dq.json    <lake>/_state.json    <lake>/quarantine/dt=../hour=../rejects.jsonl
```
Parquet is read by the verifier with pyarrow, so any standard-conforming writer works. Frozen common settings (the fairness table in PROTOCOL.md): zstd level 3, row group = batch = 65,536 rows, dictionary encoding and statistics on, Arrow schema stored. Column names, order and canonical types are in dataset.toml and are checked.

## 3. Formats
- `rejects.jsonl`: one JSON object per line: `line_no` (int, 1-based over non-empty lines), `reason` (code from SEMANTICS 2), `id` (string or null), `raw` (string, truncation allowed).
- `dq.json`: the fields listed in `[dq].compare_fields`; `checks` is an object of check name to boolean; key lists are arrays of strings (order is ignored).
- `_state.json`: `watermark`, `pr_schema_baseline` (array), `loaded` (object: file name to `sha256`, `rows_ok`, `pr_ok`).
- `ds.json`: `desc`, `corr`, `ols{coef,r2}`, `logit{coef_std,test_auc,...}`, `kmeans{centers_std,sizes,inertia,iters}`, `anomaly{median,mad,n_flagged,flagged[{minute,events,z}]}`. Keys are lower case; the exact field list is what `datasets/<name>/ds_checks.py` reads, and a missing or renamed key is reported as a contract failure, never a crash.

## 4. impl.toml (declarative; the harness has no per-language code)
`[impl]` name, lang, track label, runtime. `[build]` cmd (timed separately, reported in its own column). `[stage.<name>]` cmd with placeholders `{root} {raw} {lake} {out} {canonical} {init} {workers}` and `force_flag`. `[env.all] / [env.w1] / [env.w8]` per-impl tuning (GC settings, heap size, `-XX:ActiveProcessorCount`, `GOMAXPROCS`...). `[artifact].paths` = the runnable closed package including the runtime (how its size is measured). `[loc]` globs/exclude (code only, no config or generated files). `[[lib]]` rows: name, version, role, engine, track label, license, optional note; they feed the eligibility scorecard and the engine labels printed next to every result.

## 5. What the harness guarantees
Fresh output dir per run; taskset pinning (1 core = cpu 0, 8 cores = 0-7); all thread env vars set to the worker count; monotonic wall time around the process; CPU seconds from wait4 rusage; peak RSS as a sampled sum over the process tree (labelled "sampled"; the kernel memory.peak route needs cgroup write access which this box does not allow); steal, load and available RAM before and after each run; verification of the output by the verifier OUTSIDE the timed region.

## 6. Conformance (current, 2026-12-15)
| requirement | go | python (production) | python-native (reference row) | rust | java | dotnet | julia |
|---|---|---|---|---|---|---|---|
| etl, ds, table, version commands | yes | yes | yes | yes | yes | yes | yes (table: out of scope, exits 3) |
| lake VALID vs python-ref AND DuckDB oracle (full 12 h, 68 checks) | yes | yes | yes | yes | yes | yes | yes |
| faults fixture + fixture lake (36 checks) + scenarios S1-S5 | yes | yes | yes | yes | yes | yes (faults 3 checks, S1-S5; no separate fixture-lake run) | yes (faults 3 checks, fixture lake 36 checks, S1-S5) |
| DS VALID vs reference AND oracle (32 checks) + known-answer set | yes | yes | yes | yes | yes | yes | yes (6/6) |
| Iceberg read back by PyIceberg StaticTable (6 checks), format V2 | yes | yes | yes | yes | yes | yes (EngineeredWood.Iceberg 0.4.0, RISKY pre-1.0, filesystem catalog, Avro header fix; 6 checks) | out of scope (exits 3) |
| fsync of outputs | declared (syncCloser) | declared (fsync_tree) | declared (fsync_tree) | declared (sync_all + fsync_tree) | declared (FileDescriptor.sync per output stream + fsyncTree) | declared (open+fsync via libc per output file/dir, Sink.Dispose FlushToDisk) | declared (flush + fsync per output file, fsync dirs) |
| known issue | none open | none open | none open | none open | none open (Kotlin variant not written) | Iceberg via EngineeredWood.Iceberg 0.4.0 (RISKY, pre-1.0); not in the running pilot | none open; Iceberg out of scope; not in the running pilot |
