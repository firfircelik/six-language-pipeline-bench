# Main run plan (prepared 2026-12-17). Nothing here has been launched.

Rule from the owner: all benchmarks are done completely, no reduced cuts. Start only after the pilot driver (plans/pilot_stress.py) has finished.

## Rows
go, rust, python (production), python-native, java, dotnet, julia. A/A control: python under labels python-A and python-B.

## Files
- plans/main_full.toml: version (startup), etl, ds. workers 1, 2, 4, 8 (scaling curve). 10 reps. All 8 labels in the same seeded randomized complete blocks. cpusets 1: 0, 2: 0-1, 4: 0-3, 8: 0-7. verify_all = true.
- plans/main_table.toml: Iceberg table stage, 10 reps, w1/w8, all rows except julia (Iceberg out of scope for julia, exits 3). dotnet table stage now implemented.
- plans/main_startup_small.toml: ETL on the small faults fixture, w1/w8, 10 reps, all rows: startup + JIT dominated cell.
- plans/main_stress.py + plans/main_stress.sh: stress section for all 7 rows: download, scale12 (w8), oversub w16/w32, faults 1%/10%, skew, scale48, repeated (10x 12 h), scale168, memcap 2 GB/4 GB. Scale cells are checked against the python reference, the DuckDB oracle and the clickhouse-local oracle. The launcher refuses to start while the pilot driver runs.
- tools/gunzip_baseline.py: gunzip-only baseline (same CLI as ETL). Smoke on 12 h: 1,873,148 lines; internal seconds 21.5 at w1 and 5.2 at w8 while the pilot shared the box (smoke only).
- harness/scenarios_timed.py: timed S1-S5, wall time of each ETL call inside the scenario run. Smoke on go: 7 calls, exit 0 (smoke only).
- tools/memcap.py: memory cap. cgroup memory is not writable on this box, so the cap is RLIMIT_AS. Caveat: JVM, Go and .NET reserve virtual address space, so RLIMIT_AS can fail them below the cap. MEMCAP_MODE=heap uses JVM_XMX, GOMEMLIMIT, DOTNET_GCHeapHardLimit instead; python, python-native, rust and julia have no portable heap cap.

## Not implemented yet (still to do before the main run is complete)
- Per-stage time attribution inside ETL (read/gunzip, parse, transform, write, gold). Current reports only give hours_s, gold_s, total_s. Needs timers in all 7 implementations, or an external profiler per stage.
- In-language parser swap. Needs a second JSON parser switch in each participating row: go encoding/json vs an alternative, rust sonic-rs vs serde_json, java jackson vs an alternative, dotnet System.Text.Json vs an alternative, python pysimdjson vs stdlib json (python-native also changes the transforms, so it is not a parser-only swap). Exclude Julia from new parser comparisons. As of 2026-12-21 it uses JSON.jl only. The hand parser and JSON3 runs are historical.
- Default vs production-tuned settings. Needs a "default" env profile per row next to the current impl.toml settings, and a decision which settings count as tuned.
- scale48/scale168 oracle: both oracles refuse the 5 duplicate ids in data/scale/2025-09-04-15.json.gz. Scale cells are still checked against the python reference. Open decision, oracle semantics not changed.
- Memory cap mechanism for JVM/Go/.NET: decide RLIMIT_AS vs heap caps before running memcap.

## Start commands (after the pilot finishes)
- nice -n 5 tools/.venv/bin/python harness/run.py --plan plans/main_full.toml --out results/main-full
- nice -n 5 tools/.venv/bin/python harness/run.py --plan plans/main_table.toml --out results/main-table
- nice -n 5 tools/.venv/bin/python harness/run.py --plan plans/main_startup_small.toml --out results/main-startup-small
- for each row: nice -n 19 tools/.venv/bin/python harness/scenarios_timed.py --impl ROW
- nohup plans/main_stress.sh > results/main-stress/driver.log 2>&1 &
