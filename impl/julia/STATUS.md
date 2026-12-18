# impl/julia status (2026-12-17)

State: verified for ETL, faults, fixture lake, S1-S5, DS and known-answer set. Iceberg out of scope ("iceberg" exits 3).
All runs used nice while the pilot driver shared the box, so timings are smoke only, not benchmark results.

- Runtime: Julia 1.13.5, JSON 1.13.4, Parquet2 0.2.37, CodecZlib 0.7.9 (Manifest.toml).
- Faults fixture ETL: rc=0, rows_ok 20001, quarantined 14. verify faults VALID (3 checks).
- Fixture lake vs Python production reference on data/faults: VALID (36 checks, 0 failed).
- 12 h ETL, workers 4: rc=0, rows_ok 1,873,148, gold events_deduped 1,873,148, repos 512,322, pr_features 65,244. Internal total_s 78.18 (includes JIT). verify lake VALID (68 checks, 0 failed) vs Python reference and DuckDB oracle.
- DS on canonical gold: verify ds VALID (32 checks).
- Known-answer set: 6/6 PASS.
- Scenarios: S1-S5 PASS (rerun 2026-12-17 after an earlier OOM kill of the batch baseline during an unrelated memory burst).
- Fixes on 2026-12-17: pq.jl Base.isless for TsUs (Parquet2 statistics); pq.jl column reads via Parquet2.load(ds, name); gold.jl tsval converts DateTime milliseconds to microseconds (x 1,000,000).
- Registered in tools/bootstrap.sh (Pkg.instantiate + version), CONTRACT.md section 6, DECISIONS.md. tokei LOC: results/meta/loc_tokei_2026-12-17.json (Julia code 1187).
