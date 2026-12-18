# Pilot summary (results/pilot-2026-12-15)

PILOT, NOT RESULTS. Sources: summary.json, runs.jsonl (70 records), pilot_reduced/summary.md, driver.log. The pilot driver finished at 2026-12-17 01:51:54 (TR, UTC+3). Only go, rust, python (production) and python-native took part in the pilot stress section; java, dotnet and julia were not in the pilot.

## Rows and coverage
- Reduced pilot (pilot_reduced): version/etl/ds/table cells, w1 and w8, 5 reps, labels go, rust, python-A, python-B (A/A), python-native. All cells valid.
- Stress section: oversub w16/w32, skew_hot, scale48, faults 1% and 10%, repeated 12 h (10 reps x 4 rows), scale168.

## A/A noise (python-A vs python-B)
All six A/A gates are NOISY, so no ratio was ranked in the reduced pilot.

| cell | A/A median ratio | noise floor |
|---|---|---|
| etl w1 | 0.930 | 0.148 |
| etl w8 | 1.507 | 4.059 |
| ds w1 | 0.944 | 0.338 |
| ds w8 | 1.022 | 0.415 |
| table w1 | 0.975 | 0.669 |
| table w8 | 1.052 | 0.247 |

The reduced pilot overlapped other activity on the box (wide IQRs, for example etl w8 go 22.88-126.97 s). The main run uses 10 reps in seeded randomized complete blocks.

## Reduced pilot, steady medians (s, 5 reps)
| row | etl w1 | etl w8 | ds w1 | ds w8 | table w1 | table w8 |
|---|---|---|---|---|---|---|
| go | 105.01 | 28.82 | 0.41 | 0.43 | 0.26 | 0.21 |
| rust | 58.74 | 16.28 | 0.27 | 0.30 | 0.10 | 0.10 |
| python-A | 99.97 | 34.16 | 1.29 | 1.89 | 0.97 | 0.94 |
| python-B | 112.03 | 37.54 | 1.35 | 1.73 | 0.96 | 0.92 |
| python-native | 181.97 | 50.58 | 7.83 | 8.35 | 0.99 | 0.94 |

Cold-cache cells were cancelled (page cache cannot be dropped); see pilot_reduced/cancelled.json.

## Repeated 12 h, w8 (10 reps each, all verified)
| row | median wall s | min | max | max maxrss MB |
|---|---|---|---|---|
| rust | 9.92 | 9.40 | 15.95 | 3415 |
| python | 18.61 | 16.57 | 19.95 | 1461 |
| go | 19.68 | 18.37 | 27.74 | 6227 |
| python-native | 37.41 | 35.38 | 40.24 | 1444 |

## Stress cells, single runs, wall s (all ok and verified unless noted)
| cell | go | rust | python | python-native |
|---|---|---|---|---|
| oversub w16 | 19.25 | 12.11 | 181.02 | 39.63 |
| oversub w32 | 20.10 | 13.69 | 99.35 | 47.15 |
| skew_hot w8 | 44.12 | 21.22 | 42.09 | 74.10 |
| faults 1% w8 | 22.18 | 10.07 | 21.55 | 38.29 |
| faults 10% w8 | 23.72 | 12.10 | 22.90 | 44.58 |
| scale48 w8 | 69.39 | 31.39 | 74.23 | 272.48 |
| scale168 w8 | 267.02 | 109.26 | 219.38 | killed (OOM) |

Oversub python w16 (181 s) is slower than w32 (99 s); single runs on a shared box, not interpreted here.

## Failures and caveats
- scale168 python-native w8: killed_or_oom, exit -9, wall 499.83 s, maxrss about 9.9 GB. Kernel log shows python processes killed by the OOM killer while other jobs ran concurrently on the 16 GB box. This is a pilot observation; the main stress run repeats it on an otherwise idle box.
- scale168 DuckDB oracle failed with "No space left on device" (disk full caused by concurrent verification copies, later removed). scale168 rows were verified against the Python production reference only.
- scale48 oracle refused the input: "oracle requires clean input (bad=0, dups=5)". The 5 duplicates are real upstream duplicates in data/scale/2025-09-04-15.json.gz (byte-identical to a fresh download, 5 ids twice, each pair byte-identical). Oracle semantics kept strict by owner decision; scale48/scale168 are verified against the Python production reference. See DATASET.md.
- faults phase_error (one record): "reference build failed for faults_10pct: exit 1", from an earlier interrupted attempt. The later faults_10pct runs for all 4 rows are ok and verified.
