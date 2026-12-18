# Dataset: GH Archive (hourly public GitHub events), series article 1

Source: https://www.gharchive.org/ hourly files `YYYY-MM-DD-H.json.gz`. Pinned window: 2025-09-03 hours 0-11 (12 files, 1,019,233,874 bytes compressed, 1,873,148 events, 65,244 closed PRs); the exact bytes and sha256 are in `results/data_manifest.json`, fetched by `scripts/fetch_data.sh`. Drift file: 2026-12-02 hour 15 (5,805 events). Uncompressed size of the window is reported in the results (see PROTOCOL.md section 11). A 48-hour scale point is planned (section 11).

## 1. Tables (columns, order and canonical types are in dataset.toml and are verified)
bronze/events (all events, payload as JSON text), silver/events (typed projection), silver/pull_requests (PR events with flattened features), gold/repo_activity (event counts per repo and kind), gold/minute_rates (events per minute), gold/pr_features (closed PRs with features for DS). Partitioned tables use `dt=YYYY-MM-DD/hour=HH`; gold is unpartitioned and rebuilt from silver after each run. Transformation rules are normative in the Python reference and the DuckDB oracle (3-way VALID) and in SEMANTICS.md section 2.

## 2. DS stage
Input: canonical gold (frozen). Output formats: `ds.json` and `kmeans_labels.csv` (repo_name, cluster). Parameters (dataset.toml [ds].params): k=5, 50 Lloyd iterations, test = id mod 5 == 0, repos with total >= 20 events, MAD threshold 3.5.
- desc: mean/std/q25/q50/q75 of additions, deletions, changed_files, commits, comments, hours_open; corr: Pearson and Spearman for three pairs.
- OLS: log1p(hours_open) ~ log1p of the six PR size/activity counts.
- Logistic regression: merged ~ the six log1p counts + log1p(repo_events) + is_member + draft + sin/cos(2 pi hour / 24), standardized with train statistics.
- K-means on log1p of (push, pr, issues, comment, watch, fork), standardized.
- MAD anomaly detection on minute_rates.

## 3. Pre-registered tolerance bands (ds_checks.py BANDS, written before any candidate result)
| quantity | band |
|---|---|
| descriptive stats | relative 1e-9 |
| correlations | absolute 1e-9 |
| OLS coefficients | absolute 1e-7, R2 absolute 1e-9 |
| logistic coefficients | absolute 1e-6; gradient infinity norm <= 1e-7 (recomputed by the verifier) |
| AUC | absolute 1e-9 (recomputed from reported coefficients and also compared) |
| K-means | labels identical, centers absolute 1e-6, inertia relative 1e-9 |
| anomalies | flagged minutes identical, z absolute 1e-9 |
Basis: the bands were written into ds_checks.py first; the three independent computations (Python/sklearn Newton-Cholesky, Go/gonum, DuckDB+numpy oracle) were then run against them and all passed without any band being changed, and all three pass the synthetic known-answer set. Part B of the prior-art research (per-language determinism checklist) was folded in: shared standardized float64 design, explicit regularization convention, fixed centers and iterations, MAD constant 1.4826, AUC tie handling.

## 4. Verification inventory (what runs)
- `verify.py lake` against the Python reference AND the DuckDB oracle (independent SQL engine, verifier-only), plus the reference-vs-oracle cross check (3-way).
- `verify.py ds` against the Python reference and the oracle; `verify/known_answer.py` on a synthetic set with planted truth (exact OLS, one planted spike, five separated clusters).
- `verify.py table` (PyIceberg), `verify.py faults`, `harness/scenarios.py` (S1-S5).

## 5. Roadmap datasets (this contract and verifier are dataset-agnostic; only datasets/<name>/ changes)
- Article 2, Wikipedia: candidate slices are a dated Wikidata `latest-all.json.gz` prefix (polymorphic nested JSON, many scripts) or an enwiki multistream XML byte-range slice (bzip2, wikitext, Unicode). Pin a dated dump and publish byte offsets. Not started; slice choice is a decision for the owner.
- Article 3, OpenAlex: pinned quarterly snapshot from the open S3 bucket (no credentials), dimension tables plus a contiguous range of works partitions (about 5-10 GB compressed): multi-table joins, array explosion, citation graph. Not started.
These come from an UNVERIFIED research file; slices and sizes must be re-checked against the live sources before any work starts.
