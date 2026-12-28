# Julia implementation (2026-12-21)

Julia 1.13.5 runs with one Julia thread per worker. The manifest pins the dependencies. Iceberg remains out of scope and exits with status 3.

## Local verification

| Check | Result |
|---|---|
| Faults, one worker | 3/3 checks passed with 20,001 accepted rows and 14 rejects |
| Regenerated fixture lake | 34/36 checks passed. The gzip header time changes the SHA-256 in the DQ report and state file. |
| 12 hours, eight workers | 68/68 checks against Python and DuckDB, 36/36 against the original Julia lake |
| DS on canonical gold | 32/32 checks passed |

The 12-hour run yielded 1,873,148 unique events, 512,322 repositories and 65,244 PR feature rows.
The S1–S5 scenarios and six known-answer checks last passed on the December 17 implementation.

## Implementation notes

- JSON.jl decodes events from slices of a reusable gzip buffer. JSONText preserves the raw payload. The reader rejects invalid UTF-8 before parsing. JSON.jl accepts lone escaped surrogates, which the previous parser rejected.
- JSON.lazy visits all sampled event keys and all pull-request keys for schema drift. Only PullRequestEvent rows decode PR fields, and only the fields used by silver are materialized. Other non-push events read just the action.
- CodecZlibNG streams the gzip input through zlib-ng in 128 KiB buffers.
- JSON.jl keeps actor, repo and org as raw text, and a second parse decodes only the ID and name fields.
- Rows for the bronze and silver tables have one concrete NamedTuple type per table, so appending a row allocates nothing beyond column growth.
- Input checksums use the OpenSSL.jl streaming SHA-256 API with a reusable 1 MiB buffer per file. Run `julia +1.13.5 --project=impl/julia --startup-file=no impl/julia/test/runtests.jl` for JSON projection and checksum regression tests.
- Hour tasks and silver reads use greedy scheduling. Gold consumes partitions in order so the earliest occurrence of an event ID wins. Counts use one dictionary keyed by nullable repository name.
- Parquet2 writes UTC microseconds with a custom logical type. It reads timestamps as millisecond-resolution DateTime values. Gold converts those milliseconds to microseconds using integer arithmetic. Sub-millisecond precision is lost on read.
- The writer pools repeated strings per row group. It leaves raw payloads, unique gold repository names and numeric columns plain. A full Bronze row group splits its payload column into 32 pages. Final flushes count once in write time.
- Parquet2 omits string extrema, dictionary page offsets and the embedded Arrow schema. The verifier checks logical outputs and does not detect these metadata differences. See PROTOCOL.md section 10.
- DS uses Statistics and single-threaded BLAS. The implementation retains average ranks, Newton iterations and the specified 50 Lloyd iterations with deterministic ties and empty clusters.

## Build and startup

Run `impl/julia/jldata build` with the benchmark toolchain. It instantiates the pinned project and precompiles JLData. For a local Julia 1.13.5 installation, use `julia +1.13.5 --project=impl/julia --startup-file=no -e 'using Pkg; Pkg.instantiate(); Pkg.precompile()'`.

PrecompileTools runs threaded ETL and DS on three synthetic hours in a temporary directory. It also exercises dictionary-encoded numeric and timestamp columns across multiple synthetic row groups. A fixed seed makes the inputs reproducible. The build reads no benchmark data. Subsequent processes import the cached package. Use the same depot for build and execution, and record whether the build cache was warm.
