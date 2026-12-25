using PrecompileTools: PrecompileTools, @setup_workload, @compile_workload
using Random: Xoshiro

# A small synthetic lake exercises the actual Parquet schemas and both solvers.
# Vary the hour and PR fields for a full-rank design, and the minute counts for MAD.
function workload_inputs(dir)
    raw = mkdir(joinpath(dir, "raw"))
    rng = Xoshiro(42)
    for hour in 0:2
        io = IOBuffer()
        for i in 1:120
            id = hour * 120 + i
            minute = i <= 20 ? 0 : i <= 60 ? 1 : 2
            timestamp = "2025-01-01T0$(hour):0$(minute):00Z"
            pr = (;
                created_at = "2024-12-31T23:00:00Z", closed_at = timestamp,
                additions = rand(rng, 1:50), deletions = rand(rng, 1:50),
                changed_files = rand(rng, 1:10), commits = rand(rng, 1:10),
                comments = rand(rng, 0:10), review_comments = rand(rng, 0:10),
                merged = rand(rng, Bool), draft = rand(rng, Bool),
                author_association = rand(rng, Bool) ? "MEMBER" : "NONE",
            )
            event = (;
                id, type = "PullRequestEvent", created_at = timestamp,
                repo = (name = "org/$(rand(rng, 1:8))",),
                payload = (action = "closed", pull_request = pr),
            )
            println(io, JSON.json(event))
        end
        println(io, JSON.json((id = 1000 + hour, type = "PushEvent", created_at = "2025-01-01T0$(hour):00:00Z")))
        println(io, JSON.json((id = 2000 + hour, type = "IssuesEvent", created_at = "2025-01-01T0$(hour):00:00Z", payload = (action = "opened",))))
        println(io, "{}")
        write(joinpath(raw, "2025-01-01-$hour.json.gz"), transcode(CodecZlibNG.GzipCompressor, take!(io)))
    end
    init = joinpath(dir, "centers.csv")
    write(init, join(("$x,0,0,0,0,0" for x in -2:2), "\n"))
    return raw, init
end

# Canonical DS inputs also use dictionary-encoded numbers and timestamps,
# and span multiple row groups. Exercise those readers without benchmark data.
function workload_columns(path)
    group = (;
        count = PooledArray(Union{Missing, Int64}[1, 2]),
        hour = PooledArray(Union{Missing, Int32}[1, 2]),
        elapsed = PooledArray(Union{Missing, Float64}[1, 2]),
        minute = PooledArray(Union{Missing, TsUs}[TsUs(0), TsUs(60000000)]),
        name = Union{Missing, String}["a", "b"],
    )
    open(path, "w") do io
        Parquet2.writeiterable!(Parquet2.FileWriter(io, path; compression_codec = :zstd), (group, group))
    end
    return with_dataset(path) do ds
        column(ds, "count", Int64)
        column(ds, "count", Float64)
        column(ds, "hour", Float64)
        column(ds, "elapsed", Float64)
        column(ds, "minute", DateTime)
        column(ds, "name", RepoName)
    end
end

@setup_workload begin
    mktempdir() do dir
        raw, init = workload_inputs(dir)
        lake = joinpath(dir, "lake")
        out = joinpath(dir, "out")
        @compile_workload begin
            precompile(main, (Vector{String},))
            JSON.json(run_etl(raw, lake, 2, false))
            workload_columns(joinpath(dir, "columns.parquet"))
            JSON.json(run_ds(lake, out, init))
        end
    end
end
