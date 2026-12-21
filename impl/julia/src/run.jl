function fsync_path(p)
    try
        open(p, "r") do f
            ccall(:fsync, Cint, (Cint,), fd(f))
        end
    catch
    end
    return nothing
end

function write_json_atomic(p, v)
    mkpath(dirname(p))
    tmp = p * ".tmp"
    open(tmp, "w") do f
        write(f, JSON.json(v, 2))
    end
    return mv(tmp, p; force = true)
end

strset(x) = x === nothing ? Set{String}() : Set{String}(String.(x))

function commit(reps, st, lake)
    failed = String[]
    for (rep, start_us) in reps
        cur = strset(rep["pull_request_keys"])
        if isempty(strset(get(st, "pr_schema_baseline", nothing))) && !isempty(cur)
            st["pr_schema_baseline"] = sort!(collect(cur))
        end
        bas = strset(get(st, "pr_schema_baseline", nothing))
        added = sort!(collect(setdiff(cur, bas)))
        removed = sort!(collect(setdiff(bas, cur)))
        rep["pr_keys_added_vs_baseline"] = added
        rep["pr_keys_removed_vs_baseline"] = removed
        q = sum(values(rep["quarantined"]); init = 0)
        lines_in = rep["lines_in"]
        rows_ok = rep["rows_ok"]
        pr_closed = rep["pr_closed"]
        checks = Dict{String, Any}(
            "quarantine_rate_le_1pct" => q <= 0.01 * lines_in,
            "empty_actor_repo_le_0.1pct" => rep["empty_actor_or_repo"] <= 0.001 * rows_ok,
            "closed_pr_features_present_ge_95pct" => pr_closed == 0 || rep["pr_closed_missing_features"] <= 0.05 * pr_closed,
            "pr_schema_no_removed_keys" => isempty(removed)
        )
        pr_ok = checks["closed_pr_features_present_ge_95pct"]
        rep["checks"] = checks
        rep["pr_ok"] = pr_ok
        key = rep["key"]
        pr_ok || push!(failed, key)
        write_json_atomic(joinpath(lake, "_dq", key, "dq.json"), rep)
        st["loaded"][rep["file"]] = Dict{String, Any}(
            "sha256" => rep["sha256"], "key" => key, "rows_ok" => rep["rows_ok"], "pr_ok" => pr_ok,
            "loaded_at" => Dates.format(Dates.now(Dates.UTC), "yyyy-mm-ddTHH:MM:SS") * "Z"
        )
        e = fmt_us(start_us + HOUR_US)
        e > st["watermark"] && (st["watermark"] = e)
        write_json_atomic(joinpath(lake, "_state.json"), st)
    end
    return failed
end

function fsync_tree(root, since)
    for (dir, _, files) in walkdir(root)
        fsync_path(dir)
        for f in files
            p = joinpath(dir, f)
            mtime(p) >= since && fsync_path(p)
        end
    end
    return
end

function run_etl(raw::String, lake::String, workers::Int, force::Bool)
    t0 = time()
    since = time() - 1
    mkpath(lake)
    sp = joinpath(lake, "_state.json")
    st = isfile(sp) ? JSON.parsefile(sp) : Dict{String, Any}("watermark" => "", "loaded" => Dict{String, Any}(), "pr_schema_baseline" => Any[])
    files = sort!([joinpath(raw, f) for f in readdir(raw) if endswith(f, ".json.gz")])
    todo = String[]
    skipped = 0
    loaded = st["loaded"]
    for f in files
        parse_name(f) === nothing && error("bad input name $f")
        ent = get(loaded, basename(f), nothing)
        if ent !== nothing && !force && sha256_file(f) == get(ent, "sha256", nothing)
            skipped += 1
            continue
        end
        push!(todo, f)
    end
    sort!(todo, by = f -> parse_name(f)[1:2])
    reps = Vector{Any}(undef, length(todo))
    if workers <= 1 || length(todo) <= 1
        for i in eachindex(todo)
            reps[i] = process_hour(todo[i], lake)
        end
    else
        Threads.@threads :static for i in eachindex(todo)
            reps[i] = process_hour(todo[i], lake)
        end
    end
    t1 = time() - t0
    rows_ok = sum((r[1]["rows_ok"] for r in reps); init = 0)
    quarantined = sum((sum(values(r[1]["quarantined"]); init = 0) for r in reps); init = 0)
    stg = zeros(4)
    for r in reps
        a = pop!(r[1], "_stages", nothing)
        a !== nothing && (stg .+= a)
    end
    failed = isempty(reps) ? String[] : commit(reps, st, lake)
    gold = isempty(reps) ? Dict{String, Any}() : build_gold(lake, workers)
    fsync_tree(lake, since)
    return Dict{String, Any}(
        "stage" => "etl", "ok" => true, "lang" => "julia", "workers" => workers, "files_seen" => length(todo) + skipped, "files_loaded" => length(todo),
        "files_skipped" => skipped, "rows_ok" => rows_ok, "quarantined" => quarantined, "dq_failed_hours" => failed, "gold" => gold, "hours_s" => t1, "total_s" => time() - t0,
        "json_parser" => "native-julia-parser",
        "stage_times" => Dict(
            "read_gunzip_s" => round(stg[1], digits = 6), "parse_s" => round(stg[2], digits = 6), "transform_validate_s" => round(stg[3], digits = 6),
            "write_parquet_s" => round(stg[4], digits = 6), "gold_s" => round(time() - t0 - t1, digits = 6), "hours_wall_s" => round(t1, digits = 6),
            "note" => "read/parse/transform/write are sums over hour tasks (overlap in wall time); gold_s includes commit, gold and fsync"
        )
    )
end
