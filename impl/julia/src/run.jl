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

function commit(reps::Vector{HourResult}, st::LakeState, lake::String)
    failed = String[]
    for hour in reps
        rep = hour.report
        check_hour!(rep, st.pr_schema_baseline)
        rep.pr_ok || push!(failed, rep.key)
        write_json_atomic(joinpath(lake, "_dq", rep.key, "dq.json"), rep)
        loaded_at = Dates.format(Dates.now(Dates.UTC), "yyyy-mm-ddTHH:MM:SS") * "Z"
        st.loaded[rep.file] = LoadedFile(rep.sha256, rep.rows_ok, rep.pr_ok, rep.key, loaded_at)
        st.watermark = max(st.watermark, fmt_us(hour.start_us + HOUR_US))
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
    st = isfile(sp) ? JSON.parsefile(sp, LakeState) : LakeState()
    files = sort!([joinpath(raw, f) for f in readdir(raw) if endswith(f, ".json.gz")])
    todo = String[]
    skipped = 0
    for f in files
        parse_name(f) === nothing && error("bad input name $f")
        ent = get(st.loaded, basename(f), nothing)
        if ent !== nothing && !force && sha256_file(f) == ent.sha256
            skipped += 1
            continue
        end
        push!(todo, f)
    end
    sort!(todo, by = f -> parse_name(f)[1:2])
    reps = Vector{HourResult}(undef, length(todo))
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
    rows_ok = sum(h -> h.report.rows_ok, reps; init = 0)
    quarantined = sum(h -> sum(values(h.report.quarantined)), reps; init = 0)
    failed = commit(reps, st, lake)
    gold = isempty(reps) ? Dict{String, Int}() : build_gold(lake, workers)
    fsync_tree(lake, since)
    total_s = time() - t0
    stage_times = (
        read_gunzip_s = round(sum(h -> h.read_gunzip_s, reps; init = 0.0), digits = 6),
        parse_s = round(sum(h -> h.parse_s, reps; init = 0.0), digits = 6),
        transform_validate_s = round(sum(h -> h.transform_validate_s, reps; init = 0.0), digits = 6),
        write_parquet_s = round(sum(h -> h.write_parquet_s, reps; init = 0.0), digits = 6),
        gold_s = round(total_s - t1, digits = 6), hours_wall_s = round(t1, digits = 6),
        note = "read/parse/transform/write are sums over hour tasks (overlap in wall time); gold_s includes commit, gold and fsync",
    )
    return (;
        stage = "etl", ok = true, lang = "julia", workers, files_seen = length(files), files_loaded = length(todo),
        files_skipped = skipped, rows_ok, quarantined, dq_failed_hours = failed, gold, hours_s = t1, total_s,
        json_parser = "JSON.jl", stage_times,
    )
end
