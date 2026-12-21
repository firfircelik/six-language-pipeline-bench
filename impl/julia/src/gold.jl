# Gold tables rebuilt from ALL silver partitions (dedupe by id across hours: earliest partition wins, then file order).
const BRONZE = ["id" => :i64, "type" => :str, "created_at" => :ts, "actor_id" => :i64, "actor_login" => :str, "repo_id" => :i64, "repo_name" => :str, "org_login" => :str, "public" => :bool, "payload" => :str]
const SILVER = ["id" => :i64, "type" => :str, "created_at" => :ts, "actor_login" => :str, "repo_name" => :str, "org_login" => :str, "action" => :str]

const PR = [
    "id" => :i64, "created_at" => :ts, "repo_name" => :str, "action" => :str, "number" => :i64, "merged" => :bool, "additions" => :i64, "deletions" => :i64, "changed_files" => :i64,
    "commits" => :i64, "comments" => :i64, "review_comments" => :i64, "pr_created_at" => :ts, "pr_closed_at" => :ts, "draft" => :bool, "author_association" => :str,
]

type_code(t) = t == "PushEvent" ? 1 : t == "PullRequestEvent" ? 2 : t == "IssuesEvent" ? 3 : t == "IssueCommentEvent" ? 4 : t == "WatchEvent" ? 5 : t == "ForkEvent" ? 6 : 7
tsval(x) = x isa TsUs ? x.us : x isa DateTime ? round(Int64, Dates.datetime2unix(x) * 1_000_000) : x

struct FileData
    id::Vector{Int64}
    ts::Vector{Int64}
    ty::Vector{Int8}
    rl::Vector{Int}
    dict::Vector{String}
end

function read_events(f::String)
    c = read_cols(f, ["id", "type", "repo_name", "created_at"])
    n = length(c["id"])
    id = Vector{Int64}(undef, n)
    ts = Vector{Int64}(undef, n)
    ty = Vector{Int8}(undef, n)
    rl = Vector{Int}(undef, n)
    dict = String[]
    idx = Dict{String, Int}()
    for i in 1:n
        id[i] = c["id"][i]
        ty[i] = type_code(c["type"][i])
        ts[i] = tsval(c["created_at"][i])
        rn = c["repo_name"][i]
        if ismissing(rn)
            rl[i] = -1
        else
            k = get(idx, rn, 0)
            if k == 0
                push!(dict, rn)
                k = length(dict)
                idx[rn] = k
            end
            rl[i] = k
        end
    end
    return FileData(id, ts, ty, rl, dict)
end

struct PrRow
    id::Int64
    repo::Union{String, Missing}
    merged::Bool
    ints::Vector{Int64}
    hours::Float64
    hour::Int
    member::Bool
    draft::Bool
end

function read_pr(f::String)
    names = ["id", "created_at", "repo_name", "action", "merged", "additions", "deletions", "changed_files", "commits", "comments", "review_comments", "pr_created_at", "pr_closed_at", "draft", "author_association"]
    c = read_cols(f, names)
    out = PrRow[]
    for i in 1:length(c["id"])
        act = c["action"][i]
        mg = c["merged"][i]
        pc = c["pr_created_at"][i]
        pcl = c["pr_closed_at"][i]
        (act === "closed" && !ismissing(mg) && !ismissing(pc) && !ismissing(pcl)) || continue
        x = Vector{Int64}(undef, 6)
        skip = false
        for (j, nm) in enumerate(["additions", "deletions", "changed_files", "commits", "comments", "review_comments"])
            v = c[nm][i]
            if ismissing(v)
                skip = true
                break
            end
            x[j] = v
        end
        skip && continue
        aa = c["author_association"][i]
        dr = c["draft"][i]
        ca = tsval(c["created_at"][i])
        hour = Int(mod(fld(ca, 3_600_000_000), 24))
        push!(
            out, PrRow(
                c["id"][i], c["repo_name"][i], mg, x, (tsval(pcl) - tsval(pc)) / 3.6e9, hour,
                aa === "OWNER" || aa === "MEMBER" || aa === "COLLABORATOR", dr === true
            )
        )
    end
    return out
end

function pmap_(f, xs, workers)
    n = length(xs)
    out = Vector{Any}(undef, n)
    if workers <= 1 || n <= 1
        for i in 1:n
            out[i] = f(xs[i])
        end
    else
        Threads.@threads :static for i in 1:n
            out[i] = f(xs[i])
        end
    end
    return out
end

function build_gold(lake::String, workers::Int)
    parts = partitions(joinpath(lake, "silver/events"))
    data = pmap_(p -> read_events(p[2]), parts, workers)
    seen = Set{Int64}()
    names = Dict{String, Int}()
    name_list = Union{String, Nothing}[nothing]   # index 1 = NULL repo_name
    cnt = zeros(Int64, 7, 1024)
    n_names = 1
    minute = Dict{Int64, Int64}()
    events_in = 0
    dedup = 0
    for fi in 1:length(data)
        d = data[fi]
        map_ = fill(-1, length(d.dict))
        for i in eachindex(d.id)
            events_in += 1
            d.id[i] in seen && continue
            push!(seen, d.id[i])
            dedup += 1
            gi = 0
            if d.rl[i] < 0
                gi = 1
            else
                gi = map_[d.rl[i]]
                if gi < 0
                    nm = d.dict[d.rl[i]]
                    k = get(names, nm, 0)
                    if k == 0
                        n_names += 1
                        k = n_names
                        names[nm] = k
                        push!(name_list, nm)
                        k > size(cnt, 2) && (cnt = hcat(cnt, zeros(Int64, 7, size(cnt, 2))))
                    end
                    gi = k
                    map_[d.rl[i]] = gi
                end
            end
            t = d.ty[i]
            t < 7 && (cnt[t, gi] += 1)
            cnt[7, gi] += 1
            ts = d.ts[i]
            m = ts - mod(ts, 60_000_000)
            minute[m] = get(minute, m, 0) + 1
        end
        data[fi] = nothing
    end
    mkpath(joinpath(lake, "gold"))
    ord = collect(1:n_names)
    sort!(ord, lt = (a, b) -> a == 1 ? (b == 1 ? false : true) : b == 1 ? false : name_list[a] < name_list[b])
    emitted = 0
    w = Sink(joinpath(lake, "gold/repo_activity.parquet"), ["repo_name" => :str, "push" => :i64, "pr" => :i64, "issues" => :i64, "comment" => :i64, "watch" => :i64, "fork" => :i64, "total" => :i64])
    for gi in ord
        (gi == 1 && cnt[7, 1] == 0) && continue
        emitted += 1
        put!(w, (name_list[gi], cnt[1, gi], cnt[2, gi], cnt[3, gi], cnt[4, gi], cnt[5, gi], cnt[6, gi], cnt[7, gi]))
    end
    close_sink!(w)
    mk = sort!(collect(keys(minute)))
    w = Sink(joinpath(lake, "gold/minute_rates.parquet"), ["minute" => :ts, "events" => :i64])
    for m in mk
        put!(w, (m, minute[m]))
    end
    close_sink!(w)
    pj = Tuple{String, String}[]
    for p in partitions(joinpath(lake, "silver/pull_requests"))
        dq = JSON.parsefile(joinpath(lake, "_dq", p[1], "dq.json"))
        get(dq, "pr_ok", false) === true && push!(pj, p)
    end
    pseen = Set{Int64}()
    rows = PrRow[]
    for l in pmap_(p -> read_pr(p[2]), pj, workers), r in l
        r.id in pseen && continue
        push!(pseen, r.id)
        push!(rows, r)
    end
    sort!(rows, by = r -> r.id)
    w = Sink(
        joinpath(lake, "gold/pr_features.parquet"), [
            "id" => :i64, "repo_name" => :str, "merged" => :bool, "additions" => :i64, "deletions" => :i64, "changed_files" => :i64,
            "commits" => :i64, "comments" => :i64, "review_comments" => :i64, "hours_open" => :f64, "hour" => :i32, "repo_events" => :i64, "is_member" => :bool, "draft" => :bool,
        ]
    )
    for r in rows
        gi = r.repo === missing ? 1 : get(names, r.repo, -1)
        put!(w, (r.id, r.repo, r.merged, r.ints[1], r.ints[2], r.ints[3], r.ints[4], r.ints[5], r.ints[6], r.hours, r.hour, gi < 0 ? 0 : cnt[7, gi], r.member, r.draft))
    end
    close_sink!(w)
    return Dict{String, Any}("events_in" => events_in, "events_deduped" => dedup, "repos" => emitted, "pr_features" => length(rows))
end
