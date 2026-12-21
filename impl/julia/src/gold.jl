# Gold tables rebuilt from ALL silver partitions (dedupe by id across hours: earliest partition wins, then file order).
type_code(t) = t == "PushEvent" ? 1 : t == "PullRequestEvent" ? 2 : t == "IssuesEvent" ? 3 : t == "IssueCommentEvent" ? 4 : t == "WatchEvent" ? 5 : t == "ForkEvent" ? 6 : 7
# Parquet2 decodes timestamps as DateTime. Convert its milliseconds without floating point.
tsval(t::DateTime) = div(t - DateTime(1970), Dates.Millisecond(1)) * 1000

const RepoName = Union{Missing, String}

function column(ds, name, ::Type{T}) where {T}
    return collect(T, Parquet2.load(ds, name))::Vector{T}
end

struct FileData
    id::Vector{Int64}
    created_at::Vector{DateTime}
    type::Vector{String}
    repo::Vector{RepoName}
end

function read_events(path::String)
    ds = Parquet2.Dataset(path)
    try
        return FileData(
            column(ds, "id", Int64), column(ds, "created_at", DateTime),
            column(ds, "type", String), column(ds, "repo_name", RepoName)
        )
    finally
        close(ds)
    end
end

struct PrRow
    id::Int64
    repo::RepoName
    merged::Bool
    ints::NTuple{6, Int64}
    hours::Float64
    hour::Int
    member::Bool
    draft::Bool
end

const PR_COUNTS = ("additions", "deletions", "changed_files", "commits", "comments", "review_comments")

function read_pr(path::String)
    ds = Parquet2.Dataset(path)
    try
        ids = column(ds, "id", Int64)
        created = column(ds, "created_at", DateTime)
        repos = column(ds, "repo_name", RepoName)
        actions = column(ds, "action", Union{Missing, String})
        merged = column(ds, "merged", Union{Missing, Bool})
        opened = column(ds, "pr_created_at", Union{Missing, DateTime})
        closed = column(ds, "pr_closed_at", Union{Missing, DateTime})
        draft = column(ds, "draft", Union{Missing, Bool})
        authors = column(ds, "author_association", Union{Missing, String})
        counts = map(name -> column(ds, name, Union{Missing, Int64}), PR_COUNTS)
        out = PrRow[]
        for i in eachindex(ids)
            actions[i] === "closed" || continue
            mg, pc, pcl = merged[i], opened[i], closed[i]
            (ismissing(mg) || ismissing(pc) || ismissing(pcl)) && continue
            x = map(c -> c[i], counts)
            any(ismissing, x) && continue
            aa = authors[i]
            member = aa === "OWNER" || aa === "MEMBER" || aa === "COLLABORATOR"
            hours = (tsval(pcl) - tsval(pc)) / 3.6e9
            push!(out, PrRow(ids[i], repos[i], mg, x, hours, Dates.hour(created[i]), member, draft[i] === true))
        end
        return out
    finally
        close(ds)
    end
end

function build_gold(lake::String, workers::Int)
    parts = partitions(joinpath(lake, "silver/events"))
    data = ordered_map(p -> read_events(p[2]), FileData, parts, workers)
    seen = Set{Int64}()
    repos = Dict{RepoName, Vector{Int64}}()
    minute = Dict{Int64, Int64}()
    events_in = 0
    for d in data
        events_in += length(d.id)
        for i in eachindex(d.id)
            in!(d.id[i], seen) && continue
            counts = get!(repos, d.repo[i]) do
                zeros(Int64, 7)
            end
            t = type_code(d.type[i])
            t < 7 && (counts[t] += 1)
            counts[7] += 1
            ts = tsval(d.created_at[i])
            m = ts - mod(ts, 60_000_000)
            minute[m] = get(minute, m, 0) + 1
        end
    end
    mkpath(joinpath(lake, "gold"))
    w = ParquetSink(joinpath(lake, "gold/repo_activity.parquet"), repo_activity_columns())
    # Null sorts first, distinct from an empty repo name.
    for name in sort!(collect(keys(repos)), by = x -> (!ismissing(x), coalesce(x, "")))
        cnt = repos[name]
        push!(
            w, (
                repo_name = name,
                push = cnt[1],
                pr = cnt[2],
                issues = cnt[3],
                comment = cnt[4],
                watch = cnt[5],
                fork = cnt[6],
                total = cnt[7],
            )
        )
    end
    close(w)
    mk = sort!(collect(keys(minute)))
    w = ParquetSink(joinpath(lake, "gold/minute_rates.parquet"), minute_rates_columns())
    for m in mk
        push!(w, (minute = m, events = minute[m]))
    end
    close(w)
    pj = Tuple{String, String}[]
    for p in partitions(joinpath(lake, "silver/pull_requests"))
        dq = JSON.parsefile(joinpath(lake, "_dq", p[1], "dq.json"), PRStatus)
        dq.pr_ok && push!(pj, p)
    end
    pseen = Set{Int64}()
    rows = PrRow[]
    for l in ordered_map(p -> read_pr(p[2]), Vector{PrRow}, pj, workers), r in l
        in!(r.id, pseen) && continue
        push!(rows, r)
    end
    sort!(rows, by = r -> r.id)
    w = ParquetSink(joinpath(lake, "gold/pr_features.parquet"), pr_features_columns())
    for r in rows
        counts = get(repos, r.repo, nothing)
        push!(
            w, (
                id = r.id,
                repo_name = r.repo,
                merged = r.merged,
                additions = r.ints[1],
                deletions = r.ints[2],
                changed_files = r.ints[3],
                commits = r.ints[4],
                comments = r.ints[5],
                review_comments = r.ints[6],
                hours_open = r.hours,
                hour = r.hour,
                repo_events = isnothing(counts) ? 0 : counts[7],
                is_member = r.member,
                draft = r.draft,
            )
        )
    end
    close(w)
    return Dict("events_in" => events_in, "events_deduped" => length(seen), "repos" => length(repos), "pr_features" => length(rows))
end
