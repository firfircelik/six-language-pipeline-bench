# The per-hour task collects counts. The ordered commit fills in the schema
# differences and checks once the first nonempty PR schema is known.
Base.@kwdef mutable struct DQReport
    file::String
    key::String
    sha256::String
    bytes::Int
    lines_in::Int
    rows_ok::Int
    dup_in_file::Int
    quarantined::Dict{String, Int}
    empty_actor_or_repo::Int
    org_null::Int
    pr_events::Int
    pr_closed::Int
    pr_closed_missing_features::Int
    type_counts::Dict{String, Int}
    top_level_keys_sampled::Vector{String}
    pull_request_keys::Vector{String}
    seconds::Float64
    pr_keys_added_vs_baseline::Vector{String} = String[]
    pr_keys_removed_vs_baseline::Vector{String} = String[]
    checks::Dict{String, Bool} = Dict{String, Bool}()
    pr_ok::Bool = false
end

struct HourResult
    report::DQReport
    start_us::Int64
    read_gunzip_s::Float64
    parse_s::Float64
    transform_validate_s::Float64
    write_parquet_s::Float64
end

# Gold reads only this field from each committed report.
JSON.@defaults struct PRStatus
    pr_ok::Bool = false
end

JSON.@defaults struct LoadedFile
    sha256::String
    rows_ok::Int
    pr_ok::Bool
    key::String = ""
    loaded_at::String = ""
end

mutable struct LakeState
    watermark::String
    loaded::Dict{String, LoadedFile}
    pr_schema_baseline::Vector{String}
end

LakeState() = LakeState("", Dict{String, LoadedFile}(), String[])

function check_hour!(rep::DQReport, baseline::Vector{String})
    cur = rep.pull_request_keys
    isempty(baseline) && append!(baseline, cur)
    rep.pr_keys_added_vs_baseline = sort!(setdiff(cur, baseline))
    rep.pr_keys_removed_vs_baseline = sort!(setdiff(baseline, cur))
    rep.pr_ok = rep.pr_closed == 0 || rep.pr_closed_missing_features <= 0.05 * rep.pr_closed
    rep.checks["quarantine_rate_le_1pct"] = sum(values(rep.quarantined)) <= 0.01 * rep.lines_in
    rep.checks["empty_actor_repo_le_0.1pct"] = rep.empty_actor_or_repo <= 0.001 * rep.rows_ok
    rep.checks["closed_pr_features_present_ge_95pct"] = rep.pr_ok
    rep.checks["pr_schema_no_removed_keys"] = isempty(rep.pr_keys_removed_vs_baseline)
    return nothing
end
