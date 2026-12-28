# Output table schemas (dataset.toml): each function returns the empty columns of one table, in contract order.
# A NamedTuple of vectors is a Tables.jl column table, so it is written to Parquet as is. Every column is nullable,
# as in the other rows.
#
# Parquet2 dictionary-encodes exactly the columns that are PooledArrays. The frozen settings turn dictionary
# encoding on, and arrow-rs and pyarrow keep a column's dictionary until it outgrows 1 MiB, then fall back to plain.
# So string columns are pooled, except where that fallback always applies: the raw `payload` JSON (nearly unique per
# row) and `repo_activity.repo_name` (unique per row). Numeric columns stay plain: Parquet2 can only dictionary-encode
# them through a pool, and their zstd-compressed plain encoding is about as small.

nullable(::Type{T}) where {T} = Union{Missing, T}[]
pooled(::Type{T}) where {T} = PooledArray(Union{Missing, T}[])

bronze_columns() = (
    id = nullable(Int64),
    type = pooled(String),
    created_at = nullable(TsUs),
    actor_id = nullable(Int64),
    actor_login = pooled(String),
    repo_id = nullable(Int64),
    repo_name = pooled(String),
    org_login = pooled(String),
    public = nullable(Bool),
    payload = nullable(String),
)

silver_columns() = (
    id = nullable(Int64),
    type = pooled(String),
    created_at = nullable(TsUs),
    actor_login = pooled(String),
    repo_name = pooled(String),
    org_login = pooled(String),
    action = pooled(String),
)

pull_request_columns() = (
    id = nullable(Int64),
    created_at = nullable(TsUs),
    repo_name = pooled(String),
    action = pooled(String),
    number = nullable(Int64),
    merged = nullable(Bool),
    additions = nullable(Int64),
    deletions = nullable(Int64),
    changed_files = nullable(Int64),
    commits = nullable(Int64),
    comments = nullable(Int64),
    review_comments = nullable(Int64),
    pr_created_at = nullable(TsUs),
    pr_closed_at = nullable(TsUs),
    draft = nullable(Bool),
    author_association = pooled(String),
)

repo_activity_columns() = (
    repo_name = nullable(String),
    push = nullable(Int64),
    pr = nullable(Int64),
    issues = nullable(Int64),
    comment = nullable(Int64),
    watch = nullable(Int64),
    fork = nullable(Int64),
    total = nullable(Int64),
)

minute_rates_columns() = (
    minute = nullable(TsUs),
    events = nullable(Int64),
)

pr_features_columns() = (
    id = nullable(Int64),
    repo_name = pooled(String),
    merged = nullable(Bool),
    additions = nullable(Int64),
    deletions = nullable(Int64),
    changed_files = nullable(Int64),
    commits = nullable(Int64),
    comments = nullable(Int64),
    review_comments = nullable(Int64),
    hours_open = nullable(Float64),
    hour = nullable(Int32),
    repo_events = nullable(Int64),
    is_member = nullable(Bool),
    draft = nullable(Bool),
)

# Row types of the tables written per input event. An unannotated NamedTuple literal takes its type from the runtime
# value of each field, so a row with nullable fields would have no single concrete type and every push! would
# allocate and dispatch dynamically. `nothing` is written as NULL.
const Nullable{T} = Union{Nothing, T}

const BronzeRow = @NamedTuple begin
    id::Int64
    type::String
    created_at::Int64
    actor_id::Nullable{Int64}
    actor_login::Nullable{String}
    repo_id::Nullable{Int64}
    repo_name::Nullable{String}
    org_login::Nullable{String}
    public::Bool
    payload::String
end

const SilverRow = @NamedTuple begin
    id::Int64
    type::String
    created_at::Int64
    actor_login::Nullable{String}
    repo_name::Nullable{String}
    org_login::Nullable{String}
    action::Nullable{String}
end

const PullRequestRow = @NamedTuple begin
    id::Int64
    created_at::Int64
    repo_name::Nullable{String}
    action::Nullable{String}
    number::Nullable{Int64}
    merged::Nullable{Bool}
    additions::Nullable{Int64}
    deletions::Nullable{Int64}
    changed_files::Nullable{Int64}
    commits::Nullable{Int64}
    comments::Nullable{Int64}
    review_comments::Nullable{Int64}
    pr_created_at::Nullable{Int64}
    pr_closed_at::Nullable{Int64}
    draft::Nullable{Bool}
    author_association::Nullable{String}
end
