# Output table schemas (dataset.toml): each function returns the empty columns of one table, in contract order.
# A NamedTuple of vectors is a Tables.jl column table, so it is written to Parquet as is. Every column is nullable,
# as in the other rows.

nullable(::Type{T}) where {T} = Union{Missing, T}[]

bronze_columns() = (
    id = nullable(Int64),
    type = nullable(String),
    created_at = nullable(TsUs),
    actor_id = nullable(Int64),
    actor_login = nullable(String),
    repo_id = nullable(Int64),
    repo_name = nullable(String),
    org_login = nullable(String),
    public = nullable(Bool),
    payload = nullable(String),
)

silver_columns() = (
    id = nullable(Int64),
    type = nullable(String),
    created_at = nullable(TsUs),
    actor_login = nullable(String),
    repo_name = nullable(String),
    org_login = nullable(String),
    action = nullable(String),
)

pull_request_columns() = (
    id = nullable(Int64),
    created_at = nullable(TsUs),
    repo_name = nullable(String),
    action = nullable(String),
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
    author_association = nullable(String),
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
    repo_name = nullable(String),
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
