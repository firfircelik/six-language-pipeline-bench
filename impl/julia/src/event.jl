# JSON input boundary. JSON.jl parses a line into `RawEvent`, whose fields hold whatever JSON value the line has
# (GH Archive fields are not reliably typed, and the quarantine rules depend on the actual JSON type). `Event` then
# narrows that, in one place, to the concrete values the pipeline uses, with the same coercions as the Python
# reference (SEMANTICS.md section 2). Everything after `Event(raw)` is type stable.
#
# Objects are kept as raw JSON text (`JSONText`), which JSON.jl validates while skipping over it. A second parse of that
# text reads only the fields the pipeline uses, as the Rust row does for the payload, and only when needed. Bronze
# stores the payload text losslessly.

JSON.@defaults struct RawEvent
    id::Any = nothing
    type::Any = nothing
    created_at::Any = nothing
    actor::Union{Nothing, JSONText} = nothing
    repo::Union{Nothing, JSONText} = nothing
    org::Union{Nothing, JSONText} = nothing
    public::Any = nothing
    payload::Union{Nothing, JSONText} = nothing
end

# The used fields of the actor and org objects. The defaults stand in for absent keys, as in the Python reference.
JSON.@defaults struct RawAccount
    id::Any = 0
    login::Any = ""
end

JSON.@defaults struct RawRepo
    id::Any = 0
    name::Any = ""
end

JSON.@defaults struct RawAction
    action::Any = nothing
end

JSON.@defaults struct RawPayload
    action::Any = nothing
    number::Any = nothing
    pull_request::Union{Nothing, JSONText} = nothing
end

"""
    PullRequest

The `payload.pull_request` fields of a PullRequestEvent that go into silver/pull_requests. A field is `nothing` when
it is absent, null or of the wrong JSON type; `keys` are the object's keys, for the schema drift check.
"""
struct PullRequest
    keys::Vector{String}
    merged::Union{Nothing, Bool}
    additions::Union{Nothing, Int64}
    deletions::Union{Nothing, Int64}
    changed_files::Union{Nothing, Int64}
    commits::Union{Nothing, Int64}
    comments::Union{Nothing, Int64}
    review_comments::Union{Nothing, Int64}
    created_at::Union{Nothing, Int64}  # UTC microseconds
    closed_at::Union{Nothing, Int64}
    draft::Union{Nothing, Bool}
    author_association::Union{Nothing, String}
end

"""
    Event

One parsed input line, narrowed to concrete types. `nothing` becomes NULL in Parquet.
"""
struct Event
    id::Union{Nothing, Int64}  # nothing unless the id coerces to an integer (`id_of`)
    quarantine_id::Union{Nothing, String}  # the id as written to the quarantine file
    type::Union{Nothing, String}  # nothing unless a non-empty string
    created_at_truthy::Bool
    created_at::Int64  # UTC microseconds, NULL_TS when not a valid RFC 3339 string
    actor_id::Union{Nothing, Int64}
    actor_login::Union{Nothing, String}
    repo_id::Union{Nothing, Int64}
    repo_name::Union{Nothing, String}
    empty_actor_or_repo::Bool
    org_login::Union{Nothing, String}
    public::Bool
    payload::String  # bronze payload text: the raw JSON, or "{}" when the payload is falsy
    action::Union{Nothing, String}
    number::Union{Nothing, Int64}
    pull_request::Union{Nothing, PullRequest}  # only for PullRequestEvent
    top_keys::Vector{String}  # top-level keys, only for the sampled lines
end

# Python truthiness of a parsed JSON value. Numbers beyond Float64 range come back from JSON.jl as BigFloat; Python
# (and the old parser) read them as Float64, so 1e-400 is 0.0 and falsy.
truthy(::Nothing) = false
truthy(x::Bool) = x
truthy(x::Integer) = !iszero(x)
truthy(x::AbstractFloat) = !iszero(Float64(x))
truthy(x::AbstractString) = !isempty(x)
truthy(x::AbstractDict) = !isempty(x)
truthy(x::AbstractVector) = !isempty(x)

as_int(x) = x isa Int64 ? x : nothing  # wider integers become NULL, never a float (SEMANTICS.md section 1)
as_bool(x) = x isa Bool ? x : nothing
as_str(x) = x isa String ? x : nothing

# Decode the fields of `T` from a JSON object; any other value counts as an object without keys.
is_object(x::Union{Nothing, JSONText}) = x !== nothing && startswith(x.value, '{')
decode_object(::Type{T}, x::Union{Nothing, JSONText}) where {T} = is_object(x) ? JSON.parse(x.value, T) : T()

# id: str -> int(str), bool -> 0/1, int64, finite float with |x| < 9.2e18 truncated; anything else -> nothing
id_of(_) = nothing
id_of(x::String) = tryparse(Int64, strip(x))
id_of(x::Bool) = Int64(x)
id_of(x::Int64) = x
function id_of(x::AbstractFloat)
    f = Float64(x)
    return isfinite(f) && abs(f) < 9.2e18 ? trunc(Int64, f) : nothing
end

# the id as Python's quarantine writes it (str(id) for integers and strings, True/False for bools)
quarantine_id(_) = nothing
quarantine_id(x::String) = x
quarantine_id(x::Bool) = x ? "True" : "False"
quarantine_id(x::Integer) = string(x)

timestamp(x::String) = (us = to_us(x); us == NULL_TS ? nothing : us)
timestamp(_) = nothing

isjsonspace(b::UInt8) = b == UInt8(' ') || b == UInt8('\t') || b == UInt8('\n') || b == UInt8('\r')

# Python truthiness of a raw JSON value, from its text (JSON.jl has already validated it)
function json_truthy(t::String)
    c = first(t)
    if c == '{' || c == '['
        return !all(isjsonspace, view(codeunits(t), 2:(ncodeunits(t) - 1)))
    elseif c == '"'
        return t != "\"\""
    elseif c == 't'
        return true
    elseif c == 'f' || c == 'n'
        return false
    else
        return !iszero(parse(Float64, t))
    end
end

# Schema drift uses every PR key, but only the silver fields need decoded values.
const PR_FIELDS = Set(String(name) for name in fieldnames(PullRequest) if name != :keys)

function PullRequest(pr::Union{Nothing, JSONText})
    names = String[]
    fields = Dict{String, Any}()
    if pr !== nothing && startswith(pr.value, '{')
        foreach(JSON.lazy(pr.value)) do (key, value)
            push!(names, key)
            if key in PR_FIELDS
                fields[key] = JSON.parse(value)
            end
        end
    end
    field(key) = get(fields, key, nothing)
    return PullRequest(
        names,
        as_bool(field("merged")),
        as_int(field("additions")),
        as_int(field("deletions")),
        as_int(field("changed_files")),
        as_int(field("commits")),
        as_int(field("comments")),
        as_int(field("review_comments")),
        timestamp(field("created_at")),
        timestamp(field("closed_at")),
        as_bool(field("draft")),
        as_str(field("author_association")),
    )
end

function Event(raw::RawEvent, top_keys::Vector{String})
    type = raw.type isa String && !isempty(raw.type) ? raw.type : nothing
    actor = decode_object(RawAccount, raw.actor)
    repo = decode_object(RawRepo, raw.repo)
    empty_actor_or_repo = !truthy(actor.login) || !truthy(repo.name)
    raw_payload = raw.payload
    text = raw_payload === nothing ? "null" : raw_payload.value  # an absent payload is like a null one
    payload_truthy = json_truthy(text)
    payload_is_object = startswith(text, '{')
    # the payload fields are only used for the silver action (not for PushEvent) and for PullRequestEvent rows
    is_pr = type == "PullRequestEvent"
    payload = if payload_is_object && is_pr
        JSON.parse(text, RawPayload)
    elseif payload_is_object && type !== nothing && type != "PushEvent"
        RawPayload(JSON.parse(text, RawAction).action)
    else
        RawPayload()
    end
    return Event(
        id_of(raw.id),
        quarantine_id(raw.id),
        type,
        truthy(raw.created_at),
        raw.created_at isa String ? to_us(raw.created_at) : NULL_TS,
        as_int(actor.id),
        as_str(actor.login),
        as_int(repo.id),
        as_str(repo.name),
        empty_actor_or_repo,
        is_object(raw.org) ? as_str(decode_object(RawAccount, raw.org).login) : nothing,
        truthy(raw.public),
        payload_truthy ? text : "{}",
        payload_is_object && type != "PushEvent" ? as_str(payload.action) : nothing,
        payload_is_object ? as_int(payload.number) : nothing,
        is_pr ? PullRequest(payload.pull_request) : nothing,
        top_keys,
    )
end

# JSON.jl checks escape syntax but allows unpaired surrogates. Check the original
# escapes so this also covers keys and values skipped by the selective parser.
function valid_surrogate_pairs(line)
    i = findfirst(==(0x5c), line)
    while i !== nothing
        if line[i + 1] == UInt8('u') && line[i + 2] in (UInt8('d'), UInt8('D'))
            digit = line[i + 3] | 0x20  # lowercase A-F
            if UInt8('8') <= digit <= UInt8('b')  # D800-DBFF
                i += 6
                i + 5 <= lastindex(line) && line[i] == 0x5c && line[i + 1] == UInt8('u') &&
                    line[i + 2] in (UInt8('d'), UInt8('D')) &&
                    UInt8('c') <= (line[i + 3] | 0x20) <= UInt8('f') || return false
            elseif digit >= UInt8('c')  # DC00-DFFF without a high surrogate
                return false
            end
        end
        i = findnext(==(0x5c), line, i + 2)  # skip escaped backslashes
    end
    return true
end

"""
    parse_event(line, want_keys) -> Union{Nothing, Event}

Parse one NDJSON line. Returns `nothing` for a malformed line: invalid UTF-8, not valid JSON, or not an object.
With `want_keys`, the event also records the line's top-level keys.
"""
function parse_event(line::AbstractVector{UInt8}, want_keys::Bool)
    i = findfirst(!isjsonspace, line)
    (i !== nothing && line[i] == UInt8('{') && isvalid(String, line)) || return nothing
    raw = try
        JSON.parse(line, RawEvent)
    catch ex
        ex isa ArgumentError || rethrow()
        return nothing
    end
    valid_surrogate_pairs(line) || return nothing
    top_keys = String[]
    if want_keys
        foreach(JSON.lazy(line)) do (key, _)
            push!(top_keys, key)
        end
    end
    return Event(raw, top_keys)
end
