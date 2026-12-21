const TOPKEY_SAMPLE = 2000
const HOUR_US = 3_600_000_000
const NULL_TS = typemin(Int64)
const NAME_RE = r"^(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$"

# ---------- helpers ----------
function valid_utf8(b::Vector{UInt8}, s::Int, e::Int)
    i = s
    @inbounds while i <= e
        c0 = b[i]
        if c0 < 0x80
            i += 1
            continue
        end
        if 0xc2 <= c0 <= 0xdf
            (i + 1 <= e && (b[i + 1] & 0xc0) == 0x80) || return false
            i += 2
        elseif 0xe0 <= c0 <= 0xef
            i + 2 <= e || return false
            c1 = b[i + 1]
            c2 = b[i + 2]
            ((c1 & 0xc0) == 0x80 && (c2 & 0xc0) == 0x80) || return false
            (c0 == 0xe0 && c1 < 0xa0) && return false
            (c0 == 0xed && c1 >= 0xa0) && return false
            i += 3
        elseif 0xf0 <= c0 <= 0xf4
            i + 3 <= e || return false
            c1 = b[i + 1]
            c2 = b[i + 2]
            c3 = b[i + 3]
            ((c1 & 0xc0) == 0x80 && (c2 & 0xc0) == 0x80 && (c3 & 0xc0) == 0x80) || return false
            (c0 == 0xf0 && c1 < 0x90) && return false
            (c0 == 0xf4 && c1 >= 0x90) && return false
            i += 4
        else
            return false
        end
    end
    return true
end

function dig(s::AbstractString, at::Int, len::Int)  # 1-based at
    v = 0
    for i in 0:(len - 1)
        c = s[at + i]
        ('0' <= c <= '9') || return -1
        v = v * 10 + (c - '0')
    end
    return v
end

isleap_(y) = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0

function days_from_civil(y::Int, m::Int, d::Int)
    y -= m <= 2 ? 1 : 0
    era = fld(y, 400)
    yoe = y - era * 400
    doy = div(153 * (m + (m > 2 ? -3 : 9)) + 2, 5) + d - 1
    doe = yoe * 365 + div(yoe, 4) - div(yoe, 100) + doy
    return era * 146097 + doe - 719468
end

"RFC 3339 with offset -> UTC microseconds, NULL_TS when not parseable"
function to_us(s::AbstractString)
    n = length(s)
    n < 20 && return NULL_TS
    y = dig(s, 1, 4)
    mo = dig(s, 6, 2)
    d = dig(s, 9, 2)
    h = dig(s, 12, 2)
    mi = dig(s, 15, 2)
    se = dig(s, 18, 2)
    (y < 0 || mo < 0 || d < 0 || h < 0 || mi < 0 || se < 0) && return NULL_TS
    tc = s[11]
    (tc == 'T' || tc == 't' || tc == ' ') || return NULL_TS
    (1 <= mo <= 12 && d >= 1 && h <= 23 && mi <= 59 && se <= 59) || return NULL_TS
    dim = mo == 2 ? (isleap_(y) ? 29 : 28) : ((mo == 4 || mo == 6 || mo == 9 || mo == 11) ? 30 : 31)
    d > dim && return NULL_TS
    p = 20
    frac = 0
    if s[p] == '.'
        q = p + 1
        k = 0
        while q <= n && '0' <= s[q] <= '9'
            k < 6 && (frac = frac * 10 + (s[q] - '0'))
            k += 1
            q += 1
        end
        k == 0 && return NULL_TS
        for _ in min(k, 6):5
            frac *= 10
        end
        p = q
    end
    p > n && return NULL_TS
    z = s[p]
    if (z == 'Z' || z == 'z') && p == n
        off = 0
    elseif (z == '+' || z == '-') && p + 5 == n && s[p + 3] == ':'
        oh = dig(s, p + 1, 2)
        om = dig(s, p + 4, 2)
        (oh < 0 || om < 0 || oh > 23 || om > 59) && return NULL_TS
        off = (z == '-' ? -1 : 1) * (oh * 3600 + om * 60)
    else
        return NULL_TS
    end
    return ((days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + se - off) * 1_000_000) + frac
end

fmt_us(us::Integer) = Dates.format(Dates.unix2datetime(fld(us, 1_000_000)), "yyyy-mm-ddTHH:MM:SS") * "Z"

truthy(v) = v === nothing ? false : v isa Bool ? v : v isa AbstractString ? !isempty(v) : v isa Int64 ? v != 0 :
    v isa JBig ? !(v.s == "0" || v.s == "-0") : v isa Float64 ? v != 0.0 : v isa JObj ? !isempty(v.d) : v isa JArr ? !isempty(v.v) : true

as_int(v) = v isa Int64 ? v : nothing
as_bool(v) = v isa Bool ? v : nothing
as_str(v) = v isa String ? v : nothing

function get_str(m, k, dflt)
    (m isa JObj && haskey(m.d, k)) || return dflt
    return as_str(m.d[k])
end

function get_i64(m, k, dflt)
    (m isa JObj && haskey(m.d, k)) || return dflt
    return as_int(m.d[k])
end

function quote_json(s::AbstractString)
    io = IOBuffer()
    write(io, '"')
    for c in s
        if c == '"'
            write(io, "\\\"")
        elseif c == '\\'
            write(io, "\\\\")
        elseif c == '\n'
            write(io, "\\n")
        elseif c == '\r'
            write(io, "\\r")
        elseif c == '\t'
            write(io, "\\t")
        elseif c < '\x20'
            write(io, "\\u" * string(UInt32(c), base = 16, pad = 4))
        else
            write(io, c)
        end
    end
    write(io, '"')
    return String(take!(io))
end

# ---------- event ----------
mutable struct Ev
    id::Any
    type::Any
    created_at::Any
    actor::Any
    repo::Any
    org::Any
    pub::Any
    has_payload::Bool
    p_falsy::Bool
    p_obj::Bool
    p_raw::String
    p_action::Any
    p_number::Any
    pr_keys::Vector{String}
    pr::Vector{Any}
    keys::Vector{String}
    Ev() = new(nothing, nothing, nothing, nothing, nothing, nothing, nothing, false, true, false, "", nothing, nothing, String[], Any[nothing for _ in 1:11], String[])
end

function pr_slot(k::String)
    return k == "merged" ? 1 : k == "additions" ? 2 : k == "deletions" ? 3 : k == "changed_files" ? 4 : k == "commits" ? 5 : k == "comments" ? 6 :
        k == "review_comments" ? 7 : k == "created_at" ? 8 : k == "closed_at" ? 9 : k == "draft" ? 10 : k == "author_association" ? 11 : 0
end

function read_pr!(b, i, e, ev::Ev)
    empty!(ev.pr_keys)
    fill!(ev.pr, nothing)
    if !(i <= e && b[i] == 0x7b)
        return skip_value(b, i, e)
    end
    i = skipws(b, i + 1, e)
    if i <= e && b[i] == 0x7d
        return i + 1
    end
    while true
        i = skipws(b, i, e)
        (i <= e && b[i] == 0x22) || throw(JError("key"))
        k, i = parse_string(b, i, e)
        push!(ev.pr_keys, k)
        i = skipws(b, i, e)
        (i <= e && b[i] == 0x3a) || throw(JError("colon"))
        slot = pr_slot(k)
        if slot > 0
            v, i = parse_value(b, i + 1, e)
            ev.pr[slot] = v
        else
            i = skip_value(b, i + 1, e)
        end
        i = skipws(b, i, e)
        i > e && throw(JError("obj"))
        c = b[i]
        if c == 0x2c
            i += 1
        elseif c == 0x7d
            return i + 1
        else
            throw(JError("obj"))
        end
    end
    return
end

# payload value starts at i (after ws skipped by caller). returns next index
function read_payload!(b::Vector{UInt8}, i::Int, e::Int, ev::Ev)
    ev.has_payload = true
    ev.p_action = ev.p_number = nothing
    empty!(ev.pr_keys)
    fill!(ev.pr, nothing)
    ev.p_obj = false
    s = i
    c = b[i]
    if c == 0x7b
        any_ = false
        j = skipws(b, i + 1, e)
        if !(j <= e && b[j] == 0x7d)
            while true
                j = skipws(b, j, e)
                (j <= e && b[j] == 0x22) || throw(JError("key"))
                k, j = parse_string(b, j, e)
                any_ = true
                j = skipws(b, j, e)
                (j <= e && b[j] == 0x3a) || throw(JError("colon"))
                if k == "action"
                    v, j = parse_value(b, j + 1, e)
                    ev.p_action = v
                elseif k == "number"
                    v, j = parse_value(b, j + 1, e)
                    ev.p_number = v
                elseif k == "pull_request"
                    j = skipws(b, j + 1, e)
                    j = read_pr!(b, j, e, ev)
                else
                    j = skip_value(b, j + 1, e)
                end
                j = skipws(b, j, e)
                j > e && throw(JError("obj"))
                cc = b[j]
                if cc == 0x2c
                    j += 1
                elseif cc == 0x7d
                    j += 1
                    break
                else
                    throw(JError("obj"))
                end
            end
        else
            j += 1
        end
        ev.p_raw = String(b[s:(j - 1)])
        ev.p_falsy = !any_
        ev.p_obj = true
        return j
    elseif c == 0x5b
        any_ = false
        j = skipws(b, i + 1, e)
        if !(j <= e && b[j] == 0x5d)
            while true
                any_ = true
                j = skip_value(b, j, e)
                j = skipws(b, j, e)
                j > e && throw(JError("arr"))
                cc = b[j]
                if cc == 0x2c
                    j += 1
                elseif cc == 0x5d
                    j += 1
                    break
                else
                    throw(JError("arr"))
                end
            end
        else
            j += 1
        end
        ev.p_raw = String(b[s:(j - 1)])
        ev.p_falsy = !any_
        return j
    elseif c == 0x22
        t, j = parse_string(b, i, e)
        ev.p_raw = quote_json(t)
        ev.p_falsy = isempty(t)
        return j
    elseif c == 0x2d || isdigit_(c)
        _, j = parse_number(b, i, e)
        txt = String(b[s:(j - 1)])
        ev.p_raw = txt
        ev.p_falsy = parse(Float64, txt) == 0.0
        return j
    elseif c == 0x74
        lit(b, i, e, "true") || throw(JError("lit"))
        ev.p_raw = "true"
        ev.p_falsy = false
        return i + 4
    elseif c == 0x66
        lit(b, i, e, "false") || throw(JError("lit"))
        ev.p_raw = "false"
        ev.p_falsy = true
        return i + 5
    elseif c == 0x6e
        lit(b, i, e, "null") || throw(JError("lit"))
        ev.p_raw = "null"
        ev.p_falsy = true
        return i + 4
    else
        throw(JError("payload"))
    end
end

"parse one NDJSON line b[s..e]; throws on anything but a single JSON object"
function parse_line!(b::Vector{UInt8}, s::Int, e::Int, ev::Ev, want_keys::Bool)
    i = skipws(b, s, e)
    (i <= e && b[i] == 0x7b) || throw(JError("not object"))
    i = skipws(b, i + 1, e)
    if !(i <= e && b[i] == 0x7d)
        while true
            i = skipws(b, i, e)
            (i <= e && b[i] == 0x22) || throw(JError("key"))
            k, i = parse_string(b, i, e)
            want_keys && push!(ev.keys, k)
            i = skipws(b, i, e)
            (i <= e && b[i] == 0x3a) || throw(JError("colon"))
            if k == "payload"
                i = skipws(b, i + 1, e)
                i > e && throw(JError("end"))
                i = read_payload!(b, i, e, ev)
            else
                v, i = parse_value(b, i + 1, e)
                if k == "id"
                    ev.id = v
                elseif k == "type"
                    ev.type = v
                elseif k == "created_at"
                    ev.created_at = v
                elseif k == "actor"
                    ev.actor = v
                elseif k == "repo"
                    ev.repo = v
                elseif k == "org"
                    ev.org = v
                elseif k == "public"
                    ev.pub = v
                end
            end
            i = skipws(b, i, e)
            i > e && throw(JError("obj"))
            c = b[i]
            if c == 0x2c
                i += 1
            elseif c == 0x7d
                i += 1
                break
            else
                throw(JError("obj"))
            end
        end
    else
        i += 1
    end
    i = skipws(b, i, e)
    i <= e && throw(JError("trailing"))
    return nothing
end

# id: str -> int(str), bool -> 0/1, int64, float (finite, |x| < 9.2e18) truncated; anything else -> nothing
function id_of(v)
    if v isa String
        x = tryparse(Int64, strip(v))
        return x
    elseif v isa Bool
        return v ? 1 : 0
    elseif v isa Int64
        return v
    elseif v isa Float64 && isfinite(v) && abs(v) < 9.2e18
        return trunc(Int64, v)
    end
    return nothing
end

qid(v) = v isa String ? v : (v isa Int64 || v isa JBig) ? (v isa JBig ? v.s : string(v)) : v isa Bool ? (v ? "True" : "False") : nothing

# ---------- line reader over a stream ----------
mutable struct LineReader
    io::IO
    buf::Vector{UInt8}
    pos::Int
    lim::Int
    eof::Bool
end

LineReader(io::IO) = LineReader(io, Vector{UInt8}(undef, 1 << 20), 1, 0, false)

"returns (start, end) of next line (without newline) or nothing"
function next_line!(r::LineReader)
    while true
        @inbounds for i in r.pos:r.lim
            if r.buf[i] == 0x0a
                s = r.pos
                e = i - 1
                r.pos = i + 1
                return (s, e)
            end
        end
        if r.eof
            if r.pos <= r.lim
                s = r.pos
                e = r.lim
                r.pos = r.lim + 1
                return (s, e)
            end
            return nothing
        end
        if r.pos > 1
            n = r.lim - r.pos + 1
            n > 0 && copyto!(r.buf, 1, r.buf, r.pos, n)
            r.lim = n
            r.pos = 1
        end
        if r.lim == length(r.buf)
            resize!(r.buf, 2 * length(r.buf))
        end
        n = readbytes!(r.io, view(r.buf, (r.lim + 1):length(r.buf)))
        if n == 0
            r.eof = true
        else
            r.lim += n
        end
    end
    return
end

sha256_file(p) = open(p) do f
    bytes2hex(sha256(f))
end

function parse_name(p::AbstractString)
    m = match(NAME_RE, basename(p))
    m === nothing && return nothing
    h = parse(Int, m.captures[2])
    h > 23 && return nothing
    d = try
        Date(m.captures[1], dateformat"yyyy-mm-dd")
    catch
        return nothing
    end
    return (Int(Dates.days(d - Date(1970, 1, 1))), h, String(m.captures[1]))
end

function utf8_replace(b::Vector{UInt8}, s::Int, e::Int)
    valid_utf8(b, s, e) && return String(b[s:e])
    io = IOBuffer()
    i = s
    @inbounds while i <= e
        c0 = b[i]
        if c0 < 0x80
            write(io, c0)
            i += 1
        elseif 0xc2 <= c0 <= 0xdf && i + 1 <= e && (b[i + 1] & 0xc0) == 0x80
            write(io, c0, b[i + 1])
            i += 2
        elseif 0xe0 <= c0 <= 0xef && i + 2 <= e && (b[i + 1] & 0xc0) == 0x80 && (b[i + 2] & 0xc0) == 0x80 && !(c0 == 0xe0 && b[i + 1] < 0xa0) && !(c0 == 0xed && b[i + 1] >= 0xa0)
            write(io, c0, b[i + 1], b[i + 2])
            i += 3
        elseif 0xf0 <= c0 <= 0xf4 && i + 3 <= e && (b[i + 1] & 0xc0) == 0x80 && (b[i + 2] & 0xc0) == 0x80 && (b[i + 3] & 0xc0) == 0x80 && !(c0 == 0xf0 && b[i + 1] < 0x90) && !(c0 == 0xf4 && b[i + 1] >= 0x90)
            write(io, c0, b[i + 1], b[i + 2], b[i + 3])
            i += 4
        else
            write(io, 0xef, 0xbf, 0xbd)
            i += 1
        end
    end
    return String(take!(io))
end

function quarantine!(qf, q, reason, ln, b, s, e, id)
    q[reason] = get(q, reason, 0) + 1
    raw = utf8_replace(b, s, e)
    return write(qf, "{\"reason\": " * quote_json(reason) * ", \"id\": " * (id === nothing ? "null" : quote_json(id)) * ", \"line_no\": " * string(ln) * ", \"raw\": " * quote_json(raw) * "}\n")
end

function process_hour(path::String, lake::String)
    t0 = time()
    nm = parse_name(path)
    nm === nothing && error("bad file name $path")
    fn = basename(path)
    key = "dt=" * nm[3] * "/hour=" * lpad(nm[2], 2, '0')
    lo = (nm[1] * 86400 + nm[2] * 3600) * 1_000_000
    hi = lo + HOUR_US
    qpath = joinpath(lake, "quarantine", key, "rejects.jsonl")
    mkpath(dirname(qpath))
    qtmp = qpath * ".tmp"
    lines_in = 0
    rows_ok = 0
    dup = 0
    empty_ar = 0
    org_null = 0
    pr_events = 0
    pr_closed = 0
    pr_missing = 0
    quarantined = Dict{String, Int}()
    type_counts = Dict{String, Int}()
    top_keys = Set{String}()
    pr_keys = Set{String}()
    seen = Set{Int64}()
    bronze = ParquetSink(joinpath(lake, "bronze/events", key, "part.parquet"), bronze_columns())
    silver = ParquetSink(joinpath(lake, "silver/events", key, "part.parquet"), silver_columns())
    prs = ParquetSink(joinpath(lake, "silver/pull_requests", key, "part.parquet"), pull_request_columns())
    qf = open(qtmp, "w")
    gz = GzipDecompressorStream(open(path))
    rd = LineReader(gz)
    st_read = 0.0
    st_parse = 0.0
    st_trans = 0.0
    clk = time_ns()
    done = false
    while !done
        chunk = Vector{UInt8}[]
        csize = 0
        while csize < (1 << 20)
            ln = next_line!(rd)
            if ln === nothing
                done = true
                break
            end
            push!(chunk, rd.buf[ln[1]:ln[2]])
            csize += ln[2] - ln[1] + 2
        end
        now = time_ns()
        st_read += (now - clk) / 1.0e9
        clk = now
        parsed = Tuple{Vector{UInt8}, Int, Any}[]
        for lb in chunk
            b = lb
            s = 1
            e = length(lb)
            e < s && continue
            lines_in += 1
            r = s
            while r <= e && isws(b[r])
                r += 1
            end
            if r > e
                push!(parsed, (lb, lines_in, :bad))
                continue
            end
            pev = Ev()
            ok = b[r] == 0x7b && valid_utf8(b, s, e)
            if ok
                try
                    parse_line!(b, s, e, pev, lines_in <= TOPKEY_SAMPLE)
                catch ex
                    (ex isa JError || ex isa ArgumentError) || rethrow()
                    ok = false
                end
            end
            push!(parsed, (lb, lines_in, ok ? pev : :bad))
        end
        now = time_ns()
        st_parse += (now - clk) / 1.0e9
        clk = now
        wbefore = bronze.write_ns + silver.write_ns + prs.write_ns
        for (lb, lnno, pev) in parsed
            b = lb
            s = 1
            e = length(lb)
            if pev isa Symbol
                quarantine!(qf, quarantined, "malformed_json", lnno, b, s, e, nothing)
                continue
            end
            ev = pev::Ev
            lines_in <= TOPKEY_SAMPLE && union!(top_keys, ev.keys)
            eid = id_of(ev.id)
            etype = (ev.type isa String && !isempty(ev.type)) ? ev.type : nothing
            if eid === nothing || etype === nothing || !truthy(ev.created_at)
                quarantine!(qf, quarantined, "missing_required", lnno, b, s, e, qid(ev.id))
                continue
            end
            ts = ev.created_at isa String ? to_us(ev.created_at) : NULL_TS
            if ts == NULL_TS
                quarantine!(qf, quarantined, "bad_timestamp", lnno, b, s, e, qid(ev.id))
                continue
            end
            if ts < lo || ts >= hi
                quarantine!(qf, quarantined, "out_of_window", lnno, b, s, e, qid(ev.id))
                continue
            end
            if eid in seen
                dup += 1
                continue
            end
            push!(seen, eid)
            rows_ok += 1
            type_counts[etype] = get(type_counts, etype, 0) + 1
            actor = ev.actor isa JObj ? ev.actor : nothing
            repo = ev.repo isa JObj ? ev.repo : nothing
            org = ev.org isa JObj ? ev.org : nothing
            alogin = get_str(actor, "login", "")
            rname = get_str(repo, "name", "")
            if actor === nothing || !haskey(actor.d, "login") || !truthy(actor.d["login"]) || repo === nothing || !haskey(repo.d, "name") || !truthy(repo.d["name"])
                empty_ar += 1
            end
            org_login = org !== nothing ? get_str(org, "login", "") : nothing
            org_login === nothing && (org_null += 1)
            pub = truthy(ev.pub)
            praw = ev.has_payload && !ev.p_falsy ? ev.p_raw : "{}"
            push!(
                bronze, (
                    id = eid,
                    type = etype,
                    created_at = ts,
                    actor_id = get_i64(actor, "id", 0),
                    actor_login = alogin,
                    repo_id = get_i64(repo, "id", 0),
                    repo_name = rname,
                    org_login = org_login,
                    public = pub,
                    payload = praw,
                )
            )
            action = (etype != "PushEvent" && ev.p_obj) ? as_str(ev.p_action) : nothing
            if etype == "PullRequestEvent"
                pr_events += 1
                union!(pr_keys, ev.pr_keys)
                p = ev.pr
                merged = as_bool(p[1])
                add = as_int(p[2])
                c1 = as_str(p[8])
                c2 = as_str(p[9])
                u1 = c1 === nothing ? NULL_TS : to_us(c1)
                u2 = c2 === nothing ? NULL_TS : to_us(c2)
                push!(
                    prs, (
                        id = eid,
                        created_at = ts,
                        repo_name = rname,
                        action = action,
                        number = ev.p_obj ? as_int(ev.p_number) : nothing,
                        merged = merged,
                        additions = add,
                        deletions = as_int(p[3]),
                        changed_files = as_int(p[4]),
                        commits = as_int(p[5]),
                        comments = as_int(p[6]),
                        review_comments = as_int(p[7]),
                        pr_created_at = u1 == NULL_TS ? nothing : u1,
                        pr_closed_at = u2 == NULL_TS ? nothing : u2,
                        draft = as_bool(p[10]),
                        author_association = as_str(p[11]),
                    )
                )
                if action == "closed"
                    pr_closed += 1
                    (merged === nothing || add === nothing) && (pr_missing += 1)
                end
            end
            push!(
                silver, (
                    id = eid,
                    type = etype,
                    created_at = ts,
                    actor_login = alogin,
                    repo_name = rname,
                    org_login = org_login,
                    action = action,
                )
            )
        end
        now = time_ns()
        st_trans += (now - clk) / 1.0e9 - (bronze.write_ns + silver.write_ns + prs.write_ns - wbefore) / 1.0e9
        clk = now
    end
    close(gz)
    flush(qf)
    close(qf)
    mv(qtmp, qpath; force = true)
    tc = time_ns()
    close(bronze)
    close(silver)
    close(prs)
    st_write = (bronze.write_ns + silver.write_ns + prs.write_ns) / 1.0e9 + (time_ns() - tc) / 1.0e9
    srt(d) = Dict(k => d[k] for k in sort!(collect(keys(d))))
    rep = Dict{String, Any}(
        "file" => fn, "key" => key, "sha256" => sha256_file(path), "bytes" => filesize(path),
        "lines_in" => lines_in, "rows_ok" => rows_ok, "dup_in_file" => dup, "quarantined" => srt(quarantined),
        "empty_actor_or_repo" => empty_ar, "org_null" => org_null, "pr_events" => pr_events, "pr_closed" => pr_closed,
        "pr_closed_missing_features" => pr_missing, "type_counts" => srt(type_counts),
        "top_level_keys_sampled" => sort!(collect(top_keys)), "pull_request_keys" => sort!(collect(pr_keys)),
        "seconds" => time() - t0
    )
    rep["_stages"] = [st_read, st_parse, st_trans, st_write]
    return (rep, lo)
end
