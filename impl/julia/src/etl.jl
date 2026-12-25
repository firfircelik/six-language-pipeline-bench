const TOPKEY_SAMPLE = 2000
const HOUR_US = 3_600_000_000
const NULL_TS = typemin(Int64)
const NAME_RE = r"^(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$"

# ---------- helpers ----------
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

# ---------- chunks of complete lines ----------
mutable struct ChunkReader{I, L}
    io::I
    buf::Vector{UInt8}
    tail::UnitRange{Int}
    carry::Vector{UInt8}
    lines::Vector{L}
end

function ChunkReader(io::IO, size::Int = 1 << 20)
    buf = Vector{UInt8}(undef, size)
    lines = typeof(view(buf, 1:0))[]
    return ChunkReader(io, buf, 1:0, UInt8[], lines)
end

"Fill r.lines with nonempty lines borrowed until the next call. Return false at EOF."
function next_chunk!(r::ChunkReader)
    empty!(r.lines)
    empty!(r.carry)
    append!(r.carry, view(r.buf, r.tail))
    r.tail = 1:0
    while true
        # TranscodingStreams bulk-reads into a Vector. A view falls back to bytewise reads.
        n = readbytes!(r.io, r.buf)
        if n == 0
            isempty(r.carry) && return false
            push!(r.lines, view(r.carry, 1:length(r.carry)))
            return true
        end
        bytes = view(r.buf, 1:n)
        pos = 1
        i = findnext(==(0x0a), bytes, pos)
        if i === nothing
            # A single line can span arbitrarily many buffers.
            append!(r.carry, bytes)
            continue
        end
        while i !== nothing
            line = view(r.buf, pos:(i - 1))
            if pos == 1 && !isempty(r.carry)
                append!(r.carry, line)
                push!(r.lines, view(r.carry, 1:length(r.carry)))
            elseif !isempty(line)
                push!(r.lines, line)
            end
            pos = i + 1
            i = findnext(==(0x0a), bytes, pos)
        end
        r.tail = pos:n
        return true
    end
    return
end

sha256_file(p) = open(p) do f
    ctx = OpenSSL.EvpDigestContext()
    try
        OpenSSL.digest_init(ctx, OpenSSL.EvpSHA256())
        buf = Vector{UInt8}(undef, 1 << 20)
        while !eof(f)
            n = readbytes!(f, buf)
            resize!(buf, n)
            OpenSSL.digest_update(ctx, buf)
        end
        return bytes2hex(OpenSSL.digest_final(ctx))
    finally
        finalize(ctx)
    end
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

# Lines with invalid UTF-8 are quarantined with U+FFFD in place of the bad bytes (the raw text is not compared).
function quarantine!(qf::IO, counts::Dict{String, Int}, reason::String, line_no::Int, line::AbstractVector{UInt8}, id)
    counts[reason] = get(counts, reason, 0) + 1
    raw = String(line)
    isvalid(raw) || (raw = map(c -> isvalid(c) ? c : '\ufffd', raw))
    JSON.json(qf, (reason = reason, id = id, line_no = line_no, raw = raw))
    write(qf, '\n')
    return nothing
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
    # The default 16 KiB stream buffers cost about a fifth of the decompression time.
    gz = GzipDecompressorStream(open(path); bufsize = 1 << 17)
    rd = ChunkReader(gz)
    parsed = Union{Nothing, Event}[]
    st_read = 0.0
    st_parse = 0.0
    st_trans = 0.0
    clk = time_ns()
    while next_chunk!(rd)
        now = time_ns()
        st_read += (now - clk) / 1.0e9
        clk = now
        previous_lines = lines_in
        empty!(parsed)
        for line in rd.lines
            lines_in += 1
            push!(parsed, parse_event(line, lines_in <= TOPKEY_SAMPLE))
        end
        now = time_ns()
        st_parse += (now - clk) / 1.0e9
        clk = now
        wbefore = bronze.write_ns + silver.write_ns + prs.write_ns
        for (i, ev) in enumerate(parsed)
            line = rd.lines[i]
            line_no = previous_lines + i
            if ev === nothing
                quarantine!(qf, quarantined, "malformed_json", line_no, line, nothing)
                continue
            end
            union!(top_keys, ev.top_keys)
            eid = ev.id
            etype = ev.type
            if eid === nothing || etype === nothing || !ev.created_at_truthy
                quarantine!(qf, quarantined, "missing_required", line_no, line, ev.quarantine_id)
                continue
            end
            ts = ev.created_at
            if ts == NULL_TS
                quarantine!(qf, quarantined, "bad_timestamp", line_no, line, ev.quarantine_id)
                continue
            end
            if ts < lo || ts >= hi
                quarantine!(qf, quarantined, "out_of_window", line_no, line, ev.quarantine_id)
                continue
            end
            if eid in seen
                dup += 1
                continue
            end
            push!(seen, eid)
            rows_ok += 1
            type_counts[etype] = get(type_counts, etype, 0) + 1
            ev.empty_actor_or_repo && (empty_ar += 1)
            ev.org_login === nothing && (org_null += 1)
            push!(
                bronze, BronzeRow(
                    (
                        id = eid,
                        type = etype,
                        created_at = ts,
                        actor_id = ev.actor_id,
                        actor_login = ev.actor_login,
                        repo_id = ev.repo_id,
                        repo_name = ev.repo_name,
                        org_login = ev.org_login,
                        public = ev.public,
                        payload = ev.payload,
                    )
                )
            )
            pr = ev.pull_request
            if pr !== nothing
                pr_events += 1
                union!(pr_keys, pr.keys)
                push!(
                    prs, PullRequestRow(
                        (
                            id = eid,
                            created_at = ts,
                            repo_name = ev.repo_name,
                            action = ev.action,
                            number = ev.number,
                            merged = pr.merged,
                            additions = pr.additions,
                            deletions = pr.deletions,
                            changed_files = pr.changed_files,
                            commits = pr.commits,
                            comments = pr.comments,
                            review_comments = pr.review_comments,
                            pr_created_at = pr.created_at,
                            pr_closed_at = pr.closed_at,
                            draft = pr.draft,
                            author_association = pr.author_association,
                        )
                    )
                )
                if ev.action == "closed"
                    pr_closed += 1
                    (pr.merged === nothing || pr.additions === nothing) && (pr_missing += 1)
                end
            end
            push!(
                silver, SilverRow(
                    (
                        id = eid,
                        type = etype,
                        created_at = ts,
                        actor_login = ev.actor_login,
                        repo_name = ev.repo_name,
                        org_login = ev.org_login,
                        action = ev.action,
                    )
                )
            )
        end
        now = time_ns()
        st_trans += (now - clk) / 1.0e9 - (bronze.write_ns + silver.write_ns + prs.write_ns - wbefore) / 1.0e9
        clk = now
    end
    close(gz)
    publish_file(qf, qtmp, qpath)
    # Count full groups here and the final partial groups only in the close interval.
    flushed_ns = bronze.write_ns + silver.write_ns + prs.write_ns
    tc = time_ns()
    close(bronze)
    close(silver)
    close(prs)
    st_write = (flushed_ns + (time_ns() - tc)) / 1.0e9
    rep = DQReport(;
        file = fn, key, sha256 = sha256_file(path), bytes = filesize(path),
        lines_in, rows_ok, dup_in_file = dup, quarantined,
        empty_actor_or_repo = empty_ar, org_null, pr_events, pr_closed,
        pr_closed_missing_features = pr_missing, type_counts,
        top_level_keys_sampled = sort!(collect(top_keys)), pull_request_keys = sort!(collect(pr_keys)),
        seconds = time() - t0
    )
    return HourResult(rep, lo, st_read, st_parse, st_trans, st_write)
end
