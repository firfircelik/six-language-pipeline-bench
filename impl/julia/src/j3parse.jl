# Parser swap variant (2026-12-17): JSON3.jl 1.14.4 (deprecated upstream, still the requested second parser).
# JSON3 values are converted to the same JObj/JArr/JBig representation as the native parser, then the native
# parse_line! is NOT used. JSON3 turns integers outside Int64 into Float64 and accepts some inputs the strict
# native parser rejects; the verifier decides whether that matters for this dataset.
const USE_JSON3 = get(ENV, "BENCH_JSON_PARSER", "native") == "json3"
parser_name() = USE_JSON3 ? "JSON3" : "native-julia-parser"

function j3conv(v)
    if v isa JSON3.Object
        keys = String[]
        d = Dict{String, Any}()
        for (k, x) in pairs(v)
            ks = String(k)
            haskey(d, ks) || push!(keys, ks)
            d[ks] = j3conv(x)
        end
        return JObj(keys, d)
    elseif v isa JSON3.Array
        return JArr(Any[j3conv(x) for x in v])
    elseif v isa Bool
        return v
    elseif v isa Integer
        return Int64(v)
    elseif v isa AbstractFloat
        return Float64(v)
    elseif v isa AbstractString
        return String(v)
    elseif v === nothing
        return nothing
    end
    return v
end

function parse_line_json3!(b::Vector{UInt8}, s::Int, e::Int, ev::Ev, want_keys::Bool)
    txt = Vector{UInt8}(b[s:e])
    root = JSON3.read(txt)
    root isa JSON3.Object || throw(JError("not object"))
    for (k, x) in pairs(root)
        ks = String(k)
        want_keys && push!(ev.keys, ks)
        if ks == "id"
            ev.id = j3conv(x)
        elseif ks == "type"
            ev.type = j3conv(x)
        elseif ks == "created_at"
            ev.created_at = j3conv(x)
        elseif ks == "actor"
            ev.actor = j3conv(x)
        elseif ks == "repo"
            ev.repo = j3conv(x)
        elseif ks == "org"
            ev.org = j3conv(x)
        elseif ks == "public"
            ev.pub = j3conv(x)
        elseif ks == "payload"
            payload_json3!(b, s, e, ev)
        end
    end
    return nothing
end

# payload: semantics of read_payload!, raw text taken verbatim from the source via the native scanner (offsets only)
function payload_json3!(b::Vector{UInt8}, s::Int, e::Int, ev::Ev)
    i = skipws(b, s, e)
    i = skipws(b, i + 1, e)
    while true
        i = skipws(b, i, e)
        (i <= e && b[i] == 0x22) || throw(JError("key"))
        k, i = parse_string(b, i, e)
        i = skipws(b, i, e)
        i = skipws(b, i + 1, e)
        if k == "payload"
            read_payload!(b, i, e, ev)
            return
        end
        i = skip_value(b, i, e)
        i = skipws(b, i, e)
        if i <= e && b[i] == 0x2c
            i += 1
        else
            break
        end
    end
    throw(JError("payload not found"))
end
