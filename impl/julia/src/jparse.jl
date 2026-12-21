# Strict JSON parser over raw bytes (1-based indices). Grammar per RFC 8259; rejects NaN/Infinity, leading zeros,
# lone surrogate escapes, bad escapes, control chars in strings. Strict UTF-8 of the line is checked separately by the caller.
# integer outside Int64, decimal text kept exactly
struct JBig
    s::String
end

# keys in file order (duplicates: last wins, key listed once)
struct JObj
    keys::Vector{String}
    d::Dict{String, Any}
end

struct JArr
    v::Vector{Any}
end

struct JError <: Exception
    msg::String
end

@inline isws(b::UInt8) = b == 0x20 || b == 0x09 || b == 0x0a || b == 0x0d

function skipws(b::Vector{UInt8}, i::Int, e::Int)
    @inbounds while i <= e && isws(b[i])
        i += 1
    end
    return i
end

hexval(c::UInt8) = (c >= 0x30 && c <= 0x39) ? Int(c - 0x30) : (c >= 0x61 && c <= 0x66) ? Int(c - 0x61 + 10) : (c >= 0x41 && c <= 0x46) ? Int(c - 0x41 + 10) : -1

# returns (string, next index). b[i] must be the opening quote
function parse_string(b::Vector{UInt8}, i::Int, e::Int)
    i += 1
    io = IOBuffer()
    return @inbounds while true
        i > e && throw(JError("unterminated string"))
        c = b[i]
        if c == 0x22
            return String(take!(io)), i + 1
        elseif c == 0x5c
            i += 1
            i > e && throw(JError("bad escape"))
            x = b[i]
            if x == 0x22
                write(io, '"')
            elseif x == 0x5c
                write(io, '\\')
            elseif x == 0x2f
                write(io, '/')
            elseif x == 0x62
                write(io, '\b')
            elseif x == 0x66
                write(io, '\f')
            elseif x == 0x6e
                write(io, '\n')
            elseif x == 0x72
                write(io, '\r')
            elseif x == 0x74
                write(io, '\t')
            elseif x == 0x75
                i + 4 > e && throw(JError("bad \\u"))
                cp = 0
                for k in 1:4
                    h = hexval(b[i + k])
                    h < 0 && throw(JError("bad \\u"))
                    cp = cp * 16 + h
                end
                i += 4
                if 0xd800 <= cp <= 0xdbff
                    (i + 6 <= e && b[i + 1] == 0x5c && b[i + 2] == 0x75) || throw(JError("lone high surrogate"))
                    lo = 0
                    for k in 3:6
                        h = hexval(b[i + k])
                        h < 0 && throw(JError("bad \\u"))
                        lo = lo * 16 + h
                    end
                    0xdc00 <= lo <= 0xdfff || throw(JError("bad low surrogate"))
                    i += 6
                    cp = 0x00010000 + ((cp - 0xd800) << 10) + (lo - 0xdc00)
                elseif 0xdc00 <= cp <= 0xdfff
                    throw(JError("lone low surrogate"))
                end
                write(io, Char(cp))
            else
                throw(JError("bad escape"))
            end
            i += 1
        elseif c < 0x20
            throw(JError("control char in string"))
        else
            write(io, c)
            i += 1
        end
    end
end

@inline isdigit_(c::UInt8) = c >= 0x30 && c <= 0x39

function parse_number(b::Vector{UInt8}, i::Int, e::Int)
    s = i
    @inbounds begin
        neg = b[i] == 0x2d
        neg && (i += 1)
        i > e && throw(JError("bad number"))
        if b[i] == 0x30
            i += 1
            (i <= e && isdigit_(b[i])) && throw(JError("leading zero"))
        elseif b[i] >= 0x31 && b[i] <= 0x39
            while i <= e && isdigit_(b[i])
                i += 1
            end
        else
            throw(JError("bad number"))
        end
        isfloat = false
        if i <= e && b[i] == 0x2e
            isfloat = true
            i += 1
            (i <= e && isdigit_(b[i])) || throw(JError("bad fraction"))
            while i <= e && isdigit_(b[i])
                i += 1
            end
        end
        if i <= e && (b[i] == 0x65 || b[i] == 0x45)
            isfloat = true
            i += 1
            (i <= e && (b[i] == 0x2b || b[i] == 0x2d)) && (i += 1)
            (i <= e && isdigit_(b[i])) || throw(JError("bad exponent"))
            while i <= e && isdigit_(b[i])
                i += 1
            end
        end
        txt = String(b[s:(i - 1)])
    end
    if isfloat
        v = tryparse(Float64, txt)
        v === nothing && throw(JError("bad float"))
        return v, i
    end
    v = tryparse(Int64, txt)
    return v === nothing ? (JBig(txt), i) : (v, i)
end

lit(b, i, e, s::String) = (@inbounds (i + length(s) - 1 <= e && String(b[i:(i + length(s) - 1)]) == s))

# returns (value, next index). depth guards runaway nesting
function parse_value(b::Vector{UInt8}, i::Int, e::Int, depth::Int = 0)
    depth > 1000 && throw(JError("too deep"))
    i = skipws(b, i, e)
    i > e && throw(JError("unexpected end"))
    c = @inbounds b[i]
    if c == 0x7b
        keys = String[]
        d = Dict{String, Any}()
        i = skipws(b, i + 1, e)
        if i <= e && @inbounds(b[i]) == 0x7d
            return JObj(keys, d), i + 1
        end
        while true
            i = skipws(b, i, e)
            (i <= e && @inbounds(b[i]) == 0x22) || throw(JError("expected key"))
            k, i = parse_string(b, i, e)
            i = skipws(b, i, e)
            (i <= e && @inbounds(b[i]) == 0x3a) || throw(JError("expected colon"))
            v, i = parse_value(b, i + 1, e, depth + 1)
            haskey(d, k) || push!(keys, k)
            d[k] = v
            i = skipws(b, i, e)
            i > e && throw(JError("unterminated object"))
            cc = @inbounds b[i]
            if cc == 0x2c
                i += 1
            elseif cc == 0x7d
                return JObj(keys, d), i + 1
            else
                throw(JError("expected , or }"))
            end
        end
    elseif c == 0x5b
        arr = Any[]
        i = skipws(b, i + 1, e)
        if i <= e && @inbounds(b[i]) == 0x5d
            return JArr(arr), i + 1
        end
        while true
            v, i = parse_value(b, i, e, depth + 1)
            push!(arr, v)
            i = skipws(b, i, e)
            i > e && throw(JError("unterminated array"))
            cc = @inbounds b[i]
            if cc == 0x2c
                i += 1
            elseif cc == 0x5d
                return JArr(arr), i + 1
            else
                throw(JError("expected , or ]"))
            end
        end
    elseif c == 0x22
        return parse_string(b, i, e)
    elseif c == 0x74
        lit(b, i, e, "true") || throw(JError("bad literal"))
        return true, i + 4
    elseif c == 0x66
        lit(b, i, e, "false") || throw(JError("bad literal"))
        return false, i + 5
    elseif c == 0x6e
        lit(b, i, e, "null") || throw(JError("bad literal"))
        return nothing, i + 4
    elseif c == 0x2d || isdigit_(c)
        return parse_number(b, i, e)
    else
        throw(JError("unexpected byte"))
    end
end

# skip a value; returns next index
function skip_value(b::Vector{UInt8}, i::Int, e::Int)
    _, j = parse_value(b, i, e)
    return j
end
