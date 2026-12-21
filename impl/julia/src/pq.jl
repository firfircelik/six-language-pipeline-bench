# UTC microsecond timestamp column type: Parquet2 writes DateTime as millis with isAdjustedToUTC=false, so a custom logical type is registered.
struct TsUs
    us::Int64
end

struct ParqTsUs <: Parquet2.ParquetLogicalType end
Parquet2.juliatype(::ParqTsUs) = TsUs
Parquet2.encodedtype(::ParqTsUs) = Int64
Parquet2.parqtype(t::Type{<:Union{Missing, TsUs}}; kw...) = ParqTsUs()

function Parquet2.Metadata.SchemaElement(name::AbstractString, t::ParqTsUs, hasnulls::Bool = false)
    return Parquet2.Metadata.SchemaElement(name, t, hasnulls; logicalType = Parquet2.Metadata.TimestampType(isAdjustedToUTC = true, unit = Parquet2.Metadata.TimeUnit(MICROS = Parquet2.Metadata.MicroSeconds())))
end

Parquet2.encodevalue(::ParqTsUs, ::Parquet2.ParqInt64, x::TsUs) = x.us
Base.isless(a::TsUs, b::TsUs) = isless(a.us, b.us)

# column kinds: :i64 :i32 :f64 :str :ts :bool
const BATCH = 65536

mutable struct Sink
    path::String
    tmp::String
    names::Vector{String}
    kinds::Vector{Symbol}
    cols::Vector{Any}
    n::Int
    io::IO
    fw::Any
    wrote::Bool
    wtime::Int
end

function Sink(path::String, spec::Vector{Pair{String, Symbol}})
    mkpath(dirname(path))
    names = [p.first for p in spec]
    kinds = [p.second for p in spec]
    tmp = path * ".tmp"
    io = open(tmp, "w")
    fw = Parquet2.FileWriter(io, tmp; compression_codec = :zstd, compute_statistics = true)
    return Sink(path, tmp, names, kinds, [mkcol(k) for k in kinds], 0, io, fw, false, 0)
end

mkcol(k::Symbol) = k == :i64 ? Union{Int64, Missing}[] : k == :i32 ? Union{Int32, Missing}[] : k == :f64 ? Union{Float64, Missing}[] :
    k == :str ? Union{String, Missing}[] : k == :ts ? Union{TsUs, Missing}[] : Union{Bool, Missing}[]

function put!(s::Sink, vals::Tuple)
    n = s.n + 1
    @inbounds for i in eachindex(vals)
        v = vals[i]
        c = s.cols[i]
        if v === nothing
            push!(c, missing)
        elseif s.kinds[i] == :ts
            push!(c, TsUs(v))
        elseif s.kinds[i] == :i32
            push!(c, Int32(v))
        else
            push!(c, v)
        end
    end
    s.n = n
    return n == BATCH && flush_sink!(s)
end

function flush_sink!(s::Sink)
    s.n == 0 && return
    t0 = time_ns()
    tbl = NamedTuple{Tuple(Symbol.(s.names))}(Tuple(s.cols))
    Parquet2.writetable!(s.fw, tbl)
    s.wrote = true
    for c in s.cols
        empty!(c)
    end
    s.n = 0
    return s.wtime += time_ns() - t0
end

function close_sink!(s::Sink)
    flush_sink!(s)
    if !s.wrote   # empty file: write an empty table with the schema
        tbl = NamedTuple{Tuple(Symbol.(s.names))}(Tuple(s.cols))
        Parquet2.writetable!(s.fw, tbl)
    end
    Parquet2.finalize!(s.fw)
    close(s.io)
    open(s.tmp, "r") do f
        flush(f)
    end
    return mv(s.tmp, s.path; force = true)
end

# read a column as Vector (missing for null). Timestamps are returned as DateTime (millisecond resolution in Julia;
# GH Archive created_at values are whole seconds, checked on the fixtures) and converted by tsval().
function read_cols(path::String, names::Vector{String})
    ds = Parquet2.Dataset(path)
    out = Dict{String, Any}()
    for nm in names
        out[nm] = collect(Parquet2.load(ds, nm))
    end
    close(ds)
    return out
end

function partitions(dir::String)
    o = Tuple{String, String}[]
    isdir(dir) || return o
    for d in readdir(dir)
        dd = joinpath(dir, d)
        isdir(dd) || continue
        for h in readdir(dd)
            f = joinpath(dd, h, "part.parquet")
            isfile(f) && push!(o, (d * "/" * h, f))
        end
    end
    sort!(o, by = x -> x[1])
    return o
end
