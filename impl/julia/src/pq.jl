# UTC microsecond timestamp column type: Parquet2 writes DateTime as millis with isAdjustedToUTC=false, so a custom logical type is registered.
struct TsUs
    us::Int64
end

struct ParqTsUs <: Parquet2.ParquetLogicalType end
Parquet2.juliatype(::ParqTsUs) = TsUs
Parquet2.encodedtype(::ParqTsUs) = Int64
Parquet2.parqtype(::Type{<:Union{Missing, TsUs}}; kw...) = ParqTsUs()

function Parquet2.Metadata.SchemaElement(name::AbstractString, t::ParqTsUs, hasnulls::Bool = false)
    return Parquet2.Metadata.SchemaElement(name, t, hasnulls; logicalType = Parquet2.Metadata.TimestampType(isAdjustedToUTC = true, unit = Parquet2.Metadata.TimeUnit(MICROS = Parquet2.Metadata.MicroSeconds())))
end

Parquet2.encodevalue(::ParqTsUs, ::Parquet2.ParqInt64, x::TsUs) = x.us
Base.isless(a::TsUs, b::TsUs) = isless(a.us, b.us)

const BATCH = 65536

"""
    ParquetSink(path, columns)

Row-at-a-time Parquet writer. `columns` is a table's empty columns (see tables.jl); rows are pushed as
NamedTuples with the same names in the same order, and every `BATCH` rows are written as one row group.
The file is written to `path * ".tmp"` and renamed to `path` by `close`.
"""
mutable struct ParquetSink{C <: NamedTuple}
    const path::String
    const tmp::String
    const io::IOStream
    const writer::Parquet2.FileWriter{IOStream}
    columns::C
    nrows::Int
    wrote_rows::Bool
    write_ns::UInt64  # time spent in Parquet2, for the stage attribution
end

function ParquetSink(path::String, columns::NamedTuple)
    mkpath(dirname(path))
    tmp = path * ".tmp"
    io = open(tmp, "w")
    writer = Parquet2.FileWriter(io, tmp; compression_codec = :zstd, compute_statistics = true)
    return ParquetSink(path, tmp, io, writer, columns, 0, false, UInt64(0))
end

push_cell!(column::AbstractVector, ::Nothing) = push!(column, missing)
push_cell!(column::AbstractVector, x) = push!(column, x)
push_cell!(column::AbstractVector{Union{Missing, TsUs}}, us::Int64) = push!(column, TsUs(us))

# Empty a column for the next row group. A pooled column gets a new pool, because Parquet2 writes the whole pool as
# the row group's dictionary page (empty! would keep the earlier row groups' values in it).
renew(column::Vector) = empty!(column)
renew(::PooledVector{T}) where {T} = PooledArray(T[])

function Base.push!(sink::ParquetSink{C}, row::NamedTuple) where {C}
    # map over two NamedTuples requires the same names in the same order, so a misnamed row is an error
    map(push_cell!, sink.columns, row)
    sink.nrows += 1
    sink.nrows == BATCH && flush(sink)
    return sink
end

function Base.flush(sink::ParquetSink)
    sink.nrows == 0 && return sink
    t0 = time_ns()
    Parquet2.writetable!(sink.writer, sink.columns)
    sink.wrote_rows = true
    sink.columns = map(renew, sink.columns)
    sink.nrows = 0
    sink.write_ns += time_ns() - t0
    return sink
end

function Base.close(sink::ParquetSink)
    flush(sink)
    # a table with no rows still gets a file with the schema
    sink.wrote_rows || Parquet2.writetable!(sink.writer, sink.columns)
    Parquet2.finalize!(sink.writer)
    close(sink.io)
    mv(sink.tmp, sink.path; force = true)
    return nothing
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
