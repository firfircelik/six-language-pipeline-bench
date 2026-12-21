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
    writer::Union{Nothing, Parquet2.FileWriter{IOStream}}
    columns::C
    nrows::Int
    write_ns::UInt64  # flush time before close, which is timed separately
end

function ParquetSink(path::String, columns::NamedTuple)
    mkpath(dirname(path))
    tmp = path * ".tmp"
    io = open(tmp, "w")
    return ParquetSink(path, tmp, io, nothing, columns, 0, UInt64(0))
end

function write_group!(sink::ParquetSink)
    writer = sink.writer
    if writer === nothing
        # A full bronze group can exceed 200 MiB of payload text. Parquet2
        # buffers and compresses a page at a time, so split just this column.
        pages = max(1, cld(sink.nrows, 2048))
        # Parquet2 computes extrema for statistics, which fails on empty tables.
        writer = Parquet2.FileWriter(
            sink.io, sink.tmp; compression_codec = :zstd, compute_statistics = sink.nrows > 0,
            npages = Dict("payload" => pages)
        )
        sink.writer = writer
    end
    Parquet2.writetable!(writer, sink.columns)
    return writer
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
    write_group!(sink)
    sink.columns = map(renew, sink.columns)
    sink.nrows = 0
    sink.write_ns += time_ns() - t0
    return sink
end

function Base.close(sink::ParquetSink)
    # Write a partial group or an empty table with its schema. No buffers need renewing.
    writer = sink.writer
    if writer === nothing || sink.nrows > 0
        writer = write_group!(sink)
    end
    Parquet2.finalize!(writer)
    publish_file(sink.io, sink.tmp, sink.path)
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
