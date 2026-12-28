function flag(a, n)
    for i in 1:(length(a) - 1)
        a[i] == n && return a[i + 1]
    end
    return nothing
end

function need(a, n)
    v = flag(a, n)
    if v === nothing
        println(stderr, "missing $n")
        exit(2)
    end
    return v
end

function main(args)
    cmd = isempty(args) ? "" : args[1]
    w = something(tryparse(Int, something(flag(args, "--workers"), "1")), 1)
    w < 1 && (w = 1)
    local res
    try
        if cmd == "version"
            libs = (JSON, Parquet2, CodecZlibNG, OpenSSL, PooledArrays, LinearAlgebra, Statistics, PrecompileTools)
            res = Dict(
                "lang" => "julia", "runtime" => "Julia " * string(VERSION) * " (threads=" * string(Threads.nthreads()) * ")",
                "libs" => Dict(string(nameof(lib)) => string(pkgversion(lib)) for lib in libs)
            )
        elseif cmd == "etl"
            res = run_etl(need(args, "--raw"), need(args, "--lake"), w, "--force" in args)
        elseif cmd == "ds"
            res = run_ds(need(args, "--lake"), need(args, "--out"), need(args, "--init"))
        elseif cmd == "iceberg"
            println(stderr, "error: iceberg stage is out of scope for the julia row today")
            exit(3)
        else
            println(stderr, "usage: jldata version | etl --raw D --lake D [--workers N] [--force] | ds --lake D --out D --init F")
            exit(2)
        end
    catch e
        println(stderr, "error: ", sprint(showerror, e))
        get(ENV, "JLDATA_TRACE", nothing) !== nothing && Base.show_backtrace(stderr, catch_backtrace())
        exit(1)
    end
    return println(JSON.json(res))
end
