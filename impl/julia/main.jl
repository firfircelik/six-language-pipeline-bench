include("jparse.jl")
include("pq.jl")
include("etl.jl")
include("j3parse.jl")
include("gold.jl")
include("run.jl")
include("ds.jl")

function flag(a, n)
    for i in 1:length(a)-1
        a[i] == n && return a[i+1]
    end
    nothing
end
function need(a, n)
    v = flag(a, n); v === nothing && (println(stderr, "missing $n"); exit(2)); v
end

function main(args)
    cmd = isempty(args) ? "" : args[1]
    w = something(tryparse(Int, something(flag(args, "--workers"), "1")), 1); w < 1 && (w = 1)
    local res
    try
        if cmd == "version"
            res = Dict("lang" => "julia", "runtime" => "Julia " * string(VERSION) * " (threads=" * string(Threads.nthreads()) * ")",
                       "libs" => Dict("JSON" => string(pkgversion(JSON)), "Parquet2" => string(pkgversion(Parquet2)), "CodecZlib" => string(pkgversion(CodecZlib))))
        elseif cmd == "etl"
            res = run_etl(need(args, "--raw"), need(args, "--lake"), w, "--force" in args)
        elseif cmd == "ds"
            res = run_ds(need(args, "--lake"), need(args, "--out"), need(args, "--init"))
        elseif cmd == "iceberg"
            println(stderr, "error: iceberg stage is out of scope for the julia row today"); exit(3)
        else
            println(stderr, "usage: jldata version | etl --raw D --lake D [--workers N] [--force] | ds --lake D --out D --init F"); exit(2)
        end
    catch e
        println(stderr, "error: ", sprint(showerror, e))
        get(ENV, "JLDATA_TRACE", nothing) !== nothing && Base.show_backtrace(stderr, catch_backtrace())
        exit(1)
    end
    println(JSON.json(res))
end
main(ARGS)
