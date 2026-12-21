# Entry point used by the jldata launcher. The code lives in the JLData module under src/.
include(joinpath(@__DIR__, "src", "JLData.jl"))
JLData.main(ARGS)
