using Test
import JLData
import SHA

@testset "Selective event parsing" begin
    payload = """{"action":"closed","number":42,"pull_request":{
    "merged":true,"additions":123,"deletions":"23","draft":0,
    "created_at":"2025-01-01T00:00:00Z","author_association":"MEMBER",
    "extra":{"nested":[1234567890123456789012345]},"null_field":null}}"""
    line(kind, text) = codeunits("""{"type":"$kind","payload":$text,"other":{}}""")
    ev = JLData.parse_event(line("PullRequestEvent", payload), true)
    @test ev.payload == payload
    @test Set(ev.top_keys) == Set(["type", "payload", "other"])
    @test ev.number == 42
    @test ev.action == "closed"
    pr = ev.pull_request
    @test pr.merged === true
    @test pr.additions == 123
    @test pr.deletions === pr.draft === pr.comments === nothing
    @test pr.created_at == JLData.to_us("2025-01-01T00:00:00Z")
    @test pr.author_association == "MEMBER"
    @test Set(pr.keys) == Set(["merged", "additions", "deletions", "draft", "created_at", "author_association", "extra", "null_field"])

    review = JLData.parse_event(line("PullRequestReviewEvent", payload), false)
    @test isempty(review.top_keys)
    @test review.action == "closed"
    @test review.pull_request === nothing
    @test JLData.parse_event(line("PushEvent", payload), false).action === nothing
    for value in ("null", "[]", "false", "7", "\"\"")
        event = JLData.parse_event(line("PullRequestEvent", """{"pull_request":$value}"""), false)
        @test isempty(event.pull_request.keys)
        @test event.pull_request.merged === nothing
    end
    @test JLData.parse_event(line("IssuesEvent", """{"ignored":[1,]}"""), false) === nothing
end

@testset "Streaming input checksums" begin
    mktempdir() do dir
        path = joinpath(dir, "input")
        for n in (0, 1, 1 << 20, (1 << 20) + 37)
            bytes = [UInt8(i % 251) for i in 1:n]
            write(path, bytes)
            @test JLData.sha256_file(path) == bytes2hex(SHA.sha256(bytes))
        end
    end
end
