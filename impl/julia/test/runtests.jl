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

@testset "JSON surrogate escapes" begin
    parse_line(s) = JLData.parse_event(codeunits(s), false)
    for escape in (raw"\ud800", raw"\uDC00", raw"\ud800\u0041", raw"\uDBFF\ud800", raw"\udc00\ud800")
        @test parse_line("""{"actor":{"login":"$escape"}}""") === nothing
        @test parse_line("""{"type":"PushEvent","payload":{"ignored":["$escape"]}}""") === nothing
        @test parse_line("""{"$escape":1}""") === nothing
    end
    @test parse_line(raw"""{"type":"\uD83d\ude00"}""").type == "😀"
    @test parse_line(raw"""{"type":"\\ud800"}""").type == raw"\ud800"
    @test parse_line(raw"""{"type":"\\\ud800"}""") === nothing
    @test parse_line(raw"""{"type":"\ud7ff\ue000"}""").type == "\ud7ff\ue000"
end

@testset "Actor, repo and org fields" begin
    parse_fields(text) = JLData.parse_event(codeunits("""{"type":"PushEvent",$text}"""), false)
    ev = parse_fields(""" "actor":{"id":1,"login":"a","extra":[{}]},"repo":{"name":"o/r","id":2},"org":{"id":3,"login":"o"} """)
    @test (ev.actor_id, ev.actor_login, ev.repo_id, ev.repo_name, ev.org_login) == (1, "a", 2, "o/r", "o")
    @test !ev.empty_actor_or_repo
    # An absent key takes its default, but an explicit null or a value of the wrong type becomes NULL.
    for value in ("{}", "null", "[]", "\"x\"", "3")
        ev = parse_fields(""" "actor":$value,"repo":$value """)
        @test (ev.actor_id, ev.actor_login, ev.repo_id, ev.repo_name) == (0, "", 0, "")
        @test ev.empty_actor_or_repo
        @test parse_fields(""" "org":$value """).org_login === (value == "{}" ? "" : nothing)
    end
    ev = parse_fields(""" "actor":{"id":null,"login":null},"repo":{"id":"2","name":7},"org":{"login":null} """)
    @test all(isnothing, (ev.actor_id, ev.actor_login, ev.repo_id, ev.repo_name, ev.org_login))
    @test ev.empty_actor_or_repo
    @test parse_fields(""" "actor":{"id":1,} """) === nothing
end

@testset "Rows match their tables" begin
    for (row, columns) in (
            (JLData.BronzeRow, JLData.bronze_columns()),
            (JLData.SilverRow, JLData.silver_columns()),
            (JLData.PullRequestRow, JLData.pull_request_columns()),
        )
        @test fieldnames(row) == keys(columns)
        @test isconcretetype(row)
    end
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
