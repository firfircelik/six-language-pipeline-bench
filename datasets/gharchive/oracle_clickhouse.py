"""Third oracle, independent of DuckDB and of the Python reference: clickhouse-local SQL over the raw NDJSON.gz (verifier-only).
Payload is read as a raw String (explicit structure) so the canonical payload sample sees the original JSON text.
Valid on CLEAN input only, same rule as the DuckDB oracle (bad=0, dups=0).
Usage: oracle_clickhouse.py RAW_DIR OUT_DIR   env: ORACLE_CH_BIN, ORACLE_CH_THREADS (default 2), ORACLE_CH_MEM (e.g. 4G)
"""
import glob, json, os, subprocess, sys, io
import pyarrow as pa
import pyarrow.parquet as pq
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "verify"))
import core

CH = os.environ.get("ORACLE_CH_BIN", "/workspace/toolchains/clickhouse/usr/bin/clickhouse")
THREADS = os.environ.get("ORACLE_CH_THREADS", "2")
S = "id String, type String, actor Tuple(id Int64, login String), repo Tuple(id Int64, name String), org Nullable(Tuple(login Nullable(String))), payload String, public Bool, created_at String"


def ch(sql, fmt=None):
    mem = os.environ.get("ORACLE_CH_MEM", "3G")
    cmd = [CH, "local", "--max_threads", THREADS, "--max_memory_usage", str(int(float(mem[:-1]) * (1 << 30)) if mem[-1] in "Gg" else int(mem))]
    cmd += ["--multiquery", "-q", sql]
    p = subprocess.run(cmd, capture_output=True)
    if p.returncode != 0:
        raise RuntimeError(f"clickhouse rc={p.returncode}: {p.stderr.decode()[-2000:]}")
    return p.stdout


def arrow(sql):
    return pa.ipc.open_stream(io.BytesIO(ch(sql + " FORMAT ArrowStream"))).read_all()


def build(raw, out):
    spec = core.load_spec(os.path.dirname(os.path.abspath(__file__)))
    tabs = {t["name"]: t for t in spec["table"]}
    files = sorted(glob.glob(os.path.join(raw, "*.json.gz")))
    src = f"file('{raw}/*.json.gz', JSONEachRow, '{S}')"
    # base table in a temporary clickhouse database is not persistent across calls; use one script per query with a CTE instead
    base = f"""WITH ev AS (
      SELECT toInt64(id) AS id, type,
             toUnixTimestamp64Micro(parseDateTime64BestEffort(created_at, 6, 'UTC')) AS created_us,
             tupleElement(actor, 'id') AS actor_id, tupleElement(actor, 'login') AS actor_login,
             tupleElement(repo, 'id') AS repo_id, tupleElement(repo, 'name') AS repo_name, tupleElement(org, 'login') AS org_login,
             public, payload,
             concat('dt=', extract(_file, '^(\\d{{4}}-\\d{{2}}-\\d{{2}})-(\\d+)\\.json\\.gz$'), '/hour=', leftPad(extract(_file, '-(\\d+)\\.json\\.gz$'), 2, '0')) AS part,
             extract(_file, '^(\\d{{4}}-\\d{{2}}-\\d{{2}})') AS fday, toInt32(extract(_file, '-(\\d+)\\.json\\.gz$')) AS fhour
      FROM {src})"""
    total, distinct, bad = [int(x) for x in ch(base + """
      SELECT count(*), uniqExact(id), countIf(id IS NULL OR type IS NULL OR created_us IS NULL
        OR created_us < toUnixTimestamp64Micro(toDateTime64(toDate(fday), 6, 'UTC')) + fhour * 3600000000
        OR created_us >= toUnixTimestamp64Micro(toDateTime64(toDate(fday), 6, 'UTC')) + (fhour + 1) * 3600000000)
      FROM ev""").decode().split("\t")]
    dups = total - distinct
    assert bad == 0 and dups == 0, f"oracle requires clean input (bad={bad}, dups={dups})"
    man = {"tables": {}, "dq": {}, "state": None, "lake": "oracle:clickhouse"}

    def js(path, typ):
        args = ", ".join(f"'{p}'" for p in path)
        return f"JSONExtract(payload, {args}, 'Nullable({typ})')"
    def jstr(path):
        args = ", ".join(f"'{p}'" for p in path)
        return f"if(JSONHas(payload, {args}) AND JSONType(payload, {args}) != 'Null', JSONExtractString(payload, {args}), NULL)"
    def jts(path):
        args = ", ".join(f"'{p}'" for p in path)
        return (f"if(JSONHas(payload, {args}) AND JSONType(payload, {args}) = 'String', "
                f"toUnixTimestamp64Micro(parseDateTime64BestEffortOrNull(JSONExtractString(payload, {args}), 6, 'UTC')), NULL)")
    Q = {
      "bronze/events": """SELECT id, type, created_us AS created_at, actor_id, actor_login, repo_id, repo_name, org_login, public, payload, part FROM ev""",
      "silver/events": f"""SELECT id, type, created_us AS created_at, actor_login, repo_name, org_login,
            if(type = 'PushEvent', NULL, {jstr(['action'])}) AS action, part FROM ev""",
      "silver/pull_requests": f"""SELECT id, created_us AS created_at, repo_name, {jstr(['action'])} AS action,
            {js(['number'], 'Int64')} AS number,
            {js(['pull_request','merged'], 'Bool')} AS merged,
            {js(['pull_request','additions'], 'Int64')} AS additions,
            {js(['pull_request','deletions'], 'Int64')} AS deletions,
            {js(['pull_request','changed_files'], 'Int64')} AS changed_files,
            {js(['pull_request','commits'], 'Int64')} AS commits,
            {js(['pull_request','comments'], 'Int64')} AS comments,
            {js(['pull_request','review_comments'], 'Int64')} AS review_comments,
            {jts(['pull_request','created_at'])} AS pr_created_at,
            {jts(['pull_request','closed_at'])} AS pr_closed_at,
            {js(['pull_request','draft'], 'Bool')} AS draft,
            {jstr(['pull_request','author_association'])} AS author_association, part
            FROM ev WHERE type = 'PullRequestEvent'""",
    }
    for name, sql in Q.items():
        t = tabs[name]; cols = t["column"]
        mt = {"schema": [[c["name"], c["type"]] for c in cols], "rows": 0, "partitions": {}, "errors": [], "float_cols": []}
        tot = [0, 0, 0]; pay_n = pay_sum = 0
        parts = sorted(r for r in ch(base + " SELECT DISTINCT part FROM ev ORDER BY part FORMAT TSV").decode().splitlines() if r)
        for part in parts:
            tb = arrow(base + " SELECT * FROM (" + sql + ") WHERE part = '" + part + "'").drop(["part"])
            d = core.digest_table(tb, cols, exclude=t.get("hash_exclude", []))
            mt["partitions"][part] = d
            tot[0] += d["rows"]; tot[1] = (tot[1] + d["sum"]) % (1 << 64); tot[2] ^= d["xor"]
            if t.get("payload_column"):
                import numpy as np
                ids = np.asarray(tb["id"].to_numpy(zero_copy_only=False))
                for i in core.payload_sample_idx(ids, tb["payload"], t["payload_sample_mod"]):
                    pay_n += 1
                    pay_sum = (pay_sum + core.b2(str(int(ids[i])).encode() + b"\x00" + core.canon_payload(tb["payload"][int(i)].as_py()))) % (1 << 64)
        mt["rows"], mt["sum"], mt["xor"] = tot
        if t.get("payload_column"): mt["payload_sample"] = {"n": pay_n, "sum": pay_sum}
        man["tables"][name] = mt
    prcols = {k: (js(['pull_request', k], 'Int64')) for k in ['additions','deletions','changed_files','commits','comments','review_comments']}
    G = {
      "gold/repo_activity": """SELECT repo_name, countIf(type='PushEvent') AS push, countIf(type='PullRequestEvent') AS pr,
            countIf(type='IssuesEvent') AS issues, countIf(type='IssueCommentEvent') AS comment,
            countIf(type='WatchEvent') AS watch, countIf(type='ForkEvent') AS fork, count(*) AS total FROM ev GROUP BY repo_name""",
      "gold/minute_rates": "SELECT created_us - (created_us % 60000000) AS minute, count(*) AS events FROM ev GROUP BY minute",
      "gold/pr_features": f"""SELECT * FROM (WITH ra AS (SELECT repo_name, count(*) AS repo_events FROM ev GROUP BY repo_name),
          p AS (SELECT id, created_us, repo_name,
                {jstr(['action'])} AS action,
                {js(['pull_request','merged'], 'Bool')} AS merged,
                {prcols['additions']} AS additions, {prcols['deletions']} AS deletions, {prcols['changed_files']} AS changed_files,
                {prcols['commits']} AS commits, {prcols['comments']} AS comments, {prcols['review_comments']} AS review_comments,
                {jts(['pull_request','created_at'])} AS pc,
                {jts(['pull_request','closed_at'])} AS pcl,
                {js(['pull_request','draft'], 'Bool')} AS draft,
                {jstr(['pull_request','author_association'])} AS aa
                FROM ev WHERE type='PullRequestEvent')
          SELECT p.id AS id, p.repo_name AS repo_name, p.merged AS merged, p.additions AS additions, p.deletions AS deletions, p.changed_files AS changed_files,
                 p.commits AS commits, p.comments AS comments, p.review_comments AS review_comments,
                 CAST(p.pcl - p.pc AS Float64) / 3600000000.0 AS hours_open,
                 CAST(intDiv(p.created_us, 3600000000) % 24 AS Int32) AS hour, ifNull(ra.repo_events, 0) AS repo_events,
                 ifNull(p.aa IN ('OWNER','MEMBER','COLLABORATOR'), false) AS is_member, ifNull(p.draft, false) AS draft
          FROM p LEFT JOIN ra USING (repo_name)
          WHERE action='closed' AND merged IS NOT NULL AND pc IS NOT NULL AND pcl IS NOT NULL AND additions IS NOT NULL AND deletions IS NOT NULL
            AND changed_files IS NOT NULL AND commits IS NOT NULL AND comments IS NOT NULL AND review_comments IS NOT NULL)""",
    }
    fdir = os.path.join(out, "floats")
    for name, sql in G.items():
        t = tabs[name]; cols = t["column"]
        tb = arrow(base + " " + sql)
        arrays = []
        for c in cols:
            a = tb[c["name"]]
            if c["type"] == "int32": a = a.cast(pa.int32())
            elif c["type"] == "int64": a = a.cast(pa.int64())
            elif c["type"].startswith("timestamp"): a = a.cast(pa.int64())
            arrays.append(a)
        tb2 = pa.table({c["name"]: a for c, a in zip(cols, arrays)})
        d = core.digest_table(tb2, [dict(c, type=("int64" if c["type"].startswith("timestamp") else c["type"])) for c in cols])
        mt = {"schema": [[c["name"], c["type"]] for c in cols], "rows": d["rows"], "sum": d["sum"], "xor": d["xor"], "partitions": {"_": d}, "errors": [],
              "float_cols": [c["name"] for c in cols if c["type"] == "float64"]}
        if mt["float_cols"]:
            os.makedirs(fdir, exist_ok=True)
            pq.write_table(tb.select([t["key"]] + mt["float_cols"]).sort_by(t["key"]), os.path.join(fdir, name.replace("/", "__") + ".parquet"))
        man["tables"][name] = mt
    os.makedirs(out, exist_ok=True)
    json.dump(man, open(os.path.join(out, "manifest.json"), "w"), indent=1)
    ver = ch("SELECT version()").decode().strip()
    print(json.dumps({"oracle": "clickhouse", "version": ver, "events": total, "rows": {k: v["rows"] for k, v in man["tables"].items()}}))


if __name__ == "__main__":
    build(sys.argv[1], sys.argv[2])
