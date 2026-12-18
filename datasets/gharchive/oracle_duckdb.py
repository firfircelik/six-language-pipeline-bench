"""Second, independent oracle: DuckDB SQL over the raw NDJSON.gz (verifier-only; not a benchmark participant).
Independent of the reference implementation's code and engine (no Polars, no orjson, no Python parsing). Valid on CLEAN input only
(real data has 0 malformed lines and 0 duplicate ids; dedupe/quarantine tie-breaks are covered by the fault fixture's
independent expectations in expected.json). Usage: oracle_duckdb.py RAW_DIR OUT_DIR  -> OUT_DIR/manifest.json (+floats/)."""
import glob, json, os, re, sys, tomllib
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "verify"))
import core

COLS = "{id:'VARCHAR', type:'VARCHAR', actor:'STRUCT(id BIGINT, login VARCHAR)', repo:'STRUCT(id BIGINT, name VARCHAR)', org:'STRUCT(login VARCHAR)', payload:'JSON', public:'BOOLEAN', created_at:'VARCHAR'}"


def build(raw, out):
    spec = core.load_spec(os.path.dirname(os.path.abspath(__file__)))
    tabs = {t["name"]: t for t in spec["table"]}
    con = duckdb.connect()
    con.execute("SET threads TO 4")
    # 2026-12-17: bounded memory with spill to disk (the 48h oracle of the pilot was killed, empty stderr). Only active when PILOT_DUCKDB_MEM is set
    # by the pilot driver; the settings do not change results.
    _mem = os.environ.get("PILOT_DUCKDB_MEM")
    if _mem:
        _tmp = os.environ.get("PILOT_DUCKDB_TMP", os.path.join(ROOT, "scratch", "duckdb_tmp")); os.makedirs(_tmp, exist_ok=True)
        con.execute(f"SET memory_limit = '{_mem}'"); con.execute(f"SET temp_directory = '{_tmp}'"); con.execute("SET preserve_insertion_order = false")
    files = sorted(glob.glob(os.path.join(raw, "*.json.gz")))
    man = {"tables": {}, "dq": {}, "state": None, "lake": "oracle:duckdb"}
    # one base view over all hours: filename gives the hour; every event is checked against its file's hour window
    con.execute(f"""CREATE TEMP TABLE ev AS
      SELECT CAST(id AS BIGINT) AS id, type, epoch_us(CAST(created_at AS TIMESTAMPTZ)) AS created_us,
             actor.id AS actor_id, actor.login AS actor_login, repo.id AS repo_id, repo.name AS repo_name, org.login AS org_login,
             public, payload, filename
      FROM read_ndjson({files!r}, columns={COLS}, filename=true, format='newline_delimited', maximum_object_size=33554432)""")
    con.execute("""ALTER TABLE ev ADD COLUMN part VARCHAR; UPDATE ev SET part = regexp_replace(
         regexp_extract(filename, '(\\d{4}-\\d{2}-\\d{2})-(\\d{1,2})\\.json\\.gz$', 1) || '/' ||
         lpad(regexp_extract(filename, '(\\d{4}-\\d{2}-\\d{2})-(\\d{1,2})\\.json\\.gz$', 2), 2, '0'), '^(.*)/(.*)$', 'dt=\\1/hour=\\2')""")
    total = con.execute("SELECT count(*) FROM ev").fetchone()[0]
    bad = con.execute("""SELECT count(*) FROM ev WHERE id IS NULL OR type IS NULL OR created_us IS NULL OR
        created_us < epoch_us(CAST(regexp_extract(part,'dt=([0-9-]+)',1) AS DATE) + to_hours(CAST(regexp_extract(part,'hour=([0-9]+)',1) AS INTEGER)))
        OR created_us >= epoch_us(CAST(regexp_extract(part,'dt=([0-9-]+)',1) AS DATE) + to_hours(CAST(regexp_extract(part,'hour=([0-9]+)',1) AS INTEGER)+1))""").fetchone()[0]
    dups = con.execute("SELECT count(*) - count(DISTINCT id) FROM ev").fetchone()[0]
    assert bad == 0 and dups == 0, f"oracle requires clean input (bad={bad}, dups={dups})"
    ts = "TIMESTAMPTZ"
    def q(sql): return con.execute(sql).to_arrow_table()
    Q = {
      "bronze/events": "SELECT id, type, created_us AS created_at, actor_id, actor_login, repo_id, repo_name, org_login, public, CAST(payload AS VARCHAR) AS payload, part FROM ev",
      "silver/events": """SELECT id, type, created_us AS created_at, actor_login, repo_name, org_login,
            CASE WHEN type = 'PushEvent' THEN NULL ELSE json_extract_string(payload, '$.action') END AS action, part FROM ev""",
      "silver/pull_requests": """SELECT id, created_us AS created_at, repo_name, json_extract_string(payload,'$.action') AS action,
            TRY_CAST(json_extract(payload,'$.number') AS BIGINT) AS number,
            TRY_CAST(json_extract(payload,'$.pull_request.merged') AS BOOLEAN) AS merged,
            TRY_CAST(json_extract(payload,'$.pull_request.additions') AS BIGINT) AS additions,
            TRY_CAST(json_extract(payload,'$.pull_request.deletions') AS BIGINT) AS deletions,
            TRY_CAST(json_extract(payload,'$.pull_request.changed_files') AS BIGINT) AS changed_files,
            TRY_CAST(json_extract(payload,'$.pull_request.commits') AS BIGINT) AS commits,
            TRY_CAST(json_extract(payload,'$.pull_request.comments') AS BIGINT) AS comments,
            TRY_CAST(json_extract(payload,'$.pull_request.review_comments') AS BIGINT) AS review_comments,
            epoch_us(TRY_CAST(json_extract_string(payload,'$.pull_request.created_at') AS TIMESTAMPTZ)) AS pr_created_at,
            epoch_us(TRY_CAST(json_extract_string(payload,'$.pull_request.closed_at') AS TIMESTAMPTZ)) AS pr_closed_at,
            TRY_CAST(json_extract(payload,'$.pull_request.draft') AS BOOLEAN) AS draft,
            json_extract_string(payload,'$.pull_request.author_association') AS author_association, part
            FROM ev WHERE type = 'PullRequestEvent'""",
    }
    for name, sql in Q.items():
        t = tabs[name]; cols = t["column"]; mt = {"schema": [[c["name"], c["type"]] for c in cols], "rows": 0, "partitions": {}, "errors": [], "float_cols": []}
        tot = [0, 0, 0]; pay_n = pay_sum = 0
        for (part,) in con.execute(f"SELECT DISTINCT part FROM ({sql}) ORDER BY 1").fetchall():
            tb = q(f"SELECT * EXCLUDE (part) FROM ({sql}) WHERE part = '{part}'")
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
    # ---- gold (semantics: DATASET.md) ----
    G = {
      "gold/repo_activity": """SELECT repo_name, count(*) FILTER (type='PushEvent') AS push, count(*) FILTER (type='PullRequestEvent') AS pr,
            count(*) FILTER (type='IssuesEvent') AS issues, count(*) FILTER (type='IssueCommentEvent') AS comment,
            count(*) FILTER (type='WatchEvent') AS watch, count(*) FILTER (type='ForkEvent') AS fork, count(*) AS total FROM ev GROUP BY repo_name""",
      "gold/minute_rates": "SELECT created_us - (created_us % 60000000) AS minute, count(*) AS events FROM ev GROUP BY 1",
      "gold/pr_features": """WITH ra AS (SELECT repo_name, count(*) AS repo_events FROM ev GROUP BY repo_name),
          p AS (SELECT id, created_us, repo_name,
                json_extract_string(payload,'$.action') AS action,
                TRY_CAST(json_extract(payload,'$.pull_request.merged') AS BOOLEAN) AS merged,
                TRY_CAST(json_extract(payload,'$.pull_request.additions') AS BIGINT) AS additions,
                TRY_CAST(json_extract(payload,'$.pull_request.deletions') AS BIGINT) AS deletions,
                TRY_CAST(json_extract(payload,'$.pull_request.changed_files') AS BIGINT) AS changed_files,
                TRY_CAST(json_extract(payload,'$.pull_request.commits') AS BIGINT) AS commits,
                TRY_CAST(json_extract(payload,'$.pull_request.comments') AS BIGINT) AS comments,
                TRY_CAST(json_extract(payload,'$.pull_request.review_comments') AS BIGINT) AS review_comments,
                epoch_us(TRY_CAST(json_extract_string(payload,'$.pull_request.created_at') AS TIMESTAMPTZ)) AS pc,
                epoch_us(TRY_CAST(json_extract_string(payload,'$.pull_request.closed_at') AS TIMESTAMPTZ)) AS pcl,
                TRY_CAST(json_extract(payload,'$.pull_request.draft') AS BOOLEAN) AS draft,
                json_extract_string(payload,'$.pull_request.author_association') AS aa
                FROM ev WHERE type='PullRequestEvent')
          SELECT p.id, p.repo_name, p.merged, p.additions, p.deletions, p.changed_files, p.commits, p.comments, p.review_comments,
                 CAST(p.pcl - p.pc AS DOUBLE) / 3600000000.0 AS hours_open,
                 CAST((p.created_us // 3600000000) % 24 AS INTEGER) AS hour, coalesce(ra.repo_events, 0) AS repo_events,
                 coalesce(p.aa IN ('OWNER','MEMBER','COLLABORATOR'), false) AS is_member, coalesce(p.draft, false) AS draft
          FROM p LEFT JOIN ra USING (repo_name)
          WHERE action='closed' AND merged IS NOT NULL AND pc IS NOT NULL AND pcl IS NOT NULL AND additions IS NOT NULL AND deletions IS NOT NULL
            AND changed_files IS NOT NULL AND commits IS NOT NULL AND comments IS NOT NULL AND review_comments IS NOT NULL""",
    }
    fdir = os.path.join(out, "floats")
    for name, sql in G.items():
        t = tabs[name]; cols = t["column"]
        tb = q(sql)
        sch = {c["name"]: c["type"] for c in cols}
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
    print(json.dumps({"oracle": "duckdb", "version": duckdb.__version__, "events": total, "rows": {k: v["rows"] for k, v in man["tables"].items()}}))


if __name__ == "__main__":
    build(sys.argv[1], sys.argv[2])
