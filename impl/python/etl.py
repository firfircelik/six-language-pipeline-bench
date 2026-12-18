"""Python production-track ETL: gz JSON -> bronze/silver Parquet (pysimdjson + pyarrow) -> gold (Polars).
Mirrors go/etl.go + go/gold.go rules. No state file / drift report (Go-only features, see README)."""
import argparse, gzip, hashlib, json, os, re, sys, time, glob
from datetime import datetime, timezone, timedelta
from multiprocessing import Pool
import simdjson   # pysimdjson 8.0.0; replaces orjson (unpatched vulns 3.10.6-3.13.0, see PROTOCOL.md section 9)
import pyarrow as pa
import pyarrow.parquet as pq
import polars as pl
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stagetime  # stage attribution (2026-12-17)

TS = pa.timestamp("us", tz="UTC")
I64_MIN, I64_MAX = -(1 << 63), (1 << 63) - 1
BRONZE = pa.schema([("id", pa.int64()), ("type", pa.string()), ("created_at", TS), ("actor_id", pa.int64()),
                    ("actor_login", pa.string()), ("repo_id", pa.int64()), ("repo_name", pa.string()),
                    ("org_login", pa.string()), ("public", pa.bool_()), ("payload", pa.string())])
SILVER = pa.schema([("id", pa.int64()), ("type", pa.string()), ("created_at", TS), ("actor_login", pa.string()),
                    ("repo_name", pa.string()), ("org_login", pa.string()), ("action", pa.string())])
PR = pa.schema([("id", pa.int64()), ("created_at", TS), ("repo_name", pa.string()), ("action", pa.string()),
                ("number", pa.int64()), ("merged", pa.bool_()), ("additions", pa.int64()), ("deletions", pa.int64()),
                ("changed_files", pa.int64()), ("commits", pa.int64()), ("comments", pa.int64()),
                ("review_comments", pa.int64()), ("pr_created_at", TS), ("pr_closed_at", TS), ("draft", pa.bool_()),
                ("author_association", pa.string())])
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
BATCH = 65536              # frozen: row group = batch = 65,536 rows
ZSTD_LEVEL = 3
FILE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$")


def to_us(s):
    if not isinstance(s, str):
        return None
    try:
        d = datetime.fromisoformat(s)
    except ValueError:
        return None
    if d.tzinfo is None:
        return None
    return (d - EPOCH) // timedelta(microseconds=1)


def as_int(v):
    return v if isinstance(v, int) and not isinstance(v, bool) and I64_MIN <= v <= I64_MAX else None   # wider than int64 -> NULL (SEMANTICS 1)


def as_bool(v):
    return v if isinstance(v, bool) else None


def as_str(v):
    return v if isinstance(v, str) else None


class _StdlibParse(Exception):
    pass


class Sink:
    def __init__(self, path, schema):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.path, self.schema = path, schema
        self.w = pq.ParquetWriter(path + ".tmp", schema, compression="zstd", compression_level=ZSTD_LEVEL)
        self.cols = {f.name: [] for f in schema}
        self.n = 0

    def add(self, row):
        for k, v in zip(self.cols, row):
            self.cols[k].append(v)
        self.n += 1
        if self.n >= BATCH:
            self.flush()

    st = None   # stage timing dict of the owning hour (set by process_hour)

    def flush(self):
        if self.n:
            _t = time.perf_counter()
            self.w.write_table(pa.table(self.cols, schema=self.schema))
            if self.st is not None:
                self.st["write_parquet_s"] += time.perf_counter() - _t
            self.cols = {k: [] for k in self.cols}
            self.n = 0

    def close(self):
        self.flush()
        _t = time.perf_counter()
        self.w.close()
        if self.st is not None:
            self.st["write_parquet_s"] += time.perf_counter() - _t
        os.replace(self.path + ".tmp", self.path)


TOPKEY_SAMPLE = 2000


def file_sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def process_hour(args):
    path, lake = args
    t0 = time.perf_counter()
    m = FILE_RE.search(os.path.basename(path))
    start = datetime.fromisoformat(m.group(1)).replace(tzinfo=timezone.utc) + timedelta(hours=int(m.group(2)))
    key = f"dt={m.group(1)}/hour={int(m.group(2)):02d}"
    lo = (start - EPOCH) // timedelta(microseconds=1)
    hi = lo + 3600 * 10**6
    ST = stagetime.new()
    bronze = Sink(f"{lake}/bronze/events/{key}/part.parquet", BRONZE)
    silver = Sink(f"{lake}/silver/events/{key}/part.parquet", SILVER)
    prs = Sink(f"{lake}/silver/pull_requests/{key}/part.parquet", PR)
    for _s in (bronze, silver, prs):
        _s.st = ST
    qpath = f"{lake}/quarantine/{key}/rejects.jsonl"
    os.makedirs(os.path.dirname(qpath), exist_ok=True)
    rep = {"file": os.path.basename(path), "key": key, "sha256": file_sha(path), "bytes": os.path.getsize(path),
           "lines_in": 0, "rows_ok": 0, "dup_in_file": 0, "quarantined": {}, "empty_actor_or_repo": 0, "org_null": 0,
           "pr_events": 0, "pr_closed": 0, "pr_closed_missing_features": 0, "type_counts": {}}
    top_keys, pr_keys = set(), set()
    PARSER = os.environ.get("BENCH_JSON_PARSER", "simdjson")   # parser swap: simdjson (production) | stdlib
    P = simdjson.Parser()
    seen = set()
    with gzip.open(path, "rb") as f, open(qpath + ".tmp", "wb") as qf:
        def quarantine(reason, line, eid=None, lineno=None):
            rep["quarantined"][reason] = rep["quarantined"].get(reason, 0) + 1
            qf.write(json.dumps({"reason": reason, "id": eid if isinstance(eid, str) else (str(eid) if isinstance(eid, int) else None),
                                 "line_no": lineno, "raw": line.decode("utf-8", "replace")}, ensure_ascii=False).encode("utf-8") + b"\n")
        lr = stagetime.Lines(f)
        clk = stagetime.Clock()
        while True:
            chunk = lr.next_chunk()
            ST["read_gunzip_s"] += clk.lap()
            parsed = []
            for _cur_line in chunk:
                line = _cur_line
                _n = rep["lines_in"] + 1 if line else rep["lines_in"]
                if not line:
                    parsed.append(None); continue
                rep["lines_in"] += 1
                o = None
                try:   # pysimdjson: strict UTF-8, rejects non-JSON; raises BIGINT_ERROR for integers wider than 64 bits (valid JSON)
                  if PARSER == "stdlib":
                      raise _StdlibParse()
                  o = P.parse(line)
                  if not isinstance(o, simdjson.Object):
                      raise ValueError("not an object")
                  ev = o.as_dict()
                except (_StdlibParse, ValueError) as e:
                  if not isinstance(e, _StdlibParse) and "BIGINT_ERROR" not in str(e):
                      parsed.append(("malformed_json", line, _n)); continue
                  try:   # documented fallback: stdlib json keeps arbitrary-precision integers exactly
                      o = None; ev = json.loads(line)
                      if not isinstance(ev, dict):
                          raise ValueError
                  except Exception:
                      parsed.append(("malformed_json", line, _n)); continue
    
                parsed.append((o, ev, line, _n))
            ST["parse_s"] += clk.lap()
            _wbefore = ST["write_parquet_s"]
            for _item in parsed:
                if _item is None:
                    continue
                if _item[0] == "malformed_json":   # deferred so quarantine keeps file order
                    quarantine("malformed_json", _item[1], lineno=_item[2]); continue
                o, ev, line, _n = _item
                if rep["lines_in"] <= TOPKEY_SAMPLE:
                    top_keys.update(ev.keys())
                try:
                    eid = int(ev["id"])
                    etype = ev["type"]; cat = ev["created_at"]
                    if not etype or not cat or not isinstance(etype, str):
                        raise ValueError
                except Exception:
                    quarantine("missing_required", line, ev.get("id"), lineno=_n); continue
                ts = to_us(cat)
                if ts is None:
                    quarantine("bad_timestamp", line, ev.get("id"), lineno=_n); continue
                if ts < lo or ts >= hi:
                    quarantine("out_of_window", line, ev.get("id"), lineno=_n); continue
                if eid in seen:
                    rep["dup_in_file"] += 1; continue
                seen.add(eid)
                rep["rows_ok"] += 1
                rep["type_counts"][etype] = rep["type_counts"].get(etype, 0) + 1
                actor = ev.get("actor") or {}; repo = ev.get("repo") or {}; org = ev.get("org")
                if not actor.get("login") or not repo.get("name"):
                    rep["empty_actor_or_repo"] += 1
                org_login = org.get("login", "") if isinstance(org, dict) else None
                if org_login is None:
                    rep["org_null"] += 1
                payload = ev.get("payload") or {}
                pel = o.get("payload") if (o is not None and payload) else None
                ptxt = pel.mini.decode("utf-8") if isinstance(pel, (simdjson.Object, simdjson.Array)) else json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
                bronze.add((eid, etype, ts, actor.get("id", 0), actor.get("login", ""), repo.get("id", 0), repo.get("name", ""),
                            org_login, bool(ev.get("public", False)), ptxt))
                action = as_str(payload.get("action")) if etype != "PushEvent" and isinstance(payload, dict) else None
                if etype == "PullRequestEvent":
                    p = payload.get("pull_request") or {}
                    if isinstance(p, dict):
                        pr_keys.update(p.keys())
                    rep["pr_events"] += 1
                    merged, add = as_bool(p.get("merged")), as_int(p.get("additions"))
                    prs.add((eid, ts, repo.get("name", ""), action, as_int(payload.get("number")), merged, add,
                             as_int(p.get("deletions")), as_int(p.get("changed_files")), as_int(p.get("commits")),
                             as_int(p.get("comments")), as_int(p.get("review_comments")), to_us(p.get("created_at")),
                             to_us(p.get("closed_at")), as_bool(p.get("draft")), as_str(p.get("author_association"))))
                    if action == "closed":
                        rep["pr_closed"] += 1
                        if merged is None or add is None:
                            rep["pr_closed_missing_features"] += 1
                silver.add((eid, etype, ts, actor.get("login", ""), repo.get("name", ""), org_login, action))

            ST["transform_validate_s"] += clk.lap() - (ST["write_parquet_s"] - _wbefore)   # sink flushes happen inside transform; counted as write only
            if lr.eof:
                break

    os.replace(qpath + ".tmp", qpath)
    rep["top_level_keys_sampled"] = sorted(top_keys)
    rep["pull_request_keys"] = sorted(pr_keys)
    _t = time.perf_counter()
    for s_ in (bronze, silver, prs):
        s_.close()
    ST["write_parquet_s"] += time.perf_counter() - _t
    rep["stage_times"] = ST
    rep["seconds"] = time.perf_counter() - t0
    return rep


def load_state(lake):
    try:
        return json.load(open(f"{lake}/_state.json"))
    except FileNotFoundError:
        return {"watermark": "", "loaded": {}, "pr_schema_baseline": []}


def write_json_atomic(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f, indent=1)
    os.replace(path + ".tmp", path)


def commit_hours(todo, reps, st, lake):
    """Sequential commit in hour order: drift vs baseline, DQ checks, dq.json, state + watermark."""
    failed = []
    for (path, start), rep in zip(todo, reps):
        if not st["pr_schema_baseline"] and rep["pull_request_keys"]:
            st["pr_schema_baseline"] = rep["pull_request_keys"]
        base, cur = set(st["pr_schema_baseline"]), set(rep["pull_request_keys"])
        rep["pr_keys_added_vs_baseline"] = sorted(cur - base)
        rep["pr_keys_removed_vs_baseline"] = sorted(base - cur)
        q = sum(rep["quarantined"].values())
        rep["checks"] = {
            "quarantine_rate_le_1pct": q <= 0.01 * rep["lines_in"],
            "empty_actor_repo_le_0.1pct": rep["empty_actor_or_repo"] <= 0.001 * rep["rows_ok"],
            "closed_pr_features_present_ge_95pct": rep["pr_closed"] == 0 or rep["pr_closed_missing_features"] <= 0.05 * rep["pr_closed"],
            "pr_schema_no_removed_keys": not rep["pr_keys_removed_vs_baseline"],
        }
        rep["pr_ok"] = rep["checks"]["closed_pr_features_present_ge_95pct"]
        if not rep["pr_ok"]:
            failed.append(rep["key"])
        write_json_atomic(f"{lake}/_dq/{rep['key']}/dq.json", rep)
        st["loaded"][rep["file"]] = {"sha256": rep["sha256"], "key": rep["key"], "rows_ok": rep["rows_ok"], "pr_ok": rep["pr_ok"],
                                     "loaded_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
        end = (start + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        if end > st["watermark"]:
            st["watermark"] = end
        write_json_atomic(f"{lake}/_state.json", st)
    return failed


def fsync_tree(root, since):
    """contract: every output file and directory is fsynced before the process exits."""
    for d, _, files in os.walk(root):
        for fn in files:
            p = os.path.join(d, fn)
            if os.stat(p).st_mtime >= since:
                fd = os.open(p, os.O_RDONLY); os.fsync(fd); os.close(fd)
        fd = os.open(d, os.O_RDONLY); os.fsync(fd); os.close(fd)


def build_gold(lake):
    ev_files = sorted(glob.glob(f"{lake}/silver/events/dt=*/hour=*/part.parquet"))
    ev = (pl.concat([pl.scan_parquet(f).select("id", "type", "repo_name", "created_at") for f in ev_files])
          .unique(subset="id", keep="first", maintain_order=True)).collect()
    t = pl.col("type")
    repo = (ev.group_by("repo_name").agg(
        (t == "PushEvent").sum().cast(pl.Int64).alias("push"), (t == "PullRequestEvent").sum().cast(pl.Int64).alias("pr"),
        (t == "IssuesEvent").sum().cast(pl.Int64).alias("issues"), (t == "IssueCommentEvent").sum().cast(pl.Int64).alias("comment"),
        (t == "WatchEvent").sum().cast(pl.Int64).alias("watch"), (t == "ForkEvent").sum().cast(pl.Int64).alias("fork"),
        pl.len().cast(pl.Int64).alias("total")).sort("repo_name"))
    os.makedirs(f"{lake}/gold", exist_ok=True)
    repo.write_parquet(f"{lake}/gold/repo_activity.parquet", compression="zstd", compression_level=ZSTD_LEVEL, row_group_size=BATCH)
    (ev.group_by(pl.col("created_at").dt.truncate("1m").alias("minute")).agg(pl.len().cast(pl.Int64).alias("events"))
       .sort("minute").write_parquet(f"{lake}/gold/minute_rates.parquet", compression="zstd", compression_level=ZSTD_LEVEL, row_group_size=BATCH))
    pr_files = []
    for f in sorted(glob.glob(f"{lake}/silver/pull_requests/dt=*/hour=*/part.parquet")):
        key = os.path.relpath(os.path.dirname(f), f"{lake}/silver/pull_requests")
        if json.load(open(f"{lake}/_dq/{key}/dq.json"))["pr_ok"]:
            pr_files.append(f)
    ints = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"]
    if not pr_files:   # 2026-12-17: every hour failed the PR feature check (faults 10%): empty pr_features with the frozen schema instead of a crash
        sch = pl.scan_parquet(sorted(glob.glob(f"{lake}/silver/pull_requests/dt=*/hour=*/part.parquet"))[0]).collect_schema()
        empty = pl.DataFrame(schema={"id": pl.Int64, "repo_name": sch["repo_name"], "merged": pl.Boolean, **{c: pl.Int64 for c in ints},
                                     "hours_open": pl.Float64, "hour": pl.Int32, "repo_events": pl.Int64, "is_member": pl.Boolean, "draft": pl.Boolean})
        empty.write_parquet(f"{lake}/gold/pr_features.parquet", compression="zstd", compression_level=ZSTD_LEVEL, row_group_size=BATCH)
        return {"events_in": sum(pl.scan_parquet(f).select(pl.len()).collect().item() for f in ev_files),
                "events_deduped": ev.height, "repos": repo.height, "pr_features": 0}
    pr = (pl.concat([pl.scan_parquet(f) for f in pr_files])
          .filter((pl.col("action") == "closed") & pl.all_horizontal(pl.col(c).is_not_null() for c in ["merged", "pr_created_at", "pr_closed_at"] + ints))
          .unique(subset="id", keep="first", maintain_order=True)
          .join(repo.lazy().select("repo_name", pl.col("total").alias("repo_events")), on="repo_name", how="left")
          .select("id", "repo_name", "merged", *ints,
                  ((pl.col("pr_closed_at") - pl.col("pr_created_at")).dt.total_microseconds() / 3.6e9).alias("hours_open"),
                  pl.col("created_at").dt.hour().cast(pl.Int32).alias("hour"),
                  pl.col("repo_events").fill_null(0),
                  pl.col("author_association").is_in(["OWNER", "MEMBER", "COLLABORATOR"]).fill_null(False).alias("is_member"),
                  pl.col("draft").fill_null(False))
          .sort("id").collect())
    pr.write_parquet(f"{lake}/gold/pr_features.parquet", compression="zstd", compression_level=ZSTD_LEVEL, row_group_size=BATCH)
    return {"events_in": sum(pl.scan_parquet(f).select(pl.len()).collect().item() for f in ev_files),
            "events_deduped": ev.height, "repos": repo.height, "pr_features": pr.height}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True); ap.add_argument("--lake", required=True)
    ap.add_argument("--workers", type=int, default=1); ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    t0 = time.perf_counter(); wall0 = time.time() - 1
    st = load_state(a.lake)
    todo, skipped = [], 0
    for f in sorted(glob.glob(f"{a.raw}/*.json.gz")):
        m = FILE_RE.search(os.path.basename(f))
        start = datetime.fromisoformat(m.group(1)).replace(tzinfo=timezone.utc) + timedelta(hours=int(m.group(2)))
        ent = st["loaded"].get(os.path.basename(f))
        if ent and not a.force and file_sha(f) == ent["sha256"]:
            skipped += 1
            continue
        todo.append((f, start))
    todo.sort(key=lambda x: x[1])
    reps = []
    if todo:
        if a.workers <= 1:
            reps = [process_hour((f, a.lake)) for f, _ in todo]
        else:
            with Pool(a.workers) as p:
                reps = p.map(process_hour, [(f, a.lake) for f, _ in todo], chunksize=1)
    t1 = time.perf_counter()
    failed = commit_hours(todo, reps, st, a.lake) if todo else []
    gold = build_gold(a.lake) if todo else {}
    fsync_tree(a.lake, wall0)
    t2 = time.perf_counter()
    print(json.dumps({"stage": "etl", "ok": True, "lang": "python", "workers": a.workers, "files_seen": len(todo) + skipped,
                      "files_loaded": len(todo), "files_skipped": skipped, "rows_ok": sum(r["rows_ok"] for r in reps),
                      "quarantined": sum(sum(r["quarantined"].values()) for r in reps), "dq_failed_hours": failed, "gold": gold,
                      "hours_s": t1 - t0, "gold_s": t2 - t1, "total_s": t2 - t0,
                      "json_parser": os.environ.get("BENCH_JSON_PARSER", "simdjson"),
                      "stage_times": dict(stagetime.merge(reps), gold_s=round(t2 - t1, 6), hours_wall_s=round(t1 - t0, 6),
                                          note="read/parse/transform/write are sums over hour workers (overlap in wall time); gold_s includes commit, gold and fsync")}))
