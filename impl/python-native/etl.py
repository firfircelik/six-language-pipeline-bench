"""Python LANGUAGE-NATIVE reference row (DECISIONS D1): CPython stdlib json + pure-Python transforms.
Parquet is read/written with pyarrow only as the format codec (no pyarrow compute, no Polars, no numpy).
Same rules as impl/python/etl.py (production track)."""
import argparse, gzip, hashlib, json, os, re, sys, time, glob
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stagetime  # stage attribution (2026-12-17)
from datetime import datetime, timezone, timedelta
from multiprocessing import Pool
import pyarrow as pa                      # format codec only
import pyarrow.parquet as pq              # format codec only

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
GOLD_REPO = pa.schema([("repo_name", pa.string()), ("push", pa.int64()), ("pr", pa.int64()), ("issues", pa.int64()),
                       ("comment", pa.int64()), ("watch", pa.int64()), ("fork", pa.int64()), ("total", pa.int64())])
GOLD_MIN = pa.schema([("minute", TS), ("events", pa.int64())])
GOLD_PRF = pa.schema([("id", pa.int64()), ("repo_name", pa.string()), ("merged", pa.bool_()), ("additions", pa.int64()),
                      ("deletions", pa.int64()), ("changed_files", pa.int64()), ("commits", pa.int64()), ("comments", pa.int64()),
                      ("review_comments", pa.int64()), ("hours_open", pa.float64()), ("hour", pa.int32()), ("repo_events", pa.int64()),
                      ("is_member", pa.bool_()), ("draft", pa.bool_())])
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
BATCH = 65536
ZSTD_LEVEL = 3
FILE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$")
TOPKEY_SAMPLE = 2000


def reject_const(s):
    raise ValueError("non-standard JSON constant " + s)   # NaN/Infinity are not JSON (strict parsers reject them)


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
    return v if isinstance(v, int) and not isinstance(v, bool) and I64_MIN <= v <= I64_MAX else None


def as_bool(v):
    return v if isinstance(v, bool) else None


def as_str(v):
    return v if isinstance(v, str) else None


def write_table(path, schema, cols):
    """format codec: pyarrow writes the Parquet file (zstd 3, row groups of 65,536)."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table({f.name: cols[i] for i, f in enumerate(schema)}, schema=schema), path + ".tmp",
                   compression="zstd", compression_level=ZSTD_LEVEL, row_group_size=BATCH)
    os.replace(path + ".tmp", path)


class Sink:
    st = None

    def __init__(self, path, schema):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.path, self.schema = path, schema
        self.w = pq.ParquetWriter(path + ".tmp", schema, compression="zstd", compression_level=ZSTD_LEVEL)
        self.cols = [[] for _ in schema]
        self.n = 0

    def add(self, row):
        for c, v in zip(self.cols, row):
            c.append(v)
        self.n += 1
        if self.n >= BATCH:
            self.flush()

    def flush(self):
        if self.n:
            _t = time.perf_counter()
            self.w.write_table(pa.table(self.cols, schema=self.schema))
            self.cols = [[] for _ in self.cols]
            self.n = 0
            if self.st is not None:
                self.st["write_parquet_s"] += time.perf_counter() - _t

    def close(self):
        self.flush()
        _t = time.perf_counter()
        self.w.close()
        if self.st is not None:
            self.st["write_parquet_s"] += time.perf_counter() - _t
        os.replace(self.path + ".tmp", self.path)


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
    PARSER = os.environ.get("BENCH_JSON_PARSER", "stdlib")   # parser swap: stdlib (language-native default) | simdjson
    if PARSER == "simdjson":
        import simdjson
        _sp = simdjson.Parser()
    qpath = f"{lake}/quarantine/{key}/rejects.jsonl"
    os.makedirs(os.path.dirname(qpath), exist_ok=True)
    rep = {"file": os.path.basename(path), "key": key, "sha256": file_sha(path), "bytes": os.path.getsize(path),
           "lines_in": 0, "rows_ok": 0, "dup_in_file": 0, "quarantined": {}, "empty_actor_or_repo": 0, "org_null": 0,
           "pr_events": 0, "pr_closed": 0, "pr_closed_missing_features": 0, "type_counts": {}}
    top_keys, pr_keys = set(), set()
    seen = set()
    dumps = json.dumps
    with gzip.open(path, "rb") as f, open(qpath + ".tmp", "wb") as qf:
        def quarantine(reason, line, eid=None, lineno=None):
            rep["quarantined"][reason] = rep["quarantined"].get(reason, 0) + 1
            qf.write(dumps({"reason": reason, "id": eid if isinstance(eid, str) else (str(eid) if isinstance(eid, int) else None),
                            "line_no": rep["lines_in"] if lineno is None else lineno, "raw": line.decode("utf-8", "replace")}, ensure_ascii=False).encode("utf-8") + b"\n")
        lr = stagetime.Lines(f)
        clk = stagetime.Clock()
        while True:
            chunk = lr.next_chunk()
            ST["read_gunzip_s"] += clk.lap()
            parsed = []
            for line in chunk:
                if not line:
                    continue
                rep["lines_in"] += 1
                _n = rep["lines_in"]
                try:
                    if PARSER == "simdjson":
                        try:
                            o = _sp.parse(line)
                            if not isinstance(o, simdjson.Object):
                                raise ValueError("not an object")
                            ev = o.as_dict()
                        except ValueError as e:
                            if "BIGINT_ERROR" not in str(e):
                                raise
                            ev = json.loads(line.decode("utf-8"), parse_constant=reject_const)
                            if not isinstance(ev, dict):
                                raise ValueError("not an object")
                    else:
                        ev = json.loads(line.decode("utf-8"), parse_constant=reject_const)   # strict UTF-8; arbitrary-precision ints
                        if not isinstance(ev, dict):
                            raise ValueError("not an object")
                except Exception:
                    parsed.append((None, line, _n)); continue
                parsed.append((ev, line, _n))
            ST["parse_s"] += clk.lap()
            _wbefore = ST["write_parquet_s"]
            for ev, line, _n in parsed:
                if ev is None:
                    quarantine("malformed_json", line, lineno=_n); continue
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
                ptxt = dumps(payload, separators=(",", ":"), ensure_ascii=False)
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
            ST["transform_validate_s"] += clk.lap() - (ST["write_parquet_s"] - _wbefore)
            if lr.eof:
                break

    os.replace(qpath + ".tmp", qpath)
    for s_ in (bronze, silver, prs):
        s_.close()
    rep["stage_times"] = ST
    rep["top_level_keys_sampled"] = sorted(top_keys)
    rep["pull_request_keys"] = sorted(pr_keys)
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
    for d, _, files in os.walk(root):
        for fn in files:
            p = os.path.join(d, fn)
            if os.stat(p).st_mtime >= since:
                fd = os.open(p, os.O_RDONLY); os.fsync(fd); os.close(fd)
        fd = os.open(d, os.O_RDONLY); os.fsync(fd); os.close(fd)


def cols_of(path, names):
    t = pq.read_table(path, columns=names)          # format codec: decode only
    return [t.column(n).to_pylist() for n in names]


def read_pr(path):
    names = ["id", "repo_name", "action", "merged", "additions", "deletions", "changed_files", "commits", "comments",
             "review_comments", "pr_created_at", "pr_closed_at", "created_at", "author_association", "draft"]
    return cols_of(path, names)


def build_gold(lake, workers):
    ev_files = sorted(glob.glob(f"{lake}/silver/events/dt=*/hour=*/part.parquet"))
    ids, types, repos, tss = [], [], [], []
    for f in ev_files:
        a, b, c, d = cols_of(f, ["id", "type", "repo_name", "created_at"])
        ids += a; types += b; repos += c; tss += d
    events_in = len(ids)
    seen = set(); keep = []
    for i, e in enumerate(ids):                      # unique(id) keep first, in file order
        if e not in seen:
            seen.add(e); keep.append(i)
    agg = {}
    minutes = {}
    idx = {"PushEvent": 0, "PullRequestEvent": 1, "IssuesEvent": 2, "IssueCommentEvent": 3, "WatchEvent": 4, "ForkEvent": 5}
    for i in keep:
        r = agg.get(repos[i])
        if r is None:
            r = agg[repos[i]] = [0] * 7
        j = idx.get(types[i])
        if j is not None:
            r[j] += 1
        r[6] += 1
        mn = tss[i].replace(second=0, microsecond=0)
        minutes[mn] = minutes.get(mn, 0) + 1
    names = sorted(agg)
    os.makedirs(f"{lake}/gold", exist_ok=True)
    write_table(f"{lake}/gold/repo_activity.parquet", GOLD_REPO, [names] + [[agg[n][k] for n in names] for k in range(7)])
    mk = sorted(minutes)
    write_table(f"{lake}/gold/minute_rates.parquet", GOLD_MIN, [mk, [minutes[k] for k in mk]])
    pr_files = []
    for f in sorted(glob.glob(f"{lake}/silver/pull_requests/dt=*/hour=*/part.parquet")):
        key = os.path.relpath(os.path.dirname(f), f"{lake}/silver/pull_requests")
        if json.load(open(f"{lake}/_dq/{key}/dq.json"))["pr_ok"]:
            pr_files.append(f)
    if workers > 1 and len(pr_files) > 1:
        with Pool(workers) as p:
            parts = p.map(read_pr, pr_files)
    else:
        parts = [read_pr(f) for f in pr_files]
    P = [sum((pt[k] for pt in parts), []) for k in range(15)]
    ints = [4, 5, 6, 7, 8, 9]
    seenp = set(); rows = []
    for i in range(len(P[0])):
        if P[2][i] != "closed" or P[3][i] is None or P[10][i] is None or P[11][i] is None or any(P[k][i] is None for k in ints):
            continue
        pid = P[0][i]
        if pid in seenp:
            continue
        seenp.add(pid)
        rows.append(i)
    rows.sort(key=lambda i: P[0][i])
    out = [[] for _ in GOLD_PRF]
    for i in rows:
        rn = P[1][i]
        out[0].append(P[0][i]); out[1].append(rn); out[2].append(P[3][i])
        for k, c in enumerate(ints):
            out[3 + k].append(P[c][i])
        out[9].append((P[11][i] - P[10][i]) / timedelta(hours=1))
        out[10].append(P[12][i].hour)
        out[11].append(agg[rn][6] if rn in agg else 0)
        out[12].append(P[13][i] in ("OWNER", "MEMBER", "COLLABORATOR"))
        out[13].append(bool(P[14][i]))
    write_table(f"{lake}/gold/pr_features.parquet", GOLD_PRF, out)
    return {"events_in": events_in, "events_deduped": len(keep), "repos": len(names), "pr_features": len(rows)}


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
    gold = build_gold(a.lake, a.workers) if todo else {}
    fsync_tree(a.lake, wall0)
    t2 = time.perf_counter()
    print(json.dumps({"stage": "etl", "ok": True, "lang": "python-native", "workers": a.workers, "files_seen": len(todo) + skipped,
                      "files_loaded": len(todo), "files_skipped": skipped, "rows_ok": sum(r["rows_ok"] for r in reps),
                      "quarantined": sum(sum(r["quarantined"].values()) for r in reps), "dq_failed_hours": failed, "gold": gold,
                      "hours_s": t1 - t0, "gold_s": t2 - t1, "total_s": t2 - t0,
                      "json_parser": os.environ.get("BENCH_JSON_PARSER", "stdlib"),
                      "stage_times": dict(stagetime.merge(reps), gold_s=round(t2 - t1, 6), hours_wall_s=round(t1 - t0, 6),
                                          note="read/parse/transform/write are sums over hour workers (overlap in wall time); gold_s includes commit, gold and fsync")}))
