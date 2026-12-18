"""Dataset-agnostic verification core: canonical hashing, manifests, comparison. See SEMANTICS.md section 1.
Only numpy + pyarrow (no Polars, no DuckDB), so the verifier is independent of the reference implementation's engine."""
import glob, hashlib, json, os, tomllib
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

M64 = np.uint64
GOLD = M64(0x9E3779B97F4A7C15)


def mix64(x):
    """splitmix64 finalizer on a uint64 array (wrapping arithmetic)."""
    with np.errstate(over="ignore"):
        x = x + GOLD
        x = (x ^ (x >> M64(30))) * M64(0xBF58476D1CE4E5B9)
        x = (x ^ (x >> M64(27))) * M64(0x94D049BB133111EB)
        return x ^ (x >> M64(31))


def b2(data: bytes) -> int:
    return int.from_bytes(hashlib.blake2b(data, digest_size=8).digest(), "little")


NULL_CONST = M64(b2(b"\x00NULL"))
CANON_TYPES = {"int32", "int64", "bool", "string", "float64", "timestamp[us, tz=UTC]"}


def canon_type(t: pa.DataType) -> str:
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "string"
    if pa.types.is_boolean(t):
        return "bool"
    if pa.types.is_int32(t):
        return "int32"
    if pa.types.is_int64(t):
        return "int64"
    if pa.types.is_float64(t):
        return "float64"
    if pa.types.is_timestamp(t):
        return f"timestamp[{t.unit}, tz={t.tz}]" if t.tz else f"timestamp[{t.unit}]"
    return str(t)


def col_hash(col: pa.ChunkedArray, name: str, ctype: str) -> np.ndarray:
    salt = M64(b2(name.encode()))
    arr = col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col
    isnull = np.asarray(arr.is_null().to_numpy(zero_copy_only=False))
    if ctype == "string":
        d = arr.dictionary_encode()
        dic = d.dictionary.to_pylist()
        try:
            hs = np.array([b2(s.encode("utf-8", "strict")) for s in dic], dtype=np.uint64)
        except UnicodeEncodeError as e:  # lone surrogate etc.
            raise ValueError(f"column {name}: not valid UTF-8 ({e})")
        idx = np.asarray(d.indices.fill_null(0).to_numpy(zero_copy_only=False)).astype(np.int64)
        v = hs[idx] if len(hs) else np.zeros(len(idx), dtype=np.uint64)
    else:
        if ctype.startswith("timestamp") or ctype == "bool":
            arr = arr.cast(pa.int64()) if ctype.startswith("timestamp") else arr.cast(pa.int8()).cast(pa.int64())
        v = np.asarray(arr.fill_null(0).cast(pa.int64()).to_numpy(zero_copy_only=False)).astype(np.int64).view(np.uint64)
    v = np.where(isnull, NULL_CONST, v)
    return mix64(v ^ salt)


def digest_table(t: pa.Table, columns: list, exclude=()) -> dict:
    """order-independent digest: count, sum and xor of 64-bit row hashes. float64 columns and excluded columns are not hashed."""
    n = t.num_rows
    acc = np.zeros(n, dtype=np.uint64)
    for c in columns:
        if c["name"] in exclude or c["type"] == "float64" or c["name"] not in t.column_names:
            continue
        with np.errstate(over="ignore"):
            acc = acc + col_hash(t[c["name"]], c["name"], c["type"])
    rh = mix64(acc) if n else acc
    return {"rows": int(n), "sum": int(rh.sum(dtype=np.uint64)) if n else 0, "xor": int(np.bitwise_xor.reduce(rh)) if n else 0}


def load_spec(dataset_dir: str) -> dict:
    with open(os.path.join(dataset_dir, "dataset.toml"), "rb") as f:
        return tomllib.load(f)


def list_partitions(lake: str, table: dict):
    if table["partitioned"]:
        files = sorted(glob.glob(os.path.join(lake, table["name"], "dt=*", "hour=*", "part.parquet")))
        return [(os.path.relpath(os.path.dirname(f), os.path.join(lake, table["name"])), f) for f in files]
    f = os.path.join(lake, table["name"] + ".parquet")
    return [("", f)] if os.path.exists(f) else []


def payload_sample_idx(ids, payload_col, mod):
    """Rows whose payload is compared: id % mod == 0, plus EVERY row carrying an integer literal of 19+ digits (lossy parsers cannot hide)."""
    big = np.asarray(pc.match_substring_regex(payload_col, r"[:,\[][0-9]{19,}[,}\]]").fill_null(False).to_numpy(zero_copy_only=False))
    return np.nonzero((ids % mod == 0) | big)[0]


def canon_payload(s: str) -> bytes:
    # stdlib json on purpose: integers keep arbitrary precision (orjson would silently turn 123456789012345678901234567890 into a float)
    return json.dumps(json.loads(s), sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def table_manifest(lake: str, table: dict, float_dir: str = None) -> dict:
    cols = table["column"]
    m = {"schema": None, "rows": 0, "partitions": {}, "errors": [], "float_cols": [c["name"] for c in cols if c["type"] == "float64"]}
    tot = [0, 0, 0]
    floats = []
    pay_n, pay_sum = 0, 0
    for part, f in list_partitions(lake, table):
        try:
            t = pq.read_table(f)
        except Exception as e:
            m["errors"].append(f"{part or table['name']}: unreadable parquet: {e}")
            continue
        sch = [[n, canon_type(t.schema.field(n).type)] for n in t.column_names]
        if m["schema"] is None:
            m["schema"] = sch
        elif m["schema"] != sch:
            m["errors"].append(f"{part}: schema differs between partitions")
        try:
            d = digest_table(t, cols, exclude=table.get("hash_exclude", []))
        except ValueError as e:
            m["errors"].append(f"{part}: {e}"); continue
        m["partitions"][part or "_"] = d
        tot[0] += d["rows"]; tot[1] = (tot[1] + d["sum"]) % (1 << 64); tot[2] ^= d["xor"]
        if m["float_cols"] and float_dir is not None:
            floats.append(t.select([table["key"]] + m["float_cols"]))
        pc_ = table.get("payload_column")
        if pc_ and pc_ in t.column_names:
            mod = table.get("payload_sample_mod", 97)
            ids = np.asarray(t[table["key"]].to_numpy(zero_copy_only=False))
            sel = payload_sample_idx(ids, t[pc_], mod)
            for i in sel:
                pay_n += 1
                pay_sum = (pay_sum + b2(str(int(ids[i])).encode() + b"\x00" + canon_payload(t[pc_][int(i)].as_py()))) % (1 << 64)
    m["rows"], m["sum"], m["xor"] = tot[0], tot[1], tot[2]
    if table.get("payload_column"):
        m["payload_sample"] = {"n": pay_n, "sum": pay_sum}
    if floats and float_dir is not None:
        os.makedirs(float_dir, exist_ok=True)
        ft = pa.concat_tables(floats).sort_by(table["key"])
        pq.write_table(ft, os.path.join(float_dir, table["name"].replace("/", "__") + ".parquet"))
    return m


def read_json_dir(lake, sub):
    out = {}
    for f in sorted(glob.glob(os.path.join(lake, sub, "dt=*", "hour=*", "dq.json"))):
        key = os.path.relpath(os.path.dirname(f), os.path.join(lake, sub))
        out[key] = json.load(open(f))
    return out


def read_quarantine(lake):
    """{partition: [(line_no, reason, id), ...]} from quarantine/dt=*/hour=*/rejects.jsonl (raw text is NOT compared)."""
    out = {}
    for f in sorted(glob.glob(os.path.join(lake, "quarantine", "dt=*", "hour=*", "rejects.jsonl"))):
        key = os.path.relpath(os.path.dirname(f), os.path.join(lake, "quarantine"))
        rows = []
        for ln in open(f, encoding="utf-8", errors="replace"):
            if ln.strip():
                d = json.loads(ln); rows.append((int(d["line_no"]), d["reason"], d.get("id")))
        if rows:
            out[key] = sorted(rows, key=lambda x: (x[0], x[1], x[2] or ""))
    return out


def build_manifest(spec: dict, lake: str, float_dir: str = None) -> dict:
    man = {"tables": {}, "dq": {}, "state": None, "lake": os.path.abspath(lake)}
    for t in spec["table"]:
        man["tables"][t["name"]] = table_manifest(lake, t, float_dir)
    man["quarantine"] = {k: v for k, v in read_quarantine(lake).items()}
    dqd = spec["dq"]
    for key, rep in read_json_dir(lake, dqd["dir"]).items():
        man["dq"][key] = {k: rep.get(k) for k in dqd["compare_fields"]}
    sf = os.path.join(lake, dqd["state_file"])
    if os.path.exists(sf):
        st = json.load(open(sf))
        man["state"] = {"watermark": st.get("watermark"), "pr_schema_baseline": st.get("pr_schema_baseline"),
                        "loaded": {k: {"sha256": v.get("sha256"), "rows_ok": v.get("rows_ok"), "pr_ok": v.get("pr_ok")} for k, v in st.get("loaded", {}).items()}}
    return man


def norm(v):
    if v in (None, [], {}):
        return None
    if isinstance(v, list):
        return sorted(v) if all(isinstance(x, str) for x in v) else v
    return v


def compare_manifests(spec, cand, ref, ref_floats_dir=None, cand_lake=None, label="ref", dq_fields=None, skip_dq=False):
    """Return a list of {name,status,detail}. status PASS|FAIL."""
    res = []
    def add(name, ok, detail=""):
        res.append({"name": f"{label}: {name}", "status": "PASS" if ok else "FAIL", "detail": detail})
    for t in spec["table"]:
        n = t["name"]; c, r = cand["tables"].get(n), ref["tables"].get(n)
        if c is None or r is None:
            add(f"{n} present", False, "missing in candidate or reference"); continue
        add(f"{n} readable", not c["errors"], "; ".join(c["errors"][:3]))
        if c["schema"] is not None and r["schema"] is not None:
            want = [[x["name"], x["type"]] for x in t["column"]]
            add(f"{n} schema == contract", c["schema"] == want, f"got {c['schema']}" if c["schema"] != want else "")
        add(f"{n} row count", c["rows"] == r["rows"], f"{c['rows']} vs {r['rows']}")
        add(f"{n} partitions", sorted(c["partitions"]) == sorted(r["partitions"]), "")
        bad = [p for p in r["partitions"] if c["partitions"].get(p) != r["partitions"][p]]
        add(f"{n} row hashes (order-independent)", (c["sum"], c["xor"]) == (r["sum"], r["xor"]) and not bad,
            f"{len(bad)} partitions differ: {bad[:3]}" if bad else "")
        if "payload_sample" in r:
            add(f"{n} payload canonical-JSON sample", c.get("payload_sample") == r["payload_sample"], f"{c.get('payload_sample')} vs {r['payload_sample']}")
        if r["float_cols"] and ref_floats_dir and cand_lake:
            add(f"{n} float columns (rel 1e-9)", *float_compare(t, cand_lake, ref_floats_dir))
    if "quarantine" in ref and "quarantine" in cand:
        add("quarantined (line_no, reason, id) identical", [(k, [list(x) for x in v]) for k, v in sorted(cand["quarantine"].items())] == [(k, [list(x) for x in v]) for k, v in sorted(ref["quarantine"].items())],
            f"{sum(len(v) for v in cand['quarantine'].values())} vs {sum(len(v) for v in ref['quarantine'].values())} rejected lines")
    if not skip_dq:
        fields = dq_fields or spec["dq"]["compare_fields"]
        add("dq partitions", sorted(cand["dq"]) == sorted(ref["dq"]), "")
        diffs = []
        for k, rr in ref["dq"].items():
            cc = cand["dq"].get(k)
            if cc is None: continue
            for f in fields:
                if f in ("checks",):
                    if (cc.get(f) or {}) != (rr.get(f) or {}): diffs.append((k, f))
                elif norm(cc.get(f)) != norm(rr.get(f)):
                    diffs.append((k, f))
        add("dq reports (contract fields)", not diffs, f"{len(diffs)} diffs, e.g. {diffs[:4]}")
        cs, rs = cand.get("state"), ref.get("state")
        add("state file", cs is not None and rs is not None and cs["watermark"] == rs["watermark"] and cs["loaded"] == rs["loaded"]
            and norm(cs["pr_schema_baseline"]) == norm(rs["pr_schema_baseline"]), "")
    return res


def float_compare(table, lake, fdir, rtol=1e-9):
    ref = pq.read_table(os.path.join(fdir, table["name"].replace("/", "__") + ".parquet"))
    cols = [c["name"] for c in table["column"] if c["type"] == "float64"]
    f = os.path.join(lake, table["name"] + ".parquet")
    cand = pq.read_table(f).select([table["key"]] + cols).sort_by(table["key"])
    if cand.num_rows != ref.num_rows or not cand[table["key"]].equals(ref[table["key"]]):
        return False, "key sets differ"
    worst = 0.0
    for c in cols:
        a, b = np.asarray(cand[c].to_numpy(zero_copy_only=False), dtype=float), np.asarray(ref[c].to_numpy(zero_copy_only=False), dtype=float)
        if not (np.isfinite(a).all() and np.isfinite(b).all()):
            return False, f"{c}: NaN/Inf present"
        denom = np.maximum(np.maximum(np.abs(a), np.abs(b)), 1e-300)
        worst = max(worst, float(np.max(np.abs(a - b) / denom)) if len(a) else 0.0)
    return worst <= rtol, f"max rel diff {worst:.2e}"
