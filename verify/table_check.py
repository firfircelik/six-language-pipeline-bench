"""Open-table-format check (Iceberg), catalog-agnostic: reads the table through its latest metadata.json named in _result.json."""
import json, os
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import core


def check_iceberg(spec, out, canonical):
    from pyiceberg.table import StaticTable
    res = []
    def add(n, ok, d=""): res.append({"name": "iceberg: " + n, "status": "PASS" if ok else "FAIL", "detail": d})
    ice = spec["iceberg"]; rp = os.path.join(out, "_result.json")
    if not os.path.exists(rp):
        add("_result.json present", False); return res
    r = json.load(open(rp)); ml = r["metadata_location"]
    ml = ml if os.path.isabs(ml) else os.path.join(out, ml)
    try:
        t = StaticTable.from_metadata(ml)
    except Exception as e:
        add("table opens via PyIceberg (independent reader)", False, str(e)[:200]); return res
    add("table opens via PyIceberg (independent reader)", True)
    src = pq.read_table(os.path.join(canonical, ice["source"] + ".parquet")).sort_by("id")
    n = src.num_rows; half = n // 2
    snaps = sorted(t.metadata.snapshots, key=lambda s: s.timestamp_ms)
    add("two snapshots", len(snaps) == 2, f"{len(snaps)}")
    new = ice["new_column"]["name"]
    cur = t.scan().to_arrow()
    add("current rows/cols", cur.num_rows == n and cur.num_columns == src.num_columns, f"{cur.num_rows}x{cur.num_columns}")
    old = t.scan(snapshot_id=snaps[0].snapshot_id).to_arrow()
    add("time travel snapshot 1 rows/cols", old.num_rows == half and old.num_columns == src.num_columns - 1, f"{old.num_rows}x{old.num_columns}")
    cols = [{"name": c["name"], "type": c["type"]} for t_ in spec["table"] if t_["name"] == ice["source"] for c in t_["column"]]
    exp = src.set_column(src.column_names.index(new), new, pa.concat_arrays([pa.nulls(half, pa.bool_()), src[new].combine_chunks().slice(half)]))
    try:
        dc, de = core.digest_table(cur.select(src.column_names), cols), core.digest_table(exp, cols)
        add("current snapshot content == source (new column null for old rows)", dc == de, "")
    except Exception as e:
        add("current snapshot content", False, str(e)[:200])
    add("new column null count", cur[new].null_count == half, f"{cur[new].null_count}")
    return res
