"""Iceberg stage (contract v1) with PyIceberg: SQLite SQL catalog, local filesystem warehouse.
snapshot 1 = first floor(n/2) rows of gold/pr_features (ordered by id) WITHOUT column draft; add optional boolean draft;
snapshot 2 = remaining rows WITH draft."""
import argparse, json, os, shutil, time
t0 = time.perf_counter()
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import BooleanType

ap = argparse.ArgumentParser()
ap.add_argument("--lake", required=True); ap.add_argument("--out", required=True); ap.add_argument("--workers", type=int, default=1)
a = ap.parse_args()
out = os.path.abspath(a.out)
shutil.rmtree(out, ignore_errors=True); os.makedirs(out + "/warehouse")
full = pq.read_table(os.path.join(a.lake, "gold/pr_features.parquet")).sort_by("id")
n = full.num_rows; half = n // 2
cols1 = [c for c in full.column_names if c != "draft"]
part1, part2 = full.slice(0, half).select(cols1), full.slice(half)
cat = SqlCatalog("local", uri=f"sqlite:///{out}/catalog.db", warehouse=f"file://{out}/warehouse")
cat.create_namespace("gold")
tbl = cat.create_table("gold.pr_features", schema=part1.schema)
tbl.append(part1)
snap1 = tbl.current_snapshot().snapshot_id
with tbl.update_schema() as u:
    u.add_column("draft", BooleanType(), doc="added later: schema evolution")
tbl = cat.load_table("gold.pr_features")
tbl.append(part2)
tbl = cat.load_table("gold.pr_features")
cur = tbl.scan().to_arrow(); old = tbl.scan(snapshot_id=snap1).to_arrow()
res = {"stage": "iceberg", "ok": True, "rows_source": n, "snapshot1_rows": half, "snapshot2_rows": n - half, "rows_current": cur.num_rows,
       "cols_current": cur.num_columns, "rows_snapshot1": old.num_rows, "cols_snapshot1": old.num_columns,
       "draft_nulls_after_evolution": cur.column("draft").null_count, "snapshots": len(tbl.metadata.snapshots),
       "metadata_location": tbl.metadata_location.replace("file://", ""), "seconds": time.perf_counter() - t0}
json.dump(res, open(out + "/_result.json", "w"), indent=1)
print(json.dumps({"stage": "iceberg", "ok": True, "seconds": res["seconds"]}))
