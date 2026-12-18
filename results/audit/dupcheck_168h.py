# Read-only audit helper: count lines and duplicate ids in the 168 h scale input.
import json, gzip, collections, datetime as dt, os
ROOT = "/workspace/go-data-lab"
start = dt.datetime(2025, 9, 3)
tot = 0; dups = []; per_hour = {}
for i in range(168):
    t = start + dt.timedelta(hours=i); n = f"{t:%Y-%m-%d}-{t.hour}.json.gz"
    c = collections.Counter(); lines = 0; raw = {}
    with gzip.open(os.path.join(ROOT, "data/scale", n), "rb") as g:
        for l in g:
            if not l.strip(): continue
            lines += 1
            try: idv = json.loads(l).get("id")
            except Exception: idv = None
            c[idv] += 1
            raw.setdefault(idv, []).append(l)
    tot += lines; per_hour[n] = lines
    d = [(x, v, len(set(raw[x])) == 1) for x, v in c.items() if v > 1]
    if d: dups.append((n, lines, d))
m = json.load(open(os.path.join(ROOT, "results/data_manifest.json")))
out = {"total_lines_168h": tot, "lines_12h_manifest": sum(x["lines"] for x in m),
       "dup_files": [{"file": d[0], "lines": d[1], "dups": [{"id": x, "count": v, "byte_identical": b} for x, v, b in d[2]]} for d in dups],
       "per_hour_lines": per_hour}
out["dup_extra_rows"] = sum(x["count"] - 1 for f in out["dup_files"] for x in f["dups"])
json.dump(out, open(os.path.join(ROOT, "results/audit/dupcheck_168h.json"), "w"), indent=1)
print(json.dumps({k: v for k, v in out.items() if k != "per_hour_lines"}))
