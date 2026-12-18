"""Build a fault-injection fixture from REAL GH Archive lines (labelled: injected faults are synthetic).
Output: data/faults/2025-09-03-11.json.gz = first 20,000 real lines of hour 11 + injected faults."""
import gzip, json, random
rng = random.Random(42)
real11 = []
with gzip.open("data/raw/2025-09-03-11.json.gz", "rt") as f:
    for i, l in enumerate(f):
        if i >= 20000: break
        real11.append(l.rstrip("\n"))
with gzip.open("data/raw/2025-09-03-10.json.gz", "rt") as f:
    real10 = [next(f).rstrip("\n") for _ in range(3)]
inj = []
inj += [real11[i][: len(real11[i]) // 2] for i in (5, 50, 500)]                      # 3 truncated -> malformed_json
for i in (6, 60):                                                                      # 2 missing id
    d = json.loads(real11[i]); del d["id"]; inj.append(json.dumps(d))
d = json.loads(real11[7]); d["id"] = "990000000001"; d["created_at"] = "03/09/2025 11:00"; inj.append(json.dumps(d))  # bad timestamp
inj += real10                                                                          # 3 late records from hour 10 -> out_of_window
inj += [real11[i] for i in (10, 100, 1000, 10000)]                                     # 4 duplicate event ids
lines = real11 + inj
rng.shuffle(lines)
import os; os.makedirs("data/faults", exist_ok=True)
with gzip.open("data/faults/2025-09-03-11.json.gz", "wt") as f:
    f.write("\n".join(lines) + "\n")
print(json.dumps({"real_lines": len(real11), "injected": {"malformed_json": 3, "missing_required": 2, "bad_timestamp": 1, "out_of_window": 3, "duplicates": 4}, "total_lines": len(lines)}))
