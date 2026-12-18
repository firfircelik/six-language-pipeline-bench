"""Fault-injection fixture v2 (published fault list: datasets/gharchive/FAULTS.md). Deterministic (seed 42).
Writes data/faults/2025-09-03-11.json.gz and data/faults/expected.json (the independent oracle for quarantine + dedupe:
line numbers are 1-based among NON-EMPTY lines of the final file)."""
import gzip, json, os, random, sys
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
raw = os.path.join(ROOT, "data/raw"); out = os.path.join(ROOT, "data/faults")
rng = random.Random(42)
real = []
with gzip.open(f"{raw}/2025-09-03-11.json.gz", "rt", encoding="utf-8") as f:
    for i, l in enumerate(f):
        if i >= 20000: break
        real.append(l.rstrip("\n"))
with gzip.open(f"{raw}/2025-09-03-10.json.gz", "rt", encoding="utf-8") as f:
    late = [next(f).rstrip("\n") for _ in range(3)]
pr_idx = next(i for i, l in enumerate(real) if '"type":"PullRequestEvent"' in l and '"action":"closed"' in l and i > 100)
injected = []  # (line_text_or_bytes, tag, expected_reason or None, id or None)
def J(d): return json.dumps(d, separators=(",", ":"))
for i in (5, 50, 500):                                          # F1 truncated
    injected.append((real[i][: len(real[i]) // 2], "F1", "malformed_json", None))
bad = real[7].encode("utf-8")                                    # F2 invalid UTF-8 inside a string value
k = bad.index(b'"login":"') + 9
injected.append((bad[:k] + b"\xff\xfe" + bad[k:], "F2", "malformed_json", None))
injected.append(("[1,2,3]", "F3", "malformed_json", None))        # F3 valid JSON, not an object
for i in (6, 60):                                                # F4 missing id
    d = json.loads(real[i]); del d["id"]; injected.append((J(d), "F4", "missing_required", None))
d = json.loads(real[8]); d["id"] = "abc"; injected.append((J(d), "F5", "missing_required", "abc"))   # F5 id not an integer
d = json.loads(real[9]); del d["type"]; injected.append((J(d), "F6", "missing_required", str(d["id"])))  # F6 missing type
d = json.loads(real[11]); d["id"] = "990000000001"; d["created_at"] = "03/09/2025 11:00"; injected.append((J(d), "F7", "bad_timestamp", "990000000001"))
for l in late:                                                   # F8 late record (hour 10) in hour-11 file
    injected.append((l, "F8", "out_of_window", str(json.loads(l)["id"])))
d = json.loads(real[12]); d["id"] = "990000000002"; d["created_at"] = "2025-09-03T12:00:00Z"; injected.append((J(d), "F9", "out_of_window", "990000000002"))
for i in (10, 100, 1000):                                        # F10 exact duplicate lines
    injected.append((real[i], "F10", None, None))
d = json.loads(real[13]); d["actor"]["login"] = "DIFFERENT-LOGIN"; injected.append((J(d), "F11", None, None))  # F11 same id, different content: first wins
d = json.loads(real[pr_idx]); d["id"] = "990000000003"
d["payload"]["pull_request"]["additions"] = 123456789012345678901234567890                                   # F12 big integer (valid JSON)
injected.append((json.dumps(d, separators=(",", ":")), "F12", "KEEP", "990000000003"))
items = [(l, None, None, None) for l in real] + injected
rng.shuffle(items)
os.makedirs(out, exist_ok=True)
exp = {"quarantine": [], "dup_lines": [], "keep_bigint_id": "990000000003", "rows_ok": 0, "lines_in": len(items)}
seen = set(); lines = []
for n, (l, tag, reason, id_) in enumerate(items, 1):
    b = l if isinstance(l, bytes) else l.encode("utf-8")
    lines.append(b)
    if tag and reason and reason != "KEEP":
        exp["quarantine"].append({"line_no": n, "reason": reason, "id": id_, "tag": tag})
    elif tag in ("F10", "F11"):
        exp["dup_lines"].append(n)
exp["quarantine"].sort(key=lambda x: x["line_no"])
# rows_ok: all real + F12 minus dups; but a duplicate may precede its original after shuffling, then the 'original' is the dup.
# the expected count of unique valid ids is order independent:
valid_ids = set()
for l, tag, reason, id_ in items:
    if tag and reason and reason != "KEEP": continue
    valid_ids.add(json.loads(l)["id"])
exp["rows_ok"] = len(valid_ids); exp["dup_in_file"] = 4
exp["reason_counts"] = {}
for q in exp["quarantine"]: exp["reason_counts"][q["reason"]] = exp["reason_counts"].get(q["reason"], 0) + 1
with gzip.open(f"{out}/2025-09-03-11.json.gz", "wb") as f:
    f.write(b"\n".join(lines) + b"\n")
json.dump(exp, open(f"{out}/expected.json", "w"), indent=1)
print(json.dumps({"lines": len(items), "rows_ok_expected": exp["rows_ok"], "reasons": exp["reason_counts"], "dups": 4}))
