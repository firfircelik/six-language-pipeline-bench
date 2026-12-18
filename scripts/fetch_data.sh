#!/usr/bin/env bash
# Download the exact GH Archive files used in this study and verify sha256 (see results/data_manifest.json).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/raw data/drift
for h in $(seq 0 11); do curl -sSfL -o data/raw/2025-09-03-$h.json.gz https://data.gharchive.org/2025-09-03-$h.json.gz; done
curl -sSfL -o data/drift/2026-12-02-15.json.gz https://data.gharchive.org/2026-12-02-15.json.gz
python3 - <<'PY'
import json, hashlib, os
for m in json.load(open("results/data_manifest.json")):
    p = ("data/drift/" if "note" in m else "data/raw/") + m["file"]
    h = hashlib.sha256(open(p, "rb").read()).hexdigest()
    print(m["file"], "OK" if h == m["sha256"] else "SHA MISMATCH")
PY
