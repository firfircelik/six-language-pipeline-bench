"""Gunzip-only baseline: decompress every hourly .json.gz in RAW_DIR and count lines/bytes. No parsing.
Same CLI shape as the ETL stage so the harness can time it: --raw D --lake D --workers N. Workers > 1 decompress files in parallel (processes).
Usage: gunzip_baseline.py --raw D --lake D [--workers N]"""
import argparse, gzip, json, os, glob, time
from multiprocessing import Pool

def one(path):
    n = 0; b = 0
    with gzip.open(path, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk: break
            b += len(chunk); n += chunk.count(b"\n")
    return n, b

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--raw", required=True); ap.add_argument("--lake", required=True); ap.add_argument("--workers", type=int, default=1)
    a = ap.parse_args(); t0 = time.perf_counter()
    files = sorted(glob.glob(os.path.join(a.raw, "*.json.gz")))
    if a.workers > 1:
        with Pool(a.workers) as p: res = p.map(one, files)
    else:
        res = [one(f) for f in files]
    os.makedirs(a.lake, exist_ok=True)
    out = {"stage": "gunzip_baseline", "ok": True, "files": len(files), "lines": sum(r[0] for r in res), "bytes": sum(r[1] for r in res), "seconds": time.perf_counter() - t0}
    json.dump(out, open(os.path.join(a.lake, "_gunzip.json"), "w"))
    print(json.dumps(out))

if __name__ == "__main__":
    main()
