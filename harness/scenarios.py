#!/usr/bin/env python3
"""Behavioural scenarios for one implementation (contract section 7). Verifies with verify/ (never trusts the implementation).
  scenarios.py --impl go [--workdir DIR]     exit 0 iff every scenario passes.
S1 fault fixture            -> quarantined (line_no,reason,id) == published list, rows loaded == expected
S2 out-of-order backfill    -> hour 11 first, then hour 10 later == both hours in one batch (row hashes, dq, state)
S3 no-op rerun              -> second run loads 0 files, lake unchanged
S4 --force                  -> reprocess everything, lake content identical (idempotent)
S5 schema drift             -> drift hour flagged (removed PR keys), PR features excluded for that hour, rest unchanged"""
import argparse, json, os, shutil, subprocess, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
from common import ROOT, VERIFY_PY, load_impl, expand, impl_env

SC = json.load(open(os.path.join(ROOT, "datasets", "gharchive", "scenarios.json")))


def etl(impl, raw, lake, workers=4, force=False):
    cmd = expand(impl["stage"]["etl"]["cmd"], raw=raw, lake=lake, workers=workers)
    if force: cmd.append(impl["stage"]["etl"]["force_flag"])
    p = subprocess.run(cmd, capture_output=True, text=True, env=impl_env(impl, workers), cwd=ROOT)
    try: js = json.loads(p.stdout.strip().splitlines()[-1])
    except Exception: js = {}
    return p.returncode, js, p.stderr[-500:]


def verify(*args):
    p = subprocess.run([VERIFY_PY, os.path.join(ROOT, "verify", "verify.py"), *args], capture_output=True, text=True)
    return p.returncode == 0, p.stderr.strip().splitlines()[-4:]


def manifest(lake, out):
    subprocess.run([VERIFY_PY, os.path.join(ROOT, "verify", "verify.py"), "manifest", "--dataset", "gharchive", "--lake", lake, "--out", out], check=True, capture_output=True)
    return out


def mkraw(d, files):
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    for f in files: shutil.copy(os.path.join(ROOT, f), d)
    return d


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--impl", required=True); ap.add_argument("--workdir")
    a = ap.parse_args(); impl = load_impl(a.impl)
    W = a.workdir or os.path.join(ROOT, "scratch", "scenarios", a.impl); shutil.rmtree(W, ignore_errors=True); os.makedirs(W)
    res = []
    def rec(name, ok, detail=""):
        res.append({"scenario": name, "ok": bool(ok), "detail": detail}); print(("PASS " if ok else "FAIL ") + name, detail, flush=True)
    # S1
    raw = mkraw(f"{W}/raw_s1", [SC["fixture"]]); rc, js, err = etl(impl, raw, f"{W}/s1")
    ok, why = verify("faults", "--dataset", "gharchive", "--lake", f"{W}/s1", "--expected", os.path.join(ROOT, SC["fixture_expected"]))
    rec("S1 fault fixture", rc == 0 and ok, f"rc={rc} {why if not ok else ''} {err if rc else ''}")
    # batch baseline: both hours at once
    raw2 = mkraw(f"{W}/raw_batch", SC["base_hours"]); rc, js, err = etl(impl, raw2, f"{W}/batch")
    batch_man = manifest(f"{W}/batch", f"{W}/batch_man"); base_ok = rc == 0 and js.get("files_loaded") == 2
    rec("batch baseline loads 2 files", base_ok, f"rc={rc} {js.get('files_loaded')}")
    # S2: hour 11 first, then hour 10
    r_a = mkraw(f"{W}/raw_s2a", SC["base_hours"][1:]); r_b = mkraw(f"{W}/raw_s2b", SC["base_hours"])
    rc1, j1, _ = etl(impl, r_a, f"{W}/s2"); rc2, j2, e2 = etl(impl, r_b, f"{W}/s2")
    ok, why = verify("lake", "--dataset", "gharchive", "--lake", f"{W}/s2", "--ref", batch_man, "--oracle", "/nonexistent")
    rec("S2 out-of-order backfill == batch", rc1 == 0 and rc2 == 0 and j2.get("files_loaded") == 1 and ok, f"loaded2={j2.get('files_loaded')} {why if not ok else ''}")
    # S3 no-op rerun
    rc, j3, _ = etl(impl, r_b, f"{W}/s2")
    ok, why = verify("lake", "--dataset", "gharchive", "--lake", f"{W}/s2", "--ref", batch_man, "--oracle", "/nonexistent")
    rec("S3 no-op rerun", rc == 0 and j3.get("files_loaded") == 0 and j3.get("files_skipped") == 2 and ok, f"loaded={j3.get('files_loaded')} skipped={j3.get('files_skipped')} {why if not ok else ''}")
    # S4 force
    rc, j4, _ = etl(impl, r_b, f"{W}/s2", force=True)
    ok, why = verify("lake", "--dataset", "gharchive", "--lake", f"{W}/s2", "--ref", batch_man, "--oracle", "/nonexistent")
    rec("S4 --force idempotent", rc == 0 and j4.get("files_loaded") == 2 and ok, f"loaded={j4.get('files_loaded')} {why if not ok else ''}")
    # S5 drift
    shutil.copytree(f"{W}/batch", f"{W}/s5"); r5 = mkraw(f"{W}/raw_s5", SC["base_hours"] + [SC["drift_file"]])
    rc, j5, e5 = etl(impl, r5, f"{W}/s5")
    dq = json.load(open(f"{W}/s5/_dq/{SC['drift_partition']}/dq.json")) if os.path.exists(f"{W}/s5/_dq/{SC['drift_partition']}/dq.json") else {}
    removed = dq.get("pr_keys_removed_vs_baseline") or []; exp = SC["drift_expect"]
    st = json.load(open(f"{W}/s5/_state.json")) if os.path.exists(f"{W}/s5/_state.json") else {}
    man5 = manifest(f"{W}/s5", f"{W}/s5_man")
    pr_rows = lambda m: json.load(open(m + "/manifest.json"))["tables"]["gold/pr_features"]["rows"]
    rec("S5 schema drift flagged", rc == 0 and len(removed) >= exp["pr_keys_removed_min"], f"removed={len(removed)} (expected {exp['expected_removed']}), checks={dq.get('checks')}")
    rec("S5 drift hour excluded from PR features", pr_rows(f"{W}/s5_man") == pr_rows(batch_man), f"{pr_rows(f'{W}/s5_man')} vs {pr_rows(batch_man)}")
    rec("S5 watermark advanced", str(st.get("watermark", "")).startswith(exp["watermark"]), f"watermark={st.get('watermark')}")
    out = os.path.join(W, "scenarios.json"); json.dump({"impl": a.impl, "results": res, "s5_manifest": man5}, open(out, "w"), indent=1)
    sys.exit(0 if all(r["ok"] for r in res) else 1)


if __name__ == "__main__":
    main()
