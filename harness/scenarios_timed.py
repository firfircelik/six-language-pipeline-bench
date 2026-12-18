"""Timed S1-S5: runs each scenario ETL invocation of harness/scenarios.py through run_measured semantics (wall, CPU, peak RSS)
by wrapping the impl ETL command with a timer. Correctness is still decided by harness/scenarios.py itself.
Usage: scenarios_timed.py --impl NAME [--out FILE]
Method: a shim directory is put first on PATH? No: the impl command is wrapped by setting SCEN_TIMED_LOG and replacing nothing;
instead this script runs scenarios.py with a sitecustomize shim that times subprocess.run calls of the impl ETL."""
import argparse, json, os, subprocess, sys, tempfile, time
ROOT = "/workspace/go-data-lab"

SHIM = r'''
import subprocess, time, os, json
_orig = subprocess.run
_log = os.environ.get("SCEN_TIMED_LOG")
def _run(cmd, *a, **kw):
    t0 = time.monotonic(); c0 = time.process_time()
    timed = isinstance(cmd, (list, tuple)) and any(str(x) == "etl" for x in cmd)
    if not timed:
        return _orig(cmd, *a, **kw)
    import threading
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=kw.get("text", True), env=kw.get("env"), cwd=kw.get("cwd"))
    out, err = p.communicate()
    wall = time.monotonic() - t0
    try:
        _, st, ru = os.wait4(-1, os.WNOHANG)
    except Exception:
        ru = None
    with open(_log, "a") as f:
        f.write(json.dumps({"cmd_tail": [str(x) for x in cmd][1:3], "wall_s": round(wall, 4), "exit": p.returncode,
                            "cpu_user_s": ru.ru_utime if ru else None, "cpu_sys_s": ru.ru_stime if ru else None,
                            "maxrss_mb": ru.ru_maxrss / 1024 if ru else None}) + "\n")
    return subprocess.CompletedProcess(cmd, p.returncode, out, err)
subprocess.run = _run
'''

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--impl", required=True); ap.add_argument("--out")
    a = ap.parse_args()
    d = tempfile.mkdtemp(prefix="scen_timed_")
    open(os.path.join(d, "sitecustomize.py"), "w").write(SHIM)
    log = os.path.join(d, "timed.jsonl")
    env = dict(os.environ, PYTHONPATH=d + os.pathsep + os.environ.get("PYTHONPATH", ""), SCEN_TIMED_LOG=log)
    work = os.path.join(ROOT, "scratch", "scen_timed", a.impl)
    p = subprocess.run([os.path.join(ROOT, "tools/.venv/bin/python"), os.path.join(ROOT, "harness/scenarios.py"), "--impl", a.impl, "--workdir", work],
                       env=env, capture_output=True, text=True, cwd=ROOT)
    runs = [json.loads(l) for l in open(log)] if os.path.exists(log) else []
    names = ["S1", "batch_baseline", "S2_hour11", "S2_backfill_hour10", "S3_noop", "S4_force", "S5_drift"]
    for n, r in zip(names, runs): r["scenario_step"] = n
    res = {"impl": a.impl, "scenarios_exit": p.returncode, "scenarios_stdout": p.stdout[-3000:], "timed_etl_calls": runs,
           "note": "wait4 rusage of the scenarios process only sees the last child; cpu fields may be null. wall_s is the measurement."}
    out = a.out or os.path.join(ROOT, "scratch", "scen_timed", a.impl + ".json")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    json.dump(res, open(out, "w"), indent=1)
    print(json.dumps({"impl": a.impl, "exit": p.returncode, "calls": len(runs), "wall_s": [r["wall_s"] for r in runs]}))
    sys.exit(p.returncode)

if __name__ == "__main__":
    main()
