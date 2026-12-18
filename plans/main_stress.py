#!/usr/bin/env python3
"""MAIN stress driver (prepared 2026-12-17 from pilot_stress.py). Do NOT start while the pilot driver runs.
Phases, cheapest/most useful first:
  download -> scale12 (12 h, w8) -> oversub (w16, w32 on 12 h)
  -> faults (1%, 10% injected F1-F12 variants) -> skew (hot hour) -> scale48 -> repeated (10x 12h) -> scale168
Usage: main_stress.py [--phases a,b,...]   (resumable: finished runs are recorded in runs.jsonl and skipped)
Outputs: results/main-stress/{runs.jsonl, summary.json, DONE}; data kept in data/scale."""
import argparse, datetime as dt, glob, gzip, hashlib, json, os, random, shutil, subprocess, sys, time, traceback
ROOT = "/workspace/go-data-lab"; os.chdir(ROOT)
sys.path.insert(0, os.path.join(ROOT, "harness"))
from common import VERIFY_PY, load_impl, expand, impl_env, run_measured

OUT = os.path.join(ROOT, "results", "main-stress"); os.makedirs(OUT, exist_ok=True)
RUNS = os.path.join(OUT, "runs.jsonl"); WORK = os.path.join(ROOT, "scratch", "main-stress"); os.makedirs(WORK, exist_ok=True)
SCALE = os.path.join(ROOT, "data", "scale"); os.makedirs(SCALE, exist_ok=True)
ROWS = ["go", "rust", "python", "python-native", "java", "dotnet", "julia"]
IMPL = {r: load_impl(r) for r in ROWS}
START = dt.datetime(2025, 9, 3, 0)
SEED = 20261218
NCPU = os.cpu_count() or 8

def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)

def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""): h.update(c)
    return h.hexdigest()

def hours(n):
    return [START + dt.timedelta(hours=i) for i in range(n)]

def hname(t):
    return f"{t:%Y-%m-%d}-{t.hour}.json.gz"

def link_dir(dst, files):
    shutil.rmtree(dst, ignore_errors=True); os.makedirs(dst)
    for src, name in files:
        os.symlink(os.path.abspath(src), os.path.join(dst, name))
    return dst

def done_keys():
    s = set()
    if os.path.exists(RUNS):
        for l in open(RUNS):
            try: s.add(json.loads(l)["key"])
            except Exception: pass
    return s

def record(rec):
    with open(RUNS, "a") as f: f.write(json.dumps(rec) + "\n")
    log(rec["key"], rec.get("outcome"), f"wall={rec.get('wall_s')}", f"verified={rec.get('verified')}")

# ---------------- download ----------------
def phase_download():
    man_p = os.path.join(SCALE, "manifest.json")
    man = json.load(open(man_p)) if os.path.exists(man_p) else {}
    rawman = {m["file"]: m for m in json.load(open("results/data_manifest.json"))}
    ok = 0
    for t in hours(168):
        n = hname(t); dst = os.path.join(SCALE, n)
        if n in rawman and not os.path.exists(dst):
            os.symlink(os.path.abspath(os.path.join("data/raw", n)), dst)
        if not os.path.exists(dst):
            tmp = dst + ".part"
            for attempt in range(5):
                rc = subprocess.run(["curl", "-sSfL", "--retry", "3", "-o", tmp, f"https://data.gharchive.org/{n}"]).returncode
                if rc == 0 and os.path.getsize(tmp) > 0:
                    try:
                        with gzip.open(tmp, "rb") as g:
                            while g.read(1 << 22): pass
                        os.replace(tmp, dst); break
                    except Exception as e:
                        log("bad gzip", n, e)
                time.sleep(10 * (attempt + 1))
            else:
                log("DOWNLOAD FAILED", n); man[n] = {"status": "download_failed"}; continue
        if n not in man or man[n].get("status") != "ok":
            man[n] = {"status": "ok", "bytes": os.path.getsize(dst), "sha256": sha(dst),
                      "source": "data/raw (pinned)" if n in rawman else "data.gharchive.org",
                      "matches_pinned_manifest": (sha(dst) == rawman[n]["sha256"]) if n in rawman else None}
            json.dump(man, open(man_p + ".tmp", "w"), indent=1); os.replace(man_p + ".tmp", man_p)
        ok += man[n].get("status") == "ok"
    log(f"download: {ok}/168 hours present; total bytes {sum(v.get('bytes', 0) for v in man.values())}")
    return ok

def scale_raw(n):
    files = []
    for t in hours(n):
        p = os.path.join(SCALE, hname(t))
        if os.path.exists(p): files.append((p, hname(t)))
    return link_dir(os.path.join(WORK, f"raw_{n}h"), files), len(files)

# ---------------- fault / skew inputs ----------------
def J(d): return json.dumps(d, separators=(",", ":"))

def fault_variant(rate):
    """Injected-fault variant of the 12h input. Per file: inject round(rate*lines) faults cycling through F1-F12
    (datasets/gharchive/FAULTS.md), placed at deterministic random positions (seed SEED). Ids of synthetic rows are unique per file.
    expected.json records every injected quarantine line as (file, line_no among non-empty lines, reason)."""
    out = os.path.join(SCALE, f"faults_{int(rate*100)}pct"); exp_p = os.path.join(out, "expected.json")
    if os.path.exists(exp_p): return out
    os.makedirs(out, exist_ok=True)
    raws = sorted(glob.glob("data/raw/*.json.gz"), key=lambda p: (p.rsplit("-", 1)[0], int(os.path.basename(p).rsplit("-", 1)[1].split(".")[0])))
    expected = {"rate": rate, "seed": SEED, "quarantine": [], "files": {}}
    for fi, path in enumerate(raws):
        name = os.path.basename(path); rng = random.Random(SEED * 100 + fi + int(rate * 1000))
        lines = [l.rstrip(b"\n") for l in gzip.open(path, "rb") if l.strip()]
        prev = raws[fi - 1] if fi > 0 else raws[1]
        late = [l.rstrip(b"\n") for _, l in zip(range(3), gzip.open(prev, "rb"))]
        txt = [l.decode("utf-8") for l in lines]
        pr_lines = [l for l in txt if '"type":"PullRequestEvent"' in l and '"action":"closed"' in l]
        n_inj = round(rate * len(lines)); inj = []
        base_id = 990000000000 + fi * 10**7
        for k in range(n_inj):
            tag = f"F{k % 12 + 1}"; src = rng.randrange(len(txt)); sid = str(base_id + k)
            try:
                if tag == "F1": inj.append((txt[src][: len(txt[src]) // 2].encode(), tag, "malformed_json", None))
                elif tag == "F2":
                    b = txt[src].encode(); j = b.index(b'"login":"') + 9; inj.append((b[:j] + b"\xff\xfe" + b[j:], tag, "malformed_json", None))
                elif tag == "F3": inj.append((b"[1,2,3]", tag, "malformed_json", None))
                elif tag == "F4":
                    d = json.loads(txt[src]); d.pop("id", None); inj.append((J(d).encode(), tag, "missing_required", None))
                elif tag == "F5":
                    d = json.loads(txt[src]); d["id"] = "abc"; inj.append((J(d).encode(), tag, "missing_required", "abc"))
                elif tag == "F6":
                    d = json.loads(txt[src]); d.pop("type", None); inj.append((J(d).encode(), tag, "missing_required", str(d.get("id"))))
                elif tag == "F7":
                    d = json.loads(txt[src]); d["id"] = sid; d["created_at"] = "03/09/2025 11:00"; inj.append((J(d).encode(), tag, "bad_timestamp", sid))
                elif tag == "F8":
                    l = late[k % len(late)]; inj.append((l, tag, "out_of_window", str(json.loads(l)["id"])))
                elif tag == "F9":
                    d = json.loads(txt[src]); d["id"] = sid; d["created_at"] = "2030-01-01T00:00:00Z"; inj.append((J(d).encode(), tag, "out_of_window", sid))
                elif tag == "F10": inj.append((lines[src], tag, None, None))
                elif tag == "F11":
                    d = json.loads(txt[src]); d.setdefault("actor", {})
                    if isinstance(d["actor"], dict): d["actor"]["login"] = "DIFFERENT-LOGIN"
                    inj.append((J(d).encode(), tag, None, None))
                elif tag == "F12":
                    d = json.loads(pr_lines[k % len(pr_lines)]); d["id"] = sid
                    d["payload"]["pull_request"]["additions"] = 123456789012345678901234567890
                    inj.append((J(d).encode(), tag, None, None))
            except Exception:
                inj.append((txt[src][: len(txt[src]) // 2].encode(), "F1", "malformed_json", None))
        items = [(l, None, None, None) for l in lines] + inj
        rng.shuffle(items)
        with gzip.open(os.path.join(out, name), "wb", compresslevel=3) as g:
            g.write(b"\n".join(b if isinstance(b, bytes) else b.encode() for b, *_ in items) + b"\n")
        for n, (b, tag, reason, id_) in enumerate(items, 1):
            if reason: expected["quarantine"].append({"file": name, "line_no": n, "reason": reason, "id": id_, "tag": tag})
        expected["files"][name] = {"lines_in": len(items), "injected": len(inj)}
    json.dump(expected, open(exp_p, "w"))
    log(f"fault variant {rate}: {sum(v['injected'] for v in expected['files'].values())} injected, {len(expected['quarantine'])} expected quarantines")
    del lines, txt, items, inj, pr_lines, late
    _release_memory()
    return out

def skew_variant():
    """Hot-hour skew: the 12h input with the largest hour (by compressed bytes) tripled: its lines plus two copies in which every
    event id is replaced by id + 10^15 (resp. 2*10^15), so the copies are new valid events with the same large payloads.
    Deterministic; file name unchanged so the hour window still applies."""
    out = os.path.join(SCALE, "skew_hot"); meta_p = os.path.join(out, "skew.json")
    if os.path.exists(meta_p): return out
    os.makedirs(out, exist_ok=True)
    src = sorted(glob.glob("data/raw/*.json.gz")); hot = max(src, key=os.path.getsize)
    import re
    for p in src:
        if p != hot: shutil.copyfile(p, os.path.join(out, os.path.basename(p)))
    lines = [l.rstrip(b"\n") for l in gzip.open(hot, "rb") if l.strip()]
    all_lines = list(lines)
    for mult in (1, 2):
        for l in lines:
            all_lines.append(re.sub(rb'^\{"id":"?(\d+)"?', lambda m: b'{"id":"' + str(int(m.group(1)) + mult * 10**15).encode() + b'"', l, count=1))
    random.Random(SEED).shuffle(all_lines)
    with gzip.open(os.path.join(out, os.path.basename(hot)), "wb", compresslevel=3) as g:
        g.write(b"\n".join(all_lines) + b"\n")
    json.dump({"hot_file": os.path.basename(hot), "hot_bytes_before": os.path.getsize(hot),
               "hot_bytes_after": os.path.getsize(os.path.join(out, os.path.basename(hot))), "copies": 2, "seed": SEED,
               "id_offsets": [10**15, 2 * 10**15]}, open(meta_p, "w"), indent=1)
    log("skew variant built, hot file", os.path.basename(hot))
    return out

# ---------------- running ----------------
def cpuset(w): return "0" if w == 1 else f"0-{NCPU - 1}"

def run_stage(row, stage, raw, lake, workers, timeout):
    impl = IMPL[row]; cfg = impl["stage"][stage]
    ds = {"canonical": os.path.join(ROOT, "data", "canonical"), "init": os.path.join(ROOT, "data", "canonical", "aux", "kmeans_init.csv")}
    cmd = expand(cfg["cmd"], raw=raw, lake=lake, out=lake, workers=workers, **ds)
    if stage == "etl": cmd = cmd + [cfg["force_flag"]]
    m = run_measured(cmd, impl_env(impl, workers), cpuset(workers), timeout=timeout)
    return m

def outcome_of(m, timeout):
    if m["exit"] == 0: return "ok"
    if m["wall_s"] >= timeout - 1: return "timeout"
    if m["exit"] in (-9, 137): return "killed_or_oom"
    return f"crash(exit={m['exit']})"

def verify(args):
    p = subprocess.run([VERIFY_PY, os.path.join(ROOT, "verify", "verify.py")] + args, capture_output=True, text=True)
    try:
        rep = json.loads(p.stdout); fails = [c["name"] + ": " + str(c.get("detail", ""))[:200] for c in rep.get("checks", []) if c.get("status") != "PASS"]
        return rep.get("verdict") == "VALID" and p.returncode == 0, fails[:6]
    except Exception:
        return p.returncode == 0, [p.stderr[-400:]]

REF_WORKERS = int(os.environ.get("PILOT_REF_WORKERS", "4"))   # 2026-12-17: reference builds used 8 workers (python pool, about 1 GB per worker) and coincided with OOM kills

def _release_memory():
    """2026-12-17: the driver kept about 4 GB RSS after building the 10% fault variant (glibc does not return freed memory); return it to the OS"""
    import gc, ctypes
    gc.collect()
    try: ctypes.CDLL('libc.so.6').malloc_trim(0)
    except Exception: pass

def _child_oom_adj():
    """children (oracle) are preferred OOM victims over the driver"""
    try:
        with open("/proc/self/oom_score_adj", "w") as f: f.write("500")
    except Exception:
        pass

def build_ref(raw, tag):
    """reference manifest for an input: python production row lake + manifest; DuckDB oracle for clean inputs."""
    rd = os.path.join(OUT, "refs", tag)
    if os.path.exists(os.path.join(rd, "manifest.json")): return rd
    lake = os.path.join(WORK, "ref_" + tag); shutil.rmtree(lake, ignore_errors=True)
    m = run_stage("python", "etl", raw, lake, REF_WORKERS, 6 * 3600)
    if m["exit"] != 0: raise RuntimeError(f"reference build failed for {tag}: exit {m['exit']}")
    os.makedirs(rd, exist_ok=True)
    subprocess.run([VERIFY_PY, "verify/verify.py", "manifest", "--dataset", "gharchive", "--lake", lake, "--out", rd], check=True, capture_output=True)
    shutil.rmtree(lake, ignore_errors=True)
    return rd

def build_oracle(raw, tag):
    od = os.path.join(OUT, "refs", tag + "_oracle")
    if os.path.exists(os.path.join(od, "manifest.json")): return od
    env = dict(os.environ, PILOT_DUCKDB_MEM=os.environ.get("PILOT_DUCKDB_MEM", "6GB"), PILOT_DUCKDB_TMP=os.path.join(WORK, "duckdb_tmp"))
    p = subprocess.run([VERIFY_PY, "datasets/gharchive/oracle_duckdb.py", raw, od], capture_output=True, text=True, env=env, preexec_fn=_child_oom_adj)
    if p.returncode != 0:
        why = p.stderr.strip()[-300:] or "(empty stderr)"
        if p.returncode in (-9, 137): why = "killed by SIGKILL (likely OOM killer); " + why
        log("oracle failed", tag, f"rc={p.returncode}", why); return "/nonexistent"
    return od

def build_oracle_ch(raw, tag):
    od = os.path.join(OUT, "refs", tag + "_oracle_clickhouse")
    if os.path.exists(os.path.join(od, "manifest.json")): return od
    p = subprocess.run([VERIFY_PY, "datasets/gharchive/oracle_clickhouse.py", raw, od], capture_output=True, text=True, preexec_fn=_child_oom_adj)
    if p.returncode != 0:
        log("clickhouse oracle failed", tag, f"rc={p.returncode}", p.stderr.strip()[-300:]); return "/nonexistent"
    return od

def quarantine_check(lake, raw_dir, expected):
    """per file: quarantined (line_no, reason) must equal the injected expectation."""
    exp = {}
    for q in expected["quarantine"]: exp.setdefault(q["file"], set()).add((q["line_no"], q["reason"]))
    bad = []
    for path in sorted(glob.glob(os.path.join(raw_dir, "*.json.gz"))):
        name = os.path.basename(path); stem = name[:-len(".json.gz")]
        d, h = stem.rsplit("-", 1); key = f"dt={d}/hour={int(h):02d}"
        qp = os.path.join(lake, "quarantine", key, "rejects.jsonl"); got = set()
        if os.path.exists(qp):
            for l in open(qp, encoding="utf-8"):
                if l.strip(): r = json.loads(l); got.add((r["line_no"], r["reason"]))
        if got != exp.get(name, set()):
            bad.append({"file": name, "missing": len(exp.get(name, set()) - got), "unexpected": len(got - exp.get(name, set()))})
    return not bad, bad[:5]

def stress_cell(cell, row, raw, workers, timeout, ref=None, oracle="/nonexistent", faults_expected=None, extra=None):
    key = f"{cell}|{row}|w{workers}" + (f"|rep{extra['rep']}" if extra and "rep" in extra else "")
    if key in done_keys(): return
    lake = os.path.join(WORK, "lake_" + key.replace("|", "_")); shutil.rmtree(lake, ignore_errors=True)
    rec = {"key": key, "label": "MAIN", "cell": cell, "row": row, "workers": workers, "raw": os.path.relpath(raw, ROOT), "timeout_s": timeout,
           "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z")}
    try:
        m = run_stage(row, "etl", raw, lake, workers, timeout)
        rec.update(outcome=outcome_of(m, timeout), exit=m["exit"], wall_s=round(m["wall_s"], 3),
                   cpu_s=round((m["cpu_user_s"] or 0) + (m["cpu_sys_s"] or 0), 2), peak_rss_sum_mb_sampled=m.get("peak_rss_sum_mb_sampled"),
                   maxrss_mb=m.get("maxrss_mb"), steal_frac=m.get("steal_frac"), host_before=m.get("host_before"))
        if m["exit"] == 0:
            if faults_expected is not None:
                ok, why = quarantine_check(lake, raw, faults_expected); rec["faults_quarantine_ok"] = ok; rec["faults_detail"] = why
            if ref:
                ok, why = verify(["lake", "--dataset", "gharchive", "--lake", lake, "--ref", ref, "--oracle", oracle])
                rec["verified"] = ok; rec["verify_fail"] = why
            if extra and extra.get("oracle_ch") and os.path.exists(os.path.join(extra["oracle_ch"], "manifest.json")):
                ok2, why2 = verify(["lake", "--dataset", "gharchive", "--lake", lake, "--oracle", extra["oracle_ch"]])
                rec["verified_clickhouse_oracle"] = ok2; rec["verify_clickhouse_fail"] = why2
            if faults_expected is not None and rec.get("faults_quarantine_ok") is False:
                rec["verified"] = False
            if rec.get("verified") is False: rec["outcome"] = "invalid_output"
    except Exception as e:
        rec.update(outcome="driver_error", error=f"{type(e).__name__}: {e}")
    finally:
        shutil.rmtree(lake, ignore_errors=True)
    if extra: rec.update(extra)
    record(rec)

def order(seed, rows=ROWS):
    r = rows[:]; random.Random(seed).shuffle(r); return r

def phase_scale12():
    raw = "data/raw"; ref = "reference/gharchive/python-ref"
    for row in order(SEED + 12):
        stress_cell("scale12", row, raw, 8, timeout=1800, ref=ref, oracle="reference/gharchive/oracle-duckdb", extra={"oracle_ch": build_oracle_ch(raw, "scale12")})

def phase_oversub():
    raw = "data/raw"; ref = "reference/gharchive/python-ref"
    for w in (16, 32):
        for row in order(SEED + w):
            stress_cell(f"oversub_w{w}", row, raw, w, timeout=900, ref=ref)

def phase_faults():
    for rate in (0.01, 0.10):
        raw = fault_variant(rate); ref = build_ref(raw, f"faults_{int(rate*100)}pct")
        exp = json.load(open(os.path.join(raw, "expected.json")))
        for row in order(SEED + int(rate * 100)):
            stress_cell(f"faults_{int(rate*100)}pct", row, raw, 8, timeout=1800, ref=ref, faults_expected=exp)

def phase_skew():
    raw = skew_variant(); ref = build_ref(raw, "skew_hot")
    for row in order(SEED + 7):
        stress_cell("skew_hot", row, raw, 8, timeout=1800, ref=ref)

def phase_scale(n, hours_expected_s):
    raw, k = scale_raw(n)
    if k < n:
        record({"key": f"scale{n}|skipped", "label": "MAIN", "outcome": f"only {k}/{n} hours downloaded"}); return
    ref = build_ref(raw, f"scale{n}"); orc = build_oracle(raw, f"scale{n}"); och = build_oracle_ch(raw, f"scale{n}")
    for row in order(SEED + n):
        stress_cell(f"scale{n}", row, raw, 8, timeout=3 * hours_expected_s, ref=ref, oracle=orc, extra={"oracle_ch": och})

def phase_repeated():
    raw = "data/raw"; ref = "reference/gharchive/python-ref"
    for rep in range(10):   # back-to-back, interleaved rows in a fixed rotated order
        for row in ROWS[rep % len(ROWS):] + ROWS[:rep % len(ROWS)]:
            stress_cell("repeated12h", row, raw, 8, timeout=900, ref=ref, extra={"rep": rep})

def phase_memcap():
    """12 h ETL, w8, address-space cap 2 GB and 4 GB (tools/memcap.py). Output checked against the python reference when the run exits 0."""
    raw = "data/raw"; ref = "reference/gharchive/python-ref"
    for cap in ("2G", "4G"):
        for row in order(SEED + int(cap[0])):
            key = f"memcap{cap}|{row}|w8"
            if key in done_keys(): continue
            impl = IMPL[row]; cfg = impl["stage"]["etl"]
            lake = os.path.join(WORK, "lake_" + key.replace("|", "_")); shutil.rmtree(lake, ignore_errors=True)
            cmd = expand(cfg["cmd"], raw=raw, lake=lake, out=lake, workers=8, canonical=os.path.join(ROOT, "data", "canonical"), init="") + [cfg["force_flag"]]
            cmd = [sys.executable, os.path.join(ROOT, "tools", "memcap.py"), cap, "--"] + cmd
            mech = {"go": "GOMEMLIMIT", "java": "-Xmx", "dotnet": "DOTNET_GCHeapHardLimit", "julia": "--heap-size-hint (soft)"}.get(row, "RLIMIT_AS")
            rec = {"key": key, "label": "MAIN", "cell": f"memcap{cap}", "row": row, "workers": 8, "cap": cap, "cap_mechanism": mech, "cap_role": "primary", "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z")}
            try:
                envp = impl_env(impl, 8); envp["MEMCAP_MODE"] = "heap"
                m = run_measured(cmd, envp, cpuset(8), timeout=1800)
                rec.update(outcome=outcome_of(m, 1800), exit=m["exit"], wall_s=round(m["wall_s"], 3), peak_rss_sum_mb_sampled=m.get("peak_rss_sum_mb_sampled"), stderr_tail=m.get("stderr_tail", "")[-400:])
                if m["exit"] == 0:
                    ok, why = verify(["lake", "--dataset", "gharchive", "--lake", lake, "--ref", ref, "--oracle", "/nonexistent"])
                    rec["verified"] = ok; rec["verify_fail"] = why
                    if not ok: rec["outcome"] = "invalid_output"
            except Exception as e:
                rec.update(outcome="driver_error", error=f"{type(e).__name__}: {e}")
            finally:
                shutil.rmtree(lake, ignore_errors=True)
            record(rec)
            if row in ("go", "java", "dotnet", "julia"):
                key2 = f"memcap{cap}|{row}|w8|rlimit_as"
                if key2 not in done_keys():
                    lake2 = os.path.join(WORK, "lake_" + key2.replace("|", "_")); shutil.rmtree(lake2, ignore_errors=True)
                    cmd2 = expand(cfg["cmd"], raw=raw, lake=lake2, out=lake2, workers=8, canonical=os.path.join(ROOT, "data", "canonical"), init="") + [cfg["force_flag"]]
                    cmd2 = [sys.executable, os.path.join(ROOT, "tools", "memcap.py"), cap, "--"] + cmd2
                    rec2 = {"key": key2, "label": "MAIN", "cell": f"memcap{cap}", "row": row, "workers": 8, "cap": cap, "cap_mechanism": "RLIMIT_AS", "cap_role": "secondary", "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z")}
                    env2 = impl_env(impl, 8); env2["MEMCAP_MODE"] = "as"
                    try:
                        m = run_measured(cmd2, env2, cpuset(8), timeout=1800)
                        rec2.update(outcome=outcome_of(m, 1800), exit=m["exit"], wall_s=round(m["wall_s"], 3), peak_rss_sum_mb_sampled=m.get("peak_rss_sum_mb_sampled"), stderr_tail=m.get("stderr_tail", "")[-400:])
                        if m["exit"] == 0:
                            ok, why = verify(["lake", "--dataset", "gharchive", "--lake", lake2, "--ref", ref, "--oracle", "/nonexistent"])
                            rec2["verified"] = ok; rec2["verify_fail"] = why
                            if not ok: rec2["outcome"] = "invalid_output"
                    except Exception as e:
                        rec2.update(outcome="driver_error", error=f"{type(e).__name__}: {e}")
                    finally:
                        shutil.rmtree(lake2, ignore_errors=True)
                    record(rec2)

PHASES = [("download", phase_download), ("scale12", phase_scale12), ("oversub", phase_oversub), ("faults", phase_faults),
          ("skew", phase_skew), ("scale48", lambda: phase_scale(48, 600)), ("repeated", phase_repeated), ("scale168", lambda: phase_scale(168, 1800)), ("memcap", phase_memcap)]

def summarize():
    recs = [json.loads(l) for l in open(RUNS)] if os.path.exists(RUNS) else []
    s = {"label": "MAIN stress", "finished": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "runs": len(recs), "by_cell": {}}
    for r in recs:
        c = r.get("cell", r["key"]); d = s["by_cell"].setdefault(c, {})
        o = r.get("outcome"); d[o] = d.get(o, 0) + 1
    json.dump(s, open(os.path.join(OUT, "summary.json"), "w"), indent=1)

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--phases", default=",".join(p for p, _ in PHASES)); a = ap.parse_args()
    want = a.phases.split(",")
    try:
        with open("/proc/self/oom_score_adj", "w") as f: f.write("-500")
    except Exception as e:
        log("could not lower driver oom_score_adj:", e)
    log("MAIN stress driver start; phases", want)
    for name, fn in PHASES:
        if name not in want: continue
        log("=== phase", name)
        try: fn()
        except Exception as e:
            log("PHASE ERROR", name, traceback.format_exc()[-1500:])
            record({"key": f"{name}|phase_error", "label": "MAIN", "outcome": "phase_error", "error": str(e)})
        _release_memory()
    summarize(); open(os.path.join(OUT, "DONE"), "w").write(time.strftime("%Y-%m-%dT%H:%M:%S%z") + " MAIN stress\n")
    log("DONE")
