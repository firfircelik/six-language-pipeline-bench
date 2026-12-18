"""Shared helpers for harness/*.py: impl config loading, command templating, process measurement."""
import json, os, re, subprocess, sys, time, tomllib, glob, signal

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
VERIFY_PY = os.path.join(ROOT, "tools", ".venv", "bin", "python")
THREAD_VARS = ["OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS", "VECLIB_MAXIMUM_THREADS",
               "RAYON_NUM_THREADS", "POLARS_MAX_THREADS", "GOMAXPROCS", "JULIA_NUM_THREADS", "DOTNET_PROCESSOR_COUNT", "DUCKDB_THREADS"]
CPUSETS = {1: "0", 8: "0-7"}   # OS-level pinning (taskset); overridable in plan


def load_impl(name):
    with open(os.path.join(ROOT, "impl", name, "impl.toml"), "rb") as f:
        c = tomllib.load(f)
    c["_dir"] = os.path.join(ROOT, "impl", name); return c


def load_dataset(name):
    with open(os.path.join(ROOT, "datasets", name, "dataset.toml"), "rb") as f:
        return tomllib.load(f)


def expand(cmd, **kw):
    kw.setdefault("root", ROOT)
    return [re.sub(r"\{(\w+)\}", lambda m: str(kw[m.group(1)]), a) for a in cmd]


def impl_env(impl, workers, profile=None):
    env = dict(os.environ)
    for v in THREAD_VARS:
        env[v] = str(workers)
    for k, v in impl.get("env", {}).get("all", {}).items():
        env[k] = str(v).replace("{workers}", str(workers))
    for k, v in impl.get("env", {}).get(f"w{workers}", {}).items():
        env[k] = str(v).replace("{workers}", str(workers))
    if profile:
        # default vs tuned (owner decision 2026-12-17). default = runtime defaults, no GC/JIT/allocator flags, no env tuning.
        env["BENCH_PROFILE"] = profile
        if profile == "default":
            for v in ("GOGC", "GOMEMLIMIT", "GODEBUG", "PYTHONHASHSEED", "PYTHONMALLOC", "PYTHONOPTIMIZE", "DOTNET_gcServer", "DOTNET_TieredPGO",
                      "DOTNET_GCHeapHardLimit", "JVM_XMX", "JULIA_PKG_PRECOMPILE_AUTO"):
                env.pop(v, None)
    return env


def cpu_times():
    """aggregate jiffies from /proc/stat: dict with total and steal"""
    f = open("/proc/stat").readline().split()[1:]
    v = list(map(int, f)); return {"total": sum(v[:8]), "steal": v[7] if len(v) > 7 else 0}


def host_state():
    mi = {l.split(":")[0]: int(l.split()[1]) for l in open("/proc/meminfo") if l.split()[1].isdigit()}
    psi = open("/proc/pressure/cpu").readline().strip() if os.path.exists("/proc/pressure/cpu") else ""
    return {"load1": os.getloadavg()[0], "mem_total_mb": mi["MemTotal"] // 1024, "mem_avail_mb": mi["MemAvailable"] // 1024, "psi_cpu": psi}


def _descendants(pid):
    kids = {}
    for p in glob.glob("/proc/[0-9]*/stat"):
        try:
            s = open(p).read(); rp = s.rindex(")"); f = s[rp + 2:].split(); kids.setdefault(int(f[1]), []).append(int(p.split("/")[2]))
        except Exception:
            pass
    out, st = [pid], [pid]
    while st:
        for c in kids.get(st.pop(), []):
            out.append(c); st.append(c)
    return out


def _rss_pages(pid):
    try:
        return int(open(f"/proc/{pid}/statm").read().split()[1])
    except Exception:
        return 0


def run_measured(argv, env, cpuset, cwd=ROOT, timeout=3600, sample_s=0.1, stdout_path=None):
    """Run argv pinned with taskset. Returns wall_s (monotonic), cpu_user_s, cpu_sys_s (wait4 rusage, whole tree that was waited for),
    maxrss_kb (rusage; largest single process), peak_rss_sum_mb (sampled RSS sum over process tree), steal fraction, host state before/after."""
    full = ["taskset", "-c", cpuset] + argv
    h0, c0 = host_state(), cpu_times()
    import threading, tempfile
    out = open(stdout_path, "wb") if stdout_path else tempfile.TemporaryFile()   # file, not pipe: no deadlock while we drain stderr
    peak_box = [0.0]; done = threading.Event(); page = os.sysconf("SC_PAGE_SIZE") / 1048576
    t0 = time.monotonic()
    p = subprocess.Popen(full, env=env, cwd=cwd, stdout=out, stderr=subprocess.PIPE, start_new_session=True)
    def sampler():   # memory sampling in a side thread so the wall clock is not quantized by the sampling interval
        while not done.wait(sample_s):
            peak_box[0] = max(peak_box[0], sum(_rss_pages(x) for x in _descendants(p.pid)) * page)
    th = threading.Thread(target=sampler, daemon=True); th.start()
    killer = threading.Timer(timeout, lambda: os.killpg(p.pid, signal.SIGKILL)); killer.start()
    err_b = p.stderr.read() if p.stderr else b""   # drain stderr while waiting (avoids pipe deadlock)
    pid, status, ru = os.wait4(p.pid, 0)
    wall = time.monotonic() - t0
    done.set(); killer.cancel(); th.join(); peak = peak_box[0]
    c1, h1 = cpu_times(), host_state()
    err = err_b.decode(errors="replace")[-2000:]
    so = ""
    if not stdout_path:
        out.seek(0); so = out.read().decode(errors="replace")
    out.close()
    code = os.waitstatus_to_exitcode(status) if status is not None else -1
    dt = max(c1["total"] - c0["total"], 1)
    return {"exit": code, "wall_s": wall, "cpu_user_s": ru.ru_utime if ru else None, "cpu_sys_s": ru.ru_stime if ru else None,
            "maxrss_mb": (ru.ru_maxrss / 1024) if ru else None, "peak_rss_sum_mb_sampled": peak, "steal_frac": (c1["steal"] - c0["steal"]) / dt,
            "host_before": h0, "host_after": h1, "stderr_tail": err, "stdout": so[-4000:]}
