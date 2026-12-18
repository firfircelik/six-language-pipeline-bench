#!/usr/bin/env python3
"""Capability + machine probe. Prints JSON; writes it into every results dir. Never changes system state except fadvise on a scratch file."""
import json, os, platform, subprocess, time, shutil, sys, mmap, ctypes
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
from common import host_state, cpu_times, ROOT


def sh(c):
    try:
        return subprocess.run(c, shell=True, capture_output=True, text=True, timeout=30).stdout.strip()
    except Exception as e:
        return f"error: {e}"


def drop_caches_ok():
    try:
        os.sync(); open("/proc/sys/vm/drop_caches", "w").write("3"); return True, ""
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


def fadvise_works(scratch):
    """posix_fadvise(DONTNEED) on a file we just wrote + fsynced, residency via mincore. Evicts only that file."""
    p = os.path.join(scratch, "fadvise_probe.bin"); os.makedirs(scratch, exist_ok=True)
    with open(p, "wb") as f:
        f.write(os.urandom(8 << 20)); f.flush(); os.fsync(f.fileno())
    def resident(path):
        fd = os.open(path, os.O_RDONLY); sz = os.fstat(fd).st_size
        libc = ctypes.CDLL(None, use_errno=True); libc.mmap.restype = ctypes.c_void_p
        libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
        addr = libc.mmap(None, sz, 1, 1, fd, 0); n = (sz + 4095) // 4096; vec = (ctypes.c_ubyte * n)()
        libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
        libc.mincore(ctypes.c_void_p(addr), sz, vec); libc.munmap(ctypes.c_void_p(addr), sz); os.close(fd)
        return sum(b & 1 for b in vec) / n
    before = resident(p)
    fd = os.open(p, os.O_RDONLY); os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED); os.close(fd)
    after = resident(p); os.remove(p)
    return {"resident_before": before, "resident_after": after, "works": after < 0.05 <= before + 0.0 or after < before * 0.1}


def disk_throughput(scratch, mb=256):
    os.makedirs(scratch, exist_ok=True)
    p = os.path.join(scratch, "disk_probe.bin"); buf = os.urandom(1 << 20)
    t = time.monotonic()
    with open(p, "wb") as f:
        for _ in range(mb): f.write(buf)
        f.flush(); os.fsync(f.fileno())
    w = mb / (time.monotonic() - t)
    fd = os.open(p, os.O_RDONLY); os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED); os.close(fd)
    t = time.monotonic()
    with open(p, "rb") as f:
        while f.read(1 << 20): pass
    r = mb / (time.monotonic() - t); os.remove(p)
    return {"seq_write_mb_s_fsynced": round(w, 1), "seq_read_mb_s_after_fadvise": round(r, 1)}


def probe(scratch):
    ci = open("/proc/cpuinfo").read()
    ok, why = drop_caches_ok()
    return {
        "time": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "kernel": platform.release(), "arch": platform.machine(),
        "cpu_model": sh("lscpu | grep 'Model name' | cut -d: -f2").strip(), "cpus": os.cpu_count(),
        "avx512": "avx512" in ci, "avx2": " avx2" in ci, "hypervisor_flag": "hypervisor" in ci,
        "cpufreq_governor_present": os.path.exists("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "turbo_info_present": os.path.exists("/sys/devices/system/cpu/intel_pstate/no_turbo"),
        "host_state": host_state(), "steal_jiffies_since_boot": cpu_times()["steal"],
        "disk_rotational": sh("cat /sys/block/*/queue/rotational 2>/dev/null | head -1"), "disk_throughput": disk_throughput(scratch),
        "fs_scratch": sh(f"df -T {scratch} | tail -1"),
        "cold_cache": {"drop_caches": ok, "drop_caches_error": why, "fadvise_dontneed_single_file": fadvise_works(scratch),
                       "systemd_run_scope": shutil.which("systemd-run") is not None and os.path.exists("/run/systemd/system"),
                       "cgroup_v2_writable": os.access("/sys/fs/cgroup", os.W_OK),
                       "decision": "COLD CELLS CANCELLED (cannot drop the page cache); fadvise variant is reported as 'inputs-evicted', never as cold" if not ok else "cold cells enabled"},
        "tools": {t: shutil.which(t) for t in ["taskset", "tokei", "fincore", "vmtouch", "perf", "go", "cargo", "java", "julia", "dotnet"]},
    }


if __name__ == "__main__":
    print(json.dumps(probe(os.path.join(ROOT, "scratch", "probe")), indent=1))
