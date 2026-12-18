#!/usr/bin/env python3
"""Memory-cap launcher for the memory-capped cells (2 GB / 4 GB).
cgroup memory control is not writable on this box (mkdir under /sys/fs/cgroup is denied, no systemd user bus), so the cap is a
virtual address-space limit (RLIMIT_AS) applied to the whole process tree before exec. Known caveat: runtimes that reserve large
virtual ranges without committing them (JVM, Go, .NET) can fail under RLIMIT_AS even below the cap; such failures are recorded as
"cap mechanism limit", not as an implementation result, unless the runtime heap cap below is used instead.
Runtime heap caps (committed heap, not address space), used when MEMCAP_MODE=heap:
  java   JVM_XMX=<cap>            (launcher reads JVM_XMX)
  go     GOMEMLIMIT=<cap>          (soft limit)
  dotnet DOTNET_GCHeapHardLimit=<hex bytes>
  julia  --heap-size-hint=<cap>   (soft hint: forces GC above the hint, not a hard limit; launcher reads JULIA_HEAP_HINT)
  python / python-native / rust: RLIMIT_AS, because these runtimes do not reserve huge address space.
Primary method per owner decision 2026-12-17 (MEMCAP_MODE=heap): in-runtime heap limits for go/java/dotnet/julia, RLIMIT_AS for python/python-native/rust.
MEMCAP_MODE=as keeps RLIMIT_AS for every row (secondary measurement for go/java/dotnet/julia).
Usage: memcap.py <cap e.g. 2G> -- <cmd...>"""
import os, resource, sys

def parse(c):
    return int(float(c[:-1]) * (1 << 30)) if c[-1] in "Gg" else int(c)

cap = parse(sys.argv[1]); argv = sys.argv[2:]
if argv and argv[0] == "--": argv = argv[1:]
mode = os.environ.get("MEMCAP_MODE", "as")
if mode == "heap":
    exe = " ".join(argv)
    if "javadata" in exe: os.environ["JVM_XMX"] = sys.argv[1].lower()
    elif "/godata" in exe or exe.startswith("godata"): os.environ["GOMEMLIMIT"] = str(cap)
    elif "dotdata" in exe: os.environ["DOTNET_GCHeapHardLimit"] = hex(cap)
    elif "jldata" in exe: os.environ["JULIA_HEAP_HINT"] = sys.argv[1].lower()
    else:
        resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
else:
    resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
os.execvp(argv[0], argv)
