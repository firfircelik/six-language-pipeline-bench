#!/usr/bin/env python3
"""Code-LOC (non-blank, non-comment lines) for an impl, from the [loc] globs in impl.toml; also artifact size.
Interim counter: tokei is not installable here (no release asset reachable); PROTOCOL.md requires re-measuring with tokei before publication.
Config / generated code are excluded by construction (only the globs listed in impl.toml are counted)."""
import glob, json, os, sys, fnmatch
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
from common import ROOT, load_impl
LINE = {".go": "//", ".py": "#", ".rs": "//", ".java": "//", ".kt": "//", ".jl": "#", ".cs": "//"}


def count(path):
    n = 0; ext = os.path.splitext(path)[1]; c = LINE.get(ext, "//"); inblock = False
    for l in open(path, encoding="utf-8", errors="replace"):
        s = l.strip()
        if ext in (".go", ".rs", ".java", ".kt", ".cs"):
            if inblock:
                if "*/" in s: inblock = False
                continue
            if s.startswith("/*"):
                inblock = "*/" not in s; continue
        if ext == ".py" and s.startswith('"""') and s.endswith('"""') and len(s) > 5: continue
        if s and not s.startswith(c): n += 1
    return n


def du(p):
    p = os.path.join(ROOT, p)
    if os.path.isfile(p): return os.path.getsize(p)
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(p) for f in fs if os.path.isfile(os.path.join(d, f)))


if __name__ == "__main__":
    out = {}
    for name in sys.argv[1:]:
        c = load_impl(name); files = sorted({f for g in c["loc"]["globs"] for f in glob.glob(os.path.join(ROOT, g))
                                             if not any(fnmatch.fnmatch(os.path.basename(f), e) for e in c["loc"].get("exclude", []))})
        out[name] = {"code_lines": sum(count(f) for f in files), "files": len(files), "artifact_bytes": {p: du(p) for p in c["artifact"]["paths"]}}
    print(json.dumps(out, indent=1))
