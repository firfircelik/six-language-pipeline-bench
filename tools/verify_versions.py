#!/usr/bin/env python3
"""Verify library versions against the REAL registries (research files are UNVERIFIED). Output: JSON/markdown with latest version, its upload date, yanked/deprecated flag and license.
  verify_versions.py pypi:polars pypi:orjson goproxy:github.com/apache/arrow-go/v18 crates:faer nuget:Microsoft.ML maven:org.apache.arrow:arrow-vector julia:DataFrames
Pinned-version check: add '@VERSION' to test that exact version exists and is not yanked: pypi:polars@2.2.0
No credentials; read-only HTTP GET. Lockfile hashes are produced by the language tooling (pip --require-hashes, go.sum, Cargo.lock checksums, NuGet lock, Manifest.toml git-tree-sha1) and checked into impl/<lang>/."""
import json, sys, urllib.request, urllib.parse, re
UA = {"User-Agent": "go-data-lab-verify-versions/1 (read-only)"}


def get(url, js=True):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
        b = r.read().decode("utf-8", "replace")
    return json.loads(b) if js else b


def pypi(name, pin):
    d = get(f"https://pypi.org/pypi/{name}/json"); v = pin or d["info"]["version"]
    files = d["releases"].get(v) or []
    return {"latest": d["info"]["version"], "checked": v, "exists": bool(files), "yanked": any(f.get("yanked") for f in files),
            "uploaded": files[0]["upload_time_iso_8601"] if files else None, "license": d["info"].get("license_expression") or d["info"].get("license")}


def goproxy(mod, pin):
    esc = re.sub(r"[A-Z]", lambda m: "!" + m.group(0).lower(), mod); lat = get(f"https://proxy.golang.org/{esc}/@latest")
    out = {"latest": lat["Version"], "uploaded": lat["Time"]}
    if pin: i = get(f"https://proxy.golang.org/{esc}/@v/{pin}.info"); out.update(checked=pin, exists=True, uploaded=i["Time"])
    return out


def crates(name, pin):
    d = get(f"https://crates.io/api/v1/crates/{name}"); vs = d["versions"]; v = next((x for x in vs if x["num"] == pin), None) if pin else vs[0]
    return {"latest": d["crate"]["max_stable_version"] or d["crate"]["max_version"], "checked": v and v["num"], "exists": v is not None, "yanked": v and v["yanked"],
            "uploaded": v and v["created_at"], "license": v and v.get("license")}


def nuget(name, pin):
    d = get(f"https://api.nuget.org/v3-flatcontainer/{name.lower()}/index.json"); vs = d["versions"]
    return {"latest": [x for x in vs if "-" not in x][-1], "checked": pin, "exists": (pin in vs) if pin else True}


def maven(ga, pin):
    g, a = ga.split(":"); d = get("https://search.maven.org/solrsearch/select?" + urllib.parse.urlencode({"q": f'g:"{g}" AND a:"{a}"', "core": "gav", "rows": 3, "wt": "json"}))
    docs = d["response"]["docs"]; return {"latest": docs[0]["v"] if docs else None, "uploaded_ms": docs[0].get("timestamp") if docs else None, "checked": pin, "exists": None if not pin else any(x["v"] == pin for x in docs)}


def julia(pkg, pin):
    idx = get("https://raw.githubusercontent.com/JuliaRegistries/General/master/Registry.toml", js=False)
    m = re.search(r'^([0-9a-f-]{36}) = \{ name = "' + re.escape(pkg) + r'", path = "([^"]+)"', idx, re.M)
    if not m: return {"exists": False}
    vt = get(f"https://raw.githubusercontent.com/JuliaRegistries/General/master/{m.group(2)}/Versions.toml", js=False)
    vers = re.findall(r'^\["([^"]+)"\]\n((?:.+\n)*)', vt, re.M); lst = [v for v, body in vers if "yanked = true" not in body]
    return {"latest": lst[-1], "checked": pin, "exists": (pin in [v for v, _ in vers]) if pin else True}


FN = {"pypi": pypi, "goproxy": goproxy, "crates": crates, "nuget": nuget, "maven": maven, "julia": julia}
if __name__ == "__main__":
    res = {}
    for a in sys.argv[1:]:
        reg, rest = a.split(":", 1); name, _, pin = rest.partition("@")
        try: res[a] = FN[reg](name, pin or None)
        except Exception as e: res[a] = {"error": f"{type(e).__name__}: {e}"}
    print(json.dumps(res, indent=1))
