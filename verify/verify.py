#!/usr/bin/env python3
"""Verifier CLI (dataset-agnostic). Run with tools/.venv/bin/python.
  verify.py manifest --dataset D --lake L --out DIR            build a manifest (+ float reference columns)
  verify.py lake     --dataset D --lake L [--ref DIR] [--oracle DIR] [--no-dq]   3-way comparison, exit 1 if INVALID
  verify.py ds       --dataset D --out DS_OUT [--ref DS_REF] [--canonical CAN]
  verify.py table    --dataset D --out ICEBERG_OUT --canonical CAN
Report JSON goes to stdout (or --report FILE); a one-line verdict goes to stderr. Verdict VALID or INVALID."""
import argparse, importlib.util, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import core


def dataset_dir(name):
    return os.path.join(ROOT, "datasets", name)


def load_mod(dsdir, name):
    spec = importlib.util.spec_from_file_location(name, os.path.join(dsdir, name + ".py"))
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m


def finish(args, report):
    report["verdict"] = "VALID" if report["checks"] and all(c["status"] == "PASS" for c in report["checks"]) else "INVALID"
    s = json.dumps(report, indent=1)
    if getattr(args, "report", None):
        open(args.report, "w").write(s)
    else:
        print(s)
    fails = [c for c in report["checks"] if c["status"] != "PASS"]
    print(f"[verify] {report['kind']}: {report['verdict']} ({len(report['checks'])} checks, {len(fails)} failed)", file=sys.stderr)
    for c in fails[:12]:
        print(f"  FAIL {c['name']} {c['detail']}", file=sys.stderr)
    sys.exit(0 if report["verdict"] == "VALID" else 1)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for n in ("manifest", "lake", "ds", "table", "faults"):
        p = sub.add_parser(n); p.add_argument("--dataset", required=True); p.add_argument("--report")
        if n in ("manifest", "lake", "faults"): p.add_argument("--lake", required=True)
        if n == "faults": p.add_argument("--expected", required=True)
        if n == "manifest": p.add_argument("--out", required=True)
        if n == "lake":
            p.add_argument("--ref"); p.add_argument("--oracle"); p.add_argument("--no-dq", action="store_true")
        if n in ("ds", "table"):
            p.add_argument("--out", required=True); p.add_argument("--canonical"); p.add_argument("--ref")
    a = ap.parse_args()
    dsdir = dataset_dir(a.dataset); spec = core.load_spec(dsdir)
    ref_default = os.path.join(ROOT, "reference", a.dataset)
    if a.cmd == "manifest":
        os.makedirs(a.out, exist_ok=True)
        man = core.build_manifest(spec, a.lake, float_dir=os.path.join(a.out, "floats"))
        json.dump(man, open(os.path.join(a.out, "manifest.json"), "w"), indent=1)
        print(f"manifest written: {a.out}/manifest.json  tables={ {k: v['rows'] for k, v in man['tables'].items()} }"); return
    if a.cmd == "lake":
        ref = a.ref or os.path.join(ref_default, "python-ref")
        rm = json.load(open(os.path.join(ref, "manifest.json")))
        cm = core.build_manifest(spec, a.lake)
        checks = core.compare_manifests(spec, cm, rm, os.path.join(ref, "floats"), a.lake, "vs reference", skip_dq=a.no_dq)
        oracle_dir = a.oracle or os.path.join(ref_default, "oracle-duckdb")
        if os.path.exists(os.path.join(oracle_dir, "manifest.json")):
            om = json.load(open(os.path.join(oracle_dir, "manifest.json")))
            checks += core.compare_manifests(spec, cm, om, os.path.join(oracle_dir, "floats"), a.lake, "vs oracle(duckdb)", skip_dq=True)
        finish(a, {"kind": "lake", "lake": a.lake, "checks": checks})
    if a.cmd == "faults":
        exp = json.load(open(a.expected)); q = core.read_quarantine(a.lake)
        got = sorted((l, r, i) for v in q.values() for (l, r, i) in v)
        want = sorted((x["line_no"], x["reason"], x["id"]) for x in exp["quarantine"])
        m = core.build_manifest(spec, a.lake); rows = m["tables"]["silver/events"]["rows"]
        from collections import Counter
        checks = [
            {"name": "fixture: quarantined (line_no, reason, id) == published fault list", "status": "PASS" if got == want else "FAIL",
             "detail": "" if got == want else f"missing {[x for x in want if x not in got][:4]} unexpected {[x for x in got if x not in want][:4]}"},
            {"name": "fixture: reason code counts", "status": "PASS" if dict(Counter(r for _, r, _ in got)) == exp["reason_counts"] else "FAIL", "detail": str(dict(Counter(r for _, r, _ in got)))},
            {"name": "fixture: rows loaded == expected rows_ok", "status": "PASS" if rows == exp["rows_ok"] else "FAIL", "detail": f"{rows} vs {exp['rows_ok']}"}]
        finish(a, {"kind": "faults", "lake": a.lake, "checks": checks})
    if a.cmd == "ds":
        mod = load_mod(dsdir, spec["ds"]["checker"])
        ref = a.ref or os.path.join(ref_default, "ds-ref")
        can = a.canonical or os.path.join(ROOT, spec["dataset"]["canonical_dir"])
        checks = []
        def run(label, d, **kw):
            try:
                checks.extend(mod.check(a.out, d, can, spec["ds"]["params"], label=label, **kw))
            except Exception as e:  # missing keys etc. = contract violation, not a crash
                checks.append({"name": f"ds vs {label}: output matches contract format", "status": "FAIL", "detail": f"{type(e).__name__}: {e}"})
        run("reference", ref)
        orc = os.path.join(ref_default, "ds-oracle")
        if os.path.exists(os.path.join(orc, "ds.json")):
            run("oracle", orc, oracle=True)
        finish(a, {"kind": "ds", "out": a.out, "checks": checks})
    if a.cmd == "table":
        from table_check import check_iceberg
        can = a.canonical or os.path.join(ROOT, spec["dataset"]["canonical_dir"])
        finish(a, {"kind": "table", "out": a.out, "checks": check_iceberg(spec, a.out, can)})


if __name__ == "__main__":
    main()
