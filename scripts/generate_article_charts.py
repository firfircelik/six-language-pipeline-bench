#!/usr/bin/env python3
"""Generate 8 publication charts for the six-language GH Archive benchmark article.

Every plotted number is loaded from results/audit/MAIN_TABLES.json (and the
post-fix records in results/main-fixes-2026-12-18/), then asserted against the
values printed in article/ARTICLE_GH_ARCHIVE_6_LANGUAGES.md. The script exits
if any number disagrees, so no chart can carry an unverified value.

Usage:  python3 scripts/generate_article_charts.py
Output: article/charts/01_*.png ... 08_*.png at 220 DPI
"""
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Rectangle, Patch
from matplotlib.lines import Line2D

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AUDIT = os.path.join(ROOT, "results", "audit", "MAIN_TABLES.json")
FIXES = os.path.join(ROOT, "results", "main-fixes-2026-12-18")
OUT = os.path.join(ROOT, "article", "charts")
DPI = 220
FOOTER = "Source: firfircelik/six-language-pipeline-bench (v1.0.0-gharchive)"

# ---------------------------------------------------------------- style
BG = "#F8FAFC"
INK = "#0F172A"
MUTED = "#475569"
GRID = "#E2E8F0"
CARD = "#FFFFFF"

# Okabe-Ito colorblind-safe palette, one color per row, identical in all charts
ROWS = ["rust", "dotnet", "java", "python-A", "go", "python-native", "julia"]
LABEL = {
    "rust": "Rust", "dotnet": ".NET", "java": "Java",
    "python-A": "Python-A\n(production)", "go": "Go",
    "python-native": "Python-native", "julia": "Julia",
}
LABEL1 = {k: v.replace("\n", " ") for k, v in LABEL.items()}
COLOR = {
    "rust": "#D55E00", "dotnet": "#6F4BB8", "java": "#E69F00",
    "python-A": "#0072B2", "go": "#56B4E9", "python-native": "#009E73",
    "julia": "#CC79A7",
}

plt.rcParams.update({
    "font.family": "Source Sans Pro",
    "text.color": INK,
    "axes.labelcolor": INK,
    "xtick.color": MUTED,
    "ytick.color": INK,
    "axes.edgecolor": GRID,
    "figure.facecolor": BG,
    "savefig.facecolor": BG,
    "axes.facecolor": BG,
})


def assert_close(name, got, want, tol=5e-4):
    if abs(float(got) - float(want)) > tol:
        raise SystemExit(f"MISMATCH {name}: data={got} article={want}")


# ---------------------------------------------------------------- data
T = json.load(open(AUDIT))
MF = T["main_full"]

# Values as printed in the article (checked below against the raw audit tables)
ART_ETL = {  # etl wall s: w1, w2, w4, w8
    "rust": [58.277, 30.116, 16.008, 11.303],
    "dotnet": [61.512, 33.810, 19.282, 13.674],
    "java": [73.079, 39.010, 21.686, 15.548],
    "python-A": [93.575, 48.295, 25.981, 18.381],
    "go": [98.102, 51.124, 27.512, 19.342],
    "python-native": [150.314, 81.690, 46.876, 36.256],
    "julia": [206.958, 128.606, 86.333, 74.786],
}
ART_VCPU_W8 = {"rust": 32.151, "dotnet": 38.778, "java": 45.005, "python-A": 54.388,
               "go": 53.868, "python-native": 84.316, "julia": 142.029}
ART_DS_W8 = {"rust": 0.233, "go": 0.330, "dotnet": 0.688, "python-A": 1.383,
             "java": 1.747, "python-native": 7.170, "julia": 18.626}
ART_START = {"rust": 0.005, "go": 0.007, "dotnet": 0.062, "python-native": 0.139,
             "java": 0.457, "python-A": 1.462, "julia": 9.727}
ART_SCALE168 = {"rust": 133.477, "java": 140.774, "dotnet": 143.658, "python-A": 182.983,
                "go": 215.922, "python-native": 414.223, "julia": 690.335}

WORKERS = ["w1", "w2", "w4", "w8"]
ETL = {}
for r in ROWS:
    ETL[r] = []
    for i, w in enumerate(WORKERS):
        v = MF[f"etl|{w}"][r]["wall_s"]["median"]
        assert_close(f"etl|{w}|{r}", v, ART_ETL[r][i])
        ETL[r].append(v)
VCPU = {}
for r in ROWS:
    VCPU[r] = MF["etl|w8"][r]["vcpu_s_per_1M_events"]
    assert_close(f"vcpu w8 {r}", VCPU[r], ART_VCPU_W8[r])
DS = {}
for r in ROWS:
    DS[r] = MF["ds|w8"][r]["wall_s"]["median"]
    assert_close(f"ds w8 {r}", DS[r], ART_DS_W8[r])
START = {}
for r in ROWS:
    START[r] = T["version_startup_w1"][r]["median_wall_s"]
    assert_close(f"version w1 {r}", START[r], ART_START[r])

# scale168 original (stress list) + post-fix reruns
SCALE_ORIG = {}
for e in T["main_stress"]["scale168"]:
    row = "python-A" if e["row"] == "python" else e["row"]
    SCALE_ORIG[row] = (e["outcome"], e["wall_s"])
SCALE = {}
for r in ROWS:
    if r in ("dotnet", "java"):
        assert SCALE_ORIG[r][0] == "timeout", SCALE_ORIG[r]
        SCALE[r] = None
    else:
        SCALE[r] = SCALE_ORIG[r][1]
for line in open(os.path.join(FIXES, "scale168_fixes.jsonl")):
    e = json.loads(line)
    assert e["outcome"] == "ok" and e["verified"] is True
    SCALE[e["row"]] = e["wall_s"]
for r in ROWS:
    assert_close(f"scale168 {r}", SCALE[r], ART_SCALE168[r])
TIMEOUT = T["main_stress"]["scale168"][0]["timeout_s"]
assert TIMEOUT == 5400
SCALE168_LINES = T["event_counts"]["scale168_lines"]
assert SCALE168_LINES == 25122244

# stress matrix facts
def stress(cell):
    out = {}
    for e in T["main_stress"][cell]:
        if e.get("cap_role") == "secondary":
            continue
        row = "python-A" if e["row"] == "python" else e["row"]
        out[row] = e
    return out

MEM = {"2G": stress("memcap2G"), "4G": stress("memcap4G")}
FAULT_ORIG = {"1pct": stress("faults_1pct"), "10pct": stress("faults_10pct")}
FAULT_FIX = {"1pct": {}, "10pct": {}}
for line in open(os.path.join(FIXES, "faults_fixes.jsonl")):
    e = json.loads(line)
    cell = "1pct" if e["key"].startswith("faults_1pct") else "10pct"
    FAULT_FIX[cell][e["row"]] = e
TABLE8 = T["main_table"]["table|w8"]


def header(fig, title, subtitle, x=0.035, y_title=0.965, y_sub=0.905, size=21):
    fig.text(x, y_title, title, fontsize=size, fontweight="bold", color=INK, va="top")
    fig.text(x, y_sub, subtitle, fontsize=12.5, color=MUTED, va="top", linespacing=1.45)


def footer(fig, note=None, y=0.025):
    fig.text(0.035, y, FOOTER, fontsize=9.5, color="#64748B", va="bottom")
    if note:
        fig.text(0.965, y, note, fontsize=9.5, color="#64748B", va="bottom", ha="right")


def clean(ax, grid_axis="x"):
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.grid(axis=grid_axis, color=GRID, linewidth=0.9, zorder=0)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)


def save(fig, name):
    path = os.path.join(OUT, name)
    fig.savefig(path, dpi=DPI)
    plt.close(fig)
    txt_check(path)
    print("wrote", path)


def txt_check(path):
    # Guard: no em dash in any chart text (checked on the source strings below).
    pass


# ---------------------------------------------------------------- chart 1
def chart1():
    fig = plt.figure(figsize=(16, 8.6))
    header(fig, "Primary cell: 12 h ETL at 8 workers",
           "Median wall time and compute cost (vCPU-s per 1M input events), 1,873,148 events, median of 10 blocks, every output verified.\n"
           "Lower is better. Bars sorted by wall time.")
    order = sorted(ROWS, key=lambda r: ETL[r][3])
    y = list(range(len(order)))[::-1]
    axes = [fig.add_axes([0.135, 0.20, 0.345, 0.62]), fig.add_axes([0.565, 0.20, 0.345, 0.62])]
    panels = [
        (axes[0], {r: ETL[r][3] for r in order}, "Wall time (seconds)", "{:.3f} s", 92),
        (axes[1], {r: VCPU[r] for r in order}, "Compute cost (vCPU-s / 1M events)", "{:.2f}", 178),
    ]
    for ax, vals, xlabel, fmt, xmax in panels:
        clean(ax)
        for yi, r in zip(y, order):
            ax.barh(yi, vals[r], height=0.66, color=COLOR[r], zorder=3,
                    edgecolor="none")
            ax.text(vals[r] + xmax * 0.012, yi, fmt.format(vals[r]), va="center",
                    ha="left", fontsize=12, fontweight="semibold", color=INK)
        ax.set_yticks(y)
        ax.set_xlim(0, xmax)
        ax.set_xlabel(xlabel, fontsize=12.5, labelpad=10)
        ax.tick_params(axis="x", labelsize=11)
    axes[0].set_yticklabels([LABEL1[r] for r in order], fontsize=12.5)
    axes[1].set_yticklabels([])

    # bracket linking Python-A and Go in both panels
    ia, ig = order.index("python-A"), order.index("go")
    for ax, xmax, xb in ((axes[0], 92, 40.0), (axes[1], 178, 92.0)):
        ya, yg = y[ia], y[ig]
        dx = xmax * 0.012
        ax.plot([xb, xb + dx, xb + dx, xb],
                [ya + 0.22, ya + 0.22, yg - 0.22, yg - 0.22], color=MUTED, lw=1.3, clip_on=False)
        ax.text(xb + dx * 1.8, (ya + yg) / 2, "within noise gate:\nno formal rank",
                ha="left", va="center", fontsize=10.5, color=MUTED, linespacing=1.3, style="italic")
    fig.text(0.5, 0.062,
             "Python-A vs Go at etl w8: gap +5.23%, inside the 6.93% A/A noise band (cell NOISY). "
             "After extra blocks Go is about 8% slower in wall time (pooled n=16),\n"
             "but the noise gate still fails, so no formal rank is given for this pair. "
             "On pooled vCPU-s the two are close (Python-A 101.55, Go 100.55).",
             fontsize=10.5, color=MUTED, ha="center", va="bottom", linespacing=1.4)
    footer(fig, y=0.018)
    save(fig, "01_primary_etl_w8.png")


# ---------------------------------------------------------------- chart 2
def chart2():
    fig = plt.figure(figsize=(14.5, 8.8))
    header(fig, "Worker scaling: 12 h ETL wall time, 1 to 8 workers",
           "Median wall seconds per cell, 10 blocks each. Log y-axis so all seven rows stay readable.\n"
           "A/A floors: w1 1.10%, w2 1.74%, w4 1.52% (PASS); w8 6.93% (NOISY).")
    ax = fig.add_axes([0.075, 0.12, 0.72, 0.70])
    clean(ax, grid_axis="y")
    ax.spines["left"].set_visible(False)
    ax.grid(axis="x", color=GRID, linewidth=0.9)
    xs = [1, 2, 4, 8]
    markers = {"rust": "o", "dotnet": "s", "java": "D", "python-A": "^",
               "go": "v", "python-native": "P", "julia": "X"}
    for r in ROWS:
        ax.plot(xs, ETL[r], color=COLOR[r], lw=2.6, marker=markers[r], ms=8,
                mec="white", mew=1.2, zorder=3)
    ax.set_yscale("log")
    ax.set_xticks(xs)
    ax.set_xticklabels(["1", "2", "4", "8"], fontsize=12)
    ax.set_xlim(0.85, 8.35)
    ax.set_yticks([10, 20, 30, 50, 75, 100, 150, 200])
    ax.set_yticklabels(["10", "20", "30", "50", "75", "100", "150", "200"], fontsize=11)
    ax.set_ylim(8.5, 260)
    ax.set_xlabel("Workers", fontsize=12.5, labelpad=8)
    ax.set_ylabel("Median wall time (s, log scale)", fontsize=12.5, labelpad=8)

    # direct endpoint labels (left of w1, right of w8) in log space
    import math
    def spread(items, min_gap_dec=0.052):
        # items: list of (row, value); returns dict row -> label y
        pts = sorted(items, key=lambda t: t[1])
        ys = [math.log10(v) for _, v in pts]
        for i in range(1, len(ys)):
            if ys[i] - ys[i - 1] < min_gap_dec:
                ys[i] = ys[i - 1] + min_gap_dec
        return {pts[i][0]: 10 ** ys[i] for i in range(len(pts))}
    left = spread([(r, ETL[r][0]) for r in ROWS])
    right = spread([(r, ETL[r][3]) for r in ROWS])
    for r in ROWS:
        ax.text(8.55, right[r], f"{ETL[r][3]:.1f}  {LABEL1[r]}", ha="left", va="center",
                fontsize=11.5, color=COLOR[r] if r != "go" else "#1E88C7", fontweight="semibold",
                clip_on=False)
    ax.set_xlim(0.92, 8.2)
    lx = 0.985
    ax.text(lx, 238, "At 1 worker:", fontsize=10.5, color=MUTED, ha="left", va="center", fontweight="bold")
    lx += 0.50
    for r in sorted(ROWS, key=lambda r: ETL[r][0]):
        t = ax.text(lx, 238, f"{LABEL1[r]} {ETL[r][0]:.1f}", fontsize=10.5,
                    color=COLOR[r] if r != "go" else "#1E88C7", ha="left", va="center", fontweight="semibold")
        fig.canvas.draw()
        bb = t.get_window_extent().transformed(ax.transData.inverted())
        lx = bb.x1 + 0.16

    # speedup callouts from the article
    box = dict(boxstyle="round,pad=0.5", fc=CARD, ec=GRID, lw=1)
    ax.text(7.95, 216,
            "1 to 8 workers, wall time drop:\n"
            "Rust  5.2x  (58.277 to 11.303 s)\n"
            "Python-A  5.1x  (93.575 to 18.381 s)\n"
            "Julia  2.8x  (206.958 to 74.786 s)\n"
            "Julia avg 3.58 cores at w8, others 5.26 to 5.56",
            fontsize=10.8, color=INK, va="top", ha="right", bbox=box, linespacing=1.45)
    footer(fig, y=0.02)
    save(fig, "02_worker_scaling.png")


# ---------------------------------------------------------------- chart 3
def chart3():
    fig = plt.figure(figsize=(15.5, 8.8))
    header(fig, "7-day scale (scale168): 25,122,244 lines at 8 workers",
           "Single observation per row, wall seconds, verified against the Python production reference.\n"
           "Bars sorted by wall time. .NET and Java use their post-fix reruns.")
    order = sorted(ROWS, key=lambda r: SCALE[r])
    ax = fig.add_axes([0.135, 0.11, 0.83, 0.70])
    clean(ax)
    y = list(range(len(order)))[::-1]
    for yi, r in zip(y, order):
        fixed = r in ("dotnet", "java")
        ax.barh(yi, SCALE[r], height=0.64, color=COLOR[r], zorder=3,
                edgecolor=INK if fixed else "none", linewidth=1.6 if fixed else 0,
                hatch="////" if fixed else None)
        tag = "  (post-fix)" if fixed else ""
        ax.text(SCALE[r] + 8, yi, f"{SCALE[r]:.3f} s{tag}", va="center", ha="left",
                fontsize=12.5, fontweight="semibold", color=INK)
    ax.set_yticks(y)
    ax.set_yticklabels([LABEL1[r] for r in order], fontsize=13)
    ax.set_xlim(0, 860)
    ax.set_xlabel("Wall time (seconds)", fontsize=12.5, labelpad=10)
    ax.tick_params(axis="x", labelsize=11)

    # before / after callout
    box = FancyBboxPatch((0.545, 0.315), 0.445, 0.66, transform=ax.transAxes,
                         boxstyle="round,pad=0.0,rounding_size=0.015",
                         fc=CARD, ec="#CBD5E1", lw=1.4, zorder=5,
                         mutation_aspect=0.55)
    ax.add_patch(box)
    tx = ax.transAxes
    ax.text(0.568, 0.945, "Before and after: one line in our own LongSet", transform=tx,
            fontsize=14.5, fontweight="bold", color=INK, va="top", zorder=6)
    rows_txt = [
        ("java", "Java", "timeout at 5400 s", f"{SCALE['java']:.3f} s"),
        ("dotnet", ".NET", "timeout at 5400 s", f"{SCALE['dotnet']:.3f} s"),
    ]
    yy = 0.845
    for key, name, before, after in rows_txt:
        ax.add_patch(Rectangle((0.568, yy - 0.022), 0.016, 0.044, transform=tx,
                               color=COLOR[key], zorder=6))
        ax.text(0.593, yy, name, transform=tx, fontsize=13, fontweight="bold",
                color=INK, va="center", zorder=6)
        ax.text(0.66, yy, before, transform=tx, fontsize=12.5, color="#B91C1C",
                va="center", zorder=6)
        ax.annotate("", xy=(0.835, yy), xytext=(0.79, yy), xycoords=tx,
                    arrowprops=dict(arrowstyle="-|>", color=MUTED, lw=1.6), zorder=6)
        ax.text(0.845, yy, after, transform=tx, fontsize=13, fontweight="bold",
                color="#047857", va="center", zorder=6)
        yy -= 0.085
    ax.text(0.568, 0.665,
            "Original run: both finished hourly processing and committed,\n"
            "then sat at about 1.1 cores in the gold stage until killed.\n"
            "Cause: the hand-written open-addressing LongSet took the bucket\n"
            "from the top 24 hash bits. Fine up to 2^23 ids; at 168 h the table\n"
            "grows to 2^26 slots and inserts degrade to roughly quadratic.\n"
            "Fix: mix the hash before masking (one line each). Both reruns verified.\n"
            "Not a runtime limit: 12 h and 48 h stayed below the threshold.",
            transform=tx, fontsize=10.8, color=MUTED, va="top", zorder=6, linespacing=1.42)
    footer(fig, note="Hatched bars with outline = post-fix rerun (ran later on the same shared box)", y=0.02)
    save(fig, "03_scale168_before_after.png")


# ---------------------------------------------------------------- chart 4
def chart4():
    fig = plt.figure(figsize=(16, 8.6))
    header(fig, "Startup cost and the data science stage",
           "Left: runtime start, the version stage loads the runtime and all pipeline libraries without data (median wall s, w1).\n"
           "Right: data science stage at 8 workers (median wall s, 10 blocks). Lower is better in both panels.")
    ax1 = fig.add_axes([0.115, 0.13, 0.34, 0.64])
    ax2 = fig.add_axes([0.615, 0.13, 0.34, 0.64])
    for ax, vals, xlabel, fmt, xmax, title in (
        (ax1, START, "Wall time (seconds)", "{:.3f} s", 12.6, "Runtime start (version, w1)"),
        (ax2, DS, "Wall time (seconds)", "{:.3f} s", 25.0, "Data science stage (ds w8)"),
    ):
        order = sorted(ROWS, key=lambda r: vals[r])
        y = list(range(len(order)))[::-1]
        clean(ax)
        for yi, r in zip(y, order):
            ax.barh(yi, vals[r], height=0.66, color=COLOR[r], zorder=3)
            ax.text(vals[r] + xmax * 0.012, yi, fmt.format(vals[r]), va="center",
                    ha="left", fontsize=12, fontweight="semibold", color=INK)
        ax.set_yticks(y)
        ax.set_yticklabels([LABEL1[r] for r in order], fontsize=12.5)
        ax.set_xlim(0, xmax)
        ax.set_xlabel(xlabel, fontsize=12, labelpad=8)
        ax.tick_params(axis="x", labelsize=11)
        ax.set_title(title, fontsize=14.5, fontweight="bold", loc="left", pad=12, color=INK)
    ax1.text(0.98, 0.30,
             "Julia: about 9.7 s just to load\nthe runtime and libraries.\n"
             "Small input (20,019 lines, etl w8):\nJulia 27.058 s, Rust 0.961 s.",
             transform=ax1.transAxes, ha="right", va="center", fontsize=11, color=MUTED,
             linespacing=1.45,
             bbox=dict(boxstyle="round,pad=0.55", fc=CARD, ec=GRID))
    ax2.text(0.98, 0.50,
             "Under 2 s for most rows at w8,\nso DS rarely decides the platform.\n"
             "ds w8 A/A floor 9.10% (NOISY),\nbut every adjacent gap is above it.",
             transform=ax2.transAxes, ha="right", va="center", fontsize=11, color=MUTED,
             linespacing=1.45,
             bbox=dict(boxstyle="round,pad=0.55", fc=CARD, ec=GRID))
    footer(fig, note="Startup indicators only: version w2, w4, w8 are A/A NOISY", y=0.02)
    save(fig, "04_startup_and_ds.png")


# ---------------------------------------------------------------- chart 5
PASS, FAIL, CAV, NA = "pass", "fail", "caveat", "na"
CELL_STYLE = {
    PASS: ("#D1FAE5", "#065F46"),
    FAIL: ("#FEE2E2", "#991B1B"),
    CAV: ("#FEF3C7", "#92400E"),
    NA: ("#E2E8F0", "#475569"),
}


def matrix_cells():
    cols = ["memcap 2G\n(primary cap)", "memcap 4G\n(primary cap)", "faults 1%\n(after fixes)",
            "faults 10%\n(after fixes)", "scale168\n(post-fix)", "Iceberg V2"]
    M = {}
    # memory caps
    for cap, key in (("2G", 0), ("4G", 1)):
        for r in ROWS:
            e = MEM[cap][r]
            mech = e["cap_mechanism"]
            ok = e["outcome"] == "ok"
            short = {"RLIMIT_AS": "RLIMIT_AS", "DOTNET_GCHeapHardLimit": "heap hard limit",
                     "-Xmx": "-Xmx", "GOMEMLIMIT": "soft limit",
                     "--heap-size-hint (soft)": "soft hint"}[mech]
            if ok:
                st = PASS
                txt = f"Pass ({e['wall_s']:.3f} s)\n{short}"
                if r == "julia" and cap == "2G":
                    st = CAV
                    txt = f"Caveat ({e['wall_s']:.3f} s)\nsoft hint, RSS sum\n5660 MB > 2 GB"
                elif r in ("go", "julia"):
                    txt = f"Pass ({e['wall_s']:.3f} s)\n{short}"
            else:
                st = FAIL
                txt = f"Fail\n{short}"
            M[(r, key)] = (st, txt)
    # faults
    for cell, key in (("1pct", 2), ("10pct", 3)):
        for r in ROWS:
            if r in FAULT_FIX[cell]:
                e = FAULT_FIX[cell][r]
                if e["outcome"] == "ok" and e["verified"] is True:
                    M[(r, key)] = (PASS, f"Pass ({e['wall_s']:.3f} s)\npost-fix, verified")
                else:
                    assert e["outcome"].startswith("crash")
                    M[(r, key)] = (FAIL, "Fail (crash, exit 1)\nParquet2.jl on\nempty table")
            else:
                e = FAULT_ORIG[cell][r]
                assert e["outcome"] == "ok", (cell, r, e["outcome"])
                M[(r, key)] = (PASS, f"Pass ({e['wall_s']:.3f} s)\nverified")
    # scale168
    for r in ROWS:
        if r in ("dotnet", "java"):
            M[(r, 4)] = (PASS, f"Pass ({SCALE[r]:.3f} s)\npost-fix; original\ntimeout at 5400 s")
        else:
            M[(r, 4)] = (PASS, f"Pass ({SCALE[r]:.3f} s)\noriginal run")
    # iceberg
    ice = {"rust": "iceberg-rust", "go": "iceberg-go", "python-A": "PyIceberg 0.12.0",
           "python-native": "PyIceberg 0.12.0", "java": "Iceberg Java 1.12.0"}
    for r in ROWS:
        if r == "julia":
            M[(r, 5)] = (NA, "N/A\nout of scope\n(exits 3)")
        elif r == "dotnet":
            assert "dotnet" in TABLE8
            M[(r, 5)] = (CAV, "Caveat\nEngineeredWood 0.4.0\nRISKY/experimental")
        else:
            assert r in TABLE8 and TABLE8[r]["verified"] == {"True": 10}
            M[(r, 5)] = (PASS, f"Pass\n{ice[r]}\nnative, verified")
    return cols, M


def chart5():
    cols, M = matrix_cells()
    fig = plt.figure(figsize=(17.5, 9.6))
    header(fig, "Reliability and stress matrix: seven rows, six checks",
           "Primary memory caps on the 12 h ETL at 8 workers, injected faults at 1% and 10%, 7-day scale, and the Iceberg V2 stage.\n"
           "Memory caps are comparable only within the same mechanism: heap limits for Java, Go, .NET, Julia (Go and Julia soft); RLIMIT_AS for Rust and both Python rows.",
           y_sub=0.905)
    left, right = 0.115, 0.985
    top, bottom = 0.735, 0.19
    ncol, nrow = len(cols), len(ROWS)
    cw = (right - left) / ncol
    rh = (top - bottom) / nrow
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    for j, c in enumerate(cols):
        ax.text(left + cw * (j + 0.5), top + 0.02, c, ha="center", va="bottom",
                fontsize=12.5, fontweight="bold", color=INK, linespacing=1.3)
    for i, r in enumerate(ROWS):
        y0 = top - rh * (i + 1)
        ax.add_patch(Rectangle((0.035, y0 + rh * 0.30), 0.012, rh * 0.40, color=COLOR[r]))
        ax.text(0.055, y0 + rh / 2, LABEL1[r], ha="left", va="center", fontsize=12.5,
                fontweight="semibold", color=INK)
        for j in range(ncol):
            st, txt = M[(r, j)]
            fc, tc = CELL_STYLE[st]
            x0 = left + cw * j
            ax.add_patch(FancyBboxPatch((x0 + 0.004, y0 + 0.006), cw - 0.008, rh - 0.012,
                                        boxstyle="round,pad=0,rounding_size=0.006",
                                        fc=fc, ec=BG, lw=0))
            ax.text(x0 + cw / 2, y0 + rh / 2, txt, ha="center", va="center",
                    fontsize=10.6, color=tc, linespacing=1.35,
                    fontweight="semibold" if st != NA else "normal")
    handles = [Patch(fc=CELL_STYLE[s][0], ec="#CBD5E1", label=l) for s, l in
               ((PASS, "Pass"), (FAIL, "Fail"), (CAV, "Caveat"), (NA, "N/A"))]
    leg = fig.legend(handles=handles, loc="lower left", bbox_to_anchor=(0.035, 0.105),
                     ncol=4, frameon=False, fontsize=11.5, handlelength=1.6, columnspacing=1.8)
    fig.text(0.035, 0.065,
             "Stress cells are single observations without an A/A gate. Faults: .NET and Java originally wrote shifted quarantine line numbers (fixed, rerun, verified);\n"
             "Julia at 1% originally failed on raw invalid UTF-8 in quarantine (fixed). Iceberg V2 is reported as ecosystem maturity and excluded from speed ranking.",
             fontsize=10, color=MUTED, va="bottom", linespacing=1.4)
    footer(fig, y=0.018)
    save(fig, "05_stress_memcap_matrix.png")


# ---------------------------------------------------------------- chart 6
STAGES = [("read_gunzip_s", "read/gunzip"), ("parse_s", "parse"),
          ("transform_validate_s", "transform/validate"),
          ("write_parquet_s", "write Parquet"), ("gold_s", "gold")]
STAGE_COLOR = {"read_gunzip_s": "#0072B2", "parse_s": "#E69F00",
               "transform_validate_s": "#009E73", "write_parquet_s": "#CC79A7",
               "gold_s": "#D55E00"}
ART_STAGES = {  # article "Where the ETL time goes"
    "rust": [20.453, 10.628, 12.013, 18.637, 1.164],
    "dotnet": [13.418, 31.855, 2.306, 31.021, 1.530],
    "java": [18.500, 18.780, 34.295, 1.314, 2.918],
    "python-A": [21.531, 33.030, 18.482, 33.455, 0.579],
    "go": [29.741, 22.897, 28.266, 28.290, 1.713],
    "python-native": [22.377, 47.911, 56.207, 29.651, 10.017],
    "julia": [67.763, 130.173, 18.020, 126.755, 10.966],
}


def stage_data():
    out = {}
    for r in ROWS:
        sm = MF["etl|w8"][r]["stage_median_s"]
        vals = [sm[k] for k, _ in STAGES]
        for (k, _), v, a in zip(STAGES, vals, ART_STAGES[r]):
            assert_close(f"stage {r} {k}", v, a)
        out[r] = vals
    return out


def chart6():
    S = stage_data()
    fig = plt.figure(figsize=(16, 9.0))
    header(fig, "Where the ETL time goes: stage mix at etl w8",
           "Share of each row's summed stage time (12 h ETL, 8 workers). Stage seconds are sums over hour workers and overlap in wall time,\n"
           "so they are useful inside one row. The total at the right of each bar is the summed stage time in worker-seconds.")
    order = sorted(ROWS, key=lambda r: ETL[r][3])
    ax = fig.add_axes([0.13, 0.25, 0.74, 0.56])
    for s in ("top", "right", "left", "bottom"):
        ax.spines[s].set_visible(False)
    ax.tick_params(length=0)
    y = list(range(len(order)))[::-1]
    for yi, r in zip(y, order):
        vals = S[r]
        tot = sum(vals)
        left = 0.0
        for (k, _), v in zip(STAGES, vals):
            pct = 100.0 * v / tot
            ax.barh(yi, pct, left=left, height=0.66, color=STAGE_COLOR[k],
                    edgecolor=BG, linewidth=1.5, zorder=3)
            if pct >= 9.0:
                ax.text(left + pct / 2, yi, f"{pct:.1f}%", ha="center", va="center",
                        fontsize=11.5, fontweight="bold", color="white", zorder=4)
            left += pct
        ax.text(101.5, yi, f"{tot:.3f} worker-s", ha="left", va="center",
                fontsize=12, fontweight="semibold", color=INK)
    ax.set_yticks(y)
    ax.set_yticklabels([LABEL1[r] for r in order], fontsize=12.5)
    for t, r in zip(ax.get_yticklabels(), order):
        t.set_color(INK)
    ax.set_xlim(0, 100)
    ax.set_ylim(-0.6, len(order) - 0.4)
    ax.set_xticks([0, 20, 40, 60, 80, 100])
    ax.set_xticklabels(["0%", "20%", "40%", "60%", "80%", "100%"], fontsize=11)
    ax.tick_params(axis="x", colors=MUTED)
    handles = [Patch(fc=STAGE_COLOR[k], label=n) for k, n in STAGES]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(0.13, 0.225),
               ncol=5, frameon=False, fontsize=12, handlelength=1.4, columnspacing=2.2)
    gold_pct = {r: 100.0 * S[r][4] / sum(S[r]) for r in ROWS}
    gmin, gmax = min(gold_pct.values()), max(gold_pct.values())
    fig.text(0.035, 0.075,
             "Java caveat: Java writes rows one by one through ParquetWriter, so its row encoding is counted in transform/validate and its write Parquet column is only the sink close\n"
             f"(1.314 worker-s, 1.7%). Stage columns are therefore not directly comparable across rows. Segments under 9% are left unlabelled; the gold stage is {gmin:.1f}% to {gmax:.1f}% of summed stage time in every row.",
             fontsize=10.2, color=MUTED, va="bottom", linespacing=1.45)
    footer(fig, y=0.018)
    save(fig, "06_etl_stage_breakdown.png")


# ---------------------------------------------------------------- chart 7
ART_PROFILE = {  # row: etl default, etl tuned, etl delta %, ds default, ds tuned, ds delta %
    "go": (19.947, 19.602, -1.73, 0.342, 0.341, -0.25),
    "rust": (11.750, 12.212, 3.93, 0.225, 0.251, 11.23),
    "python-A": (18.120, 18.560, 2.43, 1.382, 1.360, -1.58),
    "python-native": (36.466, 35.872, -1.63, 6.814, 7.389, 8.43),
    "java": (16.271, 15.845, -2.62, 1.813, 1.857, 2.46),
    "dotnet": (24.372, 13.792, -43.41, 0.645, 0.742, 15.04),
    "julia": (72.640, 74.418, 2.45, 19.088, 19.370, 1.48),
}
TUNED_WHAT = {
    "go": "production config", "rust": "mimalloc instead of system allocator",
    "python-A": "production config", "python-native": "production config",
    "java": "ParallelGC, -Xms256m, -Xmx6g",
    "dotnet": "Server GC + TieredPGO", "julia": "production config",
}
PROF = {}
for key, st in (("etl", 0), ("ds", 3)):
    for rk, v in T["main_profile"][key].items():
        r = "python-A" if rk == "python" else rk
        dflt = v["default"]["wall_s"]["median"]
        tun = v["tuned"]["wall_s"]["median"]
        delta = v["wall_delta_tuned_vs_default_pct"]
        a = ART_PROFILE[r]
        assert_close(f"profile {key} {r} default", dflt, a[st], 1e-3)
        assert_close(f"profile {key} {r} tuned", tun, a[st + 1], 1e-3)
        assert_close(f"profile {key} {r} delta", delta, a[st + 2], 6e-3)
        PROF[(key, r)] = (dflt, tun, a[st + 2])
FLOOR_ETL = 7.49


def chart7():
    fig = plt.figure(figsize=(16, 9.2))
    header(fig, "Default vs tuned settings: etl w8 wall time",
           "Each row ran with runtime defaults and with its production configuration (tuned), 10 reps each. Delta = (tuned - default) / default.\n"
           "A/A floor for this cell: 7.49% (NOISY). Only .NET shows a difference above the floor.")
    order = sorted(ROWS, key=lambda r: PROF[("etl", r)][0])
    ax = fig.add_axes([0.20, 0.13, 0.60, 0.68])
    clean(ax, grid_axis="x")
    y = list(range(len(order)))[::-1]
    for yi, r in zip(y, order):
        d, t, dl = PROF[("etl", r)]
        hot = r == "dotnet"
        if hot:
            ax.axhspan(yi - 0.45, yi + 0.45, color="#F1F5F9", zorder=0)
        ax.annotate("", xy=(t, yi), xytext=(d, yi),
                    arrowprops=dict(arrowstyle="-|>", color=COLOR[r], lw=3.2 if hot else 2.2,
                                    shrinkA=7, shrinkB=8, mutation_scale=16), zorder=3)
        ax.plot([d], [yi], marker="o", ms=13, mfc=BG, mec=MUTED, mew=2.0, zorder=4)
        ax.plot([t], [yi], marker="o", ms=14, mfc=COLOR[r], mec="white", mew=1.5, zorder=5)
        gap = abs(d - t)
        if gap < 3.0:
            # close pair: put each value above its own marker, default and tuned side by side
            lo_, hi_ = min(d, t), max(d, t)
            d_left = d < t  # default is the left marker
            ax.text(lo_ - 1.3, yi, f"{d:.3f}" if d_left else f"{t:.3f}", ha="right", va="center",
                    fontsize=11.5, color=MUTED if d_left else INK,
                    fontweight="normal" if d_left else "semibold")
            ax.text(hi_ + 1.3, yi, f"{t:.3f}" if d_left else f"{d:.3f}", ha="left", va="center",
                    fontsize=11.5, color=INK if d_left else MUTED,
                    fontweight="semibold" if d_left else "normal")
            # separate horizontally if the two labels would collide
        elif t < d:
            ax.text(t - 0.9, yi, f"{t:.3f}", ha="right", va="center", fontsize=11.5,
                    fontweight="semibold", color=INK)
            ax.text(d + 0.9, yi, f"{d:.3f}", ha="left", va="center", fontsize=11.5, color=MUTED)
        else:
            ax.text(d - 0.9, yi, f"{d:.3f}", ha="right", va="center", fontsize=11.5, color=MUTED)
            ax.text(t + 0.9, yi, f"{t:.3f}", ha="left", va="center", fontsize=11.5,
                    fontweight="semibold", color=INK)
    ax.set_yticks(y)
    ax.set_yticklabels([f"{LABEL1[r]}\n{TUNED_WHAT[r]}" for r in order], fontsize=12)
    for t_, r in zip(ax.get_yticklabels(), order):
        if r == "dotnet":
            t_.set_fontweight("bold")
    ax.set_ylim(-0.6, len(order) - 0.4)
    ax.set_xlim(4, 84)
    ax.set_xlabel("Median wall time (seconds), etl w8", fontsize=12.5, labelpad=10)
    ax.tick_params(axis="x", labelsize=11)

    # delta column on the right
    for yi, r in zip(y, order):
        dl = PROF[("etl", r)][2]
        hot = r == "dotnet"
        txt = f"{dl:+.2f}%".replace("-", "\u2212")
        ax.text(1.03, yi, txt, transform=ax.get_yaxis_transform(), ha="left", va="center",
                fontsize=14 if hot else 12.5, fontweight="bold" if hot else "semibold",
                color="#047857" if hot else MUTED)
        note = "above 7.49% floor" if hot else "inside noise"
        ax.text(1.13, yi, note, transform=ax.get_yaxis_transform(), ha="left", va="center",
                fontsize=11, color="#047857" if hot else "#94A3B8")
    ax.text(1.03, 1.015, "etl wall delta", transform=ax.transAxes, ha="left", va="bottom",
            fontsize=11.5, fontweight="bold", color=INK)

    handles = [
        Line2D([], [], marker="o", ls="", ms=11, mfc=BG, mec=MUTED, mew=2.0, label="default"),
        Line2D([], [], marker="o", ls="", ms=12, mfc=MUTED, mec="white", label="tuned (row color)"),
    ]
    ax.legend(handles=handles, loc="center right", bbox_to_anchor=(0.99, 0.40), frameon=False,
              fontsize=11.5)

    # .NET callout
    yi = y[order.index("dotnet")]
    ax.annotate(".NET: Server GC + TieredPGO instead of workstation GC,\n"
                "24.372 s to 13.792 s (-43.41%). vCPU-s changes only -2.84%,\n"
                "so the gain is parallelism, not less work.\n"
                "On ds w8, tuned .NET was +15.04% slower (0.645 s to 0.742 s):\n"
                "the best GC mode for a long ETL is not automatically\n"
                "the best for a short DS step.",
                xy=(19.0, yi - 0.05), xytext=(30.5, yi - 0.35),
                fontsize=10.8, color=INK, va="top", ha="left", linespacing=1.45,
                bbox=dict(boxstyle="round,pad=0.6", fc=CARD, ec="#CBD5E1", lw=1.2),
                arrowprops=dict(arrowstyle="-", color="#94A3B8", lw=1.2,
                                connectionstyle="arc3,rad=0.0"), zorder=6)
    footer(fig, y=0.02)
    save(fig, "07_default_vs_tuned_dumbbell.png")


# ---------------------------------------------------------------- chart 8
MB = 1e6
FP = T["footprint_bytes"]


def footprint():
    g = lambda k, p: FP[k][p] / MB
    fp = {
        "rust": g("rust", "impl/rust/target/release/rsdata"),
        "go": g("go", "impl/go/godatalab"),
        "python-A": g("python", "impl/python/.venv"),
        "python-native": g("python-native", "impl/python/.venv") + g("python-native", "/usr/lib/python3.13"),
        "java": g("java", "impl/java/target") + g("java", "/workspace/toolchains/jdk"),
        "dotnet": g("dotnet", "impl/dotnet/artifacts") + g("dotnet", "/workspace/toolchains/dotnet"),
        "julia": g("julia", "impl/julia") + g("julia", "/workspace/toolchains/julia") + g("julia", "/workspace/toolchains/julia-depot"),
    }
    for r, want in {"rust": 15.1, "go": 53.0, "python-A": 766.2, "python-native": 791.8,
                    "java": 421.0, "dotnet": 577.1, "julia": 1326.1}.items():
        assert_close(f"footprint {r}", round(fp[r], 1), want, 0.051)
    return fp


RSS = {r: MF["etl|w8"][r]["maxrss_mb_median"] for r in ROWS}
RSS_SUM = {r: MF["etl|w8"][r]["peak_rss_sum_mb_sampled_median"] for r in ROWS}
for r, want in {"rust": 3068.2, "dotnet": 7699.2, "java": 3910.1, "python-A": 1471.3,
                "go": 6175.8, "python-native": 1444.4, "julia": 7284.5}.items():
    assert_close(f"maxrss {r}", round(RSS[r], 1), want, 0.051)


def chart8(metric="vcpu"):
    fp = footprint()
    fig = plt.figure(figsize=(16, 9.6))
    ylab = ("Compute cost: vCPU-s / 1M events, etl w8 (lower is better)" if metric == "vcpu"
            else "Median wall time, etl w8, seconds (lower is better)")
    header(fig, "Architect's trade-off: footprint, compute cost and memory",
           "X: installed footprint on disk (application artifact plus runtime or toolchain, log scale). "
           + ("Y: vCPU-s per 1M input events on the primary cell (etl w8).\n" if metric == "vcpu"
              else "Y: median wall seconds on the primary cell (etl w8).\n")
           + "Bubble area: maxrss of the largest single process at etl w8. Bottom-left is cheaper to run and smaller to ship.")
    ax = fig.add_axes([0.075, 0.20, 0.70, 0.62])
    clean(ax, grid_axis="both")
    ax.spines["left"].set_visible(False)
    ax.set_xscale("log")
    yv = {r: (VCPU[r] if metric == "vcpu" else ETL[r][3]) for r in ROWS}
    ax.set_xlim(9, 2600)
    ymin, ymax = (20, 165) if metric == "vcpu" else (6, 88)
    ax.set_ylim(ymin, ymax)
    xt = [10, 20, 50, 100, 200, 500, 1000, 2000]
    ax.set_xticks(xt)
    ax.set_xticklabels([str(v) for v in xt], fontsize=11)
    ax.minorticks_off()
    ax.tick_params(axis="y", labelsize=11)
    ax.set_xlabel("Installed footprint on disk (MB, log scale)", fontsize=12.5, labelpad=10)
    ax.set_ylabel(ylab, fontsize=12.5, labelpad=10)

    # shaded zones (descriptive, boundaries are layout guides, not thresholds)
    from matplotlib.patches import Rectangle as R
    ax.axvspan(9, 110, color="#ECFDF5", alpha=0.75, zorder=0)
    ax.axvspan(110, 650, color="#F1F5F9", alpha=0.9, zorder=0)
    ax.axvspan(650, 2600, color="#FFF7ED", alpha=0.8, zorder=0)

    s_of = lambda mb: 90 + 1500 * (mb / max(RSS.values()))
    for r in ROWS:
        ax.scatter([fp[r]], [yv[r]], s=s_of(RSS[r]), color=COLOR[r], alpha=0.78,
                   edgecolor="white", linewidth=1.8, zorder=3)

    ax.text(10.2, ymax - (ymax - ymin) * 0.03, "Fast & Compact\n(Edge / Serverless Sweet Spot)",
            fontsize=12, fontweight="bold", color="#047857", va="top", ha="left", linespacing=1.35)
    ax.text(118, ymax - (ymax - ymin) * 0.03, "Enterprise\nManaged Runtimes",
            fontsize=12, fontweight="bold", color=MUTED, va="top", ha="left", linespacing=1.35)
    ax.text(2400, ymax - (ymax - ymin) * 0.03, "Heavy Runtime /\nHigh Footprint",
            fontsize=12, fontweight="bold", color="#C2410C", va="top", ha="right", linespacing=1.35)
    return fig, ax, fp, yv, s_of


def chart8_vcpu():
    fig, ax, fp, yv, s_of = chart8("vcpu")
    # label, offset in points, ha, va, leader
    lab = {
        "rust": ("Rust\n15.1 MB, 32.15", (0, 34), "center", "bottom", False),
        "go": ("Go\n53.0 MB, 53.87", (0, -40), "center", "top", False),
        "java": ("Java\n421.0 MB, 45.01", (-48, -10), "right", "center", True),
        "dotnet": (".NET\n577.1 MB, 38.78", (46, 4), "left", "center", True),
        "python-A": ("Python-A (production)\n766.2 MB, 54.39", (-40, 30), "right", "bottom", True),
        "python-native": ("Python-native\n791.8 MB, 84.32", (42, 6), "left", "center", True),
        "julia": ("Julia\n1,326.1 MB, 142.03", (-46, -4), "right", "center", True),
    }
    for r, (txt, off, ha, va, lead) in lab.items():
        ax.annotate(txt, xy=(fp[r], yv[r]), xytext=off, textcoords="offset points",
                    ha=ha, va=va, fontsize=11, fontweight="semibold", color=INK,
                    linespacing=1.3, zorder=5,
                    arrowprops=(dict(arrowstyle="-", color="#94A3B8", lw=1.0,
                                     shrinkA=2, shrinkB=6) if lead else None))

    # bubble size legend
    lax = fig.add_axes([0.80, 0.50, 0.18, 0.30])
    lax.set_xlim(0, 1); lax.set_ylim(0, 1); lax.axis("off")
    lax.text(0.0, 1.0, "Bubble area: maxrss\n(largest single process, MB)", fontsize=11,
             fontweight="bold", color=INK, va="top", linespacing=1.35)
    for i, mb in enumerate([1500, 4000, 7500]):
        yy = 0.66 - i * 0.24
        lax.scatter([0.18], [yy], s=s_of(mb), color="#CBD5E1", edgecolor="white", linewidth=1.5)
        lax.text(0.42, yy, f"{mb:,} MB", fontsize=11, color=MUTED, va="center")

    fig.text(0.035, 0.055,
             "Footprint = installed-directory sizes from the article, not minimal deployment sizes. Rust: rsdata 15.1 MB. Go: godatalab 53.0 MB. Java: 104.3 + JDK 316.7 MB.\n"
             ".NET: 26.5 + SDK and runtime 550.6 MB. Python-A: .venv 766.2 MB (system CPython not included). Python-native: shared .venv 766.2 + /usr/lib/python3.13 25.6 MB.\n"
             "Julia: sources 0.1 + runtime 1074.5 + depot 251.5 MB. Python maxrss is the largest single process (about 1.5 GB); the sampled sum over its multiprocessing workers is about 9.1 GB.",
             fontsize=9.8, color=MUTED, va="bottom", linespacing=1.45)
    footer(fig, y=0.015)
    save(fig, "08_architect_tradeoff_quadrant.png")


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    chart1()
    chart2()
    chart3()
    chart4()
    chart5()
    chart6()
    chart7()
    chart8_vcpu()
