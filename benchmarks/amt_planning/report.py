#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = ["pandas", "matplotlib", "tabulate"]
# ///
"""Builds the AMT-vs-classic planning report from criterion results and diagnostics.

Reads:
  <criterion>/<group>/*/new/{benchmark.json,estimates.json} (default: target/criterion, group tpcds)
  <diag>/diagnostics.csv                                    (default: target/amt-planning/report/diagnostics.csv)

Writes into <out> (default: target/amt-planning/report/):
  heatmap_<grid>_<phase>_<query>.png   AMT/classic median-time ratio heatmaps
  grid3_<shape>.png                    per-shape, per-query classic-vs-AMT bars with 95% CI
  grid3_variants.png                   full-query bars across tail/layout variants
  phase_breakdown_<query>.png          stacked caller-boundary walls from diagnostics.csv
  summary.md                           tables, headline numbers, metadata

Run:  uv run benchmarks/amt_planning/report.py
      (optional: --criterion <dir>, --group tpcds-predicate-stats for the predicate-stats mode,
       --run-a <dir> --run-b <dir> for a variance section)
"""

import argparse
import json
import subprocess
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm
from matplotlib.patches import Patch

# === Palette ===
SURFACE = "#ffffff"
INK = "#191919"
INK_2 = "#666666"
GRID = "#e7e7e7"
BASELINE = "#c2c2c2"
BLUE = "#257de0"  # categorical slot 1 -> classic
ORANGE = "#f47230"  # categorical slot 2 -> amt
RED = "#ec4647"  # diverging warm pole -> AMT slower
GRAY_MID = "#efefef"  # diverging neutral midpoint -> parity
FORMAT_COLORS = {"classic": BLUE, "amt": ORANGE}
PHASE_QUERY_COMBOS = [
    ("snapshot", None),
    ("scan_warm", "full"),
    ("scan_warm", "date_range"),
    ("scan_warm", "point"),
]
STAT_COLS = [4, 8, 16, 23]
LEAVES = [64, 256, 1024]
# Each shape's column count: grid 3 fixtures collect stats on every column.
SHAPE_STAT_COLS = {"store_sales": 23, "catalog_sales": 34, "inventory": 4, "item": 22}


def metadata_section() -> str:
    def run(cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()
        except Exception:
            return "n/a"

    commit = run(["git", "rev-parse", "--short", "HEAD"])
    rustc = run(["rustc", "-V"])
    cpu = run(["sysctl", "-n", "machdep.cpu.brand_string"])
    lines = [
        "## Metadata",
        "",
        f"- git commit: `{commit}`",
        f"- rustc: `{rustc}`",
        f"- CPU: {cpu}",
        f"- generated: {run(['date', '+%Y-%m-%d %H:%M'])}",
    ]
    return "\n".join(lines)


# === Criterion parsing ===

def parse_full_id(full_id: str) -> dict | None:
    # tpcds*/<shape>/<files>/<wN>/leaf<L>/tail<T>/<layout>/<fmt>/<phase>[/<query>]
    # Skip anything that does not parse (other criterion groups, truncated ids).
    parts = full_id.split("/")
    if len(parts) < 9:
        return None
    try:
        shape, files, w, leaf, tail, layout, fmt, phase = parts[1:9]
        query = parts[9] if len(parts) > 9 else ""
        return {
            "shape": shape,
            "files": int(files),
            "stat_cols": int(w[1:]),
            "leaf": int(leaf[4:]),
            "tail": int(tail[4:]),
            "layout": layout,
            "format": fmt,
            "phase": phase,
            "query": query,
        }
    except (ValueError, IndexError):
        return None


def load_criterion(root: Path, group: str) -> pd.DataFrame:
    """Loads every benchmark of criterion group `group` (`tpcds` or `tpcds-predicate-stats`)."""
    rows = []
    pattern = list(root.glob("tpcds*/*/new/benchmark.json"))
    for bench_json in sorted(pattern):
        with open(bench_json) as f:
            meta = json.load(f)
        est_path = bench_json.parent / "estimates.json"
        if not est_path.exists():
            continue
        with open(est_path) as f:
            est = json.load(f)
        row = parse_full_id(meta["full_id"])
        if row is None:
            continue
        row["group"] = meta.get("group_id", "")
        med = est["median"]
        row["median_ms"] = med["point_estimate"] / 1e6
        row["ci_lo_ms"] = med["confidence_interval"]["lower_bound"] / 1e6
        row["ci_hi_ms"] = med["confidence_interval"]["upper_bound"] / 1e6
        row["dir"] = bench_json.parent.parent.name
        rows.append(row)
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    return df[df["group"] == group]


# === Heatmaps (diverging, log scale, centered at 1x) ===

def diverging_cmap():
    # blue pole (AMT faster) -> neutral gray -> red pole (AMT slower); equal arms.
    return LinearSegmentedColormap.from_list(
        "amt_ratio", [BLUE, "#9dc8f7", GRAY_MID, "#f7a482", RED]
    )


def cell_ink(rgba) -> str:
    r, g, b = rgba[0], rgba[1], rgba[2]
    lum = 0.2126 * r + 0.7152 * g + 0.0722 * b
    return "#0b0b0b" if lum > 0.55 else "#ffffff"


def ratio_heatmap(ax, ratios: pd.DataFrame, title: str):
    """ratios: DataFrame indexed by files, columns by dim value, values = amt/classic median."""
    cmap = diverging_cmap()
    log_ratios = np.log10(ratios.values.astype(float))
    finite = np.isfinite(log_ratios)
    vmax = np.nanmax(np.abs(log_ratios[finite]), initial=0.0)
    vmax = max(vmax, 0.05)  # keep the midpoint meaningful when all ratios sit near 1
    norm = TwoSlopeNorm(vmin=-vmax, vcenter=0.0, vmax=vmax)
    n_rows, n_cols = ratios.shape
    ax.set_facecolor(SURFACE)
    for i in range(n_rows):
        for j in range(n_cols):
            v = ratios.iloc[i, j]
            x, y = j, n_rows - 1 - i
            if pd.isna(v) or not np.isfinite(v):
                ax.add_patch(plt.Rectangle((x, y), 1, 1, facecolor=SURFACE, edgecolor=GRID, lw=1))
                ax.text(x + 0.5, y + 0.5, "n/a", ha="center", va="center",
                        color=INK_2, fontsize=9)
                continue
            log_v = np.log10(v)
            color = cmap(norm(log_v))
            ax.add_patch(plt.Rectangle((x, y), 1, 1, facecolor=color, edgecolor=SURFACE, lw=2))
            ax.text(x + 0.5, y + 0.5, f"{v:.2f}x", ha="center", va="center",
                    color=cell_ink(color), fontsize=10)
    ax.set_xlim(0, n_cols)
    ax.set_ylim(0, n_rows)
    ax.set_xticks(np.arange(n_cols) + 0.5)
    ax.set_xticklabels([str(c) for c in ratios.columns], color=INK_2, fontsize=10)
    ax.set_yticks(np.arange(n_rows) + 0.5)
    ax.set_yticklabels([f"{r/1000:.0f}k files" if r >= 1000 else f"{r} files"
                        for r in ratios.index][::-1], color=INK_2, fontsize=10)
    ax.tick_params(length=0)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.set_title(title, color=INK, fontsize=11, pad=8)


def make_heatmaps(df: pd.DataFrame, out: Path, grid_name: str, dim_col: str,
                  dim_values: list, subset: pd.DataFrame, summary_lines: list):
    for phase, query in PHASE_QUERY_COMBOS:
        sel = subset[subset["phase"] == phase] if query is None else \
            subset[(subset["phase"] == phase) & (subset["query"] == query)]
        label = phase if query is None else f"{phase}/{query}"
        rows_idx = sorted(set(sel["files"]))
        ratios = pd.DataFrame(index=rows_idx, columns=dim_values, dtype=float)
        absolutes = pd.DataFrame(index=rows_idx, columns=dim_values, dtype=object)
        for files in rows_idx:
            for dim in dim_values:
                cell = sel[sel["files"] == files]
                if dim_col == "stat_cols":
                    cell = cell[cell["stat_cols"] == dim]
                else:
                    cell = cell[cell["leaf"] == dim]
                classic = cell[cell["format"] == "classic"]["median_ms"]
                amt = cell[cell["format"] == "amt"]["median_ms"]
                if len(classic) and len(amt):
                    ratios.loc[files, dim] = amt.iloc[0] / classic.iloc[0]
                    absolutes.loc[files, dim] = (
                        f"{classic.iloc[0]:.2f} / {amt.iloc[0]:.2f}"
                    )
        fig, ax = plt.subplots(figsize=(1.9 * len(dim_values) + 2.4, 0.95 * len(rows_idx) + 2.2),
                               dpi=150)
        fig.patch.set_facecolor(SURFACE)
        title = f"AMT/classic median time ratio - {grid_name} - {label}"
        ratio_heatmap(ax, ratios, title)
        finite_logs = np.log10(ratios.values.astype(float))[np.isfinite(np.log10(ratios.values.astype(float)))]
        pole = max(np.nanmax(np.abs(finite_logs), initial=0.0), 0.05)
        legend = [
            Patch(facecolor=RED, label=f"AMT slower (pole {10**pole:.2f}x)"),
            Patch(facecolor=GRAY_MID, label="parity (1x)"),
            Patch(facecolor=BLUE, label=f"AMT faster (pole {10**-pole:.2f}x)"),
        ]
        ax.legend(handles=legend, loc="upper center", bbox_to_anchor=(0.5, -0.12),
                  ncol=3, frameon=False, fontsize=9, labelcolor=INK_2)
        fig.tight_layout()
        fname = f"heatmap_{grid_name}_{phase}" + (f"_{query}" if query else "") + ".png"
        fig.savefig(out / fname, facecolor=SURFACE, bbox_inches="tight")
        plt.close(fig)
        summary_lines.append(f"### {grid_name} - {label}\n")
        summary_lines.append(f"![{label}]({fname})\n")
        summary_lines.append("AMT/classic ratio per cell; absolute median ms as `classic / amt`:\n")
        summary_lines.append(absolutes.to_markdown())
        summary_lines.append("")


# === Grid 3 bar charts ===

def draw_grouped_bars(ax, labels, series, unit="ms"):
    """series: list of (name, values, ci_lo, ci_hi) in fixed format order."""
    n_series = len(series)
    group_w = 0.8
    bar_w = group_w / (n_series + 1)  # leaves air in the slot; bars stay thin
    gap = 2 / 72  # ~2px surface gap between adjacent bars at 72dpi
    x = np.arange(len(labels))
    for s, (name, values, lo, hi) in enumerate(series):
        values = np.asarray(values, dtype=float)
        lo = np.asarray(lo, dtype=float)
        hi = np.asarray(hi, dtype=float)
        color = FORMAT_COLORS[name]
        offset = (s - (n_series - 1) / 2) * (bar_w + gap)
        ax.bar(x + offset, values, width=bar_w, color=color, edgecolor=SURFACE, linewidth=1.5)
        err = np.array([values - lo, hi - values])
        ax.errorbar(x + offset, values, yerr=err, fmt="none", ecolor=INK,
                    elinewidth=1.2, capsize=3, capthick=1.2)
        for xi, v, h in zip(x + offset, values, hi):
            ax.text(xi, h, f"{v:.1f}", ha="center", va="bottom", color=INK_2, fontsize=8)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, color=INK_2, fontsize=9)
    ax.set_ylabel(unit, color=INK_2, fontsize=9)
    ax.tick_params(length=0)
    ax.yaxis.grid(True, color=GRID, linewidth=1)
    ax.set_axisbelow(True)
    for spine in ["top", "right", "left"]:
        ax.spines[spine].set_visible(False)
    ax.spines["bottom"].set_color(BASELINE)
    ax.spines["bottom"].set_linewidth(1)


def single_row(cell: pd.DataFrame, what: str) -> pd.DataFrame:
    """Returns `cell` unchanged, raising if more than one benchmark matches `what`."""
    if len(cell) > 1:
        raise ValueError(f"{len(cell)} benchmarks match {what}, expected at most one")
    return cell


def grid3_rows(df: pd.DataFrame) -> pd.DataFrame:
    """The grid 3 scan_warm rows: 10k files, leaf256, and stats on every column of the shape."""
    widths = df["shape"].map(SHAPE_STAT_COLS)
    return df[(df["phase"] == "scan_warm") & (df["files"] == 10000) & (df["leaf"] == 256)
              & (df["stat_cols"] == widths)]


def make_grid3_charts(df: pd.DataFrame, out: Path, summary_lines: list):
    grid3 = grid3_rows(df)
    grid3 = grid3[(grid3["tail"] == 0) & (grid3["layout"] == "clustered")]
    shapes = ["store_sales", "catalog_sales", "inventory", "item"]
    queries = [q for q in ["full", "date_range", "selective_skip", "point", "nonselective"]
               if q in set(grid3["query"])]
    for shape in shapes:
        sub = grid3[grid3["shape"] == shape]
        if sub.empty:
            continue
        fig, ax = plt.subplots(figsize=(2.1 * len(queries) + 2, 3.4), dpi=150)
        fig.patch.set_facecolor(SURFACE)
        labels, classic_v, classic_lo, classic_hi, amt_v, amt_lo, amt_hi = [], [], [], [], [], [], []
        for q in queries:
            cell = sub[sub["query"] == q]
            c = single_row(cell[cell["format"] == "classic"], f"{shape} classic {q}")
            a = single_row(cell[cell["format"] == "amt"], f"{shape} amt {q}")
            if len(c) and len(a):
                labels.append(q)
                classic_v.append(c["median_ms"].iloc[0]); classic_lo.append(c["ci_lo_ms"].iloc[0])
                classic_hi.append(c["ci_hi_ms"].iloc[0])
                amt_v.append(a["median_ms"].iloc[0]); amt_lo.append(a["ci_lo_ms"].iloc[0])
                amt_hi.append(a["ci_hi_ms"].iloc[0])
        draw_grouped_bars(ax, labels, [
            ("classic", classic_v, classic_lo, classic_hi),
            ("amt", amt_v, amt_lo, amt_hi),
        ])
        ax.set_title(f"grid 3 scan_warm (10k files, leaf256, tail0, clustered) - {shape}",
                     color=INK, fontsize=11, pad=8)
        ax.legend(frameon=False, fontsize=9, labelcolor=INK_2)
        fig.tight_layout()
        fname = f"grid3_{shape}.png"
        fig.savefig(out / fname, facecolor=SURFACE, bbox_inches="tight")
        plt.close(fig)
        summary_lines.append(f"### grid 3 scan_warm - {shape}\n")
        summary_lines.append(f"![grid3 {shape}]({fname})\n")

    # Variant sensitivity: full query across tail/layout variants, one subplot per shape.
    full = grid3_rows(df)
    full = full[full["query"] == "full"]
    variants = [("tail0 clustered", 0, "clustered"), ("tail5 clustered", 5, "clustered"),
                ("tail0 random", 0, "random"), ("tail5 random", 5, "random")]
    fig, axes = plt.subplots(2, 2, figsize=(11, 7), dpi=150)
    fig.patch.set_facecolor(SURFACE)
    for ax, shape in zip(axes.flat, shapes):
        sub = full[full["shape"] == shape]
        labels, series = [], []
        data = {"classic": ([], [], []), "amt": ([], [], [])}
        for label, tail, layout in variants:
            cell = sub[(sub["tail"] == tail) & (sub["layout"] == layout)]
            if cell.empty:
                continue
            labels.append(label)
            for fmt in ("classic", "amt"):
                c = single_row(cell[cell["format"] == fmt], f"{shape} {fmt} {label}")
                if len(c):
                    data[fmt][0].append(c["median_ms"].iloc[0])
                    data[fmt][1].append(c["ci_lo_ms"].iloc[0])
                    data[fmt][2].append(c["ci_hi_ms"].iloc[0])
                else:
                    data[fmt][0].append(np.nan); data[fmt][1].append(np.nan); data[fmt][2].append(np.nan)
        series = [(fmt, *data[fmt]) for fmt in ("classic", "amt")]
        draw_grouped_bars(ax, labels, series)
        ax.set_title(shape, color=INK, fontsize=11, pad=6)
        ax.legend(frameon=False, fontsize=8, labelcolor=INK_2)
    fig.suptitle("grid 3 scan_warm/full: tail commits x layout (10k files, leaf256)",
                 color=INK, fontsize=12)
    fig.tight_layout()
    fig.savefig(out / "grid3_variants.png", facecolor=SURFACE, bbox_inches="tight")
    plt.close(fig)
    summary_lines.append("### grid 3 scan_warm/full across tail/layout variants\n")
    summary_lines.append("![variants](grid3_variants.png)\n")


# === Phase breakdown from diagnostics ===

PHASE_SEGMENTS = [
    ("scan builder", "wall.scan_builder_ms"),
    ("scan_metadata() call", "wall.scan_metadata_call_ms"),
    ("iterator consumption", "wall.scan_iter_ms"),
    ("iterator and scan drop", "wall.scan_drop_ms"),
]
SEGMENT_COLORS = ["#9dc8f7", BLUE, "#0f4a96", "#082a57"]  # one-hue light->dark steps


def make_phase_breakdown(diag: pd.DataFrame, out: Path, summary_lines: list):
    warm = diag[(diag["phase"] == "scan_warm")]
    warm = warm[warm["fixture_id"].isin([
        "store_sales/10000/w23/leaf256/tail0/clustered",
        "store_sales/100000/w23/leaf256/tail0/clustered",
    ])]
    for query in ["full", "date_range"]:
        sub = warm[warm["query"] == query]
        if sub.empty:
            continue
        fig, ax = plt.subplots(figsize=(7, 4), dpi=150)
        fig.patch.set_facecolor(SURFACE)
        groups, totals = [], []
        for files in [10000, 100000]:
            for fmt in ["classic", "amt"]:
                rows = sub[(sub["fixture_id"].str.contains(f"/{files}/")) & (sub["format"] == fmt)]
                if rows.empty:
                    continue
                label = f"{files/1000:.0f}k {fmt}"
                groups.append(label)
                bottom = 0.0
                for (seg_name, col), color in zip(PHASE_SEGMENTS, SEGMENT_COLORS):
                    v = float(rows.iloc[0].get(col, 0.0) or 0.0)
                    ax.bar(len(groups) - 1, v, bottom=bottom, width=0.55, color=color,
                           edgecolor=SURFACE, linewidth=1.5, label=seg_name if len(groups) == 1 else None)
                    bottom += v
                totals.append(bottom)
        for i, total in enumerate(totals):
            ax.text(i, total, f"{total:.0f}", ha="center", va="bottom", color=INK_2, fontsize=9)
        ax.set_xticks(range(len(groups)))
        ax.set_xticklabels(groups, color=INK_2, fontsize=9)
        ax.set_ylabel("ms", color=INK_2, fontsize=9)
        ax.tick_params(length=0)
        ax.yaxis.grid(True, color=GRID, linewidth=1)
        ax.set_axisbelow(True)
        for spine in ["top", "right", "left"]:
            ax.spines[spine].set_visible(False)
        ax.spines["bottom"].set_color(BASELINE)
        ax.set_title(f"scan_warm/{query}: caller-boundary walls (diagnostics medians)",
                     color=INK, fontsize=11, pad=8)
        ax.legend(frameon=False, fontsize=9, labelcolor=INK_2)
        fig.tight_layout()
        fname = f"phase_breakdown_{query}.png"
        fig.savefig(out / fname, facecolor=SURFACE, bbox_inches="tight")
        plt.close(fig)
        summary_lines.append(f"### phase breakdown - {query}\n")
        summary_lines.append(f"![phase breakdown {query}]({fname})\n")

    # IO shape table: parquet/json file counts per scan.
    io = diag[diag["phase"] == "scan_warm"].copy()
    if not io.empty:
        cols = ["fixture_id", "format", "query", "wall.scan_total_ms", "parquet.files",
                "parquet.calls", "json.files", "storage.read.calls", "scan.selected_files"]
        present = [c for c in cols if c in io.columns]
        table = io[present].sort_values(["fixture_id", "format", "query"])
        summary_lines.append("### diagnostics IO shape (scan_warm medians)\n")
        summary_lines.append(table.to_markdown(index=False))
        summary_lines.append("")


# === Variance (two criterion snapshots of the same ids) ===

def variance_section(run_a: Path, run_b: Path, group: str, summary_lines: list):
    a = load_criterion(run_a, group)
    b = load_criterion(run_b, group)
    if a.empty or b.empty:
        summary_lines.append(f"No {group} benchmarks in one of the two runs.\n")
        return
    merged = a.merge(b, on=["group", "shape", "files", "stat_cols", "leaf", "tail", "layout",
                            "format", "phase", "query"],
                     suffixes=("_a", "_b"))
    if merged.empty:
        summary_lines.append("No shared benchmark ids between the two runs.\n")
        return
    merged["rel_diff"] = (
        (merged["median_ms_b"] - merged["median_ms_a"]).abs() / merged["median_ms_a"]
    )
    lines = [
        "### Run-to-run variance (run A vs run B)\n",
        f"- benchmark ids compared: {len(merged)}",
        f"- median relative diff: {merged['rel_diff'].median() * 100:.1f}%",
        f"- p90 relative diff: {merged['rel_diff'].quantile(0.9) * 100:.1f}%",
        f"- max relative diff: {merged['rel_diff'].max() * 100:.1f}% "
        f"({merged.loc[merged['rel_diff'].idxmax(), 'shape'] if len(merged) else ''})",
        "",
    ]
    worst = merged.nlargest(5, "rel_diff")[
        ["format", "phase", "query", "files", "median_ms_a", "median_ms_b", "rel_diff"]]
    worst = worst.assign(rel_diff=(worst["rel_diff"] * 100).round(1))
    summary_lines.extend(lines)
    summary_lines.append("Worst 5 (rel_diff in %):\n")
    summary_lines.append(worst.to_markdown(index=False))
    summary_lines.append("")


# === main ===

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--criterion", type=Path, default=Path("target/criterion"))
    ap.add_argument("--group", default="tpcds",
                    help="criterion group to report: tpcds (all stats) or tpcds-predicate-stats")
    ap.add_argument("--diag", type=Path,
                    default=Path("target/amt-planning/report/diagnostics.csv"))
    ap.add_argument("--out", type=Path, default=Path("target/amt-planning/report"))
    ap.add_argument("--run-a", type=Path, default=None,
                    help="saved criterion copy of run A (variance section)")
    ap.add_argument("--run-b", type=Path, default=None,
                    help="saved criterion copy of run B (variance section)")
    args = ap.parse_args()
    out = args.out
    out.mkdir(parents=True, exist_ok=True)

    df = load_criterion(args.criterion, args.group)
    if df.empty:
        raise SystemExit(f"no {args.group} benchmarks under {args.criterion}")
    summary_lines = [
        "# AMT query-planning benchmark report",
        "",
        f"Criterion group `{args.group}`. "
        "Median times from criterion; ratios are AMT median / classic median. "
        "Absolute companion tables quote `classic ms / amt ms`.",
        "",
        metadata_section(),
        "",
    ]

    # Heatmaps: stat-col grid and leaf grid.
    stat_subset = df[(df["layout"] == "clustered") & (df["tail"] == 0)]
    stat_fixtures = df[(df["shape"] == "store_sales") & (df["layout"] == "clustered")
                       & (df["tail"] == 0) & (df["leaf"] == 256)]
    make_heatmaps(df, out, "stat-cols", "stat_cols", STAT_COLS, stat_fixtures, summary_lines)
    leaf_fixtures = df[(df["shape"] == "store_sales") & (df["layout"] == "clustered")
                       & (df["tail"] == 0) & (df["stat_cols"] == 23)]
    make_heatmaps(df, out, "files-per-leaf", "leaf", LEAVES, leaf_fixtures, summary_lines)

    # Grid 3 bars.
    make_grid3_charts(df, out, summary_lines)

    # Diagnostics-based breakdowns.
    if args.diag.exists():
        diag = pd.read_csv(args.diag)
        make_phase_breakdown(diag, out, summary_lines)
    else:
        summary_lines.append(f"diagnostics.csv not found at {args.diag}\n")

    if args.run_a and args.run_b:
        variance_section(args.run_a, args.run_b, args.group, summary_lines)

    (out / "summary.md").write_text("\n".join(summary_lines) + "\n")
    print(f"wrote report to {out}/summary.md")


if __name__ == "__main__":
    main()
