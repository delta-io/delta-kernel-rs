"""Compare average-time JMH results separately for each JDK."""

import html
import json
import math
import os
from pathlib import Path
import sys

from parse_critcmp import RED_X, change_emoji

TIME_UNITS = {"ns/op": 1e-9, "us/op": 1e-6, "µs/op": 1e-6, "ms/op": 1e-3, "s/op": 1.0}


def cell(value):
    return (
        html.escape(str(value))
        .replace("|", "&#124;")
        .replace("`", "&#96;")
        .replace("\n", " ")
        .replace("\r", " ")
    )


def load(path, jdk):
    if not path.exists():
        return {}
    results = {}
    rows = json.loads(path.read_text())
    if not isinstance(rows, list) or not rows:
        raise ValueError(f"Empty or invalid JMH results: {path}")
    for row in rows:
        if row["jdkVersion"].split(".")[0] != str(jdk):
            raise ValueError(f"Expected JDK {jdk}, got {row['jdkVersion']}")
        name = row["params"]["caseName"]
        if name in results:
            raise ValueError(f"Duplicate JMH case: {name}")
        metric = row["primaryMetric"]
        if (row["mode"] != "avgt" or not math.isfinite(metric["score"])
                or metric["score"] <= 0 or metric["scoreUnit"] not in TIME_UNITS):
            raise ValueError(f"Invalid average-time result: {name}")
        results[name] = row
    return results


def format_results(root, regressions=None, comparisons=None):
    if not root.exists():
        return ""
    lines = [
        "### Unified Kernel (JMH)",
        "",
        "A slowdown of at least 1.15x triggers the regression gate.",
        "",
    ]
    for phase in ("base", "changes"):
        revision = root / phase / "rust-kernel-revision.txt"
        commit = root / phase / "commit.txt"
        if revision.exists() and commit.exists():
            lines.append(
                f"{phase.capitalize()}: commit `{cell(commit.read_text().strip()[:12])}`, native `{cell(revision.read_text().strip()[:12])}`."
            )
        else:
            lines.append(
                f"{phase.capitalize()}: Unified Kernel suite unavailable at this revision."
            )
    lines += [
        "",
        "Each JDK is compared only against the same JDK on the base revision.",
        "Java and Rust timings are not directly comparable; their native revisions can differ.",
        "",
    ]
    for jdk in (17, 25):
        for phase in ("base", "changes"):
            phase_dir = root / phase
            if (phase_dir / "commit.txt").exists() and not (phase_dir / "no-matches.txt").exists():
                if not (phase_dir / f"jdk{jdk}" / "jmh.json").is_file():
                    raise ValueError(f"Missing JMH results for {phase}, JDK {jdk}")
        base = load(root / "base" / f"jdk{jdk}" / "jmh.json", jdk)
        changes = load(root / "changes" / f"jdk{jdk}" / "jmh.json", jdk)
        if not base and not changes:
            lines += [f"JDK {jdk}: no matching workloads were measured.", ""]
            continue
        lines += [
            f"<details><summary>JDK {jdk}</summary>",
            "",
            "| Workload | Base | Changes | Changes/base |",
            "| --- | ---: | ---: | ---: |",
        ]
        for name in sorted(base.keys() | changes.keys()):
            before, after = base.get(name), changes.get(name)

            def score(row):
                if row is None:
                    return "unavailable"
                metric = row["primaryMetric"]
                return f"{metric['score']:.4g} {cell(metric['scoreUnit'])}"

            ratio = "unavailable"
            if before and after:
                if comparisons is not None:
                    comparisons.append((jdk, name))
                before_metric, after_metric = before["primaryMetric"], after["primaryMetric"]
                before_time = before_metric["score"] * TIME_UNITS[before_metric["scoreUnit"]]
                after_time = after_metric["score"] * TIME_UNITS[after_metric["scoreUnit"]]
                factor = after_time / before_time
                marker = change_emoji(factor)
                ratio = f"{marker} {factor:.2f}x"
                if marker == RED_X and regressions is not None:
                    regressions.append((jdk, name))
            lines.append(f"| `{cell(name)}` | {score(before)} | {score(after)} | {ratio} |")
        lines += ["", "</details>", ""]
    return "\n".join(lines)


if __name__ == "__main__":
    regressions, comparisons = [], []
    print(format_results(Path(sys.argv[1]), regressions, comparisons))
    flag_path = os.environ.get("BENCH_JMH_REGRESSION_FILE")
    if flag_path:
        Path(flag_path).write_text("true" if regressions else "false")
    count_path = os.environ.get("BENCH_JMH_COMPARISONS_FILE")
    if count_path:
        Path(count_path).write_text(str(len(comparisons)))
